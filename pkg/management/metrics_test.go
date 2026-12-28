package management

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func attachManagementMetricsReducer(t *testing.T, layer *Management) *metrics.EventQueue {
	t.Helper()
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	layer.metricsQueue = queue
	layer.backgroundDispatcher.SetMetricsPublisher(queue)
	for _, wwn := range layer.driveOrder {
		config := layer.drives[wwn]
		policy := shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: config.CleanupDeleteDeprecatedVersionsAllowed, PreserveAbnormalDataAllowed: config.CleanupPreserveAbnormalDataAllowed, DeleteLogicalObjectsAllowed: config.CleanupDeleteLogicalObjectsAllowed}
		state := DriveControlState{Observation: DriveRuntimeObservation{WWN: wwn}, OperationalState: DriveOperationalUnavailable, SMARTHealthAssessment: "Unknown"}
		applyDriveCleanupPolicy(&state, policy)
		layer.storeDriveControlState(wwn, state)
	}
	for index, ioLayer := range layer.ios {
		if ioLayer != nil && index < len(layer.driveOrder) {
			ioLayer.SetMetricsPublisher(queue, layer.driveOrder[index])
		}
	}
	t.Cleanup(func() {
		queue.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := queue.Wait(ctx); err != nil {
			t.Errorf("wait Metrics reducer: %v", err)
		}
	})
	return queue
}
func TestGetMetricsTracksPublicOperationResults(t *testing.T) {
	layer, err := New(NewRequest{
		Config:         Config{Disks: []DriveConfig{{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-metrics"}}},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	layer.scheduler = nil
	queue := attachManagementMetricsReducer(t, layer)
	if err := layer.RegisterBackgroundWorker("metrics-worker", 10, BackgroundWorkerFunc(func(context.Context) (bool, error) {
		return true, nil
	})); err != nil {
		t.Fatal(err)
	}
	if done, err := layer.nextBackgroundUnit(context.Background()); done || err != nil {
		t.Fatalf("Background dispatch = (%t, %v); want one completed unit", done, err)
	}

	started := time.Now().Add(-time.Millisecond)
	layer.recordOperation("Read", started, nil)
	layer.recordOperation("Read", started, errors.New("read failed"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := queue.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	read := got.Operations["Read"]
	if read.SuccessCount != 1 || read.FailureCount != 1 {
		t.Fatalf("Read counters = %+v", read)
	}
	if read.Recent.ProcessedCount != 2 || read.Recent.SuccessCount != 1 || read.Recent.FailureCount != 1 {
		t.Fatalf("recent Read counters = %+v", read.Recent)
	}
	if len(got.BackgroundWorkers) != 1 || got.BackgroundWorkers[0].ID != "metrics-worker" || got.BackgroundWorkers[0].CompletedUnits != 1 {
		t.Fatalf("Background worker metrics = %+v; want one completed unit", got.BackgroundWorkers)
	}

	got.Operations["Read"] = OperationMetrics{FailureCount: 100}
	got.BackgroundWorkers[0].CompletedUnits = 100
	again, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if again.Operations["Read"].FailureCount != 1 {
		t.Fatalf("snapshot mutation leaked: %+v", again.Operations["Read"])
	}
	if again.BackgroundWorkers[0].CompletedUnits != 1 {
		t.Fatalf("Background worker snapshot mutation leaked: %+v", again.BackgroundWorkers[0])
	}
}

// MetricsEventContractTest: domain-operation-completed
// MetricsEventContractTest: io-read-error-file-observed
func TestAggregateIOMetricsReadsReducerOwnedCrossDriveState(t *testing.T) {
	layer, err := New(NewRequest{
		Config:         Config{Disks: []DriveConfig{{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-metrics"}}},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachManagementMetricsReducer(t, layer)
	ctx := context.Background()
	for _, event := range []metrics.DomainOperationCompleted{
		{Domain: metrics.DomainIO, Name: "Read", DriveID: "drive-a", Duration: 5 * time.Millisecond, Success: true, ReadErrorCount: 2},
		{Domain: metrics.DomainIO, Name: "Read", DriveID: "drive-b", Duration: 7 * time.Millisecond, Success: false, ErrorType: "io_error", ReadErrorCount: 3},
	} {
		if err := queue.Publish(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	readErrorKey := storage.FileKey{ObjectID: objectID, StripeVersion: 1, StripeID: 1, LayoutID: storage.LayoutID{Type: 'M', DriveCount: 2, Role: storage.ChunkRoleData, Index: 1}}
	for _, driveID := range []string{"drive-a", "drive-b"} {
		if err := queue.Publish(ctx, metrics.IOReadErrorFileObserved{Operation: "Read", DriveID: driveID, FileKey: readErrorKey, OccurrenceCount: 1}); err != nil {
			t.Fatal(err)
		}
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := queue.WaitIdle(waitCtx); err != nil {
		t.Fatal(err)
	}
	aggregateValues, err := layer.metricsQueue.GetDomainOperations(metrics.DomainIO, "")
	if err != nil {
		t.Fatal(err)
	}
	aggregate := ioMetricsFromReducer(aggregateValues)
	read := aggregate.Operations["Read"]
	if read.SuccessCount != 1 || read.FailureCount != 1 || read.ReadErrorCount != 5 || read.TotalDuration != 12*time.Millisecond || read.Recent.ProcessedCount != 2 || read.Recent.ReadErrorCount != 5 || read.UniqueReadErrorFileCount != 2 {
		t.Fatalf("reducer-owned cross-drive Read aggregate = %+v", read)
	}
	if len(aggregate.Operations) != 7 {
		t.Fatalf("aggregate operation set has %d entries, want all 7 operation categories", len(aggregate.Operations))
	}
}

func TestGetMetricsRequiresLiveContext(t *testing.T) {
	layer, err := New(NewRequest{
		Config:         Config{Disks: []DriveConfig{{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-metrics"}}},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	layer.scheduler = nil
	if _, err := layer.GetMetrics(GetMetricsRequest{}); err == nil {
		t.Fatal("expected nil context error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := layer.GetMetrics(GetMetricsRequest{Context: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context error = %v", err)
	}
}
