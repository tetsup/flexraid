package management

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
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
