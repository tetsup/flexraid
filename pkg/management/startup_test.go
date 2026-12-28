package management

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/orchestration"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func TestManagementStartupLifecycleReachesReady(t *testing.T) {
	units := 0
	layer, err := New(NewRequest{
		Config: Config{Disks: []DriveConfig{{Root: "/data", Mountpoint: "/mnt/data", WWN: "wwn-test"}}},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) {
			units++
			return units == 2, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if layer.Phase() != LifecycleInitializing {
		t.Fatalf("initial phase = %v, want Initializing", layer.Phase())
	}
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := layer.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if layer.Phase() != LifecycleReady {
		t.Fatalf("final phase = %v, want Ready", layer.Phase())
	}
	if units != 2 {
		t.Fatalf("initialization units = %d, want 2", units)
	}
	if err := layer.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestManagementStartupFailureDoesNotReachReady(t *testing.T) {
	expected := errors.New("startup failed")
	layer, err := New(NewRequest{
		Config: Config{Disks: []DriveConfig{{Root: "/data", Mountpoint: "/mnt/data", WWN: "wwn-test"}}},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) {
			return true, expected
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := layer.WaitReady(ctx); !errors.Is(err, expected) {
		t.Fatalf("WaitReady error = %v, want %v", err, expected)
	}
	if layer.Phase() != LifecycleFailed {
		t.Fatalf("phase = %v, want Failed", layer.Phase())
	}
	if err := layer.Stop(ctx); err != nil {
		t.Fatalf("Stop after failed startup: %v", err)
	}
}

func TestLifecycleErrnoTracksEveryPhase(t *testing.T) {
	t.Run("initializing", func(t *testing.T) {
		continueInitialization := make(chan struct{})
		layer, err := New(NewRequest{
			Config: Config{Disks: []DriveConfig{{Root: "/data", Mountpoint: "/mnt/data", WWN: "wwn-test"}}},
			Initialization: InitializationTaskFunc(func(context.Context) (bool, error) {
				<-continueInitialization
				return true, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := layer.LifecycleErrno(); got != syscall.EBUSY {
			t.Fatalf("LifecycleErrno = %v, want EBUSY", got)
		}
		if err := layer.Start(); err != nil {
			t.Fatal(err)
		}
		close(continueInitialization)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := layer.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}
		if got := layer.LifecycleErrno(); got != 0 {
			t.Fatalf("Ready LifecycleErrno = %v, want success", got)
		}
		if err := layer.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("draining and maintenance", func(t *testing.T) {
		layer, err := New(NewRequest{
			Config:         Config{Disks: []DriveConfig{{Root: "/data", Mountpoint: "/mnt/data", WWN: "wwn-test"}}},
			Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := layer.Start(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := layer.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}

		foregroundStarted, finishForeground := make(chan struct{}), make(chan struct{})
		foreground, err := layer.scheduler.SubmitForeground(ctx, "foreground-test", func(context.Context) error {
			close(foregroundStarted)
			<-finishForeground
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		<-foregroundStarted
		exclusiveStarted, finishExclusive := make(chan struct{}), make(chan struct{})
		exclusive, err := layer.scheduler.SubmitExclusive(ctx, "exclusive-test", ExclusiveTaskFunc(func(context.Context) (bool, error) {
			close(exclusiveStarted)
			<-finishExclusive
			return true, nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		waitForLifecyclePhase(t, layer, LifecycleDraining)
		if got := layer.LifecycleErrno(); got != syscall.EBUSY {
			t.Fatalf("Draining LifecycleErrno = %v, want EBUSY", got)
		}
		close(finishForeground)
		if err := foreground.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		<-exclusiveStarted
		waitForLifecyclePhase(t, layer, LifecycleMaintenance)
		if got := layer.LifecycleErrno(); got != syscall.EBUSY {
			t.Fatalf("Maintenance LifecycleErrno = %v, want EBUSY", got)
		}
		close(finishExclusive)
		if err := exclusive.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		if got := layer.LifecycleErrno(); got != 0 {
			t.Fatalf("LifecycleErrno after maintenance = %v, want success", got)
		}
		if err := layer.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("failed", func(t *testing.T) {
		layer, err := New(NewRequest{
			Config: Config{Disks: []DriveConfig{{Root: "/data", Mountpoint: "/mnt/data", WWN: "wwn-test"}}},
			Initialization: InitializationTaskFunc(func(context.Context) (bool, error) {
				return true, errors.New("initialization failed")
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := layer.Start(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := layer.WaitReady(ctx); err == nil {
			t.Fatal("WaitReady succeeded after initialization failure")
		}
		if got := layer.LifecycleErrno(); got != syscall.EIO {
			t.Fatalf("Failed LifecycleErrno = %v, want EIO", got)
		}
		if err := layer.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func waitForLifecyclePhase(t *testing.T, layer *Management, want LifecyclePhase) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if layer.Phase() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("lifecycle phase = %v, want %v", layer.Phase(), want)
}

func TestBackgroundProcessesStartOnlyAfterReady(t *testing.T) {
	ioLayers := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ioLayers})
	if err != nil {
		t.Fatal(err)
	}
	created, err := orchestration.CreateRoot(orchestration.CreateRootRequest{
		Context: context.Background(), Distribution: distributed.Layer, Mode: 0755,
	})
	if err != nil {
		t.Fatal(err)
	}
	layer, err := New(NewRequest{
		Orchestration: created.Layer,
		Distribution:  distributed.Layer,
		IOs:           ioLayers,
		Config: Config{Disks: []DriveConfig{
			{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-test-1"},
			{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-test-2"},
		}},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) {
			return true, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := layer.StartBackgroundProcesses(context.Background()); err == nil {
		t.Fatal("background processes started before Management became Ready")
	}
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := layer.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if !layer.backgroundProcessesStarted {
		t.Fatal("Ready OnEnter did not start both cleanup workers")
	}
	if err := layer.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if layer.backgroundProcessesStarted {
		t.Fatal("Ready OnExit did not stop both cleanup workers")
	}
}

func TestBackgroundProcessStartStopTransitionsAreSerialized(t *testing.T) {
	layer, _ := newPublicAPIContractManagement(t)
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := layer.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}

	const operations = 16
	start := make(chan struct{})
	results := make(chan error, operations)
	var workers sync.WaitGroup
	for index := 0; index < operations; index++ {
		workers.Add(1)
		go func(index int) {
			defer workers.Done()
			<-start
			if index%2 == 0 {
				results <- layer.StartBackgroundProcesses(ctx)
				return
			}
			results <- layer.StopBackgroundProcesses(ctx)
		}(index)
	}
	close(start)
	workers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Errorf("concurrent worker lifecycle operation: %v", err)
		}
	}

	if err := layer.StopBackgroundProcesses(ctx); err != nil {
		t.Fatalf("final StopBackgroundProcesses: %v", err)
	}
	layer.stateMu.Lock()
	started := layer.backgroundProcessesStarted
	layer.stateMu.Unlock()
	if started {
		t.Fatal("background process state remained started after final stop")
	}
	if err := layer.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestMonitoringAPIsSeparateSummaryDetailsAndAudit(t *testing.T) {
	ctx := context.Background()
	ioLayers := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ioLayers})
	if err != nil {
		t.Fatal(err)
	}
	disks := []DriveConfig{
		{Root: ioLayers[0].RootPath(), Mountpoint: t.TempDir(), WWN: "wwn-test-1"},
		{Root: ioLayers[1].RootPath(), Mountpoint: t.TempDir(), WWN: "wwn-test-2"},
	}
	layer, err := New(NewRequest{Distribution: distributed.Layer, IOs: ioLayers, Config: Config{Disks: disks}, Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil })})
	if err != nil {
		t.Fatal(err)
	}

	status, err := layer.GetStatus(GetStatusRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if status.Lifecycle != LifecycleInitializing || status.Level != "" || status.Operations != nil || status.DistributionAvailable {
		t.Fatalf("initializing Status must contain only the Lifecycle phase: %+v", status)
	}
	if _, err := layer.GetDetailedStatus(GetDetailedStatusRequest{Context: ctx}); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("GetDetailedStatus during initialization error = %v, want EBUSY", err)
	}
	if _, err := layer.Inspect(InspectRequest{Context: ctx}); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("Inspect during initialization error = %v, want EBUSY", err)
	}
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	if err := layer.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := layer.Stop(ctx); err != nil {
			t.Errorf("stop Management: %v", err)
		}
	}()

	detailed, err := layer.GetDetailedStatus(GetDetailedStatusRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if len(detailed.Drives) != 2 {
		t.Fatalf("detailed drive count = %d", len(detailed.Drives))
	}
	if detailed.CapacityDriveCount != 0 || detailed.CapacityAggregate.TotalBytes != 0 {
		t.Fatalf("uninitialized I/O layers must not fabricate capacity observations: count=%d capacity=%+v", detailed.CapacityDriveCount, detailed.CapacityAggregate)
	}
	if len(detailed.IOMetricsAggregate.Operations) == 0 {
		t.Fatal("I/O metrics aggregate is empty")
	}
	for i, drive := range detailed.Drives {
		if drive.WWN != disks[i].WWN || !drive.IOMetricsAvailable {
			t.Fatalf("drive %d metrics: %+v", i, drive)
		}
		if drive.CapacityAvailable || drive.CapacityError == "" {
			t.Fatalf("drive %d capacity should be explicitly unavailable before device initialization: %+v", i, drive)
		}
		if drive.ControlState.OperationalState != DriveOperationalUnavailable || drive.ControlState.PlacementAvailableBytes != 0 {
			t.Fatalf("drive %d control state should be unavailable without initialized observations: %+v", i, drive.ControlState)
		}
	}

	audit, err := layer.Inspect(InspectRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if len(audit.Distribution.Objects) != 0 {
		t.Fatalf("empty Distribution audit returned objects: %+v", audit.Distribution.Objects)
	}
	if audit.NamespaceAvailable || audit.NamespaceError == "" {
		t.Fatalf("namespace availability: %+v", audit)
	}
	if len(audit.Drives) != 2 {
		t.Fatalf("audit drive count = %d", len(audit.Drives))
	}
	for index, drive := range audit.Drives {
		if drive.ControlState.OperationalState != DriveOperationalUnavailable || drive.ControlState.PlacementAvailableBytes != 0 {
			t.Fatalf("audit drive %d control state should be unavailable without initialized observations: %+v", index, drive.ControlState)
		}
	}
}

func TestInspectIncludesLogicalNamespaceSnapshot(t *testing.T) {
	ctx := context.Background()
	ioLayers := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ioLayers})
	if err != nil {
		t.Fatal(err)
	}
	root, err := orchestration.CreateRoot(orchestration.CreateRootRequest{Context: ctx, Distribution: distributed.Layer, Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	disks := []DriveConfig{
		{Root: ioLayers[0].RootPath(), Mountpoint: t.TempDir(), WWN: "wwn-audit-1"},
		{Root: ioLayers[1].RootPath(), Mountpoint: t.TempDir(), WWN: "wwn-audit-2"},
	}
	layer, err := New(NewRequest{Orchestration: root.Layer, Distribution: distributed.Layer, IOs: ioLayers, Config: Config{Disks: disks}})
	if err != nil {
		t.Fatal(err)
	}
	audit, err := layer.Inspect(InspectRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if !audit.NamespaceAvailable {
		t.Fatalf("namespace snapshot unavailable: %s", audit.NamespaceError)
	}
	if audit.LogicalCapacityAvailable || audit.LogicalCapacityError == "" {
		t.Fatalf("logical capacity must be explicitly unavailable without device observations: %+v", audit)
	}
	if audit.Drives[0].CapacityAvailable || audit.CapacityDriveCount != 0 {
		t.Fatalf("Metrics capacity must not fabricate device observations: %+v count=%d", audit.Drives[0], audit.CapacityDriveCount)
	}
	if !audit.Drives[0].CleanupPermissionsAvailable {
		t.Fatalf("cleanup policy unavailable: %+v", audit.Drives[0])
	}
	if audit.Namespace.RootID != root.RootID || len(audit.Namespace.Objects) != 1 {
		t.Fatalf("namespace audit: %+v", audit.Namespace)
	}
	if audit.Namespace.Objects[0].ObjectID != root.RootID || !audit.Namespace.Objects[0].Reachable {
		t.Fatalf("root object audit: %+v", audit.Namespace.Objects[0])
	}
}

// MetricsEventContractTest: distribution-orphan-changed
func TestInspectOrphanChunkCountUsesPerDriveAggregateOnce(t *testing.T) {
	ctx := context.Background()
	ioLayers := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	for index, ioLayer := range ioLayers {
		key := storage.FileKey{
			ObjectID: objectID, StripeVersion: 1, StripeID: storage.StripeID(index + 1),
			LayoutID: storage.LayoutID{Type: 'M', DriveCount: 2, Role: storage.ChunkRoleParity, Index: uint8(index + 1)},
		}
		// A malformed physical chunk is retained as one orphan during the
		// Distribution inventory scan.
		if _, err := ioLayer.Write(physicalio.WriteRequest{Context: ctx, Key: key, Data: []byte("orphan")}); err != nil {
			t.Fatal(err)
		}
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ioLayers})
	if err != nil {
		t.Fatal(err)
	}
	disks := []DriveConfig{
		{Root: ioLayers[0].RootPath(), Mountpoint: t.TempDir(), WWN: "wwn-orphan-1"},
		{Root: ioLayers[1].RootPath(), Mountpoint: t.TempDir(), WWN: "wwn-orphan-2"},
	}
	layer, err := New(NewRequest{
		Distribution: distributed.Layer, IOs: ioLayers, Config: Config{Disks: disks, DisableCleanupWorker: true},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	if err := layer.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	audit, err := layer.Inspect(InspectRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if len(audit.Distribution.OrphanChunks) != 2 || len(audit.Distribution.OrphanChunksByDrive) != 2 {
		t.Fatalf("Distribution orphan detail/summary = %d/%d, want 2/2", len(audit.Distribution.OrphanChunks), len(audit.Distribution.OrphanChunksByDrive))
	}
	for index, drive := range audit.Drives {
		if drive.OrphanChunkCount != 1 {
			t.Fatalf("drive %d OrphanChunkCount = %d, want 1 (details=%+v summary=%+v)", index, drive.OrphanChunkCount, audit.Distribution.OrphanChunks, audit.Distribution.OrphanChunksByDrive)
		}
	}
}

func TestSetDistributionStartsMetricsEventQueueBeforeOperations(t *testing.T) {
	ioLayers := make([]*physicalio.IO, 2)
	for index := range ioLayers {
		ioLayers[index] = physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ioLayers})
	if err != nil {
		t.Fatal(err)
	}
	layer, err := New(NewRequest{
		IOs:            ioLayers,
		Config:         Config{Disks: []DriveConfig{{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "queue-1"}, {Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "queue-2"}}},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return false, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := layer.SetDistribution(distributed.Layer); err != nil {
		t.Fatal(err)
	}
	if layer.metricsQueue == nil {
		t.Fatal("SetDistribution did not initialize Metrics queue and inventory")
	}
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := distributed.Layer.WriteStripeSet(distribution.WriteStripeSetRequest{
		Context: context.Background(), ObjectID: objectID, Version: 1, StripeIDs: []storage.StripeID{0},
		LoadStripe: func(context.Context, storage.StripeID) (distribution.WriteStripeRequest, error) {
			return distribution.WriteStripeRequest{Context: context.Background(), ObjectID: objectID, StripeID: 0, ChunkSize: 8, Layout: distribution.Layout{Type: distribution.LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("queued")}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := layer.metricsQueue.WaitIdle(ctx); err != nil {
		t.Fatalf("wait for Metrics reducer: %v", err)
	}
	snapshot, err := layer.metricsQueue.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Inventory.RegisteredPhysicalFileCount != 2 || snapshot.Inventory.Revision < 2 {
		t.Fatalf("Metrics inventory after source event: %+v", snapshot.Inventory)
	}
	layer.metricsQueue.Close()
	if err := layer.metricsQueue.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSetDistributionConnectsExistingOrchestrationGetMetricsToReducer(t *testing.T) {
	ctx := context.Background()
	ioLayers := make([]*physicalio.IO, 2)
	disks := make([]DriveConfig, len(ioLayers))
	for index := range ioLayers {
		root := t.TempDir()
		ioLayers[index] = physicalio.New(physicalio.NewRequest{Root: root}).Layer
		disks[index] = DriveConfig{Root: root, Mountpoint: t.TempDir(), WWN: fmt.Sprintf("wwn-metrics-connect-%d", index)}
	}
	distributed, err := distribution.New(distribution.NewRequest{Context: ctx, IOs: ioLayers})
	if err != nil {
		t.Fatal(err)
	}
	root, err := orchestration.CreateRoot(orchestration.CreateRootRequest{Context: ctx, Distribution: distributed.Layer, Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	layer, err := New(NewRequest{
		Orchestration:  root.Layer,
		IOs:            ioLayers,
		Config:         Config{Disks: disks},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return false, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := layer.SetDistribution(distributed.Layer); err != nil {
		t.Fatal(err)
	}
	if layer.metricsQueue == nil {
		t.Fatal("Metrics reducer queue was not initialized")
	}
	t.Cleanup(func() {
		layer.metricsQueue.Close()
		if err := layer.metricsQueue.Wait(context.Background()); err != nil {
			t.Errorf("wait for Metrics reducer: %v", err)
		}
	})
	if err := layer.metricsQueue.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	initial, err := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: ctx, Command: metrics.MetricsCommandRuntime})
	if err != nil {
		t.Fatalf("GetMetrics after late Distribution wiring: %v", err)
	}
	if initial.Runtime.NamespaceObjectCount != 1 {
		t.Fatalf("initial reducer Namespace count = %d, want root only", initial.Runtime.NamespaceObjectCount)
	}
	if _, err := root.Layer.Create(orchestration.CreateRequest{Context: ctx, ParentID: root.RootID, Name: "reducer-connected"}); err != nil {
		t.Fatal(err)
	}
	if err := layer.metricsQueue.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	updated, err := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: ctx, Command: metrics.MetricsCommandRuntime})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Runtime.NamespaceObjectCount != 2 || updated.Runtime.HeaderIndexEntries != 2 || updated.Runtime.DirectoryEntryCount != 1 {
		t.Fatalf("GetMetrics did not return post-event reducer aggregate: %+v", updated.Runtime)
	}
	operationSnapshot, err := layer.metricsQueue.GetOrchestrationSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if operationSnapshot.Operations[metrics.OperationCreate].SuccessCount != 1 {
		t.Fatalf("Reducer Operation counters = %+v", operationSnapshot.Operations)
	}
	if err := layer.metricsQueue.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	// Snapshot reads must not feed back into the operation counters.
	retained, err := layer.metricsQueue.GetOrchestrationSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := retained.Operations[metrics.OperationName("GetMetrics")]; exists {
		t.Fatalf("GetMetrics was incorrectly counted as an operation: %+v", retained.Operations)
	}
}
