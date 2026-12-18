package management

import (
	"context"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/orchestration"
	"github.com/tetsup/flexraid/pkg/shared"
)

func newPublicAPIContractManagement(t *testing.T) (*Management, shared.ObjectID) {
	return newPublicAPIContractManagementWithConfig(t, Config{})
}

func newPublicAPIContractManagementWithConfig(t *testing.T, config Config) (*Management, shared.ObjectID) {
	t.Helper()
	ctx := context.Background()
	ios := make([]*physicalio.IO, 4)
	disks := make([]DriveConfig, len(ios))
	for index := range ios {
		root := t.TempDir()
		ios[index] = physicalio.New(physicalio.NewRequest{Root: root}).Layer
		disks[index] = DriveConfig{Root: root, Mountpoint: t.TempDir(), WWN: "wwn-contract-" + string(rune('a'+index))}
	}
	distributed, err := distribution.New(distribution.NewRequest{Context: ctx, IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	root, err := orchestration.CreateRoot(orchestration.CreateRootRequest{
		Context: ctx, Distribution: distributed.Layer, Mode: 0755,
	})
	if err != nil {
		t.Fatal(err)
	}
	config.Disks = disks
	layer, err := New(NewRequest{
		Orchestration: root.Layer,
		Distribution:  distributed.Layer,
		IOs:           ios,
		Config:        config,
	})
	if err != nil {
		t.Fatal(err)
	}
	return layer, root.RootID
}

func TestReleaseCompletesAfterRequestContextCancellation(t *testing.T) {
	ctx := context.Background()
	layer, rootID := newPublicAPIContractManagement(t)
	layer.scheduler = NewScheduler(nil)
	if err := layer.Start(); err != nil {
		t.Fatalf("start Management: %v", err)
	}
	readyContext, cancelReady := context.WithTimeout(ctx, 3*time.Second)
	defer cancelReady()
	if err := layer.WaitReady(readyContext); err != nil {
		t.Fatalf("wait for Scheduler readiness: %v", err)
	}
	defer func() {
		stopContext, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := layer.Stop(stopContext); err != nil {
			t.Errorf("stop Management: %v", err)
		}
	}()

	created, err := layer.Create(orchestration.CreateRequest{Context: ctx, ParentID: rootID, Name: "cancelled-release", Mode: 0600})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	opened, err := layer.Open(orchestration.OpenRequest{Context: ctx, ObjectID: created.ObjectID, Flags: syscall.O_RDWR})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	releaseContext, cancelRelease := context.WithCancel(ctx)
	cancelRelease()
	if _, err := layer.Release(orchestration.ReleaseRequest{Context: releaseContext, Handle: opened.Handle}); err != nil {
		t.Fatalf("Release after request cancellation: %v", err)
	}
}

func TestManagementPublicFilesystemAPIsDelegateWithConsistentState(t *testing.T) {
	ctx := context.Background()
	layer, rootID := newPublicAPIContractManagement(t)

	created, err := layer.Create(orchestration.CreateRequest{Context: ctx, ParentID: rootID, Name: "file", Mode: 0644})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := layer.Lookup(orchestration.LookupRequest{Context: ctx, ParentID: rootID, Name: "file"}); err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if _, err := layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: created.ObjectID}); err != nil {
		t.Fatalf("GetAttr: %v", err)
	}
	if _, err := layer.ReadDir(orchestration.ReadDirRequest{Context: ctx, ObjectID: rootID}); err != nil {
		t.Fatalf("ReadDir: %v", err)
	}

	opened, err := layer.Open(orchestration.OpenRequest{Context: ctx, ObjectID: created.ObjectID, Flags: syscall.O_RDWR})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := layer.Write(orchestration.WriteRequest{Context: ctx, Handle: opened.Handle, ObjectID: created.ObjectID, Data: []byte("management api")}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	read, err := layer.Read(orchestration.ReadRequest{Context: ctx, Handle: opened.Handle, ObjectID: created.ObjectID, Size: 64})
	if err != nil || string(read.Data) != "management api" {
		t.Fatalf("Read = %q, %v", read.Data, err)
	}
	if _, err := layer.Fsync(orchestration.FsyncRequest{Context: ctx, Handle: opened.Handle}); err != nil {
		t.Fatalf("Fsync: %v", err)
	}
	if _, err := layer.Flush(orchestration.FlushRequest{Context: ctx, Handle: opened.Handle}); err != nil {
		t.Fatalf("Flush after Fsync: %v", err)
	}
	if _, err := layer.Truncate(orchestration.TruncateRequest{Context: ctx, Handle: opened.Handle, ObjectID: created.ObjectID, Size: 4}); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	mode := uint32(0600)
	if _, err := layer.SetAttr(orchestration.SetAttrRequest{Context: ctx, ObjectID: created.ObjectID, Mode: &mode}); err != nil {
		t.Fatalf("SetAttr: %v", err)
	}
	attributes, err := layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: created.ObjectID})
	if err != nil {
		t.Fatalf("GetAttr after SetAttr: %v", err)
	}
	if attributes.Attributes.Size != 4 || attributes.Attributes.Mode != mode {
		t.Fatalf("attributes after Truncate / SetAttr = %+v; want size 4 and mode %#o", attributes.Attributes, mode)
	}
	if _, err := layer.Fsync(orchestration.FsyncRequest{Context: ctx, Handle: opened.Handle}); err != nil {
		t.Fatalf("Fsync after Truncate / SetAttr: %v", err)
	}
	truncated, err := layer.Read(orchestration.ReadRequest{Context: ctx, Handle: opened.Handle, ObjectID: created.ObjectID, Size: 64})
	if err != nil || string(truncated.Data) != "mana" {
		t.Fatalf("Read after Truncate = %q, %v; want \"mana\"", truncated.Data, err)
	}
	if _, err := layer.Release(orchestration.ReleaseRequest{Context: ctx, Handle: opened.Handle}); err != nil {
		t.Fatalf("Release: %v", err)
	}

	if _, err := layer.Link(orchestration.LinkRequest{Context: ctx, SourceID: created.ObjectID, ParentID: rootID, Name: "hard-link"}); err != nil {
		t.Fatalf("Link: %v", err)
	}
	if _, err := layer.Rename(orchestration.RenameRequest{Context: ctx, SourceParentID: rootID, SourceName: "hard-link", DestinationParentID: rootID, DestinationName: "renamed-link"}); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if _, err := layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: rootID, Name: "renamed-link"}); err != nil {
		t.Fatalf("Unlink: %v", err)
	}

	if _, err := layer.Mkdir(orchestration.MkdirRequest{Context: ctx, ParentID: rootID, Name: "directory", Mode: 0755}); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if _, err := layer.Rmdir(orchestration.RmdirRequest{Context: ctx, ParentID: rootID, Name: "directory"}); err != nil {
		t.Fatalf("Rmdir: %v", err)
	}

	symlink, err := layer.Symlink(orchestration.SymlinkRequest{Context: ctx, ParentID: rootID, Name: "symbolic-link", Target: "../target"})
	if err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	linkTarget, err := layer.ReadLink(orchestration.ReadLinkRequest{Context: ctx, ObjectID: symlink.ObjectID})
	if err != nil || linkTarget.Target != "../target" {
		t.Fatalf("ReadLink = %+v, %v", linkTarget, err)
	}
	if _, err := layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: rootID, Name: "symbolic-link"}); err != nil {
		t.Fatalf("Unlink symlink: %v", err)
	}

	if _, err := layer.StatFs(orchestration.StatFsRequest{Context: ctx}); err != nil {
		t.Fatalf("StatFs: %v", err)
	}
	if _, err := layer.StartTrace(StartTraceRequest{Context: ctx}); err != nil {
		t.Fatalf("StartTrace: %v", err)
	}
	if _, err := layer.GetTrace(GetTraceRequest{Context: ctx}); err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if _, err := layer.StopTrace(StopTraceRequest{Context: ctx}); err != nil {
		t.Fatalf("StopTrace: %v", err)
	}
}

func TestManagementRegistersBackgroundWorkersBeforeSchedulerStart(t *testing.T) {
	layer := &Management{
		backgroundDispatcher: NewBackgroundDispatcher(),
		scheduler:            NewScheduler(nil),
	}
	worker := BackgroundWorkerFunc(func(context.Context) (bool, error) { return false, nil })
	if err := layer.RegisterBackgroundWorker("writeback", BackgroundPriorityWriteback, worker); err != nil {
		t.Fatalf("RegisterBackgroundWorker before Scheduler.Start: %v", err)
	}
	if len(layer.backgroundDispatcher.workers) != 1 || layer.backgroundDispatcher.workers[0].id != "writeback" {
		t.Fatalf("registered workers = %+v", layer.backgroundDispatcher.workers)
	}
}

func TestManagementRejectsBackgroundWorkerRegistrationAfterSchedulerStart(t *testing.T) {
	scheduler := NewScheduler(nil)
	layer := &Management{
		scheduler:            scheduler,
		backgroundDispatcher: NewBackgroundDispatcher(),
	}
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}
	worker := BackgroundWorkerFunc(func(context.Context) (bool, error) { return false, nil })
	if err := layer.RegisterBackgroundWorker("late", BackgroundPriorityCleanup, worker); err == nil {
		t.Fatal("RegisterBackgroundWorker accepted registration after Lifecycle Ready")
	}
	stopAndWaitScheduler(t, scheduler)
}

func TestManagementSetsBackgroundPriorityPolicy(t *testing.T) {
	layer := &Management{backgroundDispatcher: NewBackgroundDispatcher()}
	policy := func(metrics []BackgroundWorkerMetrics) map[BackgroundWorkerID]int {
		return map[BackgroundWorkerID]int{"cleanup": 1}
	}
	if err := layer.SetBackgroundPriorityPolicy(policy); err != nil {
		t.Fatalf("SetBackgroundPriorityPolicy: %v", err)
	}
	if err := layer.SetBackgroundPriorityPolicy(nil); err != nil {
		t.Fatalf("SetBackgroundPriorityPolicy(nil): %v", err)
	}
}

func TestManagementCanDisableOrchestrationCleanupWorker(t *testing.T) {
	ctx := context.Background()
	layer, _ := newPublicAPIContractManagementWithConfig(t, Config{DisableCleanupWorker: true})
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	readyCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := layer.WaitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	if err := layer.StartBackgroundProcesses(ctx); err != nil {
		t.Fatalf("StartBackgroundProcesses: %v", err)
	}
	status, err := layer.GetStatus(GetStatusRequest{Context: ctx})
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if status.CleanupWorkersStarted {
		t.Fatal("CleanupWorkersStarted = true while Cleanup worker is disabled")
	}
	if len(layer.backgroundDispatcher.workers) != 1 || layer.backgroundDispatcher.workers[0].id != orchestrationWritebackWorkerID ||
		layer.backgroundDispatcher.workers[0].priority != BackgroundPriorityWriteback {
		t.Fatalf("registered Background workers = %+v while Cleanup is disabled; want Writeback only", layer.backgroundDispatcher.workers)
	}
	if status.Level != StatusHealthy {
		t.Fatalf("status level = %q while Cleanup worker is intentionally disabled; want healthy", status.Level)
	}
	if err := layer.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestManagementBackgroundDispatcherCommitsDirtyObjectsBeforeCleanup(t *testing.T) {
	ctx := context.Background()
	layer, rootID := newPublicAPIContractManagement(t)
	created, err := layer.Create(orchestration.CreateRequest{Context: ctx, ParentID: rootID, Name: "background-writeback", Mode: 0600})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	opened, err := layer.Open(orchestration.OpenRequest{Context: ctx, ObjectID: created.ObjectID, Flags: syscall.O_RDWR})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := layer.Write(orchestration.WriteRequest{Context: ctx, Handle: opened.Handle, ObjectID: created.ObjectID, Data: []byte("dirty")}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := layer.StartBackgroundProcesses(ctx); err != nil {
		t.Fatalf("StartBackgroundProcesses: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := layer.StopBackgroundProcesses(stopCtx); err != nil {
			t.Errorf("StopBackgroundProcesses: %v", err)
		}
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		metrics, err := layer.GetMetrics(GetMetricsRequest{Context: ctx})
		if err != nil {
			t.Fatalf("GetMetrics: %v", err)
		}
		for _, worker := range metrics.BackgroundWorkers {
			if worker.ID == orchestrationWritebackWorkerID && worker.CompletedUnits > 0 {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("Background dispatcher did not commit the Dirty Object")
}

func TestManagementOrchestrationCleanupWorkerLifecycle(t *testing.T) {
	ctx := context.Background()
	layer, _ := newPublicAPIContractManagement(t)
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	readyCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := layer.WaitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	if err := layer.StartBackgroundProcesses(ctx); err != nil {
		t.Fatalf("StartBackgroundProcesses: %v", err)
	}
	if len(layer.backgroundDispatcher.workers) != 2 ||
		layer.backgroundDispatcher.workers[0].id != orchestrationWritebackWorkerID ||
		layer.backgroundDispatcher.workers[0].priority != BackgroundPriorityWriteback ||
		layer.backgroundDispatcher.workers[1].id != orchestrationCleanupWorkerID ||
		layer.backgroundDispatcher.workers[1].priority != BackgroundPriorityCleanup {
		t.Fatalf("registered Background workers = %+v; want Writeback followed by Orchestration Cleanup", layer.backgroundDispatcher.workers)
	}
	if err := layer.StopBackgroundProcesses(ctx); err != nil {
		t.Fatalf("StopBackgroundProcesses: %v", err)
	}
	if err := layer.StopBackgroundProcesses(ctx); err != nil {
		t.Fatalf("StopBackgroundProcesses after worker stop: %v", err)
	}
	if err := layer.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// [ExecutionSchedulerContract]
func TestRunForegroundGroupsNestedManagementAPICalls(t *testing.T) {
	ctx := context.Background()
	ios := make([]*physicalio.IO, 4)
	disks := make([]DriveConfig, len(ios))
	for index := range ios {
		root := t.TempDir()
		ios[index] = physicalio.New(physicalio.NewRequest{Root: root}).Layer
		disks[index] = DriveConfig{Root: root, Mountpoint: t.TempDir(), WWN: "wwn-foreground-" + string(rune('a'+index))}
	}
	distributed, err := distribution.New(distribution.NewRequest{Context: ctx, IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	root, err := orchestration.CreateRoot(orchestration.CreateRootRequest{Context: ctx, Distribution: distributed.Layer, Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	layer, err := New(NewRequest{
		Orchestration: root.Layer,
		Distribution:  distributed.Layer,
		IOs:           ios,
		Config:        Config{Disks: disks, DisableCleanupWorker: true},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) {
			return true, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(ctx, 3*time.Second)
	defer cancelReady()
	if err := layer.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stopContext, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := layer.Stop(stopContext); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()

	err = layer.RunForeground(ctx, func(foregroundContext context.Context) error {
		assertSingleForeground := func(stage string) error {
			layer.scheduler.admissionMu.Lock()
			defer layer.scheduler.admissionMu.Unlock()
			if layer.scheduler.foregroundActive != 1 || layer.scheduler.foregroundWaiting != 0 {
				return fmt.Errorf("%s: foreground active=%d waiting=%d; want 1 active and 0 waiting", stage, layer.scheduler.foregroundActive, layer.scheduler.foregroundWaiting)
			}
			return nil
		}
		if err := assertSingleForeground("before nested API"); err != nil {
			return err
		}
		if _, err := layer.GetAttr(orchestration.GetAttrRequest{Context: foregroundContext, ObjectID: root.RootID}); err != nil {
			return err
		}
		return assertSingleForeground("after nested API")
	})
	if err != nil {
		t.Fatal(err)
	}
}
