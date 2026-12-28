package management

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/orchestration"
	"github.com/tetsup/flexraid/pkg/shared"
)

func TestManagementCleanupDrainsAllLogicalKindsBeforeMaintenance(t *testing.T) {
	ctx := context.Background()
	layer, rootID := newPublicAPIContractManagement(t)
	permissions := make([]shared.DriveCleanupPermission, len(layer.driveOrder))
	for index := range permissions {
		permissions[index] = shared.DriveCleanupPermission{
			DeleteDeprecatedVersionsAllowed: true,
			PreserveAbnormalDataAllowed:     true,
			DeleteLogicalObjectsAllowed:     true,
		}
	}
	if err := layer.cleanupPermissionStore.Replace(permissions); err != nil {
		t.Fatalf("enable Cleanup permissions: %v", err)
	}
	layer.scheduler = NewSchedulerWithLifecycleHooks(nil, BackgroundTaskFunc(layer.nextBackgroundUnit), layer.lifecycleHooks())
	if err := layer.Start(); err != nil {
		t.Fatalf("start Management: %v", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := layer.WaitReady(ctx); err != nil {
		t.Fatalf("wait for Management readiness: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := layer.Stop(stopCtx); err != nil {
			t.Errorf("stop Management: %v", err)
		}
	}()
	// File: create multiple committed Stripe 0 versions, then logically delete it.
	file, err := layer.Create(orchestration.CreateRequest{Context: ctx, ParentID: rootID, Name: "file-history", Mode: 0600})
	if err != nil {
		t.Fatalf("Create file: %v", err)
	}
	opened, err := layer.Open(orchestration.OpenRequest{Context: ctx, ObjectID: file.ObjectID, Flags: syscall.O_RDWR})
	if err != nil {
		t.Fatalf("Open file: %v", err)
	}
	for _, payload := range []string{"first-version", "second-version", "third-version"} {
		if _, err := layer.Write(orchestration.WriteRequest{Context: ctx, Handle: opened.Handle, ObjectID: file.ObjectID, Data: []byte(payload)}); err != nil {
			t.Fatalf("Write file version %q: %v", payload, err)
		}
		if _, err := layer.Fsync(orchestration.FsyncRequest{Context: ctx, Handle: opened.Handle}); err != nil {
			t.Fatalf("Fsync file version %q: %v", payload, err)
		}
	}
	if _, err := layer.Release(orchestration.ReleaseRequest{Context: ctx, Handle: opened.Handle}); err != nil {
		t.Fatalf("Release file: %v", err)
	}
	if _, err := layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: rootID, Name: "file-history"}); err != nil {
		t.Fatalf("Unlink file: %v", err)
	}

	// Directory: child entry mutations create Header history on the Directory.
	directory, err := layer.Mkdir(orchestration.MkdirRequest{Context: ctx, ParentID: rootID, Name: "directory-history", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	child, err := layer.Create(orchestration.CreateRequest{Context: ctx, ParentID: directory.ObjectID, Name: "child", Mode: 0600})
	if err != nil {
		t.Fatalf("Create directory child: %v", err)
	}
	if _, err := layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: directory.ObjectID, Name: "child"}); err != nil {
		t.Fatalf("Unlink directory child: %v", err)
	}
	if _, err := layer.Rmdir(orchestration.RmdirRequest{Context: ctx, ParentID: rootID, Name: "directory-history"}); err != nil {
		t.Fatalf("Rmdir: %v", err)
	}

	// Symlink: rename creates another persistent Header version.
	symlink, err := layer.Symlink(orchestration.SymlinkRequest{Context: ctx, ParentID: rootID, Name: "symlink-old", Target: "target"})
	if err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := layer.Rename(orchestration.RenameRequest{Context: ctx, SourceParentID: rootID, SourceName: "symlink-old", DestinationParentID: rootID, DestinationName: "symlink-new"}); err != nil {
		t.Fatalf("Rename symlink: %v", err)
	}
	if _, err := layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: rootID, Name: "symlink-new"}); err != nil {
		t.Fatalf("Unlink symlink: %v", err)
	}

	// HardLink: the alias is a distinct live Object backed by the File runtime.
	target, err := layer.Create(orchestration.CreateRequest{Context: ctx, ParentID: rootID, Name: "hardlink-target", Mode: 0600})
	if err != nil {
		t.Fatalf("Create HardLink target: %v", err)
	}
	alias, err := layer.Link(orchestration.LinkRequest{Context: ctx, SourceID: target.ObjectID, ParentID: rootID, Name: "hardlink-old"})
	if err != nil {
		t.Fatalf("Link: %v", err)
	}
	deletedAlias, err := layer.Link(orchestration.LinkRequest{Context: ctx, SourceID: target.ObjectID, ParentID: rootID, Name: "hardlink-deleted"})
	if err != nil {
		t.Fatalf("Link second alias: %v", err)
	}
	if _, err := layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: rootID, Name: "hardlink-deleted"}); err != nil {
		t.Fatalf("Unlink second HardLink alias: %v", err)
	}

	// Refresh Orchestration's candidate snapshot and wait for the real
	// Management dispatcher to process both physical history and logical
	// deletion queues. A prior no-work observation predating these mutations
	// is not evidence that the new work has drained.
	cleanupDeadline := time.Now().Add(10 * time.Second)
	for {
		inspection, metricsErr := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: ctx, Command: metrics.MetricsCommandInspect})
		if metricsErr != nil {
			t.Fatalf("inspect Cleanup queues: %v", metricsErr)
		}
		runtime, metricsErr := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: ctx, Command: metrics.MetricsCommandRuntime})
		if metricsErr != nil {
			t.Fatalf("inspect Runtime metrics: %v", metricsErr)
		}
		if len(inspection.CleanupCandidates) == 0 && runtime.Runtime.DeletionQueueEntries == 0 {
			break
		}
		if time.Now().After(cleanupDeadline) {
			t.Fatalf("Cleanup queues did not drain: deletion=%d candidates=%d; background=%+v", runtime.Runtime.DeletionQueueEntries, len(inspection.CleanupCandidates), layer.backgroundDispatcher.snapshotWorkerState())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Submitting Maintenance is a barrier: Scheduler drains accepted Background
	// units first, then prevents another Cleanup unit from starting.
	maintenanceStarted := make(chan struct{})
	maintenance, err := layer.scheduler.SubmitExclusive(ctx, "verify-cleanup-drained", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		if phase := layer.Phase(); phase != LifecycleMaintenance {
			return true, fmt.Errorf("Maintenance task started in lifecycle phase %v", phase)
		}
		close(maintenanceStarted)
		for _, item := range []struct {
			name string
			id   shared.ObjectID
		}{{"file", file.ObjectID}, {"directory", directory.ObjectID}, {"child", child.ObjectID}, {"symlink", symlink.ObjectID}, {"hardlink alias", deletedAlias.ObjectID}} {
			inventory, inventoryErr := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: item.id})
			if inventoryErr != nil {
				return true, fmt.Errorf("inspect deleted %s Object %s: %w", item.name, item.id, inventoryErr)
			}
			if len(inventory.Versions) != 0 {
				return true, fmt.Errorf("deleted %s Object %s retains %d physical versions: %+v", item.name, item.id, len(inventory.Versions), inventory.Versions)
			}
		}
		rootInventory, inventoryErr := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: rootID})
		if inventoryErr != nil {
			return true, fmt.Errorf("inspect root Directory: %w", inventoryErr)
		}
		if len(rootInventory.Versions) != 1 || rootInventory.Versions[0].StripeID != 0 {
			return true, fmt.Errorf("root Directory physical history = %+v; want only its latest Stripe 0 version; background=%+v", rootInventory.Versions, layer.backgroundDispatcher.snapshotWorkerState())
		}
		if _, err := layer.orchestration.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: target.ObjectID}); err != nil {
			return true, fmt.Errorf("HardLink backing File was not retained: %w", err)
		}
		targetInventory, inventoryErr := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: target.ObjectID})
		if inventoryErr != nil {
			return true, fmt.Errorf("inspect retained HardLink backing File: %w", inventoryErr)
		}
		if len(targetInventory.Versions) != 1 || targetInventory.Versions[0].StripeID != 0 {
			return true, fmt.Errorf("HardLink backing File history = %+v; want only its latest Stripe 0 version", targetInventory.Versions)
		}
		aliasInventory, inventoryErr := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: alias.ObjectID})
		if inventoryErr != nil {
			return true, fmt.Errorf("inspect retained HardLink Object: %w", inventoryErr)
		}
		if len(aliasInventory.Versions) != 1 || aliasInventory.Versions[0].StripeID != 0 {
			return true, fmt.Errorf("HardLink physical history = %+v; want only its latest Stripe 0 version", aliasInventory.Versions)
		}
		wantFiles := len(rootInventory.Versions[0].Locations) + len(targetInventory.Versions[0].Locations) + len(aliasInventory.Versions[0].Locations)
		gotFiles := 0
		for _, ioLayer := range layer.ios {
			walkErr := filepath.WalkDir(ioLayer.RootPath(), func(path string, entry os.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				if entry.IsDir() {
					return nil
				}
				gotFiles++
				return nil
			})
			if walkErr != nil {
				return true, fmt.Errorf("scan drive %s: %w", ioLayer.RootPath(), walkErr)
			}
		}
		if gotFiles != wantFiles {
			return true, fmt.Errorf("physical chunk files = %d, want %d files for the live root Header", gotFiles, wantFiles)
		}
		return true, nil
	}))
	if err != nil {
		t.Fatalf("submit Maintenance barrier: %v", err)
	}
	if err := maintenance.Wait(ctx); err != nil {
		t.Fatalf("Cleanup did not fully drain before Maintenance: %v", err)
	}
	select {
	case <-maintenanceStarted:
	default:
		t.Fatal("Maintenance verification task did not execute")
	}
}
