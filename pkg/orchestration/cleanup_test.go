package orchestration

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

func physicalFileCounts(t *testing.T, ios []*physicalio.IO) []int {
	t.Helper()
	counts := make([]int, len(ios))
	for drive, layer := range ios {
		err := filepath.WalkDir(layer.RootPath(), func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				if path == filepath.Join(layer.RootPath(), cfg.PreservationDirectory) {
					return filepath.SkipDir
				}
				return nil
			}
			counts[drive]++
			return nil
		})
		if err != nil {
			t.Fatalf("count physical files on drive %d: %v", drive, err)
		}
	}
	return counts
}

func assertObjectStripeVersions(t *testing.T, ioLayer *physicalio.IO, objectID shared.ObjectID, want map[storage.StripeID]map[storage.StripeVersion]struct{}) {
	t.Helper()
	got := make(map[storage.StripeID]map[storage.StripeVersion]struct{})
	_, err := ioLayer.ListChunks(physicalio.ListChunksRequest{Context: context.Background(), Callback: func(entry physicalio.ScanEntry) error {
		if entry.Key.ObjectID != objectID {
			return nil
		}
		if got[entry.Key.StripeID] == nil {
			got[entry.Key.StripeID] = make(map[storage.StripeVersion]struct{})
		}
		got[entry.Key.StripeID][entry.Key.StripeVersion] = struct{}{}
		return nil
	}})
	if err != nil {
		t.Fatalf("list Object %s physical chunks: %v", objectID, err)
	}
	if len(got) != len(want) {
		t.Fatalf("remaining Stripe IDs = %v, want %v", got, want)
	}
	for stripeID, versions := range want {
		actual := got[stripeID]
		if len(actual) != len(versions) {
			t.Fatalf("remaining versions for Stripe %d = %v, want %v", stripeID, actual, versions)
		}
		for version := range versions {
			if _, exists := actual[version]; !exists {
				t.Fatalf("Stripe %d Version %d was removed or missing; remaining=%v", stripeID, version, actual)
			}
		}
	}
}

func assertObjectStripeVersionCount(t *testing.T, ioLayer *physicalio.IO, objectID shared.ObjectID, stripeID storage.StripeID, want int) {
	t.Helper()
	versions := make(map[storage.StripeVersion]struct{})
	_, err := ioLayer.ListChunks(physicalio.ListChunksRequest{Context: context.Background(), Callback: func(entry physicalio.ScanEntry) error {
		if entry.Key.ObjectID == objectID && entry.Key.StripeID == stripeID {
			versions[entry.Key.StripeVersion] = struct{}{}
		}
		return nil
	}})
	if err != nil {
		t.Fatalf("list Object %s Stripe %d physical chunks: %v", objectID, stripeID, err)
	}
	if len(versions) != want {
		t.Fatalf("remaining versions for Stripe %d = %v, want %d versions", stripeID, versions, want)
	}
}

func assertPhysicalFileCounts(t *testing.T, ios []*physicalio.IO, want []int) {
	t.Helper()
	if len(ios) != len(want) {
		t.Fatalf("physical drive count = %d, want %d", len(ios), len(want))
	}
	for drive, layer := range ios {
		count := 0
		var paths []string
		err := filepath.WalkDir(layer.RootPath(), func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				if path == filepath.Join(layer.RootPath(), cfg.PreservationDirectory) {
					return filepath.SkipDir
				}
				return nil
			}
			count++
			relative, relErr := filepath.Rel(layer.RootPath(), path)
			if relErr != nil {
				return relErr
			}
			paths = append(paths, filepath.ToSlash(relative))
			return nil
		})
		if err != nil {
			t.Fatalf("walk physical drive %d: %v", drive, err)
		}
		if count != want[drive] {
			t.Errorf("physical files on drive %d = %d, want %d; remaining: %v", drive, count, want[drive], paths)
		}
	}
}

// MetricsContractTest: cleanup-candidate-file-changed
// MetricsContractTest: deletion-queue-entry-changed
func TestStartupRebuildsDeletionQueueAndCleanupDeletesObject(t *testing.T) {
	ctx := context.Background()
	ios := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	initial, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	deletedID := testID("22345678-9abc-4def-8abc-1234567890ab")
	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	deleted := testHeader(objectKindFile, deletedID, &rootID, nil, "deleted")
	deleted.Deleted = true
	headerData, err := deleted.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	rootData, err := root.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	layout := distribution.Layout{Type: distribution.LayoutMirror, NumChunks: 2}
	writeCommittedStripesForTest(t, initial.Layer, rootID, 1, distribution.WriteStripeRequest{
		Context: ctx, ObjectID: rootID, StripeID: 0, ChunkSize: 4096,
		Layout: layout, IOIndexes: []int{0, 1}, Data: rootData,
	})
	writeCommittedStripesForTest(t, initial.Layer, deletedID, 1,
		distribution.WriteStripeRequest{Context: ctx, ObjectID: deletedID, StripeID: 0, ChunkSize: 4096, Layout: layout, IOIndexes: []int{0, 1}, Data: headerData},
		distribution.WriteStripeRequest{Context: ctx, ObjectID: deletedID, StripeID: 1, ChunkSize: 4096, Layout: layout, IOIndexes: []int{0, 1}, Data: []byte("old-payload")},
	)
	writeCommittedStripesForTest(t, initial.Layer, deletedID, 2,
		distribution.WriteStripeRequest{Context: ctx, ObjectID: deletedID, StripeID: 0, ChunkSize: 4096, Layout: layout, IOIndexes: []int{0, 1}, Data: headerData},
		distribution.WriteStripeRequest{Context: ctx, ObjectID: deletedID, StripeID: 1, ChunkSize: 4096, Layout: layout, IOIndexes: []int{0, 1}, Data: []byte("latest-payload")},
	)
	restarted, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	started, err := New(NewRequest{Context: ctx, Distribution: restarted.Layer})
	if err != nil {
		t.Fatal(err)
	}
	if len(started.Layer.deletionQueue) != 1 {
		t.Fatalf("deletion queue has %d entries", len(started.Layer.deletionQueue))
	}
	permissionStore := shared.NewCleanupPermissionStore([]shared.DriveCleanupPermission{{}, {}})
	if err := started.Layer.SetCleanupPermissionStore(permissionStore); err != nil {
		t.Fatal(err)
	}
	blocked, err := started.Layer.Cleanup(CleanupRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if blocked.DeletedObjects != 0 || blocked.SkippedObjects != 1 {
		t.Fatalf("cleanup with denied drives = %+v; want one skipped Object", blocked)
	}
	if err := permissionStore.Replace([]shared.DriveCleanupPermission{{DeleteLogicalObjectsAllowed: true}, {DeleteLogicalObjectsAllowed: true}}); err != nil {
		t.Fatal(err)
	}
	file := &runtimeFile{
		objectID: deletedID,
		stripeCache: map[uint64]*stripeCacheEntry{
			0: {state: stripeCacheClean},
		},
	}
	started.Layer.objects[deletedID].file = file
	file.openCount = 1
	openHandleCleanup, err := started.Layer.Cleanup(CleanupRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if openHandleCleanup.DeletedObjects != 0 || openHandleCleanup.SkippedObjects != 1 {
		t.Fatalf("cleanup with an open handle = %+v; want the Object to be skipped", openHandleCleanup)
	}
	assertPhysicalFileCounts(t, ios, []int{5, 5})
	file.openCount = 0
	objectLock, lockErr := started.Layer.lockObjects(objectLockMemberRequest{id: deletedID, mode: objectLockExclusive})
	if lockErr != nil {
		t.Fatal(lockErr)
	}
	defer objectLock.Unlock()
	cacheLock := stripeCacheLock(file, 0)
	file.mu.Lock()
	cacheLock.Lock()
	cleanupStarted := make(chan struct{})
	cleanupDone := make(chan struct{})
	var cleaned CleanupResponse
	var cleanupErr error
	go func() {
		close(cleanupStarted)
		cleaned, cleanupErr = started.Layer.Cleanup(CleanupRequest{Context: ctx, MaxUnits: 1})
		close(cleanupDone)
	}()
	<-cleanupStarted
	select {
	case <-cleanupDone:
		t.Fatal("cleanup completed while the Object lock was held")
	case <-time.After(20 * time.Millisecond):
	}
	file.mu.Unlock()
	select {
	case <-cleanupDone:
	case <-time.After(time.Second):
		t.Fatal("cleanup waited for the Object or Stripe Cache lock despite zero open handles")
	}
	cacheLock.Unlock()
	if cleanupErr != nil {
		t.Fatal(cleanupErr)
	}
	if cleaned.DeletedObjects != 0 || cleaned.ProcessedUnits != 1 || !cleaned.MoreWork {
		t.Fatalf("first version cleanup = %+v; want one completed version and remaining work", cleaned)
	}
	assertPhysicalFileCounts(t, ios, []int{4, 4})
	assertObjectStripeVersionCount(t, ios[0], deletedID, 0, 2)
	assertObjectStripeVersionCount(t, ios[0], deletedID, 1, 1)
	second, err := started.Layer.Cleanup(CleanupRequest{Context: ctx, MaxUnits: 1})
	if err != nil {
		t.Fatal(err)
	}
	if second.DeletedObjects != 0 || second.ProcessedUnits != 1 || !second.MoreWork {
		t.Fatalf("second version cleanup = %+v; want one completed version and remaining work", second)
	}
	assertPhysicalFileCounts(t, ios, []int{3, 3})
	assertObjectStripeVersions(t, ios[0], deletedID, map[storage.StripeID]map[storage.StripeVersion]struct{}{
		0: {1: {}, 2: {}},
	})
	third, err := started.Layer.Cleanup(CleanupRequest{Context: ctx, MaxUnits: 1})
	if err != nil {
		t.Fatal(err)
	}
	if third.DeletedObjects != 0 || third.ProcessedUnits != 1 || !third.MoreWork {
		t.Fatalf("third version cleanup = %+v; want one completed version and remaining work", third)
	}
	assertPhysicalFileCounts(t, ios, []int{2, 2})
	assertObjectStripeVersions(t, ios[0], deletedID, map[storage.StripeID]map[storage.StripeVersion]struct{}{
		0: {2: {}},
	})
	fourth, err := started.Layer.Cleanup(CleanupRequest{Context: ctx, MaxUnits: 1})
	if err != nil {
		t.Fatal(err)
	}
	if fourth.DeletedObjects != 1 || fourth.ProcessedUnits != 1 || fourth.MoreWork {
		t.Fatalf("final version cleanup = %+v; want Object finalization", fourth)
	}
	assertObjectStripeVersions(t, ios[0], deletedID, nil)
	objects, err := restarted.Layer.ListObjects(distribution.ListObjectsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if len(objects.ObjectIDs) != 1 || objects.ObjectIDs[0] != rootID {
		t.Fatalf("unexpected remaining objects: %v", objects.ObjectIDs)
	}
	assertPhysicalFileCounts(t, ios, []int{1, 1})
}

func newPhysicalCleanupFixture(t *testing.T) (*Orchestration, []*physicalio.IO, shared.ObjectID) {
	t.Helper()
	ctx := context.Background()
	ios := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	fileID := testID("32345678-9abc-4def-8abc-1234567890ab")
	rootHeader := testHeader(objectKindDirectory, rootID, nil, nil, "")
	rootData, err := rootHeader.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	physicalLayout := distribution.Layout{Type: distribution.LayoutParity, NumChunks: 2}
	indexes := []int{0, 1, 2}
	writeCommittedStripesForTest(t, distributed.Layer, rootID, 1, distribution.WriteStripeRequest{
		Context: ctx, ObjectID: rootID, StripeID: 0, ChunkSize: 4096,
		Layout: physicalLayout, IOIndexes: indexes, Data: rootData,
	})
	fileHeader := testHeader(objectKindFile, fileID, &rootID, nil, "cleanup-target")
	fileHeader.Layout = layout{Mode: layoutModeStripe, ChunkSize: 4096, DataChunks: 2, ParityChunks: 1}
	fileHeader.Size = 8000 // Stripe 1 is inside the latest logical Header range.
	headerData, err := fileHeader.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		version storage.StripeVersion
		payload []byte
	}{{1, []byte("old-version")}, {2, []byte("current-version")}} {
		writeCommittedStripesForTest(t, distributed.Layer, fileID, item.version,
			distribution.WriteStripeRequest{Context: ctx, ObjectID: fileID, StripeID: 0, ChunkSize: 4096, Layout: physicalLayout, IOIndexes: indexes, Data: headerData},
			distribution.WriteStripeRequest{Context: ctx, ObjectID: fileID, StripeID: 1, ChunkSize: 4096, Layout: physicalLayout, IOIndexes: indexes, Data: item.payload},
		)
	}
	restarted, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	permissions := shared.NewCleanupPermissionStore([]shared.DriveCleanupPermission{
		{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true},
		{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true},
		{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true},
	})
	started, err := New(NewRequest{Context: ctx, Distribution: restarted.Layer, CleanupPermissions: permissions})
	if err != nil {
		t.Fatal(err)
	}
	attachMetricsEventReducerForTest(t, started.Layer)
	return started.Layer, ios, fileID
}

func TestCleanupDeletesOldStripeZeroVersionsForEveryObjectKind(t *testing.T) {
	fixture := newNamespaceFixture(t)
	directory, err := fixture.layer.Mkdir(MkdirRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "directory", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Create(CreateRequest{Context: context.Background(), ParentID: directory.ObjectID, Name: "child", Mode: 0644}); err != nil {
		t.Fatal(err)
	}

	symlink, err := fixture.layer.Symlink(SymlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "symlink", Target: "target"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Rename(RenameRequest{
		Context: context.Background(), SourceParentID: fixture.rootID, SourceName: "symlink",
		DestinationParentID: fixture.rootID, DestinationName: "renamed-symlink",
	}); err != nil {
		t.Fatal(err)
	}

	file, err := fixture.layer.Create(CreateRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "file", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	hardLink, err := fixture.layer.Link(LinkRequest{Context: context.Background(), SourceID: file.ObjectID, ParentID: fixture.rootID, Name: "hard-link"})
	if err != nil {
		t.Fatal(err)
	}
	hardLinkHeader := fixture.layer.getObject(hardLink.ObjectID).header
	hardLinkHeader.Ctime = hardLinkHeader.Ctime.Add(time.Second)
	if err := fixture.layer.persistObjectHeader(context.Background(), hardLinkHeader); err != nil {
		t.Fatalf("persist second HardLink Header version: %v", err)
	}

	restartedDistribution, err := distribution.New(distribution.NewRequest{IOs: fixture.ios})
	if err != nil {
		t.Fatal(err)
	}
	permissions := make([]shared.DriveCleanupPermission, len(fixture.ios))
	for index := range permissions {
		permissions[index] = shared.DriveCleanupPermission{
			DeleteDeprecatedVersionsAllowed: true,
			PreserveAbnormalDataAllowed:     true,
			DeleteLogicalObjectsAllowed:     true,
		}
	}
	restarted, err := New(NewRequest{
		Context: context.Background(), Distribution: restartedDistribution.Layer,
		CleanupPermissions: shared.NewCleanupPermissionStore(permissions),
	})
	if err != nil {
		t.Fatal(err)
	}
	layer := restarted.Layer
	attachMetricsEventReducerForTest(t, layer)

	for name, objectID := range map[string]shared.ObjectID{
		"Directory": directory.ObjectID,
		"Symlink":   symlink.ObjectID,
		"HardLink":  hardLink.ObjectID,
	} {
		inventory, err := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{
			Context: context.Background(), ObjectID: objectID,
		})
		if err != nil {
			t.Fatalf("list %s versions before cleanup: %v", name, err)
		}
		var oldStripe0, latestStripe0 bool
		for _, version := range inventory.Versions {
			if version.StripeID != 0 {
				continue
			}
			oldStripe0 = oldStripe0 || version.Version == 1
			latestStripe0 = latestStripe0 || version.Version == 2
		}
		if !oldStripe0 || !latestStripe0 {
			t.Fatalf("%s fixture does not have old and latest Stripe 0 versions: %+v", name, inventory.Versions)
		}
	}

	waitForMetricsEvents(t, layer)

	metrics, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatalf("get Cleanup candidate metrics: %v", err)
	}
	var candidateFiles uint64
	for _, candidate := range metrics.CleanupCandidates {
		if candidate.Method == distribution.CleanupMethodDeleteOldVersion {
			candidateFiles += candidate.FileCount
		}
	}
	if candidateFiles < 6 {
		t.Fatalf("old-version Cleanup candidate files = %d, want at least six Stripe 0 chunks across Directory, Symlink and HardLink", candidateFiles)
	}
	layer.cleanupCandidateMu.Lock()
	for name, objectID := range map[string]shared.ObjectID{
		"Directory": directory.ObjectID,
		"Symlink":   symlink.ObjectID,
		"HardLink":  hardLink.ObjectID,
	} {
		found := false
		for candidate := range layer.cleanupCandidates {
			if candidate.fileKey.ObjectID == objectID && candidate.fileKey.StripeID == 0 && candidate.fileKey.StripeVersion == 1 && candidate.method == distribution.CleanupMethodDeleteOldVersion {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("%s old Stripe 0 Version 1 was not added to the Cleanup candidate queue", name)
		}
	}
	layer.cleanupCandidateMu.Unlock()

	physicalCountsBefore := physicalFileCounts(t, fixture.ios)
	response, err := layer.Cleanup(CleanupRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if response.DeletedFiles == 0 {
		t.Fatalf("Cleanup deleted no physical files: %+v", response)
	}
	physicalCountsAfter := physicalFileCounts(t, fixture.ios)
	removedPhysicalFiles := false
	for drive := range physicalCountsBefore {
		if physicalCountsAfter[drive] < physicalCountsBefore[drive] {
			removedPhysicalFiles = true
		}
	}
	if !removedPhysicalFiles {
		t.Fatalf("Cleanup removed no physical files from drive roots: before=%v after=%v", physicalCountsBefore, physicalCountsAfter)
	}
	for name, objectID := range map[string]shared.ObjectID{
		"Directory": directory.ObjectID,
		"Symlink":   symlink.ObjectID,
		"HardLink":  hardLink.ObjectID,
	} {
		inventory, err := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{
			Context: context.Background(), ObjectID: objectID,
		})
		if err != nil {
			t.Fatalf("list %s versions after cleanup: %v", name, err)
		}
		for _, version := range inventory.Versions {
			if version.StripeID == 0 && version.Version < 2 {
				t.Errorf("%s old Stripe 0 Version %d remains after Cleanup", name, version.Version)
			}
		}
	}
}

func TestCleanupClassifiesPhysicalVersionsFromCachedWatermarkAndHeader(t *testing.T) {
	layer, ios, objectID := newPhysicalCleanupFixture(t)
	response, err := layer.Cleanup(CleanupRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if response.DeletedFiles != 6 {
		t.Fatalf("deleted physical files = %d, want old Version chunks on two Stripes and three drives", response.DeletedFiles)
	}
	inventory, err := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{
		Context: context.Background(), ObjectID: objectID,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range inventory.Versions {
		if version.Version == 1 {
			t.Errorf("old Version remains after Cleanup: %+v", version)
		}
		if version.Version == 2 && len(version.Locations) != 3 {
			t.Errorf("current Version locations = %d, want 3", len(version.Locations))
		}
	}
	if len(ios) != 3 {
		t.Fatalf("fixture drives = %d", len(ios))
	}
	assertPhysicalFileCounts(t, ios, []int{3, 3, 3})
}

func TestPhysicalCleanupWaitsForObjectLock(t *testing.T) {
	layer, _, objectID := newPhysicalCleanupFixture(t)
	file := layer.objects[objectID].file
	file.mu.Lock()
	cleanupDone := make(chan error, 1)
	go func() {
		_, err := layer.Cleanup(CleanupRequest{Context: context.Background()})
		cleanupDone <- err
	}()
	select {
	case err := <-cleanupDone:
		t.Fatalf("physical Cleanup completed while Object lock was held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	queueMutexAvailable := make(chan struct{})
	go func() {
		layer.cleanupCandidateMu.Lock()
		layer.cleanupCandidateMu.Unlock()
		close(queueMutexAvailable)
	}()
	select {
	case <-queueMutexAvailable:
	case <-time.After(time.Second):
		t.Fatal("Cleanup candidate queue mutex was retained while waiting for Object lock")
	}
	file.mu.Unlock()
	select {
	case err := <-cleanupDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("physical Cleanup did not resume after Object lock release")
	}
}

func TestCleanupAppliesDrivePermissionsInOrchestration(t *testing.T) {
	layer, ios, objectID := newPhysicalCleanupFixture(t)
	if err := layer.cleanupPermissionStore.Replace([]shared.DriveCleanupPermission{
		{DeleteDeprecatedVersionsAllowed: true},
		{},
		{DeleteDeprecatedVersionsAllowed: true},
	}); err != nil {
		t.Fatal(err)
	}
	response, err := layer.Cleanup(CleanupRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if response.DeletedFiles != 4 {
		t.Fatalf("deleted files = %d, want two old Stripes on the two permitted drives", response.DeletedFiles)
	}
	inventory, err := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{
		Context: context.Background(), ObjectID: objectID,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range inventory.Versions {
		if version.Version != 1 {
			continue
		}
		if len(version.Locations) != 1 || version.Locations[0].IOIndex != 1 {
			t.Errorf("denied drive's old Version locations = %+v; want only drive 1", version.Locations)
		}
	}
	assertPhysicalFileCounts(t, ios, []int{3, 5, 3})
}

func TestCleanupPreservesAbnormalPhysicalVersion(t *testing.T) {
	layer, ios, objectID := newPhysicalCleanupFixture(t)
	inventory, err := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{
		Context: context.Background(), ObjectID: objectID,
	})
	if err != nil {
		t.Fatal(err)
	}
	var abnormalKey storage.FileKey
	for _, version := range inventory.Versions {
		if version.StripeID == 1 && version.Version == 2 && len(version.Locations) > 0 {
			abnormalKey = version.Locations[0].Key
			abnormalKey.StripeVersion = 3
			break
		}
	}
	if abnormalKey.ObjectID == (shared.ObjectID{}) {
		t.Fatal("could not derive an abnormal physical FileKey")
	}
	if _, err := ios[0].Write(physicalio.WriteRequest{Context: context.Background(), Key: abnormalKey, Data: []byte("invalid chunk header")}); err != nil {
		t.Fatal(err)
	}
	restarted, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	permissions := shared.NewCleanupPermissionStore([]shared.DriveCleanupPermission{
		{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true},
		{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true},
		{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true},
	})
	restartedOrchestration, err := New(NewRequest{Context: context.Background(), Distribution: restarted.Layer, CleanupPermissions: permissions})
	if err != nil {
		t.Fatal(err)
	}
	layer = restartedOrchestration.Layer
	response, err := layer.Cleanup(CleanupRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if response.DeletedFiles != 6 {
		t.Fatalf("deleted files = %d, want only old Versions to be deleted", response.DeletedFiles)
	}
	relative, err := abnormalKey.Path()
	if err != nil {
		t.Fatal(err)
	}
	preserved := filepath.Join(ios[0].RootPath(), cfg.PreservationDirectory, filepath.Base(relative))
	if data, err := os.ReadFile(preserved); err != nil || string(data) != "invalid chunk header" {
		t.Fatalf("preserved abnormal data = %q, %v", data, err)
	}
	assertPhysicalFileCounts(t, ios, []int{3, 3, 3})
}

func TestCleanupRetainsObjectLockThroughPhysicalOperation(t *testing.T) {
	layer, _, objectID := newPhysicalCleanupFixture(t)
	file := layer.objects[objectID].file
	physicalOperation := layer.cleanupPhysicalVersion
	operationEntered := make(chan struct{})
	allowOperation := make(chan struct{})
	var once sync.Once
	layer.cleanupPhysicalVersion = func(request distribution.CleanupPhysicalVersionRequest) (distribution.CleanupPhysicalVersionResponse, error) {
		once.Do(func() { close(operationEntered) })
		<-allowOperation
		return physicalOperation(request)
	}
	cleanupDone := make(chan error, 1)
	go func() {
		_, err := layer.Cleanup(CleanupRequest{Context: context.Background()})
		cleanupDone <- err
	}()
	select {
	case <-operationEntered:
	case <-time.After(time.Second):
		t.Fatal("Cleanup did not reach the delegated physical operation")
	}
	objectLockAcquired := make(chan struct{})
	go func() {
		file.mu.Lock()
		file.mu.Unlock()
		close(objectLockAcquired)
	}()
	select {
	case <-objectLockAcquired:
		t.Fatal("Object lock was released before the physical operation completed")
	case <-time.After(30 * time.Millisecond):
	}
	close(allowOperation)
	select {
	case err := <-cleanupDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Cleanup did not complete after the physical operation returned")
	}
	select {
	case <-objectLockAcquired:
	case <-time.After(time.Second):
		t.Fatal("Object lock was not released after Cleanup completed")
	}
}

func TestCleanupBackgroundUnitKeepsContinuationStateInOrchestration(t *testing.T) {
	layer, ios, _ := newPhysicalCleanupFixture(t)
	first, err := layer.CleanupBackgroundUnit(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.ProcessedUnits != 1 || first.MoreWork {
		t.Fatalf("first Background Cleanup unit = %+v; want one completed Object unit", first)
	}
	assertPhysicalFileCounts(t, ios, []int{3, 3, 3})
	second, err := layer.CleanupBackgroundUnit(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.ProcessedUnits != 0 || second.MoreWork {
		t.Fatalf("post-drain probe = %+v; want no additional work", second)
	}
	third, err := layer.CleanupBackgroundUnit(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if third.ProcessedUnits != 0 || third.MoreWork {
		t.Fatalf("empty candidate rebuild = %+v; want no work", third)
	}
}

func TestOrchestrationMetricsOwnCleanupCandidateInventory(t *testing.T) {
	layer, _, _ := newPhysicalCleanupFixture(t)
	waitForMetricsEvents(t, layer)
	metrics, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if len(metrics.CleanupCandidates) != 3 {
		t.Fatalf("cleanup candidate metric groups = %d, want one DeleteOldVersion group per drive: %+v", len(metrics.CleanupCandidates), metrics.CleanupCandidates)
	}
	layer.cleanupCandidateMu.Lock()
	wantCandidateCount := uint64(len(layer.cleanupCandidates))
	layer.cleanupCandidateMu.Unlock()
	if metrics.RuntimeMemory.CleanupCandidateCount != wantCandidateCount || wantCandidateCount == 0 {
		t.Fatalf("initial Cleanup candidate count = %d, want %d", metrics.RuntimeMemory.CleanupCandidateCount, wantCandidateCount)
	}
	for _, candidate := range metrics.CleanupCandidates {
		if candidate.Method != distribution.CleanupMethodDeleteOldVersion || candidate.FileCount != 2 || candidate.FileBytes == 0 || candidate.ReclaimableBytes != candidate.FileBytes {
			t.Errorf("cleanup candidate metrics = %+v", candidate)
		}
	}
}

// MetricsEventContractTest: orchestration-cleanup-candidate-file-changed
func TestCleanupCandidateRemovalIgnoresStaleCleanupRevision(t *testing.T) {
	layer, _, _ := newPhysicalCleanupFixture(t)
	waitForMetricsEvents(t, layer)

	layer.cleanupCandidateMu.Lock()
	var candidate cleanupCandidateKey
	var revision uint64
	for key := range layer.cleanupCandidates {
		candidate = key
		revision = layer.cleanupCandidateRevisions[key]
		break
	}
	if revision == 0 {
		layer.cleanupCandidateMu.Unlock()
		t.Fatal("fixture did not seed a versioned Cleanup candidate")
	}
	// Model a concurrent eligibility refresh after Cleanup captured its work
	// snapshot but before it publishes completion for that old snapshot.
	newRevision := layer.nextCleanupCandidateRevisionLocked(candidate)
	layer.cleanupCandidateMu.Unlock()

	layer.removeCleanupCandidates([]cleanupCandidateRevision{{key: candidate, revision: revision}})

	layer.cleanupCandidateMu.Lock()
	_, stillPresent := layer.cleanupCandidates[candidate]
	gotRevision := layer.cleanupCandidateRevisions[candidate]
	layer.cleanupCandidateMu.Unlock()
	if !stillPresent || gotRevision != newRevision {
		t.Fatalf("stale cleanup completion removed refreshed candidate: present=%t revision=%d want=%d", stillPresent, gotRevision, newRevision)
	}
}

func TestCleanupCandidateFileFactsRefreshForOneObjectAfterSetAttr(t *testing.T) {
	layer, _, objectID := newPhysicalCleanupFixture(t)
	waitForMetricsEvents(t, layer)
	before, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if before.RuntimeMemory.CleanupCandidateCount == 0 {
		t.Fatal("fixture did not seed Cleanup candidate FileKeys")
	}

	shrunkSize := uint64(0)
	if _, err := layer.SetAttr(SetAttrRequest{Context: context.Background(), ObjectID: objectID, Size: &shrunkSize}); err != nil {
		t.Fatalf("SetAttr shrink: %v", err)
	}
	waitForMetricsEvents(t, layer)
	after, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if after.RuntimeMemory.CleanupCandidateCount <= before.RuntimeMemory.CleanupCandidateCount {
		t.Fatalf("candidate FileKey count did not reflect newly out-of-range physical files: before=%d after=%d", before.RuntimeMemory.CleanupCandidateCount, after.RuntimeMemory.CleanupCandidateCount)
	}
	layer.cleanupCandidateMu.Lock()
	localCount := uint64(len(layer.cleanupCandidates))
	indexCount := uint64(len(layer.cleanupCandidateKeysByObject[objectID]))
	layer.cleanupCandidateMu.Unlock()
	if after.RuntimeMemory.CleanupCandidateCount != localCount || localCount != indexCount {
		t.Fatalf("candidate identity indexes diverged: reducer=%d queue=%d object-index=%d", after.RuntimeMemory.CleanupCandidateCount, localCount, indexCount)
	}
}

func TestCleanupDeletesOldVersionsOutsideLatestHeaderRange(t *testing.T) {
	ctx := context.Background()
	ios := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	rootID := testID("42345678-9abc-4def-8abc-1234567890ab")
	fileID := testID("52345678-9abc-4def-8abc-1234567890ab")
	rootData, err := testHeader(objectKindDirectory, rootID, nil, nil, "").MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	physicalLayout := distribution.Layout{Type: distribution.LayoutParity, NumChunks: 2}
	indexes := []int{0, 1, 2}
	writeCommittedStripesForTest(t, distributed.Layer, rootID, 1, distribution.WriteStripeRequest{
		Context: ctx, ObjectID: rootID, StripeID: 0, ChunkSize: 4096, Layout: physicalLayout, IOIndexes: indexes, Data: rootData,
	})
	fileHeader := testHeader(objectKindFile, fileID, &rootID, nil, "shrunk-file")
	fileHeader.Layout = layout{Mode: layoutModeStripe, ChunkSize: 4096, DataChunks: 2, ParityChunks: 1}
	fileHeader.Size = 0 // Only Stripe 0 remains in the latest logical Header.
	headerData, err := fileHeader.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	writeCommittedStripesForTest(t, distributed.Layer, fileID, 1,
		distribution.WriteStripeRequest{Context: ctx, ObjectID: fileID, StripeID: 0, ChunkSize: 4096, Layout: physicalLayout, IOIndexes: indexes, Data: headerData},
		distribution.WriteStripeRequest{Context: ctx, ObjectID: fileID, StripeID: 2, ChunkSize: 4096, Layout: physicalLayout, IOIndexes: indexes, Data: []byte("outside-old")},
	)
	writeCommittedStripesForTest(t, distributed.Layer, fileID, 2,
		distribution.WriteStripeRequest{Context: ctx, ObjectID: fileID, StripeID: 0, ChunkSize: 4096, Layout: physicalLayout, IOIndexes: indexes, Data: headerData},
	)
	restarted, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	permissions := shared.NewCleanupPermissionStore([]shared.DriveCleanupPermission{
		{DeleteDeprecatedVersionsAllowed: true},
		{DeleteDeprecatedVersionsAllowed: true},
		{DeleteDeprecatedVersionsAllowed: true},
	})
	started, err := New(NewRequest{Context: ctx, Distribution: restarted.Layer, CleanupPermissions: permissions})
	if err != nil {
		t.Fatal(err)
	}
	response, err := started.Layer.Cleanup(CleanupRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if response.DeletedFiles != 6 {
		t.Fatalf("deleted files = %d, want old Stripe 0 and out-of-range Stripe 2 on all drives", response.DeletedFiles)
	}
	inventory, err := started.Layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: fileID})
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Versions) != 1 || inventory.Versions[0].StripeID != 0 || inventory.Versions[0].Version != 2 {
		t.Fatalf("physical inventory after shrink Cleanup = %+v", inventory.Versions)
	}
	assertPhysicalFileCounts(t, ios, []int{2, 2, 2})
}

func TestCleanupHonorsMaximumSafeObjectUnits(t *testing.T) {
	ctx := context.Background()
	ios := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	firstID := testID("22345678-9abc-4def-8abc-1234567890ab")
	secondID := testID("32345678-9abc-4def-8abc-1234567890ab")
	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	rootData, err := root.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	writeCommittedStripesForTest(t, distributed.Layer, rootID, 1, distribution.WriteStripeRequest{
		Context: ctx, ObjectID: rootID, StripeID: 0, ChunkSize: 4096,
		Layout:    distribution.Layout{Type: distribution.LayoutMirror, NumChunks: 2},
		IOIndexes: []int{0, 1}, Data: rootData,
	})
	for _, item := range []struct {
		id   shared.ObjectID
		name string
	}{{firstID, "first"}, {secondID, "second"}} {
		header := testHeader(objectKindFile, item.id, &rootID, nil, item.name)
		header.Deleted = true
		data, marshalErr := header.MarshalBinary()
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		writeCommittedStripesForTest(t, distributed.Layer, item.id, 1, distribution.WriteStripeRequest{
			Context: ctx, ObjectID: item.id, StripeID: 0, ChunkSize: 4096,
			Layout:    distribution.Layout{Type: distribution.LayoutMirror, NumChunks: 2},
			IOIndexes: []int{0, 1}, Data: data,
		})
	}

	restarted, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	permissions := shared.NewCleanupPermissionStore([]shared.DriveCleanupPermission{
		{DeleteLogicalObjectsAllowed: true},
		{DeleteLogicalObjectsAllowed: true},
	})
	started, err := New(NewRequest{Context: ctx, Distribution: restarted.Layer, CleanupPermissions: permissions})
	if err != nil {
		t.Fatal(err)
	}

	first, err := started.Layer.Cleanup(CleanupRequest{Context: ctx, MaxUnits: 1})
	if err != nil {
		t.Fatal(err)
	}
	if first.DeletedObjects != 1 || first.ProcessedUnits != 1 || !first.MoreWork {
		t.Fatalf("first bounded cleanup = %+v; want one processed/deleted Object and more work", first)
	}
	second, err := started.Layer.Cleanup(CleanupRequest{Context: ctx, MaxUnits: 1})
	if err != nil {
		t.Fatal(err)
	}
	if second.DeletedObjects != 1 || second.ProcessedUnits != 1 || second.MoreWork {
		t.Fatalf("second bounded cleanup = %+v; want one processed/deleted Object and no more work", second)
	}
}

func TestCleanupRejectsMissingPhysicalOperationWithoutPanic(t *testing.T) {
	layer, _, objectID := newPhysicalCleanupFixture(t)
	layer.cleanupPhysicalVersion = nil

	_, err := layer.Cleanup(CleanupRequest{Context: context.Background()})
	if err == nil || !strings.Contains(err.Error(), "physical Cleanup operation is not initialized") {
		t.Fatalf("Cleanup error = %v, want missing physical operation error", err)
	}

	group, lockErr := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockExclusive})
	if lockErr != nil {
		t.Fatalf("Object lock remained held after missing-operation error: %v", lockErr)
	}
	group.Unlock()
}

func TestCleanupBackgroundUnitPanicReleasesObjectLocksAndReportsStack(t *testing.T) {
	layer, _, objectID := newPhysicalCleanupFixture(t)
	var logOutput bytes.Buffer
	layer.logger = slog.New(slog.NewTextHandler(&logOutput, &slog.HandlerOptions{Level: slog.LevelError}))
	layer.objectLockDiagnostics.enabled = true
	layer.cleanupPhysicalVersion = func(distribution.CleanupPhysicalVersionRequest) (distribution.CleanupPhysicalVersionResponse, error) {
		panic("injected physical cleanup panic")
	}

	_, err := layer.CleanupBackgroundUnit(context.Background())
	if err == nil || !strings.Contains(err.Error(), "injected physical cleanup panic") {
		t.Fatalf("CleanupBackgroundUnit error = %v, want recovered injected panic", err)
	}
	if !strings.Contains(logOutput.String(), "Orchestration Cleanup background unit panicked") ||
		!strings.Contains(logOutput.String(), "injected physical cleanup panic") ||
		!strings.Contains(logOutput.String(), "cleanupPhysicalVersionsForObject") {
		t.Fatalf("panic log does not contain cause and stack: %s", logOutput.String())
	}

	acquired := make(chan struct{})
	go func() {
		group, lockErr := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockExclusive})
		if lockErr == nil {
			group.Unlock()
		}
		close(acquired)
	}()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("Object lock remained held after Cleanup panic")
	}

	fileLockAcquired := make(chan struct{})
	go func() {
		layer.objects[objectID].file.mu.Lock()
		layer.objects[objectID].file.mu.Unlock()
		close(fileLockAcquired)
	}()
	select {
	case <-fileLockAcquired:
	case <-time.After(time.Second):
		t.Fatal("File lock remained held after Cleanup panic")
	}

	layer.objectLockDiagnostics.mu.Lock()
	defer layer.objectLockDiagnostics.mu.Unlock()
	if len(layer.objectLockDiagnostics.groups) != 0 {
		t.Fatalf("Object lock diagnostic groups remained after Cleanup panic: %+v", layer.objectLockDiagnostics.groups)
	}
}
