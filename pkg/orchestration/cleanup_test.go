package orchestration

import (
	"context"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
)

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
		distribution.WriteStripeRequest{Context: ctx, ObjectID: deletedID, StripeID: 1, ChunkSize: 4096, Layout: layout, IOIndexes: []int{0, 1}, Data: []byte("payload")},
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
	blocked, err := started.Layer.CleanupLocked(CleanupRequest{Context: ctx})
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
	cacheLock := stripeCacheLock(file, 0)
	file.mu.Lock()
	cacheLock.Lock()
	cleanupStarted := make(chan struct{})
	cleanupDone := make(chan struct{})
	var cleaned CleanupResponse
	var cleanupErr error
	go func() {
		close(cleanupStarted)
		cleaned, cleanupErr = started.Layer.CleanupLocked(CleanupRequest{Context: ctx})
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
		t.Fatal("cleanup completed while the Stripe Cache lock was held")
	case <-time.After(20 * time.Millisecond):
	}
	cacheLock.Unlock()
	select {
	case <-cleanupDone:
	case <-time.After(time.Second):
		t.Fatal("cleanup did not resume after the Stripe Cache lock was released")
	}
	if cleanupErr != nil {
		t.Fatal(cleanupErr)
	}
	if cleaned.DeletedObjects != 1 {
		t.Fatalf("deleted objects=%d", cleaned.DeletedObjects)
	}
	objects, err := restarted.Layer.ListObjects(distribution.ListObjectsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if len(objects.ObjectIDs) != 1 || objects.ObjectIDs[0] != rootID {
		t.Fatalf("unexpected remaining objects: %v", objects.ObjectIDs)
	}
}
