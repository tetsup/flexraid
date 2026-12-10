package orchestration

import (
	"context"
	"testing"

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
	cleaned, err := started.Layer.CleanupLocked(CleanupRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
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
