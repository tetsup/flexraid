package distribution

import (
	"context"
	"errors"
	"testing"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func TestDeleteObjectsProcessesBatchAndHonorsDrivePermissions(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	permissions := shared.NewCleanupPermissionStore([]shared.DriveCleanupPermission{
		{DeleteLogicalObjectsAllowed: true},
		{DeleteLogicalObjectsAllowed: true},
	})
	if err := created.Layer.SetCleanupPermissionStore(permissions); err != nil {
		t.Fatal(err)
	}
	for _, stripeID := range []storage.StripeID{0, 1} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("data"),
		}); err != nil {
			t.Fatal(err)
		}
	}

	response, err := created.Layer.DeleteObjects(DeleteObjectsRequest{Context: ctx, ObjectIDs: []shared.ObjectID{objectID}})
	if err != nil {
		t.Fatal(err)
	}
	if response.DeletedFiles == 0 || response.SkippedObjects != 0 || len(response.DeletedObjectIDs) != 1 || response.DeletedObjectIDs[0] != objectID {
		t.Fatalf("DeleteObjects response = %+v", response)
	}
	if _, err := created.Layer.ListObjects(ListObjectsRequest{Context: ctx}); err != nil {
		t.Fatal(err)
	}
	objects, err := created.Layer.ObjectDriveIndexes(ObjectDriveIndexesRequest{Context: ctx, ObjectID: objectID})
	if err != nil || len(objects.IOIndexes) != 0 {
		t.Fatalf("ObjectDriveIndexes after deletion = %+v, %v", objects, err)
	}
}

func TestDeleteObjectsSkipsObjectsWithoutPermissionAndContinues(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 3)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	firstID := testObjectID()
	secondID := shared.ObjectID{0x22, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab}
	permissions := shared.NewCleanupPermissionStore([]shared.DriveCleanupPermission{
		{DeleteLogicalObjectsAllowed: false}, {DeleteLogicalObjectsAllowed: true}, {DeleteLogicalObjectsAllowed: true},
	})
	if err := created.Layer.SetCleanupPermissionStore(permissions); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		objectID shared.ObjectID
		indexes  []int
	}{{firstID, []int{0, 1}}, {secondID, []int{1, 2}}} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: item.objectID, StripeID: 0, ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: item.indexes, Data: []byte("data"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	response, err := created.Layer.DeleteObjects(DeleteObjectsRequest{Context: ctx, ObjectIDs: []shared.ObjectID{firstID, secondID}})
	if err != nil {
		t.Fatal(err)
	}
	if response.SkippedObjects != 1 || response.DeletedFiles == 0 || len(response.DeletedObjectIDs) != 1 || response.DeletedObjectIDs[0] != secondID {
		t.Fatalf("DeleteObjects response = %+v", response)
	}
	firstLocations, err := created.Layer.ObjectDriveIndexes(ObjectDriveIndexesRequest{Context: ctx, ObjectID: firstID})
	if err != nil || len(firstLocations.IOIndexes) != 2 {
		t.Fatalf("skipped object locations = %+v, %v; want retained physical data", firstLocations, err)
	}
	secondLocations, err := created.Layer.ObjectDriveIndexes(ObjectDriveIndexesRequest{Context: ctx, ObjectID: secondID})
	if err != nil || len(secondLocations.IOIndexes) != 0 {
		t.Fatalf("permitted object locations = %+v, %v; want deletion", secondLocations, err)
	}
}

func TestObjectDriveIndexesReturnsSortedPhysicalLocations(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 3)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	for _, indexes := range [][]int{{2, 0}, {1, 2}} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: 0, ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: indexes, Data: []byte("data"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	response, err := created.Layer.ObjectDriveIndexes(ObjectDriveIndexesRequest{Context: ctx, ObjectID: objectID})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.IOIndexes) != 3 || response.IOIndexes[0] != 0 || response.IOIndexes[1] != 1 || response.IOIndexes[2] != 2 {
		t.Fatalf("ObjectDriveIndexes = %v, want sorted union [0 1 2] across versions", response.IOIndexes)
	}
}

func TestObjectWatermarkReportsOnlyCommittedStripeZeroVersion(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	if _, err := created.Layer.ObjectWatermark(ObjectWatermarkRequest{Context: ctx, ObjectID: objectID}); !errors.Is(err, ErrStripeNotFound) {
		t.Fatalf("missing watermark error = %v, want ErrStripeNotFound", err)
	}
	_, err = created.Layer.WriteStripeSet(WriteStripeSetRequest{
		Context: ctx, ObjectID: objectID, Version: 1, StripeIDs: []storage.StripeID{0, 1},
		LoadStripe: func(_ context.Context, stripeID storage.StripeID) (WriteStripeRequest, error) {
			return WriteStripeRequest{
				StripeID: stripeID, ChunkSize: 16, Layout: Layout{Type: LayoutMirror, NumChunks: 2},
				IOIndexes: []int{0, 1}, Data: []byte("committed"),
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	response, err := created.Layer.ObjectWatermark(ObjectWatermarkRequest{Context: ctx, ObjectID: objectID})
	if err != nil || response.Version != 1 {
		t.Fatalf("ObjectWatermark = %+v, %v; want Version 1", response, err)
	}
}
