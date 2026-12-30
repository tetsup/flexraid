package distribution

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/storage"
)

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
	attachDistributionMetricsReducer(t, created.Layer)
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

func TestDeleteObjectWaitsForPersistedVersionLock(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	for _, stripeID := range []storage.StripeID{0, 3} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("payload"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	key := stripeIDKey{objectID: objectID, stripeID: 3}
	unlockStripe, unlockMap := created.Layer.lockStripe(key, true)
	unlockMap()
	stripeLocked := true
	defer func() {
		if stripeLocked {
			unlockStripe()
		}
	}()
	unlockVersion := created.Layer.lockVersion(key, 1, true)
	locked := true
	defer func() {
		if locked {
			unlockVersion()
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, deleteErr := created.Layer.DeleteObject(DeleteObjectRequest{Context: ctx, ObjectID: objectID})
		done <- deleteErr
	}()
	select {
	case err := <-done:
		t.Fatalf("DeleteObject completed while Version lock was held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if !created.Layer.mapMu.TryLock() {
		t.Fatal("DeleteObject retained mapMu while waiting for a Version lock")
	}
	created.Layer.mapMu.Unlock()

	unlockVersion()
	locked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("DeleteObject did not resume after the Version lock was released")
	}
	unlockStripe()
	stripeLocked = false
	locations, err := created.Layer.ObjectDriveIndexes(ObjectDriveIndexesRequest{Context: ctx, ObjectID: objectID})
	if err != nil || len(locations.IOIndexes) != 0 {
		t.Fatalf("ObjectDriveIndexes after DeleteObject = %+v, %v", locations, err)
	}
	if _, err := created.Layer.ObjectWatermark(ObjectWatermarkRequest{Context: ctx, ObjectID: objectID}); !errors.Is(err, ErrStripeNotFound) {
		t.Fatalf("ObjectWatermark after DeleteObject = %v, want ErrStripeNotFound", err)
	}
}

// [DistributionStripePlacementRead]
func TestStripeMetadataAPIsUseOnlyDeclaredStripeLocks(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	for _, stripeID := range []storage.StripeID{0, 4} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("metadata"),
		}); err != nil {
			t.Fatal(err)
		}
	}

	operations := []struct {
		name    string
		stripe  storage.StripeID
		version storage.StripeVersion
		call    func() error
	}{
		{
			name: "GetStripeInfo", stripe: 4, version: 1,
			call: func() error {
				_, callErr := created.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: objectID, StripeID: 4})
				return callErr
			},
		},
		{
			name: "StripeIOIndexes", stripe: 4, version: 1,
			call: func() error {
				_, callErr := created.Layer.StripeIOIndexes(StripeIOIndexesRequest{Context: ctx, ObjectID: objectID, StripeID: 4})
				return callErr
			},
		},
		{
			name: "ObjectWatermark", stripe: 0, version: 1,
			call: func() error {
				_, callErr := created.Layer.ObjectWatermark(ObjectWatermarkRequest{Context: ctx, ObjectID: objectID})
				return callErr
			},
		},
	}

	for _, operation := range operations {
		t.Run(operation.name+"/Stripe", func(t *testing.T) {
			key := stripeIDKey{objectID: objectID, stripeID: operation.stripe}
			unlockStripe, unlockMap := created.Layer.lockStripe(key, true)
			unlockMap()
			stripeLocked := true
			defer func() {
				if stripeLocked {
					unlockStripe()
				}
			}()
			done := make(chan error, 1)
			go func() { done <- operation.call() }()
			select {
			case callErr := <-done:
				t.Fatalf("%s completed while its Stripe lock was held: %v", operation.name, callErr)
			case <-time.After(30 * time.Millisecond):
			}
			mapAcquired := make(chan struct{})
			go func() {
				created.Layer.mapMu.Lock()
				created.Layer.mapMu.Unlock()
				close(mapAcquired)
			}()
			select {
			case <-mapAcquired:
			case <-time.After(time.Second):
				t.Fatalf("%s retained mapMu while waiting for a Stripe lock", operation.name)
			}
			unlockStripe()
			stripeLocked = false
			select {
			case callErr := <-done:
				if callErr != nil {
					t.Fatal(callErr)
				}
			case <-time.After(time.Second):
				t.Fatalf("%s did not resume after its Stripe lock was released", operation.name)
			}
		})
		t.Run(operation.name+"/NoVersion", func(t *testing.T) {
			key := stripeIDKey{objectID: objectID, stripeID: operation.stripe}
			unlockVersion := created.Layer.lockVersion(key, operation.version, true)
			defer unlockVersion()
			done := make(chan error, 1)
			go func() { done <- operation.call() }()
			select {
			case callErr := <-done:
				if callErr != nil {
					t.Fatal(callErr)
				}
			case <-time.After(time.Second):
				t.Fatalf("%s unnecessarily waited for a Version lock", operation.name)
			}
		})
	}
}

// [DistributionReadOnlyMapSnapshot]
func TestReadOnlyMetadataAPIsShareDistributionMapReadLock(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	attachDistributionMetricsReducer(t, created.Layer)
	objectID := testObjectID()
	if _, err := created.Layer.ListObjects(ListObjectsRequest{}); err != nil {
		t.Fatalf("ListObjects with nil context: %v", err)
	}
	operations := []struct {
		name string
		call func() error
	}{
		{
			name: "ListObjects",
			call: func() error {
				_, callErr := created.Layer.ListObjects(ListObjectsRequest{Context: ctx})
				return callErr
			},
		},
		{
			name: "ListStripeInfos",
			call: func() error {
				_, callErr := created.Layer.ListStripeInfos(ListStripeInfosRequest{Context: ctx, ObjectID: objectID})
				return callErr
			},
		},
		{
			name: "ObjectDriveIndexes",
			call: func() error {
				_, callErr := created.Layer.ObjectDriveIndexes(ObjectDriveIndexesRequest{Context: ctx, ObjectID: objectID})
				return callErr
			},
		},
		{
			name: "GetMetricsSummary",
			call: func() error {
				_, callErr := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx, IncludeDetails: true})
				return callErr
			},
		},
	}

	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			created.Layer.mapMu.RLock()
			defer created.Layer.mapMu.RUnlock()
			done := make(chan error, 1)
			go func() { done <- operation.call() }()
			select {
			case callErr := <-done:
				if callErr != nil {
					t.Fatal(callErr)
				}
			case <-time.After(time.Second):
				t.Fatalf("%s blocked behind another map reader; expected shared read access", operation.name)
			}
		})
	}
}
