package distribution

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/storage"
)

func TestListObjectPhysicalVersionsAndCleanupExplicitVersion(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	request := WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 7, ChunkSize: 32,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("old"),
	}
	first, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, objectID)
	request.Data = []byte("current")
	second, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, objectID)

	inventory, err := created.Layer.ListObjectPhysicalVersions(ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: objectID})
	if err != nil {
		t.Fatal(err)
	}
	var stripeVersions []PhysicalVersionInfo
	for _, version := range inventory.Versions {
		if version.StripeID == request.StripeID {
			stripeVersions = append(stripeVersions, version)
		}
	}
	if len(stripeVersions) != 2 || stripeVersions[0].Version != first.Version || stripeVersions[1].Version != second.Version {
		t.Fatalf("physical Version inventory = %+v", stripeVersions)
	}
	if !stripeVersions[0].Recoverable || !stripeVersions[1].Recoverable {
		t.Fatalf("expected both physical Versions to be recoverable: %+v", stripeVersions)
	}

	result, err := created.Layer.CleanupPhysicalVersion(CleanupPhysicalVersionRequest{
		Context: ctx, IOIndex: 0, ObjectID: objectID, StripeID: request.StripeID,
		Version: first.Version, Method: CleanupMethodDeleteOldVersion,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.FilesProcessed != 1 {
		t.Fatalf("processed files = %d, want 1", result.FilesProcessed)
	}
	oldKey := storage.FileKey{ObjectID: objectID, StripeID: request.StripeID, StripeVersion: first.Version,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1}}
	if _, err := ios[0].Read(physicalio.ReadRequest{Context: ctx, Key: oldKey}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("explicitly selected old Version remains: %v", err)
	}
	oldKey.LayoutID.Index = 2
	if _, err := ios[1].Read(physicalio.ReadRequest{Context: ctx, Key: oldKey}); err != nil {
		t.Fatalf("unselected drive's old Version was changed: %v", err)
	}
	currentKey := oldKey
	currentKey.StripeVersion = second.Version
	currentKey.LayoutID.Index = 1
	if _, err := ios[0].Read(physicalio.ReadRequest{Context: ctx, Key: currentKey}); err != nil {
		t.Fatalf("current Version was changed: %v", err)
	}
}

func TestCleanupPhysicalVersionWaitsForVersionLockWithoutMapLock(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	request := WriteStripeRequest{Context: ctx, ObjectID: objectID, StripeID: 4, ChunkSize: 32,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("old")}
	first, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, objectID)
	request.Data = []byte("new")
	if _, err := created.Layer.writeStripe(request); err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, objectID)

	key := stripeIDKey{objectID: objectID, stripeID: request.StripeID}
	unlockVersion := created.Layer.lockVersion(key, first.Version, true)
	versionLocked := true
	defer func() {
		if versionLocked {
			unlockVersion()
		}
	}()
	done := make(chan error, 1)
	go func() {
		_, cleanupErr := created.Layer.CleanupPhysicalVersion(CleanupPhysicalVersionRequest{
			Context: ctx, IOIndex: 0, ObjectID: objectID, StripeID: request.StripeID,
			Version: first.Version, Method: CleanupMethodDeleteOldVersion,
		})
		done <- cleanupErr
	}()
	select {
	case err := <-done:
		t.Fatalf("CleanupPhysicalVersion did not wait for Version lock: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	mapAvailable := make(chan struct{})
	go func() {
		created.Layer.mapMu.RLock()
		created.Layer.mapMu.RUnlock()
		close(mapAvailable)
	}()
	select {
	case <-mapAvailable:
	case <-time.After(time.Second):
		t.Fatal("CleanupPhysicalVersion retained mapMu while waiting for Version lock")
	}
	unlockVersion()
	versionLocked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("CleanupPhysicalVersion did not resume after Version lock release")
	}
}
