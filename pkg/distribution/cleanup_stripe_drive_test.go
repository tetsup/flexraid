package distribution

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

func TestCleanupStripeDriveProcessesOnlyOneOldVersionFile(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	id := testObjectID()
	request := WriteStripeRequest{
		Context: ctx, ObjectID: id, StripeID: 8, ChunkSize: 32,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("version one"),
	}
	first, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, id)
	request.Data = []byte("version two")
	second, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, id)
	request.Data = []byte("version three")
	third, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, id)

	oldestKey := storage.FileKey{
		ObjectID: id, StripeVersion: first.Version, StripeID: request.StripeID,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1},
	}
	secondKey := oldestKey
	secondKey.StripeVersion = second.Version
	currentKey := oldestKey
	currentKey.StripeVersion = third.Version

	result, err := created.Layer.CleanupStripeDrive(CleanupStripeDriveRequest{
		Context: ctx, IOIndex: 0, ObjectID: id, StripeID: request.StripeID, Method: CleanupMethodDeleteOldVersion,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.FilesProcessed != 1 || result.Key != oldestKey {
		t.Fatalf("cleanup result = %+v, want exactly oldest file %v", result, oldestKey)
	}
	if _, err := ios[0].Read(physicalio.ReadRequest{Context: ctx, Key: oldestKey}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oldest version remains on selected drive: %v", err)
	}
	if _, err := ios[0].Read(physicalio.ReadRequest{Context: ctx, Key: secondKey}); err != nil {
		t.Fatalf("second old version was also processed: %v", err)
	}
	if _, err := ios[0].Read(physicalio.ReadRequest{Context: ctx, Key: currentKey}); err != nil {
		t.Fatalf("current version was removed: %v", err)
	}
	oldestKeyOnDrive1 := oldestKey
	oldestKeyOnDrive1.LayoutID.Index = 2
	if _, err := ios[1].Read(physicalio.ReadRequest{Context: ctx, Key: oldestKeyOnDrive1}); err != nil {
		t.Fatalf("old version on unselected drive was changed: %v", err)
	}
	if candidates := cleanupCandidatesForStripe(created.Layer.cleanupCandidates(), request.StripeID); len(candidates) != 2 {
		t.Fatalf("remaining candidates = %+v; want one candidate per drive for remaining old versions", candidates)
	}
}

func TestCleanupStripeDrivePreservesOneAbnormalUnreadableChunk(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	id := testObjectID()
	currentKey := storage.FileKey{
		ObjectID: id, StripeVersion: 1, StripeID: 9,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1},
	}
	if _, err := ios[0].Write(physicalio.WriteRequest{Context: ctx, Key: currentKey, Data: encodeChunk(4, []byte("good"))}); err != nil {
		t.Fatal(err)
	}
	if _, err := ios[1].Write(physicalio.WriteRequest{Context: ctx, Key: storage.FileKey{
		ObjectID: id, StripeVersion: 1, StripeID: 9,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 2},
	}, Data: encodeChunk(4, []byte("good"))}); err != nil {
		t.Fatal(err)
	}
	abnormalKey := currentKey
	abnormalKey.LayoutID.Index = 3 // Invalid layout entry at the committed Version.
	if _, err := ios[0].Write(physicalio.WriteRequest{Context: ctx, Key: abnormalKey, Data: []byte("bad")}); err != nil {
		t.Fatal(err)
	}

	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, id)
	candidates := created.Layer.cleanupCandidates()
	if len(candidates) != 1 || candidates[0].ioIndex != 0 || candidates[0].method != CleanupMethodPreserveAbnormal {
		t.Fatalf("startup cleanup candidates = %+v; orphans = %+v", candidates, created.Layer.orphans[id])
	}
	metrics, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if len(metrics.CleanupCandidates) != 1 ||
		metrics.CleanupCandidates[0].Method != CleanupMethodPreserveAbnormal ||
		metrics.CleanupCandidates[0].FileCount != 1 ||
		metrics.CleanupCandidates[0].FileBytes == 0 ||
		metrics.CleanupCandidates[0].ReclaimableBytes != 0 {
		t.Fatalf("abnormal cleanup metrics = %+v", metrics.CleanupCandidates)
	}
	result, err := created.Layer.CleanupStripeDrive(CleanupStripeDriveRequest{
		Context: ctx, IOIndex: 0, ObjectID: id, StripeID: 9, Method: CleanupMethodPreserveAbnormal,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.FilesProcessed != 1 || result.Key != abnormalKey {
		t.Fatalf("cleanup result = %+v, want one preserved file", result)
	}
	relative, err := abnormalKey.Path()
	if err != nil {
		t.Fatal(err)
	}
	preserved := filepath.Join(ios[0].RootPath(), config.PreservationDirectory, filepath.Base(relative))
	if data, err := os.ReadFile(preserved); err != nil || string(data) != "bad" {
		t.Fatalf("preserved data = %q, %v", data, err)
	}
	if _, err := ios[0].Read(physicalio.ReadRequest{Context: ctx, Key: currentKey}); err != nil {
		t.Fatalf("current version was affected: %v", err)
	}
	if candidates := created.Layer.cleanupCandidates(); len(candidates) != 0 {
		t.Fatalf("completed abnormal candidate remains queued: %+v", candidates)
	}
}

func TestCleanupStripeDriveReturnsNoWorkForMissingCandidate(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	result, err := created.Layer.CleanupStripeDrive(CleanupStripeDriveRequest{
		Context: context.Background(), IOIndex: 0, ObjectID: testObjectID(), StripeID: 4,
		Method: CleanupMethodDeleteOldVersion,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.FilesProcessed != 0 {
		t.Fatalf("unexpected cleanup result: %+v", result)
	}
}

func TestCleanupStripeDriveDoesNotWaitForForegroundStripeLock(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	request := WriteStripeRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 41, ChunkSize: 32,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("old"),
	}
	if _, err := created.Layer.writeStripe(request); err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, request.ObjectID)
	request.Data = []byte("new")
	if _, err := created.Layer.writeStripe(request); err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, request.ObjectID)

	unlockStripe, unlockMap := created.Layer.lockStripe(stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}, true)
	unlockMap()
	defer unlockStripe()

	result := make(chan CleanupStripeDriveResponse, 1)
	errors := make(chan error, 1)
	go func() {
		response, cleanupErr := created.Layer.CleanupStripeDrive(CleanupStripeDriveRequest{
			Context: ctx, IOIndex: 0, ObjectID: request.ObjectID, StripeID: request.StripeID,
			Method: CleanupMethodDeleteOldVersion,
		})
		result <- response
		errors <- cleanupErr
	}()
	select {
	case response := <-result:
		if err := <-errors; err != nil {
			t.Fatal(err)
		}
		if response.FilesProcessed != 1 {
			t.Fatalf("cleanup processed %d files, want 1", response.FilesProcessed)
		}
	case <-time.After(time.Second):
		t.Fatal("cleanup waited for the foreground Stripe lock")
	}
}

func TestCleanupWaitsForTargetVersionWithoutHoldingMapLock(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	request := WriteStripeRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 12, ChunkSize: 32,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("old"),
	}
	old, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, request.ObjectID)
	request.Data = []byte("new")
	if _, err := created.Layer.writeStripe(request); err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, request.ObjectID)

	key := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
	unlockStripe, unlockMap := created.Layer.lockStripe(key, true)
	unlockMap()
	stripeLocked := true
	defer func() {
		if stripeLocked {
			unlockStripe()
		}
	}()
	unlockVersion := created.Layer.lockVersion(key, old.Version, true)
	locked := true
	defer func() {
		if locked {
			unlockVersion()
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, cleanupErr := created.Layer.Cleanup(CleanupRequest{Context: ctx, OldVersions: true})
		done <- cleanupErr
	}()
	select {
	case err := <-done:
		t.Fatalf("Cleanup completed while Version lock was held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if !created.Layer.mapMu.TryLock() {
		t.Fatal("Cleanup retained mapMu while waiting for a Version lock")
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
		t.Fatal("Cleanup did not resume after the Version lock was released")
	}
	unlockStripe()
	stripeLocked = false
	oldKey := storage.FileKey{
		ObjectID: request.ObjectID, StripeVersion: old.Version, StripeID: request.StripeID,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1},
	}
	if _, err := ios[0].Read(physicalio.ReadRequest{Context: ctx, Key: oldKey}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old Version remains after Cleanup: %v", err)
	}
}

func TestCleanupStripeDriveWaitsForVersionLockWithoutStripeLock(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	request := WriteStripeRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 14, ChunkSize: 32,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("old"),
	}
	old, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, request.ObjectID)
	request.Data = []byte("new")
	if _, err := created.Layer.writeStripe(request); err != nil {
		t.Fatal(err)
	}
	commitTestWatermark(t, created.Layer, request.ObjectID)

	key := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
	unlockStripe, unlockMap := created.Layer.lockStripe(key, true)
	unlockMap()
	stripeLocked := true
	defer func() {
		if stripeLocked {
			unlockStripe()
		}
	}()
	unlockVersion := created.Layer.lockVersion(key, old.Version, true)
	versionLocked := true
	defer func() {
		if versionLocked {
			unlockVersion()
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, cleanupErr := created.Layer.CleanupStripeDrive(CleanupStripeDriveRequest{
			Context: ctx, IOIndex: 0, ObjectID: request.ObjectID, StripeID: request.StripeID,
			Method: CleanupMethodDeleteOldVersion,
		})
		done <- cleanupErr
	}()
	select {
	case err := <-done:
		t.Fatalf("CleanupStripeDrive completed while Version lock was held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if !created.Layer.mapMu.TryLock() {
		t.Fatal("CleanupStripeDrive retained mapMu while waiting for a Version lock")
	}
	created.Layer.mapMu.Unlock()

	unlockVersion()
	versionLocked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("CleanupStripeDrive waited for a foreground Stripe lock")
	}
	unlockStripe()
	stripeLocked = false
}
