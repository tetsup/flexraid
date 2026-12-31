package io

import (
	"context"
	"errors"
	"math"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

func TestReserveCapacityBatchAndReleaseByPhysicalFile(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	if err := layer.ReserveCapacity(ctx, []CapacityReservation{
		{ID: "file-a", Bytes: 128}, {ID: "file-b", Bytes: 256},
	}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := layer.GetCapacitySnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.ReservedBytes != 384 || snapshot.AllocatableBytes != snapshot.Capacity.AvailableBytes-384 {
		t.Fatalf("capacity after batch reservation = %+v", snapshot)
	}
	if !layer.ReleaseCapacityReservation("file-a") {
		t.Fatal("file-a reservation was not released")
	}
	if layer.ReleaseCapacityReservation("file-a") {
		t.Fatal("releasing file-a twice should be idempotent")
	}
	snapshot, err = layer.GetCapacitySnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.ReservedBytes != 256 || snapshot.AllocatableBytes != snapshot.Capacity.AvailableBytes-256 {
		t.Fatalf("capacity after one-file release = %+v", snapshot)
	}
}

func TestReserveCapacityRejectsInvalidOrDuplicateBatchAtomically(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	invalidBatches := [][]CapacityReservation{
		{{ID: "", Bytes: 1}},
		{{ID: "file-a", Bytes: 0}},
		{{ID: "file-a", Bytes: 1}, {ID: "file-a", Bytes: 2}},
		{{ID: "file-a", Bytes: math.MaxUint64}, {ID: "file-b", Bytes: 1}},
	}
	for index, batch := range invalidBatches {
		if err := layer.ReserveCapacity(ctx, batch); err == nil {
			t.Fatalf("batch %d was accepted", index)
		}
		snapshot, err := layer.GetCapacitySnapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if snapshot.ReservedBytes != 0 {
			t.Fatalf("rejected batch %d mutated reservations: %+v", index, snapshot)
		}
	}
}

func TestReserveCapacityRejectsCancelledContextWithoutMutation(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := layer.ReserveCapacity(ctx, []CapacityReservation{{ID: "file-a", Bytes: 1}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReserveCapacity error = %v, want context.Canceled", err)
	}
	if layer.ReleaseCapacityReservation("file-a") {
		t.Fatal("cancelled reservation unexpectedly changed the ledger")
	}
}

func TestWriteConsumesOnlyItsPhysicalFileReservationAndRefreshesCapacity(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	if err := layer.ReserveCapacity(ctx, []CapacityReservation{
		{ID: "file-a", Bytes: 128}, {ID: "file-b", Bytes: 256},
	}); err != nil {
		t.Fatal(err)
	}
	before, err := layer.GetCapacitySnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Write(WriteRequest{
		Context: ctx, Key: testFileKey(0), Data: []byte("physical chunk"), ReservationID: "file-a",
	}); err != nil {
		t.Fatal(err)
	}
	after, err := layer.GetCapacitySnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.ReservedBytes != 256 {
		t.Fatalf("Write consumed reservations other than file-a: %+v", after)
	}
	if !after.RetrievedAt.After(before.RetrievedAt) {
		t.Fatalf("Write did not refresh the physical capacity observation: before=%+v after=%+v", before, after)
	}
	if _, err := layer.Delete(DeleteRequest{Context: ctx, Key: testFileKey(0)}); err != nil {
		t.Fatal(err)
	}
	deleted, err := layer.GetCapacitySnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if deleted.ReservedBytes != 256 {
		t.Fatalf("Delete changed the unrelated file reservation: %+v", deleted)
	}
	if !deleted.RetrievedAt.After(after.RetrievedAt) {
		t.Fatalf("Delete did not refresh the physical capacity observation: after-write=%+v after-delete=%+v", after, deleted)
	}
}

func TestWriteRequiresMatchingReservationAndSufficientBytes(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	if err := layer.ReserveCapacity(ctx, []CapacityReservation{{ID: "small-file", Bytes: 2}}); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: testFileKey(0), Data: []byte("larger"), ReservationID: "small-file"}); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("oversized write error = %v, want ENOSPC", err)
	}
	if !layer.ReleaseCapacityReservation("small-file") {
		t.Fatal("rejected write should leave reservation available for explicit release")
	}
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: testFileKey(0), Data: []byte("no reservation"), ReservationID: "missing"}); err == nil {
		t.Fatal("write with unknown reservation was accepted")
	}
}

func TestConcurrentCapacityBatchesCannotOvercommit(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	before, err := layer.GetCapacitySnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	requested := before.Capacity.AvailableBytes * 3 / 4
	if requested == 0 {
		t.Fatal("test filesystem reports no available capacity")
	}
	var wait sync.WaitGroup
	errs := make(chan error, 2)
	for _, id := range []string{"batch-a", "batch-b"} {
		wait.Add(1)
		go func(reservationID string) {
			defer wait.Done()
			errs <- layer.ReserveCapacity(context.Background(), []CapacityReservation{{ID: reservationID, Bytes: requested}})
		}(id)
	}
	wait.Wait()
	close(errs)
	successes, failures := 0, 0
	for err := range errs {
		if err == nil {
			successes++
		} else if errors.Is(err, syscall.ENOSPC) {
			failures++
		} else {
			t.Fatalf("unexpected reservation error: %v", err)
		}
	}
	if successes != 1 || failures != 1 {
		t.Fatalf("successful/failed batches = %d/%d, want 1/1", successes, failures)
	}
	after, err := layer.GetCapacitySnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if after.ReservedBytes != requested || after.AllocatableBytes != after.Capacity.AvailableBytes-requested {
		t.Fatalf("concurrent batches overcommitted capacity: %+v", after)
	}
}

func TestReservationCannotBeReleasedWhileItsPhysicalWriteIsInFlight(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	if err := layer.ReserveCapacity(context.Background(), []CapacityReservation{{ID: "file-a", Bytes: 128}}); err != nil {
		t.Fatal(err)
	}
	if err := layer.beginPhysicalWrite("file-a", 64); err != nil {
		t.Fatal(err)
	}
	if layer.ReleaseCapacityReservation("file-a") {
		t.Fatal("in-flight physical file reservation was released")
	}
	layer.capacityMu.Lock()
	if layer.reservedBytes != 128 || layer.allocatableBytes == 0 {
		t.Fatalf("in-flight reservation was not retained: reserved=%d allocatable=%d", layer.reservedBytes, layer.allocatableBytes)
	}
	layer.capacityMu.Unlock()
	layer.cancelPhysicalWrite("file-a")
	layer.capacityMu.Lock()
	defer layer.capacityMu.Unlock()
	if layer.reservedBytes != 0 {
		t.Fatalf("cancelled physical write retained reservation bytes: %d", layer.reservedBytes)
	}
}

func TestOlderCapacityObservationCannotOverwriteNewerPhysicalCapacity(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	now := time.Now()
	layer.updateCapacity(shared.Capacity{AvailableBytes: 900}, true, now)
	layer.updateCapacity(shared.Capacity{AvailableBytes: 100}, true, now.Add(-time.Second))
	layer.capacityMu.Lock()
	defer layer.capacityMu.Unlock()
	if layer.physicalCapacity.AvailableBytes != 900 {
		t.Fatalf("stale observation replaced latest physical capacity: %+v", layer.physicalCapacity)
	}
}
