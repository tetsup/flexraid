// [PlacementReservationAdmission] [VersionPlacementPlan]
package orchestration

import (
	"context"
	"errors"
	"syscall"
	"testing"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
)

type testPlacementCoordinator struct {
	capacities   []shared.DrivePlacementCapacity
	ios          []*physicalio.IO
	reserved     map[string]shared.PhysicalFileReservation
	lastBatch    []shared.PhysicalFileReservation
	reserveCalls int
	releaseCalls int
}

func (coordinator *testPlacementCoordinator) PlacementCapacitySnapshot(context.Context) ([]shared.DrivePlacementCapacity, error) {
	return append([]shared.DrivePlacementCapacity(nil), coordinator.capacities...), nil
}

func (coordinator *testPlacementCoordinator) ReservePlacementFiles(_ context.Context, reservations []shared.PhysicalFileReservation) error {
	coordinator.reserveCalls++
	used := make([]uint64, len(coordinator.capacities))
	for _, reservation := range coordinator.reserved {
		used[reservation.IOIndex] += reservation.Bytes
	}
	requested := make([]uint64, len(used))
	seen := make(map[string]struct{}, len(reservations))
	for _, reservation := range reservations {
		if reservation.ID == "" || reservation.Bytes == 0 || reservation.IOIndex < 0 || reservation.IOIndex >= len(used) {
			return syscall.ENOSPC
		}
		if _, exists := seen[reservation.ID]; exists {
			return errors.New("duplicate file reservation")
		}
		seen[reservation.ID] = struct{}{}
		requested[reservation.IOIndex] += reservation.Bytes
	}
	for index, bytes := range requested {
		if used[index] > coordinator.capacities[index].AllocatableBytes || bytes > coordinator.capacities[index].AllocatableBytes-used[index] {
			return syscall.ENOSPC
		}
	}
	byIO := make(map[int][]physicalio.CapacityReservation)
	for _, reservation := range reservations {
		byIO[reservation.IOIndex] = append(byIO[reservation.IOIndex], physicalio.CapacityReservation{ID: reservation.ID, Bytes: reservation.Bytes})
	}
	reservedIndexes := make([]int, 0, len(byIO))
	for index, batch := range byIO {
		if index >= len(coordinator.ios) {
			return syscall.ENOSPC
		}
		if err := coordinator.ios[index].ReserveCapacity(context.Background(), batch); err != nil {
			for _, reservedIndex := range reservedIndexes {
				for _, item := range byIO[reservedIndex] {
					coordinator.ios[reservedIndex].ReleaseCapacityReservation(item.ID)
				}
			}
			return err
		}
		reservedIndexes = append(reservedIndexes, index)
	}
	if coordinator.reserved == nil {
		coordinator.reserved = make(map[string]shared.PhysicalFileReservation)
	}
	coordinator.lastBatch = append([]shared.PhysicalFileReservation(nil), reservations...)
	for _, reservation := range reservations {
		coordinator.reserved[reservation.ID] = reservation
	}
	return nil
}

func (coordinator *testPlacementCoordinator) ReleasePlacementFile(_ int, id string) bool {
	coordinator.releaseCalls++
	if _, exists := coordinator.reserved[id]; !exists {
		return false
	}
	reservation := coordinator.reserved[id]
	delete(coordinator.reserved, id)
	if reservation.IOIndex >= 0 && reservation.IOIndex < len(coordinator.ios) {
		coordinator.ios[reservation.IOIndex].ReleaseCapacityReservation(id)
	}
	return true
}

func availableTestDrives(count int, bytes uint64) []shared.DrivePlacementCapacity {
	result := make([]shared.DrivePlacementCapacity, count)
	for index := range result {
		result[index] = shared.DrivePlacementCapacity{WWN: string(rune('a' + index)), OperationalState: "Available", PlacementAvailableBytes: bytes, AllocatableBytes: bytes}
	}
	return result
}

func TestPersistHeaderUpdateReservesPhysicalFilesBeforeWriting(t *testing.T) {
	fixture := newWriteFixture(t)
	file := fixture.layer.objects[fixture.fileID].file
	coordinator := &testPlacementCoordinator{capacities: availableTestDrives(4, 1<<20), ios: fixture.ios}
	fixture.layer.SetPlacementReservationCoordinator(coordinator)
	next := file.header
	next.Mtime = next.Mtime.Add(1)
	if err := fixture.layer.persistHeaderUpdateLocked(context.Background(), file, next); err != nil {
		t.Fatal(err)
	}
	if coordinator.reserveCalls != 1 || len(coordinator.lastBatch) != 2 {
		t.Fatalf("reservation calls/batch = %d/%+v", coordinator.reserveCalls, coordinator.lastBatch)
	}
	expectedPhysicalBytes := uint64(4096)
	for _, reservation := range coordinator.lastBatch {
		if reservation.Bytes != expectedPhysicalBytes {
			t.Fatalf("physical file reservation = %+v, want full physical Chunk allocation %d", reservation, expectedPhysicalBytes)
		}
	}
	if len(coordinator.reserved) != 0 || coordinator.releaseCalls != 2 {
		t.Fatalf("successful persistence did not release each mock file reservation: %+v", coordinator)
	}
}

func TestPersistHeaderUpdateRejectsInsufficientCapacityBeforeWrite(t *testing.T) {
	fixture := newWriteFixture(t)
	file := fixture.layer.objects[fixture.fileID].file
	expectedPhysicalBytes := uint64(4096)
	coordinator := &testPlacementCoordinator{capacities: availableTestDrives(4, expectedPhysicalBytes-1), ios: fixture.ios}
	fixture.layer.SetPlacementReservationCoordinator(coordinator)
	next := file.header
	next.Mtime = next.Mtime.Add(1)
	err := fixture.layer.persistHeaderUpdateLocked(context.Background(), file, next)
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("persist error = %v, want ENOSPC", err)
	}
	if coordinator.reserveCalls != 0 || len(coordinator.reserved) != 0 {
		t.Fatalf("insufficient capacity attempted reservation: %+v", coordinator)
	}
	if file.header.Mtime != next.Mtime {
		t.Fatal("Header was not reflected in Runtime after cache update")
	}
	if entry := file.stripeCache[0]; entry == nil || entry.state != stripeCacheDirty {
		t.Fatalf("Stripe 0 cache after rejected persistence = %+v, want dirty", entry)
	}
}

func TestSelectReservedIOIndexesUsesAvailableUnreservedCapacity(t *testing.T) {
	capacities := availableTestDrives(4, 100)
	remaining := []uint64{100, 40, 90, 100}
	got, err := selectReservedIOIndexes(capacities, remaining, 2, 80)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != 0 || got[1] != 3 {
		t.Fatalf("selected indexes = %v, want [0 3]", got)
	}
	if remaining[0] != 20 || remaining[3] != 20 || remaining[2] != 90 {
		t.Fatalf("remaining capacity after selection = %v", remaining)
	}
}

func TestReserveDirtyStripePlacementCreatesOneReservationPerPhysicalFile(t *testing.T) {
	fixture := newWriteFixture(t)
	coordinator := &testPlacementCoordinator{capacities: availableTestDrives(4, 16384), ios: fixture.ios}
	fixture.layer.SetPlacementReservationCoordinator(coordinator)
	file := &runtimeFile{
		objectID: fixture.fileID,
		header:   header{ObjectID: fixture.fileID, Layout: layout{Mode: layoutModeStripe, ChunkSize: 4096, DataChunks: 2, ParityChunks: 1}},
		stripeCache: map[uint64]*stripeCacheEntry{
			0: {data: make([]byte, 8192), state: stripeCacheDirty},
			1: {data: make([]byte, 8192), state: stripeCacheDirty},
		},
	}
	plan, err := fixture.layer.reserveDirtyStripePlacement(context.Background(), file, []stripeRange{{start: 0, end: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.indexesByStripe[0]) != 3 || len(plan.indexesByStripe[1]) != 3 {
		t.Fatalf("stripe placements = %+v", plan.indexesByStripe)
	}
	if len(plan.reservations) != 6 || len(coordinator.reserved) != 6 {
		t.Fatalf("physical file reservation count = %d/%d, want 6", len(plan.reservations), len(coordinator.reserved))
	}
	var total uint64
	for _, reservation := range plan.reservations {
		total += reservation.Bytes
	}
	if total != 6*4096 {
		t.Fatalf("aggregate physical file reservation = %d, want %d", total, 6*4096)
	}
	for stripeID := uint64(0); stripeID < 2; stripeID++ {
		if len(plan.reservationIDsByStripe[stripeID]) != 3 {
			t.Fatalf("Stripe %d reservation IDs = %v", stripeID, plan.reservationIDsByStripe[stripeID])
		}
	}
}
