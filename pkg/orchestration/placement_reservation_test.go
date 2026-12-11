// [PlacementReservationAdmission] [VersionPlacementPlan]
package orchestration

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/tetsup/flexraid/pkg/shared"
)

type testPlacementCoordinator struct {
	capacities    []shared.DrivePlacementCapacity
	reserved      map[string]map[string]uint64
	reserveCalls  int
	releaseCalls  int
	completeCalls int
}

func (coordinator *testPlacementCoordinator) PlacementCapacitySnapshot(context.Context) ([]shared.DrivePlacementCapacity, error) {
	return append([]shared.DrivePlacementCapacity(nil), coordinator.capacities...), nil
}

func (coordinator *testPlacementCoordinator) ReservePlacementCapacity(_ context.Context, id string, required map[string]uint64) error {
	coordinator.reserveCalls++
	for _, drive := range coordinator.capacities {
		if required[drive.WWN] > drive.AllocatableBytes {
			return syscall.ENOSPC
		}
	}
	if coordinator.reserved == nil {
		coordinator.reserved = make(map[string]map[string]uint64)
	}
	coordinator.reserved[id] = make(map[string]uint64, len(required))
	for wwn, bytes := range required {
		coordinator.reserved[id][wwn] = bytes
	}
	return nil
}
func (coordinator *testPlacementCoordinator) CompletePlacementReservation(string) {
	coordinator.completeCalls++
}

func (coordinator *testPlacementCoordinator) ReleasePlacementCapacity(id string) bool {
	coordinator.releaseCalls++
	if _, exists := coordinator.reserved[id]; !exists {
		return false
	}
	delete(coordinator.reserved, id)
	return true
}

func availableTestDrives(count int, bytes uint64) []shared.DrivePlacementCapacity {
	result := make([]shared.DrivePlacementCapacity, count)
	for index := range result {
		result[index] = shared.DrivePlacementCapacity{
			WWN: string(rune('a' + index)), OperationalState: "Available",
			PlacementAvailableBytes: bytes, AllocatableBytes: bytes,
		}
	}
	return result
}

func TestPersistHeaderUpdateReservesAllDrivesBeforeWriting(t *testing.T) {
	fixture := newWriteFixture(t)
	coordinator := &testPlacementCoordinator{capacities: availableTestDrives(4, 1<<20)}
	fixture.layer.SetPlacementReservationCoordinator(coordinator)

	file := fixture.layer.objects[fixture.fileID].file
	next := file.header
	next.Mtime = next.Mtime.Add(1)
	if err := fixture.layer.persistHeaderUpdateLocked(context.Background(), file, next); err != nil {
		t.Fatal(err)
	}
	if coordinator.reserveCalls != 1 || len(coordinator.reserved) != 1 {
		t.Fatalf("reservation calls/state = %d/%v", coordinator.reserveCalls, coordinator.reserved)
	}
	for _, bytes := range coordinator.reserved {
		if bytes["a"] != 4096 || bytes["b"] != 4096 || len(bytes) != 2 {
			t.Fatalf("reserved bytes = %v, want two 4096-byte Drive reservations", bytes)
		}
	}
	if coordinator.releaseCalls != 0 || coordinator.completeCalls != 1 {
		t.Fatalf("successful persistence completion/release calls = %d/%d", coordinator.completeCalls, coordinator.releaseCalls)
	}
}

func TestPersistHeaderUpdateRejectsInsufficientCapacityBeforeWrite(t *testing.T) {
	fixture := newWriteFixture(t)
	coordinator := &testPlacementCoordinator{capacities: availableTestDrives(4, 4095)}
	fixture.layer.SetPlacementReservationCoordinator(coordinator)
	file := fixture.layer.objects[fixture.fileID].file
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

func TestReserveDirtyStripePlacementAggregatesVersionRequirements(t *testing.T) {
	fixture := newWriteFixture(t)
	coordinator := &testPlacementCoordinator{capacities: availableTestDrives(4, 16384)}
	fixture.layer.SetPlacementReservationCoordinator(coordinator)
	file := &runtimeFile{
		objectID: fixture.fileID,
		header: header{ObjectID: fixture.fileID, Layout: layout{
			Mode: layoutModeStripe, ChunkSize: 4096, DataChunks: 2, ParityChunks: 1,
		}},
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
	var total uint64
	for _, bytes := range coordinator.reserved[plan.reservationID] {
		total += bytes
	}
	if total != 6*4096 {
		t.Fatalf("aggregate reservation = %d, want %d", total, 6*4096)
	}
}
