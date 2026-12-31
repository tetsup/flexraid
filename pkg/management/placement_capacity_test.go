// [DrivePlacementCapacity] [DriveReservationLedger] [PlacementReservationAdmission]
package management

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

func newPlacementCapacityManagement(t *testing.T, driveCount int) *Management {
	t.Helper()
	drives := make([]DriveConfig, driveCount)
	for index := range drives {
		drives[index] = DriveConfig{
			Root:       fmt.Sprintf("/storage/drive-%d/data", index),
			Mountpoint: fmt.Sprintf("/storage/drive-%d", index),
			WWN:        fmt.Sprintf("wwn-%d", index),
		}
	}
	layer, err := New(NewRequest{
		Config: Config{Disks: drives},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) {
			return true, nil
		}),
	})
	if err != nil {
		t.Fatalf("New Management: %v", err)
	}
	// Placement ledger tests do not exercise lifecycle initialization.
	layer.scheduler = nil
	return layer
}

func setPlacementCapacities(layer *Management, capacities ...uint64) {
	for index, available := range capacities {
		wwn := fmt.Sprintf("wwn-%d", index)
		layer.storeDriveControlState(wwn, DriveControlState{
			OperationalState:        DriveOperationalAvailable,
			PlacementAvailableBytes: available,
		})
	}
}

func TestPlacementCapacitySnapshotDerivesReservedAndAllocatableBytes(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 3)
	setPlacementCapacities(layer, 1000, 2000, 3000)
	if err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{
		"wwn-0": 200, "wwn-1": 500,
	}); err != nil {
		t.Fatal(err)
	}
	got := layer.placementCapacitySnapshot()
	if got["wwn-0"].ReservedBytes != 200 || got["wwn-0"].AllocatableBytes != 800 {
		t.Fatalf("drive 0 capacity = %+v", got["wwn-0"])
	}
	if got["wwn-1"].ReservedBytes != 500 || got["wwn-1"].AllocatableBytes != 1500 {
		t.Fatalf("drive 1 capacity = %+v", got["wwn-1"])
	}
	if got["wwn-2"].ReservedBytes != 0 || got["wwn-2"].AllocatableBytes != 3000 {
		t.Fatalf("unreserved drive capacity = %+v", got["wwn-2"])
	}
	got["wwn-0"].Reservations["plan-a"] = 999
	if current := layer.placementCapacitySnapshot()["wwn-0"].Reservations["plan-a"]; current != 200 {
		t.Fatalf("snapshot mutation changed ledger reservation: %d", current)
	}
}

func TestPlacementReservationAdmissionIsAtomicAcrossDrives(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 2)
	setPlacementCapacities(layer, 1000, 300)
	err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{
		"wwn-0": 600, "wwn-1": 500,
	})
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("reserve error = %v, want ENOSPC", err)
	}
	for wwn, capacity := range layer.placementCapacitySnapshot() {
		if capacity.ReservedBytes != 0 || len(capacity.Reservations) != 0 {
			t.Fatalf("rejected admission changed %s ledger: %+v", wwn, capacity)
		}
	}
}

func TestPlacementReservationRejectsUnavailableDriveWithoutPartialMutation(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 2)
	setPlacementCapacities(layer, 1000)
	err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{
		"wwn-0": 100, "wwn-1": 100,
	})
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("reserve error = %v, want ENOSPC", err)
	}
	if got := layer.placementCapacitySnapshot()["wwn-0"].ReservedBytes; got != 0 {
		t.Fatalf("available Drive partially reserved: %d", got)
	}
	if got := layer.placementCapacitySnapshot()["wwn-1"]; got.OperationalState != DriveOperationalUnavailable || got.AllocatableBytes != 0 {
		t.Fatalf("unobserved Drive capacity = %+v", got)
	}
}
func TestPlacementReservationRejectsDuplicateIDAcrossDrives(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 2)
	setPlacementCapacities(layer, 1000, 1000)
	if err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{"wwn-0": 100}); err != nil {
		t.Fatal(err)
	}
	if err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{"wwn-1": 100}); err == nil {
		t.Fatal("duplicate reservation ID was accepted on another Drive")
	}
	if got := layer.placementCapacitySnapshot()["wwn-1"].ReservedBytes; got != 0 {
		t.Fatalf("duplicate reservation partially changed second Drive: %d", got)
	}
}

func TestPlacementReservationReleaseRemovesEveryDriveAndIsIdempotent(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 3)
	setPlacementCapacities(layer, 1000, 1000, 1000)
	if err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{
		"wwn-0": 100, "wwn-2": 300,
	}); err != nil {
		t.Fatal(err)
	}
	if !layer.releasePlacementCapacity("plan-a") {
		t.Fatal("release did not report removed reservation")
	}
	if layer.releasePlacementCapacity("plan-a") {
		t.Fatal("second release should be a no-op")
	}
	for wwn, capacity := range layer.placementCapacitySnapshot() {
		if capacity.ReservedBytes != 0 {
			t.Fatalf("%s retained reservations: %+v", wwn, capacity)
		}
	}
}
func TestPlacementReservationRetainedWhenDriveBecomesUnavailable(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	setPlacementCapacities(layer, 1000)
	if err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{"wwn-0": 400}); err != nil {
		t.Fatal(err)
	}
	layer.storeDriveControlState("wwn-0", DriveControlState{
		OperationalState:        DriveOperationalUnavailable,
		PlacementAvailableBytes: 1000,
	})
	got := layer.placementCapacitySnapshot()["wwn-0"]
	if got.ReservedBytes != 400 || got.AllocatableBytes != 0 {
		t.Fatalf("unavailable Drive lost or exposed reservation: %+v", got)
	}
}

func TestPlacementReservationRejectsCancelledContextWithoutMutation(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	setPlacementCapacities(layer, 1000)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := layer.reservePlacementCapacity(ctx, "plan-a", map[string]uint64{"wwn-0": 100}); !errors.Is(err, context.Canceled) {
		t.Fatalf("reserve error = %v, want context.Canceled", err)
	}
	if got := layer.placementCapacitySnapshot()["wwn-0"].ReservedBytes; got != 0 {
		t.Fatalf("cancelled admission changed ledger: %d", got)
	}
}

func TestConcurrentPlacementReservationsCannotOvercommitDrive(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	setPlacementCapacities(layer, 1000)
	var wait sync.WaitGroup
	errs := make(chan error, 2)
	for _, id := range []string{"plan-a", "plan-b"} {
		wait.Add(1)
		go func(reservationID string) {
			defer wait.Done()
			errs <- layer.reservePlacementCapacity(context.Background(), reservationID, map[string]uint64{"wwn-0": 700})
		}(id)
	}
	wait.Wait()
	close(errs)
	successes := 0
	failures := 0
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
		t.Fatalf("successful/failed admissions = %d/%d, want 1/1", successes, failures)
	}
	got := layer.placementCapacitySnapshot()["wwn-0"]
	if got.ReservedBytes != 700 || got.AllocatableBytes != 300 {
		t.Fatalf("capacity after concurrent admissions = %+v", got)
	}
}

func TestPlacementReservationRejectsInvalidRequest(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	setPlacementCapacities(layer, 1000)
	tests := []struct {
		name     string
		id       string
		required map[string]uint64
	}{
		{name: "empty ID", required: map[string]uint64{"wwn-0": 1}},
		{name: "empty drive set", id: "plan-a"},
		{name: "zero bytes", id: "plan-a", required: map[string]uint64{"wwn-0": 0}},
		{name: "unknown drive", id: "plan-a", required: map[string]uint64{"unknown": 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := layer.reservePlacementCapacity(context.Background(), test.id, test.required); err == nil {
				t.Fatal("invalid reservation request was accepted")
			}
		})
	}
}

func TestPlacementCapacitySnapshotReturnsConfiguredDriveOrder(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 2)
	setPlacementCapacities(layer, 1200, 800)
	got, err := layer.PlacementCapacitySnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].WWN != "wwn-0" || got[1].WWN != "wwn-1" {
		t.Fatalf("snapshot order = %+v", got)
	}
	if got[0].AllocatableBytes != 1200 || got[1].AllocatableBytes != 800 {
		t.Fatalf("snapshot capacities = %+v", got)
	}
}

func TestCapacityObservationBeforeCompletionKeepsReservation(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	now := time.Now()
	storeCapacityObservation := func(available uint64, at time.Time) {
		layer.storeDriveControlState("wwn-0", DriveControlState{
			OperationalState:        DriveOperationalAvailable,
			PlacementAvailableBytes: available,
			Observation: DriveRuntimeObservation{
				WWN: "wwn-0", FilesystemCapacityAvailable: true,
				Capacity: shared.Capacity{AvailableBytes: available}, CapacityRetrievedAt: at,
			},
		})
	}
	storeCapacityObservation(1000, now)
	if err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{"wwn-0": 700}); err != nil {
		t.Fatal(err)
	}
	storeCapacityObservation(300, now.Add(time.Second))
	if got := layer.placementCapacitySnapshot()["wwn-0"].ReservedBytes; got != 700 {
		t.Fatalf("observation before completion released reservation: %d", got)
	}
	layer.CompletePlacementReservation("plan-a")
	storeCapacityObservation(300, now.Add(2*time.Second))
	if got := layer.placementCapacitySnapshot()["wwn-0"].ReservedBytes; got != 0 {
		t.Fatalf("post-completion observation retained reservation: %d", got)
	}
}

func TestCompletedReservationWaitsForFreshObservationOnEveryDrive(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 2)
	now := time.Now()
	store := func(wwn string, available uint64, at time.Time) {
		layer.storeDriveControlState(wwn, DriveControlState{
			OperationalState:        DriveOperationalAvailable,
			PlacementAvailableBytes: available,
			Observation: DriveRuntimeObservation{
				WWN: wwn, FilesystemCapacityAvailable: true,
				Capacity: shared.Capacity{AvailableBytes: available}, CapacityRetrievedAt: at,
			},
		})
	}
	store("wwn-0", 1000, now)
	store("wwn-1", 1000, now)
	if err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{
		"wwn-0": 300, "wwn-1": 400,
	}); err != nil {
		t.Fatal(err)
	}
	layer.CompletePlacementReservation("plan-a")
	store("wwn-0", 700, now.Add(time.Second))
	got := layer.placementCapacitySnapshot()
	if got["wwn-0"].ReservedBytes != 0 || got["wwn-1"].ReservedBytes != 400 {
		t.Fatalf("reservation release after one Drive observation = %+v", got)
	}
	store("wwn-1", 600, now.Add(2*time.Second))
	got = layer.placementCapacitySnapshot()
	if got["wwn-0"].ReservedBytes != 0 || got["wwn-1"].ReservedBytes != 0 {
		t.Fatalf("reservation release after all Drive observations = %+v", got)
	}
}

func TestCompletedReservationReleasesAfterFreshObservationWithoutCapacityDecrease(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	now := time.Now()
	store := func(available uint64, at time.Time) {
		layer.storeDriveControlState("wwn-0", DriveControlState{
			OperationalState:        DriveOperationalAvailable,
			PlacementAvailableBytes: available,
			Observation: DriveRuntimeObservation{
				WWN: "wwn-0", FilesystemCapacityAvailable: true,
				Capacity: shared.Capacity{AvailableBytes: available}, CapacityRetrievedAt: at,
			},
		})
	}
	store(1000, now)
	if err := layer.reservePlacementCapacity(context.Background(), "plan-a", map[string]uint64{"wwn-0": 400}); err != nil {
		t.Fatal(err)
	}
	layer.CompletePlacementReservation("plan-a")
	store(1000, now.Add(time.Second))
	if got := layer.placementCapacitySnapshot()["wwn-0"].ReservedBytes; got != 0 {
		t.Fatalf("fresh post-completion observation retained reservation despite unchanged net capacity: %d", got)
	}
	if len(layer.placementReservationCompleted) != 0 {
		t.Fatalf("completed reservation ledger retained %d entries", len(layer.placementReservationCompleted))
	}
}

func TestCompletedReservationsDoNotAccumulateAcrossFreshObservations(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	now := time.Now()
	layer.storeDriveControlState("wwn-0", DriveControlState{
		OperationalState:        DriveOperationalAvailable,
		PlacementAvailableBytes: 1000,
		Observation: DriveRuntimeObservation{
			WWN: "wwn-0", FilesystemCapacityAvailable: true,
			Capacity: shared.Capacity{AvailableBytes: 1000}, CapacityRetrievedAt: now,
		},
	})
	for index := 0; index < 1000; index++ {
		id := fmt.Sprintf("plan-%d", index)
		if err := layer.reservePlacementCapacity(context.Background(), id, map[string]uint64{"wwn-0": 1}); err != nil {
			t.Fatalf("reserve %s: %v", id, err)
		}
		layer.CompletePlacementReservation(id)
		layer.storeDriveControlState("wwn-0", DriveControlState{
			OperationalState:        DriveOperationalAvailable,
			PlacementAvailableBytes: 1000,
			Observation: DriveRuntimeObservation{
				WWN: "wwn-0", FilesystemCapacityAvailable: true,
				Capacity: shared.Capacity{AvailableBytes: 1000}, CapacityRetrievedAt: now.Add(time.Duration(index+1) * time.Second),
			},
		})
		if len(layer.placementReservationCompleted) != 0 {
			t.Fatalf("completed reservation ledger grew at iteration %d: %d entries", index, len(layer.placementReservationCompleted))
		}
	}
	if got := layer.placementCapacitySnapshot()["wwn-0"].ReservedBytes; got != 0 {
		t.Fatalf("reserved bytes after 1000 completed plans = %d, want 0", got)
	}
}

func TestPublicPlacementReservationAPIUsesAtomicLedger(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 2)
	setPlacementCapacities(layer, 1000, 2000)

	if err := layer.ReservePlacementCapacity(context.Background(), "public-plan", map[string]uint64{
		"wwn-0": 250, "wwn-1": 500,
	}); err != nil {
		t.Fatalf("ReservePlacementCapacity: %v", err)
	}
	snapshot, err := layer.PlacementCapacitySnapshot(context.Background())
	if err != nil {
		t.Fatalf("PlacementCapacitySnapshot: %v", err)
	}
	if len(snapshot) != 2 || snapshot[0].ReservedBytes != 250 || snapshot[1].ReservedBytes != 500 {
		t.Fatalf("public placement snapshot = %+v", snapshot)
	}
	if !layer.ReleasePlacementCapacity("public-plan") {
		t.Fatal("ReleasePlacementCapacity did not remove the reservation")
	}
	if layer.ReleasePlacementCapacity("public-plan") {
		t.Fatal("ReleasePlacementCapacity was not idempotent")
	}
}
