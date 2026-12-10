package shared

import "context"

// [DrivePlacementCapacity] [DriveReservationLedger]
// DrivePlacementCapacity is the capacity projection used by placement admission.
// AvailableBytes is the observed usable capacity before outstanding reservations.
type DrivePlacementCapacity struct {
	WWN                     string
	OperationalState        string
	PlacementAvailableBytes uint64
	ReservedBytes           uint64
	AllocatableBytes        uint64
}

// [PlacementReservationAdmission]
// PlacementReservationCoordinator exposes Management-owned placement admission
// to the layer that constructs physical placement plans.
type PlacementReservationCoordinator interface {
	PlacementCapacitySnapshot(context.Context) ([]DrivePlacementCapacity, error)
	ReservePlacementCapacity(context.Context, string, map[string]uint64) error
	CompletePlacementReservation(string)
	ReleasePlacementCapacity(string) bool
}
