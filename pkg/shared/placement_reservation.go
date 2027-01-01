package shared

import "context"

// [DrivePlacementCapacity]
// DrivePlacementCapacity is the I/O-owned capacity projection used by placement admission.
type DrivePlacementCapacity struct {
	WWN                     string
	OperationalState        string
	PlacementAvailableBytes uint64
	ReservedBytes           uint64
	AllocatableBytes        uint64
}

// [PlacementReservationAdmission]
// PhysicalFileReservation identifies one planned physical chunk file.
type PhysicalFileReservation struct {
	IOIndex int
	ID      string
	Bytes   uint64
}

// [PlacementReservationAdmission]
// PlacementReservationCoordinator forwards file reservations to their owning I/O layers.
type PlacementReservationCoordinator interface {
	PlacementCapacitySnapshot(context.Context) ([]DrivePlacementCapacity, error)
	ReservePlacementFiles(context.Context, []PhysicalFileReservation) error
	ReleasePlacementFile(int, string) bool
}
