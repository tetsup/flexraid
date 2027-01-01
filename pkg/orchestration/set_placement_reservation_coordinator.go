package orchestration

import "github.com/tetsup/flexraid/pkg/shared"

// SetPlacementReservationCoordinator attaches the I/O-backed physical-file reservation coordinator.
func (layer *Orchestration) SetPlacementReservationCoordinator(coordinator shared.PlacementReservationCoordinator) {
	layer.placementReservations = coordinator
}
