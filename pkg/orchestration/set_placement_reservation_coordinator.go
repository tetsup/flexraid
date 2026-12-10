package orchestration

import "github.com/tetsup/flexraid/pkg/shared"

// SetPlacementReservationCoordinator attaches Management-owned placement admission.
func (layer *Orchestration) SetPlacementReservationCoordinator(coordinator shared.PlacementReservationCoordinator) {
	layer.placementReservations = coordinator
}
