package management

import (
	"context"
	"fmt"
	"math"
	"sort"
	"syscall"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
)

// drivePlacementCapacity is the Management-owned capacity projection for one Drive.
type drivePlacementCapacity struct {
	OperationalState        DriveOperationalState
	PlacementAvailableBytes uint64
	ReservedBytes           uint64
	AllocatableBytes        uint64
	Reservations            map[string]uint64
}

// [DrivePlacementCapacity] [DriveReservationLedger]
func (layer *Management) placementCapacitySnapshot() map[string]drivePlacementCapacity {
	layer.placementReservationMu.Lock()
	defer layer.placementReservationMu.Unlock()
	layer.driveControlStateMu.RLock()
	defer layer.driveControlStateMu.RUnlock()

	result := make(map[string]drivePlacementCapacity, len(layer.driveOrder))
	for _, wwn := range layer.driveOrder {
		state, exists := layer.driveControlStates[wwn]
		capacity := drivePlacementCapacity{
			OperationalState: DriveOperationalUnavailable,
			Reservations:     cloneReservations(layer.driveReservations[wwn]),
		}
		if exists {
			capacity.OperationalState = state.OperationalState
			if state.OperationalState == DriveOperationalAvailable {
				capacity.PlacementAvailableBytes = state.PlacementAvailableBytes
			}
		}
		capacity.ReservedBytes = sumReservations(capacity.Reservations)
		if capacity.PlacementAvailableBytes > capacity.ReservedBytes {
			capacity.AllocatableBytes = capacity.PlacementAvailableBytes - capacity.ReservedBytes
		}
		result[wwn] = capacity
	}
	return result
}

// [PlacementReservationAdmission]
// reservePlacementCapacity admits every Drive in a plan or changes none of them.
func (layer *Management) reservePlacementCapacity(ctx context.Context, reservationID string, requiredBytesByDrive map[string]uint64) error {
	if ctx == nil {
		return fmt.Errorf("placement reservation context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := layer.refreshDriveControlStates(ctx); err != nil {
		return fmt.Errorf("refresh Drive capacity observations: %w", err)
	}
	if reservationID == "" {
		return fmt.Errorf("placement reservation ID is required")
	}
	if len(requiredBytesByDrive) == 0 {
		return fmt.Errorf("placement reservation requires at least one Drive")
	}

	wwns := make([]string, 0, len(requiredBytesByDrive))
	for wwn, required := range requiredBytesByDrive {
		if wwn == "" || required == 0 {
			return fmt.Errorf("placement reservation requires a non-empty WWN and positive byte count")
		}
		wwns = append(wwns, wwn)
	}
	sort.Strings(wwns)

	layer.placementReservationMu.Lock()
	defer layer.placementReservationMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	layer.driveControlStateMu.RLock()
	defer layer.driveControlStateMu.RUnlock()

	for _, reservations := range layer.driveReservations {
		if _, exists := reservations[reservationID]; exists {
			return fmt.Errorf("placement reservation %q already exists", reservationID)
		}
	}
	for _, wwn := range wwns {
		if _, configured := layer.drives[wwn]; !configured {
			return fmt.Errorf("placement reservation references unconfigured Drive %q", wwn)
		}
		state, observed := layer.driveControlStates[wwn]
		if !observed || state.OperationalState != DriveOperationalAvailable {
			return fmt.Errorf("Drive %q is unavailable for placement: %w", wwn, syscall.ENOSPC)
		}
		reserved := sumReservations(layer.driveReservations[wwn])
		available := state.PlacementAvailableBytes
		if reserved >= available || requiredBytesByDrive[wwn] > available-reserved {
			return fmt.Errorf("Drive %q has insufficient allocatable capacity: %w", wwn, syscall.ENOSPC)
		}
	}

	for _, wwn := range wwns {
		if layer.driveReservations[wwn] == nil {
			layer.driveReservations[wwn] = make(map[string]uint64)
		}
		layer.driveReservations[wwn][reservationID] = requiredBytesByDrive[wwn]
		if layer.driveReservationBaseline[wwn] == nil {
			layer.driveReservationBaseline[wwn] = make(map[string]uint64)
		}
		layer.driveReservationBaseline[wwn][reservationID] = layer.driveControlStates[wwn].PlacementAvailableBytes
	}
	return nil
}

// releasePlacementCapacity removes one plan's reservation from every Drive.
// Missing reservations are harmless, making completion and abort cleanup idempotent.
func (layer *Management) releasePlacementCapacity(reservationID string) bool {
	if reservationID == "" {
		return false
	}
	layer.placementReservationMu.Lock()
	defer layer.placementReservationMu.Unlock()

	removed := false
	for wwn, reservations := range layer.driveReservations {
		if _, exists := reservations[reservationID]; exists {
			delete(reservations, reservationID)
			delete(layer.driveReservationBaseline[wwn], reservationID)
			removed = true
		}
	}
	delete(layer.placementReservationCompleted, reservationID)
	return removed
}

// [VersionPlacementPlan]
// CompletePlacementReservation marks the write attempt complete. Its reservation
// remains held until each Drive supplies a newer capacity observation.
func (layer *Management) CompletePlacementReservation(reservationID string) {
	if reservationID == "" {
		return
	}
	layer.placementReservationMu.Lock()
	defer layer.placementReservationMu.Unlock()
	for _, reservations := range layer.driveReservations {
		if _, exists := reservations[reservationID]; exists {
			layer.placementReservationCompleted[reservationID] = time.Now()
			return
		}
	}
}

func cloneReservations(source map[string]uint64) map[string]uint64 {
	result := make(map[string]uint64, len(source))
	for reservationID, bytes := range source {
		result[reservationID] = bytes
	}
	return result
}

func sumReservations(reservations map[string]uint64) uint64 {
	var total uint64
	for _, bytes := range reservations {
		if math.MaxUint64-total < bytes {
			return math.MaxUint64
		}
		total += bytes
	}
	return total
}

// refreshDriveControlStates updates placement inputs from passive I/O observations.
func (layer *Management) refreshDriveControlStates(ctx context.Context) error {
	if len(layer.ios) == 0 {
		return nil
	}
	if len(layer.ios) != len(layer.driveOrder) {
		return fmt.Errorf("I/O source count %d does not match configured Drive count %d", len(layer.ios), len(layer.driveOrder))
	}
	for index, device := range layer.ios {
		if err := ctx.Err(); err != nil {
			return err
		}
		wwn := layer.driveOrder[index]
		config := layer.drives[wwn]
		policy := shared.DriveCleanupPermission{
			DeleteDeprecatedVersionsAllowed: config.CleanupDeleteDeprecatedVersionsAllowed,
			PreserveAbnormalDataAllowed:     config.CleanupPreserveAbnormalDataAllowed,
			DeleteLogicalObjectsAllowed:     config.CleanupDeleteLogicalObjectsAllowed,
		}
		if device == nil {
			layer.storeDriveControlState(wwn, DriveControlState{Observation: DriveRuntimeObservation{WWN: wwn}, OperationalState: DriveOperationalUnavailable})
			continue
		}
		observation, err := device.GetDeviceStatus(physicalio.GetDeviceStatusRequest{Context: ctx})
		if err != nil {
			if contextErr := ctx.Err(); contextErr != nil {
				return contextErr
			}
			layer.storeDriveControlState(wwn, DriveControlState{Observation: DriveRuntimeObservation{WWN: wwn}, OperationalState: DriveOperationalUnavailable})
			continue
		}
		layer.storeDriveControlState(wwn, deriveDriveControlState(wwn, observation.Status, policy))
	}
	return nil
}

// [VersionPlacementPlan]
// reconcileObservedReservationsLocked releases completed reservations only
// after this Drive reports a capacity snapshot newer than the write completion.
// The caller holds placementReservationMu and driveControlStateMu for writing.
func (layer *Management) reconcileObservedReservationsLocked(wwn string, observation DriveRuntimeObservation) {
	if !observation.FilesystemCapacityAvailable || observation.CapacityRetrievedAt.IsZero() {
		return
	}
	for reservationID, completedAt := range layer.placementReservationCompleted {
		if !observation.CapacityRetrievedAt.After(completedAt) {
			continue
		}
		baseline, hasBaseline := layer.driveReservationBaseline[wwn][reservationID]
		if !hasBaseline || observation.Capacity.AvailableBytes >= baseline {
			continue
		}
		delete(layer.driveReservations[wwn], reservationID)
		delete(layer.driveReservationBaseline[wwn], reservationID)
		stillReserved := false
		for _, reservations := range layer.driveReservations {
			if _, exists := reservations[reservationID]; exists {
				stillReserved = true
				break
			}
		}
		if !stillReserved {
			delete(layer.placementReservationCompleted, reservationID)
		}
	}
}

// [DrivePlacementCapacity]
// PlacementCapacitySnapshot returns a fresh, ordered projection for configured Drives.
func (layer *Management) PlacementCapacitySnapshot(ctx context.Context) ([]shared.DrivePlacementCapacity, error) {
	if ctx == nil {
		return nil, fmt.Errorf("placement capacity context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := layer.refreshDriveControlStates(ctx); err != nil {
		return nil, fmt.Errorf("refresh Drive capacity observations: %w", err)
	}
	snapshot := layer.placementCapacitySnapshot()
	result := make([]shared.DrivePlacementCapacity, 0, len(layer.driveOrder))
	for _, wwn := range layer.driveOrder {
		capacity := snapshot[wwn]
		result = append(result, shared.DrivePlacementCapacity{
			WWN: wwn, OperationalState: string(capacity.OperationalState),
			PlacementAvailableBytes: capacity.PlacementAvailableBytes,
			ReservedBytes:           capacity.ReservedBytes, AllocatableBytes: capacity.AllocatableBytes,
		})
	}
	return result, nil
}

// [PlacementReservationAdmission]
// ReservePlacementCapacity atomically reserves a complete multi-Drive plan.
func (layer *Management) ReservePlacementCapacity(ctx context.Context, reservationID string, requiredBytesByDrive map[string]uint64) error {
	return layer.reservePlacementCapacity(ctx, reservationID, requiredBytesByDrive)
}

// [VersionPlacementPlan]
// ReleasePlacementCapacity releases a plan reservation after its physical usage is accounted.
func (layer *Management) ReleasePlacementCapacity(reservationID string) bool {
	return layer.releasePlacementCapacity(reservationID)
}
