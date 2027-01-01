package management

import (
	"context"
	"fmt"
	"sort"
	"syscall"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
)

// [DrivePlacementCapacity]
// PlacementCapacitySnapshot projects the capacity ledgers owned by each I/O layer.
func (layer *Management) PlacementCapacitySnapshot(ctx context.Context) ([]shared.DrivePlacementCapacity, error) {
	if ctx == nil {
		return nil, fmt.Errorf("placement capacity context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(layer.ios) != len(layer.driveOrder) {
		return nil, fmt.Errorf("I/O source count %d does not match configured Drive count %d", len(layer.ios), len(layer.driveOrder))
	}
	if err := layer.refreshDriveControlStates(ctx); err != nil {
		return nil, fmt.Errorf("refresh Drive capacity observations: %w", err)
	}
	states := layer.driveControlStateSnapshot()
	result := make([]shared.DrivePlacementCapacity, 0, len(layer.driveOrder))
	for index, wwn := range layer.driveOrder {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		snapshot, err := layer.ios[index].GetCapacitySnapshot(ctx)
		if err != nil {
			return nil, fmt.Errorf("get capacity snapshot for Drive %q: %w", wwn, err)
		}
		state := states[wwn]
		capacity := shared.DrivePlacementCapacity{
			WWN: wwn, OperationalState: string(state.OperationalState),
			ReservedBytes: snapshot.ReservedBytes,
		}
		if state.OperationalState == DriveOperationalAvailable && snapshot.CapacityAvailable {
			capacity.PlacementAvailableBytes = snapshot.Capacity.AvailableBytes
			capacity.AllocatableBytes = snapshot.AllocatableBytes
		}
		result = append(result, capacity)
	}
	return result, nil
}

// [PlacementReservationAdmission]
// ReservePlacementFiles reserves a complete physical-file batch. Each I/O layer
// validates and commits its own subset atomically; prior subsets are rolled back
// if a later layer rejects the batch.
func (layer *Management) ReservePlacementFiles(ctx context.Context, reservations []shared.PhysicalFileReservation) error {
	if ctx == nil {
		return fmt.Errorf("placement reservation context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(reservations) == 0 {
		return fmt.Errorf("at least one physical file reservation is required")
	}
	if len(layer.ios) != len(layer.driveOrder) {
		return fmt.Errorf("I/O source count %d does not match configured Drive count %d", len(layer.ios), len(layer.driveOrder))
	}
	if err := layer.refreshDriveControlStates(ctx); err != nil {
		return fmt.Errorf("refresh Drive capacity observations: %w", err)
	}
	states := layer.driveControlStateSnapshot()
	byIO := make(map[int][]physicalio.CapacityReservation)
	seen := make(map[string]struct{}, len(reservations))
	indexes := make([]int, 0, len(reservations))
	for _, reservation := range reservations {
		if reservation.ID == "" || reservation.Bytes == 0 {
			return fmt.Errorf("physical file reservation requires a non-empty ID and positive size")
		}
		if _, exists := seen[reservation.ID]; exists {
			return fmt.Errorf("duplicate physical file reservation %q", reservation.ID)
		}
		seen[reservation.ID] = struct{}{}
		if reservation.IOIndex < 0 || reservation.IOIndex >= len(layer.ios) {
			return fmt.Errorf("physical file reservation references invalid I/O index %d", reservation.IOIndex)
		}
		if states[layer.driveOrder[reservation.IOIndex]].OperationalState != DriveOperationalAvailable {
			return fmt.Errorf("Drive %q is unavailable for placement: %w", layer.driveOrder[reservation.IOIndex], syscall.ENOSPC)
		}
		if _, exists := byIO[reservation.IOIndex]; !exists {
			indexes = append(indexes, reservation.IOIndex)
		}
		byIO[reservation.IOIndex] = append(byIO[reservation.IOIndex], physicalio.CapacityReservation{ID: reservation.ID, Bytes: reservation.Bytes})
	}
	sort.Ints(indexes)
	reservedIndexes := make([]int, 0, len(indexes))
	for _, index := range indexes {
		if err := ctx.Err(); err != nil {
			layer.releasePlacementFiles(reservedIndexes, byIO)
			return err
		}
		if err := layer.ios[index].ReserveCapacity(ctx, byIO[index]); err != nil {
			layer.releasePlacementFiles(reservedIndexes, byIO)
			return fmt.Errorf("reserve physical files on Drive %q: %w", layer.driveOrder[index], err)
		}
		reservedIndexes = append(reservedIndexes, index)
	}
	return nil
}

func (layer *Management) releasePlacementFiles(indexes []int, reservations map[int][]physicalio.CapacityReservation) {
	for _, index := range indexes {
		for _, reservation := range reservations[index] {
			layer.ios[index].ReleaseCapacityReservation(reservation.ID)
		}
	}
}

// ReleasePlacementFile releases one physical file's reservation from its owner.
func (layer *Management) ReleasePlacementFile(ioIndex int, reservationID string) bool {
	if ioIndex < 0 || ioIndex >= len(layer.ios) || layer.ios[ioIndex] == nil {
		return false
	}
	return layer.ios[ioIndex].ReleaseCapacityReservation(reservationID)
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
