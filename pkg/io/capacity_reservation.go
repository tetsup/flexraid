package io

import (
	"context"
	"errors"
	"fmt"
	"math"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/platform"
	"github.com/tetsup/flexraid/pkg/shared"
)

type capacityReservationEntry struct {
	bytes   uint64
	writing bool
}

// CapacityReservation identifies one physical file's reserved capacity.
type CapacityReservation struct {
	ID    string
	Bytes uint64
}

// CapacitySnapshot is the latest physical capacity and its unconsumed reservations.
type CapacitySnapshot struct {
	Capacity          shared.Capacity
	CapacityAvailable bool
	ReservedBytes     uint64
	AllocatableBytes  uint64
	RetrievedAt       time.Time
}

// [PlacementReservationAdmission]
// ReserveCapacity atomically reserves capacity for a batch of physical files.
func (layer *IO) ReserveCapacity(ctx context.Context, reservations []CapacityReservation) error {
	if ctx == nil {
		return errors.New("capacity reservation context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(reservations) == 0 {
		return errors.New("at least one physical file reservation is required")
	}
	if err := layer.refreshCapacity(ctx); err != nil {
		return fmt.Errorf("refresh physical capacity before reservation: %w", err)
	}

	var requested uint64
	seen := make(map[string]struct{}, len(reservations))
	for _, reservation := range reservations {
		if reservation.ID == "" || reservation.Bytes == 0 {
			return errors.New("physical file reservation requires a non-empty ID and positive size")
		}
		if _, exists := seen[reservation.ID]; exists {
			return fmt.Errorf("duplicate physical file reservation %q", reservation.ID)
		}
		seen[reservation.ID] = struct{}{}
		if math.MaxUint64-requested < reservation.Bytes {
			return syscall.ENOSPC
		}
		requested += reservation.Bytes
	}

	layer.capacityMu.Lock()
	defer layer.capacityMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	for id := range seen {
		if _, exists := layer.capacityReservations[id]; exists {
			return fmt.Errorf("physical file reservation %q already exists", id)
		}
	}
	if !layer.capacityAvailable || requested > layer.allocatableBytes {
		return syscall.ENOSPC
	}
	for _, reservation := range reservations {
		layer.capacityReservations[reservation.ID] = capacityReservationEntry{bytes: reservation.Bytes}
	}
	layer.reservedBytes += requested
	layer.recomputeAllocatableLocked()
	return nil
}

// [PhysicalFileReservationRelease]
// ReleaseCapacityReservation releases one physical file's unconsumed reservation.
func (layer *IO) ReleaseCapacityReservation(id string) bool {
	if id == "" {
		return false
	}
	layer.capacityMu.Lock()
	defer layer.capacityMu.Unlock()
	if reservation, exists := layer.capacityReservations[id]; exists && reservation.writing {
		return false
	}
	released := layer.removeCapacityReservationLocked(id)
	if released {
		layer.recomputeAllocatableLocked()
	}
	return released
}

func (layer *IO) removeCapacityReservationLocked(id string) bool {
	reservation, exists := layer.capacityReservations[id]
	if !exists {
		return false
	}
	delete(layer.capacityReservations, id)
	if layer.reservedBytes >= reservation.bytes {
		layer.reservedBytes -= reservation.bytes
	} else {
		layer.reservedBytes = 0
	}
	return true
}

// [DrivePlacementCapacity]
// GetCapacitySnapshot returns a detached view of the current I/O capacity ledger.
func (layer *IO) GetCapacitySnapshot(ctx context.Context) (CapacitySnapshot, error) {
	if ctx == nil {
		return CapacitySnapshot{}, errors.New("capacity snapshot context is required")
	}
	if err := ctx.Err(); err != nil {
		return CapacitySnapshot{}, err
	}
	if err := layer.refreshCapacity(ctx); err != nil {
		return CapacitySnapshot{}, err
	}
	layer.capacityMu.Lock()
	defer layer.capacityMu.Unlock()
	return layer.capacitySnapshotLocked(), nil
}

func (layer *IO) capacitySnapshotLocked() CapacitySnapshot {
	return CapacitySnapshot{
		Capacity:          layer.physicalCapacity,
		CapacityAvailable: layer.capacityAvailable,
		ReservedBytes:     layer.reservedBytes,
		AllocatableBytes:  layer.allocatableBytes,
		RetrievedAt:       layer.capacityRetrievedAt,
	}
}

func (layer *IO) updateCapacity(capacity shared.Capacity, available bool, retrievedAt time.Time) {
	layer.capacityMu.Lock()
	if !retrievedAt.IsZero() && !layer.capacityRetrievedAt.IsZero() && retrievedAt.Before(layer.capacityRetrievedAt) {
		layer.capacityMu.Unlock()
		return
	}
	layer.physicalCapacity = capacity
	layer.capacityAvailable = available
	layer.capacityRetrievedAt = retrievedAt
	layer.recomputeAllocatableLocked()
	layer.capacityMu.Unlock()
}

func (layer *IO) refreshCapacity(ctx context.Context) error {
	if ctx == nil {
		return errors.New("capacity refresh context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	layer.capacityRefreshMu.Lock()
	defer layer.capacityRefreshMu.Unlock()
	result, err := platform.GetCapacity(platform.CapacityRequest{Context: ctx, Root: layer.root})
	retrievedAt := time.Now()
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		layer.updateCapacity(shared.Capacity{}, false, retrievedAt)
		return err
	}
	layer.updateCapacity(result.Capacity, true, retrievedAt)
	return nil
}

// completePhysicalWrite refreshes the observed capacity and consumes the file
// reservation while holding the same ledger lock, so no admission can use the
// pre-write capacity between reservation removal and the new observation.
func (layer *IO) completePhysicalWrite(id string) {
	layer.capacityRefreshMu.Lock()
	result, err := platform.GetCapacity(platform.CapacityRequest{Context: context.Background(), Root: layer.root})
	retrievedAt := time.Now()
	layer.capacityMu.Lock()
	if err != nil {
		layer.capacityAvailable = false
		layer.physicalCapacity = shared.Capacity{}
		layer.capacityRetrievedAt = retrievedAt
	} else {
		layer.physicalCapacity = result.Capacity
		layer.capacityAvailable = true
		layer.capacityRetrievedAt = retrievedAt
	}
	layer.removeCapacityReservationLocked(id)
	layer.recomputeAllocatableLocked()
	layer.capacityMu.Unlock()
	layer.capacityRefreshMu.Unlock()
}

func (layer *IO) recomputeAllocatableLocked() {
	layer.allocatableBytes = 0
	if layer.capacityAvailable && layer.physicalCapacity.AvailableBytes > layer.reservedBytes {
		layer.allocatableBytes = layer.physicalCapacity.AvailableBytes - layer.reservedBytes
	}
}

func (layer *IO) beginPhysicalWrite(id string, requiredBytes uint64) error {
	if id == "" {
		return nil
	}
	layer.capacityMu.Lock()
	defer layer.capacityMu.Unlock()
	reservation, exists := layer.capacityReservations[id]
	if !exists {
		return fmt.Errorf("physical file reservation %q does not exist", id)
	}
	if reservation.writing {
		return fmt.Errorf("physical file reservation %q is already being written", id)
	}
	if requiredBytes > reservation.bytes {
		return fmt.Errorf("physical file reservation %q is smaller than write: %w", id, syscall.ENOSPC)
	}
	reservation.writing = true
	layer.capacityReservations[id] = reservation
	return nil
}

func (layer *IO) cancelPhysicalWrite(id string) {
	if id == "" {
		return
	}
	layer.capacityMu.Lock()
	if reservation, exists := layer.capacityReservations[id]; exists {
		reservation.writing = false
		layer.capacityReservations[id] = reservation
		if layer.removeCapacityReservationLocked(id) {
			layer.recomputeAllocatableLocked()
		}
	}
	layer.capacityMu.Unlock()
}
