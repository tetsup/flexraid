package orchestration

import (
	"context"
	"fmt"
	"syscall"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

// validateResizeCapacity rejects impossible growth before building a placement
// plan or allocating per-stripe metadata. It counts distributable data stripes,
// not the aggregate raw byte capacity.
func (layer *Orchestration) validateResizeCapacity(ctx context.Context, old header, newSize uint64) error {
	if newSize > cfg.MaxFileSize {
		return syscall.EFBIG
	}
	if newSize <= old.Size {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var capacities []shared.Capacity
	if layer.placementReservations != nil {
		projection, projectionErr := layer.placementReservations.PlacementCapacitySnapshot(ctx)
		if projectionErr != nil {
			return fmt.Errorf("get placement capacity for resize: %w", projectionErr)
		}
		capacities = make([]shared.Capacity, len(projection))
		for index, drive := range projection {
			capacities[index] = shared.Capacity{AvailableBytes: drive.AllocatableBytes}
		}
	} else {
		capacity, capacityErr := layer.distribution.GetCapacity(distribution.CapacityRequest{Context: ctx})
		if capacityErr != nil {
			return fmt.Errorf("get capacity for resize: %w", capacityErr)
		}
		capacities = capacity.Capacities
	}

	policy := cfg.DefaultPlacement()
	if err := validatePersistencePlacement(policy); err != nil {
		return err
	}
	newGeometry, err := derivePlacementGeometry(
		newSize, []int{2, policy.DataChunks}, uint32(cfg.MinimumChunkSize), policy.MaxChunkSize,
	)
	if err != nil {
		return err
	}
	newFirstLayout, err := distributionLayout(newGeometry.Layout)
	if err != nil {
		return err
	}
	firstChunk := uint32(cfg.MinimumChunkSize)
	firstIndexes := distribution.StripeIOIndexesResponse{}
	firstRequired := int(newFirstLayout.NumChunks)
	if newFirstLayout.Type == distribution.LayoutParity {
		firstRequired++
	}
	if layer.placementReservations == nil {
		firstIndexes, err = layer.distribution.StripeIOIndexes(distribution.StripeIOIndexesRequest{
			ObjectID: old.ObjectID, StripeID: storage.StripeID(0),
		})
		if err != nil || len(firstIndexes.IOIndexes) != firstRequired {
			firstIndexes.IOIndexes, err = selectIOIndexes(capacities, firstRequired)
			if err != nil {
				return fmt.Errorf("select devices for first stripe: %w", err)
			}
		}
	} else {
		firstIndexes.IOIndexes, err = selectIOIndexes(capacities, firstRequired)
		if err != nil {
			return fmt.Errorf("select devices for first stripe: %w", err)
		}
	}
	available := make([]uint64, len(capacities))
	for i, item := range capacities {
		available[i] = item.AvailableBytes
	}
	firstPhysicalChunkBytes := uint64(firstChunk)
	for _, index := range firstIndexes.IOIndexes {
		if index < 0 || index >= len(available) {
			return fmt.Errorf("invalid I/O index %d for first stripe", index)
		}
		if available[index] < firstPhysicalChunkBytes {
			return syscall.ENOSPC
		}
		available[index] -= firstPhysicalChunkBytes
	}
	if newGeometry.StripeCount == 1 {
		return nil
	}
	regularLayout := newFirstLayout
	regularChunk := newGeometry.Stripe1ChunkSize
	regularCapacity := uint64(regularChunk) * uint64(regularLayout.NumChunks)
	if regularCapacity == 0 {
		return syscall.ENOSPC
	}
	newCount := newGeometry.StripeCount - 1

	var oldCount uint64
	oldFirst, oldGeometryErr := geometryFor(old, 0)
	oldRegularCapacity := uint64(old.Layout.ChunkSize) * uint64(oldFirst.Layout.NumChunks)
	sameGeometry := oldGeometryErr == nil && oldFirst.Layout == newFirstLayout &&
		old.Layout.ChunkSize == regularChunk && oldFirst.ChunkSize == firstChunk
	if sameGeometry && old.Size > oldFirst.Capacity && oldRegularCapacity > 0 {
		oldCount = 1 + (old.Size-oldFirst.Capacity-1)/oldRegularCapacity
	}
	required := uint64(0)
	if newCount > oldCount {
		required = newCount - oldCount
	}
	if sameGeometry && old.Size > oldFirst.Capacity && old.Size%oldRegularCapacity != 0 {
		// The old partial tail must be rewritten to add its zero-filled suffix.
		required++
	}
	if required == 0 {
		return nil
	}

	devicesPerStripe := int(regularLayout.NumChunks)
	if regularLayout.Type == distribution.LayoutParity {
		devicesPerStripe++
	}
	regularPhysicalChunkBytes := uint64(regularChunk)
	chunksPerDevice := make([]uint64, len(available))
	for i, bytes := range available {
		chunksPerDevice[i] = bytes / regularPhysicalChunkBytes
	}
	if maxDistributableStripeCount(chunksPerDevice, devicesPerStripe) < required {
		return syscall.ENOSPC
	}
	return nil
}

func maxDistributableStripeCount(available []uint64, devicesPerStripe int) uint64 {
	if devicesPerStripe <= 0 || len(available) < devicesPerStripe {
		return 0
	}
	var total uint64
	for _, value := range available {
		if ^uint64(0)-total < value {
			total = ^uint64(0)
			break
		}
		total += value
	}
	low, high := uint64(0), total/uint64(devicesPerStripe)
	for low < high {
		mid := low + (high-low+1)/2
		var usable uint64
		for _, value := range available {
			add := value
			if add > mid {
				add = mid
			}
			if ^uint64(0)-usable < add {
				usable = ^uint64(0)
				break
			}
			usable += add
		}
		if mid > ^uint64(0)/uint64(devicesPerStripe) ||
			usable < mid*uint64(devicesPerStripe) {
			high = mid - 1
		} else {
			low = mid
		}
	}
	return low
}
