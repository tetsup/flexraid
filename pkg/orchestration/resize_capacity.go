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

	first, err := geometryFor(old, 0)
	if err != nil {
		return err
	}
	var firstLayout distribution.Layout
	var firstChunk uint32
	var firstCapacity uint64
	var regularLayout distribution.Layout
	var regularChunk uint32
	if newSize <= first.Capacity {
		plan, planErr := planPlacement(newSize)
		if planErr != nil {
			return planErr
		}
		firstLayout, err = distributionLayout(plan[0].Layout)
		if err != nil {
			return err
		}
		firstChunk = cfg.MinimumChunkSize
		firstCapacity = first.Capacity
		regularLayout = firstLayout
	} else if first.Layout.Type == distribution.LayoutParity {
		firstLayout = first.Layout
		firstChunk = cfg.MinimumChunkSize
		firstCapacity = first.Capacity
		regularLayout = first.Layout
		regularChunk = old.Layout.ChunkSize
	} else {
		p := cfg.DefaultPlacement()
		firstCapacity = cfg.HeaderDataCapacity + uint64(p.DataChunks-1)*uint64(cfg.MinimumChunkSize)
		firstLayout = distribution.Layout{Type: distribution.LayoutParity, NumChunks: uint8(p.DataChunks)}
		firstChunk = cfg.MinimumChunkSize
		regularLayout = firstLayout
		if newSize > firstCapacity {
			remaining := newSize - firstCapacity
			blockCapacity := uint64(p.DataChunks) * uint64(cfg.MinimumChunkSize)
			blocks := 1 + (remaining-1)/blockCapacity
			chunk := blocks * uint64(cfg.MinimumChunkSize)
			if chunk > uint64(p.MaxChunkSize) {
				chunk = uint64(p.MaxChunkSize)
			}
			regularChunk = uint32(chunk)
		}
	}

	firstRequired := int(firstLayout.NumChunks)
	if firstLayout.Type == distribution.LayoutParity {
		firstRequired++
	}
	firstIndexes := distribution.StripeIOIndexesResponse{}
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
	for _, index := range firstIndexes.IOIndexes {
		if index < 0 || index >= len(available) {
			return fmt.Errorf("invalid I/O index %d for first stripe", index)
		}
		if available[index] < uint64(firstChunk) {
			return syscall.ENOSPC
		}
		available[index] -= uint64(firstChunk)
	}
	if regularChunk == 0 || newSize <= firstCapacity {
		return nil
	}
	regularCapacity := uint64(regularChunk) * uint64(regularLayout.NumChunks)
	if regularCapacity == 0 {
		return syscall.ENOSPC
	}
	newCount := 1 + (newSize-firstCapacity-1)/regularCapacity

	devicesPerStripe := int(regularLayout.NumChunks)
	if regularLayout.Type == distribution.LayoutParity {
		devicesPerStripe++
	}

	var oldCount uint64
	if first.Layout.Type == distribution.LayoutParity && old.Size > firstCapacity {
		oldRegularCapacity := uint64(old.Layout.ChunkSize) * uint64(first.Layout.NumChunks)
		if oldRegularCapacity > 0 {
			oldCount = 1 + (old.Size-firstCapacity-1)/oldRegularCapacity
		}
	}
	required := uint64(0)
	if newCount > oldCount {
		required = newCount - oldCount
	}
	if first.Layout.Type == distribution.LayoutParity && old.Size > firstCapacity &&
		old.Size%(uint64(old.Layout.ChunkSize)*uint64(first.Layout.NumChunks)) != 0 {
		// The old partial tail must be rewritten to add its zero-filled suffix.
		required++
	}
	if required == 0 {
		return nil
	}

	chunksPerDevice := make([]uint64, len(available))
	for i, bytes := range available {
		chunksPerDevice[i] = bytes / uint64(regularChunk)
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
