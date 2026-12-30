package orchestration

import (
	"context"
	"fmt"
	"math"
	"sort"
	"syscall"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type stripeReservationPlan struct {
	indexesByStripe map[uint64][]int
	reservationID   string
}

type placementDriveCandidate struct {
	index     int
	remaining uint64
}

// [GeometryBackedVersionPlacementPlan]
// [PlacementReservationAdmission]
// reserveDirtyStripePlacement plans every dirty Stripe before writing any of
// them, then atomically reserves the aggregate physical bytes by Drive.
func (layer *Orchestration) reserveDirtyStripePlacement(
	ctx context.Context,
	file *runtimeFile,
	ranges []stripeRange,
) (stripeReservationPlan, error) {
	plan := stripeReservationPlan{}
	if layer.placementReservations == nil {
		return plan, nil
	}
	capacities, err := layer.placementReservations.PlacementCapacitySnapshot(ctx)
	if err != nil {
		return plan, fmt.Errorf("get placement capacity snapshot: %w", err)
	}
	remaining := make([]uint64, len(capacities))
	for index, capacity := range capacities {
		if capacity.OperationalState == "Available" {
			remaining[index] = capacity.AllocatableBytes
		}
	}
	requiredByDrive := make(map[string]uint64)
	plan.indexesByStripe = make(map[uint64][]int)
	flagStripeID, _, flagIDErr := zeroStripeFlagFileID(file.header)
	if flagIDErr != nil {
		return stripeReservationPlan{}, flagIDErr
	}
	for _, item := range ranges {
		for id := item.start; ; id++ {
			entry := file.stripeCache[id]
			isZero := containsStripeRange(file.zeroStripeRanges, id)
			if (entry == nil || entry.state != stripeCacheDirty) && !isZero {
				if id == item.end {
					break
				}
				continue
			}
			geometry, geometryErr := geometryFor(file.header, storage.StripeID(id))
			if storage.StripeID(id) == flagStripeID {
				geometry, geometryErr = zeroStripeFlagGeometry(file.header)
			}
			if geometryErr != nil {
				return stripeReservationPlan{}, geometryErr
			}
			required := int(geometry.Layout.NumChunks)
			if geometry.Layout.Type == distribution.LayoutParity {
				required++
			}
			indexes, selectErr := selectReservedIOIndexes(capacities, remaining, required, uint64(geometry.ChunkSize))
			if selectErr != nil {
				return stripeReservationPlan{}, fmt.Errorf("select Drives for stripe %d: %w", id, selectErr)
			}
			for _, index := range indexes {
				wwn := capacities[index].WWN
				if wwn == "" || math.MaxUint64-requiredByDrive[wwn] < uint64(geometry.ChunkSize) {
					return stripeReservationPlan{}, fmt.Errorf("invalid or overflowing reservation for Drive index %d", index)
				}
				requiredByDrive[wwn] += uint64(geometry.ChunkSize)
			}
			plan.indexesByStripe[id] = indexes
			if id == item.end {
				break
			}
		}
	}
	if len(requiredByDrive) == 0 {
		return plan, nil
	}
	reservationID, err := shared.NewObjectID()
	if err != nil {
		return stripeReservationPlan{}, fmt.Errorf("generate placement reservation ID: %w", err)
	}
	plan.reservationID = reservationID.String()
	if err := layer.placementReservations.ReservePlacementCapacity(ctx, plan.reservationID, requiredByDrive); err != nil {
		return stripeReservationPlan{}, err
	}
	return plan, nil
}

func selectReservedIOIndexes(
	capacities []shared.DrivePlacementCapacity,
	remaining []uint64,
	count int,
	requiredBytes uint64,
) ([]int, error) {
	if count < 1 || len(capacities) != len(remaining) || len(capacities) < count || requiredBytes == 0 {
		return nil, syscall.ENOSPC
	}
	candidates := make([]placementDriveCandidate, 0, len(capacities))
	for index, capacity := range capacities {
		if capacity.OperationalState != "Available" || remaining[index] < requiredBytes {
			continue
		}
		candidates = append(candidates, placementDriveCandidate{index: index, remaining: remaining[index]})
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].remaining == candidates[j].remaining {
			return candidates[i].index < candidates[j].index
		}
		return candidates[i].remaining > candidates[j].remaining
	})
	if len(candidates) < count {
		return nil, syscall.ENOSPC
	}
	indexes := make([]int, count)
	for i := 0; i < count; i++ {
		indexes[i] = candidates[i].index
		remaining[indexes[i]] -= requiredBytes
	}
	return indexes, nil
}
