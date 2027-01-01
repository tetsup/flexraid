package orchestration

import (
	"context"
	"fmt"
	"sort"
	"syscall"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type stripeReservationPlan struct {
	indexesByStripe        map[uint64][]int
	reservationIDsByStripe map[uint64]map[int]string
	reservations           []shared.PhysicalFileReservation
}

type placementDriveCandidate struct {
	index     int
	remaining uint64
}

// [GeometryBackedVersionPlacementPlan]
// [PlacementReservationAdmission]
// reserveDirtyStripePlacement plans every dirty Stripe before writing any of
// them, then atomically reserves the physical-file batch in each owning I/O layer.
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
	plan.indexesByStripe = make(map[uint64][]int)
	plan.reservationIDsByStripe = make(map[uint64]map[int]string)
	reservationID, err := shared.NewObjectID()
	if err != nil {
		return stripeReservationPlan{}, fmt.Errorf("generate placement reservation ID: %w", err)
	}
	reservationPrefix := reservationID.String()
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
			// [PhysicalChunkReservationSize]
			// Reserve the complete physical Chunk allocation unit even when the
			// mirror's final raw payload is shorter than one filesystem block.
			physicalFileBytes := uint64(geometry.ChunkSize)
			indexes, selectErr := selectReservedIOIndexes(capacities, remaining, required, physicalFileBytes)
			if selectErr != nil {
				return stripeReservationPlan{}, fmt.Errorf("select Drives for stripe %d: %w", id, selectErr)
			}
			plan.indexesByStripe[id] = indexes
			stripeReservations := make(map[int]string, len(indexes))
			for chunkIndex, ioIndex := range indexes {
				if ioIndex < 0 || ioIndex >= len(capacities) || capacities[ioIndex].WWN == "" {
					return stripeReservationPlan{}, fmt.Errorf("invalid I/O index %d for Stripe %d", ioIndex, id)
				}
				fileReservationID := fmt.Sprintf("%s:%d:%d", reservationPrefix, id, chunkIndex)
				stripeReservations[chunkIndex] = fileReservationID
				plan.reservations = append(plan.reservations, shared.PhysicalFileReservation{
					IOIndex: ioIndex, ID: fileReservationID, Bytes: physicalFileBytes,
				})
			}
			plan.reservationIDsByStripe[id] = stripeReservations
			if id == item.end {
				break
			}
		}
	}
	if len(plan.reservations) == 0 {
		return plan, nil
	}
	if err := layer.placementReservations.ReservePlacementFiles(ctx, plan.reservations); err != nil {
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
