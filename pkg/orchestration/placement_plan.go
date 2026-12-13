package orchestration

import (
	"fmt"
	"sort"

	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
)

type stripePlacement struct {
	StripeID  uint64
	ChunkSize uint32
	Layout    layout
	DataSize  uint64
}

// [GeometryBackedObjectPlacementPlan]
// planPlacement returns the logical capacity and physical layout for each stripe.
func planPlacement(size uint64, overrides ...cfg.Placement) ([]stripePlacement, error) {
	p := cfg.DefaultPlacement()
	if len(overrides) > 1 {
		return nil, fmt.Errorf("at most one placement override")
	}
	if len(overrides) == 1 {
		p = overrides[0]
	}
	if err := validatePersistencePlacement(p); err != nil {
		return nil, err
	}
	geometry, err := derivePlacementGeometry(
		size,
		[]int{2, p.DataChunks},
		uint32(cfg.MinimumChunkSize),
		p.MaxChunkSize,
	)
	if err != nil {
		return nil, err
	}

	first := stripePlacement{
		StripeID:  0,
		ChunkSize: uint32(cfg.MinimumChunkSize),
		Layout:    geometry.Layout,
		DataSize:  size,
	}
	if first.DataSize > geometry.Stripe0DataCapacity {
		first.DataSize = geometry.Stripe0DataCapacity
	}
	plan := []stripePlacement{first}
	remaining := size - first.DataSize
	for stripeID := uint64(1); remaining > 0; stripeID++ {
		capacity := uint64(geometry.Stripe1ChunkSize) * uint64(geometry.Layout.DataChunks)
		if geometry.Layout.Mode == layoutModeMirror || capacity == 0 {
			return nil, fmt.Errorf("invalid regular Stripe geometry")
		}
		dataSize := remaining
		if dataSize > capacity {
			dataSize = capacity
		}
		stripeLayout := geometry.Layout
		stripeLayout.ChunkSize = geometry.Stripe1ChunkSize
		plan = append(plan, stripePlacement{
			StripeID: stripeID, ChunkSize: geometry.Stripe1ChunkSize,
			Layout: stripeLayout, DataSize: dataSize,
		})
		remaining -= dataSize
	}
	if uint64(len(plan)) != geometry.StripeCount {
		return nil, fmt.Errorf("derived placement has %d Stripes, expected %d", len(plan), geometry.StripeCount)
	}
	return plan, nil
}

// [PlacementResizeTransition]
// planPlacementForResize re-derives the complete placement for every size
// change. Unchanged stripes are retained by rebuildFileCacheFromStripes when
// their logical range and physical geometry still match.
func planPlacementForResize(_ header, size uint64) ([]stripePlacement, error) {
	return planPlacement(size)
}

func selectIOIndexes(capacities []shared.Capacity, count int) ([]int, error) {
	if count < 1 || count > len(capacities) {
		return nil, fmt.Errorf("cannot select %d I/Os from %d", count, len(capacities))
	}
	indexes := make([]int, len(capacities))
	for index := range indexes {
		indexes[index] = index
	}
	sort.SliceStable(indexes, func(i, j int) bool {
		return capacities[indexes[i]].AvailableBytes > capacities[indexes[j]].AvailableBytes
	})
	return indexes[:count], nil
}

func validatePersistencePlacement(p cfg.Placement) error {
	if p.DiskCount < 1 || p.DiskCount > 9 || p.DataChunks < 3 || p.DataChunks > 8 ||
		p.ParityChunks != 1 || p.DiskCount < p.DataChunks+p.ParityChunks {
		return fmt.Errorf("invalid placement layout")
	}
	if p.MaxChunkSize < cfg.MinimumChunkSize || p.MaxChunkSize%cfg.MinimumChunkSize != 0 {
		return fmt.Errorf("invalid maximum chunk size")
	}
	return nil
}
