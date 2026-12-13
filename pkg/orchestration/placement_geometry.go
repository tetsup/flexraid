package orchestration

import (
	"fmt"
	"math"
	"sort"

	cfg "github.com/tetsup/flexraid/pkg/shared/config"
)

type placementGeometry struct {
	Layout              layout
	Stripe0DataCapacity uint64
	Stripe1ChunkSize    uint32
	StripeCount         uint64
}

// derivePlacementGeometry selects the smallest allowed data-dispersal count
// that can hold the file in Stripe 0. N=2 is the two-copy Mirror layout;
// N>=3 is a single-parity layout. If Stripe 0 is insufficient, it derives the
// first data-Stripe size and count using block-aligned chunks.
// [PlacementGeometrySelection]
func derivePlacementGeometry(size uint64, allowedN []int, stripe0ChunkSize, maxDataChunkSize uint32) (placementGeometry, error) {
	if len(allowedN) == 0 || stripe0ChunkSize <= uint32(cfg.HeaderReservedSize) ||
		uint64(stripe0ChunkSize)%cfg.BlockSize != 0 || maxDataChunkSize < uint32(cfg.BlockSize) ||
		uint64(maxDataChunkSize)%cfg.BlockSize != 0 {
		return placementGeometry{}, fmt.Errorf("invalid placement geometry configuration")
	}

	ns := append([]int(nil), allowedN...)
	sort.Ints(ns)
	for i, n := range ns {
		if n < 2 || n > 8 || (i > 0 && n == ns[i-1]) {
			return placementGeometry{}, fmt.Errorf("invalid allowed data-dispersal count %d", n)
		}
	}

	selectedN := ns[len(ns)-1]
	var stripe0Capacity uint64
	for _, n := range ns {
		capacity := uint64(stripe0ChunkSize) - cfg.HeaderReservedSize
		if n >= 3 {
			capacity = uint64(stripe0ChunkSize)*uint64(n) - cfg.HeaderReservedSize
		}
		if size <= capacity {
			selectedN = n
			stripe0Capacity = capacity
			break
		}
	}
	if stripe0Capacity == 0 {
		stripe0Capacity = uint64(stripe0ChunkSize) - cfg.HeaderReservedSize
		if selectedN >= 3 {
			stripe0Capacity = uint64(stripe0ChunkSize)*uint64(selectedN) - cfg.HeaderReservedSize
		}
	}

	if selectedN == 2 {
		if size > stripe0Capacity {
			return placementGeometry{}, fmt.Errorf("file size %d exceeds the capacity of all allowed layouts", size)
		}
		return placementGeometry{
			Layout:              layout{Mode: layoutModeMirror, ChunkSize: uint32(cfg.BlockSize), DataChunks: 2},
			Stripe0DataCapacity: stripe0Capacity,
			Stripe1ChunkSize:    uint32(cfg.BlockSize),
			StripeCount:         1,
		}, nil
	}

	result := placementGeometry{
		Layout:              layout{Mode: layoutModeStripe, ChunkSize: uint32(cfg.BlockSize), DataChunks: uint16(selectedN), ParityChunks: 1},
		Stripe0DataCapacity: stripe0Capacity,
		Stripe1ChunkSize:    uint32(cfg.BlockSize),
		StripeCount:         1,
	}
	if size <= stripe0Capacity {
		return result, nil
	}

	remaining := size - stripe0Capacity
	blockCapacity := uint64(selectedN) * cfg.BlockSize
	blocks := 1 + (remaining-1)/blockCapacity
	chunkSize := blocks * cfg.BlockSize
	if chunkSize > uint64(maxDataChunkSize) {
		chunkSize = uint64(maxDataChunkSize)
	}
	regularCapacity := chunkSize * uint64(selectedN)
	if regularCapacity == 0 {
		return placementGeometry{}, fmt.Errorf("invalid zero regular Stripe capacity")
	}
	regularStripeCount := 1 + (remaining-1)/regularCapacity
	if regularStripeCount > 1 && chunkSize != uint64(maxDataChunkSize) {
		chunkSize = uint64(maxDataChunkSize)
		regularCapacity = chunkSize * uint64(selectedN)
		regularStripeCount = 1 + (remaining-1)/regularCapacity
	}
	if regularStripeCount >= uint64(math.MaxInt) {
		return placementGeometry{}, fmt.Errorf("stripe count exceeds addressable range")
	}

	result.Layout.ChunkSize = uint32(chunkSize)
	result.Stripe1ChunkSize = uint32(chunkSize)
	result.StripeCount = regularStripeCount + 1 // Include Stripe 0.
	return result, nil
}
