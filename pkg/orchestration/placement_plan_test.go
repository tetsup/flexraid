package orchestration

import (
	"reflect"
	"testing"

	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
)

// [GeometryBackedObjectPlacementPlan]
func TestPlanPlacementMirrorBoundary(t *testing.T) {
	plan, err := planPlacement(3072)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan) != 1 || plan[0].Layout.Mode != layoutModeMirror || plan[0].DataSize != 3072 {
		t.Fatalf("unexpected mirror plan: %#v", plan)
	}
	plan, err = planPlacement(3073)
	if err != nil {
		t.Fatal(err)
	}
	if plan[0].Layout.Mode != layoutModeStripe || plan[0].DataSize != 3073 {
		t.Fatalf("unexpected parity plan: %#v", plan)
	}
}

func TestPlanPlacementOverrideAndMaximum(t *testing.T) {
	policy := cfg.Placement{DiskCount: 5, DataChunks: 4, ParityChunks: 1, MaxChunkSize: 8192}
	for _, size := range []uint64{3073, 11264, 11265, 100000, 10 << 20} {
		plan, err := planPlacement(size, policy)
		if err != nil {
			t.Fatalf("size %d: %v", size, err)
		}
		if len(plan) < 1 {
			t.Fatalf("empty plan for %d", size)
		}
		for i, stripe := range plan {
			if i > 0 && (stripe.ChunkSize < 4096 || stripe.ChunkSize > 8192 || stripe.ChunkSize%4096 != 0) {
				t.Fatalf("stripe %d chunk size %d", i, stripe.ChunkSize)
			}
		}
	}
}

func TestPlanPlacementRejectsInvalidOverride(t *testing.T) {
	_, err := planPlacement(9000, cfg.Placement{DiskCount: 1, DataChunks: 3, ParityChunks: 1, MaxChunkSize: 2 * 1024 * 1024})
	if err == nil {
		t.Fatal("expected invalid policy")
	}
}

func TestPlanPlacementRejectsUnsupportedParityDataCount(t *testing.T) {
	_, err := planPlacement(4096, cfg.Placement{
		DiskCount: 4, DataChunks: 2, ParityChunks: 1, MaxChunkSize: cfg.DefaultChunkSize,
	})
	if err == nil {
		t.Fatal("expected N=2 to remain reserved for two-copy Mirror")
	}
}

func TestSelectIOIndexesUsesDescendingCapacityAndExactCount(t *testing.T) {
	got, err := selectIOIndexes([]shared.Capacity{{AvailableBytes: 100}, {AvailableBytes: 900}, {AvailableBytes: 500}, {AvailableBytes: 900}, {AvailableBytes: 1}}, 3)
	if err != nil {
		t.Fatal(err)
	}
	want := []int{1, 3, 2}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("indexes = %v, want %v", got, want)
	}
}

func TestLocateFileOffsetUsesReservedFirstStripe(t *testing.T) {
	h := header{Layout: layout{Mode: layoutModeStripe, ChunkSize: 8192, DataChunks: 3, ParityChunks: 1}}
	first, local, err := locateFileOffset(h, 0)
	if err != nil {
		t.Fatal(err)
	}
	if first.StripeID != 0 || first.ChunkSize != 4096 || local != 1024 || first.Capacity != 11264 {
		t.Fatalf("first location = %+v local=%d", first, local)
	}
	next, local, err := locateFileOffset(h, 11264)
	if err != nil {
		t.Fatal(err)
	}
	if next.StripeID != 1 || next.ChunkSize != 8192 || local != 0 || next.FileOffset != 11264 {
		t.Fatalf("next location = %+v local=%d", next, local)
	}
	next, local, err = locateFileOffset(h, 11264+8192*3+7)
	if err != nil {
		t.Fatal(err)
	}
	if next.StripeID != 2 || local != 7 {
		t.Fatalf("later location = %+v local=%d", next, local)
	}
}

// [PlacementGeometrySelection]
func TestDerivePlacementGeometryDefaultBoundaries(t *testing.T) {
	const (
		stripe0         = uint32(4 * 1024)
		maxData         = uint32(2 * 1024 * 1024)
		alpha           = uint64(3 * 1024)
		stripe0Capacity = uint64(11 * 1024)
		beta            = stripe0Capacity + 3*uint64(maxData)
	)
	tests := []struct {
		name        string
		size        uint64
		mode        layoutMode
		dataChunks  uint16
		stripeCount uint64
		chunkSize   uint32
	}{
		{name: "empty", size: 0, mode: layoutModeMirror, dataChunks: 2, stripeCount: 1, chunkSize: 4096},
		{name: "alpha", size: alpha, mode: layoutModeMirror, dataChunks: 2, stripeCount: 1, chunkSize: 4096},
		{name: "above alpha", size: alpha + 1, mode: layoutModeStripe, dataChunks: 3, stripeCount: 1, chunkSize: 4096},
		{name: "stripe zero capacity", size: stripe0Capacity, mode: layoutModeStripe, dataChunks: 3, stripeCount: 1, chunkSize: 4096},
		{name: "first data stripe begins", size: stripe0Capacity + 1, mode: layoutModeStripe, dataChunks: 3, stripeCount: 2, chunkSize: 4096},
		{name: "beta", size: beta, mode: layoutModeStripe, dataChunks: 3, stripeCount: 2, chunkSize: maxData},
		{name: "above beta", size: beta + 1, mode: layoutModeStripe, dataChunks: 3, stripeCount: 3, chunkSize: maxData},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := derivePlacementGeometry(tt.size, []int{2, 3}, stripe0, maxData)
			if err != nil {
				t.Fatal(err)
			}
			if got.Layout.Mode != tt.mode || got.Layout.DataChunks != tt.dataChunks ||
				got.StripeCount != tt.stripeCount || got.Stripe1ChunkSize != tt.chunkSize {
				t.Fatalf("geometry = %+v, want mode=%v N=%d stripes=%d chunk=%d", got, tt.mode, tt.dataChunks, tt.stripeCount, tt.chunkSize)
			}
		})
	}
}

func TestDerivePlacementGeometryUsesConfiguredValues(t *testing.T) {
	const (
		stripe0        = uint32(8 * 1024)
		maxData        = uint32(16 * 1024)
		mirrorCapacity = uint64(stripe0) - cfg.HeaderReservedSize
		parityCapacity = uint64(stripe0)*4 - cfg.HeaderReservedSize
		beta           = parityCapacity + uint64(maxData)*4
	)
	tests := []struct {
		name        string
		size        uint64
		wantN       uint16
		wantStripes uint64
		wantChunk   uint32
	}{
		{name: "mirror capacity", size: mirrorCapacity, wantN: 2, wantStripes: 1, wantChunk: 4096},
		{name: "parity selected", size: mirrorCapacity + 1, wantN: 4, wantStripes: 1, wantChunk: 4096},
		{name: "first data stripe", size: parityCapacity + 1, wantN: 4, wantStripes: 2, wantChunk: 4096},
		{name: "maximum first data stripe", size: beta, wantN: 4, wantStripes: 2, wantChunk: maxData},
		{name: "additional data stripe", size: beta + 1, wantN: 4, wantStripes: 3, wantChunk: maxData},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := derivePlacementGeometry(tt.size, []int{4, 2}, stripe0, maxData)
			if err != nil {
				t.Fatal(err)
			}
			if got.Layout.DataChunks != tt.wantN || got.StripeCount != tt.wantStripes || got.Stripe1ChunkSize != tt.wantChunk {
				t.Fatalf("geometry = %+v, want N=%d stripes=%d chunk=%d", got, tt.wantN, tt.wantStripes, tt.wantChunk)
			}
		})
	}
}

func TestDerivePlacementGeometrySelectsSmallestFittingN(t *testing.T) {
	for _, tt := range []struct {
		size  uint64
		wantN uint16
	}{
		{size: 3073, wantN: 3},
		{size: 11265, wantN: 4},
	} {
		got, err := derivePlacementGeometry(tt.size, []int{4, 2, 3}, 4096, 8192)
		if err != nil {
			t.Fatal(err)
		}
		if got.Layout.DataChunks != tt.wantN {
			t.Fatalf("size %d selected N=%d, want %d", tt.size, got.Layout.DataChunks, tt.wantN)
		}
	}
}

func TestDerivePlacementGeometryRejectsInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		ns      []int
		stripe0 uint32
		maxData uint32
	}{
		{name: "no allowed N", ns: nil, stripe0: 4096, maxData: 2 * 1024 * 1024},
		{name: "N below minimum", ns: []int{1, 3}, stripe0: 4096, maxData: 2 * 1024 * 1024},
		{name: "duplicate N", ns: []int{2, 2, 3}, stripe0: 4096, maxData: 2 * 1024 * 1024},
		{name: "N above maximum", ns: []int{9}, stripe0: 4096, maxData: 2 * 1024 * 1024},
		{name: "unaligned Stripe 0", ns: []int{2, 3}, stripe0: 5000, maxData: 2 * 1024 * 1024},
		{name: "unaligned maximum", ns: []int{2, 3}, stripe0: 4096, maxData: 5000},
		{name: "maximum below block", ns: []int{2, 3}, stripe0: 4096, maxData: 2048},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := derivePlacementGeometry(1, tt.ns, tt.stripe0, tt.maxData); err == nil {
				t.Fatal("expected invalid configuration error")
			}
		})
	}
}

func TestDerivePlacementGeometryRequiresAParityOptionAboveMirrorCapacity(t *testing.T) {
	if _, err := derivePlacementGeometry(3073, []int{2}, 4096, 2*1024*1024); err == nil {
		t.Fatal("expected error when no allowed layout can hold the file")
	}
}
