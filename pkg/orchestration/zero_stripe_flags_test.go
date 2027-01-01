package orchestration

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
)

func TestZeroStripeFlagBitmapBoundariesAndLength(t *testing.T) {
	data := make([]byte, int(cfg.HeaderReservedSize))
	ranges := []stripeRange{{start: 1, end: 1}, {start: 4096, end: 4097}, {start: 4104, end: 4104}}
	if err := encodeInlineZeroStripeFlags(data, ranges); err != nil {
		t.Fatal(err)
	}
	start := int(cfg.HeaderReservedSize) - inlineZeroStripeFlagBytes
	if data[start] != 0x01 || data[start+511] != 0x80 {
		t.Fatalf("inline boundary bytes = %02x/%02x, want 01/80", data[start], data[start+511])
	}
	extended := encodeExtendedZeroStripeFlags(ranges, 4104)
	if len(extended) != 1 || extended[0] != 0x81 {
		t.Fatalf("extended flags = %08b, want one byte 10000001", extended)
	}
	decoded, err := decodeZeroStripeFlags(data, extended, 4104)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != len(ranges) {
		t.Fatalf("decoded ranges = %+v, want %+v", decoded, ranges)
	}
	for i := range ranges {
		if decoded[i] != ranges[i] {
			t.Fatalf("decoded ranges = %+v, want %+v", decoded, ranges)
		}
	}
	if got := extendedZeroStripeFlagLength(4096); got != 0 {
		t.Fatalf("extended length before Stripe 4097 = %d, want 0", got)
	}
	if got := extendedZeroStripeFlagLength(4097); got != 1 {
		t.Fatalf("extended length at Stripe 4097 = %d, want 1", got)
	}
	if got := encodeExtendedZeroStripeFlags(nil, 4104); got != nil {
		t.Fatalf("all-zero extended flags = %v, want omitted", got)
	}
}

func TestZeroStripeFlagDecodeRejectsFlagsOutsideLogicalRange(t *testing.T) {
	data := make([]byte, int(cfg.HeaderReservedSize))
	start := int(cfg.HeaderReservedSize) - inlineZeroStripeFlagBytes
	data[start+1] = 0x01 // Stripe 9, while max Stripe ID is 8.
	if _, err := decodeZeroStripeFlags(data, nil, 8); err == nil {
		t.Fatal("out-of-range inline flag was accepted")
	}
}

func TestExtendedZeroStripeFlagsPersistWithHeaderVersionAndRestore(t *testing.T) {
	fixture := newWriteFixture(t)
	objectID := testID("62345678-9abc-4def-8abc-1234567890ab")
	parentID := testID("12345678-9abc-4def-8abc-1234567890ab")
	fileHeader := testHeader(objectKindFile, objectID, &parentID, nil, "sparse")
	fileHeader.Layout = layout{Mode: layoutModeStripe, ChunkSize: 4096, DataChunks: 3, ParityChunks: 1}
	first, err := geometryFor(fileHeader, 0)
	if err != nil {
		t.Fatal(err)
	}
	regularCapacity := uint64(fileHeader.Layout.ChunkSize) * uint64(fileHeader.Layout.DataChunks)
	fileHeader.Size = first.Capacity + regularCapacity*4097
	headerBytes, err := fileHeader.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	stripe0Data := make([]byte, int(cfg.HeaderReservedSize))
	copy(stripe0Data, headerBytes)
	stripe0Request := distribution.WriteStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 0,
		ChunkSize: cfg.MinimumChunkSize, Layout: distribution.Layout{Type: distribution.LayoutParity, NumChunks: 3},
		IOIndexes: []int{0, 1, 2, 3}, Data: stripe0Data,
	}
	writeCommittedStripesForTest(t, fixture.layer.distribution, objectID, 1, stripe0Request)
	stripe0Read, err := fixture.layer.distribution.ReadStripe(distribution.ReadStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 0, ChunkSize: cfg.MinimumChunkSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	file := &runtimeFile{
		objectID: objectID,
		header:   fileHeader,
		stripeCache: map[uint64]*stripeCacheEntry{
			0: {data: stripe0Read.Data, version: stripe0Read.Version, state: stripeCacheDirty},
		},
		zeroStripeRanges: []stripeRange{{start: 1, end: 4097}},
	}
	if _, err := fixture.layer.persistDirtyStripesLocked(context.Background(), file, true, nil); err != nil {
		t.Fatalf("persist sparse Header and flag Stripe: %v", err)
	}

	flagID, maxStripeID, err := zeroStripeFlagFileID(fileHeader)
	if err != nil {
		t.Fatal(err)
	}
	if maxStripeID != 4097 || uint64(flagID) != uint64(^uint64(0)>>1) {
		t.Fatalf("flag Stripe ID/max ID = %d/%d, want reserved MaxInt64/4097", flagID, maxStripeID)
	}
	flagInfo, err := fixture.layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: flagID,
	})
	if err != nil {
		t.Fatalf("get persisted flag Stripe: %v", err)
	}
	if flagInfo.Version != stripe0Read.Version+1 {
		t.Fatalf("flag Version = %d, want Header target Version %d", flagInfo.Version, stripe0Read.Version+1)
	}
	if _, err := fixture.layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 1,
	}); !errors.Is(err, distribution.ErrStripeNotFound) {
		t.Fatalf("zero data Stripe 1 unexpectedly persisted: %v", err)
	}

	initial, err := readInitialObjects(context.Background(), fixture.layer.distribution)
	if err != nil {
		t.Fatalf("restore sparse object: %v", err)
	}
	var restored *initialObject
	for index := range initial {
		if initial[index].objectID == objectID {
			restored = &initial[index]
			break
		}
	}
	if restored == nil || len(restored.zeroStripeRanges) != 1 || restored.zeroStripeRanges[0] != (stripeRange{start: 1, end: 4097}) {
		if restored == nil {
			t.Fatal("sparse object was not restored")
		}
		t.Fatalf("restored zero ranges = %+v", restored.zeroStripeRanges)
	}
	permissions := make([]shared.DriveCleanupPermission, len(fixture.ios))
	for index := range permissions {
		permissions[index] = shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true}
	}
	if err := fixture.layer.SetCleanupPermissionStore(shared.NewCleanupPermissionStore(permissions)); err != nil {
		t.Fatal(err)
	}
	object := &runtimeObject{header: fileHeader, file: file}
	candidates, err := fixture.layer.cleanupCandidatesForObjectLocked(context.Background(), objectID, object)
	if err != nil {
		t.Fatalf("classify flag Stripe for Cleanup: %v", err)
	}
	foundOldHeaderVersion := false
	for candidate := range candidates {
		if candidate.fileKey.StripeID == flagID && candidate.fileKey.StripeVersion == stripe0Read.Version+1 {
			t.Fatalf("committed flag Stripe was classified for Cleanup: %+v", candidate)
		}
		if candidate.fileKey.StripeID == 0 && candidate.fileKey.StripeVersion == stripe0Read.Version {
			foundOldHeaderVersion = true
		}
	}
	if !foundOldHeaderVersion {
		t.Fatal("Cleanup did not classify the older Header Version; flag-Stripe assertion was not exercised")
	}
}

func TestMissingExtendedFlagStripeMeansAllExtendedFlagsZeroWithoutOlderVersionFallback(t *testing.T) {
	fixture := newWriteFixture(t)
	objectID := testID("72345678-9abc-4def-8abc-1234567890ab")
	parentID := testID("12345678-9abc-4def-8abc-1234567890ab")
	h := testHeader(objectKindFile, objectID, &parentID, nil, "ordinary")
	h.Layout = layout{Mode: layoutModeStripe, ChunkSize: 4096, DataChunks: 3, ParityChunks: 1}
	first, err := geometryFor(h, 0)
	if err != nil {
		t.Fatal(err)
	}
	h.Size = first.Capacity + uint64(h.Layout.ChunkSize)*uint64(h.Layout.DataChunks)*4097
	stripe0 := make([]byte, int(cfg.HeaderReservedSize))
	headerBytes, _ := h.MarshalBinary()
	copy(stripe0, headerBytes)
	flagID, _, err := zeroStripeFlagFileID(h)
	if err != nil {
		t.Fatal(err)
	}
	flagGeometry, err := geometryFor(h, flagID)
	if err != nil {
		t.Fatal(err)
	}
	stripe0Request := distribution.WriteStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 0, ChunkSize: cfg.MinimumChunkSize,
		Layout: distribution.Layout{Type: distribution.LayoutParity, NumChunks: 3}, IOIndexes: []int{0, 1, 2, 3}, Data: stripe0,
	}
	// Version 1 contains a set extended flag. Version 2 commits only Stripe 0,
	// so the flag-file Stripe is absent at the current Header Version.
	writeCommittedStripesForTest(t, fixture.layer.distribution, objectID, 1, stripe0Request,
		distribution.WriteStripeRequest{
			Context: context.Background(), ObjectID: objectID, StripeID: flagID,
			ChunkSize: flagGeometry.ChunkSize, Layout: flagGeometry.Layout,
			IOIndexes: []int{0, 1, 2, 3}, Data: []byte{1},
		},
	)
	writeCommittedStripesForTest(t, fixture.layer.distribution, objectID, 2, stripe0Request)

	read, version, err := readInitialHeaderData(context.Background(), fixture.layer.distribution, objectID)
	if err != nil {
		t.Fatal(err)
	}
	if version != 2 {
		t.Fatalf("Header Version = %d, want 2", version)
	}
	selected, err := fixture.layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: flagID,
	})
	if err != nil || selected.Version != 1 {
		t.Fatalf("legacy selected flag Version = %+v, err=%v; want Version 1", selected, err)
	}
	ranges, err := readInitialZeroStripeFlags(context.Background(), fixture.layer.distribution, objectID, h, version, read)
	if err != nil {
		t.Fatal(err)
	}
	if len(ranges) != 0 {
		t.Fatalf("missing exact-Version flag Stripe restored ranges = %+v, want none", ranges)
	}
}

func TestZeroStripeReadUsesLogicalTailLengthAndBypassesStaleCache(t *testing.T) {
	fileHeader := testHeader(objectKindFile, testID("82345678-9abc-4def-8abc-1234567890ab"), nil, nil, "zero")
	fileHeader.Layout = layout{Mode: layoutModeStripe, ChunkSize: 4096, DataChunks: 3, ParityChunks: 1}
	first, err := geometryFor(fileHeader, 0)
	if err != nil {
		t.Fatal(err)
	}
	fileHeader.Size = first.Capacity + 100
	geometry, err := geometryFor(fileHeader, 1)
	if err != nil {
		t.Fatal(err)
	}
	stale := &stripeCacheEntry{data: []byte("stale physical payload"), state: stripeCacheClean}
	file := &runtimeFile{
		objectID:         fileHeader.ObjectID,
		header:           fileHeader,
		stripeCache:      map[uint64]*stripeCacheEntry{1: stale},
		zeroStripeRanges: []stripeRange{{start: 1, end: 1}},
	}
	entry, err := (&Orchestration{}).readStripeCacheEntryLocked(context.Background(), file, geometry, fileHeader, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(entry.data) != 100 {
		t.Fatalf("zero payload length = %d, want logical tail length 100", len(entry.data))
	}
	for index, value := range entry.data {
		if value != 0 {
			t.Fatalf("zero payload byte %d = %d, want 0", index, value)
		}
	}
	if file.stripeCache[1] != stale {
		t.Fatal("zero read replaced or populated the Stripe cache")
	}
}

func TestPersistOmitsExtendedFlagStripeWhenAllExtendedBitsAreZero(t *testing.T) {
	fixture := newWriteFixture(t)
	objectID := testID("92345678-9abc-4def-8abc-1234567890ab")
	parentID := testID("12345678-9abc-4def-8abc-1234567890ab")
	h := testHeader(objectKindFile, objectID, &parentID, nil, "inline-only")
	h.Layout = layout{Mode: layoutModeStripe, ChunkSize: 4096, DataChunks: 3, ParityChunks: 1}
	first, err := geometryFor(h, 0)
	if err != nil {
		t.Fatal(err)
	}
	h.Size = first.Capacity + uint64(h.Layout.ChunkSize)*uint64(h.Layout.DataChunks)*4097
	stripe0Data := make([]byte, int(cfg.HeaderReservedSize))
	headerBytes, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	copy(stripe0Data, headerBytes)
	writeCommittedStripesForTest(t, fixture.layer.distribution, objectID, 1, distribution.WriteStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 0, ChunkSize: cfg.MinimumChunkSize,
		Layout: distribution.Layout{Type: distribution.LayoutParity, NumChunks: 3}, IOIndexes: []int{0, 1, 2, 3}, Data: stripe0Data,
	})
	read, err := fixture.layer.distribution.ReadStripe(distribution.ReadStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 0, ChunkSize: cfg.MinimumChunkSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	flagID, _, err := zeroStripeFlagFileID(h)
	if err != nil {
		t.Fatal(err)
	}
	file := &runtimeFile{
		objectID: objectID,
		header:   h,
		stripeCache: map[uint64]*stripeCacheEntry{
			0:              {data: read.Data, version: read.Version, state: stripeCacheDirty},
			uint64(flagID): {data: []byte{0xff}, version: read.Version, state: stripeCacheDirty},
		},
		zeroStripeRanges: []stripeRange{{start: 1, end: 4096}},
	}
	if _, err := fixture.layer.persistDirtyStripesLocked(context.Background(), file, true, nil); err != nil {
		t.Fatalf("persist inline-only flags: %v", err)
	}
	if _, err := fixture.layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: flagID, Version: 2,
	}); !errors.Is(err, distribution.ErrStripeNotFound) {
		t.Fatalf("all-zero extended flag Stripe at target Version = %v, want absent", err)
	}
}

func TestResizeGrowthWithinImplicitZeroStripeKeepsItUnmaterialized(t *testing.T) {
	fileHeader := testHeader(objectKindFile, testID("a2345678-9abc-4def-8abc-1234567890ab"), nil, nil, "zero")
	fileHeader.Layout = layout{Mode: layoutModeStripe, ChunkSize: 2 << 20, DataChunks: 3, ParityChunks: 1}
	first, err := geometryFor(fileHeader, 0)
	if err != nil {
		t.Fatal(err)
	}
	regularCapacity := uint64(fileHeader.Layout.ChunkSize) * uint64(fileHeader.Layout.DataChunks)
	fileHeader.Size = first.Capacity + regularCapacity + 100
	nextHeader := fileHeader
	nextHeader.Size += 100
	stripe0Data := make([]byte, int(cfg.HeaderReservedSize)+int(first.Capacity))
	headerBytes, err := fileHeader.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	copy(stripe0Data, headerBytes)
	file := &runtimeFile{
		objectID: fileHeader.ObjectID,
		header:   fileHeader,
		stripeCache: map[uint64]*stripeCacheEntry{
			0: {data: stripe0Data, state: stripeCacheClean},
			1: {data: make([]byte, int(regularCapacity)), state: stripeCacheClean},
		},
		zeroStripeRanges: []stripeRange{{start: 2, end: 2}},
	}
	plan, err := planPlacementForResize(fileHeader, nextHeader.Size)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan) != 3 || plan[2].ChunkSize != fileHeader.Layout.ChunkSize {
		t.Fatalf("resize plan = %+v, want three stripes with unchanged chunk size", plan)
	}
	if err := (&Orchestration{}).rebuildFileCacheFromStripes(context.Background(), file, file, fileHeader, nextHeader, plan, ^uint64(0), nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if !containsStripeRange(file.zeroStripeRanges, 2) {
		t.Fatalf("zero ranges after same-Stripe growth = %+v, want Stripe 2 retained", file.zeroStripeRanges)
	}
	if file.stripeCache[2] != nil {
		t.Fatal("implicit-zero Stripe 2 was materialized during growth")
	}
}

func TestExtendedFlagStripeIDDoesNotMoveIntoLogicalDataRangeOnGrowth(t *testing.T) {
	h := testHeader(objectKindFile, testID("b2345678-9abc-4def-8abc-1234567890ab"), nil, nil, "stable")
	h.Layout = layout{Mode: layoutModeStripe, ChunkSize: 2 << 20, DataChunks: 3, ParityChunks: 1}
	first, err := geometryFor(h, 0)
	if err != nil {
		t.Fatal(err)
	}
	regularCapacity := uint64(h.Layout.ChunkSize) * uint64(h.Layout.DataChunks)
	h.Size = first.Capacity + regularCapacity*4097
	firstFlagID, firstMaxID, err := zeroStripeFlagFileID(h)
	if err != nil {
		t.Fatal(err)
	}
	h.Size += regularCapacity * 100
	secondFlagID, secondMaxID, err := zeroStripeFlagFileID(h)
	if err != nil {
		t.Fatal(err)
	}
	if firstFlagID != secondFlagID {
		t.Fatalf("flag Stripe ID moved during file growth: %d -> %d", firstFlagID, secondFlagID)
	}
	if uint64(firstFlagID) <= secondMaxID || uint64(secondFlagID) <= firstMaxID {
		t.Fatalf("reserved flag Stripe ID overlaps logical range: id=%d, first max=%d, second max=%d", firstFlagID, firstMaxID, secondMaxID)
	}
}

func TestPartialWriteToExtendedZeroStripeMaterializesOnlyTouchedStripe(t *testing.T) {
	fixture := newWriteFixture(t)
	file := fixture.layer.objects[fixture.fileID].file
	h := file.header
	h.Layout = layout{Mode: layoutModeStripe, ChunkSize: 2 << 20, DataChunks: 3, ParityChunks: 1}
	first, err := geometryFor(h, 0)
	if err != nil {
		t.Fatal(err)
	}
	regularCapacity := uint64(h.Layout.ChunkSize) * uint64(h.Layout.DataChunks)
	h.Size = first.Capacity + regularCapacity*4097
	headerBytes, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	stripe0Data := make([]byte, int(cfg.HeaderReservedSize))
	copy(stripe0Data, headerBytes)
	file.header = h
	file.stripeCache = map[uint64]*stripeCacheEntry{
		0: {data: stripe0Data, version: 1, state: stripeCacheClean},
	}
	file.zeroStripeRanges = []stripeRange{{start: 4097, end: 4097}}
	fixture.layer.objects[fixture.fileID].header = h

	geometry, err := geometryFor(h, 4097)
	if err != nil {
		t.Fatal(err)
	}
	patch := []byte("partial-write")
	offset := geometry.FileOffset + 123
	handle := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if response, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: handle, ObjectID: fixture.fileID,
		Offset: offset, Data: patch,
	}); err != nil || response.Written != uint32(len(patch)) {
		t.Fatalf("partial Write = %+v, %v", response, err)
	}
	if containsStripeRange(file.zeroStripeRanges, 4097) {
		t.Fatal("partial Write did not clear the extended zero flag")
	}
	entry := file.stripeCache[4097]
	if entry == nil || entry.state != stripeCacheDirty {
		t.Fatalf("touched Stripe cache = %#v, want dirty materialized Stripe", entry)
	}
	for index, value := range entry.data {
		want := byte(0)
		if index >= 123 && index < 123+len(patch) {
			want = patch[index-123]
		}
		if value != want {
			t.Fatalf("Stripe payload byte %d = %d, want %d", index, value, want)
		}
	}
	if file.stripeCache[uint64(^uint64(0)>>1)] != nil {
		t.Fatal("partial Write materialized the flag-file Stripe before commit")
	}
}
