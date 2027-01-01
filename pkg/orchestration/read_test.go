package orchestration

import (
	"bytes"
	"context"
	"errors"
	"os"
	"syscall"
	"testing"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
)

func TestReadReturnsLogicalRangeAcrossStripesAndHardLinks(t *testing.T) {
	ctx := context.Background()
	ios := []*physicalio.IO{
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
		physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer,
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}

	fileID := testID("32345678-9abc-4def-8abc-1234567890ab")
	h := testHeader(objectKindFile, fileID, ptrObjectID(testID("12345678-9abc-4def-8abc-1234567890ab")), nil, "data")
	h.Layout = layout{Mode: layoutModeMirror, ChunkSize: 64, DataChunks: 2}
	payload := bytes.Repeat([]byte("abcdefgh"), 23)
	h.Size = uint64(len(payload))
	headerBytes, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	logical := make([]byte, int(cfg.HeaderReservedSize)+len(payload))
	copy(logical, headerBytes)
	copy(logical[int(cfg.HeaderReservedSize):], payload)
	writeCommittedStripesForTest(t, distributed.Layer, fileID, 1, distribution.WriteStripeRequest{
		Context: ctx, ObjectID: fileID, StripeID: 0, ChunkSize: 4096,
		Layout:    distribution.Layout{Type: distribution.LayoutMirror, NumChunks: uint8(h.Layout.DataChunks)},
		IOIndexes: []int{0, 1}, Data: logical,
	})

	stripe0 := &stripeCacheEntry{data: append([]byte(nil), logical...), version: 1, state: stripeCacheClean}
	file := &runtimeFile{objectID: fileID, header: h, stripeCache: map[uint64]*stripeCacheEntry{0: stripe0}}
	layer := &Orchestration{
		distribution: distributed.Layer,
		objects: map[shared.ObjectID]*runtimeObject{
			fileID: {header: h, file: file},
		},
	}
	linkID := testID("42345678-9abc-4def-8abc-1234567890ab")
	layer.objects[linkID] = &runtimeObject{
		header: testHeader(objectKindHardLink, linkID, h.ParentID, &fileID, "alias"),
		file:   layer.objects[fileID].file,
	}

	openResponse, err := layer.Open(OpenRequest{ObjectID: fileID})
	if err != nil {
		t.Fatal(err)
	}
	defer layer.Release(ReleaseRequest{Handle: openResponse.Handle})

	for _, tc := range []struct {
		offset uint64
		size   uint32
	}{
		{offset: 0, size: 20},
		{offset: 17, size: 130},
		{offset: uint64(len(payload) - 11), size: 40},
		{offset: uint64(len(payload)), size: 10},
	} {
		got, err := layer.Read(ReadRequest{Context: ctx, Handle: openResponse.Handle, ObjectID: fileID, Offset: tc.offset, Size: tc.size})
		if err != nil {
			t.Fatalf("Read offset=%d size=%d: %v", tc.offset, tc.size, err)
		}
		end := tc.offset + uint64(tc.size)
		if end > uint64(len(payload)) {
			end = uint64(len(payload))
		}
		if !bytes.Equal(got.Data, payload[tc.offset:end]) {
			t.Fatalf("Read offset=%d size=%d returned %d bytes, want %d", tc.offset, tc.size, len(got.Data), end-tc.offset)
		}
	}
	if len(layer.objects[fileID].file.stripeCache) == 0 {
		t.Fatal("Read did not populate the shared stripe cache")
	}
	linkOpen, err := layer.Open(OpenRequest{ObjectID: linkID})
	if err != nil {
		t.Fatal(err)
	}
	defer layer.Release(ReleaseRequest{Handle: linkOpen.Handle})
	got, err := layer.Read(ReadRequest{Context: ctx, Handle: linkOpen.Handle, ObjectID: linkID, Offset: 9, Size: 100})
	if err != nil || !bytes.Equal(got.Data, payload[9:109]) {
		t.Fatalf("HardLink Read = %d bytes, %v", len(got.Data), err)
	}
}

// [ObjectStripeRead]
// [ObjectReadStripeCache]
func TestStripeCacheReadUsesDistributionOnlyOnCacheMiss(t *testing.T) {
	fixture, _ := newMultiStripeWriteFixture(t, 16*1024, 3, 777)
	file := fixture.layer.objects[fixture.fileID].file
	geometry, err := geometryFor(file.header, 1)
	if err != nil {
		t.Fatal(err)
	}

	first, err := fixture.layer.getStripeData(context.Background(), file, geometry, nil)
	if err != nil {
		t.Fatalf("first cache miss read: %v", err)
	}
	if len(first) != int(geometry.Capacity) {
		t.Fatalf("first read returned %d bytes, want %d", len(first), geometry.Capacity)
	}
	lastGeometry, err := geometryFor(file.header, 3)
	if err != nil {
		t.Fatal(err)
	}
	lastStripe, err := fixture.layer.getStripeData(context.Background(), file, lastGeometry, nil)
	if err != nil {
		t.Fatalf("partial final Stripe cache miss: %v", err)
	}
	if len(lastStripe) != 777 {
		t.Fatalf("final Stripe cache retained %d bytes, want Header-derived logical length 777", len(lastStripe))
	}
	waitForMetricsEvents(t, fixture.layer)
	metricsAfterMiss := distributionOperationsForTest(t, fixture.layer)
	readCount := metricsAfterMiss["ReadStripe"].SuccessCount
	if readCount == 0 {
		t.Fatal("cache miss did not read the Stripe from Distribution")
	}

	second, err := fixture.layer.getStripeData(context.Background(), file, geometry, nil)
	if err != nil {
		t.Fatalf("cache hit read: %v", err)
	}
	if !bytes.Equal(second, first) {
		t.Fatal("cache hit returned different Stripe data")
	}
	waitForMetricsEvents(t, fixture.layer)
	metricsAfterHit := distributionOperationsForTest(t, fixture.layer)
	if got := metricsAfterHit["ReadStripe"].SuccessCount; got != readCount {
		t.Fatalf("Distribution ReadStripe count increased on cache hit: got %d, want %d", got, readCount)
	}
}

func TestCacheLimitedReadAllowsHitsAndRejectsDistributionMisses(t *testing.T) {
	fixture, _ := newMultiStripeWriteFixture(t, 16*1024, 3, 777)
	file := fixture.layer.objects[fixture.fileID].file
	cachedGeometry, err := geometryFor(file.header, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.getStripeData(context.Background(), file, cachedGeometry, nil); err != nil {
		t.Fatalf("prime Stripe cache: %v", err)
	}
	if _, err := fixture.layer.getStripeData(context.Background(), file, cachedGeometry, func() bool { return true }); err != nil {
		t.Fatalf("CacheLimited cache hit: %v", err)
	}

	missingGeometry, err := geometryFor(file.header, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.getStripeData(context.Background(), file, missingGeometry, func() bool { return true }); !errors.Is(err, distribution.ErrCacheLimited) {
		t.Fatalf("CacheLimited cache miss error = %v, want ErrCacheLimited", err)
	}
}

func TestReadValidatesObjectAndContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	layer := &Orchestration{objects: make(map[shared.ObjectID]*runtimeObject)}
	id := testID("32345678-9abc-4def-8abc-1234567890ab")
	if _, err := layer.Read(ReadRequest{Context: ctx, ObjectID: id, Size: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if _, err := layer.Read(ReadRequest{ObjectID: id, Size: 1}); err == nil {
		t.Fatal("missing object unexpectedly read")
	}
	layer.objects[id] = &runtimeObject{header: testHeader(objectKindDirectory, id, nil, nil, "")}
	if _, err := layer.Read(ReadRequest{ObjectID: id, Size: 1}); err == nil {
		t.Fatal("directory unexpectedly readable")
	}
}

func TestReadRequiresValidHandle(t *testing.T) {
	id := testID("32345678-9abc-4def-8abc-1234567890ab")
	file := &runtimeFile{objectID: id, header: sampleHeader()}
	objectHeader := testHeader(objectKindFile, id, ptrObjectID(testID("12345678-9abc-4def-8abc-1234567890ab")), nil, "data")
	objectHeader.Layout = layout{Mode: layoutModeMirror, ChunkSize: 64, DataChunks: 2}
	file.header = objectHeader
	layer := &Orchestration{objects: map[shared.ObjectID]*runtimeObject{id: {header: objectHeader, file: file}}}

	if _, err := layer.Read(ReadRequest{ObjectID: id, Size: 1}); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("Read without handle = %v, want os.ErrInvalid", err)
	}
	opened, err := layer.Open(OpenRequest{ObjectID: id})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Release(ReleaseRequest{Handle: opened.Handle}); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Read(ReadRequest{Handle: opened.Handle, ObjectID: id, Size: 1}); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("Read after Release = %v, want os.ErrInvalid", err)
	}
}

func TestOpenCreatesIndependentHandlesForSharedRuntimeFile(t *testing.T) {
	id := testID("32345678-9abc-4def-8abc-1234567890ab")
	parentID := testID("12345678-9abc-4def-8abc-1234567890ab")
	h := testHeader(objectKindFile, id, &parentID, nil, "data")
	file := &runtimeFile{objectID: id, header: h, stripeCache: make(map[uint64]*stripeCacheEntry)}
	layer := &Orchestration{objects: map[shared.ObjectID]*runtimeObject{id: {header: h, file: file}}}

	first, err := layer.Open(OpenRequest{ObjectID: id})
	if err != nil {
		t.Fatal(err)
	}
	second, err := layer.Open(OpenRequest{ObjectID: id})
	if err != nil {
		t.Fatal(err)
	}
	if first.Handle == second.Handle {
		t.Fatal("independent Open calls returned the same handle")
	}
	if first.Handle.runtimeFile != second.Handle.runtimeFile {
		t.Fatal("handles do not share the same runtime file")
	}
	if file.openCount != 2 {
		t.Fatalf("tracked %d open handles, want 2", file.openCount)
	}
	if _, err := layer.Release(ReleaseRequest{Handle: first.Handle}); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Release(ReleaseRequest{Handle: first.Handle}); err != nil {
		t.Fatalf("repeated Release failed: %v", err)
	}
	if file.openCount != 1 {
		t.Fatalf("tracked %d open handles after Release, want 1", file.openCount)
	}
	if _, err := layer.Release(ReleaseRequest{Handle: second.Handle}); err != nil {
		t.Fatal(err)
	}
}

func TestOpenDirectoryReadOnlyAndRejectsWrites(t *testing.T) {
	id := testID("32345678-9abc-4def-8abc-1234567890ab")
	h := testHeader(objectKindDirectory, id, nil, nil, "")
	layer := &Orchestration{objects: map[shared.ObjectID]*runtimeObject{id: {header: h}}}
	opened, err := layer.Open(OpenRequest{ObjectID: id, Flags: uint32(syscall.O_RDONLY)})
	if err != nil {
		t.Fatalf("Open directory O_RDONLY = %v, want success", err)
	}
	if _, err := layer.Release(ReleaseRequest{Handle: opened.Handle}); err != nil {
		t.Fatalf("Release directory handle: %v", err)
	}
	for _, flags := range []uint32{uint32(syscall.O_WRONLY), uint32(syscall.O_RDWR), uint32(syscall.O_RDONLY | syscall.O_TRUNC)} {
		if _, err := layer.Open(OpenRequest{ObjectID: id, Flags: flags}); !errors.Is(err, syscall.EISDIR) {
			t.Errorf("Open directory flags %#x = %v, want EISDIR", flags, err)
		}
	}
	if _, err := layer.Open(OpenRequest{ObjectID: id, Flags: uint32(syscall.O_ACCMODE)}); !errors.Is(err, syscall.EINVAL) {
		t.Errorf("Open directory with invalid access mode = %v, want EINVAL", err)
	}
}

func TestReadDoesNotReloadStripeZeroWhenCacheIsMissing(t *testing.T) {
	fixture := newWriteFixture(t)
	file := fixture.layer.objects[fixture.fileID].file
	file.stripeCache = make(map[uint64]*stripeCacheEntry)
	handle := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	_, err := fixture.layer.Read(ReadRequest{Handle: handle, ObjectID: fixture.fileID, Offset: 0, Size: 1})
	if !errors.Is(err, distribution.ErrDataCorrupted) {
		t.Fatalf("Read without Stripe 0 cache = %v, want ErrDataCorrupted", err)
	}
}
