package orchestration

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
	"syscall"
	"testing"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

type writeFixture struct {
	ios        []*physicalio.IO
	roots      []string
	layer      *Orchestration
	fileID     shared.ObjectID
	linkID     shared.ObjectID
	payload    []byte
	headerData []byte
}

func newWriteFixture(t *testing.T) writeFixture {
	t.Helper()
	ctx := context.Background()
	roots := []string{t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()}
	ios := make([]*physicalio.IO, len(roots))
	for index, root := range roots {
		ios[index] = physicalio.New(physicalio.NewRequest{Root: root}).Layer
	}
	distributed, err := distribution.New(distribution.NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	fileID := testID("32345678-9abc-4def-8abc-1234567890ab")
	parentID := testID("12345678-9abc-4def-8abc-1234567890ab")
	h := testHeader(objectKindFile, fileID, &parentID, nil, "data")
	h.Layout = layout{Mode: layoutModeMirror, ChunkSize: 64, DataChunks: 2}
	payload := bytes.Repeat([]byte("abcdefgh"), 31)
	h.Size = uint64(len(payload))
	headerData, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	logical := make([]byte, int(cfg.HeaderReservedSize)+len(payload))
	copy(logical, headerData)
	copy(logical[int(cfg.HeaderReservedSize):], payload)
	writeCommittedStripesForTest(t, distributed.Layer, fileID, 1, distribution.WriteStripeRequest{
		Context: ctx, ObjectID: fileID, StripeID: 0, ChunkSize: 4096,
		Layout:    distribution.Layout{Type: distribution.LayoutMirror, NumChunks: 2},
		IOIndexes: []int{0, 1}, Data: logical,
	})
	stripe0Read, err := distributed.Layer.ReadStripe(distribution.ReadStripeRequest{Context: ctx, ObjectID: fileID, StripeID: 0, ChunkSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	stripe0 := &stripeCacheEntry{data: append([]byte(nil), stripe0Read.Data...), version: stripe0Read.Version, state: stripeCacheClean}
	file := &runtimeFile{objectID: fileID, header: h, stripeCache: map[uint64]*stripeCacheEntry{0: stripe0}}
	linkID := testID("42345678-9abc-4def-8abc-1234567890ab")
	layer := &Orchestration{
		distribution: distributed.Layer,
		objects: map[shared.ObjectID]*runtimeObject{
			fileID: {header: h, file: file, stripe0Cache: stripe0},
			linkID: {header: testHeader(objectKindHardLink, linkID, &parentID, &fileID, "alias"), file: file},
		},
	}
	return writeFixture{ios: ios, roots: roots, layer: layer, fileID: fileID, linkID: linkID, payload: payload, headerData: append([]byte(nil), headerData...)}
}

func openWriteHandle(t *testing.T, layer *Orchestration, id shared.ObjectID, flags uint32) *FileHandle {
	t.Helper()
	opened, err := layer.Open(OpenRequest{ObjectID: id, Flags: flags})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = layer.Release(ReleaseRequest{Handle: opened.Handle}) })
	return opened.Handle
}

func TestWriteUpdatesSharedCacheVisibleToOtherHandle(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	reader := openWriteHandle(t, fixture.layer, fixture.linkID, uint32(syscall.O_RDONLY))
	patch := []byte("modified-across-stripes")
	if got, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Offset: 53, Data: patch}); err != nil || got.Written != uint32(len(patch)) {
		t.Fatalf("Write = %+v, %v", got, err)
	}
	read, err := fixture.layer.Read(ReadRequest{Handle: reader, ObjectID: fixture.linkID, Offset: 45, Size: 45})
	if err != nil {
		t.Fatal(err)
	}
	want := append([]byte(nil), fixture.payload[45:90]...)
	copy(want[8:], patch)
	if !bytes.Equal(read.Data, want) {
		t.Fatalf("Read after Write = %q, want %q", read.Data, want)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if file.header.Size != uint64(len(fixture.payload)) {
		t.Fatalf("logical size = %d, want %d", file.header.Size, len(fixture.payload))
	}
	if entry := file.stripeCache[0]; entry == nil || entry.state != stripeCacheDirty {
		t.Fatalf("stripe 0 cache = %#v, want dirty", entry)
	}
	if len(file.stripeCache) != 1 {
		t.Fatalf("cached stripes = %d, want only stripe 0", len(file.stripeCache))
	}
	persisted, err := fixture.layer.distribution.ReadStripe(distribution.ReadStripeRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
		StripeID: 0, ChunkSize: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	original := make([]byte, int(cfg.HeaderReservedSize)+len(fixture.payload))
	copy(original, fixture.headerData)
	copy(original[int(cfg.HeaderReservedSize):], fixture.payload)
	if !bytes.Equal(persisted.Data, original) {
		t.Fatal("Write changed persisted data before Flush/Fsync")
	}
}

func TestConcurrentReadWriteFlushAndMetricsShareObjectLock(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	var group sync.WaitGroup
	errorsFound := make(chan error, 5)
	for worker := 0; worker < 3; worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := 0; index < 30; index++ {
				if _, err := fixture.layer.Read(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Offset: 0, Size: 32}); err != nil {
					errorsFound <- err
					return
				}
			}
		}()
	}
	group.Add(1)
	go func() {
		defer group.Done()
		for index := 0; index < 20; index++ {
			if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Offset: 4, Data: []byte("lock")}); err != nil {
				errorsFound <- err
				return
			}
			if index%5 == 4 {
				if _, err := fixture.layer.Flush(FlushRequest{Handle: writer}); err != nil {
					errorsFound <- err
					return
				}
			}
		}
	}()
	group.Add(1)
	go func() {
		defer group.Done()
		for index := 0; index < 30; index++ {
			if _, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true}); err != nil {
				errorsFound <- err
				return
			}
		}
	}()
	group.Wait()
	close(errorsFound)
	for err := range errorsFound {
		t.Error(err)
	}
}

func TestWriteExtendsFileAndZeroFillsGap(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	offset := uint64(len(fixture.payload) + 7)
	patch := []byte("tail")
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Offset: offset, Data: patch}); err != nil {
		t.Fatal(err)
	}
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	read, err := fixture.layer.Read(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Offset: uint64(len(fixture.payload)), Size: 11})
	if err != nil {
		t.Fatal(err)
	}
	want := append(make([]byte, 7), patch...)
	if !bytes.Equal(read.Data, want) {
		t.Fatalf("extended range = %v, want %v", read.Data, want)
	}
	attrs, err := fixture.layer.GetAttr(GetAttrRequest{ObjectID: fixture.fileID})
	if err != nil || attrs.Attributes.Size != offset+uint64(len(patch)) {
		t.Fatalf("GetAttr = %+v, %v", attrs, err)
	}
}

func TestWriteAppendUsesSharedCurrentSize(t *testing.T) {
	fixture := newWriteFixture(t)
	first := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_WRONLY|syscall.O_APPEND))
	second := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_WRONLY|syscall.O_APPEND))
	for _, item := range []struct {
		handle *FileHandle
		data   []byte
	}{{first, []byte("one")}, {second, []byte("two")}} {
		if _, err := fixture.layer.Write(WriteRequest{Handle: item.handle, ObjectID: fixture.fileID, Data: item.data}); err != nil {
			t.Fatal(err)
		}
	}
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	read, err := fixture.layer.Read(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Offset: uint64(len(fixture.payload)), Size: 6})
	if err != nil || !bytes.Equal(read.Data, []byte("onetwo")) {
		t.Fatalf("append Read = %q, %v", read.Data, err)
	}
}

func TestWriteRejectsInvalidHandleAndAccessMode(t *testing.T) {
	fixture := newWriteFixture(t)
	if _, err := fixture.layer.Write(WriteRequest{ObjectID: fixture.fileID, Data: []byte("x")}); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("Write without handle = %v", err)
	}
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	if _, err := fixture.layer.Write(WriteRequest{Handle: reader, ObjectID: fixture.fileID, Data: []byte("x")}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("Write through read-only handle = %v", err)
	}
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_WRONLY))
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.linkID, Data: []byte("x")}); err != nil {
		t.Fatalf("Write through HardLink = %v", err)
	}
}

func TestWriteSyncModesPersistBeforeReturning(t *testing.T) {
	for _, mode := range []struct {
		name string
		flag uint32
	}{
		{name: "O_SYNC", flag: uint32(syscall.O_SYNC)},
		{name: "O_DSYNC", flag: uint32(syscall.O_DSYNC)},
	} {
		t.Run(mode.name, func(t *testing.T) {
			fixture := newWriteFixture(t)
			writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_WRONLY)|mode.flag)
			if got, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Data: []byte("x")}); err != nil || got.Written != 1 {
				t.Fatalf("synchronous Write = %+v, %v; want one byte, success", got, err)
			}
			persisted, err := fixture.layer.distribution.ReadStripe(distribution.ReadStripeRequest{
				Context: context.Background(), ObjectID: fixture.fileID, StripeID: 0, ChunkSize: 4096,
			})
			if err != nil {
				t.Fatalf("read persisted stripe: %v", err)
			}
			if got := persisted.Data[int(cfg.HeaderReservedSize)]; got != 'x' {
				t.Errorf("persisted first data byte = %q, want x", got)
			}
		})
	}
}

func TestWriteCancellationDoesNotChangeCache(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := fixture.layer.Write(WriteRequest{Context: ctx, Handle: writer, ObjectID: fixture.fileID, Data: []byte("x")}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Write = %v", err)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if len(file.stripeCache) != 1 || file.stripeCache[0] == nil || file.stripeCache[0].state != stripeCacheClean || file.header.Size != uint64(len(fixture.payload)) {
		t.Fatal("canceled Write changed runtime file state")
	}
}

func TestWriteReplansAndFlushesAcrossMirrorParityBoundary(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Offset: 3072, Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if file.header.Size != 3073 || file.header.Layout.Mode != layoutModeStripe {
		t.Fatalf("updated header = %+v", file.header)
	}
	flushed, err := fixture.layer.Flush(FlushRequest{Handle: writer})
	if err != nil || flushed.PersistedStripes != 1 {
		t.Fatalf("Flush = %+v, %v", flushed, err)
	}
	stripe0 := file.stripeCache[0]
	file.stripeCache = map[uint64]*stripeCacheEntry{0: stripe0}
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	got, err := fixture.layer.Read(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Offset: 3072, Size: 1})
	if err != nil || !bytes.Equal(got.Data, []byte("x")) {
		t.Fatalf("Read after replan+Flush = %q, %v", got.Data, err)
	}
}

func TestTruncateReplansAndZeroFillsGrowth(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Truncate(TruncateRequest{Handle: writer, ObjectID: fixture.fileID, Size: 100}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Truncate(TruncateRequest{Handle: writer, ObjectID: fixture.fileID, Size: 120}); err != nil {
		t.Fatal(err)
	}
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	got, err := fixture.layer.Read(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Offset: 100, Size: 20})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Data, make([]byte, 20)) {
		t.Fatalf("truncate growth = %v, want zero-filled bytes", got.Data)
	}
}

func TestFsyncSynchronizesAlreadyCleanStripes(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Data: []byte("sync")}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if result, err := fixture.layer.Flush(FlushRequest{Handle: writer}); err != nil || result.PersistedStripes == 0 {
		t.Fatalf("Flush before Fsync = %+v, %v; want persisted stripe", result, err)
	}
	if result, err := fixture.layer.Fsync(FsyncRequest{Handle: writer}); err != nil || result.PersistedStripes != 0 {
		t.Fatalf("Fsync clean cache = %+v, %v; want no pending stripe writes", result, err)
	}

	placement, err := fixture.layer.distribution.StripeIOIndexes(distribution.StripeIOIndexesRequest{ObjectID: fixture.fileID, StripeID: 0})
	if err != nil || len(placement.IOIndexes) == 0 {
		t.Fatalf("StripeIOIndexes = %+v, %v", placement, err)
	}
	ioLayer := fixture.ios[placement.IOIndexes[0]]
	var chunkKey storage.FileKey
	found := false
	_, err = ioLayer.ListChunks(physicalio.ListChunksRequest{
		Context: context.Background(),
		Callback: func(entry physicalio.ScanEntry) error {
			if entry.Error == nil && entry.Key.ObjectID == fixture.fileID && entry.Key.StripeID == 0 &&
				(!found || entry.Key.StripeVersion > chunkKey.StripeVersion) {
				chunkKey, found = entry.Key, true
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("ListChunks: %v", err)
	}
	if !found {
		t.Fatal("did not find a physical chunk for the flushed stripe")
	}
	if _, err := ioLayer.Delete(physicalio.DeleteRequest{Context: context.Background(), Key: chunkKey}); err != nil {
		t.Fatalf("delete chunk to make Fsync fail: %v", err)
	}
	if _, err := fixture.layer.Fsync(FsyncRequest{Handle: writer}); err == nil {
		t.Error("Fsync succeeded after a latest physical chunk was removed; want synchronization error")
	}
}

func TestFlushOfCleanFileSucceedsWhenRequestCanceled(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Data: []byte("sync")}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if result, err := fixture.layer.Fsync(FsyncRequest{Handle: writer}); err != nil {
		t.Fatalf("Fsync: %+v, %v", result, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := fixture.layer.Flush(FlushRequest{Context: ctx, Handle: writer})
	if err != nil {
		t.Fatalf("Flush after successful Fsync with canceled request: %+v, %v", result, err)
	}
	if result.PersistedStripes != 0 {
		t.Fatalf("Flush persisted %d stripes after Fsync, want 0", result.PersistedStripes)
	}
}

func TestFlushWithDirtyDataStillHonorsCanceledRequest(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Data: []byte("dirty")}); err != nil {
		t.Fatalf("Write: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := fixture.layer.Flush(FlushRequest{Context: ctx, Handle: writer}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Flush with dirty data error = %v, want context.Canceled", err)
	}
	entry := fixture.layer.objects[fixture.fileID].file.stripeCache[0]
	if entry == nil || entry.state != stripeCacheDirty {
		t.Fatalf("stripe cache after canceled Flush = %#v, want dirty entry preserved", entry)
	}
}

// [WriteCommitOrder]
func TestFailedStripe0CommitKeepsCacheDirtyAndRetriesSameVersion(t *testing.T) {
	fixture, payload := newMultiStripeWriteFixture(t, 16*1024, 3, 777)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	firstCapacity := uint64(cfg.MinimumChunkSize)*3 - cfg.HeaderReservedSize
	patch := []byte("commit-retry")
	if _, err := fixture.layer.Write(WriteRequest{
		Handle: writer, ObjectID: fixture.fileID,
		Offset: firstCapacity + 17, Data: patch,
	}); err != nil {
		t.Fatal(err)
	}

	file := fixture.layer.objects[fixture.fileID].file
	stripe0 := file.stripeCache[0]
	stripe1 := file.stripeCache[1]
	if stripe0 == nil || stripe1 == nil || stripe0.state != stripeCacheDirty || stripe1.state != stripeCacheDirty {
		t.Fatalf("pre-commit cache state: stripe0=%#v stripe1=%#v", stripe0, stripe1)
	}
	stripe0Length := len(stripe0.data)
	stripe0.data = append(stripe0.data, 0) // Force Stripe 0 to reject after data Stripe 1 was written.
	if _, err := fixture.layer.Flush(FlushRequest{Handle: writer}); err == nil {
		t.Fatal("Flush succeeded with an oversized Stripe 0 payload")
	}
	if stripe0.state != stripeCacheDirty || stripe1.state != stripeCacheDirty {
		t.Fatalf("failed commit cleared dirty state: stripe0=%#v stripe1=%#v", stripe0, stripe1)
	}
	watermarkBeforeResponse, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil {
		t.Fatal(err)
	}
	watermarkBefore := watermarkBeforeResponse.Version
	if stripe0.version != watermarkBefore || stripe1.version != watermarkBefore {
		t.Fatalf("failed commit advanced cached Versions: stripe0=%d stripe1=%d; watermark=%d", stripe0.version, stripe1.version, watermarkBefore)
	}
	watermarkResponse, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil || watermarkResponse.Version != watermarkBefore {
		t.Fatalf("watermark after failed commit = %d, %v; want %d", watermarkResponse.Version, err, watermarkBefore)
	}
	selected, err := fixture.layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
		Context: context.Background(), ObjectID: fixture.fileID, StripeID: 1,
	})
	if err != nil || selected.Version != watermarkBefore {
		t.Fatalf("selected data Version after failed commit = %+v, %v; want Version %d", selected, err, watermarkBefore)
	}

	stripe0.data = stripe0.data[:stripe0Length]
	if result, err := fixture.layer.Flush(FlushRequest{Handle: writer}); err != nil || result.PersistedStripes != 2 {
		t.Fatalf("retry Flush = %+v, %v; want two committed Stripes", result, err)
	}
	targetVersion := watermarkBefore + 1
	if stripe0.state != stripeCacheClean || stripe1.state != stripeCacheClean || stripe0.version != targetVersion || stripe1.version != targetVersion {
		t.Fatalf("cache after successful commit: stripe0=%#v stripe1=%#v; target Version=%d", stripe0, stripe1, targetVersion)
	}
	watermarkResponse, err = fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil || watermarkResponse.Version != targetVersion {
		t.Fatalf("watermark after retry = %d, %v; want %d", watermarkResponse.Version, err, targetVersion)
	}
	read, err := fixture.layer.distribution.ReadStripe(distribution.ReadStripeRequest{
		Context: context.Background(), ObjectID: fixture.fileID, StripeID: 1, ChunkSize: 16 * 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	if read.Version != targetVersion {
		t.Fatalf("read selected Version %d after commit; want %d", read.Version, targetVersion)
	}
	want := append([]byte(nil), payload[firstCapacity:firstCapacity+uint64(len(read.Data))]...)
	copy(want[17:], patch)
	if !bytes.Equal(read.Data, want) {
		t.Fatalf("committed data = %q, want patched data", read.Data)
	}
}

func TestWriteDoesNotReloadStripeZeroWhenCacheIsMissing(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	fixture.layer.objects[fixture.fileID].file.stripeCache = make(map[uint64]*stripeCacheEntry)
	_, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Offset: 0, Data: []byte("x")})
	if !errors.Is(err, distribution.ErrDataCorrupted) {
		t.Fatalf("Write without Stripe 0 cache = %v, want ErrDataCorrupted", err)
	}
}

// [BackgroundWritebackQueue] [BackgroundWritebackDequeue] [BackgroundWritebackCommit]
func TestWritebackQueuePersistsDirtyObjectOneUnitAtATime(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	for _, value := range []string{"first", "second"} {
		if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Offset: 12, Data: []byte(value)}); err != nil {
			t.Fatal(err)
		}
	}
	if got := fixture.layer.writebackQueueLength(); got != 2 {
		t.Fatalf("writeback queue length = %d, want 2 duplicate notifications", got)
	}

	first, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if !first.Processed || first.ObjectID != fixture.fileID || first.PersistedStripes == 0 {
		t.Fatalf("first writeback result = %+v, want one persisted Object", first)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if hasDirtyStripeCacheLocked(file) {
		t.Fatal("writeback left dirty cache after successful commit")
	}
	if got := fixture.layer.writebackQueueLength(); got != 1 {
		t.Fatalf("writeback queue length after first unit = %d, want stale duplicate", got)
	}

	second, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if !second.Processed || second.PersistedStripes != 0 {
		t.Fatalf("stale candidate result = %+v, want successful no-op", second)
	}
	if got := fixture.layer.writebackQueueLength(); got != 0 {
		t.Fatalf("writeback queue length after stale candidate = %d, want 0", got)
	}
}

// [BackgroundWritebackFsync]
func TestFsyncLeavesStaleWritebackCandidateAsNoop(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Offset: 0, Data: []byte("fsync-first")}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Fsync(FsyncRequest{Context: context.Background(), Handle: writer}); err != nil {
		t.Fatal(err)
	}
	if got := fixture.layer.writebackQueueLength(); got != 1 {
		t.Fatalf("Fsync changed writeback queue length = %d, want 1", got)
	}
	result, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Processed || result.PersistedStripes != 0 {
		t.Fatalf("stale candidate result = %+v, want no-op", result)
	}
}

type cancelAfterFirstErrContext struct {
	context.Context
	calls int
}

func (ctx *cancelAfterFirstErrContext) Err() error {
	ctx.calls++
	if ctx.calls > 1 {
		return context.Canceled
	}
	return nil
}

// [BackgroundWritebackFailure]
func TestWritebackFailurePreservesDirtyAndRequeuesAtTail(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Offset: 0, Data: []byte("retry-me")}); err != nil {
		t.Fatal(err)
	}

	ctx := &cancelAfterFirstErrContext{Context: context.Background()}
	if _, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("WritebackNext error = %v, want context.Canceled", err)
	}
	if got := fixture.layer.writebackQueueLength(); got != 1 {
		t.Fatalf("writeback queue length after failure = %d, want requeued candidate", got)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if !hasDirtyStripeCacheLocked(file) {
		t.Fatal("failed writeback cleared Dirty state")
	}

	result, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Processed || result.PersistedStripes == 0 {
		t.Fatalf("retry result = %+v, want successful persistence", result)
	}
}

// [BackgroundWritebackQueue]
func TestTruncateAndSetAttrEnqueueDirtyBackingFile(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Truncate(TruncateRequest{Context: context.Background(), Handle: writer, ObjectID: fixture.fileID, Size: uint64(len(fixture.payload) - 7)}); err != nil {
		t.Fatal(err)
	}
	if got := fixture.layer.writebackQueueLength(); got != 1 {
		t.Fatalf("queue length after Truncate = %d, want 1", got)
	}
	if _, err := fixture.layer.SetAttr(SetAttrRequest{Context: context.Background(), ObjectID: fixture.fileID, Handle: writer, MtimeNow: true}); err != nil {
		t.Fatal(err)
	}
	if got := fixture.layer.writebackQueueLength(); got != 2 {
		t.Fatalf("queue length after SetAttr = %d, want 2", got)
	}
}

// [BackgroundWritebackQueue] [BackgroundWritebackDequeue]
func TestWritebackQueuePreservesFIFOOrder(t *testing.T) {
	fixture := newWriteFixture(t)
	first := testID("52345678-9abc-4def-8abc-1234567890ab")
	second := testID("62345678-9abc-4def-8abc-1234567890ab")
	fixture.layer.requeueWriteback(first)
	fixture.layer.requeueWriteback(second)
	for _, want := range []shared.ObjectID{first, second} {
		got, ok := fixture.layer.dequeueWriteback()
		if !ok || got != want {
			t.Fatalf("dequeued candidate = %s, %v; want %s", got, ok, want)
		}
	}
	if _, ok := fixture.layer.dequeueWriteback(); ok {
		t.Fatal("dequeue from empty writeback queue succeeded")
	}
}

// [BackgroundWritebackQueue] PrepareWriteStart can re-dirty an existing cache
// before a later validation error aborts the foreground mutation.
func TestPrepareWriteStartQueuesRedirtiedCacheOnLaterWriteFailure(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	file := fixture.layer.objects[fixture.fileID].file
	file.stripeCache[0].version++ // Simulate a cache entry backed by a watermark-above Version.

	_, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: ^uint64(0), Data: []byte("x"),
	})
	if !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("Write error = %v, want os.ErrInvalid", err)
	}
	if !hasDirtyStripeCacheLocked(file) {
		t.Fatal("PrepareWriteStart did not retain the re-dirtied cache")
	}
	if got := fixture.layer.writebackQueueLength(); got != 1 {
		t.Fatalf("writeback queue length = %d, want one candidate after aborted Write", got)
	}
}

// [BackgroundWritebackQueue]
func TestWritebackQueueLengthIsIncludedInRuntimeMetrics(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: 0, Data: []byte("metrics"),
	}); err != nil {
		t.Fatal(err)
	}
	metrics, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if metrics.RuntimeMemory.WritebackQueueEntries != 1 {
		t.Fatalf("writeback queue entries = %d, want 1", metrics.RuntimeMemory.WritebackQueueEntries)
	}
}

// [BackgroundWritebackFailure]
func TestWritebackPhysicalFailurePreservesDirtyAndMovesCandidateToTail(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: 0, Data: []byte("physical-retry"),
	}); err != nil {
		t.Fatal(err)
	}
	otherID := testID("72345678-9abc-4def-8abc-1234567890ab")
	fixture.layer.requeueWriteback(otherID)

	// Replace both mirror roots with regular files so physical directory
	// creation fails deterministically even when tests run as root.
	for _, root := range fixture.roots[:2] {
		if err := os.Rename(root, root+".backup"); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(root, []byte("not a directory"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()}); err == nil {
		t.Fatal("WritebackNext succeeded despite all mirror destinations being unavailable")
	}
	file := fixture.layer.objects[fixture.fileID].file
	if !hasDirtyStripeCacheLocked(file) {
		t.Fatal("physical write failure cleared Dirty state")
	}
	if got := fixture.layer.writebackQueueLength(); got != 2 {
		t.Fatalf("writeback queue length after failure = %d, want 2", got)
	}
	for _, want := range []shared.ObjectID{otherID, fixture.fileID} {
		got, ok := fixture.layer.dequeueWriteback()
		if !ok || got != want {
			t.Fatalf("queued candidate = %s, %v; want %s", got, ok, want)
		}
	}
}

// [BackgroundWritebackDequeue] Concurrent consumers of duplicate notifications
// must serialize through the existing Object lock and commit only once.
func TestConcurrentWritebackConsumersCommitDuplicateObjectOnce(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: 0, Data: []byte("concurrent-writeback"),
	}); err != nil {
		t.Fatal(err)
	}
	fixture.layer.requeueWriteback(fixture.fileID)

	start := make(chan struct{})
	type result struct {
		response WritebackNextResponse
		err      error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			response, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()})
			results <- result{response: response, err: err}
		}()
	}
	close(start)

	var persisted uint32
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatalf("concurrent WritebackNext failed: %v", got.err)
		}
		persisted += got.response.PersistedStripes
	}
	if persisted == 0 {
		t.Fatal("concurrent consumers did not persist the dirty Object")
	}
	if hasDirtyStripeCacheLocked(fixture.layer.objects[fixture.fileID].file) {
		t.Fatal("concurrent consumers left the Object dirty")
	}
	if got := fixture.layer.writebackQueueLength(); got != 0 {
		t.Fatalf("writeback queue length = %d, want 0", got)
	}
}

// [BackgroundWritebackCommit] [BackgroundWritebackFailure] Writeback synchronizes the committed Version
// before publishing the next one, so a preflight Sync failure cannot advance
// the watermark or clear Dirty state.
func TestWritebackSyncFailureOccursBeforeCommit(t *testing.T) {
	fixture, _ := newMultiStripeWriteFixture(t, 16*1024, 3, 777)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	firstCapacity := uint64(cfg.MinimumChunkSize)*3 - cfg.HeaderReservedSize
	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: firstCapacity + 17, Data: []byte("sync-preflight"),
	}); err != nil {
		t.Fatal(err)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if file.stripeCache[0] == nil || file.stripeCache[1] == nil {
		t.Fatal("expected Stripe 0 and Stripe 1 to be dirty before Writeback")
	}
	watermark, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil {
		t.Fatal(err)
	}

	stripeInfo, err := fixture.layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
		Context: context.Background(), ObjectID: fixture.fileID, StripeID: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	deleted := false
	for _, ioLayer := range fixture.ios {
		_, err := ioLayer.ListChunks(physicalio.ListChunksRequest{
			Context: context.Background(),
			Callback: func(entry physicalio.ScanEntry) error {
				if entry.Error == nil && entry.Key.ObjectID == fixture.fileID &&
					entry.Key.StripeID == 2 && entry.Key.StripeVersion == stripeInfo.Version {
					_, deleteErr := ioLayer.Delete(physicalio.DeleteRequest{Context: context.Background(), Key: entry.Key})
					if deleteErr != nil {
						return deleteErr
					}
					deleted = true
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if !deleted {
		t.Fatal("did not find a physical chunk in unchanged Stripe 2 to trigger Sync failure")
	}

	if _, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()}); err == nil {
		t.Fatal("WritebackNext succeeded despite a missing committed physical chunk")
	}
	watermarkAfter, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if watermarkAfter.Version != watermark.Version {
		t.Fatalf("watermark after preflight Sync failure = %d, want unchanged %d", watermarkAfter.Version, watermark.Version)
	}
	if !hasDirtyStripeCacheLocked(file) {
		t.Fatal("preflight Sync failure cleared Dirty state")
	}
	if got := fixture.layer.writebackQueueLength(); got != 1 {
		t.Fatalf("writeback queue length after preflight Sync failure = %d, want 1", got)
	}
}

// [BackgroundWritebackCommit] A write touching a regular data Stripe commits
// that Stripe and Stripe 0 together as one Object Version.
func TestWritebackCommitsDataStripeAndStripeZeroTogether(t *testing.T) {
	fixture, payload := newMultiStripeWriteFixture(t, 16*1024, 3, 777)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	firstCapacity := uint64(cfg.MinimumChunkSize)*3 - cfg.HeaderReservedSize
	patch := []byte("multi-stripe-writeback")
	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: firstCapacity + 17, Data: patch,
	}); err != nil {
		t.Fatal(err)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if file.stripeCache[0] == nil || file.stripeCache[1] == nil ||
		file.stripeCache[0].state != stripeCacheDirty || file.stripeCache[1].state != stripeCacheDirty {
		t.Fatal("expected Stripe 0 and data Stripe 1 to be Dirty")
	}
	result, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if result.PersistedStripes != 2 {
		t.Fatalf("Writeback persisted %d stripes, want Stripe 0 and Stripe 1", result.PersistedStripes)
	}
	if hasDirtyStripeCacheLocked(file) {
		t.Fatal("successful multi-stripe Writeback left Dirty state")
	}
	watermark, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, stripeID := range []storage.StripeID{0, 1} {
		info, infoErr := fixture.layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
			Context: context.Background(), ObjectID: fixture.fileID, StripeID: stripeID,
		})
		if infoErr != nil || info.Version != watermark.Version {
			t.Fatalf("Stripe %d Version = %+v, %v; watermark=%d", stripeID, info, infoErr, watermark.Version)
		}
	}
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	read, err := fixture.layer.Read(ReadRequest{
		Context: context.Background(), Handle: reader, ObjectID: fixture.fileID,
		Offset: firstCapacity + 17, Size: uint32(len(patch)),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := append([]byte(nil), payload[firstCapacity+17:firstCapacity+17+uint64(len(patch))]...)
	copy(want, patch)
	if !bytes.Equal(read.Data, want) {
		t.Fatalf("data after multi-stripe Writeback = %q, want %q", read.Data, want)
	}
}

// [BackgroundWritebackDequeue] A non-syncing Flush may commit a queued Dirty
// Object before the worker sees it; the old notification must then be a no-op.
func TestFlushLeavesStaleWritebackCandidateAsNoop(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: 0, Data: []byte("flush-first"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Flush(FlushRequest{Context: context.Background(), Handle: writer}); err != nil {
		t.Fatal(err)
	}
	if hasDirtyStripeCacheLocked(fixture.layer.objects[fixture.fileID].file) {
		t.Fatal("Flush left the cache Dirty")
	}
	result, err := fixture.layer.WritebackNext(WritebackNextRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Processed || result.PersistedStripes != 0 {
		t.Fatalf("stale candidate result = %+v, want a successful no-op", result)
	}
}

func removeCommittedStripeChunk(t *testing.T, fixture writeFixture, stripeID storage.StripeID) {
	t.Helper()
	info, err := fixture.layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
		Context: context.Background(), ObjectID: fixture.fileID, StripeID: stripeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	deleted := false
	for _, ioLayer := range fixture.ios {
		_, err := ioLayer.ListChunks(physicalio.ListChunksRequest{
			Context: context.Background(),
			Callback: func(entry physicalio.ScanEntry) error {
				if deleted || entry.Error != nil || entry.Key.ObjectID != fixture.fileID ||
					entry.Key.StripeID != stripeID || entry.Key.StripeVersion != info.Version {
					return nil
				}
				if _, deleteErr := ioLayer.Delete(physicalio.DeleteRequest{Context: context.Background(), Key: entry.Key}); deleteErr != nil {
					return deleteErr
				}
				deleted = true
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if deleted {
			break
		}
	}
	if !deleted {
		t.Fatalf("did not find a physical chunk in Stripe %d Version %d", stripeID, info.Version)
	}
}

// [ObjectCacheSync] A failure while synchronizing the previously committed
// Version must happen before the Dirty Version is committed.
func TestFsyncPreflightSyncFailurePreservesDirtyStateAndWatermark(t *testing.T) {
	fixture, _ := newMultiStripeWriteFixture(t, 16*1024, 3, 777)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	firstCapacity := uint64(cfg.MinimumChunkSize)*3 - cfg.HeaderReservedSize
	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: firstCapacity + 17, Data: []byte("fsync-preflight"),
	}); err != nil {
		t.Fatal(err)
	}
	file := fixture.layer.objects[fixture.fileID].file
	watermark, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil {
		t.Fatal(err)
	}
	removeCommittedStripeChunk(t, fixture, 2)

	if _, err := fixture.layer.Fsync(FsyncRequest{Context: context.Background(), Handle: writer}); err == nil {
		t.Fatal("Fsync succeeded despite a missing chunk in the previously committed Version")
	}
	watermarkAfter, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if watermarkAfter.Version != watermark.Version {
		t.Fatalf("watermark after failed Fsync = %d, want unchanged %d", watermarkAfter.Version, watermark.Version)
	}
	if !hasDirtyStripeCacheLocked(file) {
		t.Fatal("failed Fsync cleared Dirty state before synchronization completed")
	}
}

// [ObjectCacheSync] Synchronous Write must not publish its staged cache when
// synchronization of the previously committed Version fails.
func TestSynchronousWritePreflightSyncFailureDoesNotPublishStagedCache(t *testing.T) {
	fixture, _ := newMultiStripeWriteFixture(t, 16*1024, 3, 777)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR|syscall.O_SYNC))
	firstCapacity := uint64(cfg.MinimumChunkSize)*3 - cfg.HeaderReservedSize
	file := fixture.layer.objects[fixture.fileID].file
	originalHeader := file.header
	watermark, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil {
		t.Fatal(err)
	}
	removeCommittedStripeChunk(t, fixture, 2)

	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: firstCapacity + 17, Data: []byte("sync-write-preflight"),
	}); err == nil {
		t.Fatal("synchronous Write succeeded despite a missing committed chunk")
	}
	watermarkAfter, err := fixture.layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: context.Background(), ObjectID: fixture.fileID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if watermarkAfter.Version != watermark.Version {
		t.Fatalf("watermark after failed synchronous Write = %d, want unchanged %d", watermarkAfter.Version, watermark.Version)
	}
	if file.header != originalHeader || len(file.stripeCache) != 1 || file.stripeCache[0].state != stripeCacheClean {
		t.Fatal("failed synchronous Write published its staged Header or Dirty Stripe Cache")
	}
}
