package io

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

func testFileKey(id storage.StripeID) storage.FileKey {
	return storage.FileKey{
		ObjectID:      shared.ObjectID{0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab},
		StripeVersion: 1,
		LayoutID:      storage.LayoutID{Type: 'X', DriveCount: 5, Role: storage.ChunkRoleData, Index: 1},
		StripeID:      id,
	}
}

func newTestLayer(t testing.TB, root string) *IO {
	t.Helper()
	var b bytes.Buffer
	return newTestLayerWithOutput(t, root, &b, slog.LevelDebug)
}

func newTestLayerWithOutput(t testing.TB, root string, out *bytes.Buffer, level slog.Level) *IO {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: level}))
	t.Cleanup(func() {
		if t.Failed() && out.Len() > 0 {
			t.Logf("captured logs:\n%s", out.String())
		}
	})
	return New(NewRequest{Root: root, Logger: logger}).Layer
}

func TestReadWriteDelete(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	key := testFileKey(0)
	data := []byte("stripe data")

	written, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	if written.BytesWritten != len(data) {
		t.Fatalf("wrote %d", written.BytesWritten)
	}
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("replacement")}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("got %v", err)
	}

	read, err := layer.Read(ReadRequest{Context: ctx, Key: key})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(read.Data, data) {
		t.Fatalf("got %q", read.Data)
	}

	deleted, err := layer.Delete(DeleteRequest{Context: ctx, Key: key})
	if err != nil || !deleted.Deleted {
		t.Fatalf("delete: %#v %v", deleted, err)
	}
	if _, err := layer.Read(ReadRequest{Context: ctx, Key: key}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("got %v", err)
	}
}

func TestWriteSparseZeroTailUsesTruncate(t *testing.T) {
	root := t.TempDir()
	layer := newTestLayer(t, root)
	ctx := context.Background()
	data := make([]byte, 8+(64<<20))
	copy(data[:8], []byte("length!!"))
	written, err := layer.Write(WriteRequest{
		Context: ctx, Key: testFileKey(1), Data: data, SparseTailOffset: 8,
	})
	if err != nil {
		t.Fatalf("Write sparse zero tail: %v", err)
	}
	if written.BytesWritten != 8 {
		t.Fatalf("BytesWritten = %d, want only the 8-byte prefix", written.BytesWritten)
	}
	read, err := layer.Read(ReadRequest{Context: ctx, Key: testFileKey(1)})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(read.Data, data) {
		t.Fatal("sparse-tail write did not preserve the complete logical contents")
	}
	path, err := layer.filePath(testFileKey(1))
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != int64(len(data)) {
		t.Fatalf("sparse file size = %d, want %d", info.Size(), len(data))
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("file stat does not expose allocated block count")
	}
	if stat.Blocks*512 >= info.Size() {
		t.Fatalf("sparse file allocated %d bytes for %d logical bytes", stat.Blocks*512, info.Size())
	}
}

func TestWriteAllZeroPayloadCreatesUnallocatedSparseFile(t *testing.T) {
	root := t.TempDir()
	layer := newTestLayer(t, root)
	data := make([]byte, 4096)
	written, err := layer.Write(WriteRequest{Context: context.Background(), Key: testFileKey(2), Data: data, Sparse: true})
	if err != nil {
		t.Fatal(err)
	}
	if written.BytesWritten != 0 {
		t.Fatalf("BytesWritten = %d, want 0 for an all-sparse payload", written.BytesWritten)
	}
	path, err := layer.filePath(testFileKey(2))
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != int64(len(data)) {
		t.Fatalf("sparse file size = %d, want %d", info.Size(), len(data))
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("file stat does not expose allocated block count")
	}
	if stat.Blocks != 0 {
		t.Fatalf("all-zero sparse file allocated %d bytes", stat.Blocks*512)
	}
	read, err := layer.Read(ReadRequest{Context: context.Background(), Key: testFileKey(2)})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(read.Data, data) {
		t.Fatal("all-zero sparse payload did not read back as zeroes")
	}
}

func TestWriteSparseTailRejectsNonzeroPayload(t *testing.T) {
	root := t.TempDir()
	layer := newTestLayer(t, root)
	_, err := layer.Write(WriteRequest{
		Context: context.Background(), Key: testFileKey(2),
		Data: []byte{1, 2, 3, 4}, SparseTailOffset: 2,
	})
	if !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("Write with nonzero sparse tail = %v, want os.ErrInvalid", err)
	}
	path, pathErr := layer.filePath(testFileKey(2))
	if pathErr != nil {
		t.Fatal(pathErr)
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("invalid sparse write left a file behind: %v", statErr)
	}
}

func TestScanHeadersOnlyStripeZero(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	for _, key := range []storage.FileKey{testFileKey(0), testFileKey(1)} {
		if _, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("data")}); err != nil {
			t.Fatal(err)
		}
	}

	var found []ScanEntry
	response, err := layer.ScanHeaders(ScanHeadersRequest{
		Context: ctx,
		Callback: func(entry ScanEntry) error {
			found = append(found, entry)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Entries != 1 || len(found) != 1 || found[0].Key.StripeID != 0 {
		t.Fatalf("%#v %#v", response, found)
	}
}

func TestListChunksIncludesEveryStripe(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	for _, id := range []storage.StripeID{0, 1, 2} {
		if _, err := layer.Write(WriteRequest{Context: ctx, Key: testFileKey(id), Data: []byte{byte(id)}}); err != nil {
			t.Fatal(err)
		}
	}

	var count int
	response, err := layer.ListChunks(ListChunksRequest{
		Context: ctx,
		Callback: func(ScanEntry) error {
			count++
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Entries != 3 || count != 3 {
		t.Fatalf("entries=%d callbacks=%d", response.Entries, count)
	}
}

func TestListChunksMetadataOnlyDoesNotReadPayload(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	key := testFileKey(3)
	payload := []byte("payload that must not be loaded during metadata scan")
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: payload}); err != nil {
		t.Fatal(err)
	}
	var found ScanEntry
	_, err := layer.ListChunks(ListChunksRequest{
		Context: ctx, MetadataOnly: true,
		Callback: func(entry ScanEntry) error { found = entry; return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(found.Data) != 0 || found.SizeBytes != uint64(len(payload)) {
		t.Fatalf("metadata entry = data %d bytes, size %d; want no payload and %d-byte file size", len(found.Data), found.SizeBytes, len(payload))
	}
}

func TestScanSkipsInvalidFilenameWithWarning(t *testing.T) {
	root := t.TempDir()
	var output bytes.Buffer
	layer := newTestLayerWithOutput(t, root, &output, slog.LevelDebug)
	if _, err := layer.Write(WriteRequest{Context: context.Background(), Key: testFileKey(0), Data: []byte("data")}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "invalid-file-name"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	response, err := layer.ScanHeaders(ScanHeadersRequest{
		Context: context.Background(),
		Callback: func(ScanEntry) error {
			return nil
		},
	})
	if err != nil || response.Entries != 1 {
		t.Fatalf("%#v %v", response, err)
	}
	if !strings.Contains(output.String(), "level=WARN") {
		t.Fatalf("logs %q", output.String())
	}
}

func TestExpectedReadErrorIsDebugOnly(t *testing.T) {
	var output bytes.Buffer
	layer := newTestLayerWithOutput(t, t.TempDir(), &output, slog.LevelDebug)
	_, err := layer.Read(ReadRequest{Context: context.Background(), Key: testFileKey(0)})
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("got %v", err)
	}
	if strings.Contains(output.String(), "level=WARN") || strings.Contains(output.String(), "level=ERROR") {
		t.Fatalf("logs %q", output.String())
	}
}

func TestScanCallbackError(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	if _, err := layer.Write(WriteRequest{Context: context.Background(), Key: testFileKey(0), Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}

	want := errors.New("stop")
	_, err := layer.ScanHeaders(ScanHeadersRequest{
		Context: context.Background(),
		Callback: func(ScanEntry) error {
			return want
		},
	})
	if !errors.Is(err, want) {
		t.Fatalf("got %v", err)
	}
}

func TestSyncExistingPhysicalFile(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	key := testFileKey(0)
	if _, err := layer.Write(WriteRequest{Context: context.Background(), Key: key, Data: []byte("durable")}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if result, err := layer.Sync(SyncRequest{Context: context.Background(), Key: key}); err != nil || !result.Synced {
		t.Fatalf("Sync = %+v, %v; want synced", result, err)
	}
}

func TestPreserveMovesFileAndScansIgnorePreservationDirectory(t *testing.T) {
	root := t.TempDir()
	layer := newTestLayer(t, root)
	ctx := context.Background()
	key := testFileKey(4)
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("preserve me")}); err != nil {
		t.Fatal(err)
	}
	result, err := layer.Preserve(PreserveRequest{Context: ctx, Key: key})
	if err != nil || !result.Moved {
		t.Fatalf("Preserve = %+v, %v", result, err)
	}
	relative, err := key.Path()
	if err != nil {
		t.Fatal(err)
	}
	preserved := filepath.Join(root, config.PreservationDirectory, filepath.Base(relative))
	if data, err := os.ReadFile(preserved); err != nil || string(data) != "preserve me" {
		t.Fatalf("preserved data = %q, %v", data, err)
	}
	if _, err := layer.Read(ReadRequest{Context: ctx, Key: key}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("source still exists: %v", err)
	}

	var count int
	if _, err := layer.ListChunks(ListChunksRequest{
		Context: ctx,
		Callback: func(ScanEntry) error {
			count++
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("normal scan found %d preserved files", count)
	}

	// Retrying after a completed rename is idempotent.
	if result, err := layer.Preserve(PreserveRequest{Context: ctx, Key: key}); err != nil || !result.Moved {
		t.Fatalf("second Preserve = %+v, %v", result, err)
	}
}

func TestPreserveUsesConfiguredMountpointRoot(t *testing.T) {
	mountpoint := t.TempDir()
	root := filepath.Join(mountpoint, "flexraid-data")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	layer := New(NewRequest{Root: root, PreservationRoot: mountpoint}).Layer
	ctx := context.Background()
	key := testFileKey(5)
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("mountpoint root")}); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Preserve(PreserveRequest{Context: ctx, Key: key}); err != nil {
		t.Fatal(err)
	}
	relative, err := key.Path()
	if err != nil {
		t.Fatal(err)
	}
	atMountpoint := filepath.Join(mountpoint, config.PreservationDirectory, filepath.Base(relative))
	if data, err := os.ReadFile(atMountpoint); err != nil || string(data) != "mountpoint root" {
		t.Fatalf("mountpoint preservation data = %q, %v", data, err)
	}
	atStorageRoot := filepath.Join(root, config.PreservationDirectory, filepath.Base(relative))
	if _, err := os.Stat(atStorageRoot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preservation directory was created under storage root: %v", err)
	}
}

func TestPhysicalOperationsRecordAccess(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	ctx := context.Background()
	key := testFileKey(0)

	assertRecorded := func(name string, operation func() error) {
		t.Helper()
		layer.lastAccess.Store(0)
		if err := operation(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := layer.lastAccessTime(); got.IsZero() {
			t.Fatalf("%s did not record physical access", name)
		}
	}

	assertRecorded("Write", func() error {
		_, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("activity")})
		return err
	})
	assertRecorded("Read", func() error {
		_, err := layer.Read(ReadRequest{Context: ctx, Key: key})
		return err
	})
	assertRecorded("Sync", func() error {
		_, err := layer.Sync(SyncRequest{Context: ctx, Key: key})
		return err
	})
	assertRecorded("ListChunks", func() error {
		_, err := layer.ListChunks(ListChunksRequest{Context: ctx, Callback: func(ScanEntry) error { return nil }})
		return err
	})
	assertRecorded("ScanHeaders", func() error {
		_, err := layer.ScanHeaders(ScanHeadersRequest{Context: ctx, Callback: func(ScanEntry) error { return nil }})
		return err
	})
	assertRecorded("Preserve", func() error {
		_, err := layer.Preserve(PreserveRequest{Context: ctx, Key: key})
		return err
	})
	assertRecorded("Write before Delete", func() error {
		_, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("delete me")})
		return err
	})
	assertRecorded("Delete", func() error {
		_, err := layer.Delete(DeleteRequest{Context: ctx, Key: key})
		return err
	})
}

type recordingTraceRecorder struct {
	operations []string
}

func (recorder *recordingTraceRecorder) Record(operation string, _ time.Time, _ error) {
	recorder.operations = append(recorder.operations, operation)
}

// [IORootPath]
func TestRootPathReturnsConfiguredRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "storage-root")
	layer := New(NewRequest{Root: root}).Layer
	if got := layer.RootPath(); got != root {
		t.Fatalf("RootPath() = %q, want %q", got, root)
	}
}

// [IOSetTraceRecorder]
func TestSetTraceRecorderReceivesCompletedOperations(t *testing.T) {
	layer := New(NewRequest{Root: t.TempDir()}).Layer
	recorder := &recordingTraceRecorder{}
	layer.SetTraceRecorder(recorder)

	if _, err := layer.Write(WriteRequest{
		Context: context.Background(), Key: testFileKey(0), Data: []byte("trace me"),
	}); err != nil {
		t.Fatal(err)
	}
	if len(recorder.operations) != 1 || recorder.operations[0] != "IO.Write" {
		t.Fatalf("recorded operations = %v, want [IO.Write]", recorder.operations)
	}

	layer.SetTraceRecorder(nil)
	if _, err := layer.Write(WriteRequest{
		Context: context.Background(), Key: testFileKey(1), Data: []byte("without trace"),
	}); err != nil {
		t.Fatal(err)
	}
	if len(recorder.operations) != 1 {
		t.Fatalf("clearing the recorder still emitted spans: %v", recorder.operations)
	}
}

// [IORootPath]
func TestRootPathSupportsConcurrentReads(t *testing.T) {
	root := filepath.Join(t.TempDir(), "storage-root")
	layer := New(NewRequest{Root: root}).Layer

	const readers = 32
	results := make(chan string, readers)
	for range readers {
		go func() { results <- layer.RootPath() }()
	}
	for range readers {
		if got := <-results; got != root {
			t.Fatalf("concurrent RootPath() = %q, want %q", got, root)
		}
	}
}
