package distribution

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func testObjectID() shared.ObjectID {
	return shared.ObjectID{0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab}
}
func makeIOs(t *testing.T, count int) []*physicalio.IO {
	t.Helper()
	result := make([]*physicalio.IO, count)
	for i := range result {
		result[i] = physicalio.New(physicalio.NewRequest{Root: t.TempDir()}).Layer
	}
	return result
}

func TestReadStripeRejectsPersistentReadWhenCacheLimited(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = created.Layer.ReadStripe(ReadStripeRequest{
		Context: context.Background(), ObjectID: testObjectID(), StripeID: 0,
		ChunkSize: 16, DenyPersistentRead: func() bool { return true },
	})
	if !errors.Is(err, ErrCacheLimited) {
		t.Fatalf("ReadStripe error = %v, want ErrCacheLimited", err)
	}
}

func TestWriteReadMirrorAndRestart(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("mirror stripe")
	if _, err := created.Layer.writeStripe(WriteStripeRequest{Context: ctx, ObjectID: testObjectID(), StripeID: 0, ChunkSize: 16, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: data}); err != nil {
		t.Fatal(err)
	}
	read, err := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: testObjectID(), StripeID: 0, ChunkSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(read.Data, data) {
		t.Fatalf("got %q", read.Data)
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	read, err = restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: testObjectID(), StripeID: 0, ChunkSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(read.Data, data) {
		t.Fatalf("restart got %q", read.Data)
	}
}

func TestWriteStripeStoresRawChunkPayloadWithoutLengthPrefix(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0x5a}, 4096)
	written, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 0, ChunkSize: 4096,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: data,
	})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 2; index++ {
		key := storage.FileKey{ObjectID: testObjectID(), StripeVersion: written.Version, StripeID: 0,
			LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: uint8(index + 1)}}
		physical, readErr := ios[index].Read(physicalio.ReadRequest{Context: ctx, Key: key})
		if readErr != nil {
			t.Fatal(readErr)
		}
		if len(physical.Data) != 4096 || !bytes.Equal(physical.Data, data) {
			t.Fatalf("physical Chunk %d has %d bytes, want exactly 4096 raw payload bytes", index, len(physical.Data))
		}
	}
}

func TestWriteReadParityAndRepairCorruptChunk(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 5)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("parity data!")
	written, err := created.Layer.writeStripe(WriteStripeRequest{Context: ctx, ObjectID: testObjectID(), StripeID: 4, ChunkSize: 4, Layout: Layout{Type: LayoutParity, NumChunks: 3}, IOIndexes: []int{0, 1, 2, 3}, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	if written.WrittenChunks != 4 {
		t.Fatalf("written chunks = %d, want 4", written.WrittenChunks)
	}
	missingKey := storage.FileKey{ObjectID: testObjectID(), StripeVersion: written.Version, LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutParity), DriveCount: 4, Role: storage.ChunkRoleData, Index: 2}, StripeID: 4}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	missingRelative, err := missingKey.Path()
	if err != nil {
		t.Fatal(err)
	}
	corruptPath := filepath.Join(ios[1].RootPath(), filepath.FromSlash(missingRelative))
	if err := os.WriteFile(corruptPath, []byte("bad"), 0o644); err != nil {
		t.Fatal(err)
	}
	read, err := restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: testObjectID(), StripeID: 4, ChunkSize: 4, RepairIOIndexes: []int{4, 0, 1}})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(read.Data, data) {
		t.Fatalf("got %q", read.Data)
	}
	if !read.Repaired {
		t.Fatal("ReadStripe did not report that it repaired a missing physical chunk")
	}
	if _, err := os.Stat(corruptPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupted physical chunk remains after repair: %v", err)
	}
	repaired, err := ios[4].Read(physicalio.ReadRequest{Context: ctx, Key: missingKey})
	if err != nil {
		t.Fatal(err)
	}
	wantChunks := splitStripeWithSize(data, 3, 4)
	if !bytes.Equal(repaired.Data, wantChunks[1]) {
		t.Fatalf("repaired physical chunk = %q, want raw payload %q", repaired.Data, wantChunks[1])
	}
	capacity, err := ios[4].GetCapacitySnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if capacity.ReservedBytes != 0 {
		t.Fatalf("successful read-repair retained a physical-file reservation: %+v", capacity)
	}
}

func commitTestWatermark(t *testing.T, layer *Distribution, objectID shared.ObjectID) {
	t.Helper()
	if _, err := layer.writeStripe(WriteStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 0, ChunkSize: 64,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("test-header"),
	}); err != nil {
		t.Fatal(err)
	}
}

func TestInitializeAndMetadataQueriesDoNotLoadDataStripes(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 4)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	id := testObjectID()
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: id, StripeID: 0, ChunkSize: 16,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("header stripe"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: id, StripeID: 1, ChunkSize: 4,
		Layout: Layout{Type: LayoutParity, NumChunks: 2}, IOIndexes: []int{0, 1, 2}, Data: []byte("abcdefgh"),
	}); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	for key, versions := range restarted.Layer.versions {
		for versionNo, version := range versions {
			for no, location := range version.chunks {
				if location.data != nil {
					t.Fatalf("Initialize loaded payload for stripe %d version %d chunk %d", key.stripeID, versionNo, no)
				}
			}
		}
	}
	if _, err := restarted.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: id, StripeID: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.Layer.ListStripeInfos(ListStripeInfosRequest{Context: ctx, ObjectID: id}); err != nil {
		t.Fatal(err)
	}
	for _, location := range restarted.Layer.versions[stripeIDKey{objectID: id, stripeID: 1}][1].chunks {
		if location.data != nil {
			t.Fatal("metadata query loaded a data Stripe payload")
		}
	}
	read, err := restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 1, ChunkSize: 4})
	if err != nil || !bytes.Equal(read.Data, []byte("abcdefgh")) {
		t.Fatalf("ReadStripe = %q, %v", read.Data, err)
	}
	for _, location := range restarted.Layer.versions[stripeIDKey{objectID: id, stripeID: 0}][1].chunks {
		if location.data != nil {
			t.Fatal("reading data Stripe loaded Stripe 0 payload")
		}
	}
}

func TestRetryingPartialStripeWritePhysicallyRemovesPreviousChunks(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	id := testObjectID()
	request := WriteStripeRequest{
		Context: ctx, ObjectID: id, StripeID: 1, Version: 1, ChunkSize: 32,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("partial-write-retry"),
	}
	blockedKey := storage.FileKey{
		ObjectID: id, StripeVersion: request.Version, StripeID: request.StripeID,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 2},
	}
	relative, err := blockedKey.Path()
	if err != nil {
		t.Fatal(err)
	}
	blockedPath := filepath.Join(ios[1].RootPath(), filepath.FromSlash(relative))
	if err := os.MkdirAll(filepath.Dir(blockedPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(blockedPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.writeStripe(request); err == nil {
		t.Fatal("initial write succeeded despite the blocked physical destination")
	}
	partialKey := blockedKey
	partialKey.LayoutID.Index = 1
	if _, err := ios[0].Read(physicalio.ReadRequest{Context: ctx, Key: partialKey}); err != nil {
		t.Fatalf("first partial chunk was not persisted: %v", err)
	}
	if err := os.Remove(blockedPath); err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.writeStripe(request); err != nil {
		t.Fatalf("retry did not remove the previous partial chunk before rewriting: %v", err)
	}
	for drive, layer := range ios {
		listed, scanErr := layer.ListChunks(physicalio.ListChunksRequest{Context: ctx, Callback: func(entry physicalio.ScanEntry) error {
			if entry.Key.ObjectID == id && (entry.Key.StripeID != request.StripeID || entry.Key.StripeVersion != request.Version) {
				t.Errorf("unexpected physical chunk after partial retry on drive %d: %+v", drive, entry.Key)
			}
			return nil
		}})
		if scanErr != nil {
			t.Fatalf("scan drive %d after partial retry: %v", drive, scanErr)
		}
		if listed.Entries != 1 {
			t.Errorf("physical chunks on drive %d = %d, want one rewritten chunk", drive, listed.Entries)
		}
	}
}

func TestStripeZeroWatermarkControlsDataStripeSelection(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 4)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	id := testObjectID()
	writeHeader := func(data string) {
		t.Helper()
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: id, StripeID: 0, ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte(data),
		}); err != nil {
			t.Fatal(err)
		}
	}
	writeData := func(data string) {
		t.Helper()
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: id, StripeID: 1, ChunkSize: 4,
			Layout: Layout{Type: LayoutParity, NumChunks: 2}, IOIndexes: []int{0, 1, 2}, Data: []byte(data),
		}); err != nil {
			t.Fatal(err)
		}
	}
	writeHeader("header-v1")
	writeData("old-data")
	writeData("new-data")
	if err := created.Layer.PrepareWriteStart(PrepareWriteStartRequest{Context: ctx, ObjectID: id}); err != nil {
		t.Fatalf("PrepareWriteStart = %v", err)
	}
	for drive, layer := range ios {
		_, scanErr := layer.ListChunks(physicalio.ListChunksRequest{Context: ctx, Callback: func(entry physicalio.ScanEntry) error {
			if entry.Key.ObjectID == id && entry.Key.StripeID == 1 && entry.Key.StripeVersion > 1 {
				t.Errorf("uncommitted physical file remains on drive %d after PrepareWriteStart: %+v", drive, entry.Key)
			}
			return nil
		}})
		if scanErr != nil {
			t.Fatalf("scan drive %d after PrepareWriteStart: %v", drive, scanErr)
		}
	}
	writeData("new-data")
	selected, err := created.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: id, StripeID: 1})
	if err != nil || selected.Version != 1 {
		t.Fatalf("selected data Version before commit = %+v, %v; want Version 1", selected, err)
	}
	read, err := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 1, ChunkSize: 4})
	if err != nil || string(read.Data) != "old-data" {
		t.Fatalf("ReadStripe before commit = %q, %v", read.Data, err)
	}
	writeHeader("header-v2")
	selected, err = created.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: id, StripeID: 1})
	if err != nil || selected.Version != 2 {
		t.Fatalf("selected data Version after commit = %+v, %v; want Version 2", selected, err)
	}
	read, err = created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 1, ChunkSize: 4})
	if err != nil || string(read.Data) != "new-data" {
		t.Fatalf("ReadStripe after commit = %q, %v", read.Data, err)
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	selected, err = restarted.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: id, StripeID: 1})
	if err != nil || selected.Version != 2 {
		t.Fatalf("restarted selected data Version = %+v, %v; want Version 2", selected, err)
	}
}

// [RuntimeReadFailure]
func TestReadFailureDoesNotReselectOlderDataStripeVersion(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	id := testObjectID()
	write := func(stripeID storage.StripeID, version storage.StripeVersion, data []byte) {
		t.Helper()
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: id, StripeID: stripeID, Version: version,
			ChunkSize: 16, Layout: Layout{Type: LayoutMirror, NumChunks: 2},
			IOIndexes: []int{0, 1}, Data: data,
		}); err != nil {
			t.Fatal(err)
		}
	}
	write(1, 1, []byte("data-v1"))
	write(0, 1, []byte("header-v1"))
	write(1, 2, []byte("data-v2"))
	write(0, 2, []byte("header-v2"))

	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	for index := range ios {
		key := storage.FileKey{ObjectID: id, StripeVersion: 2, LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: uint8(index + 1)}, StripeID: 1}
		if _, err := ios[index].Delete(physicalio.DeleteRequest{Context: ctx, Key: key}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 1, ChunkSize: 16}); !errors.Is(err, ErrDataCorrupted) {
		t.Fatalf("ReadStripe error = %v, want ErrDataCorrupted", err)
	}
	info, err := restarted.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: id, StripeID: 1})
	if err != nil || info.Version != 2 {
		t.Fatalf("selected Version after failed Read = %+v, %v; want failed Version 2 without fallback", info, err)
	}
	if _, err := restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 1, ChunkSize: 16}); !errors.Is(err, ErrDataCorrupted) {
		t.Fatalf("subsequent ReadStripe error = %v, want ErrDataCorrupted", err)
	}
}

// [RuntimeReadFailure]
func TestStripeZeroReadFailureFailsObjectWithoutWatermarkReselection(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	id := testObjectID()
	for version, data := range []string{"header-v1", "header-v2"} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: id, StripeID: 0, Version: storage.StripeVersion(version + 1), ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte(data),
		}); err != nil {
			t.Fatal(err)
		}
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	for index := range ios {
		key := storage.FileKey{ObjectID: id, StripeVersion: 2, LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: uint8(index + 1)}, StripeID: 0}
		if _, err := ios[index].Delete(physicalio.DeleteRequest{Context: ctx, Key: key}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 0, ChunkSize: 16}); !errors.Is(err, ErrDataCorrupted) {
		t.Fatalf("Stripe 0 Read error = %v, want ErrDataCorrupted", err)
	}
	if _, err := restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 0, ChunkSize: 16}); !errors.Is(err, ErrObjectFailed) {
		t.Fatalf("subsequent Object Read error = %v, want ErrObjectFailed", err)
	}
	if _, err := restarted.Layer.ObjectWatermark(ObjectWatermarkRequest{Context: ctx, ObjectID: id}); !errors.Is(err, ErrObjectFailed) {
		t.Fatalf("ObjectWatermark error = %v, want ErrObjectFailed", err)
	}
	if _, err := restarted.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: id, StripeID: 0}); !errors.Is(err, ErrObjectFailed) {
		t.Fatalf("GetStripeInfo error = %v, want ErrObjectFailed", err)
	}
}

func TestDeleteObjectRemovesHeaderLastAndAllVersions(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	id := testObjectID()
	for _, stripe := range []storage.StripeID{0, 1} {
		for i := 0; i < 2; i++ {
			_, err = created.Layer.writeStripe(WriteStripeRequest{Context: ctx, ObjectID: id, StripeID: stripe, ChunkSize: 4, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte{byte(stripe), byte(i)}})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	orphanKey := storage.FileKey{
		ObjectID: id, StripeVersion: 9, StripeID: 9,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1},
	}
	if _, err := ios[0].Write(physicalio.WriteRequest{Context: ctx, Key: orphanKey, Data: []byte("orphan")}); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	result, err := restarted.Layer.DeleteObject(DeleteObjectRequest{Context: ctx, ObjectID: id})
	if err != nil {
		t.Fatal(err)
	}
	if result.DeletedFiles != 9 {
		t.Fatalf("deleted %d files, want 8 committed chunks plus one orphan", result.DeletedFiles)
	}
	objects, err := restarted.Layer.ListObjects(ListObjectsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if len(objects.ObjectIDs) != 0 {
		t.Fatalf("objects remain: %v", objects.ObjectIDs)
	}
	for drive, layer := range ios {
		listed, scanErr := layer.ListChunks(physicalio.ListChunksRequest{Context: ctx, Callback: func(entry physicalio.ScanEntry) error {
			t.Errorf("physical file remains on drive %d after DeleteObject: %+v", drive, entry.Key)
			return nil
		}})
		if scanErr != nil {
			t.Fatalf("scan drive %d after DeleteObject: %v", drive, scanErr)
		}
		if listed.Entries != 0 {
			t.Errorf("physical files on drive %d = %d, want 0", drive, listed.Entries)
		}
	}
}

func TestSyncObjectSynchronizesLatestChunksAcrossStripes(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	for stripeID, data := range [][]byte{[]byte("stripe zero"), []byte("stripe one")} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: storage.StripeID(stripeID),
			ChunkSize: 32, Layout: Layout{Type: LayoutMirror, NumChunks: 2},
			IOIndexes: []int{0, 1}, Data: data,
		}); err != nil {
			t.Fatalf("WriteStripe %d: %v", stripeID, err)
		}
	}
	if result, err := created.Layer.SyncObject(SyncObjectRequest{Context: ctx, ObjectID: objectID}); err != nil || result.SyncedChunks != 4 {
		t.Fatalf("SyncObject = %+v, %v; want four chunks", result, err)
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	for stripeID, want := range [][]byte{[]byte("stripe zero"), []byte("stripe one")} {
		read, err := restarted.Layer.ReadStripe(ReadStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: storage.StripeID(stripeID), ChunkSize: 32,
		})
		if err != nil || !bytes.Equal(read.Data, want) {
			t.Errorf("ReadStripe %d after SyncObject = %q, %v; want %q", stripeID, read.Data, err, want)
		}
	}
}

func TestConcurrentStripeWritesSerializeVersions(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	const writes = 12
	var wg sync.WaitGroup
	errs := make(chan error, writes)
	for i := 0; i < writes; i++ {
		wg.Add(1)
		go func(value byte) {
			defer wg.Done()
			_, writeErr := created.Layer.writeStripe(WriteStripeRequest{
				Context: ctx, ObjectID: testObjectID(), StripeID: 9, ChunkSize: 32,
				Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1},
				Data: []byte{value},
			})
			errs <- writeErr
		}(byte(i))
	}
	wg.Wait()
	close(errs)
	for writeErr := range errs {
		if writeErr != nil {
			t.Errorf("concurrent WriteStripe: %v", writeErr)
		}
	}
	info, err := created.Layer.GetStripeInfo(GetStripeInfoRequest{ObjectID: testObjectID(), StripeID: 9})
	if err != nil {
		t.Fatal(err)
	}
	if info.Version != writes {
		t.Fatalf("latest version = %d, want %d", info.Version, writes)
	}
	for i := 0; i < writes; i++ {
		commitTestWatermark(t, created.Layer, testObjectID())
	}
	read, err := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: testObjectID(), StripeID: 9, ChunkSize: 32})
	if err != nil {
		t.Fatal(err)
	}
	if len(read.Data) != 1 {
		t.Fatalf("read data = %v, want one byte", read.Data)
	}
}

// [DataConsistencyConcurrency]
// [WriteCommitOrder]
// [WriteCommitLockScope]
func TestWriteStripeSetHoldsStripeAndVersionLocksUntilStripe0Commit(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	layer := created.Layer
	objectID := testObjectID()
	layout := Layout{Type: LayoutMirror, NumChunks: 2}
	writeInitial := func(stripeID storage.StripeID, data string) {
		t.Helper()
		if _, writeErr := layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: 32,
			Layout: layout, IOIndexes: []int{0, 1}, Data: []byte(data),
		}); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	writeInitial(0, "header-v1")
	writeInitial(1, "data-v1")

	stripe0LoadStarted := make(chan struct{})
	allowCommit := make(chan struct{})
	writeDone := make(chan error, 1)
	go func() {
		_, writeErr := layer.WriteStripeSet(WriteStripeSetRequest{
			Context: ctx, ObjectID: objectID, Version: 2,
			StripeIDs: []storage.StripeID{0, 1},
			LoadStripe: func(_ context.Context, stripeID storage.StripeID) (WriteStripeRequest, error) {
				if stripeID == 0 {
					close(stripe0LoadStarted)
					<-allowCommit
				}
				data := "data-v2"
				if stripeID == 0 {
					data = "header-v2"
				}
				return WriteStripeRequest{
					StripeID: stripeID, ChunkSize: 32, Layout: layout,
					IOIndexes: []int{0, 1}, Data: []byte(data),
				}, nil
			},
		})
		writeDone <- writeErr
	}()
	<-stripe0LoadStarted // Data Stripe Version 2 is recoverable but not committed.

	versionLockWaiting := make(chan struct{})
	versionLockAcquired := make(chan func(), 1)
	go func() {
		close(versionLockWaiting)
		unlock := layer.lockVersion(stripeIDKey{objectID: objectID, stripeID: 1}, 2, true)
		versionLockAcquired <- unlock
	}()
	<-versionLockWaiting

	type readResult struct {
		response ReadStripeResponse
		err      error
	}
	readStarted := make(chan struct{})
	readDone := make(chan readResult, 1)
	go func() {
		close(readStarted)
		response, readErr := layer.ReadStripe(ReadStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: 1, ChunkSize: 32,
		})
		readDone <- readResult{response: response, err: readErr}
	}()
	<-readStarted
	select {
	case unlock := <-versionLockAcquired:
		unlock()
		close(allowCommit)
		t.Fatal("a competing Version writer acquired the lock before Stripe 0 commit")
	case result := <-readDone:
		close(allowCommit)
		t.Fatalf("a competing Stripe reader passed the in-flight lock before commit: %+v, %v", result.response, result.err)
	case <-time.After(50 * time.Millisecond):
	}

	close(allowCommit)
	if err := <-writeDone; err != nil {
		t.Fatalf("WriteStripeSet: %v", err)
	}
	select {
	case unlock := <-versionLockAcquired:
		unlock()
	case <-time.After(time.Second):
		t.Fatal("competing Version writer did not acquire the lock after commit")
	}
	select {
	case result := <-readDone:
		if result.err != nil || result.response.Version != 2 {
			t.Fatalf("reader after commit returned Version %d, %v; want Version 2", result.response.Version, result.err)
		}
	case <-time.After(time.Second):
		t.Fatal("competing Stripe reader did not acquire the lock after commit")
	}
	selected, err := layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: objectID, StripeID: 1})
	if err != nil || selected.Version != 2 {
		t.Fatalf("selected data Version = %+v, %v; want Version 2", selected, err)
	}
}

// [WriteCommitSelectionTransition]
func TestWriteStripeSetFailureKeepsPreviousSelectionUntilRetryCommits(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	layout := Layout{Type: LayoutMirror, NumChunks: 2}
	writeSet := func(version storage.StripeVersion, failStripeZero bool) error {
		_, writeErr := created.Layer.WriteStripeSet(WriteStripeSetRequest{
			Context: ctx, ObjectID: objectID, Version: version, StripeIDs: []storage.StripeID{0, 1},
			LoadStripe: func(_ context.Context, stripeID storage.StripeID) (WriteStripeRequest, error) {
				if stripeID == 0 && failStripeZero {
					return WriteStripeRequest{}, fmt.Errorf("injected Stripe 0 load failure")
				}
				data := fmt.Sprintf("data-v%d", version)
				if stripeID == 0 {
					data = fmt.Sprintf("header-v%d", version)
				}
				return WriteStripeRequest{StripeID: stripeID, ChunkSize: 32, Layout: layout, IOIndexes: []int{0, 1}, Data: []byte(data)}, nil
			},
		})
		return writeErr
	}
	selectedVersion := func(stripeID storage.StripeID) storage.StripeVersion {
		t.Helper()
		selected, getErr := created.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: objectID, StripeID: stripeID})
		if getErr != nil {
			t.Fatalf("GetStripeInfo(%d): %v", stripeID, getErr)
		}
		return selected.Version
	}

	if err := writeSet(1, false); err != nil {
		t.Fatalf("initial WriteStripeSet: %v", err)
	}
	if err := writeSet(2, true); err == nil {
		t.Fatal("WriteStripeSet succeeded despite injected Stripe 0 load failure")
	}
	watermark, err := created.Layer.ObjectWatermark(ObjectWatermarkRequest{Context: ctx, ObjectID: objectID})
	if err != nil || watermark.Version != 1 {
		t.Fatalf("watermark after failed commit = %+v, %v; want Version 1", watermark, err)
	}
	if got := selectedVersion(1); got != 1 {
		t.Fatalf("selected data Version after failed commit = %d, want 1", got)
	}

	if err := created.Layer.PrepareWriteStart(PrepareWriteStartRequest{Context: ctx, ObjectID: objectID}); err != nil {
		t.Fatalf("PrepareWriteStart before retry: %v", err)
	}
	if err := writeSet(2, false); err != nil {
		t.Fatalf("retry WriteStripeSet: %v", err)
	}
	if got := selectedVersion(1); got != 2 {
		t.Fatalf("selected data Version after retry commit = %d, want 2", got)
	}
}

// [WriteCommitOrder]
// [WriteCommitSelectionTransition]
func TestWriteStripeSetSelectsOnlyUpdatedStripesAtStripeZeroCommit(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	recorder := &testTraceRecorder{enabled: true}
	created.Layer.SetTraceRecorder(recorder)
	objectID := testObjectID()
	layout := Layout{Type: LayoutMirror, NumChunks: 2}
	writeSet := func(version storage.StripeVersion, stripeIDs []storage.StripeID, waitForCommit bool, commitStarted chan struct{}, allowCommit <-chan struct{}) error {
		_, writeErr := created.Layer.WriteStripeSet(WriteStripeSetRequest{
			Context: ctx, ObjectID: objectID, Version: version, StripeIDs: stripeIDs,
			LoadStripe: func(_ context.Context, stripeID storage.StripeID) (WriteStripeRequest, error) {
				if stripeID == 0 && waitForCommit {
					close(commitStarted)
					<-allowCommit
				}
				data := fmt.Sprintf("data-v%d-%d", version, stripeID)
				if stripeID == 0 {
					data = fmt.Sprintf("header-v%d", version)
				}
				return WriteStripeRequest{StripeID: stripeID, ChunkSize: 32, Layout: layout, IOIndexes: []int{0, 1}, Data: []byte(data)}, nil
			},
		})
		return writeErr
	}
	selectionCount := func() int {
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		count := 0
		for _, operation := range recorder.operations {
			if operation == "Distribution.StripeVersionSelect" {
				count++
			}
		}
		return count
	}
	selectedVersion := func(stripeID storage.StripeID) storage.StripeVersion {
		t.Helper()
		selected, getErr := created.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: objectID, StripeID: stripeID})
		if getErr != nil {
			t.Fatalf("GetStripeInfo(%d): %v", stripeID, getErr)
		}
		return selected.Version
	}

	if err := writeSet(1, []storage.StripeID{0, 1, 2}, false, nil, nil); err != nil {
		t.Fatalf("initial WriteStripeSet: %v", err)
	}
	if got := selectionCount(); got != 0 {
		t.Fatalf("full Object selection count after initial commit = %d, want 0", got)
	}

	commitStarted := make(chan struct{})
	allowCommit := make(chan struct{})
	writeDone := make(chan error, 1)
	go func() { writeDone <- writeSet(2, []storage.StripeID{0, 1}, true, commitStarted, allowCommit) }()
	<-commitStarted // Data Stripe 1 is published; Stripe 0 has not been written.
	if got := selectionCount(); got != 0 {
		close(allowCommit)
		t.Fatalf("full Object selection count before Stripe 0 commit = %d, want 0", got)
	}
	close(allowCommit)
	if err := <-writeDone; err != nil {
		t.Fatalf("second WriteStripeSet: %v", err)
	}
	if got := selectionCount(); got != 0 {
		t.Fatalf("full Object selection count after second commit = %d, want 0", got)
	}
	if got := selectedVersion(1); got != 2 {
		t.Fatalf("updated data Stripe 1 selected Version = %d, want 2", got)
	}
	if got := selectedVersion(2); got != 1 {
		t.Fatalf("untouched data Stripe 2 selected Version = %d, want 1", got)
	}

	if err := writeSet(3, []storage.StripeID{0, 1, 3}, false, nil, nil); err != nil {
		t.Fatalf("third WriteStripeSet: %v", err)
	}
	if got := selectedVersion(1); got != 3 {
		t.Fatalf("updated data Stripe 1 selected Version = %d, want 3", got)
	}
	if got := selectedVersion(2); got != 1 {
		t.Fatalf("untouched data Stripe 2 selected Version = %d, want 1", got)
	}
	if got := selectedVersion(3); got != 3 {
		t.Fatalf("new data Stripe 3 selected Version = %d, want 3", got)
	}
	if got := selectionCount(); got != 0 {
		t.Fatalf("full Object selection count after third commit = %d, want 0", got)
	}

	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatalf("restart Distribution: %v", err)
	}
	for stripeID, want := range map[storage.StripeID]storage.StripeVersion{1: 3, 2: 1, 3: 3} {
		selected, getErr := restarted.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: objectID, StripeID: stripeID})
		if getErr != nil || selected.Version != want {
			t.Errorf("recovered Stripe %d selection = %+v, %v; want Version %d", stripeID, selected, getErr, want)
		}
	}
}

func TestReadStripeWaitsForSelectedVersionLockWithoutHoldingMapLock(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	written, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 6, ChunkSize: 16,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("read me"),
	})
	if err != nil {
		t.Fatal(err)
	}
	key := stripeIDKey{objectID: objectID, stripeID: 6}
	unlockVersion := created.Layer.lockVersion(key, written.Version, true)
	locked := true
	defer func() {
		if locked {
			unlockVersion()
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, readErr := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: objectID, StripeID: 6, ChunkSize: 16})
		done <- readErr
	}()
	select {
	case err := <-done:
		t.Fatalf("ReadStripe completed while selected Version lock was held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if !created.Layer.mapMu.TryLock() {
		t.Fatal("ReadStripe retained mapMu while waiting for a Version lock")
	}
	created.Layer.mapMu.Unlock()

	unlockVersion()
	locked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("ReadStripe did not resume after the Version lock was released")
	}
}

func TestSyncObjectWaitsForSelectedVersionLockWithoutHoldingMapLock(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	for _, stripeID := range []storage.StripeID{0, 6} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("sync me"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	key := stripeIDKey{objectID: objectID, stripeID: 6}
	unlockVersion := created.Layer.lockVersion(key, 1, true)
	locked := true
	defer func() {
		if locked {
			unlockVersion()
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, syncErr := created.Layer.SyncObject(SyncObjectRequest{Context: ctx, ObjectID: objectID})
		done <- syncErr
	}()
	select {
	case err := <-done:
		t.Fatalf("SyncObject completed while selected Version lock was held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if !created.Layer.mapMu.TryLock() {
		t.Fatal("SyncObject retained mapMu while waiting for a Version lock")
	}
	created.Layer.mapMu.Unlock()

	unlockVersion()
	locked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("SyncObject did not resume after the Version lock was released")
	}
}

func TestPrepareWriteStartWaitsForCandidateVersionWithoutStripeLock(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 0, ChunkSize: 16,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("header"),
	}); err != nil {
		t.Fatal(err)
	}
	_, err = created.Layer.WriteStripeSet(WriteStripeSetRequest{
		Context: ctx, ObjectID: objectID, Version: 2, StripeIDs: []storage.StripeID{0, 6},
		LoadStripe: func(_ context.Context, stripeID storage.StripeID) (WriteStripeRequest, error) {
			if stripeID == 0 {
				return WriteStripeRequest{}, fmt.Errorf("injected Stripe 0 load failure")
			}
			return WriteStripeRequest{
				StripeID: stripeID, ChunkSize: 16, Layout: Layout{Type: LayoutMirror, NumChunks: 2},
				IOIndexes: []int{0, 1}, Data: []byte("uncommitted"),
			}, nil
		},
	})
	if err == nil {
		t.Fatal("WriteStripeSet succeeded despite injected Stripe 0 load failure")
	}
	key := stripeIDKey{objectID: objectID, stripeID: 6}
	unlockStripe, unlockMap := created.Layer.lockStripe(key, true)
	unlockMap()
	stripeLocked := true
	defer func() {
		if stripeLocked {
			unlockStripe()
		}
	}()
	unlockVersion := created.Layer.lockVersion(key, 2, true)
	versionLocked := true
	defer func() {
		if versionLocked {
			unlockVersion()
		}
	}()

	done := make(chan error, 1)
	go func() {
		done <- created.Layer.PrepareWriteStart(PrepareWriteStartRequest{Context: ctx, ObjectID: objectID})
	}()
	select {
	case err := <-done:
		t.Fatalf("PrepareWriteStart completed while candidate Version lock was held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if !created.Layer.mapMu.TryLock() {
		t.Fatal("PrepareWriteStart retained mapMu while waiting for a Version lock")
	}
	created.Layer.mapMu.Unlock()

	unlockVersion()
	versionLocked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("PrepareWriteStart waited for a foreground Stripe lock")
	}
	unlockStripe()
	stripeLocked = false
}

func TestReadAndSyncUseDeclaredStripeLockModes(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	for _, stripeID := range []storage.StripeID{0, 6} {
		if _, err := created.Layer.writeStripe(WriteStripeRequest{
			Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: 16,
			Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("stripe data"),
		}); err != nil {
			t.Fatal(err)
		}
	}

	operations := []struct {
		name          string
		heldExclusive bool
		call          func() error
	}{
		{
			name:          "ReadStripe",
			heldExclusive: true,
			call: func() error {
				_, callErr := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: objectID, StripeID: 6, ChunkSize: 16})
				return callErr
			},
		},
		{
			name:          "ReadStripeRepair",
			heldExclusive: false,
			call: func() error {
				_, callErr := created.Layer.ReadStripe(ReadStripeRequest{
					Context: ctx, ObjectID: objectID, StripeID: 6, ChunkSize: 16, RepairIOIndexes: []int{0, 1},
				})
				return callErr
			},
		},
		{
			name:          "SyncObject",
			heldExclusive: true,
			call: func() error {
				_, callErr := created.Layer.SyncObject(SyncObjectRequest{Context: ctx, ObjectID: objectID})
				return callErr
			},
		},
	}

	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			key := stripeIDKey{objectID: objectID, stripeID: 6}
			unlockStripe, unlockMap := created.Layer.lockStripe(key, operation.heldExclusive)
			unlockMap()
			locked := true
			defer func() {
				if locked {
					unlockStripe()
				}
			}()
			done := make(chan error, 1)
			go func() { done <- operation.call() }()
			select {
			case callErr := <-done:
				t.Fatalf("%s completed while its conflicting Stripe lock was held: %v", operation.name, callErr)
			case <-time.After(30 * time.Millisecond):
			}
			mapAcquired := make(chan struct{})
			go func() {
				created.Layer.mapMu.Lock()
				created.Layer.mapMu.Unlock()
				close(mapAcquired)
			}()
			select {
			case <-mapAcquired:
			case <-time.After(time.Second):
				t.Fatalf("%s retained mapMu while waiting for a Stripe lock", operation.name)
			}
			unlockStripe()
			locked = false
			select {
			case callErr := <-done:
				if callErr != nil {
					t.Fatal(callErr)
				}
			case <-time.After(time.Second):
				t.Fatalf("%s did not resume after the Stripe lock was released", operation.name)
			}
		})
	}
}
