package testfs

import (
	"bytes"
	"context"
	"os"
	"sync"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

func TestSparseFileTruncateDoesNotRetainZeroPayload(t *testing.T) {
	filesystem, err := New(Config{LogicalBytes: 64 << 20, RetainedBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	node := &node{owner: filesystem, ino: 7, mode: syscall.S_IFREG | 0o644, nlink: 1}
	prefix := []byte("chunk-length")
	if written, writeErrno := node.Write(ctx, nil, prefix, 0); writeErrno != 0 || written != uint32(len(prefix)) {
		t.Fatalf("Write prefix = (%d, %v), want (%d, 0)", written, writeErrno, len(prefix))
	}
	var out fuse.AttrOut
	setattr := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{Valid: fuse.FATTR_SIZE, Size: 64 << 20}}
	if errno := node.Setattr(ctx, nil, setattr, &out); errno != 0 {
		t.Fatalf("Truncate sparse file: %v", errno)
	}
	metrics := filesystem.Metrics()
	if metrics.WrittenBytes != uint64(len(prefix)) {
		t.Fatalf("written bytes = %d, want prefix size %d", metrics.WrittenBytes, len(prefix))
	}
	if metrics.RetainedBytes != blockSize || out.Attr.Size != 64<<20 || out.Attr.Blocks != blockSize/512 {
		t.Fatalf("sparse file metrics/attributes = %+v / size=%d blocks=%d", metrics, out.Attr.Size, out.Attr.Blocks)
	}
}

func TestBoundedDataRetentionPreservesLogicalMetadata(t *testing.T) {
	f, err := New(Config{LogicalBytes: 1 << 40, RetainedBytes: 2 * blockSize})
	if err != nil {
		t.Fatal(err)
	}
	n := &node{owner: f, ino: 7, mode: syscall.S_IFREG | 0644, nlink: 1}
	for i := 0; i < 4; i++ {
		data := bytes.Repeat([]byte{byte(i + 1)}, blockSize)
		if got, errno := n.Write(context.Background(), nil, data, int64(i*blockSize)); errno != 0 || got != uint32(len(data)) {
			t.Fatalf("write %d: %d %v", i, got, errno)
		}
	}
	if n.size != 4*blockSize {
		t.Fatalf("logical size=%d", n.size)
	}
	m := f.Metrics()
	if m.RetainedBytes != 2*blockSize || m.Evictions != 2 || m.DiscardedBytes != 2*blockSize {
		t.Fatalf("unexpected metrics: %+v", m)
	}
	buf := make([]byte, blockSize)
	for i := 0; i < 4; i++ {
		res, errno := n.Read(context.Background(), nil, buf, int64(i*blockSize))
		if errno != 0 {
			t.Fatal(errno)
		}
		got, status := res.Bytes(make([]byte, blockSize))
		if status != 0 {
			t.Fatal(status)
		}
		want := byte(0)
		if i >= 2 {
			want = byte(i + 1)
		}
		if !bytes.Equal(got, bytes.Repeat([]byte{want}, blockSize)) {
			t.Fatalf("block %d has unexpected contents", i)
		}
	}
	if f.Metrics().LogicalBytes != 1<<40 {
		t.Fatal("logical capacity changed")
	}
}

func TestResizeAndUnlinkReleaseRetainedBlocks(t *testing.T) {
	f, _ := New(Config{LogicalBytes: 1 << 30, RetainedBytes: 2 * blockSize})
	n := &node{owner: f, ino: 9, mode: syscall.S_IFREG | 0644, nlink: 1}
	if _, errno := n.Write(context.Background(), nil, bytes.Repeat([]byte{1}, blockSize), 0); errno != 0 {
		t.Fatal(errno)
	}
	n.resize(0)
	if f.Metrics().RetainedBytes != 0 {
		t.Fatalf("resize retained %d", f.Metrics().RetainedBytes)
	}
	if _, errno := n.Write(context.Background(), nil, bytes.Repeat([]byte{2}, blockSize), 0); errno != 0 {
		t.Fatal(errno)
	}
	n.dropBlocks()
	if f.Metrics().RetainedBytes != 0 {
		t.Fatalf("unlink retained %d", f.Metrics().RetainedBytes)
	}
}

func TestLogicalCapacityRejectsOutOfRangeWrites(t *testing.T) {
	f, _ := New(Config{LogicalBytes: 1024, RetainedBytes: blockSize})
	n := &node{owner: f, ino: 10, mode: syscall.S_IFREG | 0644}
	if _, errno := n.Write(context.Background(), nil, []byte{1}, 1024); errno != syscall.ENOSPC {
		t.Fatalf("errno=%v", errno)
	}
}

var _ fs.InodeEmbedder = (*node)(nil)

func TestNamespaceMetadataOperations(t *testing.T) {
	f, err := New(Config{LogicalBytes: 1 << 40, RetainedBytes: 2 * blockSize})
	if err != nil {
		t.Fatal(err)
	}
	_ = fs.NewNodeFS(f.Root(), nil)
	var entry fuse.EntryOut
	dirInode, errno := f.Root().Mkdir(context.Background(), "tree", 0755, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	if entry.Uid != uint32(os.Getuid()) || entry.Gid != uint32(os.Getgid()) {
		t.Fatalf("created directory ownership = %d:%d", entry.Uid, entry.Gid)
	}
	dir := dirInode.Operations().(*node)
	fileInode, _, _, errno := dir.Create(context.Background(), "image.raw", 0, 0644, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	file := fileInode.Operations().(*node)
	file.size = 1 << 39
	if got := f.Metrics().Files; got != 1 {
		t.Fatalf("files=%d", got)
	}
	if _, errno := dir.Lookup(context.Background(), "image.raw", &entry); errno != 0 {
		t.Fatalf("lookup: %v", errno)
	}
	if errno := dir.Rename(context.Background(), "image.raw", f.Root(), "renamed.raw", 0); errno != 0 {
		t.Fatalf("rename: %v", errno)
	}
	if dir.children["image.raw"] != nil || f.Root().children["renamed.raw"] != file {
		t.Fatal("rename did not preserve namespace metadata")
	}
	if errno := f.Root().Unlink(context.Background(), "renamed.raw"); errno != 0 {
		t.Fatalf("unlink: %v", errno)
	}
	if f.Root().children["renamed.raw"] != nil {
		t.Fatal("unlink left directory entry")
	}
	if file.size != 1<<39 {
		t.Fatal("file metadata changed unexpectedly")
	}
}

func TestZeroRetentionDiscardsEveryWrittenBlock(t *testing.T) {
	f, err := New(Config{LogicalBytes: 1 << 40, RetainedBytes: 0})
	if err != nil {
		t.Fatal(err)
	}
	n := &node{owner: f, ino: 12, mode: syscall.S_IFREG | 0644, nlink: 1}
	payload := bytes.Repeat([]byte{0x7f}, blockSize)
	if _, errno := n.Write(context.Background(), nil, payload, 0); errno != 0 {
		t.Fatal(errno)
	}
	got := make([]byte, blockSize)
	result, errno := n.Read(context.Background(), nil, got, 0)
	if errno != 0 {
		t.Fatal(errno)
	}
	read, status := result.Bytes(make([]byte, blockSize))
	if status != 0 {
		t.Fatal(status)
	}
	if !bytes.Equal(read, make([]byte, blockSize)) {
		t.Fatal("discarded data did not read as zeroes")
	}
	metrics := f.Metrics()
	if metrics.RetainedBytes != 0 || metrics.Evictions != 1 || metrics.DiscardedBytes != blockSize {
		t.Fatalf("unexpected metrics: %+v", metrics)
	}
}

func TestPreservedFilePrefixSurvivesPayloadEviction(t *testing.T) {
	f, err := New(Config{LogicalBytes: 1 << 20, RetainedBytes: 0, PreservePrefixBytes: 8})
	if err != nil {
		t.Fatal(err)
	}
	n := &node{owner: f, ino: 14, mode: syscall.S_IFREG | 0644, nlink: 1}
	header := []byte{0, 0, 0, 0, 0, 0, 0, 123}
	payload := make([]byte, blockSize-len(header))
	for i := range payload {
		payload[i] = 0x7f
	}
	data := append(append([]byte(nil), header...), payload...)
	if written, errno := n.Write(context.Background(), nil, data, 0); errno != 0 || written != uint32(len(data)) {
		t.Fatalf("Write = (%d, %v), want (%d, 0)", written, errno, len(data))
	}

	readBuffer := make([]byte, blockSize)
	result, errno := n.Read(context.Background(), nil, readBuffer, 0)
	if errno != 0 {
		t.Fatal(errno)
	}
	read, status := result.Bytes(readBuffer)
	if status != 0 {
		t.Fatal(status)
	}
	if !bytes.Equal(read[:len(header)], header) {
		t.Fatalf("preserved prefix = %v, want %v", read[:len(header)], header)
	}
	if !bytes.Equal(read[len(header):], make([]byte, len(payload))) {
		t.Fatal("evicted payload did not read as zeroes")
	}
	metrics := f.Metrics()
	if metrics.RetainedBytes != 0 || metrics.Evictions != 1 || metrics.DiscardedBytes != blockSize {
		t.Fatalf("unexpected metrics: %+v", metrics)
	}
}

func TestLargeSparseSizeDoesNotConsumeRetainedCapacity(t *testing.T) {
	f, err := New(Config{LogicalBytes: 1 << 40, RetainedBytes: blockSize})
	if err != nil {
		t.Fatal(err)
	}
	n := &node{owner: f, ino: 13, mode: syscall.S_IFREG | 0644, nlink: 1}
	n.resize(256 << 30)
	if n.size != 256<<30 {
		t.Fatalf("size=%d", n.size)
	}
	if got := f.Metrics().RetainedBytes; got != 0 {
		t.Fatalf("sparse resize retained %d bytes", got)
	}
	if _, errno := n.Write(context.Background(), nil, []byte{0x55}, (256<<30)-1); errno != 0 {
		t.Fatal(errno)
	}
	if n.size != 256<<30 {
		t.Fatalf("write changed logical size to %d", n.size)
	}
	var attr fuse.AttrOut
	if errno := n.Getattr(context.Background(), nil, &attr); errno != 0 {
		t.Fatal(errno)
	}
	if attr.Size != 256<<30 || attr.Blocks != blockSize/512 {
		t.Fatalf("sparse file stat size/blocks = %d/%d", attr.Size, attr.Blocks)
	}
}

func TestStatfsReportsConfiguredLogicalCapacity(t *testing.T) {
	logicalBytes := uint64(16 << 40)
	f, err := New(Config{LogicalBytes: logicalBytes, RetainedBytes: 0})
	if err != nil {
		t.Fatal(err)
	}
	var stat fuse.StatfsOut
	if errno := f.Root().Statfs(context.Background(), &stat); errno != 0 {
		t.Fatal(errno)
	}
	if got := stat.Blocks * uint64(stat.Bsize); got != logicalBytes {
		t.Fatalf("reported capacity=%d, want %d", got, logicalBytes)
	}
	if stat.Bfree != stat.Blocks || stat.Bavail != stat.Blocks {
		t.Fatalf("reported free capacity=%d/%d of %d", stat.Bfree, stat.Bavail, stat.Blocks)
	}
}

func TestConcurrentWritesRespectGlobalRetentionLimit(t *testing.T) {
	f, err := New(Config{LogicalBytes: 1 << 40, RetainedBytes: 4 * blockSize})
	if err != nil {
		t.Fatal(err)
	}
	n := &node{owner: f, ino: 14, mode: syscall.S_IFREG | 0644, nlink: 1}
	var wg sync.WaitGroup
	for index := 0; index < 32; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			data := bytes.Repeat([]byte{byte(index + 1)}, blockSize)
			if _, errno := n.Write(context.Background(), nil, data, int64(index*blockSize)); errno != 0 {
				t.Errorf("write %d: %v", index, errno)
			}
		}(index)
	}
	wg.Wait()
	if got := f.Metrics().RetainedBytes; got > 4*blockSize {
		t.Fatalf("retained %d bytes, limit %d", got, 4*blockSize)
	}
	if n.size != 32*blockSize {
		t.Fatalf("logical size=%d", n.size)
	}
}

func TestUnlinkRetainsOpenFileDataUntilRelease(t *testing.T) {
	f, err := New(Config{LogicalBytes: 1 << 30, RetainedBytes: blockSize})
	if err != nil {
		t.Fatal(err)
	}
	_ = fs.NewNodeFS(f.Root(), nil)
	var entry fuse.EntryOut
	fileInode, handle, _, errno := f.Root().Create(context.Background(), "open", 0, 0644, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	file := fileInode.Operations().(*node)
	if _, errno := file.Write(context.Background(), handle, bytes.Repeat([]byte{3}, blockSize), 0); errno != 0 {
		t.Fatal(errno)
	}
	if errno := f.Root().Unlink(context.Background(), "open"); errno != 0 {
		t.Fatal(errno)
	}
	if got := f.Metrics().RetainedBytes; got != blockSize {
		t.Fatalf("unlink dropped open file data: %d", got)
	}
	if errno := file.Release(context.Background(), handle); errno != 0 {
		t.Fatal(errno)
	}
	if got := f.Metrics().RetainedBytes; got != 0 {
		t.Fatalf("release retained %d bytes", got)
	}
}
