// Package testfs provides a metadata-preserving FUSE filesystem with bounded
// in-memory file contents for storage and cache endurance tests.
package testfs

import (
	"container/list"
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

const blockSize = 64 << 10

type Config struct {
	LogicalBytes  uint64
	RetainedBytes uint64
	// PreservePrefixBytes keeps leading per-file framing bytes outside the
	// bounded payload cache, so payload eviction does not erase file format metadata.
	PreservePrefixBytes uint64
}
type Metrics struct{ LogicalBytes, RetainedBytes, WrittenBytes, ReadBytes, DiscardedBytes, Evictions, Files, Directories uint64 }
type blockKey struct{ inode, index uint64 }
type cachedBlock struct {
	key  blockKey
	data []byte
}
type node struct {
	fs.Inode
	owner        *Filesystem
	ino          uint64
	mode         uint32
	size         uint64
	nlink        uint32
	mtime, ctime time.Time
	parent       *node
	name         string
	children     map[string]*node
	openCount    uint32
	unlinked     bool
}
type fileHandle struct{ node *node }
type Filesystem struct {
	mu                                            sync.Mutex
	cfg                                           Config
	root                                          *node
	nextIno                                       uint64
	blocks                                        map[blockKey]*list.Element
	preservedPrefixes                             map[uint64][]byte
	retainedByInode                               map[uint64]uint64
	lru                                           *list.List
	retained, written, read, discarded, evictions uint64
	files, dirs                                   uint64
}

var _ fs.InodeEmbedder = (*node)(nil)
var _ fs.NodeLookuper = (*node)(nil)
var _ fs.NodeReaddirer = (*node)(nil)
var _ fs.NodeMkdirer = (*node)(nil)
var _ fs.NodeCreater = (*node)(nil)
var _ fs.NodeUnlinker = (*node)(nil)
var _ fs.NodeRmdirer = (*node)(nil)
var _ fs.NodeRenamer = (*node)(nil)
var _ fs.NodeGetattrer = (*node)(nil)
var _ fs.NodeSetattrer = (*node)(nil)
var _ fs.NodeStatfser = (*node)(nil)
var _ fs.NodeReader = (*node)(nil)
var _ fs.NodeWriter = (*node)(nil)
var _ fs.NodeOpener = (*node)(nil)
var _ fs.NodeFsyncer = (*node)(nil)
var _ fs.NodeFlusher = (*node)(nil)
var _ fs.NodeReleaser = (*node)(nil)
var _ fs.NodeAllocater = (*node)(nil)

func New(cfg Config) (*Filesystem, error) {
	if cfg.LogicalBytes == 0 {
		return nil, fmt.Errorf("logical capacity must be positive")
	}
	if cfg.PreservePrefixBytes > blockSize {
		return nil, fmt.Errorf("preserved file prefix exceeds block size %d", blockSize)
	}

	f := &Filesystem{
		cfg: cfg, nextIno: 2,
		blocks: make(map[blockKey]*list.Element), preservedPrefixes: make(map[uint64][]byte),
		retainedByInode: make(map[uint64]uint64), lru: list.New(),
	}
	f.root = &node{owner: f, ino: 1, mode: syscall.S_IFDIR | 0755, nlink: 2, mtime: time.Now(), ctime: time.Now(), children: make(map[string]*node)}
	f.dirs = 1
	return f, nil
}

func (f *Filesystem) Root() *node { return f.root }
func (f *Filesystem) Metrics() Metrics {
	f.mu.Lock()
	defer f.mu.Unlock()
	return Metrics{LogicalBytes: f.cfg.LogicalBytes, RetainedBytes: f.retained, WrittenBytes: f.written, ReadBytes: f.read, DiscardedBytes: f.discarded, Evictions: f.evictions, Files: f.files, Directories: f.dirs}
}
func (f *Filesystem) newNode(ctx context.Context, parent *node, name string, mode uint32) *fs.Inode {
	n := &node{owner: f, ino: f.nextIno, mode: mode, nlink: 1, mtime: time.Now(), ctime: time.Now(), parent: parent, name: name}
	f.nextIno++
	if mode&syscall.S_IFMT == syscall.S_IFDIR {
		n.children = make(map[string]*node)
		n.nlink = 2
		f.dirs++
	} else {
		f.files++
	}
	return parent.NewInode(ctx, n, fs.StableAttr{Mode: mode & syscall.S_IFMT, Ino: n.ino})
}
func (n *node) child(name string) *node { return n.children[name] }
func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	c := n.child(name)
	if c == nil {
		return nil, syscall.ENOENT
	}
	fillEntry(c, out)
	return c.EmbeddedInode(), 0
}
func (n *node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	names := make([]string, 0, len(n.children))
	for name := range n.children {
		names = append(names, name)
	}
	sort.Strings(names)
	entries := make([]fuse.DirEntry, 0, len(names))
	for _, name := range names {
		c := n.children[name]
		entries = append(entries, fuse.DirEntry{Name: name, Ino: c.ino, Mode: c.mode & syscall.S_IFMT})
	}
	return fs.NewListDirStream(entries), 0
}
func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	if n.mode&syscall.S_IFMT != syscall.S_IFDIR {
		return nil, syscall.ENOTDIR
	}
	if n.children[name] != nil {
		return nil, syscall.EEXIST
	}
	ino := f.newNode(ctx, n, name, syscall.S_IFDIR|(mode&07777))
	c := ino.Operations().(*node)
	n.children[name] = c
	n.nlink++
	n.touch()
	fillEntry(c, out)
	return ino, 0
}
func (n *node) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	if n.mode&syscall.S_IFMT != syscall.S_IFDIR {
		return nil, nil, 0, syscall.ENOTDIR
	}
	if n.children[name] != nil {
		return nil, nil, 0, syscall.EEXIST
	}
	ino := f.newNode(ctx, n, name, syscall.S_IFREG|(mode&07777))
	c := ino.Operations().(*node)
	n.children[name] = c
	n.touch()
	fillEntry(c, out)
	c.openCount++
	return ino, &fileHandle{node: c}, fuse.FOPEN_DIRECT_IO, 0
}
func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	c := n.children[name]
	if c == nil {
		return syscall.ENOENT
	}
	if c.mode&syscall.S_IFMT == syscall.S_IFDIR {
		return syscall.EISDIR
	}
	delete(n.children, name)
	c.nlink = 0
	c.unlinked = true
	if c.openCount == 0 {
		c.dropBlocks()
	}
	f.files--
	n.touch()
	return 0
}
func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	c := n.children[name]
	if c == nil {
		return syscall.ENOENT
	}
	if c.mode&syscall.S_IFMT != syscall.S_IFDIR {
		return syscall.ENOTDIR
	}
	if len(c.children) > 0 {
		return syscall.ENOTEMPTY
	}
	delete(n.children, name)
	f.dirs--
	n.nlink--
	n.touch()
	return 0
}
func (n *node) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	dst, ok := newParent.(*node)
	if !ok {
		return syscall.EXDEV
	}
	c := n.children[name]
	if c == nil {
		return syscall.ENOENT
	}
	if flags != 0 {
		return syscall.EINVAL
	}
	if dst.children[newName] != nil {
		return syscall.EEXIST
	}
	delete(n.children, name)
	dst.children[newName] = c
	c.parent = dst
	c.name = newName
	n.touch()
	dst.touch()
	return 0
}
func (n *node) Getattr(ctx context.Context, fh fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	out.Attr.Ino = n.ino
	out.Attr.Mode = n.mode
	out.Attr.Uid = uint32(os.Getuid())
	out.Attr.Gid = uint32(os.Getgid())
	out.Attr.Size = n.size
	out.Attr.Nlink = n.nlink
	out.Attr.Blocks = (f.retainedByInode[n.ino] + 511) / 512
	out.Attr.Mtime = uint64(n.mtime.Unix())
	out.Attr.Mtimensec = uint32(n.mtime.Nanosecond())
	out.Attr.Ctime = uint64(n.ctime.Unix())
	out.Attr.Ctimensec = uint32(n.ctime.Nanosecond())
	out.Attr.Blksize = blockSize
	return 0
}
func (n *node) Setattr(ctx context.Context, fh fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	if size, ok := in.GetSize(); ok {
		if size > f.cfg.LogicalBytes {
			return syscall.ENOSPC
		}
		n.resize(size)
	}
	if mode, ok := in.GetMode(); ok {
		n.mode = (n.mode & syscall.S_IFMT) | (mode & 07777)
	}
	n.touch()
	out.Attr.Ino = n.ino
	out.Attr.Mode = n.mode
	out.Attr.Uid = uint32(os.Getuid())
	out.Attr.Gid = uint32(os.Getgid())
	out.Attr.Size = n.size
	out.Attr.Nlink = n.nlink
	out.Attr.Blocks = (f.retainedByInode[n.ino] + 511) / 512
	out.Attr.Mtime = uint64(n.mtime.Unix())
	out.Attr.Mtimensec = uint32(n.mtime.Nanosecond())
	return 0
}
func (n *node) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	f := n.owner
	out.Blocks = f.cfg.LogicalBytes / 4096
	out.Bfree = out.Blocks
	out.Bavail = out.Blocks
	out.Bsize = 4096
	out.Frsize = 4096
	out.NameLen = 255
	out.Files = 1 << 40
	out.Ffree = 1 << 40
	return 0
}
func (n *node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	n.openCount++
	return &fileHandle{node: n}, fuse.FOPEN_DIRECT_IO, 0
}
func (n *node) Release(ctx context.Context, fh fs.FileHandle) syscall.Errno {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	handle, ok := fh.(*fileHandle)
	if !ok || handle.node != n || n.openCount == 0 {
		return syscall.EBADF
	}
	n.openCount--
	if n.unlinked && n.openCount == 0 {
		n.dropBlocks()
	}
	return 0
}
func (n *node) Fsync(ctx context.Context, fh fs.FileHandle, flags uint32) syscall.Errno { return 0 }
func (n *node) Flush(ctx context.Context, fh fs.FileHandle) syscall.Errno               { return 0 }
func (n *node) Allocate(ctx context.Context, fh fs.FileHandle, off, size uint64, mode uint32) syscall.Errno {
	if off > n.owner.cfg.LogicalBytes || size > n.owner.cfg.LogicalBytes-off {
		return syscall.ENOSPC
	}
	return 0
}

func (n *node) Read(ctx context.Context, fh fs.FileHandle, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	if off < 0 {
		return nil, syscall.EINVAL
	}
	if uint64(off) >= n.size {
		return fuse.ReadResultData(nil), 0
	}
	length := len(dest)
	if uint64(off)+uint64(length) > n.size {
		length = int(n.size - uint64(off))
	}
	clear(dest[:length])
	pos := uint64(off)
	end := pos + uint64(length)
	for pos < end {
		idx := pos / blockSize
		start := pos % blockSize
		take := uint64(blockSize) - start
		if pos+take > end {
			take = end - pos
		}
		if el := f.blocks[blockKey{n.ino, idx}]; el != nil {
			b := el.Value.(*cachedBlock)
			copy(dest[pos-uint64(off):pos-uint64(off)+take], b.data[start:start+take])
			f.lru.MoveToFront(el)
		}
		pos += take
	}
	if prefix := f.preservedPrefixes[n.ino]; len(prefix) > 0 && uint64(off) < uint64(len(prefix)) {
		prefixEnd := min(end, uint64(len(prefix)))
		copy(dest[:prefixEnd-uint64(off)], prefix[uint64(off):prefixEnd])
	}
	f.read += uint64(length)
	return fuse.ReadResultData(dest[:length]), 0
}
func (n *node) Write(ctx context.Context, fh fs.FileHandle, data []byte, off int64) (uint32, syscall.Errno) {
	f := n.owner
	f.mu.Lock()
	defer f.mu.Unlock()
	if off < 0 {
		return 0, syscall.EINVAL
	}
	end := uint64(off) + uint64(len(data))
	if end > f.cfg.LogicalBytes {
		return 0, syscall.ENOSPC
	}
	if prefixSize := f.cfg.PreservePrefixBytes; len(data) > 0 && prefixSize > 0 && uint64(off) < prefixSize {
		prefix := f.preservedPrefixes[n.ino]
		if prefix == nil {
			prefixLength := min(prefixSize, n.size)
			prefix = make([]byte, prefixSize)
			if prefixLength > 0 {
				if el := f.blocks[blockKey{inode: n.ino, index: 0}]; el != nil {
					copy(prefix[:prefixLength], el.Value.(*cachedBlock).data[:prefixLength])
				}
			}
		}
		prefixEnd := min(end, prefixSize)
		copy(prefix[uint64(off):prefixEnd], data[:prefixEnd-uint64(off)])
		f.preservedPrefixes[n.ino] = prefix
	}
	pos := uint64(off)
	for pos < end {
		idx := pos / blockSize
		start := pos % blockSize
		take := uint64(blockSize) - start
		if pos+take > end {
			take = end - pos
		}
		key := blockKey{n.ino, idx}
		el := f.blocks[key]
		if el == nil {
			b := &cachedBlock{key: key, data: make([]byte, blockSize)}
			el = f.lru.PushFront(b)
			f.blocks[key] = el
			f.retained += blockSize
			f.retainedByInode[n.ino] += blockSize
		} else {
			f.lru.MoveToFront(el)
		}
		b := el.Value.(*cachedBlock)
		copy(b.data[start:start+take], data[pos-uint64(off):pos-uint64(off)+take])
		pos += take
		f.evict()
	}
	if end > n.size {
		n.size = end
	}
	n.touch()
	f.written += uint64(len(data))
	return uint32(len(data)), 0
}
func (n *node) touch() { now := time.Now(); n.mtime = now; n.ctime = now }
func (n *node) resize(size uint64) {
	f := n.owner
	if size < n.size {
		last := (size + blockSize - 1) / blockSize
		for k, el := range f.blocks {
			if k.inode == n.ino && k.index >= last {
				blockBytes := uint64(len(el.Value.(*cachedBlock).data))
				f.retained -= blockBytes
				f.retainedByInode[n.ino] -= blockBytes
				f.discarded += blockBytes
				f.lru.Remove(el)
				delete(f.blocks, k)
			}
		}
		if size%blockSize != 0 {
			if el := f.blocks[blockKey{n.ino, size / blockSize}]; el != nil {
				b := el.Value.(*cachedBlock)
				clear(b.data[size%blockSize:])
				f.lru.MoveToFront(el)
			}
		}
	}
	if prefix := f.preservedPrefixes[n.ino]; len(prefix) > 0 && size < uint64(len(prefix)) {
		clear(prefix[size:])
	}
	n.size = size
}
func (n *node) dropBlocks() {
	f := n.owner
	for k, el := range f.blocks {
		if k.inode == n.ino {
			blockBytes := uint64(len(el.Value.(*cachedBlock).data))
			f.retained -= blockBytes
			f.retainedByInode[n.ino] -= blockBytes
			f.lru.Remove(el)
			delete(f.blocks, k)
		}
	}
	delete(f.preservedPrefixes, n.ino)
}
func (f *Filesystem) evict() {
	for f.retained > f.cfg.RetainedBytes {
		el := f.lru.Back()
		if el == nil {
			return
		}
		b := el.Value.(*cachedBlock)
		delete(f.blocks, b.key)
		f.lru.Remove(el)
		f.retained -= uint64(len(b.data))
		f.retainedByInode[b.key.inode] -= uint64(len(b.data))
		f.discarded += uint64(len(b.data))
		f.evictions++
	}
}
func fillEntry(n *node, out *fuse.EntryOut) {
	out.Ino = n.ino
	out.Mode = n.mode
	out.Uid = uint32(os.Getuid())
	out.Gid = uint32(os.Getgid())
	out.Size = n.size
	out.Nlink = n.nlink
	out.Blocks = (n.owner.retainedByInode[n.ino] + 511) / 512
	out.Blksize = blockSize
	out.Mtime = uint64(n.mtime.Unix())
	out.Mtimensec = uint32(n.mtime.Nanosecond())
	out.Ctime = uint64(n.ctime.Unix())
	out.Ctimensec = uint32(n.ctime.Nanosecond())
}
