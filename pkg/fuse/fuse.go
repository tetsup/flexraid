package fuse

import (
	"context"
	"fmt"
	"os"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/tetsup/flexraid/pkg/management"
	"github.com/tetsup/flexraid/pkg/orchestration"
	"github.com/tetsup/flexraid/pkg/shared"
)

// FileSystem is the go-fuse adapter for Orchestration. It deliberately keeps
// no namespace or file metadata cache of its own.
type FileSystem struct {
	layer  *management.Management
	rootID shared.ObjectID
	root   *node
}

// New constructs the FUSE node tree around an initialized Orchestration layer.
// rootID must identify its root Directory.
func New(layer *management.Management, rootID shared.ObjectID) (*FileSystem, error) {
	if layer == nil {
		return nil, fmt.Errorf("orchestration layer is nil")
	}
	var attributes orchestration.GetAttrResponse
	err := layer.RunForeground(context.Background(), func(operationContext context.Context) error {
		var getAttrErr error
		attributes, getAttrErr = layer.GetAttr(orchestration.GetAttrRequest{
			Context:  operationContext,
			ObjectID: rootID,
		})
		return getAttrErr
	})
	if err != nil {
		return nil, fmt.Errorf("get root attributes: %w", err)
	}
	if attributes.Attributes.Kind != orchestration.ObjectKindDirectory {
		return nil, fmt.Errorf("root object is not a directory")
	}
	filesystem := &FileSystem{layer: layer, rootID: rootID}
	filesystem.root = &node{layer: layer, objectID: rootID}
	return filesystem, nil
}

// Root returns the root node for fs.NewNodeFS.
func (filesystem *FileSystem) Root() fs.InodeEmbedder { return filesystem.root }

// Node is a namespace inode whose logical state is owned by Orchestration.
type node struct {
	fs.Inode
	layer    *management.Management
	objectID shared.ObjectID
}

var (
	_ fs.NodeLookuper   = (*node)(nil)
	_ fs.NodeGetattrer  = (*node)(nil)
	_ fs.NodeReaddirer  = (*node)(nil)
	_ fs.NodeOpener     = (*node)(nil)
	_ fs.NodeReader     = (*node)(nil)
	_ fs.NodeWriter     = (*node)(nil)
	_ fs.NodeFlusher    = (*node)(nil)
	_ fs.NodeFsyncer    = (*node)(nil)
	_ fs.NodeReleaser   = (*node)(nil)
	_ fs.NodeCreater    = (*node)(nil)
	_ fs.NodeMknoder    = (*node)(nil)
	_ fs.NodeMkdirer    = (*node)(nil)
	_ fs.NodeUnlinker   = (*node)(nil)
	_ fs.NodeRmdirer    = (*node)(nil)
	_ fs.NodeRenamer    = (*node)(nil)
	_ fs.NodeLinker     = (*node)(nil)
	_ fs.NodeSymlinker  = (*node)(nil)
	_ fs.NodeReadlinker = (*node)(nil)
	_ fs.NodeSetattrer  = (*node)(nil)
	_ fs.NodeStatfser   = (*node)(nil)
)

type createCallbackResult struct {
	inode  *fs.Inode
	handle fs.FileHandle
	flags  uint32
}

type foregroundRunner interface {
	RunForeground(context.Context, management.ForegroundOperation) error
}

// [ExecutionSchedulerContract]
func withForeground[T any](layer foregroundRunner, ctx context.Context, run func(context.Context) (T, syscall.Errno)) (T, syscall.Errno) {
	var result T
	err := layer.RunForeground(ctx, func(operationContext context.Context) error {
		var errno syscall.Errno
		result, errno = run(operationContext)
		if errno != 0 {
			return errno
		}
		return nil
	})
	if err != nil {
		var zero T
		return zero, toErrno(err)
	}
	return result, 0
}

func (n *node) Lookup(ctx context.Context, name string, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return withForeground(n.layer, ctx, func(operationContext context.Context) (*fs.Inode, syscall.Errno) {
		return n.lookup(operationContext, name, out)
	})
}

func (n *node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	return withForeground(n.layer, ctx, n.readdir)
}

func (n *node) Create(ctx context.Context, name string, flags, mode uint32, out *gofuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	if flags&uint32(syscall.O_ACCMODE) == uint32(syscall.O_ACCMODE) {
		return nil, nil, 0, syscall.EINVAL
	}
	result, errno := withForeground(n.layer, ctx, func(operationContext context.Context) (createCallbackResult, syscall.Errno) {
		inode, handle, openFlags, callbackErrno := n.create(operationContext, name, flags, mode, out)
		return createCallbackResult{inode: inode, handle: handle, flags: openFlags}, callbackErrno
	})
	return result.inode, result.handle, result.flags, errno
}

func (n *node) Mknod(ctx context.Context, name string, mode, umask uint32, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	fileType := mode & syscall.S_IFMT
	if fileType == 0 {
		return nil, syscall.EINVAL
	}
	if fileType != syscall.S_IFREG {
		return nil, syscall.EOPNOTSUPP
	}
	return withForeground(n.layer, ctx, func(operationContext context.Context) (*fs.Inode, syscall.Errno) {
		return n.mknod(operationContext, name, mode, umask, out)
	})
}

func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return withForeground(n.layer, ctx, func(operationContext context.Context) (*fs.Inode, syscall.Errno) {
		return n.mkdir(operationContext, name, mode, out)
	})
}

func (n *node) Link(ctx context.Context, existing fs.InodeEmbedder, name string, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if existing == nil || existing.EmbeddedInode() == nil {
		return nil, syscall.EXDEV
	}
	return withForeground(n.layer, ctx, func(operationContext context.Context) (*fs.Inode, syscall.Errno) {
		return n.link(operationContext, existing, name, out)
	})
}

func (n *node) Symlink(ctx context.Context, target, name string, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return withForeground(n.layer, ctx, func(operationContext context.Context) (*fs.Inode, syscall.Errno) {
		return n.symlink(operationContext, target, name, out)
	})
}

func (n *node) Setattr(ctx context.Context, fh fs.FileHandle, in *gofuse.SetAttrIn, out *gofuse.AttrOut) syscall.Errno {
	if in == nil {
		return syscall.EINVAL
	}
	_, errno := withForeground(n.layer, ctx, func(operationContext context.Context) (struct{}, syscall.Errno) {
		return struct{}{}, n.setattr(operationContext, fh, in, out)
	})
	return errno
}

func (n *node) lookup(ctx context.Context, name string, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	defer traceFUSECallback("Lookup", "parent_id", n.objectID.String(), "name", name)()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, errno
	}
	result, err := n.layer.Lookup(orchestration.LookupRequest{Context: ctx, ParentID: n.objectID, Name: name})
	if err != nil {
		return nil, toErrno(err)
	}
	attributes, err := n.layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: result.ObjectID})
	if err != nil {
		return nil, toErrno(err)
	}
	fillEntry(out, attributes.Attributes)
	child := &node{layer: n.layer, objectID: attributes.Attributes.ObjectID}
	return n.NewInode(ctx, child, stableAttr(attributes.Attributes)), 0
}

func (n *node) Getattr(ctx context.Context, _ fs.FileHandle, out *gofuse.AttrOut) syscall.Errno {
	defer traceFUSECallback("Getattr", "object_id", n.objectID.String())()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return errno
	}
	attributes, err := n.layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: n.objectID})
	if err != nil {
		return toErrno(err)
	}
	fillAttr(&out.Attr, attributes.Attributes)
	return 0
}

func (n *node) readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	defer traceFUSECallback("Readdir", "object_id", n.objectID.String())()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, errno
	}
	result, err := n.layer.ReadDir(orchestration.ReadDirRequest{Context: ctx, ObjectID: n.objectID})
	if err != nil {
		return nil, toErrno(err)
	}
	entries := make([]gofuse.DirEntry, 0, len(result.Entries))
	for _, entry := range result.Entries {
		attributes, attrErr := n.layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: entry.ObjectID})
		if attrErr != nil {
			return nil, toErrno(attrErr)
		}
		entries = append(entries, gofuse.DirEntry{
			Name: entry.Name, Ino: inodeNumber(attributes.Attributes.ObjectID),
			Mode: objectMode(attributes.Attributes) & syscall.S_IFMT,
		})
	}
	return fs.NewListDirStream(entries), 0
}

func (n *node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	defer traceFUSECallback("Open", "object_id", n.objectID.String(), "flags", flags)()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, 0, errno
	}
	result, err := n.layer.Open(orchestration.OpenRequest{Context: ctx, ObjectID: n.objectID, Flags: flags})
	if err != nil {
		return nil, 0, toErrno(err)
	}
	return &fileHandle{layer: n.layer, objectID: n.objectID, handle: result.Handle}, 0, 0
}

func (n *node) Read(ctx context.Context, fh fs.FileHandle, dest []byte, offset int64) (gofuse.ReadResult, syscall.Errno) {
	defer traceFUSECallback("Read", "object_id", n.objectID.String(), "offset", offset, "size", len(dest))()
	handle, ok := fh.(*fileHandle)
	if !ok || handle == nil || handle.layer != n.layer || offset < 0 {
		return nil, syscall.EBADF
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, errno
	}
	result, err := n.layer.Read(orchestration.ReadRequest{
		Context: ctx, Handle: handle.handle, ObjectID: n.objectID,
		Offset: uint64(offset), Size: uint32(len(dest)),
	})
	if err != nil {
		return nil, toErrno(err)
	}
	return gofuse.ReadResultData(result.Data), 0
}

func (n *node) Write(ctx context.Context, fh fs.FileHandle, data []byte, offset int64) (uint32, syscall.Errno) {
	defer traceFUSECallback("Write", "object_id", n.objectID.String(), "offset", offset, "size", len(data))()
	handle, ok := fh.(*fileHandle)
	if !ok || handle == nil || handle.layer != n.layer || offset < 0 {
		return 0, syscall.EBADF
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return 0, errno
	}
	result, err := n.layer.Write(orchestration.WriteRequest{
		Context: ctx, Handle: handle.handle, ObjectID: n.objectID,
		Offset: uint64(offset), Data: data,
	})
	if err != nil {
		return 0, toErrno(err)
	}
	return result.Written, 0
}

func (n *node) Flush(ctx context.Context, fh fs.FileHandle) syscall.Errno {
	defer traceFUSECallback("Flush", "object_id", n.objectID.String())()
	handle, ok := fh.(*fileHandle)
	if !ok || handle == nil {
		return syscall.EBADF
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return errno
	}
	// FUSE Flush is the close(2) path for dirty cache publication. The kernel
	// ignores Release errors, so an interrupted Flush could otherwise abandon
	// the only remaining opportunity to commit pending writes before the handle
	// is forgotten. Keep Foreground admission, but detach request cancellation.
	if ctx != nil {
		ctx = context.WithoutCancel(ctx)
	}
	_, errno := withForeground(n.layer, ctx, func(operationContext context.Context) (struct{}, syscall.Errno) {
		_, err := n.layer.Flush(orchestration.FlushRequest{Context: operationContext, Handle: handle.handle})
		return struct{}{}, toErrno(err)
	})
	return errno
}

func (n *node) Fsync(ctx context.Context, fh fs.FileHandle, _ uint32) syscall.Errno {
	defer traceFUSECallback("Fsync", "object_id", n.objectID.String())()
	handle, ok := fh.(*fileHandle)
	if !ok || handle == nil {
		return syscall.EBADF
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return errno
	}
	_, err := n.layer.Fsync(orchestration.FsyncRequest{Context: ctx, Handle: handle.handle})
	return toErrno(err)
}

func (n *node) Release(ctx context.Context, fh fs.FileHandle) syscall.Errno {
	defer traceFUSECallback("Release", "object_id", n.objectID.String())()
	handle, ok := fh.(*fileHandle)
	if !ok || handle == nil {
		return syscall.EBADF
	}
	_, err := n.layer.Release(orchestration.ReleaseRequest{Context: ctx, Handle: handle.handle})
	return toErrno(err)
}

func (n *node) create(ctx context.Context, name string, flags, mode uint32, out *gofuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	defer traceFUSECallback("Create", "parent_id", n.objectID.String(), "name", name, "mode", mode, "flags", flags)()
	if flags&uint32(syscall.O_ACCMODE) == uint32(syscall.O_ACCMODE) {
		return nil, nil, 0, syscall.EINVAL
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, nil, 0, errno
	}
	credentials := caller(ctx)
	result, err := n.layer.Create(orchestration.CreateRequest{
		Context: ctx, ParentID: n.objectID, Name: name,
		Mode: mode, UID: credentials.Uid, GID: credentials.Gid,
	})
	if err != nil {
		return nil, nil, 0, toErrno(err)
	}
	attributes, err := n.layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: result.ObjectID})
	if err != nil {
		_, _ = n.layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: n.objectID, Name: name})
		return nil, nil, 0, toErrno(err)
	}
	child := &node{layer: n.layer, objectID: result.ObjectID}
	inode := n.NewInode(ctx, child, stableAttr(attributes.Attributes))
	fillEntry(out, attributes.Attributes)
	opened, err := n.layer.Open(orchestration.OpenRequest{Context: ctx, ObjectID: result.ObjectID, Flags: flags})
	if err != nil {
		_, _ = n.layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: n.objectID, Name: name})
		return nil, nil, 0, toErrno(err)
	}
	return inode, &fileHandle{layer: n.layer, objectID: result.ObjectID, handle: opened.Handle}, 0, 0
}

// Mknod creates regular files through the same Orchestration path as Create.
// Special files are intentionally unsupported by the initial FlexRAID format.
func (n *node) mknod(ctx context.Context, name string, mode, _ uint32, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	defer traceFUSECallback("Mknod", "parent_id", n.objectID.String(), "name", name, "mode", mode)()
	fileType := mode & syscall.S_IFMT
	if fileType == 0 {
		return nil, syscall.EINVAL
	}
	if fileType != syscall.S_IFREG {
		return nil, syscall.EOPNOTSUPP
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, errno
	}

	credentials := caller(ctx)
	result, err := n.layer.Create(orchestration.CreateRequest{
		Context: ctx, ParentID: n.objectID, Name: name,
		Mode: mode & 07777, UID: credentials.Uid, GID: credentials.Gid,
	})
	if err != nil {
		return nil, toErrno(err)
	}
	attributes, err := n.layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: result.ObjectID})
	if err != nil {
		_, _ = n.layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: n.objectID, Name: name})
		return nil, toErrno(err)
	}
	child := &node{layer: n.layer, objectID: result.ObjectID}
	inode := n.NewInode(ctx, child, stableAttr(attributes.Attributes))
	fillEntry(out, attributes.Attributes)
	return inode, 0
}

func (n *node) mkdir(ctx context.Context, name string, mode uint32, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	defer traceFUSECallback("Mkdir", "parent_id", n.objectID.String(), "name", name, "mode", mode)()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, errno
	}
	credentials := caller(ctx)
	result, err := n.layer.Mkdir(orchestration.MkdirRequest{
		Context: ctx, ParentID: n.objectID, Name: name,
		Mode: mode, UID: credentials.Uid, GID: credentials.Gid,
	})
	if err != nil {
		return nil, toErrno(err)
	}
	attributes, err := n.layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: result.ObjectID})
	if err != nil {
		return nil, toErrno(err)
	}
	child := &node{layer: n.layer, objectID: result.ObjectID}
	inode := n.NewInode(ctx, child, stableAttr(attributes.Attributes))
	fillEntry(out, attributes.Attributes)
	return inode, 0
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	defer traceFUSECallback("Unlink", "parent_id", n.objectID.String(), "name", name)()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return errno
	}
	_, err := n.layer.Unlink(orchestration.UnlinkRequest{Context: ctx, ParentID: n.objectID, Name: name})
	return toErrno(err)
}

func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	defer traceFUSECallback("Rmdir", "parent_id", n.objectID.String(), "name", name)()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return errno
	}
	_, err := n.layer.Rmdir(orchestration.RmdirRequest{Context: ctx, ParentID: n.objectID, Name: name})
	return toErrno(err)
}

func (n *node) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	defer traceFUSECallback("Rename", "parent_id", n.objectID.String(), "name", name, "new_name", newName, "flags", flags)()
	if flags != 0 {
		return syscall.EINVAL
	}
	if newParent == nil || newParent.EmbeddedInode() == nil {
		return syscall.EXDEV
	}
	destination, ok := newParent.EmbeddedInode().Operations().(*node)
	if !ok || destination.layer != n.layer {
		return syscall.EXDEV
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return errno
	}
	_, err := n.layer.Rename(orchestration.RenameRequest{
		Context: ctx, SourceParentID: n.objectID, SourceName: name,
		DestinationParentID: destination.objectID, DestinationName: newName,
	})
	return toErrno(err)
}

func (n *node) link(ctx context.Context, existing fs.InodeEmbedder, name string, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	defer traceFUSECallback("Link", "parent_id", n.objectID.String(), "name", name)()
	if existing == nil || existing.EmbeddedInode() == nil {
		return nil, syscall.EXDEV
	}
	source, ok := existing.EmbeddedInode().Operations().(*node)
	if !ok || source.layer != n.layer {
		return nil, syscall.EXDEV
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, errno
	}
	result, err := n.layer.Link(orchestration.LinkRequest{Context: ctx, SourceID: source.objectID, ParentID: n.objectID, Name: name})
	if err != nil {
		return nil, toErrno(err)
	}
	attributes, err := n.layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: result.ObjectID})
	if err != nil {
		return nil, toErrno(err)
	}
	child := &node{layer: n.layer, objectID: attributes.Attributes.ObjectID}
	inode := n.NewInode(ctx, child, stableAttr(attributes.Attributes))
	fillEntry(out, attributes.Attributes)
	return inode, 0
}

func (n *node) symlink(ctx context.Context, target, name string, out *gofuse.EntryOut) (*fs.Inode, syscall.Errno) {
	defer traceFUSECallback("Symlink", "parent_id", n.objectID.String(), "name", name, "target_len", len(target))()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, errno
	}
	credentials := caller(ctx)
	result, err := n.layer.Symlink(orchestration.SymlinkRequest{
		Context: ctx, ParentID: n.objectID, Name: name, Target: target,
		UID: credentials.Uid, GID: credentials.Gid,
	})
	if err != nil {
		return nil, toErrno(err)
	}
	attributes, err := n.layer.GetAttr(orchestration.GetAttrRequest{Context: ctx, ObjectID: result.ObjectID})
	if err != nil {
		return nil, toErrno(err)
	}
	child := &node{layer: n.layer, objectID: result.ObjectID}
	inode := n.NewInode(ctx, child, stableAttr(attributes.Attributes))
	fillEntry(out, attributes.Attributes)
	return inode, 0
}

func (n *node) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	defer traceFUSECallback("Readlink", "object_id", n.objectID.String())()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return nil, errno
	}
	result, err := n.layer.ReadLink(orchestration.ReadLinkRequest{Context: ctx, ObjectID: n.objectID})
	if err != nil {
		return nil, toErrno(err)
	}
	return []byte(result.Target), 0
}

func (n *node) setattr(ctx context.Context, fh fs.FileHandle, in *gofuse.SetAttrIn, out *gofuse.AttrOut) syscall.Errno {
	var valid uint32
	if in != nil {
		valid = in.Valid
	}
	defer traceFUSECallback("Setattr", "object_id", n.objectID.String(), "valid", valid)()
	if in == nil {
		return syscall.EINVAL
	}
	request := orchestration.SetAttrRequest{Context: ctx, ObjectID: n.objectID}
	if fh != nil {
		handle, ok := fh.(*fileHandle)
		if !ok || handle == nil || handle.layer != n.layer {
			return syscall.EBADF
		}
		request.Handle = handle.handle
	}
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return errno
	}
	if mode, ok := in.GetMode(); ok {
		request.Mode = &mode
	}
	if uid, ok := in.GetUID(); ok {
		request.UID = &uid
	}
	if gid, ok := in.GetGID(); ok {
		request.GID = &gid
	}
	if size, ok := in.GetSize(); ok {
		request.Size = &size
	}
	if atime, ok := in.GetATime(); ok {
		if in.Valid&gofuse.FATTR_ATIME_NOW != 0 {
			request.AtimeNow = true
		} else {
			request.Atime = &atime
		}
	}
	if mtime, ok := in.GetMTime(); ok {
		if in.Valid&gofuse.FATTR_MTIME_NOW != 0 {
			request.MtimeNow = true
		} else {
			request.Mtime = &mtime
		}
	}
	if _, err := n.layer.SetAttr(request); err != nil {
		return toErrno(err)
	}
	return n.Getattr(ctx, fh, out)
}

func (n *node) Statfs(ctx context.Context, out *gofuse.StatfsOut) syscall.Errno {
	defer traceFUSECallback("Statfs")()
	if errno := n.layer.LifecycleErrno(); errno != 0 {
		return errno
	}
	result, err := n.layer.StatFs(orchestration.StatFsRequest{Context: ctx})
	if err != nil {
		return toErrno(err)
	}
	out.Blocks, out.Bfree, out.Bavail = result.Blocks, result.Bfree, result.Bavail
	out.Bsize, out.Frsize = uint32(result.Bsize), uint32(result.Frsize)
	out.Files, out.Ffree = result.Files, result.Ffree
	out.NameLen = result.NameLen
	return 0
}

type fileHandle struct {
	layer    *management.Management
	objectID shared.ObjectID
	handle   *orchestration.FileHandle
}

func objectMode(attributes orchestration.ObjectAttributes) uint32 {
	var fileType uint32
	switch attributes.Kind {
	case orchestration.ObjectKindDirectory:
		fileType = syscall.S_IFDIR
	case orchestration.ObjectKindSymlink:
		fileType = syscall.S_IFLNK
	case orchestration.ObjectKindFile:
		fileType = syscall.S_IFREG
	}
	return fileType | (attributes.Mode & 07777)
}

func stableAttr(attributes orchestration.ObjectAttributes) fs.StableAttr {
	return fs.StableAttr{Mode: objectMode(attributes) & syscall.S_IFMT, Ino: inodeNumber(attributes.ObjectID)}
}

func inodeNumber(id shared.ObjectID) uint64 {
	value := uint64(id[0])<<56 | uint64(id[1])<<48 | uint64(id[2])<<40 | uint64(id[3])<<32 |
		uint64(id[4])<<24 | uint64(id[5])<<16 | uint64(id[6])<<8 | uint64(id[7])
	if value == 0 {
		return 1
	}
	return value
}

func fillEntry(out *gofuse.EntryOut, attributes orchestration.ObjectAttributes) {
	fillAttr(&out.Attr, attributes)
}

func fillAttr(out *gofuse.Attr, attributes orchestration.ObjectAttributes) {
	out.Ino = inodeNumber(attributes.ObjectID)
	out.Mode = objectMode(attributes)
	out.Nlink = attributes.Nlink
	out.Size = attributes.Size
	out.Owner = gofuse.Owner{Uid: attributes.UID, Gid: attributes.GID}
	out.Atime = uint64(attributes.Atime.Unix())
	out.Atimensec = uint32(attributes.Atime.Nanosecond())
	out.Mtime = uint64(attributes.Mtime.Unix())
	out.Mtimensec = uint32(attributes.Mtime.Nanosecond())
	out.Ctime = uint64(attributes.Ctime.Unix())
	out.Ctimensec = uint32(attributes.Ctime.Nanosecond())
	out.Blksize = 4096
	out.Blocks = (attributes.Size + 511) / 512
}

func caller(ctx context.Context) gofuse.Owner {
	if c, ok := gofuse.FromContext(ctx); ok && c != nil {
		return c.Owner
	}
	return gofuse.Owner{Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())}
}

// MountOptions returns conservative go-fuse defaults for FlexRAID. Advisory
// locks are intentionally not enabled until their callback contract is ready.
func MountOptions() *fs.Options {
	return &fs.Options{
		NullPermissions: true,
		MountOptions:    gofuse.MountOptions{AllowOther: true, Options: []string{"default_permissions"}},
	}
}

// rawFSWithoutSubtype keeps go-fuse's generated "rawBridge" name from
// becoming a Linux FUSE subtype. A plain "fuse" filesystem type is required
// by tools such as xfstests, which validate the type reported by df -T.
type rawFSWithoutSubtype struct {
	gofuse.RawFileSystem
}

func (rawFSWithoutSubtype) String() string { return "" }

// Mount mounts the adapter and returns the go-fuse server.
func (filesystem *FileSystem) Mount(mountpoint string, options *fs.Options) (*gofuse.Server, error) {
	if options == nil {
		options = MountOptions()
	}

	rawFS := fs.NewNodeFS(filesystem.root, options)
	server, err := gofuse.NewServer(rawFSWithoutSubtype{RawFileSystem: rawFS}, mountpoint, &options.MountOptions)
	if err != nil {
		return nil, err
	}
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		_ = server.Unmount()
		return nil, err
	}
	return server, nil
}

// ParseObjectID is a small convenience for command-line mount setup.
func ParseObjectID(value string) (shared.ObjectID, error) { return shared.ParseObjectID(value) }
