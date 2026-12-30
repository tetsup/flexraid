package orchestration

import (
	"context"
	"fmt"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type AccessMode uint8

const (
	AccessModeReadOnly AccessMode = iota
	AccessModeWriteOnly
	AccessModeReadWrite
)

type SyncMode uint8

const (
	SyncModeNone SyncMode = iota
	SyncModeData
	SyncModeFull
)

// FileHandle represents one independent open-file description.
// Its concrete state is owned by Orchestration, never by the FUSE adapter.
type FileHandle struct {
	mu          sync.RWMutex
	runtimeFile *runtimeFile
	closed      bool
	directory   bool
	accessMode  AccessMode
	append      bool
	syncMode    SyncMode

	activeStripeID    uint64
	hasActiveStripeID bool
}

type OpenRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
	Flags    uint32
}

type OpenResponse struct {
	Handle *FileHandle
}

func (layer *Orchestration) Open(request OpenRequest) (response OpenResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Open", started, err) }()
	group, lockErr := layer.lockFileObjects(request.ObjectID, objectLockShared)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	return layer.openLocked(request)
}

func (layer *Orchestration) openLocked(request OpenRequest) (response OpenResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if layer.logger != nil {
			layer.logger.Debug("Orchestration Open completed",
				"object_id", request.ObjectID.String(),
				"flags", request.Flags,
				"success", response.Handle != nil,
				"duration", time.Since(started),
				"error", err)
		}
	}()

	if err = ctx.Err(); err != nil {
		return response, err
	}
	object := layer.getObject(request.ObjectID)
	exists := object != nil
	if !exists || object.header.Deleted {
		return response, os.ErrNotExist
	}
	accessBits := request.Flags & uint32(syscall.O_ACCMODE)
	if accessBits == uint32(syscall.O_ACCMODE) {
		return response, syscall.EINVAL
	}
	if object.header.Kind == objectKindDirectory {
		if accessBits != uint32(syscall.O_RDONLY) ||
			request.Flags&uint32(syscall.O_TRUNC|syscall.O_APPEND) != 0 {
			return response, syscall.EISDIR
		}
		return OpenResponse{Handle: &FileHandle{directory: true}}, nil
	}
	if object.header.Kind != objectKindFile && object.header.Kind != objectKindHardLink {
		return response, syscall.EINVAL
	}
	if object.file == nil {
		return response, fmt.Errorf("file backing is unavailable: %w", os.ErrNotExist)
	}

	var accessMode AccessMode
	switch request.Flags & uint32(syscall.O_ACCMODE) {
	case syscall.O_RDONLY:
		accessMode = AccessModeReadOnly
	case syscall.O_WRONLY:
		accessMode = AccessModeWriteOnly
	case syscall.O_RDWR:
		accessMode = AccessModeReadWrite
	default:
		return response, fmt.Errorf("invalid open access mode: %w", os.ErrInvalid)
	}

	syncMode := SyncModeNone
	if request.Flags&uint32(syscall.O_SYNC) != 0 {
		syncMode = SyncModeFull
	} else if request.Flags&uint32(syscall.O_DSYNC) == uint32(syscall.O_DSYNC) {
		syncMode = SyncModeData
	}

	handle := &FileHandle{
		runtimeFile: object.file,
		accessMode:  accessMode,
		append:      request.Flags&uint32(syscall.O_APPEND) != 0,
		syncMode:    syncMode,
	}
	object.file.mu.Lock()
	object.file.openCount++
	openCount := object.file.openCount
	fileHeader := object.file.header
	object.file.mu.Unlock()
	layer.enqueueNamespaceOpenCount(fileHeader, openCount)
	return OpenResponse{Handle: handle}, nil
}

type ReleaseRequest struct {
	Context context.Context
	Handle  *FileHandle
}

type ReleaseResponse struct{}

func (layer *Orchestration) Release(request ReleaseRequest) (response ReleaseResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Release", started, err) }()
	return layer.releaseLocked(request)
}

func (layer *Orchestration) releaseLocked(request ReleaseRequest) (response ReleaseResponse, err error) {
	started := time.Now()
	if request.Handle == nil {
		return response, os.ErrInvalid
	}

	handle := request.Handle
	handle.mu.Lock()
	if handle.closed {
		handle.mu.Unlock()
		return response, nil
	}
	if handle.directory {
		handle.closed = true
		handle.mu.Unlock()
		return response, nil
	}
	file := handle.runtimeFile
	if file == nil {
		handle.mu.Unlock()
		return response, os.ErrInvalid
	}
	handle.closed = true
	handle.hasActiveStripeID = false
	handle.mu.Unlock()

	// Most Releases only update the open-handle count. They do not need an
	// Object lock and must not serialize with unrelated operations on the File.
	file.mu.Lock()
	needsDeletionLock := file.openCount == 1 && file.header.Deleted
	if !needsDeletionLock {
		if file.openCount > 0 {
			file.openCount--
		}
		openCount := file.openCount
		header := file.header
		file.mu.Unlock()
		layer.enqueueNamespaceOpenCount(header, openCount)
		layer.dispatchPendingRuntimeMetricsEvents()
	} else {
		// Never wait for an Object lock while holding runtimeFile.mu. Recheck
		// the last-handle condition after acquiring the Object lock because
		// handle bookkeeping may have changed while this Release was waiting.
		file.mu.Unlock()
		group, lockErr := layer.lockObjects(objectLockMemberRequest{id: file.objectID, mode: objectLockExclusive})
		if lockErr != nil {
			return response, lockErr
		}
		defer group.Unlock()
		file.mu.Lock()
		if file.openCount > 0 {
			file.openCount--
		}
		openCount := file.openCount
		header := file.header
		shouldEnqueue := file.openCount == 0 && file.header.Deleted
		if shouldEnqueue {
			layer.enqueueDeletion(file.objectID)
		}
		file.mu.Unlock()
		layer.enqueueNamespaceOpenCount(header, openCount)
	}

	if layer.logger != nil {
		layer.logger.Debug("Orchestration Release completed", "duration", time.Since(started))
	}
	return response, nil
}
