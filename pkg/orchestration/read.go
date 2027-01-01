package orchestration

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
)

type ReadRequest struct {
	Context              context.Context
	Handle               *FileHandle
	ObjectID             shared.ObjectID
	Offset               uint64
	Size                 uint32
	DenyDistributionRead func() bool
}

type ReadResponse struct {
	Data []byte
}

// Read returns a byte range from a regular file or hard link.
// Header bytes are hidden from callers; Offset is relative to file content.
// A valid handle from Open is mandatory.
func (layer *Orchestration) Read(request ReadRequest) (response ReadResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Read", started, err) }()
	group, lockErr := layer.lockFileObjects(request.ObjectID, objectLockShared)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	return layer.readLocked(request, group)
}

func (layer *Orchestration) readLocked(request ReadRequest, group *objectLockGroup) (response ReadResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if layer.logger != nil {
			layer.logger.Debug("Orchestration Read completed",
				"object_id", request.ObjectID.String(),
				"offset", request.Offset,
				"requested_bytes", request.Size,
				"read_bytes", len(response.Data),
				"duration", time.Since(started),
				"error", err)
		}
	}()

	if err = ctx.Err(); err != nil {
		return response, err
	}
	if request.Handle == nil {
		return response, os.ErrInvalid
	}
	handle := request.Handle
	handle.mu.RLock()
	defer handle.mu.RUnlock()
	if handle.closed || handle.runtimeFile == nil {
		return response, os.ErrInvalid
	}
	if handle.accessMode == AccessModeWriteOnly {
		return response, os.ErrPermission
	}

	object := layer.getObject(request.ObjectID)
	exists := object != nil
	if !exists {
		return response, os.ErrNotExist
	}
	if object.header.Kind != objectKindFile && object.header.Kind != objectKindHardLink {
		return response, fmt.Errorf("object %s is not a readable regular file: %w", request.ObjectID.String(), os.ErrInvalid)
	}
	if object.file == nil || object.file != handle.runtimeFile {
		return response, fmt.Errorf("handle does not refer to object %s: %w", request.ObjectID.String(), os.ErrInvalid)
	}
	file := handle.runtimeFile
	file.mu.RLock()
	defer file.mu.RUnlock()
	fileHeader := file.header
	fileSize := fileHeader.Size
	if request.Size == 0 || request.Offset >= fileSize {
		return response, nil
	}
	remaining := fileSize - request.Offset
	readSize := uint64(request.Size)
	if readSize > remaining {
		readSize = remaining
	}
	response.Data = make([]byte, 0, int(readSize))
	position := request.Offset
	for uint64(len(response.Data)) < readSize {
		if err = ctx.Err(); err != nil {
			return ReadResponse{}, err
		}
		geometry, stripeOffset, locateErr := locateFileOffset(fileHeader, position)
		if locateErr != nil {
			return ReadResponse{}, locateErr
		}
		stripeData, readErr := layer.getStripeData(ctx, file, geometry, request.DenyDistributionRead, group)
		if readErr != nil {
			return ReadResponse{}, fmt.Errorf("read object %s stripe %d: %w", file.objectID.String(), geometry.StripeID, readErr)
		}
		if stripeOffset >= uint64(len(stripeData)) {
			return ReadResponse{}, fmt.Errorf("stripe %d does not contain requested offset: %w", geometry.StripeID, distribution.ErrDataCorrupted)
		}
		available := geometry.Capacity - (stripeOffset - geometry.DataOffset)
		if actual := uint64(len(stripeData)) - stripeOffset; available > actual {
			available = actual
		}
		count := readSize - uint64(len(response.Data))
		if count > available {
			count = available
		}
		response.Data = append(response.Data, stripeData[int(stripeOffset):int(stripeOffset+count)]...)
		position += count
	}
	return response, nil
}

func (layer *Orchestration) getStripeData(ctx context.Context, file *runtimeFile, geometry stripeGeometry, denyDistributionRead func() bool, groups ...*objectLockGroup) ([]byte, error) {
	key := uint64(geometry.StripeID)
	var group *objectLockGroup
	if len(groups) > 0 {
		group = groups[0]
	}
	lock := stripeCacheLock(file, key, group)
	lock.RLock()
	entry, err := layer.readStripeCacheEntryLocked(ctx, file, geometry, file.header, false, nil)
	lock.RUnlock()
	if err != nil {
		return nil, err
	}
	if entry != nil {
		return entry.data, nil
	}

	lock.Lock()
	defer lock.Unlock()
	entry, err = layer.readStripeCacheEntryLocked(ctx, file, geometry, file.header, true, denyDistributionRead, group)
	if err != nil {
		return nil, err
	}
	return entry.data, nil
}
