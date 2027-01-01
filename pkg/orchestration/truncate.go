package orchestration

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
)

type TruncateRequest struct {
	Context         context.Context
	Handle          *FileHandle
	ObjectID        shared.ObjectID
	Size            uint64
	DenyCacheGrowth func() bool
}
type TruncateResponse struct{}

func (layer *Orchestration) Truncate(request TruncateRequest) (response TruncateResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Truncate", started, err) }()
	group, lockErr := layer.lockFileObjectsWithModes(request.ObjectID, objectLockShared, objectLockExclusive)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	return layer.truncateLocked(request, group)
}

func (layer *Orchestration) truncateLocked(request TruncateRequest, group *objectLockGroup) (TruncateResponse, error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return TruncateResponse{}, err
	}
	if request.Handle == nil {
		return TruncateResponse{}, os.ErrInvalid
	}
	handle := request.Handle
	handle.mu.RLock()
	defer handle.mu.RUnlock()
	if handle.closed || handle.runtimeFile == nil {
		return TruncateResponse{}, os.ErrInvalid
	}
	if handle.accessMode == AccessModeReadOnly {
		return TruncateResponse{}, os.ErrPermission
	}
	object := layer.getObject(request.ObjectID)
	exists := object != nil
	if !exists || (object.header.Deleted && (object.file == nil || object.file != handle.runtimeFile)) {
		return TruncateResponse{}, os.ErrNotExist
	}
	if (object.header.Kind != objectKindFile && object.header.Kind != objectKindHardLink) || object.file == nil || object.file != handle.runtimeFile {
		return TruncateResponse{}, fmt.Errorf("handle does not refer to writable file %s: %w", request.ObjectID.String(), os.ErrInvalid)
	}
	file := handle.runtimeFile
	file.mu.Lock()
	defer file.mu.Unlock()
	if err := layer.prepareFileWriteLocked(ctx, file); err != nil {
		return TruncateResponse{}, err
	}
	if request.Size == file.header.Size {
		return TruncateResponse{}, nil
	}
	if err := ctx.Err(); err != nil {
		return TruncateResponse{}, err
	}
	if err := layer.validateResizeCapacity(ctx, file.header, request.Size); err != nil {
		return TruncateResponse{}, err
	}
	if request.Size > uint64(int(^uint(0)>>1)) {
		return TruncateResponse{}, fmt.Errorf("truncate size exceeds addressable memory: %w", os.ErrInvalid)
	}
	next, err := updateHeader(file.header, request.Size, time.Now())
	if err != nil {
		return TruncateResponse{}, err
	}
	plan, err := planPlacementForResize(file.header, request.Size)
	if err != nil {
		return TruncateResponse{}, err
	}
	if len(plan) > 1 {
		next.Layout.ChunkSize = plan[1].ChunkSize
	} else {
		next.Layout.ChunkSize = cfg.MinimumChunkSize
	}
	staged := &runtimeFile{objectID: file.objectID, header: file.header, openCount: file.openCount, stripeCache: file.stripeCache, zeroStripeRanges: file.zeroStripeRanges}
	if err := layer.rebuildFileCacheFromStripes(ctx, staged, file, file.header, next, plan, ^uint64(0), nil, request.DenyCacheGrowth, group); err != nil {
		return TruncateResponse{}, err
	}
	if request.DenyCacheGrowth != nil && request.DenyCacheGrowth() && stripeCacheWouldGrow(file.stripeCache, staged.stripeCache) {
		return TruncateResponse{}, distribution.ErrCacheLimited
	}
	replaceStripeCacheEntries(file, staged.stripeCache, nil, group)
	file.header = next
	layer.replaceZeroStripeRangesLocked(file, staged.zeroStripeRanges, group)
	layer.enqueueDirtyWritebackLocked(file)
	return TruncateResponse{}, nil
}
