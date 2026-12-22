package orchestration

import (
	"context"
	"os"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type FlushRequest struct {
	Context context.Context
	Handle  *FileHandle
	Sync    bool
}
type FlushResponse struct{ PersistedStripes uint32 }

func (o *Orchestration) Flush(r FlushRequest) (response FlushResponse, err error) {
	started := time.Now()
	defer func() {
		if response.PersistedStripes > 0 {
			if refreshErr := o.refreshMissingFileStates(context.Background()); refreshErr != nil && o.logger != nil {
				o.logger.Error("refresh missing-file Metrics state failed", "operation", "Flush", "error", refreshErr)
			}
		}
	}()
	defer func() {
		if r.Handle == nil {
			return
		}
		r.Handle.mu.RLock()
		var objectID shared.ObjectID
		if r.Handle.runtimeFile != nil {
			objectID = r.Handle.runtimeFile.objectID
		}
		r.Handle.mu.RUnlock()
		o.updateFileRuntimeMetrics(objectID)
	}()
	defer func() { o.recordOperation("Flush", started, err) }()

	if r.Sync {
		group, lockErr := o.lockHandleObject(r.Handle, objectLockExclusive)
		if lockErr != nil {
			return response, lockErr
		}
		defer group.Unlock()
		return o.flushLocked(r)
	}

	if r.Handle == nil {
		return o.flushLocked(r)
	}
	r.Handle.mu.RLock()
	if r.Handle.closed || r.Handle.runtimeFile == nil {
		r.Handle.mu.RUnlock()
		return o.flushLocked(r)
	}
	file := r.Handle.runtimeFile
	r.Handle.mu.RUnlock()

	file.mu.RLock()
	hasDirtyStripes := hasDirtyStripeCacheLocked(file)
	file.mu.RUnlock()
	if !hasDirtyStripes {
		return response, nil
	}

	// The cache may become clean while this call waits for the Object lock;
	// flushLocked rechecks it under runtimeFile.mu before persisting anything.
	group, lockErr := o.lockObjects(objectLockMemberRequest{id: file.objectID, mode: objectLockExclusive})
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	return o.flushLocked(r)
}

func hasDirtyStripeCacheLocked(file *runtimeFile) bool {
	if len(file.zeroStripeRanges) > 0 {
		return true
	}
	file.stripeCacheMu.Lock()
	defer file.stripeCacheMu.Unlock()
	for _, entry := range file.stripeCache {
		if entry != nil && entry.state == stripeCacheDirty {
			return true
		}
	}
	return false
}

func (o *Orchestration) flushLocked(r FlushRequest) (FlushResponse, error) {
	var out FlushResponse
	ctx := r.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if r.Handle == nil {
		return out, os.ErrInvalid
	}
	h := r.Handle
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed || h.runtimeFile == nil {
		return out, os.ErrInvalid
	}
	f := h.runtimeFile
	finishFileLockWait := o.startTraceSpan("FlushFileLockWait")
	f.mu.Lock()
	finishFileLockWait(nil)
	defer f.mu.Unlock()
	finishFileLockHold := o.startTraceSpan("FlushFileLockHold")
	defer finishFileLockHold(nil)

	// FUSE may interrupt a redundant Flush after a preceding Fsync has
	// already persisted every dirty stripe. A clean, non-syncing Flush has
	// no work to cancel and must remain idempotent.
	if !r.Sync && !hasDirtyStripeCacheLocked(f) {
		return out, nil
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}

	hasPendingWrites := len(f.zeroStripeRanges) > 0
	for _, entry := range f.stripeCache {
		if entry != nil && entry.state == stripeCacheDirty {
			hasPendingWrites = true
			break
		}
	}
	if hasPendingWrites {
		finishPrepare := o.startTraceSpan("FlushPrepareFileWrite")
		err := o.prepareFileWriteLocked(ctx, f)
		finishPrepare(err)
		if err != nil {
			return out, err
		}
	}
	dirtyStripeIDs := dirtyStripeCacheIDs(f)
	finishStripeLockWait := o.startTraceSpan("FlushStripeCacheLockWait")
	stripeUnlocks := lockStripeCacheIDs(f, dirtyStripeIDs, true)
	finishStripeLockWait(nil)
	defer unlockStripeCacheIDs(stripeUnlocks)
	finishStripeLockHold := o.startTraceSpan("FlushStripeCacheLockHold")
	defer finishStripeLockHold(nil)
	finishPersist := o.startTraceSpan("FlushPersistDirtyStripes")
	persisted, err := o.persistDirtyStripesLocked(ctx, f, true)
	finishPersist(err)
	out.PersistedStripes = persisted
	if err != nil {
		return out, err
	}
	return out, nil
}

type FsyncRequest struct {
	Context context.Context
	Handle  *FileHandle
}
type FsyncResponse struct{ PersistedStripes uint32 }

// MetricsMutation: distribution-state-changed
func (o *Orchestration) Fsync(r FsyncRequest) (response FsyncResponse, err error) {
	started := time.Now()
	group, lockErr := o.lockHandleObject(r.Handle, objectLockExclusive)
	if lockErr != nil {
		return response, lockErr
	}
	objectID := ""
	if r.Handle != nil && r.Handle.runtimeFile != nil {
		objectID = r.Handle.runtimeFile.objectID.String()
	}
	defer func() {
		o.recordOperationWithMetadata("Fsync", started, err, shared.TraceMetadata{ObjectID: objectID})
		if err != nil && o.logger != nil {
			o.logger.Error("file fsync failed", "object_id", objectID, "error", err)
		}
	}()
	defer func() {
		if response.PersistedStripes > 0 {
			if refreshErr := o.refreshMissingFileStates(context.Background()); refreshErr != nil && o.logger != nil {
				o.logger.Error("refresh missing-file Metrics state failed", "operation", "Fsync", "error", refreshErr)
			}
		}
	}()
	defer group.Unlock()
	return o.fsyncLocked(r)
}

func (o *Orchestration) fsyncLocked(r FsyncRequest) (FsyncResponse, error) {
	result, err := o.flushLocked(FlushRequest{Context: r.Context, Handle: r.Handle, Sync: true})
	return FsyncResponse{PersistedStripes: result.PersistedStripes}, err
}
