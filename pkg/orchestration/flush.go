package orchestration

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
)

type FlushRequest struct {
	Context context.Context
	Handle  *FileHandle
	Sync    bool
}
type FlushResponse struct{ PersistedStripes uint32 }

func (o *Orchestration) Flush(r FlushRequest) (response FlushResponse, err error) {
	started := time.Now()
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
	f.mu.Lock()
	defer f.mu.Unlock()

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
		if err := o.prepareFileWriteLocked(ctx, f); err != nil {
			return out, err
		}
	}
	dirtyStripeIDs := dirtyStripeCacheIDs(f)
	stripeUnlocks := lockStripeCacheIDs(f, dirtyStripeIDs, true)
	defer unlockStripeCacheIDs(stripeUnlocks)
	persisted, err := o.persistDirtyStripesLocked(ctx, f, r.Sync)
	if err != nil {
		return out, err
	}
	if r.Sync {
		// Fsync also synchronizes unchanged Stripes in the committed Object.
		// This is a post-commit durability check, not a prerequisite for Commit.
		if _, err := o.distribution.SyncObject(distribution.SyncObjectRequest{Context: ctx, ObjectID: f.objectID}); err != nil {
			return out, fmt.Errorf("sync committed Object %s after Flush: %w", f.objectID.String(), err)
		}
	}
	out.PersistedStripes = persisted
	return out, nil
}

type FsyncRequest struct {
	Context context.Context
	Handle  *FileHandle
}
type FsyncResponse struct{ PersistedStripes uint32 }

func (o *Orchestration) Fsync(r FsyncRequest) (response FsyncResponse, err error) {
	started := time.Now()
	group, lockErr := o.lockHandleObject(r.Handle, objectLockExclusive)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	defer func() {
		o.recordOperation("Fsync", started, err)
		if err != nil {
			objectID := ""
			if r.Handle != nil && r.Handle.runtimeFile != nil {
				objectID = r.Handle.runtimeFile.objectID.String()
			}
			if o.logger != nil {
				o.logger.Error("file fsync failed", "object_id", objectID, "error", err)
			}
		}
	}()
	return o.fsyncLocked(r)
}

func (o *Orchestration) fsyncLocked(r FsyncRequest) (FsyncResponse, error) {
	result, err := o.flushLocked(FlushRequest{Context: r.Context, Handle: r.Handle, Sync: true})
	return FsyncResponse{PersistedStripes: result.PersistedStripes}, err
}
