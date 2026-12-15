package orchestration

import (
	"context"
	"fmt"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
)

type WritebackNextRequest struct{ Context context.Context }
type WritebackNextResponse struct {
	Processed        bool
	ObjectID         shared.ObjectID
	PersistedStripes uint32
}

// enqueueDirtyWritebackLocked appends a notification for a dirty RuntimeFile.
// The caller holds file.mu; duplicate ObjectIDs are intentional.
func (layer *Orchestration) enqueueDirtyWritebackLocked(file *runtimeFile) {
	if file == nil || !hasDirtyStripeCacheLocked(file) {
		return
	}
	layer.writebackQueueMu.Lock()
	layer.writebackQueue = append(layer.writebackQueue, file.objectID)
	layer.writebackQueueMu.Unlock()
}

func (layer *Orchestration) dequeueWriteback() (shared.ObjectID, bool) {
	layer.writebackQueueMu.Lock()
	defer layer.writebackQueueMu.Unlock()
	if len(layer.writebackQueue) == 0 {
		return shared.ObjectID{}, false
	}
	id := layer.writebackQueue[0]
	copy(layer.writebackQueue, layer.writebackQueue[1:])
	layer.writebackQueue[len(layer.writebackQueue)-1] = shared.ObjectID{}
	layer.writebackQueue = layer.writebackQueue[:len(layer.writebackQueue)-1]
	return id, true
}

// WritebackNext processes at most one FIFO candidate. Dirty state is rechecked
// only after acquiring the existing Object and Stripe Cache locks. Failures
// preserve Dirty state and move the candidate to the queue tail.
func (layer *Orchestration) WritebackNext(request WritebackNextRequest) (response WritebackNextResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("WritebackNext", started, err) }()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return response, err
	}
	objectID, ok := layer.dequeueWriteback()
	if !ok {
		return response, nil
	}
	response.Processed, response.ObjectID = true, objectID

	group, lockErr := layer.lockFileObjects(objectID, objectLockExclusive)
	if lockErr != nil {
		layer.requeueWriteback(objectID)
		return response, lockErr
	}
	defer group.Unlock()
	object := layer.getObject(objectID)
	if object == nil || object.file == nil || object.file.objectID != objectID {
		return response, nil
	}
	file := object.file
	file.mu.Lock()
	defer file.mu.Unlock()
	if !hasDirtyStripeCacheLocked(file) {
		return response, nil
	}
	if err = layer.prepareFileWriteLocked(ctx, file); err != nil {
		layer.requeueWriteback(objectID)
		return response, err
	}
	stripeUnlocks := lockStripeCacheIDs(file, dirtyStripeCacheIDs(file), true)
	defer unlockStripeCacheIDs(stripeUnlocks)
	// Synchronize the currently committed Version before publishing a new
	// watermark. Dirty stripes are then written with Sync enabled and Stripe 0
	// remains the final commit point. A Sync failure therefore cannot happen
	// after this operation has already made the cache Clean and advanced the
	// watermark.
	if _, syncErr := layer.distribution.SyncObject(distribution.SyncObjectRequest{Context: ctx, ObjectID: objectID}); syncErr != nil {
		layer.requeueWriteback(objectID)
		return response, fmt.Errorf("sync committed Object %s before Writeback: %w", objectID.String(), syncErr)
	}
	persisted, persistErr := layer.persistDirtyStripesLocked(ctx, file, true)
	if persistErr != nil {
		layer.requeueWriteback(objectID)
		return response, persistErr
	}
	response.PersistedStripes = persisted
	return response, nil
}

func (layer *Orchestration) requeueWriteback(objectID shared.ObjectID) {
	layer.writebackQueueMu.Lock()
	layer.writebackQueue = append(layer.writebackQueue, objectID)
	layer.writebackQueueMu.Unlock()
}

func (layer *Orchestration) writebackQueueLength() uint64 {
	layer.writebackQueueMu.Lock()
	defer layer.writebackQueueMu.Unlock()
	return uint64(len(layer.writebackQueue))
}
