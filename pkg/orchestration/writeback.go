package orchestration

import (
	"context"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type WritebackNextRequest struct {
	Context         context.Context
	MinimumDirtyAge time.Duration
}
type WritebackNextResponse struct {
	Processed        bool
	ObjectID         shared.ObjectID
	PersistedStripes uint32
}

// enqueueDirtyWritebackLocked appends a notification for a dirty RuntimeFile.
// The caller holds file.mu; duplicate ObjectIDs are intentional.
// MetricsMutation: writeback-queue-changed
func (layer *Orchestration) enqueueDirtyWritebackLocked(file *runtimeFile) {
	if file == nil || !hasDirtyStripeCacheLocked(file) {
		return
	}
	file.lastDirtyAt = time.Now()
	layer.writebackQueueMu.Lock()
	layer.writebackQueue = append(layer.writebackQueue, file.objectID)
	layer.writebackQueueMu.Unlock()
	if layer.metrics != nil {
		layer.metrics.updateRuntimeSource("writeback-queue", "writeback-queue-changed", func(memory *RuntimeMemoryMetrics) { memory.WritebackQueueEntries++ })
	}
}

// MetricsMutation: writeback-queue-changed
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
	if layer.metrics != nil {
		layer.metrics.updateRuntimeSource("writeback-queue", "writeback-queue-changed", func(memory *RuntimeMemoryMetrics) {
			if memory.WritebackQueueEntries > 0 {
				memory.WritebackQueueEntries--
			}
		})
	}
	return id, true
}

// WritebackNext processes at most one FIFO candidate. Dirty state is rechecked
// only after acquiring the existing Object and Stripe Cache locks. When a
// minimum dirty age is requested, recent candidates return to the queue tail
// until the Object has remained unchanged for that interval. Failures preserve
// Dirty state and move the candidate to the queue tail.
func (layer *Orchestration) WritebackNext(request WritebackNextRequest) (response WritebackNextResponse, err error) {
	started := time.Now()
	defer func() {
		if response.PersistedStripes > 0 {
			if refreshErr := layer.refreshMissingFileStates(context.Background()); refreshErr != nil && layer.logger != nil {
				layer.logger.Error("refresh missing-file Metrics state failed", "operation", "WritebackNext", "error", refreshErr)
			}
		}
	}()
	defer layer.updateFileRuntimeMetrics(response.ObjectID)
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
		response.Processed, response.ObjectID = true, objectID
		return response, nil
	}
	if request.MinimumDirtyAge > 0 && !file.lastDirtyAt.IsZero() && time.Since(file.lastDirtyAt) < request.MinimumDirtyAge {
		layer.requeueWriteback(objectID)
		return response, nil
	}
	response.Processed, response.ObjectID = true, objectID
	if err = layer.prepareFileWriteLocked(ctx, file); err != nil {
		layer.requeueWriteback(objectID)
		return response, err
	}
	stripeUnlocks := lockStripeCacheIDs(file, dirtyStripeCacheIDs(file), true)
	defer unlockStripeCacheIDs(stripeUnlocks)
	persisted, persistErr := layer.persistDirtyStripesLocked(ctx, file, true)
	if persistErr != nil {
		layer.requeueWriteback(objectID)
		return response, persistErr
	}
	response.PersistedStripes = persisted
	return response, nil
}

// MetricsMutation: writeback-queue-changed
func (layer *Orchestration) requeueWriteback(objectID shared.ObjectID) {
	layer.writebackQueueMu.Lock()
	layer.writebackQueue = append(layer.writebackQueue, objectID)
	layer.writebackQueueMu.Unlock()
	if layer.metrics != nil {
		layer.metrics.updateRuntimeSource("writeback-queue", "writeback-queue-changed", func(memory *RuntimeMemoryMetrics) { memory.WritebackQueueEntries++ })
	}
}

func (layer *Orchestration) writebackQueueLength() uint64 {
	layer.writebackQueueMu.Lock()
	defer layer.writebackQueueMu.Unlock()
	return uint64(len(layer.writebackQueue))
}
