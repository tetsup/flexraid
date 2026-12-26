package orchestration

import (
	"context"
	"math"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"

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

type writebackQueueEntry struct {
	id       uint64
	objectID shared.ObjectID
}

// enqueueDirtyWritebackLocked appends one notification occurrence for a dirty RuntimeFile.
// The caller holds file.mu and an Object lock group; dispatch is deferred until that group unlocks.
// MetricsMutation: writeback-queue-entry-changed
func (layer *Orchestration) enqueueDirtyWritebackLocked(file *runtimeFile) {
	if file == nil || !hasDirtyStripeCacheLocked(file) {
		return
	}
	file.lastDirtyAt = time.Now()
	layer.enqueueWritebackEntry(file.objectID)
}

func (layer *Orchestration) enqueueWritebackEntry(objectID shared.ObjectID) {
	layer.writebackQueueMu.Lock()
	entry, ok := layer.appendWritebackEntryLocked(objectID)
	if ok {
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationWritebackQueueEntryChanged{QueueEntryID: entry.id, ObjectID: entry.objectID, Present: true})
	}
	layer.writebackQueueMu.Unlock()
	if ok {
		layer.dispatchPendingRuntimeMetricsEvents()
	}
}

// appendWritebackEntryLocked assigns an instance-local monotonic identity while
// preserving the FIFO occurrence, including repeated ObjectIDs.
func (layer *Orchestration) appendWritebackEntryLocked(objectID shared.ObjectID) (writebackQueueEntry, bool) {
	if layer.nextWritebackQueueEntryID == math.MaxUint64 {
		if layer.logger != nil {
			layer.logger.Error("Writeback QueueEntryID exhausted", "object_id", objectID.String())
		}
		return writebackQueueEntry{}, false
	}
	layer.nextWritebackQueueEntryID++
	entry := writebackQueueEntry{id: layer.nextWritebackQueueEntryID, objectID: objectID}
	layer.writebackQueue = append(layer.writebackQueue, entry)
	return entry, true
}

// MetricsMutation: writeback-queue-entry-changed
func (layer *Orchestration) dequeueWriteback() (shared.ObjectID, bool) {
	layer.writebackQueueMu.Lock()
	if len(layer.writebackQueue) == 0 {
		layer.writebackQueueMu.Unlock()
		return shared.ObjectID{}, false
	}
	entry := layer.writebackQueue[0]
	copy(layer.writebackQueue, layer.writebackQueue[1:])
	layer.writebackQueue[len(layer.writebackQueue)-1] = writebackQueueEntry{}
	layer.writebackQueue = layer.writebackQueue[:len(layer.writebackQueue)-1]
	layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationWritebackQueueEntryChanged{QueueEntryID: entry.id, ObjectID: entry.objectID, Present: false})
	layer.writebackQueueMu.Unlock()
	layer.dispatchPendingRuntimeMetricsEvents()
	return entry.objectID, true
}

// WritebackNext processes at most one FIFO candidate. Dirty state is rechecked
// only after acquiring the existing Object and Stripe Cache locks. When a
// minimum dirty age is requested, recent candidates return to the queue tail
// until the Object has remained unchanged for that interval. Failures preserve
// Dirty state and move the candidate to the queue tail.
func (layer *Orchestration) WritebackNext(request WritebackNextRequest) (response WritebackNextResponse, err error) {
	started := time.Now()
	defer func() {
		if response.ObjectID != (shared.ObjectID{}) {
			layer.updateFileZeroRangeMetrics(response.ObjectID)
		}
	}()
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

// MetricsMutation: writeback-queue-entry-changed
func (layer *Orchestration) requeueWriteback(objectID shared.ObjectID) {
	layer.enqueueWritebackEntry(objectID)
}

func (layer *Orchestration) snapshotWritebackQueue() []writebackQueueEntry {
	layer.writebackQueueMu.Lock()
	defer layer.writebackQueueMu.Unlock()
	return append([]writebackQueueEntry(nil), layer.writebackQueue...)
}

func (layer *Orchestration) writebackQueueLength() uint64 {
	layer.writebackQueueMu.Lock()
	defer layer.writebackQueueMu.Unlock()
	return uint64(len(layer.writebackQueue))
}
