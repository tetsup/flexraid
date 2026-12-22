package orchestration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

const recentMetricsLimit = 1000

type OperationMetrics struct {
	SuccessCount  uint64
	FailureCount  uint64
	TotalDuration time.Duration
	Recent        RecentOperationMetrics
}

type RecentOperationMetrics struct {
	ProcessedCount uint64
	SuccessCount   uint64
	FailureCount   uint64
	TotalDuration  time.Duration
	MaxDuration    time.Duration
	ErrorTypes     map[string]uint64
}

type ReadErrorMetrics struct {
	OccurrenceCount   uint64
	UniqueObjectCount uint64
	ByObject          []ObjectReadErrorMetrics
	Recent            RecentReadErrorMetrics
}

type ObjectReadErrorMetrics struct {
	ObjectID        shared.ObjectID
	OccurrenceCount uint64
}

type RecentReadErrorMetrics struct {
	OccurrenceCount   uint64
	UniqueObjectCount uint64
	ErrorTypes        map[string]uint64
}

type GetMetricsRequest struct {
	Context     context.Context
	SummaryOnly bool
}

type RuntimeMemoryMetrics struct {
	NamespaceObjectCount             uint64
	HeaderIndexEntries               uint64
	DirectoryEntryCount              uint64
	StripeCacheEntries               uint64
	StripeCacheLockEntries           uint64
	StripeCacheDataBytes             uint64
	ZeroStripeRangeCount             uint64
	SymlinkTargetBytes               uint64
	DeletionQueueEntries             uint64
	CleanupCandidateCount            uint64
	CleanupCandidateFileCount        uint64
	CleanupCandidateFileBytes        uint64
	CleanupCandidateReclaimableBytes uint64
	WritebackQueueEntries            uint64
	ProtectedObjectEntries           uint64
	InitializationWarnings           uint64
	RecoverableMissingFiles          uint64
	UnrecoverableMissingFiles        uint64
}

type CleanupCandidateMetrics struct {
	Method           distribution.CleanupMethod
	DriveIndex       int
	FileCount        uint64
	FileBytes        uint64
	ReclaimableBytes uint64
}

type GetMetricsResponse struct {
	CleanupCandidates             []CleanupCandidateMetrics
	RuntimeMemory                 RuntimeMemoryMetrics
	Operations                    map[string]OperationMetrics
	ReadErrors                    ReadErrorMetrics
	RecoverableMissingFileCount   uint64
	UnrecoverableMissingFileCount uint64
}

type operationSample struct {
	success   bool
	duration  time.Duration
	errorType string
}

type operationMetricState struct {
	successCount  uint64
	failureCount  uint64
	totalDuration time.Duration
	samples       [recentMetricsLimit]operationSample
	next          int
	count         int
}

type readErrorSample struct {
	objectID  shared.ObjectID
	errorType string
}

type metricsCollector struct {
	mu                        sync.RWMutex
	operations                map[string]*operationMetricState
	readErrorOccurrences      uint64
	readErrorObjects          map[shared.ObjectID]uint64
	readErrorSamples          [recentMetricsLimit]readErrorSample
	readErrorNext             int
	readErrorCount            int
	recoverableMissingFiles   map[shared.ObjectID]struct{}
	unrecoverableMissingFiles map[shared.ObjectID]struct{}
	runtimeMemory             RuntimeMemoryMetrics
	cleanupCandidateSnapshot  []CleanupCandidateMetrics
	fileRuntimeMetrics        map[shared.ObjectID]RuntimeMemoryMetrics
	runtimeContributions      map[string]runtimeMetricsContribution
	runtimeRevision           uint64
	snapshotReady             bool
}

func newMetricsCollector() *metricsCollector {
	collector := &metricsCollector{
		operations:                make(map[string]*operationMetricState),
		readErrorObjects:          make(map[shared.ObjectID]uint64),
		recoverableMissingFiles:   make(map[shared.ObjectID]struct{}),
		unrecoverableMissingFiles: make(map[shared.ObjectID]struct{}),
		fileRuntimeMetrics:        make(map[shared.ObjectID]RuntimeMemoryMetrics),
		runtimeContributions:      make(map[string]runtimeMetricsContribution),
	}
	for _, name := range []string{
		"Create", "Mkdir", "Symlink", "Link", "Unlink", "Rmdir", "Rename",
		"Lookup", "GetAttr", "ReadDir", "Open", "Release", "Read", "Write",
		"Truncate", "SetAttr", "ReadLink", "Flush", "Fsync", "StatFs", "Cleanup",
		"InspectNamespace", "GetMetrics", "StartCleanupWorker", "StopCleanupWorker", "SetCleanupPermissionStore", "WritebackNext", "EvictCleanStripeCache",
	} {
		collector.operations[name] = &operationMetricState{}
	}
	return collector
}

var runtimeMetricsMutationFields = map[string]map[string]struct{}{
	"namespace-object-created-removed": {"NamespaceObjectCount": {}, "HeaderIndexEntries": {}},
	"directory-entry-added-removed":    {"DirectoryEntryCount": {}},
	"symlink-target-changed":           {"SymlinkTargetBytes": {}},
	"stripe-cache-entry-changed":       {"StripeCacheEntries": {}, "StripeCacheDataBytes": {}},
	"zero-range-changed":               {"ZeroStripeRangeCount": {}},
	"cache-lock-changed":               {"StripeCacheLockEntries": {}},
	"deletion-queue-changed":           {"DeletionQueueEntries": {}},
	"cleanup-candidate-changed":        {"CleanupCandidateCount": {}, "CleanupCandidateFileCount": {}, "CleanupCandidateFileBytes": {}, "CleanupCandidateReclaimableBytes": {}},
	"writeback-queue-changed":          {"WritebackQueueEntries": {}},
	"protected-object-changed":         {"ProtectedObjectEntries": {}},
	"initialization-warning-changed":   {"InitializationWarnings": {}},
	"distribution-state-changed":       {"RecoverableMissingFiles": {}, "UnrecoverableMissingFiles": {}},
}

func runtimeMetricValues(value RuntimeMemoryMetrics) map[string]uint64 {
	return map[string]uint64{
		"NamespaceObjectCount": value.NamespaceObjectCount, "HeaderIndexEntries": value.HeaderIndexEntries,
		"DirectoryEntryCount": value.DirectoryEntryCount, "SymlinkTargetBytes": value.SymlinkTargetBytes,
		"StripeCacheEntries": value.StripeCacheEntries, "StripeCacheDataBytes": value.StripeCacheDataBytes,
		"ZeroStripeRangeCount": value.ZeroStripeRangeCount, "StripeCacheLockEntries": value.StripeCacheLockEntries,
		"DeletionQueueEntries": value.DeletionQueueEntries, "CleanupCandidateCount": value.CleanupCandidateCount,
		"CleanupCandidateFileCount": value.CleanupCandidateFileCount, "CleanupCandidateFileBytes": value.CleanupCandidateFileBytes,
		"CleanupCandidateReclaimableBytes": value.CleanupCandidateReclaimableBytes,
		"WritebackQueueEntries":            value.WritebackQueueEntries, "ProtectedObjectEntries": value.ProtectedObjectEntries,
		"InitializationWarnings":  value.InitializationWarnings,
		"RecoverableMissingFiles": value.RecoverableMissingFiles, "UnrecoverableMissingFiles": value.UnrecoverableMissingFiles,
	}
}

type runtimeMetricsContribution struct {
	revision uint64
	eventID  string
	values   RuntimeMemoryMetrics
}

// applyRuntimeContribution replaces one source's contribution. Replayed or
// stale events are ignored, so the same event cannot add its delta twice.
func (c *metricsCollector) applyRuntimeContribution(eventID, mutationID, sourceID string, revision uint64, next RuntimeMemoryMetrics) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applyRuntimeContributionLocked(eventID, mutationID, sourceID, revision, next)
}

func (c *metricsCollector) applyRuntimeContributionLocked(eventID, mutationID, sourceID string, revision uint64, next RuntimeMemoryMetrics) bool {
	if eventID == "" || mutationID == "" || sourceID == "" || revision == 0 {
		return false
	}
	if c.runtimeContributions == nil {
		c.runtimeContributions = make(map[string]runtimeMetricsContribution)
	}
	previous := c.runtimeContributions[sourceID]
	if revision <= previous.revision || eventID == previous.eventID {
		return false
	}
	affected, knownMutation := runtimeMetricsMutationFields[mutationID]
	if !knownMutation {
		return false
	}
	beforeValues, afterValues := runtimeMetricValues(previous.values), runtimeMetricValues(next)
	for field, before := range beforeValues {
		if before != afterValues[field] {
			if _, allowed := affected[field]; !allowed {
				return false
			}
		}
	}
	aggregate := c.runtimeMemory
	if !applyRuntimeMetricsDelta(&aggregate, previous.values, next) {
		return false
	}
	c.runtimeMemory = aggregate
	c.runtimeContributions[sourceID] = runtimeMetricsContribution{revision: revision, eventID: eventID, values: next}
	if revision > c.runtimeRevision {
		c.runtimeRevision = revision
	}
	return true
}

func (c *metricsCollector) updateRuntimeSource(sourceID, mutationID string, update func(*RuntimeMemoryMetrics)) {
	c.mu.Lock()
	previous := c.runtimeContributions[sourceID]
	next := previous.values
	update(&next)
	c.runtimeRevision++
	revision := c.runtimeRevision
	eventID := fmt.Sprintf("%s:%s:%d", mutationID, sourceID, revision)
	c.applyRuntimeContributionLocked(eventID, mutationID, sourceID, revision, next)
	c.mu.Unlock()
}

func (c *metricsCollector) nextRuntimeRevision() uint64 {
	c.mu.Lock()
	c.runtimeRevision++
	revision := c.runtimeRevision
	c.mu.Unlock()
	return revision
}

func (c *metricsCollector) removeFileRuntimeMetrics(objectID shared.ObjectID) {
	c.replaceFileRuntimeMetrics(objectID, RuntimeMemoryMetrics{})
	c.mu.Lock()
	delete(c.fileRuntimeMetrics, objectID)
	c.mu.Unlock()
}

func (c *metricsCollector) replaceFileRuntimeMetrics(objectID shared.ObjectID, next RuntimeMemoryMetrics) {
	key := objectID.String()
	c.updateRuntimeSource("file-cache:"+key, "stripe-cache-entry-changed", func(value *RuntimeMemoryMetrics) {
		value.StripeCacheEntries = next.StripeCacheEntries
		value.StripeCacheDataBytes = next.StripeCacheDataBytes
	})
	c.updateRuntimeSource("file-zero-ranges:"+key, "zero-range-changed", func(value *RuntimeMemoryMetrics) { value.ZeroStripeRangeCount = next.ZeroStripeRangeCount })
	c.updateRuntimeSource("file-cache-locks:"+key, "cache-lock-changed", func(value *RuntimeMemoryMetrics) { value.StripeCacheLockEntries = next.StripeCacheLockEntries })
	c.mu.Lock()
	c.fileRuntimeMetrics[objectID] = next
	c.mu.Unlock()
}

func applyMetricDelta(aggregate, previous, next uint64) (uint64, bool) {
	if next >= previous {
		delta := next - previous
		if ^uint64(0)-aggregate < delta {
			return 0, false
		}
		return aggregate + delta, true
	}
	delta := previous - next
	if delta > aggregate {
		return 0, false
	}
	return aggregate - delta, true
}

func applyRuntimeMetricsDelta(aggregate *RuntimeMemoryMetrics, previous, next RuntimeMemoryMetrics) bool {
	updated := *aggregate
	apply := func(current *uint64, old, value uint64) bool {
		result, ok := applyMetricDelta(*current, old, value)
		if ok {
			*current = result
		}
		return ok
	}
	if !apply(&updated.NamespaceObjectCount, previous.NamespaceObjectCount, next.NamespaceObjectCount) ||
		!apply(&updated.HeaderIndexEntries, previous.HeaderIndexEntries, next.HeaderIndexEntries) ||
		!apply(&updated.DirectoryEntryCount, previous.DirectoryEntryCount, next.DirectoryEntryCount) ||
		!apply(&updated.SymlinkTargetBytes, previous.SymlinkTargetBytes, next.SymlinkTargetBytes) ||
		!apply(&updated.StripeCacheEntries, previous.StripeCacheEntries, next.StripeCacheEntries) ||
		!apply(&updated.StripeCacheDataBytes, previous.StripeCacheDataBytes, next.StripeCacheDataBytes) ||
		!apply(&updated.ZeroStripeRangeCount, previous.ZeroStripeRangeCount, next.ZeroStripeRangeCount) ||
		!apply(&updated.StripeCacheLockEntries, previous.StripeCacheLockEntries, next.StripeCacheLockEntries) ||
		!apply(&updated.DeletionQueueEntries, previous.DeletionQueueEntries, next.DeletionQueueEntries) ||
		!apply(&updated.CleanupCandidateCount, previous.CleanupCandidateCount, next.CleanupCandidateCount) ||
		!apply(&updated.CleanupCandidateFileCount, previous.CleanupCandidateFileCount, next.CleanupCandidateFileCount) ||
		!apply(&updated.CleanupCandidateFileBytes, previous.CleanupCandidateFileBytes, next.CleanupCandidateFileBytes) ||
		!apply(&updated.CleanupCandidateReclaimableBytes, previous.CleanupCandidateReclaimableBytes, next.CleanupCandidateReclaimableBytes) ||
		!apply(&updated.WritebackQueueEntries, previous.WritebackQueueEntries, next.WritebackQueueEntries) ||
		!apply(&updated.ProtectedObjectEntries, previous.ProtectedObjectEntries, next.ProtectedObjectEntries) ||
		!apply(&updated.InitializationWarnings, previous.InitializationWarnings, next.InitializationWarnings) ||
		!apply(&updated.RecoverableMissingFiles, previous.RecoverableMissingFiles, next.RecoverableMissingFiles) ||
		!apply(&updated.UnrecoverableMissingFiles, previous.UnrecoverableMissingFiles, next.UnrecoverableMissingFiles) {
		return false
	}
	*aggregate = updated
	return true
}

func aggregateRuntimeContributions(contributions map[string]runtimeMetricsContribution) (RuntimeMemoryMetrics, bool) {
	var aggregate RuntimeMemoryMetrics
	for _, contribution := range contributions {
		if !applyRuntimeMetricsDelta(&aggregate, RuntimeMemoryMetrics{}, contribution.values) {
			return RuntimeMemoryMetrics{}, false
		}
	}
	return aggregate, true
}

func (c *metricsCollector) recordOperation(name string, duration time.Duration, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.operations[name]
	if state == nil {
		state = &operationMetricState{}
		c.operations[name] = state
	}
	if err == nil {
		state.successCount++
	} else {
		state.failureCount++
	}
	state.totalDuration += duration
	state.samples[state.next] = operationSample{success: err == nil, duration: duration, errorType: metricErrorType(err)}
	state.next = (state.next + 1) % recentMetricsLimit
	if state.count < recentMetricsLimit {
		state.count++
	}
}

func (layer *Orchestration) startTraceSpan(operation string) func(error) {
	if layer.trace == nil {
		return func(error) {}
	}
	state, ok := layer.trace.(interface{ IsEnabled() bool })
	if !ok || !state.IsEnabled() {
		return func(error) {}
	}
	started := time.Now()
	return func(err error) { layer.trace.Record("Orchestration."+operation, started, err) }
}

func (layer *Orchestration) recordOperationWithMetadata(name string, started time.Time, err error, metadata shared.TraceMetadata) {
	if layer.trace != nil {
		if recorder, ok := layer.trace.(shared.TraceRecorderWithMetadata); ok {
			recorder.RecordWithMetadata("Orchestration."+name, started, err, metadata)
		} else {
			layer.trace.Record("Orchestration."+name, started, err)
		}
	}
	if layer.metrics != nil {
		layer.metrics.recordOperation(name, time.Since(started), err)
	}
}

func (layer *Orchestration) recordOperation(name string, started time.Time, err error) {
	if layer.trace != nil {
		layer.trace.Record("Orchestration."+name, started, err)
	}
	if layer.metrics == nil {
		return
	}
	layer.metrics.recordOperation(name, time.Since(started), err)
}

func (layer *Orchestration) recordReadError(objectID shared.ObjectID, err error) {
	if err == nil || layer.metrics == nil {
		return
	}
	collector := layer.metrics
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	collector.readErrorOccurrences++
	collector.readErrorObjects[objectID]++
	collector.readErrorSamples[collector.readErrorNext] = readErrorSample{objectID: objectID, errorType: metricErrorType(err)}
	collector.readErrorNext = (collector.readErrorNext + 1) % recentMetricsLimit
	if collector.readErrorCount < recentMetricsLimit {
		collector.readErrorCount++
	}
}

func metricErrorType(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, distribution.ErrDataCorrupted):
		return "data_corrupted"
	case errors.Is(err, distribution.ErrStripeNotFound):
		return "stripe_not_found"
	case errors.Is(err, os.ErrNotExist):
		return "not_found"
	case errors.Is(err, os.ErrPermission), errors.Is(err, syscall.EACCES), errors.Is(err, syscall.EPERM):
		return "permission"
	case errors.Is(err, syscall.ENOSPC):
		return "no_space"
	case errors.Is(err, os.ErrInvalid), errors.Is(err, syscall.EINVAL):
		return "invalid"
	default:
		return fmt.Sprintf("%T", err)
	}
}

func (c *metricsCollector) snapshot() (map[string]OperationMetrics, ReadErrorMetrics) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.snapshotLocked()
}

func (c *metricsCollector) snapshotLocked() (map[string]OperationMetrics, ReadErrorMetrics) {

	operations := make(map[string]OperationMetrics, len(c.operations))
	for name, state := range c.operations {
		value := OperationMetrics{
			SuccessCount:  state.successCount,
			FailureCount:  state.failureCount,
			TotalDuration: state.totalDuration,
			Recent:        RecentOperationMetrics{ErrorTypes: make(map[string]uint64)},
		}
		for i := 0; i < state.count; i++ {
			index := (state.next - state.count + i + recentMetricsLimit) % recentMetricsLimit
			sample := state.samples[index]
			value.Recent.ProcessedCount++
			value.Recent.TotalDuration += sample.duration
			if sample.success {
				value.Recent.SuccessCount++
			} else {
				value.Recent.FailureCount++
				value.Recent.ErrorTypes[sample.errorType]++
			}
			if sample.duration > value.Recent.MaxDuration {
				value.Recent.MaxDuration = sample.duration
			}
		}
		operations[name] = value
	}

	readErrors := ReadErrorMetrics{
		OccurrenceCount:   c.readErrorOccurrences,
		UniqueObjectCount: uint64(len(c.readErrorObjects)),
		ByObject:          make([]ObjectReadErrorMetrics, 0, len(c.readErrorObjects)),
		Recent:            RecentReadErrorMetrics{ErrorTypes: make(map[string]uint64)},
	}
	for objectID, count := range c.readErrorObjects {
		readErrors.ByObject = append(readErrors.ByObject, ObjectReadErrorMetrics{ObjectID: objectID, OccurrenceCount: count})
	}
	sort.Slice(readErrors.ByObject, func(i, j int) bool {
		return readErrors.ByObject[i].ObjectID.String() < readErrors.ByObject[j].ObjectID.String()
	})
	recentObjects := make(map[shared.ObjectID]struct{})
	for i := 0; i < c.readErrorCount; i++ {
		index := (c.readErrorNext - c.readErrorCount + i + recentMetricsLimit) % recentMetricsLimit
		sample := c.readErrorSamples[index]
		readErrors.Recent.OccurrenceCount++
		recentObjects[sample.objectID] = struct{}{}
		readErrors.Recent.ErrorTypes[sample.errorType]++
	}
	readErrors.Recent.UniqueObjectCount = uint64(len(recentObjects))
	return operations, readErrors
}

// refreshMissingFileStates rebuilds the non-persistent logical missing-file index
// from the Distribution-owned physical Stripe/Version snapshot.
func (layer *Orchestration) refreshMissingFileStates(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	metrics, err := layer.distribution.GetMetrics(distribution.GetMetricsRequest{Context: ctx, IncludeDetails: true})
	if err != nil {
		return fmt.Errorf("get Distribution metrics: %w", err)
	}
	objects := make(map[shared.ObjectID]distribution.ObjectMetrics, len(metrics.Objects))
	for _, object := range metrics.Objects {
		objects[object.ObjectID] = object
	}
	group, lockErr := layer.lockAllObjects(objectLockShared)
	if lockErr != nil {
		return lockErr
	}
	layer.rebuildMissingLogicalFileStates(objects)
	group.Unlock()
	return nil
}

// GetMetrics returns Orchestration-owned logical operation and availability metrics.
// Logical missing-file state is derived from Distribution's Stripe/Version snapshot.
func (layer *Orchestration) GetMetrics(request GetMetricsRequest) (response GetMetricsResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("GetMetrics", started, err) }()
	if request.Context == nil {
		return response, fmt.Errorf("context is required")
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	if layer.metrics == nil {
		return response, fmt.Errorf("metrics collector is not initialized")
	}

	layer.metrics.mu.RLock()
	defer layer.metrics.mu.RUnlock()
	if !layer.metrics.snapshotReady {
		return response, fmt.Errorf("metrics snapshot is not initialized")
	}
	response.RuntimeMemory = layer.metrics.runtimeMemory
	response.RecoverableMissingFileCount = layer.metrics.runtimeMemory.RecoverableMissingFiles
	response.UnrecoverableMissingFileCount = layer.metrics.runtimeMemory.UnrecoverableMissingFiles
	if request.SummaryOnly {
		return response, nil
	}
	response.CleanupCandidates = append([]CleanupCandidateMetrics(nil), layer.metrics.cleanupCandidateSnapshot...)
	response.Operations, response.ReadErrors = layer.metrics.snapshotLocked()
	return response, nil
}

// refreshMetricsSnapshot rebuilds the retained state snapshot at a mutation
// boundary. GetMetrics itself only copies this snapshot and never traverses
// Namespace, Cache, Distribution, or Cleanup inventory.
func (layer *Orchestration) refreshMetricsSnapshot(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	distributionMetrics, err := layer.distribution.GetMetrics(distribution.GetMetricsRequest{
		Context: ctx, IncludeDetails: true,
	})
	if err != nil {
		return fmt.Errorf("get Distribution metrics: %w", err)
	}
	objectMetrics := make(map[shared.ObjectID]distribution.ObjectMetrics, len(distributionMetrics.Objects))
	for _, object := range distributionMetrics.Objects {
		objectMetrics[object.ObjectID] = object
	}
	group, err := layer.lockAllObjects(objectLockShared)
	if err != nil {
		return err
	}
	layer.rebuildMissingLogicalFileStates(objectMetrics)
	memory := layer.runtimeMemorySnapshotLocked()
	fileMetrics := layer.captureFileRuntimeMetrics()
	group.Unlock()

	if err := layer.rebuildCleanupCandidateQueue(ctx); err != nil {
		return fmt.Errorf("rebuild Cleanup candidate snapshot: %w", err)
	}
	layer.metrics.mu.RLock()
	candidates := append([]CleanupCandidateMetrics(nil), layer.metrics.cleanupCandidateSnapshot...)
	layer.metrics.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, candidate := range candidates {
		memory.CleanupCandidateFileCount += candidate.FileCount
		memory.CleanupCandidateFileBytes += candidate.FileBytes
		memory.CleanupCandidateReclaimableBytes += candidate.ReclaimableBytes
	}
	layer.cleanupCandidateMu.Lock()
	memory.CleanupCandidateCount = uint64(len(layer.cleanupCandidates))
	layer.cleanupCandidateMu.Unlock()

	layer.metrics.mu.Lock()
	layer.metrics.runtimeMemory = memory
	layer.metrics.fileRuntimeMetrics = fileMetrics
	layer.metrics.runtimeContributions = make(map[string]runtimeMetricsContribution, len(fileMetrics)*3+7)
	seed := func(sourceID string, values RuntimeMemoryMetrics) {
		layer.metrics.runtimeContributions[sourceID] = runtimeMetricsContribution{revision: 1, eventID: "initial:" + sourceID, values: values}
	}
	seed("namespace", RuntimeMemoryMetrics{NamespaceObjectCount: memory.NamespaceObjectCount, HeaderIndexEntries: memory.HeaderIndexEntries, DirectoryEntryCount: memory.DirectoryEntryCount, SymlinkTargetBytes: memory.SymlinkTargetBytes})
	seed("deletion-queue", RuntimeMemoryMetrics{DeletionQueueEntries: memory.DeletionQueueEntries})
	seed("cleanup-candidates", RuntimeMemoryMetrics{CleanupCandidateCount: memory.CleanupCandidateCount, CleanupCandidateFileCount: memory.CleanupCandidateFileCount, CleanupCandidateFileBytes: memory.CleanupCandidateFileBytes, CleanupCandidateReclaimableBytes: memory.CleanupCandidateReclaimableBytes})
	seed("writeback-queue", RuntimeMemoryMetrics{WritebackQueueEntries: memory.WritebackQueueEntries})
	seed("protected-objects", RuntimeMemoryMetrics{ProtectedObjectEntries: memory.ProtectedObjectEntries})
	seed("initialization-warnings", RuntimeMemoryMetrics{InitializationWarnings: memory.InitializationWarnings})
	seed("distribution-missing-files", RuntimeMemoryMetrics{RecoverableMissingFiles: memory.RecoverableMissingFiles, UnrecoverableMissingFiles: memory.UnrecoverableMissingFiles})
	for objectID, values := range fileMetrics {
		key := objectID.String()
		seed("file-cache:"+key, RuntimeMemoryMetrics{StripeCacheEntries: values.StripeCacheEntries, StripeCacheDataBytes: values.StripeCacheDataBytes})
		seed("file-zero-ranges:"+key, RuntimeMemoryMetrics{ZeroStripeRangeCount: values.ZeroStripeRangeCount})
		seed("file-cache-locks:"+key, RuntimeMemoryMetrics{StripeCacheLockEntries: values.StripeCacheLockEntries})
	}
	aggregate, ok := aggregateRuntimeContributions(layer.metrics.runtimeContributions)
	if !ok {
		layer.metrics.mu.Unlock()
		return fmt.Errorf("initial Metrics contributions overflow uint64")
	}
	layer.metrics.runtimeMemory = aggregate
	layer.metrics.runtimeRevision = 1
	layer.metrics.cleanupCandidateSnapshot = append([]CleanupCandidateMetrics(nil), candidates...)
	layer.metrics.snapshotReady = true
	layer.metrics.mu.Unlock()
	return nil
}

func (layer *Orchestration) runtimeMemorySnapshotLocked() RuntimeMemoryMetrics {
	var result RuntimeMemoryMetrics
	result.NamespaceObjectCount = uint64(layer.objectCount())
	result.HeaderIndexEntries = uint64(layer.headerCount())
	result.DeletionQueueEntries = uint64(layer.deletionCount())
	layer.cleanupCandidateMu.Lock()
	result.CleanupCandidateCount = uint64(len(layer.cleanupCandidates))
	layer.cleanupCandidateMu.Unlock()
	result.WritebackQueueEntries = layer.writebackQueueLength()
	result.ProtectedObjectEntries = uint64(layer.protectedCount())
	result.InitializationWarnings = uint64(layer.initializationWarningCount())
	layer.metrics.mu.RLock()
	result.RecoverableMissingFiles = uint64(len(layer.metrics.recoverableMissingFiles))
	result.UnrecoverableMissingFiles = uint64(len(layer.metrics.unrecoverableMissingFiles))
	layer.metrics.mu.RUnlock()
	seenFiles := make(map[shared.ObjectID]struct{})
	for _, object := range layer.snapshotObjects() {
		result.DirectoryEntryCount += uint64(len(object.children))
		result.SymlinkTargetBytes += uint64(len(object.linkTarget))
		if object.file == nil {
			continue
		}
		if _, exists := seenFiles[object.file.objectID]; exists {
			continue
		}
		seenFiles[object.file.objectID] = struct{}{}
		object.file.mu.RLock()
		object.file.stripeCacheMu.Lock()
		result.StripeCacheEntries += uint64(len(object.file.stripeCache))
		result.ZeroStripeRangeCount += uint64(len(object.file.zeroStripeRanges))
		for _, entry := range object.file.stripeCache {
			if entry != nil {
				result.StripeCacheDataBytes += uint64(len(entry.data))
			}
		}
		object.file.stripeCacheMu.Unlock()
		result.StripeCacheLockEntries += stripeCacheLockEntryCount(object.file)
		object.file.mu.RUnlock()
	}
	return result
}

// MetricsMutation: distribution-state-changed
func (layer *Orchestration) rebuildMissingLogicalFileStates(
	distributionObjects map[shared.ObjectID]distribution.ObjectMetrics,
) {
	recoverableFiles := make(map[shared.ObjectID]struct{})
	unrecoverableFiles := make(map[shared.ObjectID]struct{})
	reachableFiles := make(map[shared.ObjectID]struct{})
	queue := []*runtimeObject{layer.rootObject()}
	visited := make(map[shared.ObjectID]struct{})
	for len(queue) > 0 {
		object := queue[0]
		queue = queue[1:]
		if object == nil || object.header.Deleted {
			continue
		}
		if _, exists := visited[object.header.ObjectID]; exists {
			continue
		}
		visited[object.header.ObjectID] = struct{}{}
		switch object.header.Kind {
		case objectKindFile:
			reachableFiles[object.header.ObjectID] = struct{}{}
		case objectKindHardLink:
			if object.file != nil {
				reachableFiles[object.file.objectID] = struct{}{}
			}
		case objectKindDirectory:
			for _, child := range object.children {
				queue = append(queue, child)
			}
		}
	}

	for objectID := range reachableFiles {
		object := layer.getObject(objectID)
		if object == nil || object.file == nil {
			continue
		}
		missing, recoverable := logicalFileMissingState(object.file.header, distributionObjects[objectID])
		if !missing {
			continue
		}
		if recoverable {
			recoverableFiles[objectID] = struct{}{}
		} else {
			unrecoverableFiles[objectID] = struct{}{}
		}
	}
	layer.metrics.mu.Lock()
	layer.metrics.recoverableMissingFiles = recoverableFiles
	layer.metrics.unrecoverableMissingFiles = unrecoverableFiles
	layer.metrics.mu.Unlock()
	layer.metrics.updateRuntimeSource("distribution-missing-files", "distribution-state-changed", func(memory *RuntimeMemoryMetrics) {
		memory.RecoverableMissingFiles = uint64(len(recoverableFiles))
		memory.UnrecoverableMissingFiles = uint64(len(unrecoverableFiles))
	})
}

func (layer *Orchestration) captureFileRuntimeMetrics() map[shared.ObjectID]RuntimeMemoryMetrics {
	result := make(map[shared.ObjectID]RuntimeMemoryMetrics)
	for _, object := range layer.snapshotObjects() {
		if object.file == nil {
			continue
		}
		file := object.file
		if _, exists := result[file.objectID]; exists {
			continue
		}
		file.mu.RLock()
		file.stripeCacheMu.Lock()
		value := RuntimeMemoryMetrics{
			StripeCacheEntries: uint64(len(file.stripeCache)), ZeroStripeRangeCount: uint64(len(file.zeroStripeRanges)),
		}
		for _, entry := range file.stripeCache {
			if entry != nil {
				value.StripeCacheDataBytes += uint64(len(entry.data))
			}
		}
		file.stripeCacheMu.Unlock()
		value.StripeCacheLockEntries = stripeCacheLockEntryCount(file)
		file.mu.RUnlock()
		result[file.objectID] = value
	}
	return result
}

// MetricsMutation: stripe-cache-entry-changed
// MetricsMutation: zero-range-changed
// MetricsMutation: cache-lock-changed
func (layer *Orchestration) updateFileRuntimeMetrics(objectID shared.ObjectID) {
	if layer.metrics == nil {
		return
	}
	object := layer.getObject(objectID)
	if object == nil || object.file == nil {
		return
	}
	file := object.file
	file.mu.RLock()
	file.stripeCacheMu.Lock()
	value := RuntimeMemoryMetrics{
		StripeCacheEntries: uint64(len(file.stripeCache)), ZeroStripeRangeCount: uint64(len(file.zeroStripeRanges)),
	}
	for _, entry := range file.stripeCache {
		if entry != nil {
			value.StripeCacheDataBytes += uint64(len(entry.data))
		}
	}
	file.stripeCacheMu.Unlock()
	value.StripeCacheLockEntries = stripeCacheLockEntryCount(file)
	file.mu.RUnlock()
	layer.metrics.replaceFileRuntimeMetrics(file.objectID, value)
}

func stripeCacheLockEntryCount(file *runtimeFile) uint64 {
	file.stripeLockSetMu.Lock()
	set := file.stripeLockSet
	file.stripeLockSetMu.Unlock()
	if set == nil {
		return 0
	}
	set.mu.Lock()
	count := uint64(len(set.locks))
	set.mu.Unlock()
	return count
}

func logicalFileMissingState(fileHeader header, metrics distribution.ObjectMetrics) (missing, recoverable bool) {
	first, err := geometryFor(fileHeader, 0)
	if err != nil {
		return true, false
	}
	expectedStripes := uint64(1)
	if fileHeader.Size > first.Capacity {
		if first.Layout.Type == distribution.LayoutMirror || fileHeader.Layout.ChunkSize == 0 {
			return true, false
		}
		regularCapacity := uint64(fileHeader.Layout.ChunkSize) * uint64(first.Layout.NumChunks)
		if regularCapacity == 0 {
			return true, false
		}
		remaining := fileHeader.Size - first.Capacity
		expectedStripes += 1 + (remaining-1)/regularCapacity
	}
	byStripe := make(map[storage.StripeID][]distribution.StripeVersionMetrics)
	for _, stripe := range metrics.Stripes {
		byStripe[stripe.StripeID] = append(byStripe[stripe.StripeID], stripe)
	}
	for stripeID := uint64(0); stripeID < expectedStripes; stripeID++ {
		versions := byStripe[storage.StripeID(stripeID)]
		var current *distribution.StripeVersionMetrics
		for i := range versions {
			if versions[i].Current {
				current = &versions[i]
				break
			}
		}
		if current == nil {
			for i := range versions {
				if versions[i].Recoverable && !versions[i].Invalid {
					return true, true
				}
			}
			return true, false
		}
		if current.PresentChunkCount < current.ExpectedChunkCount || len(current.MissingChunkIndexes) > 0 || current.Corrupted {
			missing = true
			if !current.Recoverable {
				return true, false
			}
			recoverable = true
		}
	}
	return missing, recoverable
}

func (layer *Orchestration) cleanupCandidateMetrics(ctx context.Context) ([]CleanupCandidateMetrics, error) {
	layer.cleanupCandidateMu.Lock()
	queued := make([]cleanupCandidateKey, 0, len(layer.cleanupCandidates))
	for candidate := range layer.cleanupCandidates {
		queued = append(queued, candidate)
	}
	layer.cleanupCandidateMu.Unlock()

	type metricKey struct {
		method distribution.CleanupMethod
		drive  int
	}
	byDrive := make(map[metricKey]*CleanupCandidateMetrics)
	byObject := make(map[shared.ObjectID][]cleanupCandidateKey)
	for _, candidate := range queued {
		byObject[candidate.objectID] = append(byObject[candidate.objectID], candidate)
	}
	objectIDs := make([]shared.ObjectID, 0, len(byObject))
	for objectID := range byObject {
		objectIDs = append(objectIDs, objectID)
	}
	sort.Slice(objectIDs, func(i, j int) bool { return objectIDs[i].String() < objectIDs[j].String() })
	for _, objectID := range objectIDs {
		object := layer.getObject(objectID)
		if object == nil || object.header.Deleted {
			continue
		}
		if object.file != nil {
			object.file.mu.RLock()
		}
		eligible, err := layer.cleanupCandidatesForObjectLocked(ctx, objectID, object)
		if err != nil {
			if object.file != nil {
				object.file.mu.RUnlock()
			}
			return nil, err
		}
		inventory, err := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: objectID})
		if object.file != nil {
			object.file.mu.RUnlock()
		}
		if err != nil {
			return nil, err
		}
		for _, candidate := range byObject[objectID] {
			if _, stillEligible := eligible[candidate]; !stillEligible {
				continue
			}
			for _, version := range inventory.Versions {
				if version.StripeID != candidate.stripeID || version.Version != candidate.version {
					continue
				}
				for _, location := range version.Locations {
					if location.IOIndex != candidate.ioIndex {
						continue
					}
					key := metricKey{method: candidate.method, drive: candidate.ioIndex}
					metric := byDrive[key]
					if metric == nil {
						metric = &CleanupCandidateMetrics{Method: candidate.method, DriveIndex: candidate.ioIndex}
						byDrive[key] = metric
					}
					metric.FileCount++
					metric.FileBytes += location.SizeBytes
					if candidate.method == distribution.CleanupMethodDeleteOldVersion {
						metric.ReclaimableBytes += location.SizeBytes
					}
				}
			}
		}
	}
	result := make([]CleanupCandidateMetrics, 0, len(byDrive))
	for _, metric := range byDrive {
		result = append(result, *metric)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].DriveIndex != result[j].DriveIndex {
			return result[i].DriveIndex < result[j].DriveIndex
		}
		return result[i].Method < result[j].Method
	})
	return result, nil
}
