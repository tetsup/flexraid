package orchestration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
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

type runtimeMetricsSources struct {
	mu                       sync.RWMutex
	initialSnapshotComplete  bool
	contributions            map[string]RuntimeMemoryMetrics
	cleanupCandidateSnapshot []CleanupCandidateMetrics
	pendingEvents            []metrics.Event
	dispatching              bool
	bootstrapping            bool
	activeObjectLockGroups   int
}

func newRuntimeMetricsSources() *runtimeMetricsSources {
	return &runtimeMetricsSources{
		contributions: make(map[string]RuntimeMemoryMetrics),
	}
}

// [MetricsPublishOutsideSourceLock]
// updateRuntimeSource captures the source-owned contribution and immutable event
// payload at the mutation boundary. Events are appended in the same critical
// section as the source update, then published by a single FIFO drainer outside
// the source lock.
func (layer *Orchestration) updateRuntimeSource(sourceID string, mutationID metrics.MutationID, update func(*RuntimeMemoryMetrics)) {
	if layer.metrics == nil {
		return
	}
	switch mutationID {
	case metrics.MutationStripeCacheEntryChanged, metrics.MutationSymlinkTargetChanged, metrics.MutationProtectedObjectChanged, metrics.MutationInitializationWarningChanged, metrics.MutationDeletionQueueEntryChanged, metrics.MutationWritebackQueueEntryChanged:
		if layer.logger != nil {
			layer.logger.Error("reject identity-derived Metrics aggregate update", "source_id", sourceID, "mutation_id", mutationID)
		}
		return
	}
	layer.metrics.mu.Lock()
	next := layer.metrics.contributions[sourceID]
	update(&next)
	layer.metrics.contributions[sourceID] = next
	if layer.metricsPublisher == nil && !layer.metrics.bootstrapping {
		layer.metrics.mu.Unlock()
		return
	}
	var candidates []CleanupCandidateMetrics
	if mutationID == metrics.MutationCleanupCandidateChanged {
		candidates = append([]CleanupCandidateMetrics(nil), layer.metrics.cleanupCandidateSnapshot...)
	}
	event, err := runtimeContributionEvent(sourceID, mutationID, next, candidates)
	if err != nil {
		layer.metrics.mu.Unlock()
		if layer.logger != nil {
			layer.logger.Error("build runtime Metrics event", "source_id", sourceID, "error", err)
		}
		return
	}
	if event != nil {
		layer.metrics.pendingEvents = append(layer.metrics.pendingEvents, event)
	}
	startDispatch := layer.metricsPublisher != nil && layer.metrics.activeObjectLockGroups == 0 && len(layer.metrics.pendingEvents) > 0 && !layer.metrics.dispatching
	if startDispatch {
		layer.metrics.dispatching = true
	}
	layer.metrics.mu.Unlock()
	if startDispatch {
		layer.drainRuntimeMetricsEvents()
	}
}

// enqueueRuntimeFactEventLocked appends an immutable identity fact while the
// mutation owner's map lock is still held. The Object lock group drains only after all owner locks are released.
func (layer *Orchestration) enqueueRuntimeFactEventLocked(event metrics.Event) {
	if layer.metrics == nil || event == nil {
		return
	}
	layer.metrics.mu.Lock()
	defer layer.metrics.mu.Unlock()
	if layer.metricsPublisher == nil && !layer.metrics.bootstrapping {
		return
	}
	layer.metrics.pendingEvents = append(layer.metrics.pendingEvents, event)
}

// enqueueDirectoryEntryFact captures a Namespace binding while its parent
// Object lock is held. objectLockGroup.Unlock drains it after releasing owners.
func (layer *Orchestration) enqueueDirectoryEntryFact(parent *runtimeObject, name string, object *runtimeObject, present bool) {
	if layer.metrics == nil || parent == nil || object == nil {
		return
	}
	event := metrics.OrchestrationDirectoryEntryChanged{
		DirectoryEntryIdentity: metrics.DirectoryEntryIdentity{ParentID: parent.header.ObjectID, Name: name, ObjectID: object.header.ObjectID, ObjectKind: object.header.Kind},
		Present:                present,
	}
	layer.metrics.mu.Lock()
	defer layer.metrics.mu.Unlock()
	if layer.metricsPublisher == nil && !layer.metrics.bootstrapping {
		return
	}
	layer.metrics.pendingEvents = append(layer.metrics.pendingEvents, event)
}

// enqueueSymlinkTargetFact captures the target length for one Symlink identity.
// Removal deliberately carries no length: the Reducer subtracts its retained value.
func (layer *Orchestration) enqueueSymlinkTargetFact(objectID shared.ObjectID, targetBytes uint64, present bool) {
	layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationSymlinkTargetChanged{ObjectID: objectID, TargetBytes: targetBytes, Present: present})
}

func (layer *Orchestration) dispatchPendingRuntimeMetricsEvents() {
	if layer.metrics == nil {
		return
	}
	layer.metrics.mu.Lock()
	if layer.metricsPublisher == nil || layer.metrics.bootstrapping || layer.metrics.activeObjectLockGroups != 0 || layer.metrics.dispatching || len(layer.metrics.pendingEvents) == 0 {
		layer.metrics.mu.Unlock()
		return
	}
	layer.metrics.dispatching = true
	layer.metrics.mu.Unlock()
	layer.drainRuntimeMetricsEvents()
}

func (layer *Orchestration) drainRuntimeMetricsEvents() {
	if layer.metrics == nil {
		return
	}
	for {
		layer.metrics.mu.Lock()
		if len(layer.metrics.pendingEvents) == 0 || layer.metricsPublisher == nil {
			layer.metrics.dispatching = false
			layer.metrics.mu.Unlock()
			return
		}
		event := layer.metrics.pendingEvents[0]
		layer.metrics.pendingEvents[0] = nil
		layer.metrics.pendingEvents = layer.metrics.pendingEvents[1:]
		publisher := layer.metricsPublisher
		layer.metrics.mu.Unlock()
		if publisher == nil {
			continue
		}
		if err := publisher.Publish(context.Background(), event); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) && layer.logger != nil {
			layer.logger.Error("publish Metrics event failed", "event", event.Kind(), "error", err)
		}
	}
}

func metricsCleanupMethod(method distribution.CleanupMethod) (metrics.CleanupMethod, error) {
	switch method {
	case distribution.CleanupMethodDeleteOldVersion:
		return metrics.CleanupMethodDeleteOldVersion, nil
	case distribution.CleanupMethodPreserveAbnormal:
		return metrics.CleanupMethodPreserveAbnormal, nil
	default:
		return 0, fmt.Errorf("unknown Distribution cleanup method %d", method)
	}
}

// runtimeContributionEvent converts a captured source contribution into its
// typed replacement patch. Candidate details are passed as a detached snapshot
// so event construction never reacquires the source lock.
func runtimeContributionEvent(sourceID string, mutationID metrics.MutationID, value RuntimeMemoryMetrics, candidates []CleanupCandidateMetrics) (metrics.Event, error) {
	switch mutationID {
	case metrics.MutationSymlinkTargetChanged:
		return nil, fmt.Errorf("Symlink target metrics require an ObjectID fact event")
	case metrics.MutationStripeCacheEntryChanged:
		separator := strings.IndexByte(sourceID, ':')
		if separator < 0 {
			return nil, nil
		}
		objectID, err := shared.ParseObjectID(sourceID[separator+1:])
		if err != nil {
			return nil, err
		}
		return metrics.StripeCacheContributionChanged{ObjectID: objectID, Revision: 1, Contribution: metrics.StripeCacheContribution{StripeCacheEntries: value.StripeCacheEntries, StripeCacheDataBytes: value.StripeCacheDataBytes}}, nil
	case metrics.MutationCleanupCandidateChanged:
		details := make([]metrics.CleanupCandidate, 0, len(candidates))
		for _, candidate := range candidates {
			method, err := metricsCleanupMethod(candidate.Method)
			if err != nil {
				return nil, fmt.Errorf("convert cleanup candidate method: %w", err)
			}
			details = append(details, metrics.CleanupCandidate{Method: method, DriveIndex: candidate.DriveIndex, FileCount: candidate.FileCount, FileBytes: candidate.FileBytes, ReclaimableBytes: candidate.ReclaimableBytes})
		}
		return metrics.CleanupCandidateContributionChanged{Contribution: metrics.CleanupCandidateContribution{CleanupCandidateCount: value.CleanupCandidateCount, CleanupCandidateFileCount: value.CleanupCandidateFileCount, CleanupCandidateFileBytes: value.CleanupCandidateFileBytes, CleanupCandidateReclaimableBytes: value.CleanupCandidateReclaimableBytes}, CleanupCandidates: details}, nil
	default:
		return nil, nil
	}
}

func (layer *Orchestration) removeFileRuntimeMetrics(file *runtimeFile) {
	if file == nil {
		return
	}
	file.stripeCacheMu.Lock()
	file.stripeCacheRevision++
	event := metrics.StripeCacheContributionChanged{ObjectID: file.objectID, Revision: file.stripeCacheRevision}
	file.stripeCacheMu.Unlock()
	layer.enqueueRuntimeFactEventLocked(event)
	layer.dispatchPendingRuntimeMetricsEvents()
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
	duration := time.Since(started)
	layer.publishMetricsEvent(context.Background(), metrics.OperationCompleted{
		Name: metrics.OperationName(name), Duration: duration,
		Success: err == nil, ErrorType: func() string {
			if err == nil {
				return ""
			}
			return metricErrorType(err)
		}(),
	})
}

func (layer *Orchestration) recordOperation(name string, started time.Time, err error) {
	if layer.trace != nil {
		layer.trace.Record("Orchestration."+name, started, err)
	}
	duration := time.Since(started)
	layer.publishMetricsEvent(context.Background(), metrics.OperationCompleted{
		Name: metrics.OperationName(name), Duration: duration,
		Success: err == nil, ErrorType: func() string {
			if err == nil {
				return ""
			}
			return metricErrorType(err)
		}(),
	})
}

func (layer *Orchestration) recordReadError(objectID shared.ObjectID, err error) {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	errorType := metricErrorType(err)
	layer.publishMetricsEvent(context.Background(), metrics.ReadErrorObserved{
		ObjectID: objectID, ErrorType: errorType,
	})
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

func runtimeMetricsFromAggregate(runtime metrics.RuntimeAggregate) RuntimeMemoryMetrics {
	return RuntimeMemoryMetrics{
		NamespaceObjectCount:             runtime.NamespaceObjectCount,
		HeaderIndexEntries:               runtime.HeaderIndexEntries,
		DirectoryEntryCount:              runtime.DirectoryEntryCount,
		StripeCacheEntries:               runtime.StripeCacheEntries,
		StripeCacheLockEntries:           runtime.StripeCacheLockEntries,
		StripeCacheDataBytes:             runtime.StripeCacheDataBytes,
		ZeroStripeRangeCount:             runtime.ZeroStripeRangeCount,
		SymlinkTargetBytes:               runtime.SymlinkTargetBytes,
		DeletionQueueEntries:             runtime.DeletionQueueEntries,
		CleanupCandidateCount:            runtime.CleanupCandidateCount,
		CleanupCandidateFileCount:        runtime.CleanupCandidateFileCount,
		CleanupCandidateFileBytes:        runtime.CleanupCandidateFileBytes,
		CleanupCandidateReclaimableBytes: runtime.CleanupCandidateReclaimableBytes,
		WritebackQueueEntries:            runtime.WritebackQueueEntries,
		ProtectedObjectEntries:           runtime.ProtectedObjectEntries,
		InitializationWarnings:           runtime.InitializationWarnings,
		RecoverableMissingFiles:          runtime.RecoverableMissingFiles,
		UnrecoverableMissingFiles:        runtime.UnrecoverableMissingFiles,
	}
}

func (layer *Orchestration) GetMetrics(request GetMetricsRequest) (response GetMetricsResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("GetMetrics", started, err) }()
	if request.Context == nil {
		return response, fmt.Errorf("context is required")
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	if request.SummaryOnly {
		reader, ok := layer.metricsPublisher.(interface {
			GetRuntimeAggregate() (metrics.RuntimeAggregate, error)
		})
		if !ok {
			return response, fmt.Errorf("metrics event reducer is not initialized")
		}
		runtime, snapshotErr := reader.GetRuntimeAggregate()
		if snapshotErr != nil {
			return response, snapshotErr
		}
		response.RuntimeMemory = runtimeMetricsFromAggregate(runtime)
		response.RecoverableMissingFileCount = runtime.RecoverableMissingFiles
		response.UnrecoverableMissingFileCount = runtime.UnrecoverableMissingFiles
		return response, nil
	}
	snapshotReader, ok := layer.metricsPublisher.(interface {
		GetSnapshot() (metrics.MetricsSnapshot, error)
	})
	if !ok {
		return response, fmt.Errorf("metrics event reducer does not expose diagnostics")
	}
	snapshot, snapshotErr := snapshotReader.GetSnapshot()
	if snapshotErr != nil {
		return response, snapshotErr
	}
	response.RuntimeMemory = runtimeMetricsFromAggregate(snapshot.Runtime)
	response.RecoverableMissingFileCount = snapshot.Runtime.RecoverableMissingFiles
	response.UnrecoverableMissingFileCount = snapshot.Runtime.UnrecoverableMissingFiles
	response.CleanupCandidates = make([]CleanupCandidateMetrics, 0, len(snapshot.CleanupCandidates))
	for _, candidate := range snapshot.CleanupCandidates {
		method := distribution.CleanupMethodDeleteOldVersion
		if candidate.Method == metrics.CleanupMethodPreserveAbnormal {
			method = distribution.CleanupMethodPreserveAbnormal
		}
		response.CleanupCandidates = append(response.CleanupCandidates, CleanupCandidateMetrics{Method: method, DriveIndex: candidate.DriveIndex, FileCount: candidate.FileCount, FileBytes: candidate.FileBytes, ReclaimableBytes: candidate.ReclaimableBytes})
	}
	response.Operations = make(map[string]OperationMetrics, len(snapshot.Operations))
	for name, operation := range snapshot.Operations {
		response.Operations[string(name)] = OperationMetrics{SuccessCount: operation.SuccessCount, FailureCount: operation.FailureCount, TotalDuration: operation.TotalDuration, Recent: RecentOperationMetrics{ProcessedCount: operation.Recent.ProcessedCount, SuccessCount: operation.Recent.SuccessCount, FailureCount: operation.Recent.FailureCount, TotalDuration: operation.Recent.TotalDuration, MaxDuration: operation.Recent.MaxDuration, ErrorTypes: operation.Recent.ErrorTypes}}
	}
	response.ReadErrors = ReadErrorMetrics{OccurrenceCount: snapshot.ReadErrors.OccurrenceCount, UniqueObjectCount: snapshot.ReadErrors.UniqueObjectCount, ByObject: make([]ObjectReadErrorMetrics, len(snapshot.ReadErrors.ByObject)), Recent: RecentReadErrorMetrics{OccurrenceCount: snapshot.ReadErrors.Recent.OccurrenceCount, UniqueObjectCount: snapshot.ReadErrors.Recent.UniqueObjectCount, ErrorTypes: snapshot.ReadErrors.Recent.ErrorTypes}}
	for index, item := range snapshot.ReadErrors.ByObject {
		response.ReadErrors.ByObject[index] = ObjectReadErrorMetrics{ObjectID: item.ObjectID, OccurrenceCount: item.OccurrenceCount}
	}
	return response, nil
}

// initializeRuntimeMetricSources captures one consistent initial set of source contributions.
// Subsequent changes are published as typed events; GetMetrics reads only the reducer.
func (layer *Orchestration) initializeRuntimeMetricSources(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	layer.metrics.mu.RLock()
	initialized := layer.metrics.initialSnapshotComplete
	layer.metrics.mu.RUnlock()
	if initialized || layer.metricsPublisher != nil {
		return fmt.Errorf("initial Runtime Metrics sources are already initialized or published")
	}
	group, err := layer.lockAllObjects(objectLockShared)
	if err != nil {
		return err
	}
	memory := layer.captureInitialRuntimeMetricsLocked()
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
	layer.metrics.contributions = make(map[string]RuntimeMemoryMetrics, len(fileMetrics)*3+7)
	layer.metrics.initialSnapshotComplete = false
	seed := func(sourceID string, values RuntimeMemoryMetrics) {
		layer.metrics.contributions[sourceID] = values
	}
	seed("namespace", RuntimeMemoryMetrics{})
	seed("deletion-queue", RuntimeMemoryMetrics{})
	seed("cleanup-candidates", RuntimeMemoryMetrics{CleanupCandidateCount: memory.CleanupCandidateCount, CleanupCandidateFileCount: memory.CleanupCandidateFileCount, CleanupCandidateFileBytes: memory.CleanupCandidateFileBytes, CleanupCandidateReclaimableBytes: memory.CleanupCandidateReclaimableBytes})
	seed("writeback-queue", RuntimeMemoryMetrics{})
	for objectID, values := range fileMetrics {
		key := objectID.String()
		seed("file-cache:"+key, RuntimeMemoryMetrics{StripeCacheEntries: values.StripeCacheEntries, StripeCacheDataBytes: values.StripeCacheDataBytes})
		seed("file-zero-ranges:"+key, RuntimeMemoryMetrics{})
		seed("file-cache-locks:"+key, RuntimeMemoryMetrics{StripeCacheLockEntries: values.StripeCacheLockEntries})
	}
	layer.metrics.cleanupCandidateSnapshot = append([]CleanupCandidateMetrics(nil), candidates...)
	layer.metrics.initialSnapshotComplete = true
	layer.metrics.mu.Unlock()
	return nil
}

func (layer *Orchestration) captureInitialRuntimeMetricsLocked() RuntimeMemoryMetrics {
	var result RuntimeMemoryMetrics
	layer.cleanupCandidateMu.Lock()
	result.CleanupCandidateCount = uint64(len(layer.cleanupCandidates))
	layer.cleanupCandidateMu.Unlock()
	return result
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
		value := RuntimeMemoryMetrics{StripeCacheEntries: uint64(len(file.stripeCache))}
		for _, entry := range file.stripeCache {
			if entry != nil {
				value.StripeCacheDataBytes += uint64(len(entry.data))
			}
		}
		file.stripeCacheEntries = value.StripeCacheEntries
		file.stripeCacheDataBytes = value.StripeCacheDataBytes
		if file.stripeCacheRevision == 0 {
			file.stripeCacheRevision = 1
		}
		file.stripeCacheMu.Unlock()
		value.StripeCacheLockEntries = stripeCacheLockEntryCount(file)
		file.mu.RUnlock()
		result[file.objectID] = value
	}
	return result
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

// removeZeroStripeRangeLocked changes only the containing range and captures its
// identity transition. It does not rebuild or recount the complete range set.
func (layer *Orchestration) removeZeroStripeRangeLocked(file *runtimeFile, stripeID uint64, group *objectLockGroup) {
	if file == nil {
		return
	}
	for index, item := range file.zeroStripeRanges {
		if stripeID < item.start || stripeID > item.end {
			continue
		}
		updated := make([]stripeRange, 0, len(file.zeroStripeRanges)+1)
		updated = append(updated, file.zeroStripeRanges[:index]...)
		if item.start < stripeID {
			updated = append(updated, stripeRange{start: item.start, end: stripeID - 1})
		}
		if stripeID < item.end {
			updated = append(updated, stripeRange{start: stripeID + 1, end: item.end})
		}
		updated = append(updated, file.zeroStripeRanges[index+1:]...)
		file.zeroStripeRanges = updated
		event := metrics.OrchestrationZeroStripeRangeChanged{ObjectID: file.objectID, Range: metrics.ZeroStripeRangeIdentity{Start: item.start, End: item.end}, Present: false}
		if group != nil {
			group.addMetricsEvent(event)
		} else {
			layer.enqueueRuntimeFactEventLocked(event)
		}
		if item.start < stripeID {
			left := metrics.ZeroStripeRangeIdentity{Start: item.start, End: stripeID - 1}
			added := metrics.OrchestrationZeroStripeRangeChanged{ObjectID: file.objectID, Range: left, Present: true}
			if group != nil {
				group.addMetricsEvent(added)
			} else {
				layer.enqueueRuntimeFactEventLocked(added)
			}
		}
		if stripeID < item.end {
			right := metrics.ZeroStripeRangeIdentity{Start: stripeID + 1, End: item.end}
			added := metrics.OrchestrationZeroStripeRangeChanged{ObjectID: file.objectID, Range: right, Present: true}
			if group != nil {
				group.addMetricsEvent(added)
			} else {
				layer.enqueueRuntimeFactEventLocked(added)
			}
		}
		return
	}
}

// replaceZeroStripeRangesLocked captures only the range identities changed by a
// committed range-set mutation. The caller holds file.mu; the Object lock group
// publishes the immutable facts after all owner locks have been released.
func (layer *Orchestration) replaceZeroStripeRangesLocked(file *runtimeFile, next []stripeRange, group *objectLockGroup) {
	if file == nil {
		return
	}
	previous := make(map[metrics.ZeroStripeRangeIdentity]struct{}, len(file.zeroStripeRanges))
	for _, item := range file.zeroStripeRanges {
		previous[metrics.ZeroStripeRangeIdentity{Start: item.start, End: item.end}] = struct{}{}
	}
	updated := make(map[metrics.ZeroStripeRangeIdentity]struct{}, len(next))
	for _, item := range next {
		updated[metrics.ZeroStripeRangeIdentity{Start: item.start, End: item.end}] = struct{}{}
	}
	removed := make([]metrics.ZeroStripeRangeIdentity, 0)
	added := make([]metrics.ZeroStripeRangeIdentity, 0)
	for identity := range previous {
		if _, exists := updated[identity]; !exists {
			removed = append(removed, identity)
		}
	}
	for identity := range updated {
		if _, exists := previous[identity]; !exists {
			added = append(added, identity)
		}
	}
	sort.Slice(removed, func(i, j int) bool {
		if removed[i].Start != removed[j].Start {
			return removed[i].Start < removed[j].Start
		}
		return removed[i].End < removed[j].End
	})
	sort.Slice(added, func(i, j int) bool {
		if added[i].Start != added[j].Start {
			return added[i].Start < added[j].Start
		}
		return added[i].End < added[j].End
	})
	file.zeroStripeRanges = next
	for _, identity := range removed {
		event := metrics.OrchestrationZeroStripeRangeChanged{ObjectID: file.objectID, Range: identity, Present: false}
		if group != nil {
			group.addMetricsEvent(event)
		} else {
			layer.enqueueRuntimeFactEventLocked(event)
		}
	}
	for _, identity := range added {
		event := metrics.OrchestrationZeroStripeRangeChanged{ObjectID: file.objectID, Range: identity, Present: true}
		if group != nil {
			group.addMetricsEvent(event)
		} else {
			layer.enqueueRuntimeFactEventLocked(event)
		}
	}
}
