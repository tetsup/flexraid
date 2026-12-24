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
	publishMu                sync.Mutex
	mu                       sync.RWMutex
	initialSnapshotComplete  bool
	contributions            map[string]RuntimeMemoryMetrics
	cleanupCandidateSnapshot []CleanupCandidateMetrics
}

func newRuntimeMetricsSources() *runtimeMetricsSources {
	return &runtimeMetricsSources{
		contributions: make(map[string]RuntimeMemoryMetrics),
	}
}

// updateRuntimeSource records the next source-owned patch and publishes it.
// This cache contains no aggregate counters or diagnostic history; the event
// reducer is the sole owner of all externally readable Metrics state.
func (layer *Orchestration) updateRuntimeSource(sourceID string, mutationID metrics.MutationID, update func(*RuntimeMemoryMetrics)) {
	if layer.metrics == nil {
		return
	}
	layer.metrics.publishMu.Lock()
	defer layer.metrics.publishMu.Unlock()
	layer.metrics.mu.Lock()
	next := layer.metrics.contributions[sourceID]
	update(&next)
	layer.metrics.contributions[sourceID] = next
	layer.metrics.mu.Unlock()
	layer.publishRuntimeContribution(sourceID, mutationID, next)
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

// publishRuntimeContribution converts a source-owned absolute patch into its
// typed event. The source cache above only computes the next patch; aggregate
// state is exclusively owned by the Metrics reducer.
func (layer *Orchestration) publishRuntimeContribution(sourceID string, mutationID metrics.MutationID, value RuntimeMemoryMetrics) {
	switch mutationID {
	case metrics.MutationNamespaceObjectCreatedRemoved:
		layer.publishMetricsEvent(context.Background(), metrics.NamespaceObjectContributionChanged{Contribution: metrics.NamespaceObjectContribution{NamespaceObjectCount: value.NamespaceObjectCount, HeaderIndexEntries: value.HeaderIndexEntries}})
	case metrics.MutationDirectoryEntryAddedRemoved:
		layer.publishMetricsEvent(context.Background(), metrics.DirectoryEntryContributionChanged{Contribution: metrics.DirectoryEntryContribution{DirectoryEntryCount: value.DirectoryEntryCount}})
	case metrics.MutationSymlinkTargetChanged:
		layer.publishMetricsEvent(context.Background(), metrics.SymlinkTargetContributionChanged{Contribution: metrics.SymlinkTargetContribution{SymlinkTargetBytes: value.SymlinkTargetBytes}})
	case metrics.MutationStripeCacheEntryChanged, metrics.MutationZeroRangeChanged, metrics.MutationCacheLockChanged:
		separator := strings.IndexByte(sourceID, ':')
		if separator < 0 {
			return
		}
		parsed, err := shared.ParseObjectID(sourceID[separator+1:])
		if err != nil {
			return
		}
		objectID := parsed
		switch mutationID {
		case metrics.MutationStripeCacheEntryChanged:
			layer.publishMetricsEvent(context.Background(), metrics.StripeCacheContributionChanged{ObjectID: objectID, Contribution: metrics.StripeCacheContribution{StripeCacheEntries: value.StripeCacheEntries, StripeCacheDataBytes: value.StripeCacheDataBytes}})
		case metrics.MutationZeroRangeChanged:
			layer.publishMetricsEvent(context.Background(), metrics.ZeroRangeContributionChanged{ObjectID: objectID, Contribution: metrics.ZeroRangeContribution{ZeroStripeRangeCount: value.ZeroStripeRangeCount}})
		case metrics.MutationCacheLockChanged:
			layer.publishMetricsEvent(context.Background(), metrics.CacheLockContributionChanged{ObjectID: objectID, Contribution: metrics.CacheLockContribution{StripeCacheLockEntries: value.StripeCacheLockEntries}})
		}
	case metrics.MutationDeletionQueueChanged:
		layer.publishMetricsEvent(context.Background(), metrics.DeletionQueueContributionChanged{Contribution: metrics.DeletionQueueContribution{DeletionQueueEntries: value.DeletionQueueEntries}})
	case metrics.MutationCleanupCandidateChanged:
		layer.metrics.mu.RLock()
		candidates := append([]CleanupCandidateMetrics(nil), layer.metrics.cleanupCandidateSnapshot...)
		layer.metrics.mu.RUnlock()
		details := make([]metrics.CleanupCandidate, 0, len(candidates))
		for _, candidate := range candidates {
			method, err := metricsCleanupMethod(candidate.Method)
			if err != nil {
				if layer.logger != nil {
					layer.logger.Error("publish cleanup candidate Metrics event", "error", err)
				}
				return
			}
			details = append(details, metrics.CleanupCandidate{Method: method, DriveIndex: candidate.DriveIndex, FileCount: candidate.FileCount, FileBytes: candidate.FileBytes, ReclaimableBytes: candidate.ReclaimableBytes})
		}
		layer.publishMetricsEvent(context.Background(), metrics.CleanupCandidateContributionChanged{Contribution: metrics.CleanupCandidateContribution{CleanupCandidateCount: value.CleanupCandidateCount, CleanupCandidateFileCount: value.CleanupCandidateFileCount, CleanupCandidateFileBytes: value.CleanupCandidateFileBytes, CleanupCandidateReclaimableBytes: value.CleanupCandidateReclaimableBytes}, CleanupCandidates: details})
	case metrics.MutationWritebackQueueChanged:
		layer.publishMetricsEvent(context.Background(), metrics.WritebackQueueContributionChanged{Contribution: metrics.WritebackQueueContribution{WritebackQueueEntries: value.WritebackQueueEntries}})
	case metrics.MutationProtectedObjectChanged:
		layer.publishMetricsEvent(context.Background(), metrics.ProtectedObjectContributionChanged{Contribution: metrics.ProtectedObjectContribution{ProtectedObjectEntries: value.ProtectedObjectEntries}})
	case metrics.MutationInitializationWarningChanged:
		layer.publishMetricsEvent(context.Background(), metrics.InitializationWarningContributionChanged{Contribution: metrics.InitializationWarningContribution{InitializationWarnings: value.InitializationWarnings}})
	}
}

func (layer *Orchestration) removeFileRuntimeMetrics(objectID shared.ObjectID) {
	layer.replaceFileRuntimeMetrics(objectID, RuntimeMemoryMetrics{})
}

func (layer *Orchestration) replaceFileRuntimeMetrics(objectID shared.ObjectID, next RuntimeMemoryMetrics) {
	key := objectID.String()
	layer.updateRuntimeSource("file-cache:"+key, metrics.MutationStripeCacheEntryChanged, func(value *RuntimeMemoryMetrics) {
		value.StripeCacheEntries = next.StripeCacheEntries
		value.StripeCacheDataBytes = next.StripeCacheDataBytes
	})
	layer.updateRuntimeSource("file-zero-ranges:"+key, metrics.MutationZeroRangeChanged, func(value *RuntimeMemoryMetrics) { value.ZeroStripeRangeCount = next.ZeroStripeRangeCount })
	layer.updateRuntimeSource("file-cache-locks:"+key, metrics.MutationCacheLockChanged, func(value *RuntimeMemoryMetrics) { value.StripeCacheLockEntries = next.StripeCacheLockEntries })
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
	seed("namespace", RuntimeMemoryMetrics{NamespaceObjectCount: memory.NamespaceObjectCount, HeaderIndexEntries: memory.HeaderIndexEntries, DirectoryEntryCount: memory.DirectoryEntryCount, SymlinkTargetBytes: memory.SymlinkTargetBytes})
	seed("deletion-queue", RuntimeMemoryMetrics{DeletionQueueEntries: memory.DeletionQueueEntries})
	seed("cleanup-candidates", RuntimeMemoryMetrics{CleanupCandidateCount: memory.CleanupCandidateCount, CleanupCandidateFileCount: memory.CleanupCandidateFileCount, CleanupCandidateFileBytes: memory.CleanupCandidateFileBytes, CleanupCandidateReclaimableBytes: memory.CleanupCandidateReclaimableBytes})
	seed("writeback-queue", RuntimeMemoryMetrics{WritebackQueueEntries: memory.WritebackQueueEntries})
	seed("protected-objects", RuntimeMemoryMetrics{ProtectedObjectEntries: memory.ProtectedObjectEntries})
	seed("initialization-warnings", RuntimeMemoryMetrics{InitializationWarnings: memory.InitializationWarnings})
	for objectID, values := range fileMetrics {
		key := objectID.String()
		seed("file-cache:"+key, RuntimeMemoryMetrics{StripeCacheEntries: values.StripeCacheEntries, StripeCacheDataBytes: values.StripeCacheDataBytes})
		seed("file-zero-ranges:"+key, RuntimeMemoryMetrics{ZeroStripeRangeCount: values.ZeroStripeRangeCount})
		seed("file-cache-locks:"+key, RuntimeMemoryMetrics{StripeCacheLockEntries: values.StripeCacheLockEntries})
	}
	layer.metrics.cleanupCandidateSnapshot = append([]CleanupCandidateMetrics(nil), candidates...)
	layer.metrics.initialSnapshotComplete = true
	layer.metrics.mu.Unlock()
	return nil
}

func (layer *Orchestration) captureInitialRuntimeMetricsLocked() RuntimeMemoryMetrics {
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
	for _, object := range layer.snapshotObjects() {
		result.DirectoryEntryCount += uint64(len(object.children))
		result.SymlinkTargetBytes += uint64(len(object.linkTarget))
	}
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
	layer.replaceFileRuntimeMetrics(file.objectID, value)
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
