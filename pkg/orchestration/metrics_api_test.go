package orchestration

import (
	"fmt"
	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
)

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
		GetOrchestrationSnapshot() (metrics.OrchestrationMetricsSnapshot, error)
	})
	if !ok {
		return response, fmt.Errorf("metrics event reducer does not expose diagnostics")
	}
	snapshot, snapshotErr := snapshotReader.GetOrchestrationSnapshot()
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
