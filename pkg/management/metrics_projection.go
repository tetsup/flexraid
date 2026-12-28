package management

import (
	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/orchestration"
	"github.com/tetsup/flexraid/pkg/storage"
)

func managementOperationsFromMetrics(values map[string]metrics.DomainOperationMetrics) map[string]OperationMetrics {
	result := make(map[string]OperationMetrics, len(values))
	for name, value := range values {
		result[name] = OperationMetrics{SuccessCount: value.SuccessCount, FailureCount: value.FailureCount, TotalDuration: value.TotalDuration, Recent: RecentOperationMetrics{ProcessedCount: value.Recent.ProcessedCount, SuccessCount: value.Recent.SuccessCount, FailureCount: value.Recent.FailureCount, TotalDuration: value.Recent.TotalDuration, MaxDuration: value.Recent.MaxDuration}}
	}
	return result
}

func ioMetricsFromReducer(values map[string]metrics.DomainOperationMetrics) physicalio.GetMetricsResponse {
	result := physicalio.GetMetricsResponse{Operations: make(map[physicalio.Operation]physicalio.OperationMetrics, len(values))}
	for name, value := range values {
		result.Operations[physicalio.Operation(name)] = physicalio.OperationMetrics{SuccessCount: value.SuccessCount, FailureCount: value.FailureCount, ReadErrorCount: value.ReadErrorCount, UniqueReadErrorFileCount: value.UniqueReadErrorFileCount, TotalDuration: value.TotalDuration, Recent: physicalio.RecentOperationMetrics{ProcessedCount: value.Recent.ProcessedCount, SuccessCount: value.Recent.SuccessCount, FailureCount: value.Recent.FailureCount, ReadErrorCount: value.Recent.ReadErrorCount, TotalDuration: value.Recent.TotalDuration, MaxDuration: value.Recent.MaxDuration}}
	}
	return result
}

func distributionMetricsFromReducer(value metrics.DistributionDomainMetrics, details *metrics.DistributionDetails) distribution.GetMetricsResponse {
	result := distribution.GetMetricsResponse{
		CacheMemory:         distribution.CacheMemoryMetrics{ObjectIndexEntries: value.Cache.ObjectIndexEntries, StripeIndexEntries: value.Cache.StripeIndexEntries, VersionIndexEntries: value.Cache.VersionIndexEntries, OrphanChunkEntries: value.Cache.OrphanChunkEntries, StripeLockEntries: value.Cache.StripeLockEntries, CachedChunkCount: value.Cache.CachedChunkCount, CachedChunkBytes: value.Cache.CachedChunkBytes},
		Stripes:             distribution.StripeMetrics{ObjectCount: value.Stripes.ObjectCount, StripeCount: value.Stripes.StripeCount, RecoverableStripeCount: value.Stripes.RecoverableStripeCount, UnrecoverableStripeCount: value.Stripes.UnrecoverableStripeCount, CorruptedStripeCount: value.Stripes.CorruptedStripeCount, RecoverableVersionCount: value.Stripes.RecoverableVersionCount, UnrecoverableVersionCount: value.Stripes.UnrecoverableVersionCount, IncompleteVersionCount: value.Stripes.IncompleteVersionCount, MissingChunkCount: value.Stripes.MissingChunkCount, OrphanChunkCount: value.Stripes.OrphanChunkCount},
		IntegrityErrorCount: value.IntegrityErrors, RecoveryCount: value.Recoveries, RecoveryFailureCount: value.RecoveryFailures,
		Operations: make(map[string]distribution.OperationMetrics, len(value.Operations)),
	}
	for _, orphan := range value.OrphanChunksByDrive {
		result.OrphanChunksByDrive = append(result.OrphanChunksByDrive, distribution.DriveOrphanMetrics{DriveIndex: orphan.DriveIndex, OrphanChunkCount: orphan.OrphanChunkCount})
	}
	for name, operation := range value.Operations {
		result.Operations[name] = distribution.OperationMetrics{SuccessCount: operation.SuccessCount, FailureCount: operation.FailureCount, TotalDuration: operation.TotalDuration, MinDuration: operation.MinDuration, MaxDuration: operation.MaxDuration, Recent: distribution.RecentOperationMetrics{ProcessedCount: operation.Recent.ProcessedCount, SuccessCount: operation.Recent.SuccessCount, FailureCount: operation.Recent.FailureCount, TotalDuration: operation.Recent.TotalDuration, MinDuration: operation.Recent.MinDuration, MaxDuration: operation.Recent.MaxDuration}}
	}
	for operation, chunk := range value.Chunks {
		mapped := distribution.ChunkOperationMetrics{SuccessCount: chunk.SuccessCount, FailureCount: chunk.FailureCount, RecentProcessedCount: chunk.RecentProcessedCount, RecentSuccessCount: chunk.RecentSuccessCount, RecentFailureCount: chunk.RecentFailureCount}
		switch operation {
		case metrics.DistributionChunkRead:
			result.Chunks.Read = mapped
		case metrics.DistributionChunkWrite:
			result.Chunks.Write = mapped
		case metrics.DistributionChunkDelete:
			result.Chunks.Delete = mapped
		case metrics.DistributionChunkPreserve:
			result.Chunks.Preserve = mapped
		case metrics.DistributionChunkSync:
			result.Chunks.Sync = mapped
		}
	}
	if details != nil {
		for _, orphan := range details.Orphans {
			result.OrphanChunks = append(result.OrphanChunks, distribution.OrphanChunkMetrics{DriveIndex: orphan.DriveIndex, Key: orphan.Key})
		}
		for _, sourceObject := range details.Objects {
			object := distribution.ObjectMetrics{ObjectID: sourceObject.ObjectID, StripeCount: sourceObject.StripeCount, OrphanChunkCount: sourceObject.OrphanChunkCount}
			for _, stripe := range sourceObject.Stripes {
				layoutType := distribution.LayoutMirror
				if len(stripe.LayoutType) > 0 && stripe.LayoutType[0] == byte(distribution.LayoutParity) {
					layoutType = distribution.LayoutParity
				}
				object.Stripes = append(object.Stripes, distribution.StripeVersionMetrics{StripeID: stripe.StripeID, Version: stripe.Version, Layout: distribution.Layout{Type: layoutType, NumChunks: stripe.NumChunks}, ChunkSize: stripe.ChunkSize, ExpectedChunkCount: stripe.ExpectedChunkCount, PresentChunkCount: stripe.PresentChunkCount, RegisteredFileKeys: append([]storage.FileKey(nil), stripe.RegisteredFileKeys...), MissingChunkIndexes: append([]uint8(nil), stripe.MissingChunkIndexes...), Invalid: stripe.Invalid, Recoverable: stripe.Recoverable, Current: stripe.Current, Corrupted: stripe.Corrupted})
			}
			result.Objects = append(result.Objects, object)
		}
	}
	return result
}

func cleanupCandidatesFromMetrics(values []metrics.CleanupCandidate) []orchestration.CleanupCandidateMetrics {
	result := make([]orchestration.CleanupCandidateMetrics, 0, len(values))
	for _, candidate := range values {
		method := distribution.CleanupMethodDeleteOldVersion
		if candidate.Method == metrics.CleanupMethodPreserveAbnormal {
			method = distribution.CleanupMethodPreserveAbnormal
		}
		result = append(result, orchestration.CleanupCandidateMetrics{Method: method, DriveIndex: candidate.DriveIndex, FileCount: candidate.FileCount, FileBytes: candidate.FileBytes, ReclaimableBytes: candidate.ReclaimableBytes})
	}
	return result
}

func metricsDriveIDs(order []string, ios []*physicalio.IO) []string {
	result := make([]string, 0, len(ios))
	for index, ioLayer := range ios {
		if ioLayer != nil && index < len(order) {
			result = append(result, order[index])
		}
	}
	return result
}
