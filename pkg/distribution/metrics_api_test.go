package distribution

import (
	"errors"
	"github.com/tetsup/flexraid/pkg/metrics"
	"time"
)

func (d *Distribution) GetMetrics(request GetMetricsRequest) (response GetMetricsResponse, err error) {
	started := time.Now()
	defer func() {
		d.logger.Debug("Distribution metrics snapshot completed", "duration", time.Since(started), "error", err)
	}()
	if request.Context == nil {
		return response, errors.New("metrics context is required")
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	publisher := d.getMetricsPublisher()
	snapshotProvider, hasDistributionAggregate := publisher.(metrics.DistributionMetricsProvider)
	if !hasDistributionAggregate {
		return response, errors.New("Distribution Metrics reducer is not connected")
	}
	snapshot, snapshotErr := snapshotProvider.GetDistributionMetrics()
	if snapshotErr != nil {
		return response, snapshotErr
	}
	response.OrphanChunksByDrive = make([]DriveOrphanMetrics, len(snapshot.OrphanChunksByDrive))
	for index, orphan := range snapshot.OrphanChunksByDrive {
		response.OrphanChunksByDrive[index] = DriveOrphanMetrics{DriveIndex: orphan.DriveIndex, OrphanChunkCount: orphan.OrphanChunkCount}
	}
	response.CacheMemory = CacheMemoryMetrics{ObjectIndexEntries: snapshot.Cache.ObjectIndexEntries, StripeIndexEntries: snapshot.Cache.StripeIndexEntries, VersionIndexEntries: snapshot.Cache.VersionIndexEntries, OrphanChunkEntries: snapshot.Cache.OrphanChunkEntries, StripeLockEntries: snapshot.Cache.StripeLockEntries, CachedChunkCount: snapshot.Cache.CachedChunkCount, CachedChunkBytes: snapshot.Cache.CachedChunkBytes}
	response.Stripes = StripeMetrics{ObjectCount: snapshot.Stripes.ObjectCount, StripeCount: snapshot.Stripes.StripeCount, RecoverableStripeCount: snapshot.Stripes.RecoverableStripeCount, UnrecoverableStripeCount: snapshot.Stripes.UnrecoverableStripeCount, CorruptedStripeCount: snapshot.Stripes.CorruptedStripeCount, RecoverableVersionCount: snapshot.Stripes.RecoverableVersionCount, UnrecoverableVersionCount: snapshot.Stripes.UnrecoverableVersionCount, IncompleteVersionCount: snapshot.Stripes.IncompleteVersionCount, MissingChunkCount: snapshot.Stripes.MissingChunkCount, OrphanChunkCount: snapshot.Stripes.OrphanChunkCount}
	response.Operations = make(map[string]OperationMetrics, len(distributionMetricOperations))
	for _, name := range distributionMetricOperations {
		response.Operations[name] = OperationMetrics{}
	}
	for name, value := range snapshot.Operations {
		response.Operations[name] = OperationMetrics{SuccessCount: value.SuccessCount, FailureCount: value.FailureCount, TotalDuration: value.TotalDuration, MinDuration: value.MinDuration, MaxDuration: value.MaxDuration, Recent: RecentOperationMetrics{ProcessedCount: value.Recent.ProcessedCount, SuccessCount: value.Recent.SuccessCount, FailureCount: value.Recent.FailureCount, TotalDuration: value.Recent.TotalDuration, MinDuration: value.Recent.MinDuration, MaxDuration: value.Recent.MaxDuration}}
	}
	for operation, value := range snapshot.Chunks {
		chunk := ChunkOperationMetrics{SuccessCount: value.SuccessCount, FailureCount: value.FailureCount, RecentProcessedCount: value.RecentProcessedCount, RecentSuccessCount: value.RecentSuccessCount, RecentFailureCount: value.RecentFailureCount}
		switch operation {
		case metrics.DistributionChunkRead:
			response.Chunks.Read = chunk
		case metrics.DistributionChunkWrite:
			response.Chunks.Write = chunk
		case metrics.DistributionChunkDelete:
			response.Chunks.Delete = chunk
		case metrics.DistributionChunkPreserve:
			response.Chunks.Preserve = chunk
		case metrics.DistributionChunkSync:
			response.Chunks.Sync = chunk
		}
	}
	response.IntegrityErrorCount = snapshot.IntegrityErrors
	response.RecoveryCount = snapshot.Recoveries
	response.RecoveryFailureCount = snapshot.RecoveryFailures
	if request.SummaryOnly || !request.IncludeDetails {
		return response, nil
	}
	detailsProvider, ok := publisher.(metrics.DistributionDetailsProvider)
	if !ok {
		return response, errors.New("Distribution Metrics reducer does not expose retained details")
	}
	details, detailsErr := detailsProvider.GetDistributionDetails()
	if detailsErr != nil {
		return response, detailsErr
	}
	for _, orphan := range details.Orphans {
		response.OrphanChunks = append(response.OrphanChunks, OrphanChunkMetrics{DriveIndex: orphan.DriveIndex, Key: orphan.Key})
	}
	for _, sourceObject := range details.Objects {
		object := ObjectMetrics{ObjectID: sourceObject.ObjectID, StripeCount: sourceObject.StripeCount, OrphanChunkCount: sourceObject.OrphanChunkCount}
		for _, sourceStripe := range sourceObject.Stripes {
			entry := StripeVersionMetrics{
				StripeID: sourceStripe.StripeID, Version: sourceStripe.Version,
				Layout:    Layout{Type: LayoutType(sourceStripe.LayoutType[0]), NumChunks: sourceStripe.NumChunks},
				ChunkSize: sourceStripe.ChunkSize, ExpectedChunkCount: sourceStripe.ExpectedChunkCount,
				PresentChunkCount: sourceStripe.PresentChunkCount, RegisteredFileKeys: sourceStripe.RegisteredFileKeys,
				MissingChunkIndexes: sourceStripe.MissingChunkIndexes, Invalid: sourceStripe.Invalid,
				Recoverable: sourceStripe.Recoverable, Current: sourceStripe.Current, Corrupted: sourceStripe.Corrupted,
			}
			object.Stripes = append(object.Stripes, entry)
		}
		response.Objects = append(response.Objects, object)
	}
	return response, nil
}
