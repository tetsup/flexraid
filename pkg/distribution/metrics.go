package distribution

import (
	"context"
	"errors"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func (d *Distribution) enqueueVersionState(objectID shared.ObjectID, stripeID storage.StripeID, version storage.StripeVersion, info *versionInfo, present bool) {
	if info == nil {
		return
	}
	layoutType := string(byte(LayoutMirror))
	if info.method.distributionType == distributionParity {
		layoutType = string(byte(LayoutParity))
	}
	expected := info.method.numChunks
	if info.method.distributionType == distributionParity {
		expected += info.method.numParities
	}
	d.enqueueMetricsEvents(metrics.DistributionVersionStateChanged{
		ObjectID: objectID, StripeID: stripeID, Version: version, LayoutType: layoutType,
		NumChunks: info.method.numChunks, ChunkSize: info.chunkSize, TotalLength: info.totalLength,
		ExpectedChunkCount: expected, Invalid: info.invalid, Recoverable: info.recoverable, Present: present,
	})
}

func (d *Distribution) enqueueVersionChunk(objectID shared.ObjectID, stripeID storage.StripeID, version storage.StripeVersion, chunk chunkNo, location chunkLocation, present bool) {
	d.enqueueMetricsEvents(metrics.DistributionVersionChunkChanged{
		ObjectID: objectID, StripeID: stripeID, Version: version, ChunkIndex: uint8(chunk),
		FileKey: location.key, Present: present, SizeBytes: location.sizeBytes,
	})
}

func (d *Distribution) enqueueVersionMissing(objectID shared.ObjectID, stripeID storage.StripeID, version storage.StripeVersion, chunk chunkNo, missing bool) {
	d.enqueueMetricsEvents(metrics.DistributionVersionMissingChanged{
		ObjectID: objectID, StripeID: stripeID, Version: version, ChunkIndex: uint8(chunk), Missing: missing,
	})
}

func (d *Distribution) enqueueVersionClassification(objectID shared.ObjectID, stripeID storage.StripeID, version storage.StripeVersion, info *versionInfo) {
	if info == nil {
		return
	}
	d.enqueueMetricsEvents(metrics.DistributionVersionClassificationChanged{
		ObjectID: objectID, StripeID: stripeID, Version: version, Invalid: info.invalid, Recoverable: info.recoverable,
	})
}

func (d *Distribution) enqueueStripeClassification(objectID shared.ObjectID, stripeID storage.StripeID, stripe *stripeInfo, present bool) {
	if stripe == nil {
		return
	}
	recoverable, corrupted := false, true
	if present {
		if versions := d.versions[stripeIDKey{objectID: objectID, stripeID: stripeID}]; versions != nil {
			if selected := versions[stripe.version]; selected != nil {
				recoverable = selected.recoverable && !selected.invalid
				corrupted = stripe.corrupted || selected.invalid || !selected.recoverable
			}
		}
	}
	d.enqueueMetricsEvents(metrics.DistributionStripeClassificationChanged{
		ObjectID: objectID, StripeID: stripeID, Version: stripe.version, Present: present,
		Recoverable: recoverable, Corrupted: corrupted,
	})
}

func (d *Distribution) enqueueChunkCacheResidency(objectID shared.ObjectID, stripeID storage.StripeID, version storage.StripeVersion, chunk chunkNo, source metrics.DistributionChunkCacheSource, location chunkLocation, present bool) {
	if present && location.data == nil {
		return
	}
	d.enqueueMetricsEvents(metrics.DistributionChunkCacheResidencyChanged{ObjectID: objectID, StripeID: stripeID, Version: version, ChunkIndex: uint8(chunk), Source: source, ByteLength: uint64(len(location.data)), Present: present})
}

func (d *Distribution) enqueueMetricsEvents(events ...metrics.Event) {
	if len(events) == 0 || d.getMetricsPublisher() == nil {
		return
	}
	d.metricsEventsMu.Lock()
	d.metricsPendingEvents = append(d.metricsPendingEvents, events...)
	d.metricsEventsMu.Unlock()
}

// publishObjectMetrics drains payloads captured at mutation boundaries. The
// FIFO append is the only Metrics-specific critical section during mutation;
// Publisher.Publish always runs without Distribution state or queue locks.
func (d *Distribution) publishObjectMetrics() {
	d.metricsEventsMu.Lock()
	if d.metricsDispatching || len(d.metricsPendingEvents) == 0 {
		d.metricsEventsMu.Unlock()
		return
	}
	d.metricsDispatching = true
	d.metricsEventsMu.Unlock()
	for {
		d.metricsEventsMu.Lock()
		if len(d.metricsPendingEvents) == 0 {
			d.metricsDispatching = false
			d.metricsEventsMu.Unlock()
			return
		}
		event := d.metricsPendingEvents[0]
		d.metricsPendingEvents[0] = nil
		d.metricsPendingEvents = d.metricsPendingEvents[1:]
		d.metricsEventsMu.Unlock()
		d.publishMetricsEvent(context.Background(), event)
	}
}

type OperationMetrics struct {
	SuccessCount  uint64
	FailureCount  uint64
	TotalDuration time.Duration
	MinDuration   time.Duration
	MaxDuration   time.Duration
	Recent        RecentOperationMetrics
}
type RecentOperationMetrics struct {
	ProcessedCount uint64
	SuccessCount   uint64
	FailureCount   uint64
	TotalDuration  time.Duration
	MinDuration    time.Duration
	MaxDuration    time.Duration
}
type StripeMetrics struct {
	ObjectCount               uint64
	StripeCount               uint64
	RecoverableStripeCount    uint64
	UnrecoverableStripeCount  uint64
	CorruptedStripeCount      uint64
	RecoverableVersionCount   uint64
	UnrecoverableVersionCount uint64
	IncompleteVersionCount    uint64
	MissingChunkCount         uint64
	OrphanChunkCount          uint64
}
type ChunkOperationMetrics struct {
	SuccessCount         uint64
	FailureCount         uint64
	RecentProcessedCount uint64
	RecentSuccessCount   uint64
	RecentFailureCount   uint64
}
type ChunkMetrics struct {
	Read     ChunkOperationMetrics
	Write    ChunkOperationMetrics
	Delete   ChunkOperationMetrics
	Preserve ChunkOperationMetrics
	Sync     ChunkOperationMetrics
}
type GetMetricsRequest struct {
	Context        context.Context
	IncludeDetails bool
	SummaryOnly    bool
}
type ObjectMetrics struct {
	ObjectID         shared.ObjectID
	StripeCount      uint64
	OrphanChunkCount uint64
	Stripes          []StripeVersionMetrics
}
type StripeVersionMetrics struct {
	StripeID           storage.StripeID
	Version            storage.StripeVersion
	Layout             Layout
	ChunkSize          uint32
	ExpectedChunkCount uint64
	PresentChunkCount  uint64
	// RegisteredFileKeys is populated only when IncludeDetails is requested.
	RegisteredFileKeys  []storage.FileKey
	MissingChunkIndexes []uint8
	Invalid             bool
	Recoverable         bool
	Current             bool
	Corrupted           bool
}
type OrphanChunkMetrics struct {
	DriveIndex int
	Key        storage.FileKey
}
type DriveOrphanMetrics struct {
	DriveIndex       int
	OrphanChunkCount uint64
}
type CacheMemoryMetrics struct {
	ObjectIndexEntries  uint64
	StripeIndexEntries  uint64
	VersionIndexEntries uint64
	OrphanChunkEntries  uint64
	StripeLockEntries   uint64
	CachedChunkCount    uint64
	CachedChunkBytes    uint64
}

type GetMetricsResponse struct {
	CacheMemory          CacheMemoryMetrics
	Objects              []ObjectMetrics
	OrphanChunks         []OrphanChunkMetrics
	OrphanChunksByDrive  []DriveOrphanMetrics
	Operations           map[string]OperationMetrics
	Chunks               ChunkMetrics
	Stripes              StripeMetrics
	IntegrityErrorCount  uint64
	RecoveryCount        uint64
	RecoveryFailureCount uint64
}

func (d *Distribution) recordChunkOperation(kind string, err error) {
	publisher := d.getMetricsPublisher()
	if publisher == nil {
		return
	}
	operation := metrics.DistributionChunkOperation(kind)
	if publishErr := publisher.Publish(context.Background(), metrics.DistributionChunkOperationCompleted{Operation: operation, Success: err == nil}); publishErr != nil && !errors.Is(publishErr, metrics.ErrEventQueueClosed) {
		d.logger.Error("publish Distribution chunk metrics event failed", "operation", kind, "error", publishErr)
	}
}

func (d *Distribution) recordIntegrityError() {
	d.metricsPublisherMu.Lock()
	publisher := d.metricsPublisher
	if publisher == nil {
		if d.metricsPendingIntegrityErrors < ^uint64(0) {
			d.metricsPendingIntegrityErrors++
		}
		d.metricsPublisherMu.Unlock()
		return
	}
	d.metricsPublisherMu.Unlock()
	if err := publisher.Publish(context.Background(), metrics.DistributionIntegrityErrorObserved{Count: 1}); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) {
		d.logger.Error("publish Distribution integrity metrics event failed", "error", err)
	}
}

func (d *Distribution) recordRecovery(success bool) {
	publisher := d.getMetricsPublisher()
	if publisher == nil {
		return
	}
	if err := publisher.Publish(context.Background(), metrics.DistributionRecoveryCompleted{Success: success}); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) {
		d.logger.Error("publish Distribution recovery metrics event failed", "error", err)
	}
}

var distributionMetricOperations = [...]string{"ReadStripe", "WriteStripe", "WriteStripeSet", "DeleteObject", "ListObjects", "GetStripeInfo", "ListStripeInfos", "SyncObject", "GetCapacity", "ListObjectPhysicalVersions", "CleanupPhysicalVersion", "ObjectDriveIndexes", "EvictChunkPayloadCache"}

// GetMetricsBootstrapFileKeys returns the registered physical FileKeys needed to
// initialize the shared inventory before the Metrics reducer is connected. This
// startup-only scan is deliberately separate from GetMetrics.
func (d *Distribution) GetMetricsBootstrapFileKeys(ctx context.Context) ([]storage.FileKey, error) {
	if ctx == nil {
		return nil, errors.New("metrics bootstrap context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mapMu.RLock()
	defer d.mapMu.RUnlock()
	var fileKeys []storage.FileKey
	for _, versions := range d.versions {
		for _, version := range versions {
			for _, location := range version.chunks {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				fileKeys = append(fileKeys, location.key)
			}
		}
	}
	return fileKeys, nil
}

// GetMetrics returns Distribution-owned statistics only; physical I/O metrics remain owned by I/O.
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
