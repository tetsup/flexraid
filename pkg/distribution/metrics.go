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

func (d *Distribution) enqueueStripeState(objectID shared.ObjectID, stripeID storage.StripeID, stripe *stripeInfo, present bool) {
	if stripe == nil {
		return
	}
	d.enqueueMetricsEvents(metrics.DistributionStripeStateChanged{
		ObjectID: objectID, StripeID: stripeID, Version: stripe.version,
		Present: present, Corrupted: stripe.corrupted,
	})
}

func (d *Distribution) enqueueChunkCacheResidency(objectID shared.ObjectID, stripeID storage.StripeID, version storage.StripeVersion, chunk chunkNo, source metrics.DistributionChunkCacheSource, location chunkLocation, present bool) {
	if location.data == nil {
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
	// Keep startup observations queued until a reducer is connected. In
	// particular, New may invoke this while selecting the initial Objects.
	if d.getMetricsPublisher() == nil {
		return
	}
	for {
		// activeMetricsLockRefs and the pending FIFO share metricsEventsMu. This
		// makes the lock-free admission boundary atomic with detaching a Publish
		// batch, without taking Distribution's state map lock in the drainer.
		if d.getMetricsPublisher() == nil {
			return
		}
		d.metricsEventsMu.Lock()
		if d.metricsDispatching || d.activeMetricsLockRefs != 0 || len(d.metricsPendingEvents) == 0 {
			d.metricsEventsMu.Unlock()
			return
		}
		d.metricsDispatching = true
		events := d.metricsPendingEvents
		d.metricsPendingEvents = nil
		d.metricsEventsMu.Unlock()

		for _, event := range events {
			d.publishMetricsEvent(context.Background(), event)
		}

		d.metricsEventsMu.Lock()
		d.metricsDispatching = false
		more := d.activeMetricsLockRefs == 0 && len(d.metricsPendingEvents) > 0
		d.metricsEventsMu.Unlock()
		if !more {
			return
		}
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
	// Chunk completion is captured once per physical I/O attempt. Queueing keeps
	// Publisher latency outside Stripe / Version lock critical sections.
	d.enqueueMetricsEvents(metrics.DistributionChunkOperationCompleted{
		Operation: metrics.DistributionChunkOperation(kind), Success: err == nil,
	})
}

func (d *Distribution) recordIntegrityError() {
	// Retain each observation as an independent fact even before the shared
	// Metrics reducer is connected. SetMetricsPublisher drains this FIFO later.
	d.metricsEventsMu.Lock()
	d.metricsPendingEvents = append(d.metricsPendingEvents, metrics.DistributionIntegrityErrorObserved{})
	d.metricsEventsMu.Unlock()
	if d.getMetricsPublisher() != nil {
		d.publishObjectMetrics()
	}
}

func (d *Distribution) recordRecovery(success bool) {
	d.enqueueMetricsEvents(metrics.DistributionRecoveryCompleted{Success: success})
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
