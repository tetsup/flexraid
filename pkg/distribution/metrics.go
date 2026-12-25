package distribution

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

// [MetricsPublishOutsideSourceLock]
// captureObjectMetricsLocked creates immutable replacement payloads for one Object.
// The caller holds mapMu; publishing is deliberately left to the caller after unlock.
func (d *Distribution) captureObjectMetricsLocked(objectID shared.ObjectID) {
	if d.metricsPublisher == nil {
		return
	}
	cache := metrics.DistributionCacheContribution{}
	stripesByID := make(map[storage.StripeID]struct{})
	if selected, ok := d.objects[objectID]; ok {
		cache.ObjectIndexEntries = 1
		cache.StripeIndexEntries = uint64(len(selected))
		for stripeID, stripe := range selected {
			stripesByID[stripeID] = struct{}{}
			for _, location := range stripe.chunks {
				if location.data != nil {
					cache.CachedChunkCount++
					cache.CachedChunkBytes += uint64(len(location.data))
				}
			}
		}
	}
	for key := range d.versionKeysByObject[objectID] {
		versions := d.versions[key]
		stripesByID[key.stripeID] = struct{}{}
		cache.VersionIndexEntries += uint64(len(versions))
		for _, version := range versions {
			for _, location := range version.chunks {
				if location.data != nil {
					cache.CachedChunkCount++
					cache.CachedChunkBytes += uint64(len(location.data))
				}
			}
		}
	}
	cache.OrphanChunkEntries = uint64(len(d.orphans[objectID]))
	for _, location := range d.orphans[objectID] {
		stripesByID[location.key.StripeID] = struct{}{}
	}
	cache.StripeLockEntries = d.stripeLockCountByObject[objectID]
	stripeSummary := metrics.DistributionStripeContribution{ObjectCount: 0, StripeCount: uint64(len(stripesByID)), OrphanChunkCount: uint64(len(d.orphans[objectID]))}
	if cache.ObjectIndexEntries > 0 || cache.VersionIndexEntries > 0 || cache.OrphanChunkEntries > 0 {
		stripeSummary.ObjectCount = 1
	}
	for stripeID := range stripesByID {
		key := stripeIDKey{objectID: objectID, stripeID: stripeID}
		versions := d.versions[key]
		for _, version := range versions {
			expected := len(expectedChunkNos(version.method))
			missing := expected - len(version.chunks) + len(version.missing)
			if missing > 0 {
				stripeSummary.IncompleteVersionCount++
				stripeSummary.MissingChunkCount += uint64(missing)
			}
			if version.recoverable {
				stripeSummary.RecoverableVersionCount++
			} else {
				stripeSummary.UnrecoverableVersionCount++
			}
		}
		current := d.objects[objectID][stripeID]
		if current == nil {
			stripeSummary.UnrecoverableStripeCount++
			for _, version := range versions {
				if version.invalid || !version.recoverable {
					stripeSummary.CorruptedStripeCount++
					break
				}
			}
			continue
		}
		selected := versions[current.version]
		if selected != nil && selected.recoverable {
			stripeSummary.RecoverableStripeCount++
		} else {
			stripeSummary.UnrecoverableStripeCount++
		}
		if current.corrupted || selected == nil || selected.invalid || !selected.recoverable {
			stripeSummary.CorruptedStripeCount++
		}
	}
	events := []metrics.Event{
		metrics.DistributionCacheContributionChanged{SourceID: objectID.String(), Contribution: cache},
		metrics.DistributionStripeContributionChanged{SourceID: objectID.String(), Contribution: stripeSummary},
	}
	d.metricsEventsMu.Lock()
	d.metricsPendingEvents = append(d.metricsPendingEvents, events...)
	d.metricsEventsMu.Unlock()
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
	publisher := d.getMetricsPublisher()
	if publisher == nil {
		return
	}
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
	snapshotProvider, hasDistributionAggregate := d.getMetricsPublisher().(metrics.DistributionMetricsProvider)
	if !hasDistributionAggregate && !request.IncludeDetails {
		return response, errors.New("Distribution Metrics reducer is not connected")
	}
	if hasDistributionAggregate {
		snapshot, snapshotErr := snapshotProvider.GetDistributionMetrics()
		if snapshotErr != nil {
			return response, snapshotErr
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
	}
	if request.SummaryOnly {
		return response, nil
	}
	d.mapMu.RLock()
	objects := make(map[shared.ObjectID]struct{})
	for objectID := range d.objects {
		objects[objectID] = struct{}{}
	}
	for key := range d.versions {
		objects[key.objectID] = struct{}{}
	}
	driveOrphans := make(map[int]uint64)
	for objectID, locations := range d.orphans {
		objects[objectID] = struct{}{}
		for _, location := range locations {
			driveOrphans[location.ioIndex]++
		}
	}
	for driveIndex, count := range driveOrphans {
		response.OrphanChunksByDrive = append(response.OrphanChunksByDrive, DriveOrphanMetrics{DriveIndex: driveIndex, OrphanChunkCount: count})
	}
	sort.Slice(response.OrphanChunksByDrive, func(i, j int) bool {
		return response.OrphanChunksByDrive[i].DriveIndex < response.OrphanChunksByDrive[j].DriveIndex
	})
	if request.IncludeDetails {
		objectIDs := make([]shared.ObjectID, 0, len(objects))
		for id := range objects {
			objectIDs = append(objectIDs, id)
		}
		sort.Slice(objectIDs, func(i, j int) bool { return objectIDs[i].String() < objectIDs[j].String() })
		for _, objectID := range objectIDs {
			object := ObjectMetrics{ObjectID: objectID}
			for _, orphan := range d.orphans[objectID] {
				object.OrphanChunkCount++
				response.OrphanChunks = append(response.OrphanChunks, OrphanChunkMetrics{DriveIndex: orphan.ioIndex, Key: orphan.key})
			}
			for key, versions := range d.versions {
				if key.objectID != objectID {
					continue
				}
				object.StripeCount++
				current := d.objects[objectID][key.stripeID]
				versionIDs := make([]storage.StripeVersion, 0, len(versions))
				for versionID := range versions {
					versionIDs = append(versionIDs, versionID)
				}
				sort.Slice(versionIDs, func(i, j int) bool { return versionIDs[i] < versionIDs[j] })
				for _, versionID := range versionIDs {
					version := versions[versionID]
					entry := StripeVersionMetrics{StripeID: key.stripeID, Version: versionID, Layout: version.method.layout(), ChunkSize: version.chunkSize, ExpectedChunkCount: uint64(len(expectedChunkNos(version.method))), PresentChunkCount: uint64(len(version.chunks)), Invalid: version.invalid, Recoverable: version.recoverable, Current: current != nil && current.version == versionID, Corrupted: version.invalid || !version.recoverable || (current != nil && current.version == versionID && current.corrupted)}
					for _, location := range version.chunks {
						entry.RegisteredFileKeys = append(entry.RegisteredFileKeys, location.key)
					}
					sort.Slice(entry.RegisteredFileKeys, func(i, j int) bool {
						left, _ := entry.RegisteredFileKeys[i].Path()
						right, _ := entry.RegisteredFileKeys[j].Path()
						return left < right
					})
					for missing := range version.missing {
						entry.MissingChunkIndexes = append(entry.MissingChunkIndexes, uint8(missing))
					}
					sort.Slice(entry.MissingChunkIndexes, func(i, j int) bool { return entry.MissingChunkIndexes[i] < entry.MissingChunkIndexes[j] })
					object.Stripes = append(object.Stripes, entry)
				}
			}
			sort.Slice(object.Stripes, func(i, j int) bool {
				if object.Stripes[i].StripeID != object.Stripes[j].StripeID {
					return object.Stripes[i].StripeID < object.Stripes[j].StripeID
				}
				return object.Stripes[i].Version < object.Stripes[j].Version
			})
			response.Objects = append(response.Objects, object)
		}
		sort.Slice(response.OrphanChunks, func(i, j int) bool {
			if response.OrphanChunks[i].DriveIndex != response.OrphanChunks[j].DriveIndex {
				return response.OrphanChunks[i].DriveIndex < response.OrphanChunks[j].DriveIndex
			}
			if response.OrphanChunks[i].Key.ObjectID != response.OrphanChunks[j].Key.ObjectID {
				return response.OrphanChunks[i].Key.ObjectID.String() < response.OrphanChunks[j].Key.ObjectID.String()
			}
			if response.OrphanChunks[i].Key.StripeID != response.OrphanChunks[j].Key.StripeID {
				return response.OrphanChunks[i].Key.StripeID < response.OrphanChunks[j].Key.StripeID
			}
			return response.OrphanChunks[i].Key.StripeVersion < response.OrphanChunks[j].Key.StripeVersion
		})
	}

	d.mapMu.RUnlock()

	return response, nil
}
