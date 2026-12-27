package distribution

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type NewRequest struct {
	Context  context.Context
	IOs      []*physicalio.IO
	LogLevel slog.Level
	Logger   *slog.Logger
}
type NewResponse struct{ Layer *Distribution }

type Distribution struct {
	mapMu                         sync.RWMutex
	stripeLocks                   map[stripeIDKey]*stripeLockEntry
	versionLocks                  map[versionIDKey]*versionLockEntry
	ios                           []*physicalio.IO
	logger                        *slog.Logger
	objects                       map[shared.ObjectID]map[storage.StripeID]*stripeInfo
	versions                      map[stripeIDKey]map[storage.StripeVersion]*versionInfo
	watermarks                    map[shared.ObjectID]storage.StripeVersion
	failedObjects                 map[shared.ObjectID]struct{}
	trace                         shared.TraceRecorder
	metricsPublisher              metrics.Publisher
	metricsPublisherMu            sync.RWMutex
	metricsEventsMu               sync.Mutex
	metricsPendingEvents          []metrics.Event
	metricsDispatching            bool
	metricsPendingIntegrityErrors uint64
	activeMetricsLockRefs         uint64 // Protected by metricsEventsMu; includes Stripe / Version lock holders and waiters.
	versionKeysByObject           map[shared.ObjectID]map[stripeIDKey]struct{}
	stripeLockCountByObject       map[shared.ObjectID]uint64
	orphans                       map[shared.ObjectID][]chunkLocation
}
type stripeIDKey struct {
	objectID shared.ObjectID
	stripeID storage.StripeID
}
type stripeInfo struct {
	version   storage.StripeVersion
	method    distributionMethod
	chunkSize uint32
	chunks    map[chunkNo]chunkLocation
	corrupted bool
}
type versionInfo struct {
	method         distributionMethod
	chunkSize      uint32
	totalLength    uint64
	hasTotalLength bool
	invalid        bool
	chunks         map[chunkNo]chunkLocation
	missing        map[chunkNo]struct{}
	recoverable    bool
}
type chunkLocation struct {
	ioIndex     int
	key         storage.FileKey
	data        []byte
	totalLength uint64
	sizeBytes   uint64
	missing     bool
}

func New(request NewRequest) (NewResponse, error) {
	logger := request.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: request.LogLevel}))
	}
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if len(request.IOs) == 0 {
		return NewResponse{}, errNoUsableIO
	}
	seen := make(map[*physicalio.IO]struct{}, len(request.IOs))
	for _, layer := range request.IOs {
		if layer == nil {
			return NewResponse{}, fmt.Errorf("nil I/O layer")
		}
		if _, ok := seen[layer]; ok {
			return NewResponse{}, fmt.Errorf("duplicate I/O layer")
		}
		seen[layer] = struct{}{}
	}
	d := &Distribution{stripeLocks: make(map[stripeIDKey]*stripeLockEntry), versionLocks: make(map[versionIDKey]*versionLockEntry), ios: append([]*physicalio.IO(nil), request.IOs...), logger: logger,
		objects:    make(map[shared.ObjectID]map[storage.StripeID]*stripeInfo),
		versions:   make(map[stripeIDKey]map[storage.StripeVersion]*versionInfo),
		watermarks: make(map[shared.ObjectID]storage.StripeVersion), failedObjects: make(map[shared.ObjectID]struct{}),
		orphans: make(map[shared.ObjectID][]chunkLocation), versionKeysByObject: make(map[shared.ObjectID]map[stripeIDKey]struct{}), stripeLockCountByObject: make(map[shared.ObjectID]uint64)}
	usable := 0
	for index, layer := range d.ios {
		scanResult, err := layer.ListChunks(physicalio.ListChunksRequest{Context: ctx, MetadataOnly: true, Callback: func(entry physicalio.ScanEntry) error {
			if entry.Error != nil {
				d.recordIntegrityError()
				d.orphans[entry.Key.ObjectID] = append(d.orphans[entry.Key.ObjectID], chunkLocation{ioIndex: index, key: entry.Key, sizeBytes: entry.SizeBytes})
				return nil
			}
			method, no, methodErr := methodFromLayout(entry.Key.LayoutID)
			if methodErr != nil {
				d.recordIntegrityError()
				d.orphans[entry.Key.ObjectID] = append(d.orphans[entry.Key.ObjectID], chunkLocation{ioIndex: index, key: entry.Key, sizeBytes: entry.SizeBytes})
				return nil
			}
			if len(entry.Data) != 8 || entry.SizeBytes < 8 {
				d.recordIntegrityError()
				d.orphans[entry.Key.ObjectID] = append(d.orphans[entry.Key.ObjectID], chunkLocation{ioIndex: index, key: entry.Key, sizeBytes: entry.SizeBytes})
				return nil
			}
			total := binary.BigEndian.Uint64(entry.Data)
			payloadSize := entry.SizeBytes - 8
			key := stripeIDKey{objectID: entry.Key.ObjectID, stripeID: entry.Key.StripeID}
			versions := d.versions[key]
			if versions == nil {
				versions = make(map[storage.StripeVersion]*versionInfo)
				d.versions[key] = versions
				d.addVersionKeyLocked(key)
			}
			version := versions[entry.Key.StripeVersion]
			if version == nil {
				version = &versionInfo{method: method, chunks: make(map[chunkNo]chunkLocation)}
				versions[entry.Key.StripeVersion] = version
			}
			if version.method != method {
				version.invalid = true
				d.recordIntegrityError()
				d.orphans[entry.Key.ObjectID] = append(d.orphans[entry.Key.ObjectID], chunkLocation{ioIndex: index, key: entry.Key, sizeBytes: entry.SizeBytes})
				return nil
			}
			if _, exists := version.chunks[no]; exists {
				version.invalid = true
				d.recordIntegrityError()
				d.orphans[entry.Key.ObjectID] = append(d.orphans[entry.Key.ObjectID], chunkLocation{ioIndex: index, key: entry.Key, sizeBytes: entry.SizeBytes})
				return nil
			}
			if version.hasTotalLength && version.totalLength != total {
				version.invalid = true
				d.recordIntegrityError()
				return nil
			}
			version.totalLength, version.hasTotalLength = total, true
			version.chunks[no] = chunkLocation{ioIndex: index, key: entry.Key, totalLength: total, sizeBytes: entry.SizeBytes}
			if method.distributionType == distributionParity {
				if payloadSize > uint64(^uint32(0)) {
					version.invalid = true
					d.recordIntegrityError()
					return nil
				}
				if version.chunkSize == 0 {
					version.chunkSize = uint32(payloadSize)
				} else if version.chunkSize != uint32(payloadSize) {
					version.invalid = true
					d.recordIntegrityError()
					return nil
				}
			}
			return nil
		}})
		if ctx.Err() != nil {
			return NewResponse{}, ctx.Err()
		}
		if err != nil {
			if scanResult.Entries > 0 {
				usable++
			}
			continue
		}
		usable++
	}
	if usable == 0 {
		return NewResponse{}, errNoUsableIO
	}
	objects := make(map[shared.ObjectID]struct{})
	for key, versions := range d.versions {
		objects[key.objectID] = struct{}{}
		for _, version := range versions {
			version.recoverable = versionMetadataRecoverable(version)
		}
	}
	for objectID := range objects {
		d.mapMu.Lock()
		d.selectObjectVersionsLocked(objectID)
		d.mapMu.Unlock()
		d.publishObjectMetrics()
	}

	logger.Debug("Distribution initialized", "ios", len(d.ios), "usable_ios", usable, "objects", len(d.objects))
	return NewResponse{Layer: d}, nil
}

func versionMetadataRecoverable(version *versionInfo) bool {
	if version == nil || version.invalid || !version.hasTotalLength {
		return false
	}
	dataCount, parityCount := 0, 0
	for no, location := range version.chunks {
		if location.sizeBytes < 8 {
			return false
		}
		payloadSize := location.sizeBytes - 8
		if no.isParity() {
			if version.method.distributionType != distributionParity || no.index() >= version.method.numParities {
				return false
			}
			parityCount++
		} else {
			if no.index() >= version.method.numChunks {
				return false
			}
			dataCount++
		}
		if version.method.distributionType == distributionMirror {
			if no.isParity() || payloadSize != version.totalLength {
				return false
			}
		} else if payloadSize != uint64(version.chunkSize) {
			return false
		}
	}
	switch version.method.distributionType {
	case distributionMirror:
		return dataCount > 0 && parityCount == 0
	case distributionParity:
		if version.chunkSize == 0 || version.totalLength > uint64(version.chunkSize)*uint64(version.method.numChunks) || parityCount > 1 {
			return false
		}
		return dataCount == int(version.method.numChunks) || (dataCount == int(version.method.numChunks)-1 && parityCount == 1)
	default:
		return false
	}
}

func (d *Distribution) addVersionKeyLocked(key stripeIDKey) {
	if d.versionKeysByObject == nil {
		d.versionKeysByObject = make(map[shared.ObjectID]map[stripeIDKey]struct{})
	}
	keys := d.versionKeysByObject[key.objectID]
	if keys == nil {
		keys = make(map[stripeIDKey]struct{})
		d.versionKeysByObject[key.objectID] = keys
	}
	keys[key] = struct{}{}
}
func (d *Distribution) removeVersionKeyLocked(key stripeIDKey) {
	keys := d.versionKeysByObject[key.objectID]
	delete(keys, key)
	if len(keys) == 0 {
		delete(d.versionKeysByObject, key.objectID)
	}
}

// selectObjectVersionsLocked reconstructs every selected Stripe from physical
// Version metadata. It is reserved for initialization and full recovery.
// The caller holds mapMu when the selected maps are shared with runtime operations.
func (d *Distribution) selectObjectVersionsLocked(objectID shared.ObjectID) {
	delete(d.failedObjects, objectID)
	finishSelect := d.startTraceSpan("StripeVersionSelect")
	defer finishSelect(nil)
	var watermark storage.StripeVersion
	var hasWatermark bool
	for versionNo, candidate := range d.versions[stripeIDKey{objectID: objectID, stripeID: 0}] {
		if candidate.recoverable && (!hasWatermark || versionNo > watermark) {
			watermark, hasWatermark = versionNo, true
		}
	}
	if hasWatermark {
		d.watermarks[objectID] = watermark
	} else {
		delete(d.watermarks, objectID)
	}

	if _, exists := d.objects[objectID]; exists {
		d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: false})
	}
	for stripeID, stripe := range d.objects[objectID] {
		d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false})
		d.enqueueStripeClassification(objectID, stripeID, stripe, false)
	}
	delete(d.objects, objectID)
	for key := range d.versionKeysByObject[objectID] {
		d.selectStripeVersionLocked(key, watermark, hasWatermark)
	}
}

// selectStripeVersionLocked reconstructs one Stripe selection from its known
// Version candidates. The caller holds mapMu.
func (d *Distribution) selectStripeVersionLocked(key stripeIDKey, watermark storage.StripeVersion, hasWatermark bool) {
	versions := d.versions[key]
	var selected storage.StripeVersion
	var selectedInfo *versionInfo
	for versionNo, candidate := range versions {
		if !candidate.recoverable {
			continue
		}
		if hasWatermark {
			if key.stripeID == 0 && versionNo != watermark {
				continue
			}
			if key.stripeID != 0 && versionNo > watermark {
				continue
			}
		}
		if selectedInfo == nil || versionNo > selected {
			selected, selectedInfo = versionNo, candidate
		}
	}
	if selectedInfo == nil {
		if stripes := d.objects[key.objectID]; stripes != nil {
			if existing, exists := stripes[key.stripeID]; exists {
				d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: key.objectID, StripeID: key.stripeID, Present: false})
				d.enqueueStripeClassification(key.objectID, key.stripeID, existing, false)
			}
			delete(stripes, key.stripeID)
			if len(stripes) == 0 {
				if _, exists := d.objects[key.objectID]; exists {
					d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: key.objectID, Present: false})
					delete(d.objects, key.objectID)
				}
			}
		}
	} else {
		stripes := d.objects[key.objectID]
		if _, exists := stripes[key.stripeID]; !exists {
			d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: key.objectID, StripeID: key.stripeID, Present: true})
		}
		if stripes == nil {
			d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: key.objectID, Present: true})
			stripes = make(map[storage.StripeID]*stripeInfo)
			d.objects[key.objectID] = stripes
		}
		selectedStripe := &stripeInfo{
			version: selected, method: selectedInfo.method, chunkSize: selectedInfo.chunkSize,
			chunks: cloneChunks(selectedInfo.chunks),
		}
		stripes[key.stripeID] = selectedStripe
		d.enqueueStripeClassification(key.objectID, key.stripeID, selectedStripe, true)
	}
}

// [WriteCommitSelectionTransition]
// commitStripeSetSelectionLocked publishes the in-memory selection after Stripe
// 0 has been persisted. All selected Version metadata is already registered by
// writeStripeLocked; only the Stripes in this transaction are changed here.
// The caller holds mapMu and the transaction's Stripe / Version locks.
func (d *Distribution) commitStripeSetSelectionLocked(objectID shared.ObjectID, version storage.StripeVersion, stripeIDs []storage.StripeID) error {
	for _, stripeID := range stripeIDs {
		candidate := d.versions[stripeIDKey{objectID: objectID, stripeID: stripeID}][version]
		if candidate == nil || !candidate.recoverable {
			return fmt.Errorf("committed Stripe %d Version %d is not recoverable: %w", stripeID, version, ErrDataCorrupted)
		}
	}

	stripes := d.objects[objectID]
	if stripes == nil {
		d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: true})
		stripes = make(map[storage.StripeID]*stripeInfo)
		d.objects[objectID] = stripes
	}
	d.watermarks[objectID] = version
	for _, stripeID := range stripeIDs {
		key := stripeIDKey{objectID: objectID, stripeID: stripeID}
		if _, exists := stripes[stripeID]; !exists {
			d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: true})
		}
		candidate := d.versions[key][version]
		selectedStripe := &stripeInfo{
			version: version, method: candidate.method, chunkSize: candidate.chunkSize,
			chunks: cloneChunks(candidate.chunks),
		}
		stripes[stripeID] = selectedStripe
		d.enqueueStripeClassification(objectID, stripeID, selectedStripe, true)
	}
	return nil
}

func methodFromLayout(layout storage.LayoutID) (distributionMethod, chunkNo, error) {
	var method distributionMethod
	switch layout.Type {
	case storage.LayoutType(LayoutMirror):
		method = distributionMethod{distributionType: distributionMirror, numChunks: layout.DriveCount}
		if layout.Role != storage.ChunkRoleData || layout.Index == 0 {
			return method, 0, errInvalidChunk
		}
		return method, chunkNo(layout.Index - 1), nil
	case storage.LayoutType(LayoutParity):
		if layout.DriveCount < 2 {
			return method, 0, errInvalidChunk
		}
		method = distributionMethod{distributionType: distributionParity, numChunks: layout.DriveCount - 1, numParities: 1}
		if layout.Role == storage.ChunkRoleParity {
			if layout.Index != 1 {
				return method, 0, errInvalidChunk
			}
			return method, parityFlag, nil
		}
		if layout.Role != storage.ChunkRoleData || layout.Index == 0 {
			return method, 0, errInvalidChunk
		}
		return method, chunkNo(layout.Index - 1), nil
	default:
		return method, 0, errInvalidDistributionMethod
	}
}

func layoutFor(method distributionMethod, no chunkNo) storage.LayoutID {
	count := method.numChunks
	if method.distributionType == distributionParity {
		count++
	}
	role, index := storage.ChunkRoleData, no.index()+1
	if no.isParity() {
		role, index = storage.ChunkRoleParity, 1
	}
	typ := storage.LayoutType(LayoutMirror)
	if method.distributionType == distributionParity {
		typ = storage.LayoutType(LayoutParity)
	}
	return storage.LayoutID{Type: typ, DriveCount: count, Role: role, Index: index}
}
func encodeChunk(total uint64, data []byte) []byte {
	result := make([]byte, 8+len(data))
	binary.BigEndian.PutUint64(result[:8], total)
	copy(result[8:], data)
	return result
}
func decodeChunk(data []byte) (uint64, []byte, error) {
	if len(data) < 8 {
		return 0, nil, errInvalidChunk
	}
	return binary.BigEndian.Uint64(data[:8]), append([]byte(nil), data[8:]...), nil
}
func cloneChunks(source map[chunkNo]chunkLocation) map[chunkNo]chunkLocation {
	result := make(map[chunkNo]chunkLocation, len(source))
	for no, loc := range source {
		loc.data = append([]byte(nil), loc.data...)
		result[no] = loc
	}
	return result
}
func (d *Distribution) nextVersion(key stripeIDKey) storage.StripeVersion {
	var max storage.StripeVersion
	for version := range d.versions[key] {
		if version > max {
			max = version
		}
	}
	for _, location := range d.orphans[key.objectID] {
		if location.key.StripeID == key.stripeID && location.key.StripeVersion > max {
			max = location.key.StripeVersion
		}
	}
	return max + 1
}

func expectedChunkNos(method distributionMethod) []chunkNo {
	result := make([]chunkNo, 0, int(method.numChunks)+int(method.numParities))
	for index := uint8(0); index < method.numChunks; index++ {
		result = append(result, chunkNo(index))
	}
	for index := uint8(0); index < method.numParities; index++ {
		result = append(result, parityFlag|chunkNo(index))
	}
	return result
}

func (d *Distribution) SetTraceRecorder(recorder shared.TraceRecorder) {
	d.trace = recorder
	for _, layer := range d.ios {
		layer.SetTraceRecorder(recorder)
	}
}

// SetMetricsPublisher connects physical-file lifecycle facts to the Metrics queue.
func (d *Distribution) SetMetricsPublisher(publisher metrics.Publisher) {
	d.mapMu.Lock()
	d.metricsPublisherMu.Lock()
	if d.metricsPublisher == publisher {
		d.metricsPublisherMu.Unlock()
		d.mapMu.Unlock()
		return
	}
	d.metricsPublisher = publisher
	pendingIntegrityErrors := d.metricsPendingIntegrityErrors
	if publisher != nil {
		d.metricsPendingIntegrityErrors = 0
	}
	d.metricsPublisherMu.Unlock()
	if publisher != nil {
		if pendingIntegrityErrors > 0 {
			d.enqueueMetricsEvents(metrics.DistributionIntegrityErrorObserved{Count: pendingIntegrityErrors})
		}
		objectIDs := make(map[shared.ObjectID]struct{})
		for objectID := range d.objects {
			objectIDs[objectID] = struct{}{}
		}
		for objectID := range d.versionKeysByObject {
			objectIDs[objectID] = struct{}{}
		}
		for objectID := range d.orphans {
			objectIDs[objectID] = struct{}{}
		}
		for objectID := range d.stripeLockCountByObject {
			objectIDs[objectID] = struct{}{}
		}
		for key, versions := range d.versions {
			for versionNo, version := range versions {
				d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: key.objectID, StripeID: key.stripeID, Version: versionNo, Present: true})
				d.enqueueVersionState(key.objectID, key.stripeID, versionNo, version, true)
				for chunk, location := range version.chunks {
					d.enqueueVersionChunk(key.objectID, key.stripeID, versionNo, chunk, location, true)
					d.enqueueChunkCacheResidency(key.objectID, key.stripeID, versionNo, chunk, metrics.DistributionChunkCacheVersion, location, true)
				}
				for chunk := range version.missing {
					d.enqueueVersionMissing(key.objectID, key.stripeID, versionNo, chunk, true)
				}
			}
		}
		for objectID, stripes := range d.objects {
			d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: true})
			for stripeID, stripe := range stripes {
				d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: true})
				d.enqueueStripeClassification(objectID, stripeID, stripe, true)
				for chunk, location := range stripe.chunks {
					d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, true)
				}
			}
		}
		for objectID, locations := range d.orphans {
			for _, location := range locations {
				d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: true})
			}
			objectIDs[objectID] = struct{}{}
		}
		for objectID := range objectIDs {
			d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: objectID, Count: d.stripeLockCountByObject[objectID]})
		}
	}
	d.mapMu.Unlock()
	d.publishObjectMetrics()
}
func (d *Distribution) getMetricsPublisher() metrics.Publisher {
	d.metricsPublisherMu.RLock()
	defer d.metricsPublisherMu.RUnlock()
	return d.metricsPublisher
}

func (d *Distribution) publishMetricsEvent(ctx context.Context, event metrics.Event) {
	publisher := d.getMetricsPublisher()
	if publisher == nil {
		return
	}
	if err := publisher.Publish(ctx, event); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) {
		d.logger.Error("publish Metrics event failed", "event", event.Kind(), "error", err)
	}
}

func (d *Distribution) publishPhysicalFileRemoved(location chunkLocation) {
	if location.missing {
		d.enqueueMetricsEvents(metrics.PhysicalFileRemovedMissing{FileKey: location.key})
	} else {
		d.enqueueMetricsEvents(metrics.PhysicalFileRemoved{FileKey: location.key})
	}
}
