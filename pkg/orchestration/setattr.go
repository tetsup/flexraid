package orchestration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

type SetAttrRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
	Handle   *FileHandle

	Mode            *uint32
	UID             *uint32
	GID             *uint32
	Size            *uint64
	Atime           *time.Time
	Mtime           *time.Time
	AtimeNow        bool
	MtimeNow        bool
	DenyCacheGrowth func() bool
}

type SetAttrResponse struct{}

// SetAttr updates logical attributes. A handle is optional, as FUSE may invoke
// setattr for path-based operations without an open file description.
func (layer *Orchestration) SetAttr(request SetAttrRequest) (response SetAttrResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("SetAttr", started, err) }()
	group, lockErr := layer.lockFileObjectsWithModes(request.ObjectID, objectLockShared, objectLockExclusive)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	return layer.setAttrLocked(request, group)
}

func (layer *Orchestration) setAttrLocked(request SetAttrRequest, group *objectLockGroup) (response SetAttrResponse, err error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}
	if (request.Atime != nil && request.AtimeNow) || (request.Mtime != nil && request.MtimeNow) {
		return response, os.ErrInvalid
	}

	object := layer.getObject(request.ObjectID)
	exists := object != nil
	if !exists {
		return response, os.ErrNotExist
	}
	if request.Handle != nil {
		request.Handle.mu.RLock()
		defer request.Handle.mu.RUnlock()
	}
	if object.file != nil {
		object.file.mu.Lock()
		defer object.file.mu.Unlock()
		if err := layer.prepareFileWriteLocked(ctx, object.file); err != nil {
			return response, err
		}
	}
	if object.header.Deleted &&
		(request.Handle == nil || object.file == nil || openHandleCount(object.file) == 0) {
		return response, os.ErrNotExist
	}
	if request.Size != nil && object.header.Kind != objectKindFile && object.header.Kind != objectKindHardLink {
		return response, syscall.EINVAL
	}
	if request.Mode != nil && object.header.Kind == objectKindSymlink {
		return response, syscall.EPERM
	}

	var handle *FileHandle
	if request.Handle != nil {
		handle = request.Handle
		if handle.closed || handle.runtimeFile == nil {
			return response, os.ErrInvalid
		}
		if handle.accessMode == AccessModeReadOnly && request.Size != nil {
			return response, os.ErrPermission
		}
		if object.file == nil || object.file != handle.runtimeFile {
			return response, fmt.Errorf("handle does not refer to object %s: %w", request.ObjectID.String(), os.ErrInvalid)
		}
	}

	now := time.Now()
	if object.file != nil {
		file := object.file
		if err = ctx.Err(); err != nil {
			return response, err
		}

		// Apply changes to a private snapshot. A failed synchronous persistence
		// must not leak the requested attributes or partially rebuilt cache into
		// the live Runtime file.
		changedStripeIDs := []uint64{0}
		staged := &runtimeFile{
			objectID: file.objectID, header: file.header, openCount: file.openCount,
			stripeCache: make(map[uint64]*stripeCacheEntry),
		}
		next := file.header
		if request.Size != nil && *request.Size != next.Size {
			if err = layer.validateResizeCapacity(ctx, file.header, *request.Size); err != nil {
				return response, err
			}
			next, err = updateHeader(next, *request.Size, now)
			if err != nil {
				return response, err
			}
			plan, planErr := planPlacementForResize(file.header, *request.Size)
			if planErr != nil {
				return response, planErr
			}
			changedStripeIDs = make([]uint64, 0, len(plan))
			for _, placement := range plan {
				changedStripeIDs = append(changedStripeIDs, placement.StripeID)
			}
			if len(plan) > 1 {
				next.Layout.ChunkSize = plan[1].ChunkSize
			} else {
				next.Layout.ChunkSize = cfg.MinimumChunkSize
			}
			if err = applyAttributeChanges(&next, request, now); err != nil {
				return response, err
			}
			staged.stripeCache = file.stripeCache
			if err = layer.rebuildFileCacheFromStripes(ctx, staged, file, file.header, next, plan, ^uint64(0), nil, request.DenyCacheGrowth, group); err != nil {
				return response, err
			}
		} else {
			staged.stripeCache = cloneStripeCache(file.stripeCache)
			staged.zeroStripeRanges = cloneStripeRanges(file.zeroStripeRanges)
			if err = applyAttributeChanges(&next, request, now); err != nil {
				return response, err
			}
			if next != file.header {
				if err = layer.updateHeaderStripeLocked(ctx, staged, next); err != nil {
					return response, err
				}
			}
		}

		staged.header = next
		if request.DenyCacheGrowth != nil && request.DenyCacheGrowth() && stripeCacheWouldGrow(file.stripeCache, staged.stripeCache) {
			return response, distribution.ErrCacheLimited
		}
		if handle == nil {
			if _, err = layer.persistDirtyStripesLocked(ctx, staged, false, nil); err != nil {
				return response, err
			}
		}
		if request.Size != nil && *request.Size != file.header.Size {
			replaceStripeCacheEntries(file, staged.stripeCache, nil, group)
		} else {
			replaceStripeCacheEntries(file, staged.stripeCache, changedStripeIDs, group)
		}
		sizeChanged := request.Size != nil && *request.Size != file.header.Size
		if sizeChanged || (handle == nil && len(staged.zeroStripeRanges) == 0) {
			layer.replaceZeroStripeRangesLocked(file, staged.zeroStripeRanges, group)
		}
		file.header = staged.header
		layer.enqueueDirtyWritebackLocked(file)
		layer.putHeader(file.objectID, staged.header)
		if candidateObject := layer.getObject(file.objectID); candidateObject != nil {
			if refreshErr := layer.refreshCleanupCandidatesForObjectLocked(ctx, candidateObject, group); refreshErr != nil && layer.logger != nil {
				layer.logger.Error("refresh Cleanup candidate FileKeys after SetAttr", "object_id", file.objectID.String(), "error", refreshErr)
			}
		}
		return response, nil
	}

	// Namespace-only objects have no shared data Runtime. Persist their updated
	// Header before publishing it in memory.
	next := object.header
	if request.Size != nil && *request.Size != next.Size {
		return response, syscall.EINVAL
	}
	if err = applyAttributeChanges(&next, request, now); err != nil {
		return response, err
	}
	if next == object.header {
		return response, nil
	}
	if err = layer.persistObjectHeader(ctx, next, group); err != nil {
		return response, err
	}
	object.header = next
	layer.putHeader(request.ObjectID, next)
	return response, nil
}

func applyAttributeChanges(next *header, request SetAttrRequest, now time.Time) error {
	changed := false
	if request.Mode != nil && next.Mode != *request.Mode {
		next.Mode = *request.Mode
		changed = true
	}
	if request.UID != nil && next.UID != *request.UID {
		next.UID = *request.UID
		changed = true
	}
	if request.GID != nil && next.GID != *request.GID {
		next.GID = *request.GID
		changed = true
	}
	if request.Atime != nil && !next.Atime.Equal(*request.Atime) {
		next.Atime = *request.Atime
		changed = true
	} else if request.AtimeNow {
		next.Atime = now
		changed = true
	}
	if request.Mtime != nil && !next.Mtime.Equal(*request.Mtime) {
		next.Mtime = *request.Mtime
		changed = true
	} else if request.MtimeNow {
		next.Mtime = now
		changed = true
	}
	if changed {
		next.Ctime = now
	}
	return nil
}

func (layer *Orchestration) updateHeaderStripeLocked(ctx context.Context, file *runtimeFile, next header) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	headerBytes, err := next.MarshalBinary()
	if err != nil {
		return err
	}
	if uint64(len(headerBytes)) > cfg.HeaderReservedSize {
		return fmt.Errorf("serialized Header exceeds reserved area")
	}
	if file.stripeCache == nil {
		file.stripeCache = make(map[uint64]*stripeCacheEntry)
	}
	if _, err := geometryFor(next, storage.StripeID(0)); err != nil {
		return err
	}
	entry := file.stripeCache[0]
	if entry == nil {
		return fmt.Errorf("Stripe 0 cache is missing for Object %s: %w", file.objectID.String(), distribution.ErrDataCorrupted)
	}
	entry = &stripeCacheEntry{data: append([]byte(nil), entry.data...), version: entry.version, state: entry.state}
	if len(entry.data) < int(cfg.HeaderReservedSize) {
		entry.data = append(entry.data, make([]byte, int(cfg.HeaderReservedSize)-len(entry.data))...)
	}
	copy(entry.data[:len(headerBytes)], headerBytes)
	entry.state = stripeCacheDirty
	file.stripeCache[0] = entry
	return nil
}

// persistDirtyStripesLocked persists the dirty cache entries in StripeID order.
func (layer *Orchestration) persistDirtyStripesLocked(ctx context.Context, file *runtimeFile, sync bool, group *objectLockGroup) (uint32, error) {
	if file.stripeCache == nil {
		file.stripeCache = make(map[uint64]*stripeCacheEntry)
	}
	flagStripeID, maxStripeID, err := zeroStripeFlagFileID(file.header)
	if err != nil {
		return 0, err
	}
	extendedFlags := encodeExtendedZeroStripeFlags(file.zeroStripeRanges, maxStripeID)
	if len(extendedFlags) > 0 {
		flagGeometry, geometryErr := zeroStripeFlagGeometry(file.header)
		if geometryErr != nil {
			return 0, geometryErr
		}
		if uint64(len(extendedFlags)) > flagGeometry.Capacity {
			return 0, fmt.Errorf("extended zero-Stripe flag file length %d exceeds one Stripe capacity %d", len(extendedFlags), flagGeometry.Capacity)
		}
	}
	if len(extendedFlags) == 0 {
		delete(file.stripeCache, uint64(flagStripeID))
	}
	work := make([]stripeRange, 0, len(file.stripeCache)+1)
	for id, entry := range file.stripeCache {
		if entry != nil && entry.state == stripeCacheDirty {
			work = append(work, stripeRange{start: id, end: id})
		}
	}
	if len(work) == 0 {
		return 0, nil
	}
	sort.Slice(work, func(i, j int) bool { return work[i].start < work[j].start })
	merged := make([]stripeRange, 0, len(work))
	for _, item := range work {
		if len(merged) == 0 {
			merged = append(merged, item)
			continue
		}
		last := &merged[len(merged)-1]
		if item.start <= last.end || (last.end != ^uint64(0) && item.start == last.end+1) {
			if item.end > last.end {
				last.end = item.end
			}
			continue
		}
		merged = append(merged, item)
	}

	hasStripe0 := false
	hasDataStripe := false
	for _, item := range merged {
		hasStripe0 = hasStripe0 || item.start == 0
		hasDataStripe = hasDataStripe || item.end >= 1
	}
	if hasDataStripe && !hasStripe0 {
		stripe0, err := layer.loadStripeForWriteLocked(ctx, file, mustGeometry(file.header, 0))
		if err != nil {
			return 0, fmt.Errorf("load Stripe 0 commit record: %w", err)
		}
		stripe0.state = stripeCacheDirty
		file.stripeCache[0] = stripe0
		merged = append(merged, stripeRange{start: 0, end: 0})
		sort.Slice(merged, func(i, j int) bool { return merged[i].start < merged[j].start })
	}

	stripe0 := file.stripeCache[0]
	if stripe0 == nil {
		return 0, fmt.Errorf("Stripe 0 cache is missing for Object %s: %w", file.objectID.String(), distribution.ErrDataCorrupted)
	}
	if len(stripe0.data) < int(cfg.HeaderReservedSize) {
		stripe0.data = append(stripe0.data, make([]byte, int(cfg.HeaderReservedSize)-len(stripe0.data))...)
	}
	if err := encodeInlineZeroStripeFlags(stripe0.data, file.zeroStripeRanges); err != nil {
		return 0, err
	}
	stripe0.state = stripeCacheDirty
	file.stripeCache[0] = stripe0
	if len(extendedFlags) > 0 {
		file.stripeCache[uint64(flagStripeID)] = &stripeCacheEntry{data: extendedFlags, state: stripeCacheDirty}
		merged = append(merged, stripeRange{start: uint64(flagStripeID), end: uint64(flagStripeID)})
		sort.Slice(merged, func(i, j int) bool { return merged[i].start < merged[j].start })
	} else {
		delete(file.stripeCache, uint64(flagStripeID))
	}

	targetVersion := storage.StripeVersion(1)
	finishWatermark := layer.startTraceSpan("PersistWatermarkLookup")
	watermarkResponse, watermarkErr := layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: ctx, ObjectID: file.objectID,
	})
	finishWatermark(watermarkErr)
	if watermarkErr == nil {
		if stripe0 := file.stripeCache[0]; stripe0 != nil && stripe0.version != watermarkResponse.Version {
			return 0, fmt.Errorf("cached Stripe 0 Version %d differs from committed watermark %d: %w", stripe0.version, watermarkResponse.Version, distribution.ErrDataCorrupted)
		}
		targetVersion = watermarkResponse.Version + 1
	} else if !errors.Is(watermarkErr, distribution.ErrStripeNotFound) {
		return 0, fmt.Errorf("get Stripe 0 watermark for Object %s: %w", file.objectID.String(), watermarkErr)
	}

	finishPlacement := layer.startTraceSpan("PersistPlacementReservation")
	placementPlan, err := layer.reserveDirtyStripePlacement(ctx, file, merged)
	finishPlacement(err)
	if err != nil {
		return 0, err
	}
	attemptedWrite := false
	if placementPlan.reservationID != "" {
		defer func() {
			if attemptedWrite {
				layer.placementReservations.CompletePlacementReservation(placementPlan.reservationID)
			} else {
				layer.placementReservations.ReleasePlacementCapacity(placementPlan.reservationID)
			}
		}()
	}

	stripeIDs := make([]storage.StripeID, 0)
	for _, item := range merged {
		for id := item.start; ; id++ {
			stripeIDs = append(stripeIDs, storage.StripeID(id))
			if id == item.end {
				break
			}
		}
	}

	indexesByStripe := placementPlan.indexesByStripe
	if layer.placementReservations == nil {
		indexesByStripe = make(map[uint64][]int, len(stripeIDs))
		var capacity distribution.CapacityResponse
		capacityLoaded := false
		for _, stripeID := range stripeIDs {
			id := uint64(stripeID)
			geometry, geometryErr := geometryFor(file.header, stripeID)
			if stripeID == flagStripeID {
				geometry, geometryErr = zeroStripeFlagGeometry(file.header)
			}
			if geometryErr != nil {
				return 0, geometryErr
			}
			required := int(geometry.Layout.NumChunks)
			if geometry.Layout.Type == distribution.LayoutParity {
				required++
			}
			placement, placementErr := layer.distribution.StripeIOIndexes(distribution.StripeIOIndexesRequest{
				Context: ctx, ObjectID: file.objectID, StripeID: stripeID,
			})
			indexes := placement.IOIndexes
			if placementErr != nil || len(indexes) != required {
				if !capacityLoaded {
					capacity, err = layer.distribution.GetCapacity(distribution.CapacityRequest{Context: ctx})
					if err != nil {
						return 0, fmt.Errorf("read I/O capacities: %w", err)
					}
					capacityLoaded = true
				}
				indexes, err = selectIOIndexes(capacity.Capacities, required)
				if err != nil {
					return 0, fmt.Errorf("select I/O devices for stripe %d: %w", id, err)
				}
			}
			indexesByStripe[id] = indexes
		}
	}

	var zeroData []byte
	finishWriteStripeSet := layer.startTraceSpan("PersistWriteStripeSet")
	writeResponse, writeErr := layer.distribution.WriteStripeSet(distribution.WriteStripeSetRequest{
		Context: ctx, ObjectID: file.objectID, Version: targetVersion, Sync: sync, StripeIDs: stripeIDs,
		LoadStripe: func(ctx context.Context, stripeID storage.StripeID) (distribution.WriteStripeRequest, error) {
			id := uint64(stripeID)
			entry := file.stripeCache[id]
			isZero := containsStripeRange(file.zeroStripeRanges, id)
			geometry, geometryErr := geometryFor(file.header, stripeID)
			if stripeID == flagStripeID {
				geometry, geometryErr = zeroStripeFlagGeometry(file.header)
			}
			if geometryErr != nil {
				return distribution.WriteStripeRequest{}, geometryErr
			}
			data := []byte(nil)
			if entry != nil && entry.state == stripeCacheDirty {
				data = entry.data
			} else if isZero {
				if zeroData == nil || uint64(len(zeroData)) != geometry.Capacity {
					zeroData = make([]byte, int(geometry.Capacity))
				}
				data = zeroData
			} else {
				return distribution.WriteStripeRequest{}, fmt.Errorf("Stripe %d is not dirty", stripeID)
			}

			required := int(geometry.Layout.NumChunks)
			if geometry.Layout.Type == distribution.LayoutParity {
				required++
			}
			indexes, planned := indexesByStripe[id]
			if !planned || len(indexes) != required {
				return distribution.WriteStripeRequest{}, fmt.Errorf("stripe %d is missing a valid placement plan", id)
			}
			return distribution.WriteStripeRequest{
				Context: ctx, ObjectID: file.objectID, StripeID: stripeID,
				ChunkSize: geometry.ChunkSize, Version: targetVersion, Layout: geometry.Layout,
				IOIndexes: indexes, Data: data,
			}, nil
		},
	})
	finishWriteStripeSet(writeErr)
	if writeResponse.WrittenChunks > 0 {
		attemptedWrite = true
	}
	if writeErr != nil {
		return writeResponse.WrittenStripes, fmt.Errorf("persist Object %s Version %d: %w", file.objectID.String(), targetVersion, writeErr)
	}

	// Cache entries become clean only after Stripe 0 has committed the same
	// Version. On any earlier failure, every edited entry remains dirty.
	for _, entry := range file.stripeCache {
		if entry != nil && entry.state == stripeCacheDirty {
			entry.version = targetVersion
			entry.state = stripeCacheClean
		}
	}
	delete(file.stripeCache, uint64(flagStripeID))
	return writeResponse.WrittenStripes, nil
}
