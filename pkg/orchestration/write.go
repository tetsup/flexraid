package orchestration

import (
	"context"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

type WriteRequest struct {
	Context         context.Context
	Handle          *FileHandle
	ObjectID        shared.ObjectID
	Offset          uint64
	Data            []byte
	DenyCacheGrowth func() bool
}

type WriteResponse struct {
	Written uint32
}

// Write updates logical file content in the shared stripe cache.
func (layer *Orchestration) Write(request WriteRequest) (response WriteResponse, err error) {
	started := time.Now()
	defer func() {
		layer.recordOperationWithMetadata("Write", started, err, shared.TraceMetadata{ObjectID: request.ObjectID.String()})
	}()
	if len(request.Data) == 0 {
		return layer.writeLocked(request, nil)
	}
	finishLockWait := layer.startTraceSpan("WriteLockWait")
	group, lockErr := layer.lockFileObjectsWithModes(request.ObjectID, objectLockShared, objectLockExclusive)
	finishLockWait(lockErr)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	return layer.writeLocked(request, group)
}

func (layer *Orchestration) writeLocked(request WriteRequest, group *objectLockGroup) (response WriteResponse, err error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}
	if request.Handle == nil {
		return response, os.ErrInvalid
	}
	if uint64(len(request.Data)) > uint64(^uint32(0)) {
		return response, fmt.Errorf("write request exceeds maximum size: %w", os.ErrInvalid)
	}
	handle := request.Handle
	handle.mu.RLock()
	defer handle.mu.RUnlock()
	if handle.closed || handle.runtimeFile == nil {
		return response, os.ErrInvalid
	}
	if handle.accessMode == AccessModeReadOnly {
		return response, os.ErrPermission
	}

	object := layer.getObject(request.ObjectID)
	exists := object != nil
	if !exists {
		return response, os.ErrNotExist
	}
	if (object.header.Kind != objectKindFile && object.header.Kind != objectKindHardLink) ||
		object.file == nil || object.file != handle.runtimeFile {
		return response, fmt.Errorf("handle does not refer to writable file %s: %w", request.ObjectID.String(), os.ErrInvalid)
	}
	if len(request.Data) == 0 {
		return response, nil
	}

	file := handle.runtimeFile
	finishFileLockWait := layer.startTraceSpan("WriteFileLockWait")
	file.mu.Lock()
	finishFileLockWait(nil)
	defer file.mu.Unlock()
	finishPrepare := layer.startTraceSpan("WritePrepare")
	err = layer.prepareFileWriteLocked(ctx, file)
	finishPrepare(err)
	if err != nil {
		return response, err
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}

	// Build changes in a private cache. Resize rebuilds only the destination
	// stripes and must not clone the old cache first.
	staged := &runtimeFile{
		objectID: file.objectID, header: file.header, openCount: file.openCount,
		stripeCache:   make(map[uint64]*stripeCacheEntry),
		stripeLockSet: stripeCacheLockSetFor(file),
	}
	oldHeader := file.header
	writeOffset := request.Offset
	if handle.append {
		writeOffset = oldHeader.Size
	}
	writeEnd := writeOffset + uint64(len(request.Data))
	if writeEnd < writeOffset {
		return response, os.ErrInvalid
	}
	newSize := oldHeader.Size
	if writeEnd > newSize {
		newSize = writeEnd
	}
	if newSize != oldHeader.Size {
		if err = layer.validateResizeCapacity(ctx, oldHeader, newSize); err != nil {
			return response, err
		}
	}
	finishStripeSelection := layer.startTraceSpan("WriteStripeSelection")
	targetStripeIDs, lockErr := layer.writeCacheStripeIDs(oldHeader, newSize, writeOffset, uint64(len(request.Data)))
	finishStripeSelection(lockErr)
	if lockErr != nil {
		return response, lockErr
	}
	finishStripeCacheLockWait := layer.startTraceSpan("WriteStripeCacheLockWait")
	stripeUnlocks := lockStripeCacheIDs(file, targetStripeIDs, true, group)
	finishStripeCacheLockWait(nil)
	defer unlockStripeCacheIDs(stripeUnlocks)

	if newSize == oldHeader.Size {
		finishCacheClone := layer.startTraceSpan("WriteCacheIndexClone")
		staged.stripeCache = cloneStripeCacheIndex(file.stripeCache)
		finishCacheClone(nil)
		staged.zeroStripeRanges = cloneStripeRanges(file.zeroStripeRanges)
	}
	if newSize != oldHeader.Size {
		nextHeader, headerErr := updateHeader(oldHeader, newSize, time.Now())
		if headerErr != nil {
			return response, headerErr
		}
		plan, planErr := planPlacementForResize(oldHeader, newSize)
		if planErr != nil {
			return response, planErr
		}
		if len(plan) > 1 {
			nextHeader.Layout.ChunkSize = plan[1].ChunkSize
		} else {
			nextHeader.Layout.ChunkSize = cfg.MinimumChunkSize
		}
		// The rebuild reads old cached stripes but never mutates them. Share the
		// old map until the complete destination cache is ready.
		staged.stripeCache = file.stripeCache
		staged.zeroStripeRanges = file.zeroStripeRanges
		finishResizeRebuild := layer.startTraceSpan("WriteResizeRebuild")
		err = layer.rebuildFileCacheFromStripes(ctx, staged, file, oldHeader, nextHeader, plan, writeOffset, request.Data, request.DenyCacheGrowth, group)
		finishResizeRebuild(err)
		if err != nil {
			return response, err
		}
		staged.header = nextHeader
	} else {
		finishCacheUpdate := layer.startTraceSpan("WriteCacheUpdate")
		cacheUpdateFinished := false
		defer func() {
			if !cacheUpdateFinished {
				finishCacheUpdate(err)
			}
		}()
		nextHeader := oldHeader
		now := time.Now()
		nextHeader.Mtime, nextHeader.Ctime = now, now
		geometry, local, locateErr := locateFileOffset(nextHeader, writeOffset)
		if locateErr != nil {
			return response, locateErr
		}
		remaining := request.Data
		dirty := make(map[uint64]*stripeCacheEntry)
		for len(remaining) > 0 {
			g := geometry
			entry, loadErr := layer.loadStripeForWriteWithPolicyLocked(ctx, file, g, request.DenyCacheGrowth, group)
			if loadErr != nil {
				return response, loadErr
			}
			localOffset := local
			count := uint64(len(remaining))
			available := g.Capacity - (localOffset - g.DataOffset)
			if count > available {
				count = available
			}
			end := localOffset + count
			if uint64(len(entry.data)) < end {
				entry.data = append(entry.data, make([]byte, int(end)-len(entry.data))...)
			}
			copy(entry.data[int(localOffset):int(end)], remaining[:int(count)])
			dirty[uint64(g.StripeID)] = entry
			staged.stripeCache[uint64(g.StripeID)] = entry
			remaining = remaining[int(count):]
			writeOffset += count
			if len(remaining) > 0 {
				geometry, local, locateErr = locateFileOffset(nextHeader, writeOffset)
				if locateErr != nil {
					return response, locateErr
				}
			}
		}
		finishHeaderMarshal := layer.startTraceSpan("WriteHeaderMarshal")
		headerBytes, marshalErr := nextHeader.MarshalBinary()
		finishHeaderMarshal(marshalErr)
		if marshalErr != nil {
			return response, marshalErr
		}
		headerEntry := dirty[0]
		if headerEntry == nil {
			var loadErr error
			headerEntry, loadErr = layer.loadStripeForWriteWithPolicyLocked(ctx, file, mustGeometry(nextHeader, 0), request.DenyCacheGrowth, group)
			if loadErr != nil {
				return response, loadErr
			}
		}
		if len(headerEntry.data) < int(cfg.HeaderReservedSize) {
			headerEntry.data = append(headerEntry.data, make([]byte, int(cfg.HeaderReservedSize)-len(headerEntry.data))...)
		}
		copy(headerEntry.data[:len(headerBytes)], headerBytes)
		dirty[0] = headerEntry
		staged.stripeCache[0] = headerEntry
		for id, entry := range dirty {
			entry.state = stripeCacheDirty
			staged.stripeCache[id] = entry
		}
		staged.header = nextHeader
		finishCacheUpdate(nil)
		cacheUpdateFinished = true
	}

	if request.DenyCacheGrowth != nil && request.DenyCacheGrowth() && stripeCacheWouldGrow(file.stripeCache, staged.stripeCache) {
		return response, distribution.ErrCacheLimited
	}

	if handle.syncMode != SyncModeNone {
		finishCommit := layer.startTraceSpan("WriteCommit")
		var persisted uint32
		persisted, err = layer.persistDirtyStripesLocked(ctx, staged, true, nil)
		if persisted > 0 {
		}
		finishCommit(err)
		if err != nil {
			return response, err
		}
	}
	finishPublish := layer.startTraceSpan("WriteCachePublish")
	if newSize != oldHeader.Size {
		replaceStripeCacheEntries(file, staged.stripeCache, nil, group)
	} else {
		replaceStripeCacheEntries(file, staged.stripeCache, targetStripeIDs, group)
	}
	file.header = staged.header
	if newSize != oldHeader.Size || handle.syncMode != SyncModeNone {
		layer.replaceZeroStripeRangesLocked(file, staged.zeroStripeRanges, group)
	} else {
		// A same-size Write materializes only the stripes it touched. Remove
		// those identities after the cache mutation commits, not while loading
		// staged data, so a failed Write cannot lose its zero-range source.
		for _, stripeID := range targetStripeIDs {
			layer.removeZeroStripeRangeLocked(file, stripeID, group)
		}
	}
	layer.enqueueDirtyWritebackLocked(file)
	if candidateObject := layer.getObject(file.objectID); candidateObject != nil {
		if refreshErr := layer.refreshCleanupCandidatesForObjectLocked(ctx, candidateObject, group); refreshErr != nil && layer.logger != nil {
			layer.logger.Error("refresh Cleanup candidate FileKeys after Write", "object_id", file.objectID.String(), "error", refreshErr)
		}
	}
	response.Written = uint32(len(request.Data))
	finishPublish(nil)
	return response, nil
}

func (layer *Orchestration) writeCacheStripeIDs(h header, newSize, offset, length uint64) ([]uint64, error) {
	ids := []uint64{0}
	nextHeader := h
	nextHeader.Size = newSize
	if newSize != h.Size {
		plan, err := planPlacementForResize(h, newSize)
		if err != nil {
			return nil, err
		}
		if len(plan) > 1 {
			nextHeader.Layout.ChunkSize = plan[1].ChunkSize
		} else {
			nextHeader.Layout.ChunkSize = cfg.MinimumChunkSize
		}
		var destinationOffset uint64
		writeEnd := offset + length
		for _, placement := range plan {
			destinationEnd := destinationOffset + placement.DataSize
			overlapStart := destinationOffset
			if offset > overlapStart {
				overlapStart = offset
			}
			overlapEnd := destinationEnd
			if writeEnd < overlapEnd {
				overlapEnd = writeEnd
			}
			hasWrite := overlapStart < overlapEnd
			unchanged := false
			if placement.StripeID > 0 && destinationEnd <= h.Size && !hasWrite {
				oldGeometry, geometryErr := geometryFor(h, storage.StripeID(placement.StripeID))
				newLayout, layoutErr := distributionLayout(placement.Layout)
				unchanged = geometryErr == nil && layoutErr == nil && oldGeometry.FileOffset == destinationOffset && oldGeometry.ChunkSize == placement.ChunkSize && oldGeometry.Layout == newLayout
			}
			if !unchanged {
				ids = append(ids, placement.StripeID)
			}
			destinationOffset = destinationEnd
		}
	} else {
		end := offset + length
		if end < offset {
			return nil, os.ErrInvalid
		}
		for position := offset; position < end; {
			geometry, _, err := locateFileOffset(h, position)
			if err != nil {
				return nil, err
			}
			ids = append(ids, uint64(geometry.StripeID))
			stripeEnd := geometry.FileOffset + geometry.Capacity
			if stripeEnd <= position {
				return nil, fmt.Errorf("invalid Stripe geometry for Stripe %d", geometry.StripeID)
			}
			position = stripeEnd
		}
	}

	// The extended flag Stripe is Header-owned metadata. Its old and new
	// locations join the same Object lock group as Stripe 0 and data Stripes.
	for _, candidate := range []header{h, nextHeader} {
		if flagID, maxID, err := zeroStripeFlagFileID(candidate); err == nil && maxID >= extendedZeroStripeFirstID {
			ids = append(ids, uint64(flagID))
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	unique := ids[:0]
	for _, id := range ids {
		if len(unique) == 0 || unique[len(unique)-1] != id {
			unique = append(unique, id)
		}
	}
	return unique, nil
}

func mustGeometry(h header, id storage.StripeID) stripeGeometry {
	g, _ := geometryFor(h, id)
	return g
}

func (layer *Orchestration) loadStripeForWriteLocked(ctx context.Context, file *runtimeFile, g stripeGeometry, groups ...*objectLockGroup) (*stripeCacheEntry, error) {
	return layer.loadStripeForWriteWithPolicyLocked(ctx, file, g, nil, groups...)
}

func (layer *Orchestration) loadStripeForWriteWithPolicyLocked(ctx context.Context, file *runtimeFile, g stripeGeometry, denyCacheGrowth func() bool, groups ...*objectLockGroup) (*stripeCacheEntry, error) {
	return layer.readStripeCacheEntryLocked(ctx, file, g, file.header, true, denyCacheGrowth, groups...)
}

func stripeCachePayloadBytes(cache map[uint64]*stripeCacheEntry) uint64 {
	var total uint64
	for _, entry := range cache {
		if entry != nil {
			total += uint64(len(entry.data))
		}
	}
	return total
}

func stripeCacheWouldGrow(current, next map[uint64]*stripeCacheEntry) bool {
	for stripeID := range next {
		if _, exists := current[stripeID]; !exists {
			return true
		}
	}
	return stripeCachePayloadBytes(next) > stripeCachePayloadBytes(current)
}

// [PlacementResizeTransition]
// [PlacementResizeStripeChange]
// rebuildFileCacheFromStripes maps old logical ranges to the new stripe geometry.
// It never assembles the whole file into one byte slice; each source and destination
// operation is bounded by an individual stripe.
func (layer *Orchestration) rebuildFileCacheFromStripes(
	ctx context.Context,
	destination, source *runtimeFile,
	oldHeader, newHeader header,
	plan []stripePlacement,
	writeOffset uint64,
	writeData []byte,
	denyCacheGrowth func() bool,
	group *objectLockGroup,
) error {
	headerBytes, err := newHeader.MarshalBinary()
	if err != nil {
		return err
	}
	stripe0Cache := source.stripeCache[0]
	if stripe0Cache == nil {
		return fmt.Errorf("Stripe 0 cache is missing for Object %s: %w", source.objectID.String(), distribution.ErrDataCorrupted)
	}
	cache := make(map[uint64]*stripeCacheEntry)
	var zeroRanges []stripeRange
	var destinationOffset uint64
	for _, placement := range plan {
		if err := ctx.Err(); err != nil {
			return err
		}
		prefix := uint64(0)
		if placement.StripeID == 0 {
			prefix = cfg.HeaderReservedSize
		}
		if placement.DataSize > uint64(int(^uint(0)>>1))-prefix {
			return fmt.Errorf("stripe %d exceeds addressable memory: %w", placement.StripeID, os.ErrInvalid)
		}
		// Preserve only the old file range that overlaps this destination stripe.
		destinationEnd := destinationOffset + placement.DataSize
		writeEnd := writeOffset + uint64(len(writeData))
		overlapStart := destinationOffset
		if writeOffset > overlapStart {
			overlapStart = writeOffset
		}
		overlapEnd := destinationEnd
		if writeEnd < overlapEnd {
			overlapEnd = writeEnd
		}
		hasWrite := overlapStart < overlapEnd

		// A previously implicit-zero Stripe can remain implicit when growth
		// extends its tail, provided the Stripe's logical origin and physical
		// geometry are unchanged. No existing non-zero prefix needs preserving.
		if placement.StripeID > 0 && !hasWrite && containsStripeRange(source.zeroStripeRanges, placement.StripeID) {
			oldGeometry, geometryErr := geometryFor(oldHeader, storage.StripeID(placement.StripeID))
			newLayout, layoutErr := distributionLayout(placement.Layout)
			if geometryErr == nil && layoutErr == nil && oldGeometry.FileOffset == destinationOffset &&
				oldGeometry.ChunkSize == placement.ChunkSize && oldGeometry.Layout == newLayout {
				zeroRanges = appendStripeRange(zeroRanges, placement.StripeID)
				destinationOffset += placement.DataSize
				continue
			}
		}

		// If this regular stripe is wholly inside the old EOF, its geometry is
		// unchanged, and no caller data touches it, retain its existing version.
		// This keeps ordinary growth/shrink operations limited to changed stripes.
		if placement.StripeID > 0 && destinationEnd <= oldHeader.Size && !hasWrite {
			oldGeometry, geometryErr := geometryFor(oldHeader, storage.StripeID(placement.StripeID))
			newLayout, layoutErr := distributionLayout(placement.Layout)
			if geometryErr == nil && layoutErr == nil &&
				oldGeometry.FileOffset == destinationOffset &&
				oldGeometry.ChunkSize == placement.ChunkSize &&
				oldGeometry.Layout == newLayout {
				if containsStripeRange(source.zeroStripeRanges, placement.StripeID) {
					zeroRanges = appendStripeRange(zeroRanges, placement.StripeID)
				} else if existing := source.stripeCache[placement.StripeID]; existing != nil {
					cache[placement.StripeID] = existing
				}
				destinationOffset += placement.DataSize
				continue
			}
		}
		preserveEnd := destinationEnd
		if preserveEnd > oldHeader.Size {
			preserveEnd = oldHeader.Size
		}
		var preserved []byte
		if destinationOffset < preserveEnd {
			var readErr error
			preserved, readErr = layer.readLogicalRangeLocked(ctx, source, oldHeader, destinationOffset, preserveEnd-destinationOffset, denyCacheGrowth, group)
			if readErr != nil {
				return fmt.Errorf("read source range for stripe %d: %w", placement.StripeID, readErr)
			}
		}

		// Apply the caller's write only to the overlapping destination stripe.
		// Fully zero-filled regular stripes share one immutable zero buffer.
		// This keeps payload memory bounded even when a write creates a huge gap.
		if placement.StripeID > 0 && len(preserved) == 0 && !hasWrite {
			zeroRanges = appendStripeRange(zeroRanges, placement.StripeID)
			destinationOffset += placement.DataSize
			continue
		}
		stripeData := make([]byte, int(prefix+placement.DataSize))
		if placement.StripeID == 0 {
			copy(stripeData, headerBytes)
		}
		if len(preserved) > 0 {
			copy(stripeData[int(prefix):], preserved)
		}
		if hasWrite {
			srcStart := overlapStart - writeOffset
			dstStart := prefix + overlapStart - destinationOffset
			copy(stripeData[int(dstStart):int(dstStart+overlapEnd-overlapStart)], writeData[int(srcStart):int(srcStart+overlapEnd-overlapStart)])
		}
		entryVersion := storage.StripeVersion(0)
		if placement.StripeID == 0 {
			entryVersion = stripe0Cache.version
		}
		cache[placement.StripeID] = &stripeCacheEntry{data: stripeData, version: entryVersion, state: stripeCacheDirty}
		destinationOffset += placement.DataSize
	}
	destination.stripeCache = cache
	destination.zeroStripeRanges = zeroRanges
	return nil
}

func (layer *Orchestration) readLogicalRangeLocked(
	ctx context.Context,
	file *runtimeFile,
	h header,
	offset, size uint64,
	denyCacheGrowth func() bool,
	groups ...*objectLockGroup,
) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	if size > uint64(int(^uint(0)>>1)) {
		return nil, os.ErrInvalid
	}
	result := make([]byte, 0, int(size))
	end := offset + size
	if end < offset || end > h.Size {
		return nil, os.ErrInvalid
	}
	for offset < end {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		geometry, local, err := locateFileOffset(h, offset)
		if err != nil {
			return nil, err
		}
		entry, readErr := layer.readStripeCacheEntryLocked(ctx, file, geometry, h, true, denyCacheGrowth, groups...)
		if readErr != nil {
			return nil, readErr
		}
		data := entry.data
		if local >= uint64(len(data)) {
			return nil, distribution.ErrDataCorrupted
		}
		available := geometry.Capacity - (local - geometry.DataOffset)
		if actual := uint64(len(data)) - local; available > actual {
			available = actual
		}
		count := end - offset
		if count > available {
			count = available
		}
		if count == 0 {
			return nil, distribution.ErrDataCorrupted
		}
		result = append(result, data[int(local):int(local+count)]...)
		offset += count
	}
	return result, nil
}

// cloneStripeCacheIndex copies the map while retaining immutable entry references.
// Write resolves each touched entry through readStripeCacheEntryLocked, which
// returns a private payload copy before mutation. Copying every cached payload
// here would duplicate the entire file for each small write.
func cloneStripeCacheIndex(source map[uint64]*stripeCacheEntry) map[uint64]*stripeCacheEntry {
	clone := make(map[uint64]*stripeCacheEntry, len(source))
	for id, entry := range source {
		clone[id] = entry
	}
	return clone
}

func cloneStripeCache(source map[uint64]*stripeCacheEntry) map[uint64]*stripeCacheEntry {
	clone := make(map[uint64]*stripeCacheEntry, len(source))
	for id, entry := range source {
		if entry == nil {
			clone[id] = nil
			continue
		}
		clone[id] = &stripeCacheEntry{
			data:    append([]byte(nil), entry.data...),
			version: entry.version,
			state:   entry.state,
		}
	}
	return clone
}
