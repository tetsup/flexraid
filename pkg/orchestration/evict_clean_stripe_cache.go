package orchestration

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
)

type EvictCleanStripeCacheRequest struct {
	Context context.Context
}

type EvictCleanStripeCacheResponse struct {
	EvictedEntries           uint64
	EvictedBytes             uint64
	EvictedChunkEntries      uint64
	EvictedChunkPayloadBytes uint64
}

// EvictCleanStripeCache drops clean, nonzero Stripe cache entries for every
// Object. Stripe 0 remains resident by the normal cache-integrity contract.
// Dirty entries are never discarded; the operation fails before evicting any
// entry if one is found.
func (layer *Orchestration) EvictCleanStripeCache(request EvictCleanStripeCacheRequest) (response EvictCleanStripeCacheResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("EvictCleanStripeCache", started, err) }()
	ctx := request.Context
	if ctx == nil {
		return response, fmt.Errorf("cache eviction context is required")
	}
	if err := ctx.Err(); err != nil {
		return response, err
	}
	if layer.distribution == nil {
		return response, fmt.Errorf("Distribution layer is required for cache eviction")
	}

	layer.objectMapMu.RLock()
	ids := make([]shared.ObjectID, 0, len(layer.objects))
	for id := range layer.objects {
		ids = append(ids, id)
	}
	layer.objectMapMu.RUnlock()
	sort.Slice(ids, func(i, j int) bool { return string(ids[i][:]) < string(ids[j][:]) })
	members := make([]objectLockMemberRequest, 0, len(ids))
	for _, id := range ids {
		members = append(members, objectLockMemberRequest{id: id, mode: objectLockExclusive})
	}
	group, err := layer.lockObjects(members...)
	if err != nil {
		return response, err
	}
	defer group.Unlock()
	if err := ctx.Err(); err != nil {
		return response, err
	}

	files := make(map[shared.ObjectID]*runtimeFile)
	for _, member := range group.locked {
		if member.object == nil || member.object.file == nil {
			continue
		}
		files[member.object.file.objectID] = member.object.file
	}
	fileIDs := make([]shared.ObjectID, 0, len(files))
	for id := range files {
		fileIDs = append(fileIDs, id)
	}
	sort.Slice(fileIDs, func(i, j int) bool { return string(fileIDs[i][:]) < string(fileIDs[j][:]) })
	defer func() {
		for _, id := range fileIDs {
			layer.updateFileRuntimeMetrics(id)
		}
	}()
	for _, id := range fileIDs {
		files[id].mu.Lock()
	}
	defer func() {
		for i := len(fileIDs) - 1; i >= 0; i-- {
			files[fileIDs[i]].mu.Unlock()
		}
	}()

	for _, id := range fileIDs {
		file := files[id]
		file.stripeCacheMu.Lock()
		for stripeID, entry := range file.stripeCache {
			if entry != nil && entry.state == stripeCacheDirty {
				file.stripeCacheMu.Unlock()
				return response, fmt.Errorf("cannot evict cache: Object %s Stripe %d is Dirty", id.String(), stripeID)
			}
		}
		file.stripeCacheMu.Unlock()
	}

	chunkCache, err := layer.distribution.EvictChunkPayloadCache(distribution.EvictChunkPayloadCacheRequest{Context: ctx})
	if err != nil {
		return response, fmt.Errorf("evict Distribution chunk payload cache: %w", err)
	}
	response.EvictedChunkEntries = chunkCache.EvictedEntries
	response.EvictedChunkPayloadBytes = chunkCache.EvictedBytes

	for _, id := range fileIDs {
		file := files[id]
		file.stripeCacheMu.Lock()
		for stripeID, entry := range file.stripeCache {
			if stripeID == 0 {
				continue
			}
			response.EvictedEntries++
			if entry != nil {
				response.EvictedBytes += uint64(len(entry.data))
			}
			delete(file.stripeCache, stripeID)
		}
		file.stripeCacheMu.Unlock()
	}
	return response, nil
}
