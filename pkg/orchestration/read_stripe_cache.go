package orchestration

import (
	"context"
	"fmt"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
)

// [ObjectStripeRead]
// readStripeCacheEntryLocked resolves a Stripe from the authoritative Runtime
// cache first and falls back to Distribution only on a cache miss. The caller
// must hold file.mu and, unless it holds file.mu exclusively, the Stripe Cache
// lock. file.stripeCacheMu protects the cache map.
func (layer *Orchestration) readStripeCacheEntryLocked(
	ctx context.Context,
	file *runtimeFile,
	geometry stripeGeometry,
	header header,
	loadOnMiss bool,
	denyDistributionRead func() bool,
	groups ...*objectLockGroup,
) (result *stripeCacheEntry, err error) {
	finishLookup := layer.startTraceSpan("StripeCacheLookup")
	defer func() { finishLookup(err) }()
	key := uint64(geometry.StripeID)
	file.stripeCacheMu.Lock()
	if key > 0 && containsStripeRange(file.zeroStripeRanges, key) {
		finishZero := layer.startTraceSpan("StripeCacheZeroRange")
		file.stripeCacheMu.Unlock()
		finishZero(nil)
		zeroLength := geometry.Capacity
		if geometry.FileOffset >= header.Size {
			zeroLength = 0
		} else if remaining := header.Size - geometry.FileOffset; remaining < zeroLength {
			zeroLength = remaining
		}
		return &stripeCacheEntry{data: make([]byte, int(zeroLength)), state: stripeCacheClean}, nil
	}
	if cached := file.stripeCache[key]; cached != nil {
		finishHit := layer.startTraceSpan("StripeCacheHitClone")
		entry := cloneStripeCacheEntry(cached)
		finishHit(nil)
		file.stripeCacheMu.Unlock()
		return entry, nil
	}
	if !loadOnMiss {
		file.stripeCacheMu.Unlock()
		return nil, nil
	}
	if key == 0 {
		file.stripeCacheMu.Unlock()
		return nil, fmt.Errorf("Stripe 0 cache is missing for Object %s: %w", file.objectID.String(), distribution.ErrDataCorrupted)
	}
	file.stripeCacheMu.Unlock()

	finishMiss := layer.startTraceSpan("StripeCacheMissRead")
	data, version, repaired, err := layer.readStripeValidatedWithPolicy(ctx, file.objectID, header, geometry, denyDistributionRead)
	finishMiss(err)
	if err != nil {
		return nil, err
	}
	if denyDistributionRead != nil && denyDistributionRead() {
		return nil, distribution.ErrCacheLimited
	}
	entry := &stripeCacheEntry{data: append([]byte(nil), data...), version: version, state: stripeCacheClean}

	file.stripeCacheMu.Lock()
	if file.stripeCache == nil {
		file.stripeCache = make(map[uint64]*stripeCacheEntry)
	}
	if cached := file.stripeCache[key]; cached != nil {
		entry = cloneStripeCacheEntry(cached)
	} else {
		recordStripeCacheMapMutationLocked(file, key, cloneStripeCacheEntry(entry), firstObjectLockGroup(groups))
	}
	file.stripeCacheMu.Unlock()
	if repaired {
		if group := firstObjectLockGroup(groups); group != nil {
			if object := layer.getObject(file.objectID); object != nil {
				if refreshErr := layer.refreshCleanupCandidatesForObjectLocked(ctx, object, group); refreshErr != nil && layer.logger != nil {
					layer.logger.Error("refresh Cleanup candidate FileKeys after physical Read repair", "object_id", file.objectID.String(), "error", refreshErr)
				}
			}
		}
	}
	return entry, nil
}

func cloneStripeCacheEntry(entry *stripeCacheEntry) *stripeCacheEntry {
	if entry == nil {
		return nil
	}
	return &stripeCacheEntry{
		data:    append([]byte(nil), entry.data...),
		version: entry.version,
		state:   entry.state,
	}
}

// MetricsMutation: stripe-cache-entry-changed
// recordStripeCacheMapMutationLocked applies one authoritative map mutation and
// captures its identity fact before releasing the map lock.
func recordStripeCacheMapMutationLocked(file *runtimeFile, key uint64, next *stripeCacheEntry, group *objectLockGroup) {
	_, existed := file.stripeCache[key]
	if next == nil {
		if !existed {
			return
		}
		delete(file.stripeCache, key)
	} else {
		if file.stripeCache == nil {
			file.stripeCache = make(map[uint64]*stripeCacheEntry)
		}
		file.stripeCache[key] = next
	}
	file.stripeCacheRevision++
	if group != nil {
		event := metrics.OrchestrationStripeCacheEntryChanged{ObjectID: file.objectID, StripeID: key, SizeBytes: 0, Present: next != nil, Revision: file.stripeCacheRevision}
		if next != nil {
			event.SizeBytes = uint64(len(next.data))
		}
		group.addMetricsEvent(event)
	}
}

func firstObjectLockGroup(groups []*objectLockGroup) *objectLockGroup {
	if len(groups) == 0 {
		return nil
	}
	return groups[0]
}

// replaceStripeCacheEntries applies only the supplied map identities. A nil ID
// slice means the complete key union, used only for geometry-changing rebuilds.
func replaceStripeCacheEntries(file *runtimeFile, next map[uint64]*stripeCacheEntry, stripeIDs []uint64, group *objectLockGroup) {
	file.stripeCacheMu.Lock()
	defer file.stripeCacheMu.Unlock()
	if stripeIDs == nil {
		seen := make(map[uint64]struct{}, len(file.stripeCache)+len(next))
		stripeIDs = make([]uint64, 0, len(file.stripeCache)+len(next))
		for id := range file.stripeCache {
			seen[id] = struct{}{}
			stripeIDs = append(stripeIDs, id)
		}
		for id := range next {
			if _, ok := seen[id]; !ok {
				stripeIDs = append(stripeIDs, id)
			}
		}
	}
	for _, id := range stripeIDs {
		previous, existed := file.stripeCache[id]
		after, present := next[id]
		if existed == present && previous == after {
			continue
		}
		if !present {
			recordStripeCacheMapMutationLocked(file, id, nil, group)
			continue
		}
		recordStripeCacheMapMutationLocked(file, id, cloneStripeCacheEntry(after), group)
	}
}
