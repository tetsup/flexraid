package orchestration

import (
	"context"
	"fmt"

	"github.com/tetsup/flexraid/pkg/distribution"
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
	consumeZeroRange bool,
) (result *stripeCacheEntry, err error) {
	finishLookup := layer.startTraceSpan("StripeCacheLookup")
	defer func() { finishLookup(err) }()
	key := uint64(geometry.StripeID)
	file.stripeCacheMu.Lock()
	if key > 0 && containsStripeRange(file.zeroStripeRanges, key) {
		finishZero := layer.startTraceSpan("StripeCacheZeroRange")
		if consumeZeroRange {
			file.zeroStripeRanges = removeStripeFromRanges(file.zeroStripeRanges, key)
		}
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
	data, version, err := layer.readStripeValidatedWithVersion(ctx, file.objectID, header, geometry)
	finishMiss(err)
	if err != nil {
		return nil, err
	}
	entry := &stripeCacheEntry{data: append([]byte(nil), data...), version: version, state: stripeCacheClean}

	file.stripeCacheMu.Lock()
	if file.stripeCache == nil {
		file.stripeCache = make(map[uint64]*stripeCacheEntry)
	}
	if cached := file.stripeCache[key]; cached != nil {
		entry = cloneStripeCacheEntry(cached)
	} else {
		file.stripeCache[key] = cloneStripeCacheEntry(entry)
	}
	file.stripeCacheMu.Unlock()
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
