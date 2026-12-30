package spec

import "list"

// #CacheEvictionEligibility defines when a Runtime Object Cache entry may be
// released. Dirty entries and entries whose Object is locked are not eligible.
// [CacheEvictionEligibility]
#CacheEvictionEligibility: close({
	dirty:        bool
	objectLocked: bool
	evictable:    !dirty && !objectLocked
})

// #CacheMemoryBound requires cache management to keep Runtime Object Cache
// memory usage within its implementation-defined limit. It intentionally
// does not prescribe an eviction algorithm, ordering, or schedule.
// [CacheMemoryBound]
#CacheMemoryBound: close({
	memoryUsageBytes:  int & >=0
	memoryLimitBytes:  int & >0
	memoryWithinLimit: true & (memoryUsageBytes <= memoryLimitBytes)
})

// [CacheLimitObservation]
// Either independent safety threshold activates cache-limited operation. The
// lifecycle returns to Ready only after both thresholds are clear.
#CacheLimitObservation: close({
	cacheUsageBytes:          int & >=0
	flexraidCacheLimitBytes:  int & >0
	hostMemoryAvailableBytes: int & >=0
	hostMemoryMinimumBytes:   int & >=0
	cacheLimitReached:        cacheUsageBytes >= flexraidCacheLimitBytes
	hostMemoryMinimumReached: hostMemoryAvailableBytes <= hostMemoryMinimumBytes
	cacheLimited:             cacheLimitReached || hostMemoryMinimumReached
	cacheLimitsRecovered:     cacheUsageBytes < flexraidCacheLimitBytes && hostMemoryAvailableBytes > hostMemoryMinimumBytes
})

// [CacheGrowthAdmission]
// Cache growth is permitted only in Ready while neither safety threshold is active.
// Existing entries remain readable and eligible for normal eviction in CacheLimited.
#CacheGrowthAdmission: close({
	phase:              #LifecyclePhase
	limits:             #CacheLimitObservation
	cacheGrowthAllowed: phase == "Ready" && !limits.cacheLimited
})

// [CacheLimitedReadAdmission]
// Check the whole requested range before loading any missing Stripe.
#CacheLimitedReadAdmission: close({
	phase: "CacheLimited"
	requestedStripeIDs: [...string]
	cachedStripeIDs: [...string]
	allRequestedStripesCached: len([for stripeID in requestedStripeIDs if list.Contains(cachedStripeIDs, stripeID) {
		stripeID
	}]) == len(requestedStripeIDs)
	admitted: allRequestedStripesCached
})
