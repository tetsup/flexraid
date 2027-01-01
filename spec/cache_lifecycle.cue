package spec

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

// [CacheSafetyPolicy]
// Defaults target a GitHub-hosted Linux runner with 16 GiB RAM. The
// FlexRAID cache cap remains independently configurable.
#DefaultCacheSafetyPolicy: #CacheSafetyPolicy & close({
	flexraidCacheLimitBytes:   2 * 1024 * 1024 * 1024
	cacheHysteresisBytes:      256 * 1024 * 1024
	hostMemoryMinimumBytes:    2 * 1024 * 1024 * 1024
	hostMemoryHysteresisBytes: 1024 * 1024 * 1024
})

#CacheSafetyPolicy: close({
	flexraidCacheLimitBytes:   int & >0
	cacheHysteresisBytes:      int & >=0 & <flexraidCacheLimitBytes
	hostMemoryMinimumBytes:    int & >=0
	hostMemoryHysteresisBytes: int & >=0
})

// [CacheLimitObservation]
// Entry is immediate when either danger threshold is reached. Recovery uses
// an independent hysteresis width for each resource and requires both
// recovery thresholds to be reached.
#CacheLimitObservation: close({
	cacheUsageBytes:           int & >=0
	flexraidCacheLimitBytes:   int & >0
	cacheHysteresisBytes:      int & >=0 & <flexraidCacheLimitBytes
	hostMemoryAvailableBytes:  int & >=0
	hostMemoryMinimumBytes:    int & >=0
	hostMemoryHysteresisBytes: int & >=0
	cacheLimitReached:         cacheUsageBytes >= flexraidCacheLimitBytes
	hostMemoryMinimumReached:  hostMemoryAvailableBytes <= hostMemoryMinimumBytes
	cacheLimited:              cacheLimitReached || hostMemoryMinimumReached
	cacheRecovered:            cacheUsageBytes <= flexraidCacheLimitBytes-cacheHysteresisBytes
	hostMemoryRecovered:       hostMemoryAvailableBytes >= hostMemoryMinimumBytes+hostMemoryHysteresisBytes
	cacheLimitsRecovered:      cacheRecovered && hostMemoryRecovered && !cacheLimited
})

// [CacheGrowthAdmission]
// Cache growth is permitted only in Ready while neither safety threshold is active.
// Existing entries remain readable and eligible for normal eviction in CacheLimited.
#CacheGrowthAdmission: close({
	phase:              #LifecyclePhase
	limits:             #CacheLimitObservation
	cacheGrowthAllowed: phase == "Ready" && !limits.cacheLimited
})

// [CacheLimitedDistributionReadAdmission]
// CacheLimited allows normal per-Stripe cache lookup. If that lookup misses,
// the subsequent Distribution read is denied before persistent I/O or cache fill.
#CacheLimitedDistributionReadAdmission: close({
	phase:                   #LifecyclePhase
	distributionReadAllowed: phase == "Ready"
})
