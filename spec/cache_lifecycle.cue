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
	memoryUsageBytes: int & >=0
	memoryLimitBytes: int & >0
	memoryWithinLimit: true & (memoryUsageBytes <= memoryLimitBytes)
})
