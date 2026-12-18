package spec

// #CacheEvictionEligibility defines when a Runtime Stripe Cache entry may be
// released. Stripe 0 and Dirty entries are never eligible. A candidate must
// be revalidated while holding the lock that protects its cache entry.
// [CacheEvictionEligibility]
#CacheEvictionEligibility: close({
	stripeID:     uint64
	dirty:        bool
	objectLocked: bool
	evictable:    stripeID != 0 && !dirty && !objectLocked
})

// #CacheMemoryBound treats the configured limit as an eviction threshold,
// not a hard allocation limit. Stripe 0 and Dirty entries contribute to
// nonEvictableMemoryBytes and may keep usage above the threshold.
// [CacheMemoryBound]
#CacheMemoryBound: close({
	memoryUsageBytes:        int & >=0
	memoryLimitBytes:        int & >0
	nonEvictableMemoryBytes: int & >=0 & <=memoryUsageBytes
	evictionRequired:        memoryUsageBytes > memoryLimitBytes
	targetMemoryBytes:       int & >=nonEvictableMemoryBytes & <=memoryUsageBytes
	if memoryUsageBytes <= memoryLimitBytes {
		targetMemoryBytes: memoryUsageBytes
	}
	if memoryUsageBytes > memoryLimitBytes && nonEvictableMemoryBytes <= memoryLimitBytes {
		targetMemoryBytes: memoryLimitBytes
	}
	if nonEvictableMemoryBytes > memoryLimitBytes {
		targetMemoryBytes: nonEvictableMemoryBytes
	}
})

// #CacheEvictionCandidate describes an entry considered by the LRU selector.
#CacheEvictionCandidate: close({
	stripeID:           uint64 & >0
	lastAccessSequence: uint64
	eligible:           bool
})

// #CacheEvictionOrder requires the selected candidate to be eligible and to
// have the oldest access sequence among all eligible candidates. Ties are
// intentionally unspecified.
// [CacheEvictionOrder]
#CacheEvictionOrder: close({
	oldest: #CacheEvictionCandidate & {eligible: true}
	remainingEligibleCandidates: [...{
		stripeID:           uint64 & >0
		lastAccessSequence: uint64 & >=oldest.lastAccessSequence
		eligible:           true
	}]
	selectedStripeID:           oldest.stripeID
	selectedLastAccessSequence: oldest.lastAccessSequence
})

// #CacheStripeLockIdentity reuses the existing Object -> Stripe lock model.
// Each cache Stripe lock is identified by its exact ObjectID and StripeID;
// different Stripes never alias one physical lock identity.
// [CacheStripeLockIdentity]
#CacheStripeLockIdentity: close({
	lock: close({
		resource: close({
			objectID: string & !=""
			scope:    "Stripe"
			stripeID: int & >=0
			version:  null
		})
		mode: "shared" | "exclusive"
	})
})
