package spec

import "list"

// [ObjectStripeRead]
// Resolve a Stripe from cache when present, otherwise from persistent storage,
// and retain the resolved Stripe in cache.
#ObjectStripeRead: close({
	stripeID:     int & >=0
	version:      int & >=0 & <=18446744073709551615
	cachedBefore: bool
	source:       "Cache" | "PersistentStorage"
	cachedAfter:  true
	if cachedBefore {
		source: "Cache"
	}
	if !cachedBefore {
		source: "PersistentStorage"
	}
})

// [ObjectInitializeCache]
// Initialize retains each Object's logical state and Stripe 0 only. Data
// Stripes are not loaded as part of Initialize.
#ObjectInitializeCache: close({
	objectStateCachedBefore: bool
	objectStateSource:       "Cache" | "PersistentStorage"
	objectStateCachedAfter:  true
	if objectStateCachedBefore {
		objectStateSource: "Cache"
	}
	if !objectStateCachedBefore {
		objectStateSource: "PersistentStorage"
	}
	logicalObject: #LogicalObjectIntegrity
	stripe0:       #ObjectStripeRead
	stripe0: {
		stripeID: 0
		version:  logicalObject.distribution.selection.watermark
	}
})

// [ObjectHeaderCache]
// Every live Object retains its latest Header in its own Stripe 0 cache.
// HardLinks keep their namespace Header cache separate from their shared
// backing File data cache.
#ObjectHeaderCache: close({
	objectKind:                 "File" | "Directory" | "Symlink" | "HardLink"
	stripe0Cached:              true
	cachedHeaderMatchesRuntime: true
	cacheState:                 "Clean" | "Dirty"
})

#ObjectHeaderCacheSet: close({
	objects: [...#ObjectHeaderCache]
})

// [ObjectCreateCache]
// A newly created File is published only after its initial Version is
// committed, and its Runtime Cache already contains that committed Stripe 0.
#ObjectCreateCache: close({
	filePublished:                      true
	stripe0Cached:                      true
	stripe0Version:                     int & >=1
	stripe0State:                       "Clean"
	cachedStripe0ContainsRuntimeHeader: true
})

// [ObjectReadStripeCache]
// Normal Read keeps the latest Stripe 0 Version cached and resolves the
// minimum data-Stripe set required by the Read operation.
#ObjectReadStripeCache: close({
	logicalObject: #LogicalObjectIntegrity
	requestedStripeIDs: [...(int & >=1)]
	stripeReads: [...#ObjectStripeRead]

	let stripeCount = logicalObject.layout.stripeCount
	let selectedStripes = logicalObject.distribution.selection.selection.stripes
	let readIDs = [for _, read in stripeReads {read.stripeID}]
	let readIDSet = {for _, id in readIDs {"\(id)": true}}
	let requestedIDSet = {for _, id in requestedStripeIDs {"\(id)": true}}
	_uniqueRequested: true & (len(requestedIDSet) == len(requestedStripeIDs))
	_uniqueReads:     true & (len(readIDSet) == len(stripeReads))
	_exactReadSet:    true & (len(readIDs) == len(requestedStripeIDs))
	for _, id in requestedStripeIDs {
		_requestedStripeIsLogical: true & (id < stripeCount)
		_requestedStripeRead:      true & readIDSet["\(id)"]
	}
	for _, read in stripeReads {
		_requestedOnly: true & requestedIDSet["\(read.stripeID)"]
		let selected = [for _, item in selectedStripes if item.stripeID == read.stripeID {item}]
		_selectedStripeExists: true & (len(selected) == 1)
		_selectedVersion:      true & (read.version == selected[0].selected)
	}
})

// [ObjectWriteStripeCache]
// Normal Write keeps the last committed Stripe 0 watermark cached and resolves
// the minimum data-Stripe set required by the Write operation. It edits cached
// Stripe data, updates the Header in Stripe 0 Cache, and marks all changed
// Stripes (including Stripe 0) Dirty without advancing the watermark.
// Multiple Writes may accumulate in the same pending Version before Sync.
#ObjectWriteStripeCache: close({
	logicalObject: #LogicalObjectIntegrity
	targetStripeIDs: [...(int & >=1)]
	stripeCaches: [...#ObjectStripeRead]
	editedAfterCache:      true
	headerCacheUpdated:    true
	stripe0DirtyAfter:     true
	persistedAsNewVersion: false
	watermarkBefore:       logicalObject.distribution.selection.watermark
	watermarkAfter:        watermarkBefore
	pendingVersion:        watermarkBefore + 1
	dirtyAfter:            true

	let stripeCount = logicalObject.layout.stripeCount
	let selectedStripes = logicalObject.distribution.selection.selection.stripes
	let targetIDSet = {for _, id in targetStripeIDs {"\(id)": true}}
	let cachedIDs = [for _, stripe in stripeCaches {stripe.stripeID}]
	let cachedIDSet = {for _, id in cachedIDs {"\(id)": true}}
	_uniqueTargets: true & (len(targetIDSet) == len(targetStripeIDs))
	_uniqueCache:   true & (len(cachedIDSet) == len(stripeCaches))
	_exactTargets:  true & (len(cachedIDs) == len(targetStripeIDs))
	for _, id in targetStripeIDs {
		_targetStripeIsLogical: true & (id < stripeCount)
		_targetStripeCached:    true & cachedIDSet["\(id)"]
	}
	for _, stripe in stripeCaches {
		_targetOnly: true & targetIDSet["\(stripe.stripeID)"]
		let selected = [for _, item in selectedStripes if item.stripeID == stripe.stripeID {item}]
		_selectedStripeExists: true & (len(selected) == 1)
		_selectedVersion:      true & (stripe.version == selected[0].selected)
	}
})

// [ObjectCacheSync]
// Sync holds the Object lock and the required Stripe Cache locks through the
// physical Commit. It first synchronizes the previously committed Version,
// then synchronizes each Dirty Stripe as it is written, with Stripe 0 last.
// This serializes Write, Fsync, and Background Writeback using existing locks;
// no separate Commit gate or concurrent cache generation handoff is required.
#ObjectCacheSync: close({
	watermark:                             int & >=0 & <=18446744073709551614
	targetVersion:                         watermark + 1
	dirtyBefore:                           true
	previouslyCommittedStripesSynced:      true
	dirtyStripeWritesSynced:               true
	objectLockHeldThroughCommit:           true
	stripeCacheLocksHeldThroughPhysicalIO: true
	concurrentWriteDuringCommit:           false
	dirtyStripeIDs: [0, ...(int & >=1)]
	dataStripes: [...close({
		stripeID:       int & >=1
		cachedEdited:   true
		version:        targetVersion
		writeSucceeded: bool
		recoverable:    bool
	})]
	let dirtyDataStripeIDs = [for _, id in dirtyStripeIDs if id > 0 {id}]
	let dirtyStripeIDSet = {for _, id in dirtyStripeIDs {"\(id)": true}}
	let dirtyDataStripeIDSet = {for _, id in dirtyDataStripeIDs {"\(id)": true}}
	let persistedDataStripeIDs = [for _, stripe in dataStripes {stripe.stripeID}]
	let persistedDataStripeIDSet = {for _, id in persistedDataStripeIDs {"\(id)": true}}
	if len(dataStripes) > 0 || len(dirtyStripeIDs) > 0 {
		_hasStripe0Dirty:              true & list.Contains(dirtyStripeIDs, 0)
		_uniqueDirtyStripeIDs:         true & (len(dirtyStripeIDSet) == len(dirtyStripeIDs))
		_allDirtyDataStripesPersisted: true & (len(dirtyDataStripeIDSet) == len(persistedDataStripeIDSet) && len(persistedDataStripeIDSet) == len(dataStripes))
		for _, id in dirtyDataStripeIDs {
			_dirtyStripeIncluded: true & list.Contains(persistedDataStripeIDs, id)
		}
	}
	commit: #WriteCommitOrder
	commit: {
		watermark:     watermark
		targetVersion: targetVersion
		committed:     true
		dataStripes: [for _, stripe in dataStripes {
			stripeID:       stripe.stripeID
			version:        stripe.version
			writeSucceeded: stripe.writeSucceeded
			recoverable:    stripe.recoverable
		}]
	}
	dirtyAfter:     false
	watermarkAfter: targetVersion
})

// [ObjectCacheWatermarkDirtyState]
// The Object watermark is the last committed Version shared by its Stripes.
// Writes mark the affected Stripe Cache entries Dirty without advancing the
// watermark. A Sync holds the Object lock while committing all Dirty Stripes
// at watermark+1 through Stripe 0, then clears Dirty State and advances the
// watermark exactly once. Failed Sync preserves the old watermark and Dirty State.
#ObjectCacheWatermarkDirtyState: close({
	watermark:      int & >=0 & <=18446744073709551614
	dirtyBefore:    bool
	action:         "Write" | "SyncSuccess" | "SyncFailure"
	dirtyAfter:     bool
	watermarkAfter: int & >=0 & <=18446744073709551615
	pendingVersion: watermarkAfter + 1
	if action == "Write" {
		dirtyAfter:     true
		watermarkAfter: watermark
	}
	if action == "SyncSuccess" {
		dirtyBefore:    true
		dirtyAfter:     false
		watermarkAfter: watermark + 1
	}
	if action == "SyncFailure" {
		dirtyBefore:    true
		dirtyAfter:     true
		watermarkAfter: watermark
	}
})
