package spec

// [ObjectStripeRead]
// A Stripe explicitly requested by an active read, write, prefetch, or
// maintenance demand is read from cache when present, otherwise from storage.
// Retention after resolution is limited to the lifetime of that demand.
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

// [ObjectReadStripeCache]
// Read resolves and retains only the data Stripes required while that Read
// is active; clean data Stripes are not kept resident after the demand ends.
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
// Write resolves only its target data Stripes, retains dirty data until Sync
// or failure handling completes, and edits the cached Stripe data. Persistence
// as a new Version belongs to Sync.
#ObjectWriteStripeCache: close({
	logicalObject: #LogicalObjectIntegrity
	targetStripeIDs: [...(int & >=1)]
	stripeCaches: [...#ObjectStripeRead]
	editedAfterCache:      true
	persistedAsNewVersion: false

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
// Sync persists edited cached data Stripes as one new Version. The existing
// WriteCommitOrder contract makes Stripe 0 the final commit record.
#ObjectCacheSync: close({
	watermark:     int & >=0 & <=18446744073709551614
	targetVersion: watermark + 1
	dataStripes: [...close({
		stripeID:       int & >=1
		cachedEdited:   true
		version:        targetVersion
		writeSucceeded: bool
		recoverable:    bool
	})]
	commit: #WriteCommitOrder
	commit: {
		watermark:     watermark
		targetVersion: targetVersion
		dataStripes: [for _, stripe in dataStripes {
			stripeID:       stripe.stripeID
			version:        stripe.version
			writeSucceeded: stripe.writeSucceeded
			recoverable:    stripe.recoverable
		}]
	}})
