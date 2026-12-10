package spec

// [ObjectStripeRead]
// A requested Stripe is read from its cache entry when present, otherwise
// from persistent storage, and is cached when resolution completes.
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

// [ObjectCacheResolution]
// Common Object-cache precondition for Initialize, Read, and Write. Stripe 0
// is always resolved and cached. Other Stripes are limited to the operation's
// requested set; optional prefetch is deliberately outside this contract.
#ObjectCacheResolution: {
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
	requestedStripeIDs: [...int & >=1]
	stripeReads: [#ObjectStripeRead, ...#ObjectStripeRead]

	let watermark = logicalObject.distribution.selection.watermark
	let stripeCount = logicalObject.layout.stripeCount
	let selectedStripes = logicalObject.distribution.selection.selection.stripes
	let readIDs = [for _, read in stripeReads {read.stripeID}]
	let readIDSet = {for _, id in readIDs {"\(id)": true}}
	let requestedIDSet = {for _, id in requestedStripeIDs {"\(id)": true}}
	_uniqueStripeReads:  true & (len(readIDSet) == len(stripeReads))
	_readSetSizeMatches: true & (len(stripeReads) == len(requestedStripeIDs)+1)
	_stripe0Read:        true & readIDSet["0"]
	_requestedIDsUnique: true & (len(requestedIDSet) == len(requestedStripeIDs))

	for _, id in requestedStripeIDs {
		_requestedStripeIsLogical: true & (id < stripeCount)
		_requestedStripeRead:      true & readIDSet["\(id)"]
	}
	for _, read in stripeReads {
		if read.stripeID == 0 {
			_stripe0VersionMatches: true & (read.version == watermark)
		}
		if read.stripeID > 0 {
			_requestedOnly: true & requestedIDSet["\(read.stripeID)"]
			let selected = [for _, item in selectedStripes if item.stripeID == read.stripeID {item}]
			_selectedDataStripeExists:   true & (len(selected) == 1)
			_selectedDataVersionMatches: true & (read.version == selected[0].selected)
		}
	}
}
