package spec

import "list"

// #ObjectStripeRead states how the selected Version of one logical Stripe is
// obtained while resolving an Object. A cached Stripe is read from cache;
// otherwise its selected Version must be read from persistent storage.
// [ObjectStripeRead]
#ObjectStripeRead: close({
	stripeID: int & >=0
	version:  int & >=0 & <=18446744073709551615
	cached:   bool
	source:   "Cache" | "PersistentStorage"
	if cached {
		source: "Cache"
	}
	if !cached {
		source: "PersistentStorage"
	}
})

// #ObjectCacheResolution defines the common precondition for Initialize,
// Read, and Write: an Object's logical state is available in cache, and every
// Stripe in its latest committed logical Version has been read from cache or
// persistent storage. It defines the required state, not the loading procedure.
// [ObjectCacheResolution]
#ObjectCacheResolution: {
	objectStateCached: bool
	objectStateSource: "Cache" | "PersistentStorage"
	if objectStateCached {
		objectStateSource: "Cache"
	}
	if !objectStateCached {
		objectStateSource: "PersistentStorage"
	}
	logicalObject: #LogicalObjectIntegrity
	stripeReads: [#ObjectStripeRead, ...#ObjectStripeRead]

	let watermark = logicalObject.distribution.selection.watermark
	let stripeCount = logicalObject.layout.stripeCount
	let selectedStripes = logicalObject.distribution.selection.selection.stripes
	let readIDs = [for _, read in stripeReads {read.stripeID}]
	let readIDSet = {for _, id in readIDs {"\(id)": true}}
	_uniqueStripeReads:     len(readIDSet) == len(stripeReads)
	_completeStripeReadSet: len(stripeReads) == stripeCount
	_stripe0Read:           list.Contains(readIDs, 0)

	for _, read in stripeReads {
		if read.stripeID == 0 {
			_stripe0VersionMatches: read.version == watermark
		}
		if read.stripeID > 0 {
			let selected = [for _, item in selectedStripes if item.stripeID == read.stripeID {item}]
			_selectedDataStripeExists:   len(selected) == 1
			_selectedDataVersionMatches: read.version == selected[0].selected
		}
	}
	for stripeID in list.Range(1, stripeCount, 1) {
		_logicalDataStripeRead: list.Contains(readIDs, stripeID)
		let selected = [for _, item in selectedStripes if item.stripeID == stripeID {item}]
		_selectedDataStripeExists: len(selected) == 1
	}
}
