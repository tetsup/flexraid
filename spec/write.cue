package spec

// #PhysicalVersionObservation identifies a Version found in the ordinary
// physical scan for one Stripe. It includes the Version regardless of Chunk
// structural validity or recoverability.
#PhysicalVersionObservation: close({
	stripeID:          int & >=0
	version:           int & >=0 & <=18446744073709551615
	structurallyValid: bool
	recoverable:       bool
})

// #WriteStartEligibility defines the state required to begin a new Write after
// acquiring the Object lock. Every recognized physical Version in every Stripe
// above the Stripe 0 watermark is abandoned/corrupt for this transaction, regardless of
// its Chunk validity or recoverability. Those Versions must first be removed
// from the ordinary scan set by deletion or preservation.
// [WriteStartEligibility]
#WriteStartEligibility: {
	objectLockAcquired: bool
	watermark:          int & >=0 & <=18446744073709551615
	physicalVersions: [...#PhysicalVersionObservation]

	let versionKeys = {for _, item in physicalVersions {"\(item.stripeID):\(item.version)": true}}
	_uniquePhysicalVersions: len(versionKeys) == len(physicalVersions)
	let abandoned = [for _, item in physicalVersions if item.version > watermark {item}]
	abandonedVersions: abandoned
	canStart:          objectLockAcquired && len(abandoned) == 0
}

// #WriteStripeCompletion records whether one updated data Stripe has reached
// the target Version and is recoverable before Stripe 0 is written.
#WriteStripeCompletion: close({
	stripeID:       int & >=1
	version:        int & >=0 & <=18446744073709551615
	writeSucceeded: bool
	recoverable:    bool
})

// #WriteCommitOrder validates the data prerequisite for advancing the Object
// watermark. Stripe 0 may start only after every updated data Stripe is
// successfully written and recoverable at the same target Version. A
// recoverable Stripe 0 at that Version is the commit point.
// [WriteCommitOrder]
#WriteCommitOrder: {
	watermark:     int & >=0 & <=18446744073709551614
	targetVersion: watermark + 1
	dataStripes: [...#WriteStripeCompletion]
	stripe0WriteStarted: bool
	stripe0Version:      targetVersion
	stripe0Recoverable:  bool

	let stripeIDs = [for _, stripe in dataStripes {stripe.stripeID}]
	let duplicateStripeIDs = [
		for i, left in stripeIDs
		for j, right in stripeIDs
		if i < j && left == right {true},
	]
	let incompleteDataStripes = [
		for _, stripe in dataStripes
		if stripe.version != targetVersion || !stripe.writeSucceeded || !stripe.recoverable {true},
	]
	_uniqueDataStripes: true & (len(duplicateStripeIDs) == 0)
	if stripe0WriteStarted {
		_allDataStripesReady: true & (len(incompleteDataStripes) == 0)
	}
	if stripe0Recoverable {
		stripe0WriteStarted: true
	}
	committed: stripe0Recoverable
}
