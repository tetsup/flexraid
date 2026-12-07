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
	physicalVersions:   [...#PhysicalVersionObservation]

	let versionKeys = {for _, item in physicalVersions {"\(item.stripeID):\(item.version)": true}}
	_uniquePhysicalVersions: len(versionKeys) == len(physicalVersions)
	let abandoned = [for _, item in physicalVersions if item.version > watermark {item}]
	abandonedVersions: abandoned
	canStart:          objectLockAcquired && len(abandoned) == 0
}
