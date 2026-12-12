package spec

import "list"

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
// watermark during persistence. The watermark is the last committed Version;
// the target is watermark+1. Stripe 0 may start only after every updated data
// Stripe is successfully written and recoverable at that target Version. A
// recoverable Stripe 0 at that Version is the commit point and advances the
// watermark exactly once. Before that commit, the old watermark remains valid.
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

// #StripeSelectionState is the in-memory selected Version for one data Stripe.
#StripeSelectionState: close({
	stripeID: int & >=1
	version:  int & >=0 & <=18446744073709551615
})

// #WriteCommitSelectionTransition defines the incremental in-memory selection
// update after Stripe 0 commits watermark+1. Only data Stripes written by this
// transaction move to targetVersion; every other Stripe retains its selection.
// This is a state transition over already-known metadata, not a physical scan
// or a recomputation from every Stripe's Version candidates.
// [WriteCommitSelectionTransition]
#WriteCommitSelectionTransition: close({
	watermark:        int & >=0 & <=18446744073709551614
	targetVersion:    watermark + 1
	stripe0Committed: true
	updatedStripeIDs: [...(int & >=1)]
	selectionBefore: [...#StripeSelectionState]
	selectionAfter: [...#StripeSelectionState]

	let beforeIDs = [for _, item in selectionBefore {item.stripeID}]
	let afterIDs = [for _, item in selectionAfter {item.stripeID}]
	let updatedIDs = {for _, id in updatedStripeIDs {"\(id)": true}}
	let beforeIDSet = {for _, id in beforeIDs {"\(id)": true}}
	let afterIDSet = {for _, id in afterIDs {"\(id)": true}}
	_uniqueUpdatedIDs: true & (len(updatedIDs) == len(updatedStripeIDs))
	_uniqueBeforeIDs:  len(beforeIDSet) == len(beforeIDs)
	_uniqueAfterIDs:   len(afterIDSet) == len(afterIDs)
	for _, id in updatedStripeIDs {
		let selected = [for _, item in selectionAfter if item.stripeID == id {item}]
		_updatedStripeExistsExactlyOnce: true & (len(selected) == 1)
		_updatedStripeVersion:           selected[0].version == targetVersion
	}
	for _, after in selectionAfter {
		_withinNewWatermark: true & (after.version <= targetVersion)
		if !list.Contains(beforeIDs, after.stripeID) {
			_newStripeMustBeUpdated: true & (list.Contains(updatedStripeIDs, after.stripeID))
		}
	}
	for _, before in selectionBefore {
		_withinOldWatermark: true & (before.version <= watermark)
		let after = [for _, item in selectionAfter if item.stripeID == before.stripeID {item}]
		_afterExistsExactlyOnce: true & (len(after) == 1)
		if list.Contains(updatedStripeIDs, before.stripeID) {
			_selectedUpdatedVersion: true & (after[0].version == targetVersion)
		}
		if !list.Contains(updatedStripeIDs, before.stripeID) {
			_unmodifiedSelectionPreserved: true & (after[0].version == before.version)
		}
	}
})
