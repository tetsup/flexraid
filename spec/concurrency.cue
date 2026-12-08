package spec

import "list"

// #ResourceScope identifies a mutation scope in the Object -> Stripe -> Version
// data hierarchy. This hierarchy does not by itself define lock dependencies.
#ResourceScope: close({
	objectID: #ObjectID
	scope:    "Object" | "Stripe" | "Version"
	stripeID: int | null
	version:  int | null

	if scope == "Object" {
		stripeID: null
		version:  null
	}
	if scope == "Stripe" {
		stripeID: int & >=0
		version:  null
	}
	if scope == "Version" {
		stripeID: int & >=0
		version:  int & >=0
	}
})

// #LockClaim identifies an actual lock instance by its protected data scope.
// Different scopes are different locks; hierarchy alone does not make them
// mutually exclusive. An exclusive claim conflicts with any claim on the same
// lock identity.
#LockClaim: close({
	resource: #ResourceScope
	mode:     "shared" | "exclusive"
})

// #LockNode describes an explicit dependency between locks. Separate domains
// represent independent lock systems; a node has at most one parent.
#LockNode: close({
	id:       string & !=""
	domain:   string & !=""
	parentID: string | null
	layer:    int & >=0
	orderKey: string & !=""
})

// #LockPathIntegrity validates a forest of lock dependencies. Parent links
// must stay within a domain and strictly increase priority, preventing cycles.
// [LockPathIntegrity]
#LockPathIntegrity: close({
	nodes: [...#LockNode]

	let duplicateIDs = [
		for i, left in nodes
		for j, right in nodes
		if i < j && left.id == right.id {true},
	]
	let invalidParents = [
		for _, child in nodes
		if child.parentID != null
		if len([for _, parent in nodes if parent.id == child.parentID && parent.domain == child.domain && (parent.layer < child.layer || (parent.layer == child.layer && parent.orderKey < child.orderKey)) {true}]) != 1 {true},
	]
	let duplicateOrderKeys = [
		for i, left in nodes
		for j, right in nodes
		if i < j && left.domain == right.domain && left.layer == right.layer && left.orderKey == right.orderKey {true},
	]
	duplicateIDCount:       len(duplicateIDs)
	invalidParentCount:     len(invalidParents)
	duplicateOrderKeyCount: len(duplicateOrderKeys)
	_uniqueIDs:             true & (len(duplicateIDs) == 0)
	_validParents:          true & (len(invalidParents) == 0)
	_uniqueOrderKeys:       true & (len(duplicateOrderKeys) == 0)
})

// #LockAcquisitionOrder validates new acquisitions against locks still held.
// Within a domain, acquire lower layer numbers first and orderKey ascending
// within a layer. Supplying the post-release held set permits partial
// release/reacquisition without violating the order.
// [LockAcquisitionOrder]
#LockAcquisitionOrder: close({
	nodes: [...#LockNode]
	held: [...string]
	acquiring: [...string]

	let combined = list.Concat([held, acquiring])
	let inversions = [
		for i, leftID in combined
		for j, rightID in combined
		if i < j
		for _, left in nodes
		if left.id == leftID
		for _, right in nodes
		if right.id == rightID && left.domain == right.domain && (left.layer > right.layer || (left.layer == right.layer && left.orderKey > right.orderKey)) {true},
	]
	let unknownIDs = [
		for _, id in combined
		if len([for _, node in nodes if node.id == id {true}]) != 1 {true},
	]
	let duplicateIDs = [
		for i, left in combined
		for j, right in combined
		if i < j && left == right {true},
	]
	path: #LockPathIntegrity & {nodes: nodes}
	inversionCount:      len(inversions)
	unknownIDCount:      len(unknownIDs)
	duplicateIDCount:    len(duplicateIDs)
	_uniqueKnownLocks:   true & (len(unknownIDs) == 0)
	_uniqueAcquisitions: true & (len(duplicateIDs) == 0)
	_ordered:            true & (len(inversions) == 0)
})

// #LockReleaseOrder validates a partial release. Children are released before
// parents, and a parent cannot be released while a descendant remains held.
// Independent children may be released separately.
// [LockReleaseOrder]
#LockReleaseOrder: close({
	nodes: [...#LockNode]
	held: [...string]
	releasing: [...string]

	let unknownIDs = [
		for _, id in releasing
		if len([for _, node in nodes if node.id == id {true}]) != 1 {true},
	]
	let unknownHeldIDs = [
		for _, id in held
		if len([for _, node in nodes if node.id == id {true}]) != 1 {true},
	]
	let notHeldReleases = [
		for _, id in releasing
		if len([for _, heldID in held if heldID == id {true}]) != 1 {true},
	]
	let duplicateHeldIDs = [
		for i, left in held
		for j, right in held
		if i < j && left == right {true},
	]
	let duplicateReleases = [
		for i, left in releasing
		for j, right in releasing
		if i < j && left == right {true},
	]
	let parentReleasedEarly = [
		for _, parentID in releasing
		for _, child in nodes
		if child.parentID == parentID && len([for _, id in held if id == child.id {true}]) == 1
		if len([for _, id in releasing if id == child.id {true}]) == 0 {true},
	]
	let inversions = [
		for i, leftID in releasing
		for j, rightID in releasing
		if i < j
		for _, left in nodes
		if left.id == leftID
		for _, right in nodes
		if right.id == rightID && left.domain == right.domain && (left.layer < right.layer || (left.layer == right.layer && left.orderKey < right.orderKey)) {true},
	]
	path: #LockPathIntegrity & {nodes: nodes}
	unknownIDCount:           len(unknownIDs)
	unknownHeldIDCount:       len(unknownHeldIDs)
	notHeldReleaseCount:      len(notHeldReleases)
	duplicateHeldIDCount:     len(duplicateHeldIDs)
	duplicateReleaseCount:    len(duplicateReleases)
	parentReleasedEarlyCount: len(parentReleasedEarly)
	inversionCount:           len(inversions)
	_knownReleases:           true & (len(unknownIDs) == 0 && len(unknownHeldIDs) == 0)
	_releasesAreHeld:         true & (len(notHeldReleases) == 0)
	_uniqueHeldLocks:         true & (len(duplicateHeldIDs) == 0)
	_uniqueReleases:          true & (len(duplicateReleases) == 0)
	_childrenFirst:           true & (len(parentReleasedEarly) == 0)
	_reverseOrder:            true & (len(inversions) == 0)
})

// #OperationAccess declares the state a concurrent operation may mutate and
// the locks it holds while doing so. Every mutation requires an exclusive lock
// on its exact resource or an ancestor resource in the data hierarchy.
#OperationAccess: close({
	mutations: [...#ResourceScope]
	locks: [...#LockClaim]

	let unprotectedMutations = [
		for _, mutation in mutations
		if len([for _, claim in locks if claim.mode == "exclusive" && claim.resource.objectID == mutation.objectID && (claim.resource.scope == "Object" || (claim.resource.scope == "Stripe" && mutation.scope != "Object" && claim.resource.stripeID == mutation.stripeID) || (claim.resource.scope == "Version" && mutation.scope == "Version" && claim.resource.stripeID == mutation.stripeID && claim.resource.version == mutation.version)) {true}]) == 0 {true},
	]
	unprotectedMutationCount: len(unprotectedMutations)
	_allMutationsProtected:   len(unprotectedMutations) == 0
})

// #ConcurrentMutationSafety verifies that two operations which may run
// concurrently cannot mutate overlapping graph nodes while holding only
// coexisting locks.
// [ConcurrentMutationSafety]
#ConcurrentMutationSafety: close({
	first:              #OperationAccess
	second:             #OperationAccess
	mayRunConcurrently: bool

	let overlappingMutations = [
		for _, left in first.mutations
		for _, right in second.mutations
		if left.objectID == right.objectID && (left.scope == "Object" || right.scope == "Object" || (left.stripeID == right.stripeID && (left.scope == "Stripe" || right.scope == "Stripe" || left.version == right.version))) {true},
	]

	let conflictingLockPairs = [
		for _, left in first.locks
		for _, right in second.locks
		if left.resource.objectID == right.resource.objectID &&
			left.resource.scope == right.resource.scope &&
			left.resource.stripeID == right.resource.stripeID &&
			left.resource.version == right.resource.version &&
			(left.mode == "exclusive" || right.mode == "exclusive") {true},
	]

	overlappingMutationCount: len(overlappingMutations)
	conflictingLockPairCount: len(conflictingLockPairs)
	locksCanCoexist:          len(conflictingLockPairs) == 0
	safe:                     !mayRunConcurrently || len(overlappingMutations) == 0 || !locksCanCoexist
	_safe:                    true & safe
})
