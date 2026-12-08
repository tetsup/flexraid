package spec

// #ResourceScope identifies a node in the Object -> Stripe -> Version graph.
// A broader scope contains every descendant in the same Object.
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

// #LockClaim identifies one actual lock instance by its protected graph node.
// Different scopes are different locks; hierarchy alone does not make them
// mutually exclusive. An exclusive claim conflicts with any claim on the same
// lock identity.
#LockClaim: close({
	resource: #ResourceScope
	mode:     "shared" | "exclusive"
})

// #OperationAccess declares the state a concurrent operation may mutate and
// the locks it holds while doing so. Every mutation requires an exclusive lock
// on its exact resource or an ancestor resource in the graph.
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
