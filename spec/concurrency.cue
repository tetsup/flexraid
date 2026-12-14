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

// #LockNode describes an explicit dependency between lock classes. The
// Object -> Stripe -> Version chain is one dependency domain; a node has at
// most one parent. orderKey is an order-preserving canonical encoding of the
// lock key. Child locks may still be acquired without their parents.
#LockNode: close({
	id:       string & !=""
	domain:   string & !=""
	parentID: string | null
	layer:    int & >=0 & <=2
	orderKey: string & !=""
})

// #LockPathIntegrity validates the three-level Object -> Stripe -> Version
// lock forest. Parent links stay within a domain and advance exactly one layer.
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
		if len([for _, parent in nodes if parent.id == child.parentID && parent.domain == child.domain && parent.layer+1 == child.layer {true}]) != 1 {true},
	]
	let invalidRoots = [for _, node in nodes if node.parentID == null && node.layer != 0 {true}]
	let duplicateOrderKeys = [
		for i, left in nodes
		for j, right in nodes
		if i < j && left.domain == right.domain && left.layer == right.layer && left.orderKey == right.orderKey {true},
	]
	duplicateIDCount:       len(duplicateIDs)
	invalidParentCount:     len(invalidParents)
	invalidRootCount:       len(invalidRoots)
	duplicateOrderKeyCount: len(duplicateOrderKeys)
	_uniqueIDs:             true & (len(duplicateIDs) == 0)
	_validParents:          true & (len(invalidParents) == 0)
	_validRoots:            true & (len(invalidRoots) == 0)
	_uniqueOrderKeys:       true & (len(duplicateOrderKeys) == 0)
})

// #LockAcquisitionOrder validates new acquisitions against locks still held.
// Within a domain, acquire parent/lower layer first and orderKey ascending
// within a layer. A child may be acquired without its parent. Supplying the
// post-release held set permits partial release/reacquisition.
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

// #LockReleaseOrder validates a partial release. In the three-level
// Object -> Stripe -> Version forest, descendants are released before parents.
// Sibling locks may be released separately.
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
		for _, descendant in nodes
		if descendant.parentID == parentID || len([for _, parent in nodes if parent.id == descendant.parentID && parent.parentID == parentID {true}]) > 0
		if len([for _, id in held if id == descendant.id {true}]) == 1
		if len([for _, id in releasing if id == descendant.id {true}]) == 0 {true},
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

// [DataConsistencyConcurrency]
// #DataConsistencyConcurrency declares the complete lock set held while an
// operation mutates data. Every mutation requires an exclusive lock on the
// exact resource; parent locks do not implicitly protect child resources.
#DataConsistencyConcurrency: close({
	mutations: [...#ResourceScope]
	locks: [...#LockClaim]

	let unprotectedMutations = [
		for _, mutation in mutations
		if len([for _, claim in locks if claim.mode == "exclusive" && claim.resource.objectID == mutation.objectID && claim.resource.scope == mutation.scope && claim.resource.stripeID == mutation.stripeID && claim.resource.version == mutation.version {true}]) == 0 {true},
	]
	unprotectedMutationCount: len(unprotectedMutations)
	_allMutationsProtected:   true & (len(unprotectedMutations) == 0)
})

// #WriteCommitLockScope requires a foreground multi-Stripe write to hold all
// affected Stripe and Version locks until the Stripe 0 commit succeeds or fails.
// [WriteCommitLockScope]
#WriteCommitLockScope: close({
	objectID:      #ObjectID
	required:      bool | *false
	targetVersion: int & >=1 & <=18446744073709551615
	updatedStripeIDs: [...(int & >=0)]
	stripeLocks: [...#LockClaim]
	versionLocks: [...#LockClaim]
	lockLifetime: "ThroughStripe0Commit"

	let duplicateStripeIDs = [
		for i, left in updatedStripeIDs
		for j, right in updatedStripeIDs
		if i < j && left == right {true},
	]
	_uniqueStripeIDs:   true & (len(duplicateStripeIDs) == 0)
	_exactStripeLocks:  true & (len(stripeLocks) == len(updatedStripeIDs))
	_exactVersionLocks: true & (len(versionLocks) == len(updatedStripeIDs))

	if required || len(updatedStripeIDs) > 0 || len(stripeLocks) > 0 || len(versionLocks) > 0 {
		_nonemptyStripeIDs: true & (len(updatedStripeIDs) > 0)
		_hasStripe0: true & (len([for _, id in updatedStripeIDs if id == 0 {true}]) == 1)
	}
	for _, stripeID in updatedStripeIDs {
		_stripeLockHeld: true & (len([
			for _, claim in stripeLocks
			if claim.mode == "exclusive" && claim.resource.objectID == objectID &&
				claim.resource.scope == "Stripe" && claim.resource.stripeID == stripeID {true},
		]) == 1)
		_versionLockHeld: true & (len([
			for _, claim in versionLocks
			if claim.mode == "exclusive" && claim.resource.objectID == objectID &&
				claim.resource.scope == "Version" && claim.resource.stripeID == stripeID &&
				claim.resource.version == targetVersion {true},
		]) == 1)
	}
})

// #OperationAccess is the operation-level view used by concurrency checks.
#OperationAccess: #DataConsistencyConcurrency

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

// #PublicAPILockRequirement declares who owns each lock acquisition and how
// long the lock must remain held at a public API boundary.
// [PublicAPILockContract]
#PublicAPILockRequirement: close({
	resource:                #ResourceScope
	mode:                    "shared" | "exclusive"
	owner:                   "Operation" | "Caller"
	lifetime:                "Call" | "PhysicalAccess" | "CommitBoundary" | "CallerScope"
	_validOwnershipLifetime: true & ((owner == "Caller" && lifetime == "CallerScope") || (owner == "Operation" && lifetime != "CallerScope"))
})

// #PublicAPITestCoverage defines the minimum independent evidence required
// for one exported operation. Mocked dependencies isolate deterministic
// behavior; they do not prove real lock exclusion.
// [PublicAPITestCoverage]
#PublicAPITestCoverage: close({
	contract:               bool
	mockedDependencies:     bool
	lockProtocol:           bool
	callerLockPrecondition: bool
	realConcurrency:        bool
	failureInjection:       bool
})

// #PublicAPIOperation is the reviewable contract for one exported runtime API.
// Every public API must have one catalog entry, even when it owns no locks.
// [PublicAPILockContract] [PublicAPITestCoverage]
#PublicAPIOperation: close({
	id:    string & =~"^[A-Z][A-Za-z0-9]+$"
	layer: string & !=""
	name:  string & !=""
	locks: [...#PublicAPILockRequirement]
	dependencies: [...(string & !="")]
	canRunConcurrently: bool
	failureModes: [...(string & !="")]
	tests: #PublicAPITestCoverage

	let callerOwnedLocks = [for _, lock in locks if lock.owner == "Caller" {true}]
	let duplicateFailureModes = [
		for i, left in failureModes
		for j, right in failureModes
		if i < j && left == right {true},
	]

	_contractTestRequired:           true & tests.contract
	_mockedDependencyTestRequired:   true & (len(dependencies) == 0 || tests.mockedDependencies)
	_lockProtocolTestRequired:       true & (len(locks) == 0 || tests.lockProtocol)
	_callerPreconditionTestRequired: true & (len(callerOwnedLocks) == 0 || tests.callerLockPrecondition)
	_realConcurrencyTestRequired:    true & (!canRunConcurrently || tests.realConcurrency)
	_failureInjectionTestRequired:   true & (len(failureModes) == 0 || tests.failureInjection)
	_uniqueFailureModes:             true & (len(duplicateFailureModes) == 0)
})

// #PublicAPICatalog requires unique traceability IDs and public API names.
// [PublicAPILockContract] [PublicAPITestCoverage]
#PublicAPICatalog: close({
	operations: [...#PublicAPIOperation]

	let duplicateIDs = [
		for i, left in operations
		for j, right in operations
		if i < j && left.id == right.id {true},
	]
	let duplicateNames = [
		for i, left in operations
		for j, right in operations
		if i < j && left.layer == right.layer && left.name == right.name {true},
	]
	duplicateIDCount:   len(duplicateIDs)
	duplicateNameCount: len(duplicateNames)
	_uniqueIDs:         true & (len(duplicateIDs) == 0)
	_uniqueNames:       true & (len(duplicateNames) == 0)
})

// [ObjectLockGroup]
// An Object lock group merges claims per ObjectID, orders acquisition by the
// UUID's 16-byte value, and releases in the exact reverse order.
#ObjectLockGroupMember: close({
	objectID: #ObjectID
	mode:     "shared" | "exclusive"
})

#ObjectLockGroup: close({
	claims: [...#ObjectLockGroupMember]
	members: [...#ObjectLockGroupMember]
	acquireOrder: [...#ObjectID]
	releaseOrder: [...#ObjectID]

	let duplicateMembers = [
		for i, left in members
		for j, right in members
		if i < j && left.objectID == right.objectID {true},
	]
	let claimsWithoutMembers = [
		for _, claim in claims
		if len([for _, member in members if member.objectID == claim.objectID {true}]) != 1 {true},
	]
	let membersWithoutClaims = [
		for _, member in members
		if len([for _, claim in claims if claim.objectID == member.objectID {true}]) == 0 {true},
	]
	let incorrectModes = [
		for _, member in members
		if (len([for _, claim in claims if claim.objectID == member.objectID && claim.mode == "exclusive" {true}]) > 0 && member.mode != "exclusive") || (len([for _, claim in claims if claim.objectID == member.objectID && claim.mode == "exclusive" {true}]) == 0 && member.mode != "shared") {true},
	]
	let missingAcquisitions = [
		for _, member in members
		if len([for _, id in acquireOrder if id == member.objectID {true}]) != 1 {true},
	]
	let unknownAcquisitions = [
		for _, id in acquireOrder
		if len([for _, member in members if member.objectID == id {true}]) != 1 {true},
	]
	let orderInversions = [
		for i, id in acquireOrder
		for j, next in acquireOrder
		if j == i+1 && id > next {true},
	]
	let releaseMismatches = [
		for i, id in acquireOrder
		for j, released in releaseOrder
		if j == len(acquireOrder)-1-i && id != released {true},
	]
	let releaseLengthMismatch = len(releaseOrder) != len(acquireOrder)
	let duplicateReleases = [
		for i, id in releaseOrder
		for j, other in releaseOrder
		if i < j && id == other {true},
	]

	memberCount:              len(members)
	acquisitionCount:         len(acquireOrder)
	releaseCount:             len(releaseOrder)
	duplicateMemberCount:     len(duplicateMembers)
	claimsWithoutMemberCount: len(claimsWithoutMembers)
	membersWithoutClaimCount: len(membersWithoutClaims)
	incorrectModeCount:       len(incorrectModes)
	missingAcquisitionCount:  len(missingAcquisitions)
	unknownAcquisitionCount:  len(unknownAcquisitions)
	orderInversionCount:      len(orderInversions)
	releaseMismatchCount:     len(releaseMismatches)
	duplicateReleaseCount:    len(duplicateReleases)
	_uniqueMembers:           true & (len(duplicateMembers) == 0)
	_allClaimsMerged:         true & (len(claimsWithoutMembers) == 0 && len(membersWithoutClaims) == 0 && len(incorrectModes) == 0)
	_allMembersAcquired:      true & (len(missingAcquisitions) == 0 && len(unknownAcquisitions) == 0)
	_ascendingAcquisition:    true & (len(orderInversions) == 0)
	_reverseRelease:          true & (!releaseLengthMismatch && len(releaseMismatches) == 0 && len(duplicateReleases) == 0)
})

// [OrchestrationMapSynchronization]
// Map locks protect map structure only. They are never held while waiting for
// Object locks; Object locks may be held during short map Get/Put operations.
#OrchestrationMapLock: close({
	mapName:                    string & !=""
	lockField:                  string & !=""
	mutex:                      "RWMutex" | "Mutex" | "ObjectLock" | "Composite"
	mapAccess:                  "SnapshotCopy" | "LockedGetPut" | "ObjectScoped"
	waitForObjectLockWhileHeld: false
})

#OrchestrationMapLockCatalog: close({
	maps: [...#OrchestrationMapLock] & [
		{mapName: "ObjectMap", lockField: "objectMapMu", mutex: "RWMutex", mapAccess: "SnapshotCopy", waitForObjectLockWhileHeld: false},
		{mapName: "HeaderMap", lockField: "headerMapMu", mutex: "RWMutex", mapAccess: "LockedGetPut", waitForObjectLockWhileHeld: false},
		{mapName: "DirectoryChildrenMap", lockField: "runtimeObject.mu", mutex: "ObjectLock", mapAccess: "ObjectScoped", waitForObjectLockWhileHeld: false},
		{mapName: "DeletionQueueMap", lockField: "deletionQueueMu", mutex: "RWMutex", mapAccess: "SnapshotCopy", waitForObjectLockWhileHeld: false},
		{mapName: "ProtectedObjectsMap", lockField: "protectedObjectsMu", mutex: "RWMutex", mapAccess: "SnapshotCopy", waitForObjectLockWhileHeld: false},
		{mapName: "CleanupCandidateQueue", lockField: "cleanupCandidateMu", mutex: "Mutex", mapAccess: "SnapshotCopy", waitForObjectLockWhileHeld: false},
		{mapName: "StripeCacheMap", lockField: "runtimeFile.mu + stripeCacheMu", mutex: "Composite", mapAccess: "LockedGetPut", waitForObjectLockWhileHeld: false},
	]
	let duplicateMaps = [
		for i, left in maps
		for j, right in maps
		if i < j && left.mapName == right.mapName {true},
	]
	let invalidMapWait = [for _, item in maps if item.waitForObjectLockWhileHeld {true}]
	mapCount:                   len(maps) & 7
	duplicateMapCount:          len(duplicateMaps)
	invalidMapWaitCount:        len(invalidMapWait)
	_uniqueMaps:                true & (len(duplicateMaps) == 0)
	_noMapLockHeldWhileWaiting: true & (len(invalidMapWait) == 0)
})

// [CleanupCandidateSnapshotLockScope]
// Candidate discovery reads cached Header / Watermark state and physical
// inventory. It shares Object and runtimeFile locks; exclusive locks are
// reserved for the subsequent physical cleanup commit.
#CleanupCandidateSnapshotLockScope: close({
	objectMode:                          "shared"
	runtimeFileMode:                     "shared"
	stripeCacheMapMutex:                 "stripeCacheMu"
	queueMutexHeldWhileWaitingForObject: false
})

// [OrchestrationAuxiliaryStateSynchronization]
// Mutable diagnostic state is independently synchronized and exposed only as
// detached snapshots; readers never traverse the backing slice concurrently
// with initialization or runtime warning updates.
#OrchestrationAuxiliaryStateLock: close({
	stateName: string & !=""
	lockField: string & !=""
	mutex:     "RWMutex" | "Mutex"
	read:      "LockedCount" | "SnapshotCopy"
	write:     "LockedAppend" | "LockedReplace"
})

#OrchestrationAuxiliaryStateLockCatalog: close({
	states: [...#OrchestrationAuxiliaryStateLock] & [
		{stateName: "InitializationWarnings", lockField: "warningsMu", mutex: "RWMutex", read: "SnapshotCopy", write: "LockedAppend"},
	]
	stateCount: len(states) & 1
})

// [HardLinkCount]
// A backing File's reachable direct-name and HardLink-name count is cached in
// runtimeFile and protected by that backing File's Object / runtimeFile lock.
#HardLinkCountSnapshot: close({
	directNames: int & >=0 & <=1
	aliasNames:  int & >=0
	count:       int & >=0
	count:       directNames + aliasNames
})

#HardLinkCountTransition: close({
	operation:             "Link" | "UnlinkDirect" | "UnlinkAlias"
	before:                int & >=0
	after:                 int & >=0
	backingFileObjectLock: "exclusive"
	if operation == "Link" {after: before + 1}
	if operation == "UnlinkDirect" || operation == "UnlinkAlias" {
		before: >=1
		after:  before - 1
	}
})