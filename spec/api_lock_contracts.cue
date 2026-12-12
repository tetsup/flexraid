package spec

#APILockRequirement: close({
	scope:           "Object" | "Stripe" | "Version"
	objectSelector:  string & !=""
	stripeSelector:  string | null
	versionSelector: string | null
	mode:            "shared" | "exclusive" | "shared-or-exclusive"
	acquiredBy:      "Orchestration" | "Distribution" | "Caller"
	lifetime:        "Call" | "CacheAccess" | "PhysicalAccess" | "CommitBoundary" | "CallerScope"
	protectedData:   string & !=""
	condition?:      string & !=""

	if scope == "Object" {
		stripeSelector:  null
		versionSelector: null
		acquiredBy:      "Orchestration" | "Caller"
		protectedData:   "HeaderAndNamespace"
	}
	if scope == "Stripe" {
		stripeSelector:  string & !=""
		versionSelector: null
		acquiredBy:      "Orchestration" | "Distribution"
	}
	if scope == "Stripe" && acquiredBy == "Orchestration" {
		protectedData: "RuntimeStripeCache"
	}
	if scope == "Stripe" && acquiredBy == "Distribution" {
		protectedData: "SelectedStripeState" | "SelectedStripeStateAndPhysicalAccess"
	}
	if scope == "Version" {
		stripeSelector:  string & !=""
		versionSelector: string & !=""
		acquiredBy:      "Distribution"
		protectedData:   "PersistedVersionData"
	}
	if mode == "shared-or-exclusive" {
		condition: string & !=""
	}
	if acquiredBy == "Caller" {
		lifetime: "CallerScope"
	}
	if acquiredBy == "Orchestration" {
		lifetime: "Call" | "CacheAccess" | "CommitBoundary"
	}
	if acquiredBy == "Distribution" {
		lifetime: "Call" | "PhysicalAccess" | "CommitBoundary"
	}
})

#APILockContract: close({
	package: string & =~"^pkg/"
	name:    string & !=""
	locks: [...#APILockRequirement]
	delegatesTo: #PublicAPISymbol | null
	note?:       string & !=""

	let duplicateLocks = [
		for i, left in locks
		for j, right in locks
		if i < j && left.scope == right.scope && left.objectSelector == right.objectSelector &&
			left.stripeSelector == right.stripeSelector && left.versionSelector == right.versionSelector &&
			left.acquiredBy == right.acquiredBy {true},
	]
	_uniqueLockTargets:     true & (len(duplicateLocks) == 0)
	_delegateHasNoOwnLocks: true & (delegatesTo == null || len(locks) == 0)
})

// [DistributionStripePlacementRead]
// StripeIOIndexes reads the selected placement under only the target Stripe
// shared lock; it does not acquire a Version lock.
#DistributionStripePlacementRead: close({
	contracts: [...#APILockContract]
	let stripeLocks = [
		for _, contract in contracts
		if contract.package == "pkg/distribution" && contract.name == "Distribution.StripeIOIndexes"
		for _, lock in contract.locks
		if lock.scope == "Stripe" && lock.objectSelector == "request.ObjectID" &&
			lock.stripeSelector == "request.StripeID" && lock.mode == "shared" &&
			lock.acquiredBy == "Distribution" && lock.lifetime == "Call" &&
			lock.protectedData == "SelectedStripeState" {true},
	]
	let versionLocks = [
		for _, contract in contracts
		if contract.package == "pkg/distribution" && contract.name == "Distribution.StripeIOIndexes"
		for _, lock in contract.locks if lock.scope == "Version" {true},
	]
	_oneTargetStripeSharedLock: len(stripeLocks) == 1
	_noVersionLock:             len(versionLocks) == 0
})

// [DistributionReadOnlyMapSnapshot]
// Read-only Distribution metadata snapshots share mapMu with other readers.
#DistributionReadOnlyMapSnapshot: close({
	apis: [
		"Distribution.ListObjects",
		"Distribution.ListStripeInfos",
		"Distribution.ObjectDriveIndexes",
		"Distribution.GetMetrics",
	]
	mapLock: "shared"
})

// Every exported API in public_api_inventory.json has exactly one entry here.
// An empty lock list means no Object / Stripe / Version lock is required; it
// does not imply the API has no other internal synchronization.
// [FlushObjectLockCondition]
#FlushObjectLockCondition: close({
	api: "Orchestration.FlushLocked"
	scope: "Object"
	mode: "exclusive"
	condition: "only when Sync is requested or the backing File has at least one Dirty Stripe"
})

// [ReleaseObjectLockCondition]
#ReleaseObjectLockCondition: close({
	api: "Orchestration.ReleaseLocked"
	scope: "Object"
	mode: "exclusive"
	condition: "only when Release drops the last open handle of a logically deleted File and enqueues it for physical deletion"
})

// [WriteObjectLockCondition]
#WriteObjectLockCondition: close({
	api: "Orchestration.WriteLocked"
	scope: "Object"
	mode: "exclusive"
	condition: "only for non-empty writes that can change file state"
})

// [RenameAncestorLockCondition]
#RenameAncestorLockCondition: close({
	api: "Orchestration.RenameLocked"
	scope: "Object"
	mode: "shared"
	objectSelector: "strict ancestors of destination ParentID for Directory descendant validation"
	condition: "only when source is a Directory; strict destination ancestors are traversed for descendant validation"
})

#APILockCatalog: close({
	inventory: [...#PublicAPISymbol]
	contracts: [...#APILockContract]

	let duplicateAPIs = [
		for i, left in contracts
		for j, right in contracts
		if i < j && left.package == right.package && left.name == right.name {true},
	]
	let missingAPIs = [
		for _, symbol in inventory
		if len([for _, contract in contracts if contract.package == symbol.package && contract.name == symbol.name {true}]) != 1 {true},
	]
	let invalidDelegates = [
		for _, contract in contracts
		if contract.delegatesTo != null
		if len([for _, symbol in inventory if symbol.package == contract.delegatesTo.package && symbol.name == contract.delegatesTo.name {true}]) != 1 {true},
	]
	let writeObjectExclusive = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.WriteLocked" for _, l in c.locks if l.scope == "Object" && l.mode == "exclusive" && l.objectSelector == "backing File ObjectID" {true}]
	let writeStripeExclusive = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.WriteLocked" for _, l in c.locks if l.scope == "Stripe" && l.mode == "exclusive" && l.stripeSelector == "Stripe 0 plus data StripeIDs intersecting the write range" {true}]
	let writeVersionLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.WriteLocked" for _, l in c.locks if l.scope == "Version" {true}]
	let readObjectShared = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.ReadLocked" for _, l in c.locks if l.scope == "Object" && l.mode == "shared" {true}]
	let readStripeShared = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.ReadLocked" for _, l in c.locks if l.scope == "Stripe" && l.mode == "shared-or-exclusive" && l.stripeSelector == "data StripeIDs intersecting the requested byte range" {true}]
	let readVersionLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.ReadLocked" for _, l in c.locks if l.scope == "Version" {true}]
	let syncObjectExclusive = [for _, c in contracts if c.package == "pkg/orchestration" && (c.name == "Orchestration.FlushLocked" || c.name == "Orchestration.FsyncLocked") for _, l in c.locks if l.scope == "Object" && l.mode == "exclusive" {true}]
	let syncStripeExclusive = [for _, c in contracts if c.package == "pkg/orchestration" && (c.name == "Orchestration.FlushLocked" || c.name == "Orchestration.FsyncLocked") for _, l in c.locks if l.scope == "Stripe" && l.mode == "exclusive" && l.stripeSelector == "all Dirty StripeIDs, including Stripe 0" {true}]
	let syncVersionLocks = [for _, c in contracts if c.package == "pkg/orchestration" && (c.name == "Orchestration.FlushLocked" || c.name == "Orchestration.FsyncLocked") for _, l in c.locks if l.scope == "Version" {true}]
	let flushObjectLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.FlushLocked" for _, l in c.locks if l.scope == "Object" {l}]
	let fsyncObjectLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.FsyncLocked" for _, l in c.locks if l.scope == "Object" {l}]
	let releaseObjectLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.ReleaseLocked" for _, l in c.locks if l.scope == "Object" {l}]
	let writeObjectLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.WriteLocked" for _, l in c.locks if l.scope == "Object" && l.mode == "exclusive" {l}]
	let renameAncestorLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.RenameLocked" for _, l in c.locks if l.scope == "Object" && l.objectSelector == "strict ancestors of destination ParentID for Directory descendant validation" {true}]
	let flushConditionalLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.FlushLocked" for _, l in c.locks if l.scope == #FlushObjectLockCondition.scope && l.mode == #FlushObjectLockCondition.mode && l.acquiredBy == "Orchestration" && l.condition == #FlushObjectLockCondition.condition {true}]
	let fsyncUnconditionalLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.FsyncLocked" for _, l in c.locks if l.scope == "Object" && l.mode == "exclusive" && l.acquiredBy == "Orchestration" && l.condition == null {true}]
	let releaseConditionalLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.ReleaseLocked" for _, l in c.locks if l.scope == #ReleaseObjectLockCondition.scope && l.mode == #ReleaseObjectLockCondition.mode && l.acquiredBy == "Orchestration" && l.condition == #ReleaseObjectLockCondition.condition {true}]
	let writeNonEmptyLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.WriteLocked" for _, l in c.locks if l.scope == #WriteObjectLockCondition.scope && l.mode == #WriteObjectLockCondition.mode && l.acquiredBy == "Orchestration" && l.condition == #WriteObjectLockCondition.condition {true}]
	let renameDirectoryAncestorLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.RenameLocked" for _, l in c.locks if l.scope == #RenameAncestorLockCondition.scope && l.mode == #RenameAncestorLockCondition.mode && l.acquiredBy == "Orchestration" && l.objectSelector == #RenameAncestorLockCondition.objectSelector && l.condition == #RenameAncestorLockCondition.condition {true}]
	let distWriteStripeLocks = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.WriteStripeSet" for _, l in c.locks if l.scope == "Stripe" && l.acquiredBy == "Distribution" && l.mode == "exclusive" {true}]
	let distWriteVersionLocks = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.WriteStripeSet" for _, l in c.locks if l.scope == "Version" && l.acquiredBy == "Distribution" && l.mode == "exclusive" {true}]
	let distReadStripeLocks = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.ReadStripe" for _, l in c.locks if l.scope == "Stripe" && l.mode == "shared-or-exclusive" {true}]
	let distReadVersionLocks = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.ReadStripe" for _, l in c.locks if l.scope == "Version" && l.mode == "shared-or-exclusive" {true}]
	let cleanupObjectLocks = [for _, c in contracts if c.package == "pkg/distribution" && (c.name == "Distribution.ListObjectPhysicalVersions" || c.name == "Distribution.CleanupPhysicalVersion") for _, l in c.locks if l.scope == "Object" && l.acquiredBy == "Caller" && l.mode == "exclusive" {true}]
	let cleanupVersionLocks = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.CleanupPhysicalVersion" for _, l in c.locks if l.scope == "Version" && l.mode == "exclusive" {true}]
	let cleanupInventoryLockCounts = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.ListObjectPhysicalVersions" {len(c.locks)}]
	let cleanupExecutionLockCounts = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.CleanupPhysicalVersion" {len(c.locks)}]
	let orchestrationCleanupObjectLocks = [for _, c in contracts if c.package == "pkg/orchestration" && c.name == "Orchestration.CleanupLocked" for _, l in c.locks if l.scope == "Object" && l.acquiredBy == "Orchestration" && l.mode == "exclusive" && l.lifetime == "CommitBoundary" {true}]
	let distributionCleanupCallerObjectLocks = [for _, c in contracts if c.package == "pkg/distribution" && (c.name == "Distribution.ListObjectPhysicalVersions" || c.name == "Distribution.CleanupPhysicalVersion") for _, l in c.locks if l.scope == "Object" && l.acquiredBy == "Caller" && l.mode == "exclusive" {true}]
	let writeStartObjectLocks = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.PrepareWriteStart" for _, l in c.locks if l.scope == "Object" && l.acquiredBy == "Caller" && l.mode == "exclusive" {true}]
	let writeStartVersionLocks = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.PrepareWriteStart" for _, l in c.locks if l.scope == "Version" && l.mode == "exclusive" {true}]
	let writeStartStripeLocks = [for _, c in contracts if c.package == "pkg/distribution" && c.name == "Distribution.PrepareWriteStart" for _, l in c.locks if l.scope == "Stripe" {true}]
	_writeHasExactObjectAndCacheScope:         len(writeObjectExclusive) == 1 && len(writeStripeExclusive) == 1 && len(writeVersionLocks) == 0
	_readHasExactRequestedRange:               len(readObjectShared) >= 1 && len(readStripeShared) == 1 && len(readVersionLocks) == 0
	_syncUsesOnlyDirtyCacheSet:                len(syncObjectExclusive) == 2 && len(syncStripeExclusive) == 2 && len(syncVersionLocks) == 0
	_flushObjectLockIsConditional:              len(flushObjectLocks) == 1 && len(flushConditionalLocks) == 1
	_fsyncObjectLockIsUnconditional:            len(fsyncObjectLocks) == 1 && len(fsyncUnconditionalLocks) == 1
	_releaseObjectLockIsLastDeletedHandleOnly:  len(releaseObjectLocks) == 1 && len(releaseConditionalLocks) == 1
	_writeObjectLockExcludesEmptyWrites:        len(writeObjectLocks) == 1 && len(writeNonEmptyLocks) == 1
	_renameAncestorLockIsDirectoryOnly:        len(renameAncestorLocks) == 1 && len(renameDirectoryAncestorLocks) == 1
	_distribution_write_locks_commit_set:      len(distWriteStripeLocks) == 1 && len(distWriteVersionLocks) == 1
	_distribution_read_locks_selected_version: len(distReadStripeLocks) == 1 && len(distReadVersionLocks) == 1
	placementRead: #DistributionStripePlacementRead & {contracts: contracts}
	_cleanup_requires_stable_object_and_target_version: len(cleanupObjectLocks) == 2 && len(cleanupVersionLocks) == 1 && len(cleanupInventoryLockCounts) == 1 && len([for _, size in cleanupInventoryLockCounts if size != 1 {true}]) == 0 && len(cleanupExecutionLockCounts) == 1 && len([for _, size in cleanupExecutionLockCounts if size != 2 {true}]) == 0
	_orchestration_cleanup_holds_object_through_physical_completion: len(orchestrationCleanupObjectLocks) == 1 && len(distributionCleanupCallerObjectLocks) == 2
	_write_start_requires_object_and_candidate_versions:             len(writeStartObjectLocks) == 1 && len(writeStartVersionLocks) == 1 && len(writeStartStripeLocks) == 0
	duplicateAPICount:                                               len(duplicateAPIs) & 0
	missingAPICount:                                                 len(missingAPIs) & 0
	invalidDelegateCount:                                            len(invalidDelegates) & 0
	_uniqueAPIs:                                                     true & (len(duplicateAPIs) == 0)
	contractCount:                                                   len(contracts) & len(inventory)
})
