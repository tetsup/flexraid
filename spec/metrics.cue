package spec

import "list"

// Metrics values combine identity-derived Namespace/runtime facts and the physical inventory aggregate. RuntimeContribution is bootstrap-only; live updates use source identity events.
#MetricsValues: close({
	namespaceObjectCount:             int & >=0
	headerIndexEntries:               int & >=0
	directoryEntryCount:              int & >=0
	symlinkTargetBytes:               int & >=0
	stripeCacheEntries:               int & >=0
	stripeCacheDataBytes:             int & >=0
	zeroStripeRangeCount:             int & >=0
	stripeCacheLockEntries:           int & >=0
	deletionQueueEntries:             int & >=0
	cleanupCandidateCount:            int & >=0
	cleanupCandidateFileCount:        int & >=0
	cleanupCandidateFileBytes:        int & >=0
	cleanupCandidateReclaimableBytes: int & >=0
	writebackQueueEntries:            int & >=0
	protectedObjectEntries:           int & >=0
	initializationWarnings:           int & >=0
	recoverableMissingFiles:          int & >=0
	unrecoverableMissingFiles:        int & >=0
})

#MetricsField: "namespaceObjectCount" | "headerIndexEntries" | "directoryEntryCount" | "symlinkTargetBytes" |
	"stripeCacheEntries" | "stripeCacheDataBytes" | "zeroStripeRangeCount" |
	"stripeCacheLockEntries" | "deletionQueueEntries" | "cleanupCandidateCount" |
	"cleanupCandidateFileCount" | "cleanupCandidateFileBytes" | "cleanupCandidateReclaimableBytes" |
	"writebackQueueEntries" | "protectedObjectEntries" | "initializationWarnings" |
	"recoverableMissingFiles" | "unrecoverableMissingFiles" | "backgroundWorkerStates" | "driveObservations" | "driveCapacityAggregate" | "driveControlReferences" | "namespaceObjectDetails"

#MetricsRuntimeValues: close({
	namespaceObjectCount:             int & >=0
	headerIndexEntries:               int & >=0
	directoryEntryCount:              int & >=0
	symlinkTargetBytes:               int & >=0
	stripeCacheEntries:               int & >=0
	stripeCacheDataBytes:             int & >=0
	zeroStripeRangeCount:             int & >=0
	stripeCacheLockEntries:           int & >=0
	deletionQueueEntries:             int & >=0
	cleanupCandidateCount:            int & >=0
	cleanupCandidateFileCount:        int & >=0
	cleanupCandidateFileBytes:        int & >=0
	cleanupCandidateReclaimableBytes: int & >=0
	writebackQueueEntries:            int & >=0
	protectedObjectEntries:           int & >=0
	initializationWarnings:           int & >=0
})

#MetricsDirectoryEntryIdentity: close({
	parentID:  string & !=""
	name:      string & !=""
	objectID:  string & !=""
	objectKind: int & >=1 & <=4
})

#MetricsSymlinkTargetIdentity: close({
	objectID: string & !=""
	targetBytes: int & >0
})

#MetricsWritebackQueueEntryIdentity: close({
	queueEntryID: int & >0
	objectID: string & !=""
})

#MetricsInitializationWarningIdentity: close({
	objectID: string & !=""
	reason: string & !="" & =~"^[^\\x00]+$"
	_reasonLength: len(reason) <= 1024
})

#MetricsNamespaceObjectState: close({
	objectID: string & !=""
	parentID?: string & !=""
	hasParent: bool
	targetID?: string & !=""
	hasTarget: bool
	kind: int & >=1 & <=4
	name: string
	mode: uint32
	uid: uint32
	gid: uint32
	size: uint64
	openCount: uint64
	openCountKnown: bool
	deleted: bool
	atime: string
	mtime: string
	ctime: string
	present: bool
})

#MetricsContribution: close({
	sourceID: string & !=""
	values:   #MetricsRuntimeValues
	cleanupCandidateFiles?: [...#MetricsCleanupCandidateFileIdentity]
	// Namespace bootstrap retains independent Object map, Header index and Directory entry identities.
	namespaceObjectIDs: [...string]
	namespaceObjects: [...#MetricsNamespaceObjectState]
	headerIndexObjectIDs: [...string]
	directoryEntries: [...#MetricsDirectoryEntryIdentity]
	symlinkTargets: [...#MetricsSymlinkTargetIdentity]
	protectedObjectIDs: [...string]
	initializationWarnings: [...#MetricsInitializationWarningIdentity]
	deletionQueueObjectIDs: [...string]
	writebackQueueEntries: [...#MetricsWritebackQueueEntryIdentity]
	zeroStripeRanges: [...#MetricsZeroStripeRangeIdentity]
	namespaceIdentitySnapshotComplete?: bool
})

// Aggregate values must equal identity-derived Namespace/runtime facts plus the physical inventory aggregate.
// [MetricsEagerAggregateRead]
#MetricsEagerAggregateRead: close({
	updateMode:                  "EagerDelta"
	readMode:                    "ReadLockedAggregate"
	aggregateReadComplexity:     "O(1)"
	detailCopyComplexity:        "O(returned-records)"
	getMetricsPerformsTraversal: bool & false
	getMetricsPerformsRebuild:   bool & false
	lazyEvaluation:              bool & false
	initializationMayTraverse:   bool & true
	commandScopes: close({
		management:     ["management.operations", "management.backgroundWorkers"]
		status:         ["management.operations", "distribution.integrityErrors", "distribution.recoveryFailures"]
		detailedStatus: ["management.operations", "distribution.summary", "runtime.cleanupCandidateCount", "io.driveOperations", "io.aggregateOperations", "device.driveObservations", "device.capacityAggregate", "device.logicalCapacityProjection", "management.driveControlReferences"]
		inspect:        ["management.operations", "distribution.summary", "runtime.cleanupCandidateCount", "io.driveOperations", "io.aggregateOperations", "device.driveObservations", "device.capacityAggregate", "device.logicalCapacityProjection", "management.driveControlReferences", "orchestration.namespaceObjectDetails", "orchestration.cleanupCandidates", "distribution.details"]
		runtimeMetrics: ["runtime.aggregate", "distribution.cacheAggregate"]
	})
})

// [MetricsAggregateIntegrity]
#MetricsAggregate: {
	contributions: [...#MetricsContribution]
	inventory: #MetricsInventoryAggregate
	aggregate: #MetricsValues
	let namespaceObjectIDs = [for _, item in contributions if item.sourceID == "namespace" {item.namespaceObjectIDs}][0]
	for _, item in contributions {
		if item.sourceID != "cleanup-candidates" { _nonCleanupCandidateFilesEmpty: len(item.cleanupCandidateFiles) == 0 }
		_writebackQueueEntryIDsUnique: true & list.UniqueItems([for _, entry in item.writebackQueueEntries {entry.queueEntryID}])
		if item.sourceID != "writeback-queue" {
			_writebackQueueIdentitySource: true & (len(item.writebackQueueEntries) == 0)
			_writebackQueueNumericSourceZero: true & (item.values.writebackQueueEntries == 0)
		}
		if item.sourceID == "writeback-queue" {
			_writebackQueueNumericSourceZero: true & (item.values.writebackQueueEntries == 0)
		}

		_deletionQueueIdentitiesUnique: true & list.UniqueItems(item.deletionQueueObjectIDs)
		for _, objectID in item.deletionQueueObjectIDs {
			_deletionQueueObjectRegistered: true & list.Contains(namespaceObjectIDs, objectID)
		}
		if item.sourceID != "deletion-queue" {
			_deletionQueueIdentitySource: true & (len(item.deletionQueueObjectIDs) == 0)
			_deletionQueueNumericSourceZero: true & (item.values.deletionQueueEntries == 0)
		}
		if item.sourceID == "deletion-queue" {
			_deletionQueueNumericSourceZero: true & (item.values.deletionQueueEntries == 0)
		}
	}
	let runtimeFields = [
		"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount",
		"stripeCacheLockEntries",
	]
	aggregate: {
		for field in runtimeFields {
			"\(field)": list.Sum([for _, item in contributions {item.values["\(field)"]}])
		}
		let cleanupSources = [for _, item in contributions if item.sourceID == "cleanup-candidates" {item}]
		if len(cleanupSources) == 1 {
			cleanupCandidateCount: len(cleanupSources[0].cleanupCandidateFiles)
			cleanupCandidateFileCount: len(cleanupSources[0].cleanupCandidateFiles)
			cleanupCandidateFileBytes: list.Sum([for _, file in cleanupSources[0].cleanupCandidateFiles {file.sizeBytes}])
			cleanupCandidateReclaimableBytes: list.Sum([for _, file in cleanupSources[0].cleanupCandidateFiles if file.method == 1 {file.sizeBytes}])
		}
		if len(cleanupSources) == 0 {
			cleanupCandidateCount: 0
			cleanupCandidateFileCount: 0
			cleanupCandidateFileBytes: 0
			cleanupCandidateReclaimableBytes: 0
		}
		deletionQueueEntries: list.Sum([for _, item in contributions {len(item.deletionQueueObjectIDs)}])
		writebackQueueEntries: list.Sum([for _, item in contributions {len(item.writebackQueueEntries)}])
		namespaceObjectCount:      list.Sum([for _, item in contributions {len(item.namespaceObjectIDs)}])
		headerIndexEntries:        list.Sum([for _, item in contributions {len(item.headerIndexObjectIDs)}])
		directoryEntryCount:       list.Sum([for _, item in contributions {len(item.directoryEntries)}])
		symlinkTargetBytes:        list.Sum([for _, item in contributions {list.Sum([for _, target in item.symlinkTargets {target.targetBytes}])}])
		protectedObjectEntries:   list.Sum([for _, item in contributions {len(item.protectedObjectIDs)}])
		initializationWarnings:   list.Sum([for _, item in contributions {len(item.initializationWarnings)}])
		recoverableMissingFiles:   inventory.recoverableMissingFiles
		unrecoverableMissingFiles: inventory.unrecoverableMissingFiles
	}
	let sourceIDs = {for _, item in contributions {(item.sourceID): true}}
	_uniqueContributionSources: true & (len(sourceIDs) == len(contributions))
	for _, item in contributions {
		if item.sourceID == "namespace" {
			_namespaceSnapshotComplete: true & (item.namespaceIdentitySnapshotComplete == true)
			_namespaceAggregateValuesZero: true & (item.values.namespaceObjectCount == 0 && item.values.headerIndexEntries == 0 && item.values.directoryEntryCount == 0 && item.values.symlinkTargetBytes == 0 && item.values.protectedObjectEntries == 0 && item.values.initializationWarnings == 0)
			let objectIDs = {for _, id in item.namespaceObjectIDs {(id): true}}
			let headerIDs = {for _, id in item.headerIndexObjectIDs {(id): true}}
			let symlinkIDs = {for _, target in item.symlinkTargets {(target.objectID): true}}
			_uniqueSymlinkTargetIDs: len(symlinkIDs) == len(item.symlinkTargets)
			let protectedIDs = {for _, id in item.protectedObjectIDs {(id): true}}
			let warningIDs = {for _, warning in item.initializationWarnings {("\(warning.objectID)|\(warning.reason)"): true}}
			_uniqueProtectedObjectIDs: len(protectedIDs) == len(item.protectedObjectIDs)
			_uniqueInitializationWarnings: len(warningIDs) == len(item.initializationWarnings)
			for _, id in item.protectedObjectIDs { _protectedObjectExists: true & objectIDs[id] }
			for _, warning in item.initializationWarnings { _warningObjectExists: true & objectIDs[warning.objectID] & headerIDs[warning.objectID] }
			for _, target in item.symlinkTargets {
				_targetObjectExists: true & objectIDs[target.objectID]
				_targetHeaderExists: true & headerIDs[target.objectID]
			}
		}
		if item.sourceID != "namespace" {
			_nonNamespaceIdentityArraysEmpty: true & (len(item.namespaceObjectIDs) == 0 && len(item.namespaceObjects) == 0 && len(item.headerIndexObjectIDs) == 0 && len(item.directoryEntries) == 0 && len(item.symlinkTargets) == 0 && len(item.protectedObjectIDs) == 0 && len(item.initializationWarnings) == 0)
			_nonNamespaceIdentityAggregatesZero: true & (item.values.namespaceObjectCount == 0 && item.values.headerIndexEntries == 0 && item.values.directoryEntryCount == 0 && item.values.symlinkTargetBytes == 0 && item.values.protectedObjectEntries == 0 && item.values.initializationWarnings == 0)
		}
	}
}

// Startup must build a complete snapshot from one source revision before it
// becomes observable. GetMetrics reads the retained aggregate, not a rebuild.
// [MetricsInitialState]
#MetricsInitialState: close({
	sourceSnapshotComplete: bool
	sourceRevision:         int & >=0
	appliedRevision:        int & >=0
	contributions: [...#MetricsContribution]
	inventoryAggregate: #MetricsInventoryAggregate
	aggregate:          #MetricsValues
	_complete:          true & (sourceSnapshotComplete == true && inventoryAggregate.complete)
	_sameRevision:      true & (appliedRevision == sourceRevision && inventoryAggregate.revision == sourceRevision)
	let runtimeFields = [
		"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount",
		"stripeCacheLockEntries",
	]
	aggregate: {
		for field in runtimeFields {
			"\(field)": list.Sum([for _, item in contributions {item.values["\(field)"]}])
		}
		deletionQueueEntries: list.Sum([for _, item in contributions {len(item.deletionQueueObjectIDs)}])
		writebackQueueEntries: list.Sum([for _, item in contributions {len(item.writebackQueueEntries)}])
		namespaceObjectCount:      list.Sum([for _, item in contributions {len(item.namespaceObjectIDs)}])
		headerIndexEntries:        list.Sum([for _, item in contributions {len(item.headerIndexObjectIDs)}])
		directoryEntryCount:       list.Sum([for _, item in contributions {len(item.directoryEntries)}])
		symlinkTargetBytes:        list.Sum([for _, item in contributions {list.Sum([for _, target in item.symlinkTargets {target.targetBytes}])}])
		protectedObjectEntries:   list.Sum([for _, item in contributions {len(item.protectedObjectIDs)}])
		initializationWarnings:   list.Sum([for _, item in contributions {len(item.initializationWarnings)}])
		recoverableMissingFiles:   inventoryAggregate.recoverableMissingFiles
		unrecoverableMissingFiles: inventoryAggregate.unrecoverableMissingFiles
	}
	let sourceIDs = {for _, item in contributions {(item.sourceID): true}}
	let initialNamespaceObjectIDs = [for _, item in contributions if item.sourceID == "namespace" {item.namespaceObjectIDs}][0]
	for _, item in contributions {
		if item.sourceID == "cleanup-candidates" {
			for _, candidate in item.cleanupCandidateFiles { _candidateObjectRegistered: true & list.Contains(initialNamespaceObjectIDs, candidate.fileKey.objectID) }
		}
		_deletionQueueIdentitiesUnique: true & list.UniqueItems(item.deletionQueueObjectIDs)
		if item.sourceID != "deletion-queue" {
			_deletionQueueIdentitySource: true & (len(item.deletionQueueObjectIDs) == 0)
			_deletionQueueNumericSourceZero: true & (item.values.deletionQueueEntries == 0)
		}
		if item.sourceID == "deletion-queue" {
			_deletionQueueNumericSourceZero: true & (item.values.deletionQueueEntries == 0)
		}
		for _, objectID in item.deletionQueueObjectIDs {
			_deletionQueueObjectRegistered: true & list.Contains(initialNamespaceObjectIDs, objectID)
		}
	}

	_uniqueContributionSources: true & (len(sourceIDs) == len(contributions))
	for _, item in contributions {
		_writebackQueueEntryIDsUnique: true & list.UniqueItems([for _, entry in item.writebackQueueEntries {entry.queueEntryID}])
		if item.sourceID != "writeback-queue" {
			_writebackQueueIdentitySource: true & (len(item.writebackQueueEntries) == 0)
			_writebackQueueNumericSourceZero: true & (item.values.writebackQueueEntries == 0)
		}
		if item.sourceID == "writeback-queue" {
			_writebackQueueNumericSourceZero: true & (item.values.writebackQueueEntries == 0)
		}

		if item.sourceID == "namespace" {
			_namespaceSnapshotComplete: true & (item.namespaceIdentitySnapshotComplete == true)
			_namespaceAggregateValuesZero: true & (item.values.namespaceObjectCount == 0 && item.values.headerIndexEntries == 0 && item.values.directoryEntryCount == 0 && item.values.symlinkTargetBytes == 0 && item.values.protectedObjectEntries == 0 && item.values.initializationWarnings == 0)
			let objectIDs = {for _, id in item.namespaceObjectIDs {(id): true}}
			let headerIDs = {for _, id in item.headerIndexObjectIDs {(id): true}}
			let symlinkIDs = {for _, target in item.symlinkTargets {(target.objectID): true}}
			_uniqueSymlinkTargetIDs: len(symlinkIDs) == len(item.symlinkTargets)
			let protectedIDs = {for _, id in item.protectedObjectIDs {(id): true}}
			let warningIDs = {for _, warning in item.initializationWarnings {("\(warning.objectID)|\(warning.reason)"): true}}
			_uniqueProtectedObjectIDs: len(protectedIDs) == len(item.protectedObjectIDs)
			_uniqueInitializationWarnings: len(warningIDs) == len(item.initializationWarnings)
			for _, id in item.protectedObjectIDs { _protectedObjectExists: true & objectIDs[id] }
			for _, warning in item.initializationWarnings { _warningObjectExists: true & objectIDs[warning.objectID] & headerIDs[warning.objectID] }
			for _, target in item.symlinkTargets {
				_targetObjectExists: true & objectIDs[target.objectID]
				_targetHeaderExists: true & headerIDs[target.objectID]
			}
		}
		if item.sourceID != "namespace" {
			_nonNamespaceIdentityArraysEmpty: true & (len(item.namespaceObjectIDs) == 0 && len(item.namespaceObjects) == 0 && len(item.headerIndexObjectIDs) == 0 && len(item.directoryEntries) == 0 && len(item.symlinkTargets) == 0 && len(item.protectedObjectIDs) == 0 && len(item.initializationWarnings) == 0)
			_nonNamespaceIdentityAggregatesZero: true & (item.values.namespaceObjectCount == 0 && item.values.headerIndexEntries == 0 && item.values.directoryEntryCount == 0 && item.values.symlinkTargetBytes == 0 && item.values.protectedObjectEntries == 0 && item.values.initializationWarnings == 0)
		}
	}
	let cleanupSources = [for _, item in contributions if item.sourceID == "cleanup-candidates" {item}]
	if len(cleanupSources) == 1 {
		_cleanupSourceNumericValuesZero: true & (cleanupSources[0].values.cleanupCandidateCount == 0 && cleanupSources[0].values.cleanupCandidateFileCount == 0 && cleanupSources[0].values.cleanupCandidateFileBytes == 0 && cleanupSources[0].values.cleanupCandidateReclaimableBytes == 0)
		let files = cleanupSources[0].cleanupCandidateFiles
		let fileIdentities = [for _, file in files {"\(file.fileKey.objectID)|\(file.fileKey.stripeID)|\(file.fileKey.stripeVersion)|\(file.fileKey.layoutID)|\(file.driveIndex)|\(file.method)"}]
		_uniqueCleanupCandidateFiles: true & list.UniqueItems(fileIdentities)
		_cleanupCandidateCountMatches: true & (aggregate.cleanupCandidateCount == len(files))
		_cleanupCandidateFileCountMatches: true & (aggregate.cleanupCandidateFileCount == len(files))
		_cleanupCandidateFileBytesMatches: true & (aggregate.cleanupCandidateFileBytes == list.Sum([for _, file in files {file.sizeBytes}]))
		_cleanupCandidateReclaimableBytesMatches: true & (aggregate.cleanupCandidateReclaimableBytes == list.Sum([for _, file in files if file.method == 1 {file.sizeBytes}]))
	}
	if len(cleanupSources) == 0 {
		_noCleanupCandidateSummary: true & (aggregate.cleanupCandidateCount == 0 && aggregate.cleanupCandidateFileCount == 0 && aggregate.cleanupCandidateFileBytes == 0 && aggregate.cleanupCandidateReclaimableBytes == 0)
	}

})

// Each Orchestration runtime mutation has one typed source-fact contract. The event carries
// only the changed fields for one stable source; the reducer patches its retained
// contribution and computes the aggregate delta. Physical Missing classification
// is exclusively owned by the inventory aggregate.
// [MetricsMutationCoverage]
#MetricsMutationID:       "namespace-object-created-removed" | "symlink-target-changed" | "zero-stripe-range-changed" |
	"stripe-cache-entry-changed" | "cache-lock-changed" |
	"deletion-queue-entry-changed" | "cleanup-candidate-file-changed" | "writeback-queue-entry-changed" |
	"protected-object-changed" | "initialization-warning-changed" | "background-worker-state-changed" | "drive-observation-changed" | "drive-control-reference-changed" | "namespace-object-state-changed"

#MetricsMutation: close({
	eventKind:      "orchestration-object-membership-changed" | "orchestration-stripe-cache-entry-changed" | "orchestration-stripe-cache-lock-changed" | "orchestration-symlink-target-changed" | "orchestration-zero-stripe-range-changed" | "orchestration-protected-object-changed" | "orchestration-initialization-warning-changed" | "orchestration-deletion-queue-entry-changed" | "orchestration-writeback-queue-entry-changed" | "orchestration-cleanup-candidate-file-changed" | "background-worker-state-changed" | "drive-observation-changed" | "drive-control-reference-changed" | "orchestration-namespace-object-changed"
	detectionPoint: string & !=""
	eventSource:    string & !=""
	sourceIdentity: string & !=""
	payloadKind:    "ObjectIdentityAndTargetLength" | "RangeIdentityMembership" | "ObjectIdentityMembership" | "ObjectIdentityAndReasonMembership" | "QueueEntryAndObjectIdentityMembership" | "PhysicalFileIdentityMembership" | "StripeCacheEntryIdentityMembership" | "StripeCacheLockIdentityMembership" | "BackgroundWorkerState" | "DriveObservation" | "DriveControlReference" | "NamespaceObjectSourceFacts"
	updateOwner:    "Metrics.EventReducer"
	affectedFields: [...#MetricsField]
	updatedFields: [...#MetricsField]
	let affected = {for _, field in affectedFields {(field): true}}
	let updated = {for _, field in updatedFields {(field): true}}
	for _, field in affectedFields {_affectedIsUpdated: true & list.Contains(updatedFields, field)}
	for _, field in updatedFields {_updatedIsAffected: true & list.Contains(affectedFields, field)}
	_uniqueAffected: true & (len(affected) == len(affectedFields))
	_uniqueUpdated:  true & (len(updated) == len(updatedFields))
})

#MetricsMutationCoverage: close({
	mutations: close({
		"namespace-object-created-removed": #MetricsMutation & {
			eventKind:      "orchestration-object-membership-changed"
			detectionPoint: "Successful Namespace Object insertion/removal"
			eventSource:    "Orchestration putObject/deleteObject and putHeader/deleteHeader commit boundaries"
			sourceIdentity: "ObjectID"
			payloadKind:    "ObjectIdentityMembership"
			affectedFields: ["namespaceObjectCount"]
			updatedFields: ["namespaceObjectCount"]
		}

		"symlink-target-changed": #MetricsMutation & {
			eventKind:      "orchestration-symlink-target-changed"
			detectionPoint: "Successful Symlink target publication/removal"
			eventSource:    "Orchestration Symlink and Unlink commit boundaries"
			sourceIdentity: "ObjectID"
			payloadKind:    "ObjectIdentityAndTargetLength"
			affectedFields: ["symlinkTargetBytes"]
			updatedFields: ["symlinkTargetBytes"]
		}
		"stripe-cache-entry-changed": #MetricsMutation & {
			eventKind:      "orchestration-stripe-cache-entry-changed"
			detectionPoint: "One Stripe Cache map entry inserted, replaced or removed"
			eventSource:    "Orchestration file Cache mutation and eviction commit boundaries"
			sourceIdentity: "(ObjectID, StripeID)"
			payloadKind:    "StripeCacheEntryIdentityMembership"
			affectedFields: ["stripeCacheEntries", "stripeCacheDataBytes"]
			updatedFields: ["stripeCacheEntries", "stripeCacheDataBytes"]
		}
		"cache-lock-changed": #MetricsMutation & {
			eventKind:      "orchestration-stripe-cache-lock-changed"
			detectionPoint: "One active Stripe Cache lock identity inserted or removed"
			eventSource:    "Orchestration Stripe Cache lock-set mutation commit boundaries"
			sourceIdentity: "(ObjectID, StripeID)"
			payloadKind:    "StripeCacheLockIdentityMembership"
			affectedFields: ["stripeCacheLockEntries"]
			updatedFields: ["stripeCacheLockEntries"]
		}
		"zero-stripe-range-changed": #MetricsMutation & {
			eventKind:      "orchestration-zero-stripe-range-changed"
			detectionPoint: "One zero-Stripe range identity is committed as removed or added"
			eventSource:    "Write materialization split and successful truncate/SetAttr/resize/persist-clear mutation boundaries"
			sourceIdentity: "(ObjectID, Range.Start, Range.End)"
			payloadKind:    "RangeIdentityMembership"
			affectedFields: ["zeroStripeRangeCount"]
			updatedFields: ["zeroStripeRangeCount"]
		}
		"deletion-queue-entry-changed": #MetricsMutation & {
			eventKind:      "orchestration-deletion-queue-entry-changed"
			detectionPoint: "DeletionQueue ObjectID membership inserted or removed"
			eventSource:    "Orchestration enqueueDeletion and removeDeletion commit boundaries"
			sourceIdentity: "DeletionQueueMap:<ObjectID>"
			payloadKind:    "ObjectIdentityMembership"
			affectedFields: ["deletionQueueEntries"]
			updatedFields: ["deletionQueueEntries"]
		}

		"cleanup-candidate-file-changed": #MetricsMutation & {
			eventKind:      "orchestration-cleanup-candidate-file-changed"
			detectionPoint: "One eligible physical FileKey is added, removed or its retained size is replaced"
			eventSource:    "Orchestration per-Object physical Version reconciliation at File / Directory Header mutations and completed physical cleanup"
			sourceIdentity: "(FileKey, DriveIndex, Method)"
			payloadKind:    "PhysicalFileIdentityMembership"
			affectedFields: ["cleanupCandidateCount", "cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes"]
			updatedFields: ["cleanupCandidateCount", "cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes"]
		}

		"writeback-queue-entry-changed": #MetricsMutation & {
			eventKind:      "orchestration-writeback-queue-entry-changed"
			detectionPoint: "A FIFO Writeback notification occurrence is enqueued, dequeued or retried"
			eventSource:    "Orchestration enqueueDirtyWritebackLocked, dequeueWriteback and requeueWriteback commit boundaries"
			sourceIdentity: "WritebackQueue:<QueueEntryID>"
			payloadKind:    "QueueEntryAndObjectIdentityMembership"
			affectedFields: ["writebackQueueEntries"]
			updatedFields: ["writebackQueueEntries"]
		}

		"protected-object-changed": #MetricsMutation & {
			eventKind:      "orchestration-protected-object-changed"
			detectionPoint: "ObjectID inserted into protected-object set"
			eventSource:    "Orchestration.addProtected; current lifecycle has no in-process release branch"
			sourceIdentity: "protected-objects"
			payloadKind:    "ObjectIdentityMembership"
			affectedFields: ["protectedObjectEntries"]
			updatedFields: ["protectedObjectEntries"]
		}
		"initialization-warning-changed": #MetricsMutation & {
			eventKind:      "orchestration-initialization-warning-changed"
			detectionPoint: "(ObjectID, reason) warning identity inserted"
			eventSource:    "Orchestration.addInitializationWarning; current lifecycle has no in-process resolution branch"
			sourceIdentity: "initialization-warnings"
			payloadKind:    "ObjectIdentityAndReasonMembership"
			affectedFields: ["initializationWarnings"]
			updatedFields: ["initializationWarnings"]
		}

		"background-worker-state-changed": #MetricsMutation & {
			eventKind: "background-worker-state-changed"
			detectionPoint: "Worker registration, scheduling state update, and completed unit result"
			eventSource: "Management BackgroundDispatcher after releasing dispatcher mutex and runMu"
			sourceIdentity: "BackgroundWorkerID"
			payloadKind: "BackgroundWorkerState"
			affectedFields: ["backgroundWorkerStates"]
			updatedFields: ["backgroundWorkerStates"]
		}
		"drive-observation-changed": #MetricsMutation & {
			eventKind: "drive-observation-changed"
			detectionPoint: "Physical device observation refresh completion"
			eventSource: "IO GetDeviceStatus and device monitoring after releasing device mutex"
			sourceIdentity: "configured DriveID / WWN"
			payloadKind: "DriveObservation"
			affectedFields: ["driveObservations", "driveCapacityAggregate"]
			updatedFields: ["driveObservations", "driveCapacityAggregate"]
		}
		"drive-control-reference-changed": #MetricsMutation & {
			eventKind: "drive-control-reference-changed"
			detectionPoint: "Management drive operational-state or cleanup-policy reference replacement"
			eventSource: "Management storeDriveControlState / replaceDriveControlStateCleanupPolicy after releasing cleanupPermissionUpdateMu, placementReservationMu, and driveControlStateMu"
			sourceIdentity: "configured WWN"
			payloadKind: "DriveControlReference"
			affectedFields: ["driveControlReferences"]
			updatedFields: ["driveControlReferences"]
		}
		"namespace-object-state-changed": #MetricsMutation & {
			eventKind: "orchestration-namespace-object-changed"
			detectionPoint: "Persisted Header replacement/removal and open-handle count transition"
			eventSource: "Orchestration putHeader/deleteHeader/Open/Release and one-time Namespace bootstrap"
			sourceIdentity: "ObjectID"
			payloadKind: "NamespaceObjectSourceFacts"
			affectedFields: ["namespaceObjectDetails"]
			updatedFields: ["namespaceObjectDetails"]
		}

	})
})

// distribution.CleanupMethod is uint8: 1=DeleteOldVersion, 2=PreserveAbnormal.
#MetricsCleanupMethod: 1 | 2
#MetricsCleanupCandidate: close({
	method:           #MetricsCleanupMethod
	driveIndex:       int & >=0
	fileCount:        int & >=0
	fileBytes:        int & >=0
	reclaimableBytes: int & >=0
})

// A runtime event is a typed patch containing only the fields owned by its
// mutation. The reducer merges this patch into the retained complete source
// contribution, then computes the before/after delta. Queue identity/revision
// metadata is kept in #MetricsQueuedEventEnvelope.
#MetricsObjectMembershipEvent: close({
	eventKind: "orchestration-object-membership-changed"
	objectID: string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	present: bool
})

#MetricsSymlinkTargetEvent: close({
	eventKind: "orchestration-symlink-target-changed"
	objectID: string & !=""
	targetBytes?: int & >0
	present: bool
	if present { targetBytes: int & >0 }
	if !present { targetBytes?: _|_ }
})

#MetricsStripeCacheEntryEvent: close({
	eventKind: "orchestration-stripe-cache-entry-changed"
	mutationID: "stripe-cache-entry-changed"
	objectID: string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	stripeID: int & >=0
	sizeBytes: int & >=0
	present: bool
	revision: int & >0
}) & ({present: true, sizeBytes: int & >=0} | {present: false, sizeBytes: 0})

#MetricsZeroStripeRangeIdentity: close({
	start: int & >0
	end: int & >=start
})
#MetricsZeroStripeRangeEvent: close({
	eventKind: "orchestration-zero-stripe-range-changed"
	mutationID: "zero-stripe-range-changed"
	objectID: string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	range: #MetricsZeroStripeRangeIdentity
	present: bool
})

#MetricsCacheLockEvent: close({
	eventKind: "orchestration-stripe-cache-lock-changed"
	mutationID: "cache-lock-changed"
	objectID: string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	stripeID: int & >=0
	present: bool
	revision: int & >0
})

#MetricsDeletionQueueEntryEvent: close({
	eventKind: "orchestration-deletion-queue-entry-changed"
	mutationID: "deletion-queue-entry-changed"
	objectID: string & !=""
	present: bool
})

#MetricsCleanupCandidateFileIdentity: close({
	fileKey: #MetricsFileKey
	driveIndex: int & >=0
	method: 1 | 2
	sizeBytes: int & >0
})
#MetricsCleanupCandidateFileEvent: close({
	eventKind: "orchestration-cleanup-candidate-file-changed"
	mutationID: "cleanup-candidate-file-changed"
	sourceID: "cleanup-candidates"
	fileKey: #MetricsFileKey
	driveIndex: int & >=0
	method: 1 | 2
	sizeBytes: int & >=0
	present: bool
	revision: int & >0
}) & ({present: true, sizeBytes: int & >0} | {present: false, sizeBytes: 0})

#MetricsWritebackQueueEntryEvent: close({
	eventKind: "orchestration-writeback-queue-entry-changed"
	mutationID: "writeback-queue-entry-changed"
	queueEntryID: int & >0
	objectID: string & !=""
	present: bool
})

#MetricsProtectedObjectEvent: close({
	eventKind: "orchestration-protected-object-changed"
	mutationID: "protected-object-changed"
	objectID: string & !=""
	present: bool
})
#MetricsInitializationWarningEvent: close({
	eventKind: "orchestration-initialization-warning-changed"
	mutationID: "initialization-warning-changed"
	objectID: string & !=""
	reason: string & !="" & =~"^[^\\x00]+$"
	_reasonLength: len(reason) <= 1024
	present: bool
})

#MetricsNamespaceObjectStateEvent: close({
	eventKind: "orchestration-namespace-object-changed"
	object: #MetricsNamespaceObjectState
})

#MetricsBackgroundWorkerStateEvent: close({
	eventKind: "background-worker-state-changed"
	id: string & !=""
	basePriority: int
	effectivePriority: int
	deferredToTail: bool
	runCount: uint64
	completedUnits: uint64
	noWorkCount: uint64
	failureCount: uint64
	consecutiveFailures: uint64
	totalDuration: int & >=0
	lastDuration: int & >=0
	lastRunAt: string
	lastError: string
	present: bool
})

#MetricsDeviceObservationValueString: close({
	value: string
	state: "unknown" | "supported" | "unsupported" | "unavailable"
	source: string
	updatedAt: string
	error: string
})
#MetricsDeviceObservationValueBool: close({
	value: bool
	state: "unknown" | "supported" | "unsupported" | "unavailable"
	source: string
	updatedAt: string
	error: string
})
#MetricsDeviceObservationValueFloat: close({
	value: number
	state: "unknown" | "supported" | "unsupported" | "unavailable"
	source: string
	updatedAt: string
	error: string
})
#MetricsDriveObservation: close({
	driveID: string & !=""
	wwn: string & !=""
	deviceStatusAvailable: bool
	deviceStatusError: string
	deviceIdentityAvailable: bool
	deviceIdentityError: string
	capacity: close({totalBytes: uint64, freeBytes: uint64, availableBytes: uint64})
	capacityAvailable: bool
	capacityError: string
	capacitySource: string
	capacityRetrievedAt: string
	mountpoint: string
	devicePath: string
	model: #MetricsDeviceObservationValueString
	mediaType: #MetricsDeviceObservationValueString
	hasSpindle: #MetricsDeviceObservationValueBool
	smartHealth: #MetricsDeviceObservationValueString
	temperatureC: #MetricsDeviceObservationValueFloat
	spinState: #MetricsDeviceObservationValueString
	powerState: #MetricsDeviceObservationValueString
	smartHealthProbeAvailable: bool
	temperatureProbeAvailable: bool
	spinStateProbeAvailable: bool
	powerStateProbeAvailable: bool
	present: bool
})
#MetricsDriveObservationEvent: close({
	eventKind: "drive-observation-changed"
	observation: #MetricsDriveObservation
})

#MetricsDriveControlReferenceEvent: close({
	eventKind: "drive-control-reference-changed"
	wwn: string & !=""
	operationalState: string & !=""
	placementAvailableBytes: uint64
	smartHealthAssessment: string
	deleteDeprecatedVersionsAllowed: bool
	preserveAbnormalDataAllowed: bool
	deleteLogicalObjectsAllowed: bool
})

#MetricsRuntimeIdentityEvent: #MetricsObjectMembershipEvent | #MetricsStripeCacheEntryEvent | #MetricsZeroStripeRangeEvent | #MetricsCacheLockEvent | #MetricsCleanupCandidateFileEvent

// Reducer application record: the previous identity membership/value is read from
// reducer-owned state and paired with one source identity fact. Delivery may be
// repeated, but each fact has one effective application.
// [MetricsIdempotency]
#MetricsDeltaBase: {
	eventID:                   string & !=""
	revision:                  int & >=1
	deliveryCount:             int & >=1
	effectiveApplicationCount: 1
	event:                     #MetricsRuntimeIdentityEvent
	mutationID:                #MetricsMutationID
	sourceID:                  string & !=""
	affectedFields: [...#MetricsField]
	before: #MetricsRuntimeValues
	after:  #MetricsRuntimeValues
	let allFields = [
		"namespaceObjectCount", "headerIndexEntries", "directoryEntryCount", "symlinkTargetBytes",
		"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount",
		"stripeCacheLockEntries", "cleanupCandidateCount",
		"cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes",
	]
	for _, field in allFields {
		if !list.Contains(affectedFields, field) {
			_unaffectedFieldStable: true & (before["\(field)"] == after["\(field)"])
		}
	}
}

#MetricsStripeCacheEntryDelta: #MetricsDeltaBase & {
	event:      #MetricsStripeCacheEntryEvent
	mutationID: event.mutationID
	sourceID:   "(\(event.objectID),\(event.stripeID))"
	affectedFields: ["stripeCacheEntries", "stripeCacheDataBytes"]
	after: {stripeCacheEntries: 1, stripeCacheDataBytes: event.sizeBytes}
}

#MetricsDeltaEvent: #MetricsStripeCacheEntryDelta

// Reducer eagerly updates the retained final aggregate on every accepted event.
// GetMetrics only reads that aggregate; it never evaluates pending deltas.
// The resulting aggregate is the prior aggregate plus each identity fact's
// (new value - retained prior value), exactly once per event.
// [MetricsDeltaApplication]
#MetricsDeltaApplication: {
	baseRevision:           int & >=0
	targetRevision:         int & >=0
	_revisionAdvances:      true & (targetRevision > baseRevision)
	sourceChangesComplete:  bool
	_sourceChangesComplete: true & (sourceChangesComplete == true)
	mutations:              #MetricsMutationCoverage
	events: [...#MetricsDeltaEvent]
	beforeAggregate: #MetricsValues
	afterAggregate:  #MetricsValues
	let eventIDs = {for _, event in events {(event.eventID): true}}
	let sourceIDs = {for _, event in events {(event.sourceID): true}}
	_uniqueEvents:            true & (len(eventIDs) == len(events))
	_oneFactPerSourceIdentity: true & (len(sourceIDs) == len(events))
	let fields = [
		"namespaceObjectCount", "headerIndexEntries", "directoryEntryCount", "symlinkTargetBytes",
		"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount",
		"stripeCacheLockEntries", "cleanupCandidateCount",
		"cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes", "protectedObjectEntries", "initializationWarnings",
	]
	for _, event in events {
		let mutation = mutations.mutations[event.mutationID]
		_eventRevisionMatches:     true & (event.revision == targetRevision)
		_eventAffectedFieldsMatch: true & (event.affectedFields == mutation.affectedFields)
		_eventKindMatchesMutation: true & (event.event.eventKind == mutation.eventKind)
		for field in fields {
			if !list.Contains(mutation.affectedFields, field) {
				_unaffectedFieldStable: true & (event.before["\(field)"] == event.after["\(field)"])
			}
		}
	}
	afterAggregate: {
		for field in fields {
			"\(field)": beforeAggregate["\(field)"] +
				list.Sum([for _, event in events {event.after["\(field)"] - event.before["\(field)"]}])
		}
		recoverableMissingFiles:   beforeAggregate.recoverableMissingFiles
		unrecoverableMissingFiles: beforeAggregate.unrecoverableMissingFiles
	}
}

// Physical-file inventory is memoized at Stripe and Object scope. Counts cover
// registered physical files across the Object's Versions and Chunks. A missing
// file is recorded only after a normal read confirms absence; only sparse missing
// FileKeys are retained, and Namespace reachability does not imply missing.
#MetricsStripeFileInventory: close({
	objectID:                    string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	stripeID:                    int & >=0
	registeredPhysicalFileCount: int & >0
	registeredPhysicalFileKeys: [...(string & !="")]
	confirmedMissingFileCount: int & >=0
	confirmedMissingFileKeys: [...(string & !="")]
	recoverableMissing:       bool
	unrecoverableMissing:     bool
	_exclusiveClassification: true & !(recoverableMissing && unrecoverableMissing)
})

#MetricsObjectFileInventory: close({
	objectID:                        string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	stripeCount:                     int & >0
	registeredPhysicalFileCount:     int & >=0
	confirmedMissingFileCount:       int & >=0
	recoverableMissingStripeCount:   int & >=0
	unrecoverableMissingStripeCount: int & >=0
	recoverableMissingFiles:         int & (0 | 1)
	unrecoverableMissingFiles:       int & (0 | 1)
})

// The Object summary is derived only from that Object's Stripe summaries.
// It is replaced when one of its Stripe contributions changes; unrelated
// Objects are not visited. An Object is unrecoverable if any Stripe is.
// [MetricsFileInventory]
#MetricsFileInventorySnapshot: close({
	// Global Metrics event-stream revision used as the next delta's base.
	sourceRevision: int & >=0
	complete:       bool
	stripes: [...#MetricsStripeFileInventory]
	_complete: true & (complete == true)
	let stripeIDs = {for _, stripe in stripes {"\(stripe.objectID)/\(stripe.stripeID)": true}}
	_uniqueStripes: true & (len(stripeIDs) == len(stripes))
	for _, stripe in stripes {
		_objectExists:                true & (stripe.objectID != "")
		_registeredCountMatchesKeys:  true & (stripe.registeredPhysicalFileCount == len(stripe.registeredPhysicalFileKeys))
		_missingCountWithinInventory: true & (stripe.confirmedMissingFileCount <= stripe.registeredPhysicalFileCount)
		_missingKeysMatchCount:       true & (stripe.confirmedMissingFileCount == len(stripe.confirmedMissingFileKeys))
		_uniqueRegisteredKeys: true & (len({for _, key in stripe.registeredPhysicalFileKeys {(key): true}}) == len(stripe.registeredPhysicalFileKeys))
		_uniqueMissingKeys: true & (len({for _, key in stripe.confirmedMissingFileKeys {(key): true}}) == len(stripe.confirmedMissingFileKeys))
		for _, key in stripe.confirmedMissingFileKeys {_missingKeyIsRegistered: true & list.Contains(stripe.registeredPhysicalFileKeys, key)}
		if stripe.confirmedMissingFileCount == 0 {
			_noMissingClassification: true & (!stripe.recoverableMissing && !stripe.unrecoverableMissing)
		}
		if stripe.confirmedMissingFileCount > 0 {
			_missingClassificationRequired: true & (stripe.recoverableMissing != stripe.unrecoverableMissing)
		}
	}
	objects: {
		for _, stripe in stripes {
			"\(stripe.objectID)": #MetricsObjectFileInventory & {
				objectID: stripe.objectID
				let objectStripes = [for _, candidate in stripes if candidate.objectID == stripe.objectID {candidate}]
				stripeCount: len(objectStripes)
				registeredPhysicalFileCount: list.Sum([for _, candidate in objectStripes {candidate.registeredPhysicalFileCount}])
				confirmedMissingFileCount: list.Sum([for _, candidate in objectStripes {candidate.confirmedMissingFileCount}])
				recoverableMissingStripeCount: len([for _, candidate in objectStripes if candidate.recoverableMissing {candidate}])
				unrecoverableMissingStripeCount: len([for _, candidate in objectStripes if candidate.unrecoverableMissing {candidate}])
				if len([for _, candidate in objectStripes if candidate.unrecoverableMissing {candidate}]) > 0 {
					recoverableMissingFiles:   0
					unrecoverableMissingFiles: 1
				}
				if len([for _, candidate in objectStripes if candidate.unrecoverableMissing {candidate}]) == 0 && len([for _, candidate in objectStripes if candidate.recoverableMissing {candidate}]) > 0 {
					recoverableMissingFiles:   1
					unrecoverableMissingFiles: 0
				}
				if len([for _, candidate in objectStripes if candidate.recoverableMissing || candidate.unrecoverableMissing {candidate}]) == 0 {
					recoverableMissingFiles:   0
					unrecoverableMissingFiles: 0
				}
			}
		}
	}
})

#MetricsInventoryField:              "registeredPhysicalFileCount" | "registeredPhysicalFileKeys" | "confirmedMissingFileKeys" | "confirmedMissingFileCount" | "recoverability" | "recoverableMissingFiles" | "unrecoverableMissingFiles" | "backgroundWorkerStates" | "driveObservations" | "driveControlReferences" | "namespaceObjectDetails"
#MetricsInventoryMutationID:         "physical-file-created" | "physical-file-removed-present" | "physical-file-removed-missing" | "physical-file-read-failed" | "physical-file-restored" | "namespace-unlinked"
#MetricsPhysicalInventoryMutationID: "physical-file-created" | "physical-file-removed-present" | "physical-file-removed-missing" | "physical-file-read-failed" | "physical-file-restored"

#MetricsInventoryMutation: close({
	eventKind:      #MetricsInventoryMutationID
	detectionPoint: string & !=""
	eventSource:    string & !=""
	payloadKind:    "PhysicalFileKey" | "NamespaceObjectID"
	updateOwner:    "Metrics.EventReducer"
	affectedFields: [...#MetricsInventoryField]
	updatedFields: [...#MetricsInventoryField]
	for _, field in affectedFields {_affectedIsUpdated: true & list.Contains(updatedFields, field)}
	for _, field in updatedFields {_updatedIsAffected: true & list.Contains(affectedFields, field)}
})

#MetricsFileKey: close({
	objectID:      string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	stripeVersion: int & >=0
	layoutID:      string & =~"^[A-Z][1-9][DP][1-9]$"
	stripeID:      int & >=0
})

#MetricsInventoryEvent: close({
	eventKind:            #MetricsPhysicalInventoryMutationID
	mutationID:           #MetricsPhysicalInventoryMutationID
	fileKey:              #MetricsFileKey
	_kindMatchesMutation: true & (eventKind == mutationID)
})

#MetricsNamespaceUnlinkedEvent: close({
	eventKind:  "namespace-unlinked"
	mutationID: "namespace-unlinked"
	objectID:   string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
})

// [MetricsInventoryMutationCoverage]
#MetricsInventoryMutationCoverage: close({
	mutations: close({
		"physical-file-created": #MetricsInventoryMutation & {
			eventKind:      "physical-file-created"
			detectionPoint: "Distribution commits a new physical file"
			eventSource:    "Distribution.writeStripeLocked"
			payloadKind:    "PhysicalFileKey"
			affectedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "registeredPhysicalFileCount", "registeredPhysicalFileKeys"]
			updatedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "registeredPhysicalFileCount", "registeredPhysicalFileKeys"]
		}
		"physical-file-removed-present": #MetricsInventoryMutation & {
			eventKind:      "physical-file-removed-present"
			detectionPoint: "Distribution commits deletion of a registered file not marked missing"
			eventSource:    "Distribution.deletePhysicalLocation; Distribution.CleanupPhysicalVersion; Distribution.writeStripeLocked"
			payloadKind:    "PhysicalFileKey"
			affectedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "registeredPhysicalFileCount", "registeredPhysicalFileKeys"]
			updatedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "registeredPhysicalFileCount", "registeredPhysicalFileKeys"]
		}
		"physical-file-removed-missing": #MetricsInventoryMutation & {
			eventKind:      "physical-file-removed-missing"
			detectionPoint: "Distribution commits deletion of a file already marked missing"
			eventSource:    "Distribution.deletePhysicalLocation; Distribution.CleanupPhysicalVersion; Distribution.writeStripeLocked"
			payloadKind:    "PhysicalFileKey"
			affectedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "registeredPhysicalFileCount", "registeredPhysicalFileKeys", "confirmedMissingFileKeys", "confirmedMissingFileCount"]
			updatedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "registeredPhysicalFileCount", "registeredPhysicalFileKeys", "confirmedMissingFileKeys", "confirmedMissingFileCount"]
		}
		"physical-file-read-failed": #MetricsInventoryMutation & {
			eventKind:      "physical-file-read-failed"
			detectionPoint: "Normal read path confirms a physical file is missing"
			eventSource:    "Distribution.ReadStripe (os.ErrNotExist only)"
			payloadKind:    "PhysicalFileKey"
			affectedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "confirmedMissingFileKeys", "confirmedMissingFileCount", "recoverability"]
			updatedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "confirmedMissingFileKeys", "confirmedMissingFileCount", "recoverability"]
		}
		"physical-file-restored": #MetricsInventoryMutation & {
			eventKind:      "physical-file-restored"
			detectionPoint: "Distribution commits repair or replacement of a previously missing physical file"
			eventSource:    "Distribution.repairStripe"
			payloadKind:    "PhysicalFileKey"
			affectedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "confirmedMissingFileKeys", "confirmedMissingFileCount", "recoverability"]
			updatedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles", "confirmedMissingFileKeys", "confirmedMissingFileCount", "recoverability"]
		}
		"namespace-unlinked": #MetricsInventoryMutation & {
			eventKind:      "namespace-unlinked"
			detectionPoint: "Namespace removes reachability; physical inventory is unchanged until physical deletion commits"
			eventSource:    "Orchestration.Unlink"
			payloadKind:    "NamespaceObjectID"
			affectedFields: []
			updatedFields: []
		}
	})
})

// One Stripe contribution is replaced atomically. The reducer recomputes
// only the containing Object summary and the global logical-missing counters.
// [MetricsStripeDelta]
#MetricsStripeInventoryDelta: close({
	eventID:                           string & !=""
	baseRevision:                      int & >=0
	targetRevision:                    int & >baseRevision
	mutationID:                        #MetricsPhysicalInventoryMutationID
	fileKey:                           #MetricsFileKey
	versionUpdateScope:                "TargetVersionOnly"
	stripeSummaryUpdate:               "CachedCounterDelta"
	objectSummaryUpdate:               "CachedCounterDelta"
	globalAggregateUpdate:             "CachedCounterDelta"
	updateComplexity:                  "O(1)"
	before:                            #MetricsStripeFileInventory
	after:                             #MetricsStripeFileInventory
	effectiveApplicationCount:         1
	_sameStripe:                       true & (before.objectID == after.objectID && before.stripeID == after.stripeID)
	_fileKeyMatchesStripe:             true & (fileKey.objectID == before.objectID && fileKey.stripeID == before.stripeID)
	_beforeRegisteredCountMatchesKeys: true & (before.registeredPhysicalFileCount == len(before.registeredPhysicalFileKeys))
	_afterRegisteredCountMatchesKeys:  true & (after.registeredPhysicalFileCount == len(after.registeredPhysicalFileKeys))
	_beforeCountMatchesKeys:           true & (before.confirmedMissingFileCount == len(before.confirmedMissingFileKeys))
	_afterCountMatchesKeys:            true & (after.confirmedMissingFileCount == len(after.confirmedMissingFileKeys))
	for _, key in before.confirmedMissingFileKeys {_beforeMissingKeyRegistered: true & list.Contains(before.registeredPhysicalFileKeys, key)}
	for _, key in after.confirmedMissingFileKeys {_afterMissingKeyRegistered: true & list.Contains(after.registeredPhysicalFileKeys, key)}
	_beforeMissingWithinInventory: true & (before.confirmedMissingFileCount <= before.registeredPhysicalFileCount)
	_afterMissingWithinInventory:  true & (after.confirmedMissingFileCount <= after.registeredPhysicalFileCount)
})

// Global inventory counters are part of the retained Metrics aggregate.
// Missing-file classification counts Objects; confirmedMissingFileCount counts
// physical files. They are deliberately different units.
// stripeCount counts active Stripes; objectCount counts Objects with at least
// one registered physical Stripe. Missing-file classification counts Objects,
// while confirmedMissingFileCount counts physical files.
#MetricsInventoryAggregate: close({
	complete:                    bool & true
	revision:                    int & >=0
	stripeCount:                 int & >=0
	objectCount:                 int & >=0
	registeredPhysicalFileCount: int & >=0
	confirmedMissingFileCount:   int & >=0
	recoverableMissingFiles:     int & >=0
	unrecoverableMissingFiles:   int & >=0
})

#MetricsUnifiedAggregate: close({
	runtimeValues:                              #MetricsValues
	inventory:                                  #MetricsInventoryAggregate
	_missingClassificationMatchesRuntime:       true & (runtimeValues.recoverableMissingFiles == inventory.recoverableMissingFiles)
	_unrecoverableClassificationMatchesRuntime: true & (runtimeValues.unrecoverableMissingFiles == inventory.unrecoverableMissingFiles)
})

// Operation and read-error telemetry are retained source facts for the Management Inspect projection.
// They use increment/sample events rather than source-contribution replacement.
#MetricsOperationName: "Create" | "Mkdir" | "Symlink" | "Link" | "Unlink" | "Rmdir" | "Rename" |
	"Lookup" | "GetAttr" | "ReadDir" | "Open" | "Release" | "Read" | "Write" |
	"Truncate" | "SetAttr" | "ReadLink" | "Flush" | "Fsync" | "StatFs" | "Cleanup" |
	"InspectNamespace" | "StartCleanupWorker" | "StopCleanupWorker" |
	"SetCleanupPermissionStore" | "WritebackNext" | "EvictCleanStripeCache"

#MetricsOperationEvent: close({
	eventKind:     "operation-completed"
	operationName: #MetricsOperationName
	durationNanos: int & >=0
	success:       bool
	errorType:     string
	if success {
		errorType: ""
	}
	if !success {
		errorType: string & !=""
	}
})

#MetricsReadErrorEvent: close({
	eventKind: "read-error-observed"
	objectID:  string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	errorType: string & !="" & !="context_canceled" & !="deadline_exceeded"
})

#MetricsRecentOperationState: close({
	processedCount:     int & >=0
	successCount:       int & >=0
	failureCount:       int & >=0
	totalDurationNanos: int & >=0
	maxDurationNanos:   int & >=0
	errorTypes: {[string]: int & >=0}
	_windowBounded: true & (processedCount <= 1000)
	_outcomesMatch: true & (processedCount == successCount+failureCount)
	_errorTypesMatch: true & (list.Sum([for _, count in errorTypes {count}]) == failureCount)
})

#MetricsOperationState: close({
	successCount:                  int & >=0
	failureCount:                  int & >=0
	totalDurationNanos:            int & >=0
	recent:                        #MetricsRecentOperationState
	_recentSuccessWithinLifetime:  true & (recent.successCount <= successCount)
	_recentFailureWithinLifetime:  true & (recent.failureCount <= failureCount)
	_recentDurationWithinLifetime: true & (recent.totalDurationNanos <= totalDurationNanos)
})

// One completed operation increments exactly one lifetime outcome and adds
// its duration. The recent window grows until full, then remains bounded at
// 1,000 samples while allowing the oldest sample to leave the window.
#MetricsOperationTransition: {
	event:  #MetricsOperationEvent
	before: #MetricsOperationState
	after:  #MetricsOperationState
	if event.success {
		_successCountIncrements: true & (after.successCount == before.successCount+1)
		_failureCountStable:     true & (after.failureCount == before.failureCount)
	}
	if !event.success {
		_successCountStable:     true & (after.successCount == before.successCount)
		_failureCountIncrements: true & (after.failureCount == before.failureCount+1)
	}
	_totalDurationIncrements: true & (after.totalDurationNanos == before.totalDurationNanos+event.durationNanos)
	if before.recent.processedCount < 1000 {
		_recentWindowGrows: true & (after.recent.processedCount == before.recent.processedCount+1)
		if event.success {
			_recentSuccessIncrements: true & (after.recent.successCount == before.recent.successCount+1)
			_recentFailureStable:     true & (after.recent.failureCount == before.recent.failureCount)
		}
		if !event.success {
			_recentSuccessStable:     true & (after.recent.successCount == before.recent.successCount)
			_recentFailureIncrements: true & (after.recent.failureCount == before.recent.failureCount+1)
			let previousErrorCounts = [for errorType, count in before.recent.errorTypes if errorType == event.errorType {count}]
			if len(previousErrorCounts) == 1 {
				_recentErrorTypeIncrements: true & (after.recent.errorTypes[event.errorType] == previousErrorCounts[0]+1)
			}
			if len(previousErrorCounts) == 0 {
				_recentErrorTypeStartsAtOne: true & (after.recent.errorTypes[event.errorType] == 1)
			}
		}
		_recentDurationIncrements: true & (after.recent.totalDurationNanos == before.recent.totalDurationNanos+event.durationNanos)
	}
	if before.recent.processedCount == 1000 {
		_recentWindowRemainsFull: true & (after.recent.processedCount == 1000)
		_recentSuccessBounded:    true & (after.recent.successCount <= before.recent.successCount+1 && after.recent.successCount+1 >= before.recent.successCount)
		_recentFailureBounded:    true & (after.recent.failureCount <= before.recent.failureCount+1 && after.recent.failureCount+1 >= before.recent.failureCount)
		_recentDurationBounded:   true & (after.recent.totalDurationNanos <= before.recent.totalDurationNanos+event.durationNanos)
	}
}

#MetricsObjectReadErrorState: close({
	objectID:        string & =~"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
	occurrenceCount: int & >=0
})

#MetricsRecentReadErrorState: close({
	occurrenceCount:   int & >=0
	uniqueObjectCount: int & >=0
	errorTypes: {[string]: int & >=0}
	_windowBounded:      true & (occurrenceCount <= 1000)
	_uniqueWithinWindow: true & (uniqueObjectCount <= occurrenceCount)
	_errorTypesMatch: true & (list.Sum([for _, count in errorTypes {count}]) == occurrenceCount)
})

#MetricsReadErrorState: close({
	occurrenceCount:   int & >=0
	uniqueObjectCount: int & >=0
	byObject: [...#MetricsObjectReadErrorState]
	recent:                    #MetricsRecentReadErrorState
	_uniqueObjectCountMatches: true & (uniqueObjectCount == len(byObject))
	_objectIDsUnique: true & (len({for _, item in byObject {(item.objectID): true}}) == len(byObject))
	_recentWithinLifetime:       true & (recent.occurrenceCount <= occurrenceCount)
	_recentUniqueWithinLifetime: true & (recent.uniqueObjectCount <= uniqueObjectCount)
	_byObjectCountsWithinLifetime: true & (list.Sum([for _, item in byObject {item.occurrenceCount}]) == occurrenceCount)
})

// A read-error event increments one Object's lifetime occurrence count. The
// unique-object total changes only when this ObjectID has not been observed.
#MetricsReadErrorTransition: {
	event:                      #MetricsReadErrorEvent
	before:                     #MetricsReadErrorState
	after:                      #MetricsReadErrorState
	_totalOccurrenceIncrements: true & (after.occurrenceCount == before.occurrenceCount+1)
	if before.occurrenceCount >= 0 {
		let beforeObjectIDs = [for _, item in before.byObject {item.objectID}]
		let afterMatches = [for _, item in after.byObject if item.objectID == event.objectID {item}]
		_afterObjectExistsOnce: true & (len(afterMatches) == 1)
		if list.Contains(beforeObjectIDs, event.objectID) {
			_uniqueObjectCountStable: true & (after.uniqueObjectCount == before.uniqueObjectCount)
			let beforeMatches = [for _, item in before.byObject if item.objectID == event.objectID {item}]
			_objectOccurrenceIncrements: true & (afterMatches[0].occurrenceCount == beforeMatches[0].occurrenceCount+1)
		}
		if !list.Contains(beforeObjectIDs, event.objectID) {
			_uniqueObjectCountIncrements:    true & (after.uniqueObjectCount == before.uniqueObjectCount+1)
			_newObjectOccurrenceStartsAtOne: true & (afterMatches[0].occurrenceCount == 1)
		}
		for _, item in before.byObject {
			if item.objectID != event.objectID {
				let unchangedMatches = [for _, candidate in after.byObject if candidate.objectID == item.objectID {candidate}]
				_otherObjectOccurrencesStable: true & (len(unchangedMatches) == 1 && unchangedMatches[0].occurrenceCount == item.occurrenceCount)
			}
		}
		if before.recent.occurrenceCount < 1000 {
			_recentWindowGrows: true & (after.recent.occurrenceCount == before.recent.occurrenceCount+1)
			let previousErrorCounts = [for errorType, count in before.recent.errorTypes if errorType == event.errorType {count}]
			if len(previousErrorCounts) == 1 {
				_recentErrorTypeIncrements: true & (after.recent.errorTypes[event.errorType] == previousErrorCounts[0]+1)
			}
			if len(previousErrorCounts) == 0 {
				_recentErrorTypeStartsAtOne: true & (after.recent.errorTypes[event.errorType] == 1)
			}
		}
		if before.recent.occurrenceCount == 1000 {
			_recentWindowRemainsFull: true & (after.recent.occurrenceCount == 1000)
		}
	}
}

#MetricsQueuedEvent: #MetricsRuntimeIdentityEvent | #MetricsNamespaceObjectStateEvent | #MetricsBackgroundWorkerStateEvent | #MetricsDriveObservationEvent | #MetricsDriveControlReferenceEvent | #MetricsDeletionQueueEntryEvent | #MetricsWritebackQueueEntryEvent | #MetricsProtectedObjectEvent | #MetricsInitializationWarningEvent | #MetricsInventoryEvent | #MetricsNamespaceUnlinkedEvent | #MetricsOperationEvent | #MetricsReadErrorEvent

// This is the queue/reducer envelope in pkg/metrics/inventory.go.
#MetricsQueuedEventEnvelope: close({
	id:                    string & !=""
	baseRevision:          int & >=0
	targetRevision:        int & >baseRevision
	event:                 #MetricsQueuedEvent
	_revisionAdvancesOnce: true & (targetRevision == baseRevision+1)
})

// Reducer-owned Orchestration source projection consumed by Management Inspect.
// The public command-oriented GetMetrics API is defined by MetricsQuery.
#MetricsGetMetricsResponse: close({
	cleanupCandidates: [...#MetricsCleanupCandidate]
	runtimeMemory: #MetricsValues
	operations: {[#MetricsOperationName]: #MetricsOperationState}
	readErrors:                          #MetricsReadErrorState
	recoverableMissingFileCount:         int & >=0
	unrecoverableMissingFileCount:       int & >=0
	_missingClassificationMatches:       true & (recoverableMissingFileCount == runtimeMemory.recoverableMissingFiles)
	_unrecoverableClassificationMatches: true & (unrecoverableMissingFileCount == runtimeMemory.unrecoverableMissingFiles)
})

// Complete Orchestration source state. Aggregate gauges are retained and
// read directly; diagnostic maps/lists are copied proportional to returned size.
#MetricsGetMetricsState: close({
	runtimeValues: #MetricsValues
	inventory:     #MetricsInventoryAggregate
	cleanupCandidates: [...#MetricsCleanupCandidate]
	operations: {[#MetricsOperationName]: #MetricsOperationState}
	readErrors:                                 #MetricsReadErrorState
	recoverableMissingFileCount:                int & >=0
	unrecoverableMissingFileCount:              int & >=0
	_missingFileCountMatchesRuntime:            true & (recoverableMissingFileCount == runtimeValues.recoverableMissingFiles && unrecoverableMissingFileCount == runtimeValues.unrecoverableMissingFiles)
	_missingClassificationMatchesRuntime:       true & (runtimeValues.recoverableMissingFiles == inventory.recoverableMissingFiles)
	_unrecoverableClassificationMatchesRuntime: true & (runtimeValues.unrecoverableMissingFiles == inventory.unrecoverableMissingFiles)
})

// Global physical inventory counters are derived from the complete Stripe
// snapshot; Missing classification counts Objects, not physical files.
#MetricsInventoryAggregateFromSnapshot: close({
	snapshot: #MetricsFileInventorySnapshot
	aggregate: #MetricsInventoryAggregate & {
		complete:    snapshot.complete
		revision:    snapshot.sourceRevision
		stripeCount: len(snapshot.stripes)
		objectCount: len(snapshot.objects)
		registeredPhysicalFileCount: list.Sum([for _, stripe in snapshot.stripes {stripe.registeredPhysicalFileCount}])
		confirmedMissingFileCount: list.Sum([for _, stripe in snapshot.stripes {stripe.confirmedMissingFileCount}])
		recoverableMissingFiles: list.Sum([for _, object in snapshot.objects {object.recoverableMissingFiles}])
		unrecoverableMissingFiles: list.Sum([for _, object in snapshot.objects {object.unrecoverableMissingFiles}])
	}
})

// Runtime source contributions and physical inventory become visible from the
// same complete source revision; neither half may be published independently.
#MetricsUnifiedInitialState: close({
	runtime:                                 #MetricsInitialState
	inventory:                               #MetricsFileInventorySnapshot
	inventoryAggregate:                      #MetricsInventoryAggregate
	sourceRevision:                          int & >=0
	appliedRevision:                         int & >=0
	_complete:                               true & (runtime.sourceSnapshotComplete && inventory.complete && inventoryAggregate.complete)
	_sameSourceRevision:                     true & (runtime.sourceRevision == sourceRevision && inventory.sourceRevision == sourceRevision && inventoryAggregate.revision == sourceRevision && runtime.inventoryAggregate.revision == sourceRevision)
	_sameAppliedRevision:                    true & (runtime.appliedRevision == appliedRevision && appliedRevision == sourceRevision)
	_runtimeInventoryCompleteMatches:        true & (runtime.inventoryAggregate.complete == inventoryAggregate.complete)
	_runtimeInventoryRevisionMatches:        true & (runtime.inventoryAggregate.revision == inventoryAggregate.revision)
	_runtimeInventoryStripeCountMatches:     true & (runtime.inventoryAggregate.stripeCount == inventoryAggregate.stripeCount)
	_runtimeInventoryObjectCountMatches:     true & (runtime.inventoryAggregate.objectCount == inventoryAggregate.objectCount)
	_runtimeInventoryRegisteredCountMatches: true & (runtime.inventoryAggregate.registeredPhysicalFileCount == inventoryAggregate.registeredPhysicalFileCount)
	_runtimeInventoryMissingCountMatches:    true & (runtime.inventoryAggregate.confirmedMissingFileCount == inventoryAggregate.confirmedMissingFileCount)
	_runtimeInventoryRecoverableMatches:     true & (runtime.inventoryAggregate.recoverableMissingFiles == inventoryAggregate.recoverableMissingFiles)
	_runtimeInventoryUnrecoverableMatches:   true & (runtime.inventoryAggregate.unrecoverableMissingFiles == inventoryAggregate.unrecoverableMissingFiles)
	_missingClassificationMatches:           true & (runtime.aggregate.recoverableMissingFiles == inventoryAggregate.recoverableMissingFiles && runtime.aggregate.unrecoverableMissingFiles == inventoryAggregate.unrecoverableMissingFiles)
	_inventoryAggregateMatchesSnapshot: #MetricsInventoryAggregateFromSnapshot & {
		snapshot:  inventory
		aggregate: inventoryAggregate
	}
})

#MetricsEventContract: close({
	scope:                       "Management.GetMetricsCommandSnapshots"
	initialStateRevision:        "OneCompleteSourceRevisionAcrossRuntimeAndInventory"
	missingClassificationOwner:  "PhysicalInventoryEvents"
	missingContributionSourceID: "Metrics.InventoryAggregate"
	runtimeMutationCount:        len(#MetricsMutationCoverage.mutations)
	inventoryMutationCount:      len(#MetricsInventoryMutationCoverage.mutations)
	queuedEventKinds: ["orchestration-object-membership-changed", "orchestration-stripe-cache-entry-changed", "orchestration-stripe-cache-lock-changed", "orchestration-zero-stripe-range-changed", "orchestration-cleanup-candidate-file-changed", "orchestration-deletion-queue-entry-changed", "orchestration-writeback-queue-entry-changed", "orchestration-protected-object-changed", "orchestration-initialization-warning-changed", "orchestration-namespace-object-changed", "background-worker-state-changed", "drive-observation-changed", "drive-control-reference-changed", "distribution-object-index-changed", "physical-file-created", "physical-file-removed-present", "physical-file-removed-missing", "physical-file-read-failed", "physical-file-restored", "namespace-unlinked", "operation-completed", "read-error-observed"]
	runtimeEventPayload:         "TypedSourceIdentityMembershipFacts"
	cleanupCandidatePayload:     "FileKeyIdentityMembershipWithRevision"
	inventoryEventPayload:       "PhysicalFileKey"
	namespaceUnlinkedPayload:    "ObjectID"
	operationEventPayload:       "OutcomeAndDuration"
	operationEventSource:        "Orchestration.recordOperation and recordOperationWithMetadata"
	operationNames:              "DefinedByMetricsOperationName"
	readErrorEventPayload:       "ObjectIDAndErrorType"
	readErrorEventSource:        "Orchestration.recordReadError"
	eventEnvelope:               "ID+BaseRevision+TargetRevision+Event"
	eventIDOwner:                "Metrics.EventQueue"
	revisionOwner:               "Metrics.EventReducer"
	queueOrder:                  "FIFO"
	consumerCount:               1
	operationWindowCapacity:     1000
	readErrorWindowCapacity:     1000
	readErrorCancellationPolicy: "IgnoreCanceledAndDeadlineExceeded"
	operationCancellationPolicy: "CountCompletedOperation"
	diagnosticOrdering:          "ReadErrors.ByObjectObjectIDAscending"
	publishCompletion:           "AcceptedIntoQueue"
	aggregateUpdate:             "EagerDelta"
	referenceStateEvents:        "DeviceObservation+CapacityAggregate+LogicalCapacityProjection+DriveControlReference+BackgroundWorker+NamespaceObjectFacts"
	referenceStateOwner:         "Metrics.EventReducer"
	controlAuthority:            "SourceLayer"
	aggregateReadComplexity:     "O(1)"
	diagnosticCopyComplexity:    "O(ReturnedDiagnosticSize)"
	getMetricsTriggersTraversal: bool & false
})
