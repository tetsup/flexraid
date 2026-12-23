package spec

import "list"

// Metrics values are non-negative contributions owned by one state source.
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
	"recoverableMissingFiles" | "unrecoverableMissingFiles"

#MetricsContribution: close({
	sourceID: string & !=""
	values:   #MetricsValues
})

// Aggregate values must equal the sum of all source contributions.
// [MetricsEagerAggregateRead]
#MetricsEagerAggregateRead: close({
	updateMode:                  "EagerDelta"
	readMode:                    "ReadLockedAggregate"
	getMetricsComplexity:        "O(1)"
	getMetricsPerformsTraversal: bool & false
	getMetricsPerformsRebuild:   bool & false
	lazyEvaluation:              bool & false
	initializationMayTraverse:   bool & true
})

// [MetricsAggregateIntegrity]
#MetricsAggregate: {
	contributions: [...#MetricsContribution]
	aggregate: #MetricsValues
	let fields = [
		"namespaceObjectCount", "headerIndexEntries", "directoryEntryCount", "symlinkTargetBytes",
		"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount",
		"stripeCacheLockEntries", "deletionQueueEntries", "cleanupCandidateCount",
		"cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes",
		"writebackQueueEntries", "protectedObjectEntries", "initializationWarnings",
		"recoverableMissingFiles", "unrecoverableMissingFiles",
	]
	aggregate: {
		for field in fields {
			"\(field)": list.Sum([for _, item in contributions {item.values["\(field)"]}])
		}
	}
	let sourceIDs = {for _, item in contributions {(item.sourceID): true}}
	_uniqueContributionSources: true & (len(sourceIDs) == len(contributions))
}

// Startup must build a complete snapshot from one source revision before it
// becomes observable. GetMetrics reads the retained aggregate, not a rebuild.
// [MetricsInitialState]
#MetricsInitialState: close({
	sourceSnapshotComplete: bool
	sourceRevision:         int & >=0
	appliedRevision:        int & >=0
	contributions: [...#MetricsContribution]
	aggregate:     #MetricsValues
	_complete:     true & (sourceSnapshotComplete == true)
	_sameRevision: true & (appliedRevision == sourceRevision)
	let fields = [
		"namespaceObjectCount", "headerIndexEntries", "directoryEntryCount", "symlinkTargetBytes",
		"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount",
		"stripeCacheLockEntries", "deletionQueueEntries", "cleanupCandidateCount",
		"cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes",
		"writebackQueueEntries", "protectedObjectEntries", "initializationWarnings",
		"recoverableMissingFiles", "unrecoverableMissingFiles",
	]
	for field in fields {
		aggregate: {
			"\(field)": list.Sum([for _, item in contributions {item.values["\(field)"]}])
		}
	}
	let sourceIDs = {for _, item in contributions {(item.sourceID): true}}
	_uniqueContributionSources: true & (len(sourceIDs) == len(contributions))
})

// Each declared mutation must identify where it is detected and which metric
// fields it updates. The inventory itself must be maintained with the design.
#MetricsMutation: close({
	detectionPoint: string & !=""
	updateOwner:    string & !=""
	affectedFields: [...#MetricsField]
	updatedFields: [...#MetricsField]
	let affected = {for _, field in affectedFields {(field): true}}
	let updated = {for _, field in updatedFields {(field): true}}
	for _, field in affectedFields {_affectedIsUpdated: true & list.Contains(updatedFields, field)}
	for _, field in updatedFields {_updatedIsAffected: true & list.Contains(affectedFields, field)}
	_uniqueAffected: true & (len(affected) == len(affectedFields))
	_uniqueUpdated:  true & (len(updated) == len(updatedFields))
})

// [MetricsMutationCoverage]
#MetricsMutationCoverage: close({
	mutations: close({
		"namespace-object-created-removed": #MetricsMutation & {detectionPoint: "putObject/deleteObject and putHeader/deleteHeader", updateOwner: "metricsCollector", affectedFields: ["namespaceObjectCount", "headerIndexEntries"], updatedFields: ["namespaceObjectCount", "headerIndexEntries"]}
		"directory-entry-added-removed": #MetricsMutation & {detectionPoint: "Namespace children publication/removal", updateOwner: "metricsCollector", affectedFields: ["directoryEntryCount"], updatedFields: ["directoryEntryCount"]}
		"symlink-target-changed": #MetricsMutation & {detectionPoint: "Symlink publish/removal", updateOwner: "metricsCollector", affectedFields: ["symlinkTargetBytes"], updatedFields: ["symlinkTargetBytes"]}
		"stripe-cache-entry-changed": #MetricsMutation & {detectionPoint: "updateFileRuntimeMetrics after cache mutation", updateOwner: "metricsCollector", affectedFields: ["stripeCacheEntries", "stripeCacheDataBytes"], updatedFields: ["stripeCacheEntries", "stripeCacheDataBytes"]}
		"zero-range-changed": #MetricsMutation & {detectionPoint: "updateFileRuntimeMetrics after zero-range mutation", updateOwner: "metricsCollector", affectedFields: ["zeroStripeRangeCount"], updatedFields: ["zeroStripeRangeCount"]}
		"cache-lock-changed": #MetricsMutation & {detectionPoint: "updateFileRuntimeMetrics after stripe-lock-set mutation", updateOwner: "metricsCollector", affectedFields: ["stripeCacheLockEntries"], updatedFields: ["stripeCacheLockEntries"]}
		"deletion-queue-changed": #MetricsMutation & {detectionPoint: "enqueueDeletion/removeDeletion", updateOwner: "metricsCollector", affectedFields: ["deletionQueueEntries"], updatedFields: ["deletionQueueEntries"]}
		"cleanup-candidate-changed": #MetricsMutation & {detectionPoint: "rebuildCleanupCandidateQueue/removeCleanupCandidates", updateOwner: "metricsCollector", affectedFields: ["cleanupCandidateCount", "cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes"], updatedFields: ["cleanupCandidateCount", "cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes"]}
		"writeback-queue-changed": #MetricsMutation & {detectionPoint: "enqueueDirtyWritebackLocked/dequeueWriteback/requeueWriteback", updateOwner: "metricsCollector", affectedFields: ["writebackQueueEntries"], updatedFields: ["writebackQueueEntries"]}
		"protected-object-changed": #MetricsMutation & {detectionPoint: "addProtected", updateOwner: "metricsCollector", affectedFields: ["protectedObjectEntries"], updatedFields: ["protectedObjectEntries"]}
		"initialization-warning-changed": #MetricsMutation & {detectionPoint: "addInitializationWarning", updateOwner: "metricsCollector", affectedFields: ["initializationWarnings"], updatedFields: ["initializationWarnings"]}
		"distribution-state-changed": #MetricsMutation & {detectionPoint: "startup snapshot and confirmed Distribution read failures; clear only after committed repair or replacement", updateOwner: "metricsCollector", affectedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles"], updatedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles"]}
	})
})

// A detected event replaces one source's old contribution with its new one.
// Delivery may be repeated, but the event has one effective application.
// [MetricsIdempotency]
#MetricsDeltaEvent: close({
	eventID:                   string & !=""
	revision:                  int & >=0
	mutationID:                string & !=""
	sourceID:                  string & !=""
	deliveryCount:             int & >=1
	effectiveApplicationCount: 1
	before:                    #MetricsValues
	after:                     #MetricsValues
})

// Reducer eagerly updates the retained final aggregate on every accepted event.
// GetMetrics only reads that aggregate; it never evaluates pending deltas.
// The resulting aggregate is the prior aggregate plus each source's
// (new contribution - old contribution), exactly once per event.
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
	_oneReplacementPerSource: true & (len(sourceIDs) == len(events))
	let fields = [
		"namespaceObjectCount", "headerIndexEntries", "directoryEntryCount", "symlinkTargetBytes",
		"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount",
		"stripeCacheLockEntries", "deletionQueueEntries", "cleanupCandidateCount",
		"cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes",
		"writebackQueueEntries", "protectedObjectEntries", "initializationWarnings",
		"recoverableMissingFiles", "unrecoverableMissingFiles",
	]
	for _, event in events {
		let mutation = mutations.mutations[event.mutationID]
		_eventRevisionMatches: true & (event.revision == targetRevision)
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
	}
}

// Physical-file inventory is memoized at Stripe and Object scope. Counts cover
// registered physical files across the Object's Versions and Chunks. A missing
// file is recorded only after a normal read confirms absence; only sparse missing
// FileKeys are retained, and Namespace reachability does not imply missing.
#MetricsStripeFileInventory: close({
	objectID:                    string & !=""
	stripeID:                    string & !=""
	registeredPhysicalFileCount: int & >=0
	registeredPhysicalFileKeys: [...(string & !="")]
	confirmedMissingFileCount: int & >=0
	confirmedMissingFileKeys: [...(string & !="")]
	recoverableMissing:       bool
	unrecoverableMissing:     bool
	_exclusiveClassification: true & !(recoverableMissing && unrecoverableMissing)
})

#MetricsObjectFileInventory: close({
	objectID:                        string & !=""
	stripeCount:                     int & >=0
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

#MetricsInventoryField:      "registeredPhysicalFileCount" | "registeredPhysicalFileKeys" | "confirmedMissingFileKeys" | "confirmedMissingFileCount" | "recoverability"
#MetricsInventoryMutationID: "physical-file-created" | "physical-file-removed-present" | "physical-file-removed-missing" | "physical-file-read-failed" | "physical-file-restored" | "namespace-unlinked"
#MetricsInventoryMutation: close({
	detectionPoint: string & !=""
	affectedFields: [...#MetricsInventoryField]
	updatedFields: [...#MetricsInventoryField]
	for _, field in affectedFields {_affectedIsUpdated: true & list.Contains(updatedFields, field)}
	for _, field in updatedFields {_updatedIsAffected: true & list.Contains(affectedFields, field)}
})

// [MetricsInventoryMutationCoverage]
#MetricsInventoryMutationCoverage: close({
	mutations: close({
		"physical-file-created": #MetricsInventoryMutation & {
			detectionPoint: "Distribution commits a new physical file"
			affectedFields: ["registeredPhysicalFileCount", "registeredPhysicalFileKeys"]
			updatedFields: ["registeredPhysicalFileCount", "registeredPhysicalFileKeys"]
		}
		"physical-file-removed-present": #MetricsInventoryMutation & {
			detectionPoint: "Distribution commits deletion of a registered file not marked missing"
			affectedFields: ["registeredPhysicalFileCount", "registeredPhysicalFileKeys"]
			updatedFields: ["registeredPhysicalFileCount", "registeredPhysicalFileKeys"]
		}
		"physical-file-removed-missing": #MetricsInventoryMutation & {
			detectionPoint: "Distribution commits deletion of a file already marked missing"
			affectedFields: ["registeredPhysicalFileCount", "registeredPhysicalFileKeys", "confirmedMissingFileKeys", "confirmedMissingFileCount"]
			updatedFields: ["registeredPhysicalFileCount", "registeredPhysicalFileKeys", "confirmedMissingFileKeys", "confirmedMissingFileCount"]
		}
		"physical-file-read-failed": #MetricsInventoryMutation & {
			detectionPoint: "Normal read path confirms a physical file is missing"
			affectedFields: ["confirmedMissingFileKeys", "confirmedMissingFileCount", "recoverability"]
			updatedFields: ["confirmedMissingFileKeys", "confirmedMissingFileCount", "recoverability"]
		}
		"physical-file-restored": #MetricsInventoryMutation & {
			detectionPoint: "Distribution commits repair or replacement of a previously missing physical file"
			affectedFields: ["confirmedMissingFileKeys", "confirmedMissingFileCount", "recoverability"]
			updatedFields: ["confirmedMissingFileKeys", "confirmedMissingFileCount", "recoverability"]
		}
		"namespace-unlinked": #MetricsInventoryMutation & {
			detectionPoint: "Namespace removes reachability; physical inventory is unchanged until physical deletion commits"
			affectedFields: []
			updatedFields: []
		}
	})
})

// One Stripe contribution is replaced atomically. The collector recomputes
// only the containing Object summary and the global logical-missing counters.
// [MetricsStripeDelta]
#MetricsStripeInventoryDelta: close({
	eventID:                           string & !=""
	baseRevision:                      int & >=0
	targetRevision:                    int & >baseRevision
	mutationID:                        #MetricsInventoryMutationID
	fileKey:                           string & !=""
	versionUpdateScope:                "TargetVersionOnly"
	stripeSummaryUpdate:               "CachedCounterDelta"
	objectSummaryUpdate:               "CachedCounterDelta"
	globalAggregateUpdate:             "CachedCounterDelta"
	updateComplexity:                  "O(1)"
	before:                            #MetricsStripeFileInventory
	after:                             #MetricsStripeFileInventory
	effectiveApplicationCount:         1
	_sameStripe:                       true & (before.objectID == after.objectID && before.stripeID == after.stripeID)
	_beforeRegisteredCountMatchesKeys: true & (before.registeredPhysicalFileCount == len(before.registeredPhysicalFileKeys))
	_afterRegisteredCountMatchesKeys:  true & (after.registeredPhysicalFileCount == len(after.registeredPhysicalFileKeys))
	_beforeCountMatchesKeys:           true & (before.confirmedMissingFileCount == len(before.confirmedMissingFileKeys))
	_afterCountMatchesKeys:            true & (after.confirmedMissingFileCount == len(after.confirmedMissingFileKeys))
	for _, key in before.confirmedMissingFileKeys {_beforeMissingKeyRegistered: true & list.Contains(before.registeredPhysicalFileKeys, key)}
	for _, key in after.confirmedMissingFileKeys {_afterMissingKeyRegistered: true & list.Contains(after.registeredPhysicalFileKeys, key)}
	_beforeMissingWithinInventory: true & (before.confirmedMissingFileCount <= before.registeredPhysicalFileCount)
	_afterMissingWithinInventory:  true & (after.confirmedMissingFileCount <= after.registeredPhysicalFileCount)
})
