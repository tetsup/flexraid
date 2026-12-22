package spec

import "list"
// Metrics values are non-negative contributions owned by one state source.
#MetricsValues: close({
	namespaceObjectCount:    int & >=0
	headerIndexEntries:      int & >=0
	directoryEntryCount:     int & >=0
	symlinkTargetBytes:      int & >=0
	stripeCacheEntries:      int & >=0
	stripeCacheDataBytes:    int & >=0
	zeroStripeRangeCount:    int & >=0
	stripeCacheLockEntries: int & >=0
	deletionQueueEntries:   int & >=0
	cleanupCandidateCount:  int & >=0
	cleanupCandidateFileCount: int & >=0
	cleanupCandidateFileBytes: int & >=0
	cleanupCandidateReclaimableBytes: int & >=0
	writebackQueueEntries:  int & >=0
	protectedObjectEntries: int & >=0
	initializationWarnings: int & >=0
	recoverableMissingFiles: int & >=0
	unrecoverableMissingFiles: int & >=0
})

#MetricsField: "namespaceObjectCount" | "headerIndexEntries" | "directoryEntryCount" | "symlinkTargetBytes" |
	"stripeCacheEntries" | "stripeCacheDataBytes" | "zeroStripeRangeCount" |
	"stripeCacheLockEntries" | "deletionQueueEntries" | "cleanupCandidateCount" |
	"cleanupCandidateFileCount" | "cleanupCandidateFileBytes" | "cleanupCandidateReclaimableBytes" |
	"writebackQueueEntries" | "protectedObjectEntries" | "initializationWarnings" |
	"recoverableMissingFiles" | "unrecoverableMissingFiles"

#MetricsContribution: close({
	sourceID: string & != ""
	values:   #MetricsValues
})

// Aggregate values must equal the sum of all source contributions.
// [MetricsAggregateIntegrity]
#MetricsAggregate: {
	contributions: [...#MetricsContribution]
	aggregate:     #MetricsValues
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
	contributions:          [...#MetricsContribution]
	aggregate:              #MetricsValues
	_complete:              true & (sourceSnapshotComplete == true)
	_sameRevision:          true & (appliedRevision == sourceRevision)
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
	detectionPoint: string & != ""
	updateOwner:    string & != ""
	affectedFields: [...#MetricsField]
	updatedFields:  [...#MetricsField]
	let affected = {for _, field in affectedFields {(field): true}}
	let updated = {for _, field in updatedFields {(field): true}}
	for _, field in affectedFields { _affectedIsUpdated: true & list.Contains(updatedFields, field) }
	for _, field in updatedFields { _updatedIsAffected: true & list.Contains(affectedFields, field) }
	_uniqueAffected: true & (len(affected) == len(affectedFields))
	_uniqueUpdated: true & (len(updated) == len(updatedFields))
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
		"distribution-state-changed": #MetricsMutation & {detectionPoint: "startup snapshot; sync Write/Fsync/Flush/Writeback/Truncate/SetAttr/Cleanup commits; and Unlink reachability refresh via rebuildMissingLogicalFileStates", updateOwner: "metricsCollector", affectedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles"], updatedFields: ["recoverableMissingFiles", "unrecoverableMissingFiles"]}
	})
})

// A detected event replaces one source's old contribution with its new one.
// Delivery may be repeated, but the event has one effective application.
// [MetricsIdempotency]
#MetricsDeltaEvent: close({
	eventID: string & != ""
	revision: int & >=0
	mutationID: string & != ""
	sourceID: string & != ""
	deliveryCount: int & >=1
	effectiveApplicationCount: 1
	before: #MetricsValues
	after:  #MetricsValues
})

// The resulting aggregate is the prior aggregate plus each source's
// (new contribution - old contribution), exactly once per event.
// [MetricsDeltaApplication]
#MetricsDeltaApplication: {
	baseRevision:   int & >=0
	targetRevision: int & >=0
	_revisionAdvances: true & (targetRevision > baseRevision)
	sourceChangesComplete: bool
	_sourceChangesComplete: true & (sourceChangesComplete == true)
	mutations:      #MetricsMutationCoverage
	events:         [...#MetricsDeltaEvent]
	beforeAggregate: #MetricsValues
	afterAggregate:  #MetricsValues
	let eventIDs = {for _, event in events {(event.eventID): true}}
	let sourceIDs = {for _, event in events {(event.sourceID): true}}
	_uniqueEvents: true & (len(eventIDs) == len(events))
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
