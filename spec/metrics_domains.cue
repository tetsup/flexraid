package spec

import "list"

// All diagnostic observations from the four participating layers are reduced
// by the same Metrics event queue. Management lifecycle and worker admission
// state remain authoritative control state and are not part of this contract.
#MetricsDiagnosticDomain: "Orchestration" | "Distribution" | "IO" | "Management"

#MetricsOrchestrationOperationName: "Create" | "Mkdir" | "Symlink" | "Link" | "Unlink" | "Rmdir" | "Rename" | "Lookup" | "GetAttr" | "ReadDir" | "Open" | "Release" | "Read" | "Write" | "Truncate" | "SetAttr" | "ReadLink" | "Flush" | "Fsync" | "StatFs" | "Cleanup" | "InspectNamespace" | "GetMetrics" | "StartCleanupWorker" | "StopCleanupWorker" | "SetCleanupPermissionStore" | "WritebackNext" | "EvictCleanStripeCache"
#MetricsDistributionOperationName:  "ReadStripe" | "WriteStripe" | "DeleteObject" | "ListObjects" | "GetStripeInfo" | "ListStripeInfos" | "SyncObject" | "GetCapacity" | "ListObjectPhysicalVersions" | "CleanupPhysicalVersion" | "ObjectDriveIndexes" | "WriteStripeSet" | "EvictChunkPayloadCache"
#MetricsIOOperationName:            "Read" | "Write" | "Delete" | "ListChunks" | "ScanHeaders" | "Preserve" | "Sync"
#MetricsManagementOperationName:    "BackgroundDispatch" | "Cleanup" | "Create" | "EvictCleanStripeCache" | "Flush" | "Fsync" | "GetAttr" | "GetDetailedStatus" | "GetStatus" | "Inspect" | "Link" | "Lookup" | "Mkdir" | "Open" | "OrchestrationCleanup" | "OrchestrationWriteback" | "Read" | "ReadDir" | "ReadLink" | "Release" | "Rename" | "Rmdir" | "SetAttr" | "StatFs" | "Symlink" | "Truncate" | "Unlink" | "Write"

#MetricsDomainOperationEvent: close({
	eventKind:       "domain-operation-completed"
	domain:          "Distribution" | "IO" | "Management"
	operationName:   string & !=""
	driveID?:        string
	durationNanos:   int & >=0
	success:         bool
	errorType:       string
	readErrorCount?: int & >=0
	if success {
		errorType: ""
	}
	if !success {
		errorType: string & !=""
	}
	if domain == "Distribution" {
		operationName: #MetricsDistributionOperationName
	}
	if domain == "IO" {
		operationName:  #MetricsIOOperationName
		driveID:        string & !=""
		readErrorCount: int & >=0
	}
	if domain != "IO" {
		driveID?: ""
	}
	if domain == "Management" {
		operationName: #MetricsManagementOperationName
	}
})

#MetricsOrchestrationOperationState: close({
	successCount:       int & >=0
	failureCount:       int & >=0
	minDurationNanos:   int & >=0
	maxDurationNanos:   int & >=0
	totalDurationNanos: int & >=0
	recent: close({
		processedCount:     int & >=0 & <=1000
		successCount:       int & >=0
		failureCount:       int & >=0
		totalDurationNanos: int & >=0
		minDurationNanos:   int & >=0
		maxDurationNanos:   int & >=0
		errorTypes: {[string]: int & >=0}
	})
	_recentOutcomesMatch: true & (recent.successCount+recent.failureCount == recent.processedCount)
})
#MetricsDistributionOperationState: close({
	successCount:       int & >=0
	failureCount:       int & >=0
	totalDurationNanos: int & >=0
	minDurationNanos:   int & >=0
	maxDurationNanos:   int & >=0
	recent: close({
		processedCount:     int & >=0 & <=1000
		successCount:       int & >=0
		failureCount:       int & >=0
		totalDurationNanos: int & >=0
		minDurationNanos:   int & >=0
		maxDurationNanos:   int & >=0
	})
	_recentOutcomesMatch: true & (recent.successCount+recent.failureCount == recent.processedCount)
})
#MetricsManagementOperationState: close({
	successCount:       int & >=0
	failureCount:       int & >=0
	minDurationNanos:   int & >=0
	maxDurationNanos:   int & >=0
	totalDurationNanos: int & >=0
	recent: close({
		processedCount:     int & >=0 & <=1000
		successCount:       int & >=0
		failureCount:       int & >=0
		totalDurationNanos: int & >=0
		minDurationNanos:   int & >=0
		maxDurationNanos:   int & >=0
	})
	_recentOutcomesMatch: true & (recent.successCount+recent.failureCount == recent.processedCount)
})

// Distribution's chunk-level actions have independent success/failure windows.
#MetricsDistributionChunkKind: "Read" | "Write" | "Delete" | "Preserve" | "Sync"
#MetricsDistributionChunkEvent: close({
	eventKind: "distribution-chunk-operation-completed"
	operation: #MetricsDistributionChunkKind
	success:   bool
})
#MetricsDistributionChunkState: close({
	successCount:         int & >=0
	failureCount:         int & >=0
	recentProcessedCount: int & >=0 & <=1000
	recentSuccessCount:   int & >=0
	recentFailureCount:   int & >=0
	_recentOutcomesMatch: true & (recentSuccessCount+recentFailureCount == recentProcessedCount)
})

#MetricsDistributionStripeLockCountEvent: close({
	eventKind: "distribution-stripe-lock-count-changed"
	objectID:  string & !=""
	count:     int & >=0
})
#MetricsDistributionOrphanEvent: close({
	eventKind:  "distribution-orphan-changed"
	fileKey:    string & !=""
	driveIndex: int & >=0
	present:    bool
})
#MetricsDistributionCurrentStripeEvent: close({
	eventKind: "distribution-current-stripe-changed"
	objectID:  string & !=""
	stripeID:  int & >=0
	present:   bool
})
#MetricsDistributionObjectIndexEvent: close({
	eventKind: "distribution-object-index-changed"
	objectID:  string & !=""
	present:  bool
})
#MetricsOrchestrationObjectMembershipEvent: close({
	eventKind: "orchestration-object-membership-changed"
	objectID:  string & != ""
	present:   bool
})
#MetricsOrchestrationHeaderMembershipEvent: close({
	eventKind: "orchestration-header-membership-changed"
	objectID:  string & != ""
	present:   bool
})
#MetricsOrchestrationDirectoryEntryEvent: close({
	eventKind: "orchestration-directory-entry-changed"
	parentID:  string & != ""
	name:      string & != ""
	objectID:  string & != ""
	objectKind: int & >=1 & <=4
	present:   bool
})
#MetricsDistributionVersionMembershipEvent: close({
	eventKind: "distribution-version-membership-changed"
	objectID:  string & !=""
	stripeID:  int & >=0
	version:  int & >=0
	present:  bool
})
#MetricsDistributionVersionStateEvent: close({
	eventKind:           "distribution-version-state-changed"
	objectID:            string & != ""
	stripeID:            int & >=0
	version:             int & >=0
	layoutType:          "M" | "P"
	numChunks:           int & >=1 & <=9
	chunkSize:           int & >=0
	totalLength:         int & >=0
	expectedChunkCount:  int & >=1 & <=9
	invalid:             bool
	recoverable:         bool
	present:             bool
})
#MetricsDistributionVersionChunkEvent: close({
	eventKind:  "distribution-version-chunk-changed"
	objectID:   string & != ""
	stripeID:   int & >=0
	version:    int & >=0
	chunkIndex: int & >=0 & <=255
	fileKey:    string & != ""
	present:    bool
	sizeBytes:  int & >=0
})
#MetricsDistributionVersionMissingEvent: close({
	eventKind:  "distribution-version-missing-changed"
	objectID:   string & != ""
	stripeID:   int & >=0
	version:    int & >=0
	chunkIndex: int & >=0 & <=255
	missing:    bool
})
#MetricsDistributionVersionClassificationEvent: close({
	eventKind:  "distribution-version-classification-changed"
	objectID:   string & != ""
	stripeID:   int & >=0
	version:    int & >=0
	invalid:    bool
	recoverable: bool
})
#MetricsDistributionStripeStateEvent: close({
	eventKind: "distribution-stripe-state-changed"
	objectID:  string & != ""
	stripeID:  int & >=0
	present:   bool
	version:   int & >=0
	corrupted: bool
})

#MetricsDistributionChunkCacheResidencyEvent: close({
	eventKind:  "distribution-chunk-cache-residency-changed"
	objectID:   string & !=""
	stripeID:   int & >=0
	version:    int & >=0
	chunkIndex: int & >=0 & <=255
	source:     "current" | "version"
	byteLength: int & >=0
	present:    bool
})

#MetricsDistributionIntegrityEvent: close({
	eventKind: "distribution-integrity-error-observed"
})

// Before a Metrics Publisher is attached, Distribution retains each observation
// as an individual FIFO event. No numeric pending counter is a valid source.
#MetricsDistributionIntegrityPublisherQueueContract: close({
	publisherConnected: bool
	pendingFacts: [...close({eventKind: "distribution-integrity-error-observed"})]
	dispatchedFacts: [...close({eventKind: "distribution-integrity-error-observed"})]
	_noDispatchBeforePublisher: true & (publisherConnected || len(dispatchedFacts) == 0)
	_drainAfterPublisherAttach: true & (!publisherConnected || len(dispatchedFacts) == len(pendingFacts))
	for index, event in dispatchedFacts {
		_fifoOrder: event.eventKind == pendingFacts[index].eventKind
	}
})
#MetricsDistributionRecoveryEvent: close({
	eventKind: "distribution-recovery-completed"
	success:   bool
})

// These are the Distribution summary gauges currently exposed by GetMetrics.
// Their values are reducer-owned; detailed Object/Stripe records are materialized
// only when requested and may be proportional to the returned detail size.
#MetricsDistributionCacheState: close({
	objectIndexEntries:  int & >=0
	stripeIndexEntries:  int & >=0
	versionIndexEntries: int & >=0
	orphanChunkEntries:  int & >=0
	stripeLockEntries:   int & >=0
	cachedChunkCount:    int & >=0
	cachedChunkBytes:    int & >=0
})
#MetricsDistributionStripeState: close({
	objectCount:               int & >=0
	stripeCount:               int & >=0
	recoverableStripeCount:    int & >=0
	unrecoverableStripeCount:  int & >=0
	corruptedStripeCount:      int & >=0
	recoverableVersionCount:   int & >=0
	unrecoverableVersionCount: int & >=0
	incompleteVersionCount:    int & >=0
	missingChunkCount:         int & >=0
	orphanChunkCount:          int & >=0
})

#MetricsDistributionCacheAggregate: close({
	aggregate: #MetricsDistributionCacheState
})
#MetricsDistributionStripeLockCountState: close({
	objectID: string & !=""
	count:    int & >0
})
#MetricsDistributionStripeAggregate: close({
	aggregate: #MetricsDistributionStripeState
})

// IO reports per-drive operation facts and reducer-maintained cross-drive
// aggregates. Management reads the retained aggregate and never sums drive
// snapshots. A file key is retained as a set member so uniqueReadErrorFileCount
// changes only on the first observation for each drive and operation.
#MetricsIOReadErrorFileEvent: close({
	eventKind:        "io-read-error-file-observed"
	driveID:          string & !=""
	operation:        #MetricsIOOperationName
	fileKey:          string & !=""
	occurrenceCount?: int & >=0
})
#MetricsIOOperationState: close({
	driveID?:                 string // omitted for the reducer-maintained cross-drive aggregate
	operationName:            #MetricsIOOperationName
	successCount:             int & >=0
	failureCount:             int & >=0
	readErrorCount:           int & >=0
	uniqueReadErrorFileCount: int & >=0
	minDurationNanos:         int & >=0
	maxDurationNanos:         int & >=0
	totalDurationNanos:       int & >=0
	recent: close({
		processedCount:     int & >=0 & <=1000
		successCount:       int & >=0
		failureCount:       int & >=0
		readErrorCount:     int & >=0
		totalDurationNanos: int & >=0
		minDurationNanos:   int & >=0
		maxDurationNanos:   int & >=0
	})
	_recentOutcomesMatch: true & (recent.successCount+recent.failureCount == recent.processedCount)
})

// The empty DriveID entry is updated in the same reducer apply as the per-drive
// operation state. Its cumulative counters are the cross-drive sums; its recent
// window is independently maintained over global DomainIO event acceptance order.
#MetricsIOCrossDriveAggregateContract: close({
	perDrive: [...(#MetricsIOOperationState & {driveID: string & !=""})]
	aggregate: #MetricsIOOperationState & {driveID: ""}
	recentWindowScope: "GlobalDomainIOEventOrder"
	for _, item in perDrive {
		_sameOperation: true & (item.operationName == aggregate.operationName)
	}
	_aggregateSuccessCount: true & (aggregate.successCount == list.Sum([for _, item in perDrive {item.successCount}]))
	_aggregateFailureCount: true & (aggregate.failureCount == list.Sum([for _, item in perDrive {item.failureCount}]))
	_aggregateReadErrorCount: true & (aggregate.readErrorCount == list.Sum([for _, item in perDrive {item.readErrorCount}]))
	_aggregateUniqueReadErrorFileCount: true & (aggregate.uniqueReadErrorFileCount == list.Sum([for _, item in perDrive {item.uniqueReadErrorFileCount}]))
	_aggregateDuration: true & (aggregate.totalDurationNanos == list.Sum([for _, item in perDrive {item.totalDurationNanos}]))
	_recentWindowBounded: true & (aggregate.recent.processedCount <= 1000)
})

// Inspect's per-drive orphan count is a projection of Distribution's summary.
// The detail list describes those same identities and must never be added again.
#MetricsManagementOrphanProjection: close({
	orphanDetails: [...close({fileKey: string & !="", driveIndex: int & >=0})]
	orphanCountsByDrive: [...close({driveIndex: int & >=0, orphanChunkCount: int & >0})]
	drives: [...close({driveIndex: int & >=0, orphanChunkCount: int & >=0})]
	_summaryCountMatchesDetails: true & (len(orphanCountsByDrive) == len([for _, detail in orphanDetails {"\(detail.driveIndex):\(detail.fileKey)": true}]))
	_driveProjectionLengthMatches: true & (len(drives) == len(orphanCountsByDrive))
	for index, summary in orphanCountsByDrive {
		_summaryMatchesDetails: true & (summary.orphanChunkCount == len([for _, detail in orphanDetails if detail.driveIndex == summary.driveIndex {detail}]))
		_driveIndexMatchesSummary: true & (drives[index].driveIndex == summary.driveIndex)
		_driveCountCopiesSummaryOnce: true & (drives[index].orphanChunkCount == summary.orphanChunkCount)
	}
})

// Management diagnostic operations are reducer observations. Background worker
// admission, priority, and authoritative execution state remain Management-owned.
#MetricsManagementContract: close({
	operationMetricsOwner:                             "Metrics.EventReducer"
	backgroundWorkerControlStateOwner:                 "Management.BackgroundDispatcher"
	backgroundWorkerControlStateInDiagnosticAggregate: bool & false
})

#MetricsDomainEvent: #MetricsDomainOperationEvent | #MetricsDistributionChunkEvent | #MetricsDistributionStripeLockCountEvent | #MetricsDistributionOrphanEvent | #MetricsDistributionCurrentStripeEvent | #MetricsDistributionObjectIndexEvent | #MetricsDistributionVersionMembershipEvent | #MetricsDistributionVersionStateEvent | #MetricsDistributionVersionChunkEvent | #MetricsDistributionVersionMissingEvent | #MetricsDistributionVersionClassificationEvent | #MetricsDistributionStripeStateEvent | #MetricsDistributionChunkCacheResidencyEvent | #MetricsDistributionIntegrityEvent | #MetricsDistributionRecoveryEvent | #MetricsIOReadErrorFileEvent

#MetricsDomainReducerState: close({
	operations: close({
		Orchestration: {[string]: #MetricsOrchestrationOperationState}
		Distribution: {[string]: #MetricsDistributionOperationState}
		IO: {[string]: #MetricsIOOperationState} // keyed by DriveID + operation name; empty DriveID key retains the cross-drive aggregate
		Management: {[string]: #MetricsManagementOperationState}
	})
	distributionChunks: {[#MetricsDistributionChunkKind]: #MetricsDistributionChunkState}
	distributionIntegrityErrorCount:  int & >=0
	distributionRecoveryCount:        int & >=0
	distributionRecoveryFailureCount: int & >=0
	distributionCache:                #MetricsDistributionCacheAggregate
	distributionStripes:              #MetricsDistributionStripeAggregate
	distributionStripeLockCounts: [...#MetricsDistributionStripeLockCountState]
	distributionObjectIndexes: [...string & !=""]
	distributionCurrentStripes: [...close({objectID: string & !="", stripeID: int & >=0})]
	distributionVersionIndexes: [...close({objectID: string & !="", stripeID: int & >=0, version: int & >=0})]
	distributionCachedChunks: [...close({objectID: string & !="", stripeID: int & >=0, version: int & >=0, chunkIndex: int & >=0 & <=255, source: "current" | "version", byteLength: int & >=0})]
	distributionOrphans: [...close({fileKey: string & !="", driveIndex: int & >=0, objectID: string & !="", stripeID: int & >=0})]
	distributionVersionDetails: [...close({
		objectID: string & !=""
		stripeID: int & >=0
		version: int & >=0
		layoutType: "M" | "P"
		numChunks: int & >=1 & <=9
		chunkSize: int & >=0
		totalLength: int & >=0
		expectedChunkCount: int & >=1 & <=9
		registeredFileKeys: [...string & !=""]
		missingChunkIndexes: [...int & >=0 & <=255]
		invalid: bool
		recoverable: bool
	})]
	distributionCurrentStripeDetails: [...close({
		objectID: string & !=""
		stripeID: int & >=0
		version: int & >=0
		layoutType: "M" | "P"
		numChunks: int & >=1 & <=9
		chunkSize: int & >=0
		corrupted: bool
	})]
	distributionOrphanCountsByDrive: [...close({driveIndex: int & >=0, count: int & >0})]
	let distributionOrphanIDs = {for _, item in distributionOrphans {"\(item.driveIndex):\(item.fileKey)": true}}
	_uniqueDistributionOrphans: true & (len(distributionOrphanIDs) == len(distributionOrphans))
	let distributionOrphanDriveIDs = {for _, item in distributionOrphanCountsByDrive {("\(item.driveIndex)"): true}}
	_uniqueDistributionOrphanDrives: true & (len(distributionOrphanDriveIDs) == len(distributionOrphanCountsByDrive))
	_distributionOrphanCountTotal: true & (len(distributionOrphans) == list.Sum([for _, item in distributionOrphanCountsByDrive {item.count}]))
	_distributionOrphanCacheTotal: true & (distributionCache.aggregate.orphanChunkEntries == len(distributionOrphans))
	_distributionOrphanStripeTotal: true & (distributionStripes.aggregate.orphanChunkCount == len(distributionOrphans))
	_distributionObjectIDs: {for _, objectID in distributionObjectIndexes { (objectID): true }}
	_uniqueDistributionObjectIDs: true & (len(_distributionObjectIDs) == len(distributionObjectIndexes))
	_distributionCurrentStripeIDs: {for _, item in distributionCurrentStripes {"\(item.objectID):\(item.stripeID)": true}}
	_uniqueDistributionCurrentStripes: true & (len(_distributionCurrentStripeIDs) == len(distributionCurrentStripes))
	_distributionObjectIndexTotal: true & (distributionCache.aggregate.objectIndexEntries == len(distributionObjectIndexes))
	_distributionVersionIDs: {for _, item in distributionVersionIndexes {"\(item.objectID):\(item.stripeID):\(item.version)": true}}
	_uniqueDistributionVersions: true & (len(_distributionVersionIDs) == len(distributionVersionIndexes))
	_distributionVersionIndexTotal: true & (distributionCache.aggregate.versionIndexEntries == len(distributionVersionIndexes))
	_distributionCachedChunkIDs: {for _, item in distributionCachedChunks {"\(item.objectID):\(item.stripeID):\(item.version):\(item.chunkIndex):\(item.source)": true}}
	_uniqueDistributionCachedChunks: true & (len(_distributionCachedChunkIDs) == len(distributionCachedChunks))
	_distributionCachedChunkCount: true & (distributionCache.aggregate.cachedChunkCount == len(distributionCachedChunks))
	_distributionCachedChunkBytes: true & (distributionCache.aggregate.cachedChunkBytes == list.Sum([for _, item in distributionCachedChunks {item.byteLength}]))
	_distributionStripeIndexTotal: true & (distributionCache.aggregate.stripeIndexEntries == len(distributionCurrentStripes))
	let distributionObjectIDs = {
		for _, objectID in distributionObjectIndexes {(objectID): true}
		for _, item in distributionVersionIndexes {(item.objectID): true}
		for _, item in distributionOrphans {(item.objectID): true}
	}
	_distributionObjectReferenceTotal: true & (distributionStripes.aggregate.objectCount == len(distributionObjectIDs))
	let distributionStripeIDs = {
		for _, item in distributionCurrentStripes {"\(item.objectID):\(item.stripeID)": true}
		for _, item in distributionVersionIndexes {"\(item.objectID):\(item.stripeID)": true}
		for _, item in distributionOrphans {"\(item.objectID):\(item.stripeID)": true}
	}
	_distributionStripeReferenceTotal: true & (distributionStripes.aggregate.stripeCount == len(distributionStripeIDs))
	_distributionStripeLockIDs: {for _, item in distributionStripeLockCounts {(item.objectID): true}}
	_uniqueDistributionStripeLockIDs: true & (len(_distributionStripeLockIDs) == len(distributionStripeLockCounts))
	_distributionStripeLockTotal: true & (distributionCache.aggregate.stripeLockEntries == list.Sum([for _, item in distributionStripeLockCounts {item.count}]))
})

#MetricsAllLayersContract: close({
	domains: ["Orchestration", "Distribution", "IO", "Management"]
	domainEventKinds: ["domain-operation-completed", "distribution-chunk-operation-completed", "distribution-stripe-lock-count-changed", "distribution-orphan-changed", "distribution-current-stripe-changed", "distribution-object-index-changed", "orchestration-object-membership-changed", "orchestration-header-membership-changed", "orchestration-directory-entry-changed", "orchestration-symlink-target-changed", "orchestration-protected-object-changed", "orchestration-initialization-warning-changed", "orchestration-deletion-queue-entry-changed", "orchestration-writeback-queue-entry-changed", "distribution-version-membership-changed", "distribution-version-state-changed", "distribution-version-chunk-changed", "distribution-version-missing-changed", "distribution-version-classification-changed", "distribution-stripe-state-changed", "distribution-chunk-cache-residency-changed", "distribution-integrity-error-observed", "distribution-recovery-completed", "io-read-error-file-observed"]
	queuedEventUnion:                              "ExistingRuntimeInventoryOperationEventsPlusAllDomainEvents"
	singleQueueOwner:                              "Metrics.EventQueue"
	singleReducerOwner:                            "Metrics.EventReducer"
	allDomainEventsShareGlobalRevision:            bool & true
	allDomainAggregatesAreReducerOwned:            bool & true
	controlStateIsDiagnosticInput:                 bool & false
	getMetricsReadsRetainedState:                  bool & true
	getMetricsTriggersCollection:                  bool & false
	summaryAggregateReadComplexity:                "O(1)"
	detailCopyComplexity:                          "O(ReturnedDetailSize)"
	operationRecentWindowCapacity:                 1000
	distributionChunkRecentWindowCapacity:         1000
	ioRecentWindowCapacity:                        1000
	managementBackgroundWorkersRemainControlState: bool & true
})

#MetricsUnifiedQueuedEvent: #MetricsQueuedEvent | #MetricsDomainEvent

#MetricsUnifiedQueuedEventEnvelope: close({
	id:                    string & !=""
	baseRevision:          int & >=0
	targetRevision:        int & >baseRevision
	event:                 #MetricsUnifiedQueuedEvent
	_revisionAdvancesOnce: true & (targetRevision == baseRevision+1)
})

#MetricsAllLayerInitialState: close({
	sourceSnapshotComplete: bool & true
	sourceRevision:         int & >=0
	appliedRevision:        int & >=0
	domainState:            #MetricsDomainReducerState
	_sameRevision:          true & (sourceRevision == appliedRevision)
})

#MetricsDomainMutation: close({
	eventKind:      string & !=""
	publisher:      string & !=""
	detectionPoint: string & !=""
	sourceIdentity: string & !=""
	stateOwner:     "Metrics.EventReducer"
})

#MetricsDomainMutationCoverage: close({
	mutations: close({
		"domain-operation-completed": #MetricsDomainMutation & {
			eventKind:      "domain-operation-completed"
			publisher:      "Distribution, IO, and Management operation completion wrappers; Orchestration uses its typed OperationCompleted event"
			detectionPoint: "Distribution, IO, or Management operation return boundary after outcome and elapsed duration are known"
			sourceIdentity: "DiagnosticDomain+OperationName(+DriveID for IO)"
		}
		"distribution-chunk-operation-completed": #MetricsDomainMutation & {
			eventKind:      "distribution-chunk-operation-completed"
			publisher:      "Distribution chunk read/write/delete/preserve/sync paths"
			detectionPoint: "Chunk operation completion"
			sourceIdentity: "Distribution.ChunkOperationKind"
		}
		"distribution-stripe-lock-count-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-stripe-lock-count-changed"
			publisher:      "Distribution.lockStripe first lock identity and final release; SetMetricsPublisher bootstrap seed"
			detectionPoint: "One distinct Stripe lock identity enters or leaves an Object's active lock set"
			sourceIdentity: "Distribution.ObjectID+StripeID lock identity"
		}
		"distribution-orphan-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-orphan-changed"
			publisher:      "Distribution.New metadata scan bootstrap; CleanupPhysicalVersion, deletePhysicalLocation, and deleteObjectPhysicalData removals"
			detectionPoint: "One (DriveIndex, FileKey) orphan identity enters or leaves the retained orphan inventory"
			sourceIdentity: "Distribution.DriveIndex+FileKey"
		}
		"distribution-current-stripe-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-current-stripe-changed"
			publisher:      "Distribution.selectObjectVersionsLocked, selectStripeVersionLocked, commitStripeSetSelectionLocked, removeObjectFileLocked, and deleteObjectPhysicalData; SetMetricsPublisher seed"
			detectionPoint: "One (ObjectID, StripeID) current selection enters or leaves d.objects"
			sourceIdentity: "Distribution.ObjectID+StripeID"
		}
		"distribution-object-index-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-object-index-changed"
			publisher:      "Distribution.selectObjectVersionsLocked, selectStripeVersionLocked, commitStripeSetSelectionLocked, removeObjectFileLocked, and deleteObjectPhysicalData; SetMetricsPublisher seed"
			detectionPoint: "One Object key enters or leaves d.objects"
			sourceIdentity: "Distribution.ObjectID"
		}
		"distribution-chunk-cache-residency-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-chunk-cache-residency-changed"
			publisher:      "SetMetricsPublisher seeds non-nil chunk payloads; EvictChunkPayloadCache and physical removal evict resident payloads"
			detectionPoint: "One current/version chunk payload becomes or ceases to be resident"
			sourceIdentity: "Distribution.ObjectID+StripeID+Version+ChunkIndex+Source"
		}

		"distribution-version-state-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-version-state-changed"
			publisher:      "Distribution Version creation, replacement, removal, and startup seed boundaries"
			detectionPoint: "One Version record becomes present, changes retained metadata, or is removed"
			sourceIdentity: "Distribution.ObjectID+StripeID+Version"
		}
		"distribution-version-chunk-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-version-chunk-changed"
			publisher:      "Distribution Version chunk insertion and removal paths"
			detectionPoint: "One Version chunk FileKey membership changes"
			sourceIdentity: "Distribution.ObjectID+StripeID+Version+ChunkIndex"
		}
		"distribution-version-missing-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-version-missing-changed"
			publisher:      "Distribution read, repair, cleanup, and physical removal paths"
			detectionPoint: "One Version missing-chunk membership is added or removed"
			sourceIdentity: "Distribution.ObjectID+StripeID+Version+ChunkIndex"
		}
		"distribution-version-classification-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-version-classification-changed"
			publisher:      "Distribution metadata validation, read failure, repair, and write-admission paths"
			detectionPoint: "One Version invalid/recoverable classification changes"
			sourceIdentity: "Distribution.ObjectID+StripeID+Version"
		}
		"distribution-stripe-state-changed": #MetricsDomainMutation & {
			eventKind:      "distribution-stripe-state-changed"
			publisher:      "Distribution current Stripe selection and Stripe-owned corruption mutation paths; payload carries no Version-derived classification"
			detectionPoint: "One current Stripe selection or raw Stripe-owned corruption fact changes; Reducer joins the selected Version's retained Invalid/Recoverable facts"
			sourceIdentity: "Distribution.ObjectID+StripeID"
		}
		"distribution-integrity-error-observed": #MetricsDomainMutation & {
			eventKind:      "distribution-integrity-error-observed"
			publisher:      "Distribution integrity validation and recovery paths; New retains each payload-free event in a FIFO until Publisher attachment"
			detectionPoint: "One independently observed integrity failure; each accepted event contributes exactly one occurrence, including pre-attachment observations"
			sourceIdentity: "Distribution.IntegrityObservation (one event per observation; no producer counter)"
		}
		"distribution-recovery-completed": #MetricsDomainMutation & {
			eventKind:      "distribution-recovery-completed"
			publisher:      "Distribution recovery paths"
			detectionPoint: "Recovery attempt terminal result"
			sourceIdentity: "Distribution.RecoveryAttempt"
		}
		"io-read-error-file-observed": #MetricsDomainMutation & {
			eventKind:      "io-read-error-file-observed"
			publisher:      "IO read/list/scan paths; Metrics reducer updates per-drive and cross-drive operation unique counts"
			detectionPoint: "A concrete physical FileKey is classified as a read error; uniqueness is scoped by DriveID+Operation+FileKey"
			sourceIdentity: "IO.DriveID+Operation+FileKey"
		}
	})
})
