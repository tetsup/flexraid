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
#MetricsDistributionChunkBaselineEvent: close({
	eventKind:    "distribution-chunk-baseline-initialized"
	operation:    #MetricsDistributionChunkKind
	successCount: int & >=0
	failureCount: int & >=0
	recent: [...bool]
	_recentLimit:          true & (len(recent) <= 1000)
	_baselineCoversRecent: true & (successCount+failureCount >= len(recent))
})
#MetricsDistributionRecoveryBaselineEvent: close({
	eventKind:    "distribution-recovery-baseline-initialized"
	successCount: int & >=0
	failureCount: int & >=0
})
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

#MetricsDistributionCacheContributionEvent: close({
	eventKind:    "distribution-cache-contribution-replaced"
	sourceID:     string & !=""
	contribution: #MetricsDistributionCacheState
})
#MetricsDistributionStripeContributionEvent: close({
	eventKind:    "distribution-stripe-summary-contribution-replaced"
	sourceID:     string & !=""
	contribution: #MetricsDistributionStripeState
})

#MetricsDistributionIntegrityEvent: close({
	eventKind: "distribution-integrity-error-observed"
	count:     int & >=1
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
	contributions: [...close({
		sourceID: string & !=""
		values:   #MetricsDistributionCacheState
	})]
	aggregate: #MetricsDistributionCacheState
	let sourceIDs = {for _, item in contributions {(item.sourceID): true}}
	_uniqueSources: true & (len(sourceIDs) == len(contributions))
	for field in ["objectIndexEntries", "stripeIndexEntries", "versionIndexEntries", "orphanChunkEntries", "stripeLockEntries", "cachedChunkCount", "cachedChunkBytes"] {
		aggregate: "\(field)": list.Sum([for _, item in contributions {item.values["\(field)"]}])
	}
})
#MetricsDistributionStripeAggregate: close({
	contributions: [...close({
		sourceID: string & !=""
		values:   #MetricsDistributionStripeState
	})]
	aggregate: #MetricsDistributionStripeState
	let sourceIDs = {for _, item in contributions {(item.sourceID): true}}
	_uniqueSources: true & (len(sourceIDs) == len(contributions))
	for field in ["objectCount", "stripeCount", "recoverableStripeCount", "unrecoverableStripeCount", "corruptedStripeCount", "recoverableVersionCount", "unrecoverableVersionCount", "incompleteVersionCount", "missingChunkCount", "orphanChunkCount"] {
		aggregate: "\(field)": list.Sum([for _, item in contributions {item.values["\(field)"]}])
	}
})

// IO reports per-operation physical I/O metrics. A file key is retained as a
// set member so uniqueReadErrorFileCount changes only on first observation.
#MetricsIOReadErrorFileEvent: close({
	eventKind:        "io-read-error-file-observed"
	driveID:          string & !=""
	operation:        #MetricsIOOperationName
	fileKey:          string & !=""
	occurrenceCount?: int & >=0
})
#MetricsIOOperationState: close({
	driveID:                  string & !=""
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

// Management diagnostic operations are reducer observations. Background worker
// admission, priority, and authoritative execution state remain Management-owned.
#MetricsManagementContract: close({
	operationMetricsOwner:                             "Metrics.EventReducer"
	backgroundWorkerControlStateOwner:                 "Management.BackgroundDispatcher"
	backgroundWorkerControlStateInDiagnosticAggregate: bool & false
})

#MetricsIOOperationBaselineEvent: close({
	eventKind:          "domain-operation-baseline-initialized"
	domain:             "IO"
	driveID:            string & !=""
	operationName:      #MetricsIOOperationName
	successCount:       int & >=0
	failureCount:       int & >=0
	readErrorCount:     int & >=0
	totalDurationNanos: int & >=0
	minDurationNanos:   int & >=0
	maxDurationNanos:   int & >=minDurationNanos
	recent: [...close({
		success:        bool
		durationNanos:  int & >=0
		readErrorCount: int & >=0
	})]
	_recentLimit: true & (len(recent) <= 1000)
})
#MetricsManagementOperationBaselineEvent: close({
	eventKind:          "domain-operation-baseline-initialized"
	domain:             "Management"
	operationName:      #MetricsManagementOperationName
	successCount:       int & >=0
	failureCount:       int & >=0
	readErrorCount:     0
	totalDurationNanos: int & >=0
	minDurationNanos:   int & >=0
	maxDurationNanos:   int & >=minDurationNanos
	recent: [...close({
		success:        bool
		durationNanos:  int & >=0
		readErrorCount: int & >=0
	})]
	_recentLimit: true & (len(recent) <= 1000)
})
#MetricsDistributionOperationBaselineEvent: close({
	eventKind:          "domain-operation-baseline-initialized"
	domain:             "Distribution"
	operationName:      #MetricsDistributionOperationName
	successCount:       int & >=0
	failureCount:       int & >=0
	readErrorCount:     0
	totalDurationNanos: int & >=0
	minDurationNanos:   int & >=0
	maxDurationNanos:   int & >=minDurationNanos
	recent: [...close({
		success:        bool
		durationNanos:  int & >=0
		readErrorCount: 0
	})]
	_recentLimit: true & (len(recent) <= 1000)
})
#MetricsDomainOperationBaselineEvent: #MetricsIOOperationBaselineEvent | #MetricsManagementOperationBaselineEvent | #MetricsDistributionOperationBaselineEvent

#MetricsDomainEvent: #MetricsDomainOperationBaselineEvent | #MetricsDomainOperationEvent | #MetricsDistributionChunkBaselineEvent | #MetricsDistributionRecoveryBaselineEvent | #MetricsDistributionChunkEvent | #MetricsDistributionCacheContributionEvent | #MetricsDistributionStripeContributionEvent | #MetricsDistributionIntegrityEvent | #MetricsDistributionRecoveryEvent | #MetricsIOReadErrorFileEvent

#MetricsDomainReducerState: close({
	operations: close({
		Orchestration: {[string]: #MetricsOrchestrationOperationState}
		Distribution: {[string]: #MetricsDistributionOperationState}
		IO: {[string]: #MetricsIOOperationState} // keyed by DriveID + operation name
		Management: {[string]: #MetricsManagementOperationState}
	})
	distributionChunks: {[#MetricsDistributionChunkKind]: #MetricsDistributionChunkState}
	distributionIntegrityErrorCount:  int & >=0
	distributionRecoveryCount:        int & >=0
	distributionRecoveryFailureCount: int & >=0
	distributionCache:                #MetricsDistributionCacheAggregate
	distributionStripes:              #MetricsDistributionStripeAggregate
})

#MetricsAllLayersContract: close({
	domains: ["Orchestration", "Distribution", "IO", "Management"]
	domainEventKinds: ["domain-operation-baseline-initialized", "domain-operation-completed", "distribution-chunk-baseline-initialized", "distribution-recovery-baseline-initialized", "distribution-chunk-operation-completed", "distribution-cache-contribution-replaced", "distribution-stripe-summary-contribution-replaced", "distribution-integrity-error-observed", "distribution-recovery-completed", "io-read-error-file-observed"]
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
		"distribution-cache-contribution-replaced": #MetricsDomainMutation & {
			eventKind:      "distribution-cache-contribution-replaced"
			publisher:      "Distribution cache/index mutation paths"
			detectionPoint: "Committed object, stripe, version, orphan, lock, or cached-chunk index mutation"
			sourceIdentity: "Distribution.CacheContributionSourceID"
		}
		"distribution-stripe-summary-contribution-replaced": #MetricsDomainMutation & {
			eventKind:      "distribution-stripe-summary-contribution-replaced"
			publisher:      "Distribution stripe/version state mutation paths"
			detectionPoint: "Committed stripe/version availability, corruption, recoverability, or missing-chunk transition"
			sourceIdentity: "Distribution.ObjectID"
		}
		"distribution-integrity-error-observed": #MetricsDomainMutation & {
			eventKind:      "distribution-integrity-error-observed"
			publisher:      "Distribution integrity validation and recovery paths"
			detectionPoint: "Integrity failure classification"
			sourceIdentity: "Distribution.IntegrityObservation"
		}
		"distribution-recovery-completed": #MetricsDomainMutation & {
			eventKind:      "distribution-recovery-completed"
			publisher:      "Distribution recovery paths"
			detectionPoint: "Recovery attempt terminal result"
			sourceIdentity: "Distribution.RecoveryAttempt"
		}
		"io-read-error-file-observed": #MetricsDomainMutation & {
			eventKind:      "io-read-error-file-observed"
			publisher:      "IO read/list/scan paths"
			detectionPoint: "A concrete physical FileKey is classified as a read error"
			sourceIdentity: "IO.Operation+FileKey"
		}
	})
})
