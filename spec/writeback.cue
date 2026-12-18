package spec

// [BackgroundWritebackQueue]
// Every operation that marks a Stripe Cache Dirty appends an Object candidate.
// Queue entries are notifications only: duplicates are valid and Dirty State
// remains the sole source of truth for whether persistence is required.
#BackgroundWritebackQueue: close({
	entries: [...close({
		objectID: #ObjectID
		trigger:  "DirtyMark"
	})]
	fifo:                  true
	duplicatesAllowed:     true
	queueOwnsDirtyState:   false
	queueOwnsRunningState: false
})

// [BackgroundWritebackDequeue]
// A worker dequeues one candidate, obtains the existing Object and Stripe Cache
// locks, then rechecks Dirty State. A stale candidate is a successful no-op.
#BackgroundWritebackDequeue: close({
	entries: [close({objectID: #ObjectID, trigger: "DirtyMark"}), ...close({objectID: #ObjectID, trigger: "DirtyMark"})]
	objectID:        entries[0].objectID
	dirtyAfterLocks: bool
	result:          "Persist" | "SkipClean"
	lockOrder:       "ObjectThenStripeCacheThenDistributionStripeThenVersion"
	if dirtyAfterLocks {result: "Persist"}
	if !dirtyAfterLocks {result: "SkipClean"}
	cleanCandidateStartsCommit: false
})

// [BackgroundWritebackCoalescing]
// Background Writeback waits until an Object has remained Dirty for the
// configured quiet period. A new Dirty mark restarts the period; deferral
// retains the candidate and Dirty cache. Fsync does not use this delay.
#BackgroundWritebackCoalescing: close({
	minimumDirtyAgeNanos:     1_000_000_000
	elapsedDirtyAgeNanos:     int & >=0
	fsyncBypassesQuietPeriod: true
	eligible:                 bool
	deferred:                 bool
	candidateRequeued:        bool
	dirtyStateRetained:       bool
})

#BackgroundWritebackCoalescingDeferred: #BackgroundWritebackCoalescing & {
	elapsedDirtyAgeNanos: int & <1_000_000_000
	eligible:             false
	deferred:             true
	candidateRequeued:    true
	dirtyStateRetained:   true
}

#BackgroundWritebackCoalescingEligible: #BackgroundWritebackCoalescing & {
	elapsedDirtyAgeNanos: int & >=1_000_000_000
	eligible:             true
	deferred:             false
	candidateRequeued:    false
	dirtyStateRetained:   false
}

// [BackgroundWritebackCommit]
// Writeback synchronizes every Dirty Stripe as it is written, with Stripe 0
// last. Unchanged committed Stripes are not synchronized again.
#BackgroundWritebackCommit: close({
	watermark:            int & >=0 & <=18446744073709551614
	targetVersion:        watermark + 1
	dirtyBefore:          true
	dataStripesSucceeded: true
	dirtyStripesSynced:   true
	stripe0WrittenLast:   true
	stripe0Succeeded:     true
	stripe0Recoverable:   true
	commitSucceeded:      true
	watermarkAfter:       targetVersion
	dirtyAfter:           false
})

// [BackgroundWritebackFailure]
// A failed writeback never publishes a new watermark or clears Dirty State.
// Management records the failure and moves that worker behind other workers
// for the next selection; abnormal fallback is a separate policy.
#BackgroundWritebackFailure: close({
	watermark:            int & >=0 & <=18446744073709551614
	targetVersion:        watermark + 1
	dirtyBefore:          true
	failureBeforeCommit:  true
	commitSucceeded:      false
	watermarkAfter:       watermark
	dirtyAfter:           true
	workerDeferredToTail: true
	abnormalFallback:     false
})

// [BackgroundWritebackFsync]
// Fsync bypasses the queue entirely. It synchronizes directly through the
// existing Object / Stripe lock path; queued candidates become stale if Fsync
// clears Dirty State before the worker reaches them.
#BackgroundWritebackFsync: close({
	queueReadCount:     0
	queueMutationCount: 0
	dirtyBefore:        bool
	fsyncSucceeded:     bool
	dirtyAfter:         bool
	if fsyncSucceeded {dirtyAfter: false}
	if !dirtyBefore {fsyncSucceeded: true}
	staleQueueCandidateAfterFsync: "SkipClean"
})

// [BackgroundWorkIndependence]
// Writeback and Cleanup own independent queues and workers. They do not form
// a combined per-Object pipeline or retain one worker's locks while running
// the other worker's operation. Management arbitrates their Background permits.
#BackgroundWorkIndependence: close({
	writebackQueue:             "IndependentFIFO"
	cleanupQueue:               "Independent"
	sharedWorker:               false
	writebackInvokesCleanup:    false
	cleanupInvokesWriteback:    false
	locksHeldAcrossWorkClasses: false
	arbitrationOwner:           "Management"
})

// [BackgroundWorkArbitration]
// Management evaluates the current worker metrics before every safe unit.
// The initial policy prefers Writeback over Cleanup; policy thresholds remain
// implementation policy and are not fixed by this contract.
#BackgroundWorkArbitration: close({
	writebackPending:         bool
	cleanupPending:           bool
	selected:                 "Writeback" | "Cleanup" | "None"
	policy:                   "ManagementMetrics"
	priorityEvaluatedPerUnit: true
	metricsSnapshotProvided:  true
	initialPriorityOrder:     "WritebackBeforeCleanup"
	preemption:               "BetweenSafeUnits"
	activeUnitPreempted:      false
	if writebackPending {selected: "Writeback"}
	if !writebackPending && cleanupPending {selected: "Cleanup"}
	if !writebackPending && !cleanupPending {selected: "None"}
})

// [BackgroundWorkerFailure]
// A worker error does not block other independent workers. The failed worker
// moves to the tail and is retried only after other eligible workers have been
// considered. Abnormal fallback is deliberately outside this scheduling rule.
#BackgroundWorkerFailure: close({
	failedWorker:       string & !=""
	otherWorkerPending: bool
	selectedNext:       "OtherWorker" | "RetryFailedWorker"
	workerMovedToTail:  true
	abnormalFallback:   false
	if otherWorkerPending {selectedNext: "OtherWorker"}
	if !otherWorkerPending {selectedNext: "RetryFailedWorker"}
})
