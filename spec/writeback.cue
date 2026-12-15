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

// [BackgroundWritebackCommit]
// Writeback synchronizes the currently committed Version before attempting a
// new commit. It then synchronizes every Dirty Stripe as it is written, with
// Stripe 0 last. Thus a preflight Sync or Stripe write failure cannot happen
// after the new watermark has been published.
#BackgroundWritebackCommit: close({
	watermark:                        int & >=0 & <=18446744073709551614
	targetVersion:                    watermark + 1
	dirtyBefore:                      true
	previouslyCommittedStripesSynced: true
	dataStripesSucceeded:              true
	dirtyStripesSynced:                true
	stripe0WrittenLast:                true
	stripe0Succeeded:                  true
	stripe0Recoverable:                true
	commitSucceeded:                   true
	watermarkAfter:                    targetVersion
	dirtyAfter:                        false
})

// [BackgroundWritebackFailure]
// A failed writeback never publishes a new watermark or clears Dirty State.
#BackgroundWritebackFailure: close({
	watermark:            int & >=0 & <=18446744073709551614
	targetVersion:        watermark + 1
	dirtyBefore:          true
	failureBeforeCommit:  true
	commitSucceeded:      false
	watermarkAfter:  watermark
	dirtyAfter:      true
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
// Initial policy prefers Writeback over Cleanup. The policy is intentionally
// fixed here; metric inputs and adaptive thresholds are a separate decision.
#BackgroundWorkArbitration: close({
	writebackPending:    bool
	cleanupPending:      bool
	selected:            "Writeback" | "Cleanup" | "None"
	policy:              "WritebackBeforeCleanup"
	preemption:          "BetweenSafeUnits"
	activeUnitPreempted: false
	if writebackPending {selected: "Writeback"}
	if !writebackPending && cleanupPending {selected: "Cleanup"}
	if !writebackPending && !cleanupPending {selected: "None"}
})
