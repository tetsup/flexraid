package spec

// [BackgroundWritebackQueue]
// The shared registry represents each dirty Object once; its Stripe 0 is part
// of the Object commit unit rather than an independently schedulable item.
#BackgroundWritebackQueue: close({
	entries: [...close({
		objectID: #ObjectID
		dirty:    true
		queued:   true
	})]
	let ids = [for _, entry in entries {entry.objectID}]
	let duplicates = [for i, left in ids for j, right in ids if i < j && left == right {true}]
	uniqueObjects: true & (len(duplicates) == 0)
})

// [BackgroundWritebackCommit]
// One Object commit snapshots one dirty generation and commits all dirty data
// Stripes before Stripe 0. Stripe 0 publishes the new watermark exactly once.
// Writes arriving after the snapshot belong to a later generation and must
// remain dirty; they must not be cleared by completion of the older commit.
#BackgroundWritebackCommit: close({
	watermark:     int & >=0 & <=18446744073709551614
	targetVersion: watermark + 1
	snapshotGeneration: int & >=1
	dirtyBefore: true
	dirtyStripeIDsAtSnapshot: [...(int & >=0)]
	dirtyStripes: [...close({
		stripeID: int & >=0
		generation: int & >=1
		writeOrder: int & >=1
		version: targetVersion
		writeSucceeded: bool
		recoverable: bool
	})]
	watermarkAfter: int & >=0 & <=18446744073709551615
	clearedThroughGeneration: int & >=0
	dirtyAfter: false
	let ids = [for _, stripe in dirtyStripes {stripe.stripeID}]
	let duplicates = [for i, left in ids for j, right in ids if i < j && left == right {true}]
	let dirtyDuplicates = [for i, left in dirtyStripeIDsAtSnapshot for j, right in dirtyStripeIDsAtSnapshot if i < j && left == right {true}]
	if len(dirtyStripes) > 0 {
		_stripe0Included: true & (len([for _, id in ids if id == 0 {true}]) >= 1)
		_uniqueStripes: true & (len(duplicates) == 0 && len(dirtyDuplicates) == 0)
		_exactDirtySnapshot: true & (len(ids) == len(dirtyStripeIDsAtSnapshot))
		for _, id in dirtyStripeIDsAtSnapshot {
			_snapshotContainsEveryDirtyStripe: true & (len([for _, stripeID in ids if stripeID == id {true}]) == 1)
		}
		for _, stripe in dirtyStripes {
			_snapshotOnly: true & (stripe.generation <= snapshotGeneration)
			if stripe.stripeID > 0 {
				_dataReady: true & (stripe.writeSucceeded && stripe.recoverable)
			}
			if stripe.stripeID == 0 {
				for _, dataStripe in dirtyStripes {
					if dataStripe.stripeID > 0 {
						_stripe0WrittenLast: true & (stripe.writeOrder > dataStripe.writeOrder)
					}
				}
				_headerMatchesSnapshot: true & (stripe.generation == snapshotGeneration)
				_headerWriteReady: true & (stripe.writeSucceeded && stripe.recoverable)
			}
		}
	}
	stripe0WriteSucceeded: true
	stripe0Recoverable: true
	watermarkAfter: targetVersion
	clearedThroughGeneration: snapshotGeneration
})

// A failed physical commit cannot publish Stripe 0 or clear any Dirty state.
#BackgroundWritebackFailure: close({
	watermark: int & >=0 & <=18446744073709551614
	targetVersion: watermark + 1
	snapshotGeneration: int & >=1
	dirtyBefore: true
	stripe0WriteSucceeded: bool
	stripe0Recoverable: bool
	watermarkAfter: watermark
	clearedThroughGeneration: 0
	dirtyAfter: true
	stripe0WriteSucceeded: false
	stripe0Recoverable: false
})

// [BackgroundWritebackConcurrentWrite]
// A Write may update the live cache while an immutable commit snapshot is in
// physical I/O. Its newer generation is not part of that snapshot and remains
// dirty after the older generation commits.
#BackgroundWritebackConcurrentWrite: close({
	commit: #BackgroundWritebackCommit
	writeDuringIO: "Yes"
	liveGenerationAfterWrite: int & >=1
	liveDirtyAfterCommit: bool
	liveGenerationAfterWrite: >commit.snapshotGeneration
	liveDirtyAfterCommit: true
})

// [ObjectCommitSerialization]
// Worker and Fsync share one per-Object commit gate. At most one commit may
// publish a watermark for an Object at a time; distinct Objects may commit
// concurrently. The gate does not protect mutable cache bytes and is not held
// by ordinary Write while it updates the live cache.
#ObjectCommitSerialization: close({
	activeCommits: {[=~"(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"]: "Worker" | "Fsync"}
})

// [FsyncWaitsForWorker]
// If a Worker owns the Object commit gate when Fsync is requested, Fsync
// starts its own snapshot only after that Worker completes. Its successful
// snapshot must include at least the generation visible at the Fsync boundary.
#FsyncWaitsForWorker: close({
	workerActiveAtRequest: true
	workerCompleted: true
	fsyncStartedAfterWorker: true
	requestedGeneration: int & >=1
	fsyncSnapshotGeneration: int & >=requestedGeneration
	fsyncCommitSucceeded: true
	committedGeneration: int & >=requestedGeneration
})

// [Stripe0CommitBottleneck]
// Stripe 0 is the per-Object commit publication point, not a global lock.
// Every successful Object commit writes it once after all snapshot data Stripes
// are recoverable. Different Objects do not contend on the same Stripe 0.
#Stripe0CommitBottleneck: close({
	commits: [...close({
		objectID: #ObjectID
		dataStripesReady: true
		stripe0Writes: int & >=1
		watermarkAdvances: int & >=1
	})]
	for _, commit in commits {
		stripe0Writes: 1
		watermarkAdvances: 1
	}
})

// [BackgroundWritebackPublication]
// After the physical snapshot (including Stripe 0) is committed, release all
// Distribution Stripe / Version locks before briefly reacquiring the live
// Stripe 0 Cache lock. Reconcile only the watermark, preserving any newer
// Header generation written while physical I/O was in progress.
#BackgroundWritebackPublication: close({
	snapshotGeneration: int & >=1
	liveGenerationAfterConcurrentWrite: int & >snapshotGeneration
	watermarkBefore: int & >=0 & <=18446744073709551614
	committedVersion: watermarkBefore + 1
	persistentStripe0Generation: snapshotGeneration
	persistentWatermark: committedVersion
	liveWatermarkAfterReconcile: committedVersion
	liveHeaderGenerationAfterReconcile: liveGenerationAfterConcurrentWrite
	newerHeaderFieldsPreserved: true
	newerGenerationRemainsDirty: true
	physicalLocksReleasedBeforeCacheReconcile: true
	cacheLockHeldDuringPhysicalIO: false
})

// [WriteStartAfterCommit]
// A Write may publish a newer in-memory generation while a commit is in I/O,
// but physical write-start cleanup must not inspect or remove the in-flight
// target Version. Defer PrepareWriteStart until the commit has published its
// watermark; it then observes the committed watermark and prepares the next
// Version. The cache mutation itself does not wait for the Commit gate.
#WriteStartAfterCommit: close({
	writeCacheGeneration: int & >snapshotGeneration
	snapshotGeneration: int & >=1
	commitCompleted: true
	commitWatermarkPublished: true
	committedWatermark: int & >=1
	prepareWriteStartDuringCommit: false
	prepareWriteStartAfterCommit: true
	prepareObservedWatermark: committedWatermark
	nextWriteTargetVersion: committedWatermark + 1
	writeCacheMutationWaitedForCommitGate: false
})
