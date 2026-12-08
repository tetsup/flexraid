package spec

// #FsyncDurability requires a successful Fsync to leave enough durable data
// for an ordinary Read to reconstruct the same logical file state after all
// Orchestration cache entries have been lost. It does not prescribe which
// physical records or how many bytes must be written.
// [FsyncDurability]
#FsyncDurability: {
	observation: close({
		fsyncSucceeded:             bool
		allRequiredDataPersisted:   bool
		durableDataSufficient:      bool
		cacheRetained:              bool
		ordinaryReadCanReconstruct: bool
		logicalStateAtFsync:        string
		logicalStateAfterCacheLoss: string
	})
	let s = observation
	if s.fsyncSucceeded {
		observation: {
			allRequiredDataPersisted: true
			durableDataSufficient:    true
		}
		if !s.cacheRetained {
			observation: {
				ordinaryReadCanReconstruct: true
				logicalStateAfterCacheLoss: s.logicalStateAtFsync
			}
		}
	}
}
