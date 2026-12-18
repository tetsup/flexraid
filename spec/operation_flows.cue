package spec

// [OperationFlowIntegrity]
// Defines the observable call trace for common FUSE file-data operations.
// Go tests provide concrete traces; the CUE fixtures assert operation-specific
// call paths and forbidden I/O effects against this closed trace shape.
#OperationFlowTrace: close({
	operation:          string & =~"^(Read|Write|Flush|Fsync|Open|Release)$"
	fuseCallback:       string
	managementAPI:      string
	orchestrationAPI:   string
	fuseCallbackCalls:  1
	managementCalls:    1
	orchestrationCalls: 1

	syncMode:      string & =~"^(None|Full|Data)$"
	openSyncFlag:  string & =~"^(None|O_SYNC|O_DSYNC)$"
	fsyncDataOnly: bool
	fullOverwrite: bool
	dirtyStripeIDs: [...(int & >=0)]
	dirtyStripeCount: len(dirtyStripeIDs)
	cacheHitCount:    int & >=0
	cacheMissCount:   int & >=0

	distributionReadStripeCalls:     int & >=0
	distributionWriteStripeSetCalls: int & >=0
	// FUSE foreground data operations do not use whole-Object resync.
	distributionSyncObjectCalls: 0
	ioReadCalls:                 int & >=0
	ioWriteCalls:                int & >=0
	// IO.Write(Sync=true) syncs the newly-created chunk file and its parent
	// directory. This is distinct from an explicit IO.Sync call.
	ioWriteSyncCalls:     int & >=0
	ioSyncCalls:          0
	duplicateSyncTargets: 0
	cleanSyncTargets:     0
	persistedDirtyStripeIDs: [...(int & >=0)]

	dirtyAfter:        bool
	commitSucceeded:   bool
	watermarkAdvanced: bool
})
