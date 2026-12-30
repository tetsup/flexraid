package metrics

import "github.com/tetsup/flexraid/pkg/shared"

// RuntimeValues is the flattened public aggregate of Orchestration-owned runtime gauges.
// Namespace membership, Directory entries, Symlink targets, Deletion Queue entries,
// Writeback Queue entries, Protected Objects and InitializationWarnings are identity-derived; their numeric fields are projections
// only and must remain zero in RuntimeContribution.Values. Missing-file classifications
// are owned by Inventory.
type RuntimeValues struct {
	NamespaceObjectCount             uint64
	HeaderIndexEntries               uint64
	DirectoryEntryCount              uint64
	SymlinkTargetBytes               uint64
	StripeCacheEntries               uint64
	StripeCacheDataBytes             uint64
	ZeroStripeRangeCount             uint64
	StripeCacheLockEntries           uint64
	DeletionQueueEntries             uint64
	CleanupCandidateCount            uint64
	CleanupCandidateFileCount        uint64
	CleanupCandidateFileBytes        uint64
	CleanupCandidateReclaimableBytes uint64
	WritebackQueueEntries            uint64
	ProtectedObjectEntries           uint64
	InitializationWarnings           uint64
}

// RuntimeAggregate combines runtime-owned gauges with inventory-owned Missing
// classifications for the public GetMetrics response.
type RuntimeAggregate struct {
	RuntimeValues
	RecoverableMissingFiles   uint64
	UnrecoverableMissingFiles uint64
}

// SymlinkTargetIdentity is one loaded Symlink target in the Namespace bootstrap snapshot.
type SymlinkTargetIdentity struct {
	ObjectID    shared.ObjectID
	TargetBytes uint64
}

// WritebackQueueEntryIdentity is one FIFO notification occurrence.
type WritebackQueueEntryIdentity struct {
	QueueEntryID uint64
	ObjectID     shared.ObjectID
}

// InitializationWarningIdentity is one distinct diagnostic warning attached to an Object.
type InitializationWarningIdentity struct {
	ObjectID shared.ObjectID
	Reason   string
}

// RuntimeContribution is the bootstrap container for one source's initial state.
// Runtime mutations are represented by source identity events, not contribution patches.
type RuntimeContribution struct {
	SourceID                          string
	Values                            RuntimeValues
	StripeCacheEntries                []StripeCacheEntryIdentity
	StripeCacheLockIdentities         []StripeCacheLockIdentity
	CleanupCandidateFiles             []CleanupCandidateFileIdentity
	NamespaceObjectIDs                []shared.ObjectID
	NamespaceObjects                  []NamespaceObjectState
	HeaderIndexObjectIDs              []shared.ObjectID
	DirectoryEntries                  []DirectoryEntryIdentity
	SymlinkTargets                    []SymlinkTargetIdentity
	ProtectedObjectIDs                []shared.ObjectID
	InitializationWarnings            []InitializationWarningIdentity
	DeletionQueueObjectIDs            []shared.ObjectID
	WritebackQueueEntries             []WritebackQueueEntryIdentity
	ZeroStripeRanges                  []ZeroStripeRangeIdentity
	NamespaceIdentitySnapshotComplete bool
}

// RuntimeInitialState is the runtime half of the single-revision initial state.
type RuntimeInitialState struct {
	SourceSnapshotComplete bool
	SourceRevision         uint64
	AppliedRevision        uint64
	Contributions          []RuntimeContribution
	InventoryAggregate     InventoryMetrics
	Aggregate              RuntimeAggregate
}
