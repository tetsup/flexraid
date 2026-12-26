package metrics

import "github.com/tetsup/flexraid/pkg/shared"

// RuntimeValues is the complete source contribution for Orchestration-owned
// runtime gauges. Missing-file classifications are owned by Inventory.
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

// RuntimeContribution is one source's complete retained runtime contribution.
// Runtime event payloads patch only the fields owned by their MutationID.
type RuntimeContribution struct {
	SourceID                          string
	Values                            RuntimeValues
	CleanupCandidates                 []CleanupCandidate
	NamespaceObjectIDs                []shared.ObjectID
	HeaderIndexObjectIDs              []shared.ObjectID
	DirectoryEntries                  []DirectoryEntryIdentity
	SymlinkTargets                    []SymlinkTargetIdentity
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

// ContributionDelta records the reducer's old and new complete source values
// after applying one typed event patch.
type ContributionDelta struct {
	EventID                   string
	Revision                  uint64
	MutationID                MutationID
	SourceID                  string
	DeliveryCount             uint64
	EffectiveApplicationCount uint8
	Before                    RuntimeValues
	After                     RuntimeValues
}
