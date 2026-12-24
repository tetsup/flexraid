package metrics

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

// EventKind identifies a fact accepted by the Metrics event queue.
type EventKind string

const (
	// MetricsEventKind: runtime-contribution-replaced
	EventRuntimeContributionChanged EventKind = "runtime-contribution-replaced"
	// MetricsEventKind: physical-file-created
	EventPhysicalFileCreated EventKind = "physical-file-created"
	// MetricsEventKind: physical-file-removed-present
	EventPhysicalFileRemovedPresent EventKind = "physical-file-removed-present"
	// MetricsEventKind: physical-file-removed-missing
	EventPhysicalFileRemovedMissing EventKind = "physical-file-removed-missing"
	// MetricsEventKind: physical-file-read-failed
	EventPhysicalFileReadFailed EventKind = "physical-file-read-failed"
	// MetricsEventKind: physical-file-restored
	EventPhysicalFileRestored EventKind = "physical-file-restored"
	// MetricsEventKind: namespace-unlinked
	EventNamespaceUnlinked EventKind = "namespace-unlinked"
	// MetricsEventKind: operation-completed
	EventOperationCompleted EventKind = "operation-completed"
	// MetricsEventKind: read-error-observed
	EventReadErrorObserved EventKind = "read-error-observed"
	// MetricsEventKind: domain-operation-completed
	EventDomainOperationCompleted EventKind = "domain-operation-completed"
	// MetricsEventKind: domain-operation-baseline-initialized
	EventDomainOperationBaselineInitialized EventKind = "domain-operation-baseline-initialized"
	// MetricsEventKind: io-read-error-file-observed
	EventIOReadErrorFileObserved EventKind = "io-read-error-file-observed"
	// MetricsEventKind: distribution-chunk-operation-completed
	EventDistributionChunkCompleted EventKind = "distribution-chunk-operation-completed"
	// MetricsEventKind: distribution-chunk-baseline-initialized
	EventDistributionChunkBaselineInitialized EventKind = "distribution-chunk-baseline-initialized"
	// MetricsEventKind: distribution-recovery-baseline-initialized
	EventDistributionRecoveryBaselineInitialized EventKind = "distribution-recovery-baseline-initialized"
	// MetricsEventKind: distribution-integrity-error-observed
	EventDistributionIntegrityError EventKind = "distribution-integrity-error-observed"
	// MetricsEventKind: distribution-recovery-completed
	EventDistributionRecoveryCompleted EventKind = "distribution-recovery-completed"
	// MetricsEventKind: distribution-cache-contribution-replaced
	EventDistributionCacheContributionReplaced EventKind = "distribution-cache-contribution-replaced"
	// MetricsEventKind: distribution-stripe-summary-contribution-replaced
	EventDistributionStripeContributionReplaced EventKind = "distribution-stripe-summary-contribution-replaced"
)

type DiagnosticDomain string

const (
	DomainOrchestration DiagnosticDomain = "Orchestration"
	DomainDistribution  DiagnosticDomain = "Distribution"
	DomainIO            DiagnosticDomain = "IO"
	DomainManagement    DiagnosticDomain = "Management"
)

func (domain DiagnosticDomain) valid() bool {
	switch domain {
	case DomainOrchestration, DomainDistribution, DomainIO, DomainManagement:
		return true
	default:
		return false
	}
}

// DomainOperationCompleted is the common operation observation for every
// diagnostic domain. Control state is deliberately not represented here.
type DomainOperationCompleted struct {
	Domain         DiagnosticDomain
	Name           string
	DriveID        string
	Duration       time.Duration
	Success        bool
	ErrorType      string
	ReadErrorCount uint64
}

func (DomainOperationCompleted) Kind() EventKind { return EventDomainOperationCompleted }
func (DomainOperationCompleted) metricsEvent()   {}
func (event DomainOperationCompleted) Validate() error {
	if !event.Domain.valid() || !validDomainOperationName(event.Domain, event.Name) || event.Duration < 0 {
		return errors.New("invalid domain operation metrics event")
	}
	if event.Success && event.ErrorType != "" {
		return errors.New("successful domain operation cannot have an error type")
	}
	if !event.Success && event.ErrorType == "" {
		return errors.New("failed domain operation requires an error type")
	}
	if event.Domain == DomainIO && event.DriveID == "" {
		return errors.New("IO operation requires a drive identity")
	}
	if event.Domain != DomainIO && (event.ReadErrorCount != 0 || event.DriveID != "") {
		return errors.New("drive identity and read error count are only valid for IO operations")
	}
	return nil
}

// DomainOperationBaseline seeds a reducer from a layer's pre-connection
// in-memory counters. It is accepted only before the first event for that key.
type DomainOperationBaseline struct {
	Domain         DiagnosticDomain
	Name           string
	DriveID        string
	SuccessCount   uint64
	FailureCount   uint64
	ReadErrorCount uint64
	TotalDuration  time.Duration
	MinDuration    time.Duration
	MaxDuration    time.Duration
	Recent         []DomainOperationSample
}
type DomainOperationSample struct {
	Success        bool
	Duration       time.Duration
	ReadErrorCount uint64
}

// MetricsEventContract: domain-operation-baseline-initialized
func (DomainOperationBaseline) Kind() EventKind { return EventDomainOperationBaselineInitialized }
func (DomainOperationBaseline) metricsEvent()   {}
func (event DomainOperationBaseline) Validate() error {
	if (event.Domain != DomainIO && event.Domain != DomainManagement && event.Domain != DomainDistribution) || !validDomainOperationName(event.Domain, event.Name) || event.TotalDuration < 0 || event.MinDuration < 0 || event.MaxDuration < event.MinDuration || len(event.Recent) > 1000 {
		return fmt.Errorf("invalid domain operation baseline %s/%s: total=%s min=%s max=%s recent=%d", event.Domain, event.Name, event.TotalDuration, event.MinDuration, event.MaxDuration, len(event.Recent))
	}
	if (event.Domain == DomainIO && event.DriveID == "") || (event.Domain != DomainIO && (event.DriveID != "" || event.ReadErrorCount != 0)) {
		return fmt.Errorf("invalid domain operation baseline identity %s/%s drive=%q readErrors=%d", event.Domain, event.Name, event.DriveID, event.ReadErrorCount)
	}
	for _, sample := range event.Recent {
		if sample.Duration < 0 {
			return errors.New("invalid baseline sample duration")
		}
	}
	return nil
}

func validDomainOperationName(domain DiagnosticDomain, name string) bool {
	switch domain {
	case DomainOrchestration:
		return false
	case DomainDistribution:
		switch name {
		case "ReadStripe", "WriteStripe", "WriteStripeSet", "DeleteObject", "ListObjects", "GetStripeInfo", "ListStripeInfos", "SyncObject", "GetCapacity", "ListObjectPhysicalVersions", "CleanupPhysicalVersion", "ObjectDriveIndexes", "EvictChunkPayloadCache":
			return true
		}
	case DomainIO:
		switch name {
		case "Read", "Write", "Delete", "ListChunks", "ScanHeaders", "Preserve", "Sync":
			return true
		}
	case DomainManagement:
		switch name {
		case "BackgroundDispatch", "Cleanup", "Create", "EvictCleanStripeCache", "Flush", "Fsync", "GetAttr", "GetDetailedStatus", "GetStatus", "Inspect", "Link", "Lookup", "Mkdir", "Open", "OrchestrationCleanup", "OrchestrationWriteback", "Read", "ReadDir", "ReadLink", "Release", "Rename", "Rmdir", "SetAttr", "StatFs", "Symlink", "Truncate", "Unlink", "Write":
			return true
		}
	}
	return false
}

// IOReadErrorFileObserved records one classified physical FileKey failure.
// Repeated observations increase occurrences but not the unique FileKey count.
type IOReadErrorFileObserved struct {
	Operation       string
	DriveID         string
	FileKey         storage.FileKey
	OccurrenceCount uint64
}

func (IOReadErrorFileObserved) Kind() EventKind { return EventIOReadErrorFileObserved }
func (IOReadErrorFileObserved) metricsEvent()   {}
func (event IOReadErrorFileObserved) Validate() error {
	if !validDomainOperationName(DomainIO, event.Operation) || event.DriveID == "" || validateObjectID(event.FileKey.ObjectID) != nil {
		return errors.New("invalid IO read-error FileKey event")
	}
	if _, err := event.FileKey.LayoutID.String(); err != nil {
		return errors.New("invalid IO read-error FileKey layout")
	}
	return nil
}

type DistributionCacheContribution struct {
	ObjectIndexEntries  uint64
	StripeIndexEntries  uint64
	VersionIndexEntries uint64
	OrphanChunkEntries  uint64
	StripeLockEntries   uint64
	CachedChunkCount    uint64
	CachedChunkBytes    uint64
}
type DistributionStripeContribution struct {
	ObjectCount               uint64
	StripeCount               uint64
	RecoverableStripeCount    uint64
	UnrecoverableStripeCount  uint64
	CorruptedStripeCount      uint64
	RecoverableVersionCount   uint64
	UnrecoverableVersionCount uint64
	IncompleteVersionCount    uint64
	MissingChunkCount         uint64
	OrphanChunkCount          uint64
}
type DistributionCacheContributionChanged struct {
	SourceID     string
	Contribution DistributionCacheContribution
}

func (DistributionCacheContributionChanged) Kind() EventKind {
	return EventDistributionCacheContributionReplaced
}
func (DistributionCacheContributionChanged) metricsEvent() {}
func (event DistributionCacheContributionChanged) Validate() error {
	if event.SourceID == "" {
		return errors.New("Distribution cache contribution source is required")
	}
	return nil
}

type DistributionStripeContributionChanged struct {
	SourceID     string
	Contribution DistributionStripeContribution
}

func (DistributionStripeContributionChanged) Kind() EventKind {
	return EventDistributionStripeContributionReplaced
}
func (DistributionStripeContributionChanged) metricsEvent() {}
func (event DistributionStripeContributionChanged) Validate() error {
	if event.SourceID == "" {
		return errors.New("Distribution stripe contribution source is required")
	}
	return nil
}

type DistributionChunkOperation string

const (
	DistributionChunkRead     DistributionChunkOperation = "Read"
	DistributionChunkWrite    DistributionChunkOperation = "Write"
	DistributionChunkDelete   DistributionChunkOperation = "Delete"
	DistributionChunkPreserve DistributionChunkOperation = "Preserve"
	DistributionChunkSync     DistributionChunkOperation = "Sync"
)

type DistributionChunkOperationCompleted struct {
	Operation DistributionChunkOperation
	Success   bool
}

func (DistributionChunkOperationCompleted) Kind() EventKind { return EventDistributionChunkCompleted }
func (DistributionChunkOperationCompleted) metricsEvent()   {}
func (event DistributionChunkOperationCompleted) Validate() error {
	switch event.Operation {
	case DistributionChunkRead, DistributionChunkWrite, DistributionChunkDelete, DistributionChunkPreserve, DistributionChunkSync:
		return nil
	}
	return errors.New("invalid Distribution chunk operation")
}

type DistributionChunkBaselineInitialized struct {
	Operation    DistributionChunkOperation
	SuccessCount uint64
	FailureCount uint64
	Recent       []bool
}

func (DistributionChunkBaselineInitialized) Kind() EventKind {
	return EventDistributionChunkBaselineInitialized
}
func (DistributionChunkBaselineInitialized) metricsEvent() {}
func (event DistributionChunkBaselineInitialized) Validate() error {
	if (event.Operation != DistributionChunkRead && event.Operation != DistributionChunkWrite && event.Operation != DistributionChunkDelete && event.Operation != DistributionChunkPreserve && event.Operation != DistributionChunkSync) || len(event.Recent) > 1000 || event.SuccessCount > ^uint64(0)-event.FailureCount || event.SuccessCount+event.FailureCount < uint64(len(event.Recent)) {
		return errors.New("invalid Distribution chunk baseline")
	}
	return nil
}

type DistributionRecoveryBaselineInitialized struct {
	SuccessCount uint64
	FailureCount uint64
}

func (DistributionRecoveryBaselineInitialized) Kind() EventKind {
	return EventDistributionRecoveryBaselineInitialized
}
func (DistributionRecoveryBaselineInitialized) metricsEvent() {}
func (event DistributionRecoveryBaselineInitialized) Validate() error {
	if event.SuccessCount > ^uint64(0)-event.FailureCount {
		return errors.New("invalid Distribution recovery baseline")
	}
	return nil
}

type DistributionIntegrityErrorObserved struct{ Count uint64 }

func (DistributionIntegrityErrorObserved) Kind() EventKind { return EventDistributionIntegrityError }
func (DistributionIntegrityErrorObserved) metricsEvent()   {}
func (event DistributionIntegrityErrorObserved) Validate() error {
	if event.Count == 0 {
		return errors.New("integrity error count must be positive")
	}
	return nil
}

type DistributionRecoveryCompleted struct{ Success bool }

func (DistributionRecoveryCompleted) Kind() EventKind { return EventDistributionRecoveryCompleted }
func (DistributionRecoveryCompleted) metricsEvent()   {}
func (DistributionRecoveryCompleted) Validate() error { return nil }

// MutationID identifies a state mutation described by the CUE event contract.
type MutationID string

const (
	MutationNamespaceObjectCreatedRemoved MutationID = "namespace-object-created-removed"
	MutationDirectoryEntryAddedRemoved    MutationID = "directory-entry-added-removed"
	MutationSymlinkTargetChanged          MutationID = "symlink-target-changed"
	MutationStripeCacheEntryChanged       MutationID = "stripe-cache-entry-changed"
	MutationZeroRangeChanged              MutationID = "zero-range-changed"
	MutationCacheLockChanged              MutationID = "cache-lock-changed"
	MutationDeletionQueueChanged          MutationID = "deletion-queue-changed"
	MutationCleanupCandidateChanged       MutationID = "cleanup-candidate-changed"
	MutationWritebackQueueChanged         MutationID = "writeback-queue-changed"
	MutationProtectedObjectChanged        MutationID = "protected-object-changed"
	MutationInitializationWarningChanged  MutationID = "initialization-warning-changed"
	MutationPhysicalFileCreated           MutationID = "physical-file-created"
	MutationPhysicalFileRemovedPresent    MutationID = "physical-file-removed-present"
	MutationPhysicalFileRemovedMissing    MutationID = "physical-file-removed-missing"
	MutationPhysicalFileReadFailed        MutationID = "physical-file-read-failed"
	MutationPhysicalFileRestored          MutationID = "physical-file-restored"
	MutationNamespaceUnlinked             MutationID = "namespace-unlinked"
)

// Event is a closed set of facts that Control can publish to Metrics.
// Event identity and revision are envelope metadata assigned by Metrics,
// not assembled by Control.
type Event interface {
	Kind() EventKind
	metricsEvent()
}

// ValidatableEvent exposes payload validation before queue acceptance.
type ValidatableEvent interface {
	Event
	Validate() error
}

// RuntimeContributionEvent carries the changed fields for one stable source.
// The reducer retains the previous complete source contribution and computes
// the delta; publishers do not read or calculate the old contribution.
type RuntimeContributionEvent interface {
	Event
	MutationID() MutationID
	SourceID() string
}

// InventoryMutationEvent changes the physical inventory owned by Metrics.
type InventoryMutationEvent interface {
	Event
	MutationID() MutationID
}

// Publisher accepts an event into the Metrics-owned queue. Publish returns
// after queue insertion; it must not wait for aggregation or aggregate updates.
// Context cancellation applies only before acceptance; accepted events remain queued.
// The queue owns stable event identity and a globally monotonic revision.
type Publisher interface {
	Publish(context.Context, Event) error
}

// SnapshotProvider exposes a detached view of the same reducer that accepts
// events. Layer GetMetrics methods use it instead of consulting local collectors.
type SnapshotProvider interface {
	GetSnapshot() (MetricsSnapshot, error)
}
type DistributionAggregateProvider interface {
	GetDistributionAggregate() (DistributionAggregate, error)
}
type DomainMetricsProvider interface {
	GetDomainOperations(DiagnosticDomain, string) (map[string]DomainOperationMetrics, error)
}
type DistributionMetricsProvider interface {
	GetDistributionMetrics() (DistributionDomainMetrics, error)
}

type NamespaceObjectContribution struct {
	NamespaceObjectCount uint64
	HeaderIndexEntries   uint64
}

// MetricsMutation: namespace-object-created-removed
type NamespaceObjectContributionChanged struct {
	Contribution NamespaceObjectContribution
}

func (NamespaceObjectContributionChanged) Kind() EventKind { return EventRuntimeContributionChanged }
func (NamespaceObjectContributionChanged) MutationID() MutationID {
	return MutationNamespaceObjectCreatedRemoved
}
func (NamespaceObjectContributionChanged) SourceID() string { return "namespace" }
func (NamespaceObjectContributionChanged) metricsEvent()    {}
func (NamespaceObjectContributionChanged) Validate() error  { return nil }

type DirectoryEntryContribution struct {
	DirectoryEntryCount uint64
}

// MetricsMutation: directory-entry-added-removed
type DirectoryEntryContributionChanged struct {
	Contribution DirectoryEntryContribution
}

func (DirectoryEntryContributionChanged) Kind() EventKind { return EventRuntimeContributionChanged }
func (DirectoryEntryContributionChanged) MutationID() MutationID {
	return MutationDirectoryEntryAddedRemoved
}
func (DirectoryEntryContributionChanged) SourceID() string { return "namespace" }
func (DirectoryEntryContributionChanged) metricsEvent()    {}
func (DirectoryEntryContributionChanged) Validate() error  { return nil }

type SymlinkTargetContribution struct {
	SymlinkTargetBytes uint64
}

// MetricsMutation: symlink-target-changed
type SymlinkTargetContributionChanged struct {
	Contribution SymlinkTargetContribution
}

func (SymlinkTargetContributionChanged) Kind() EventKind { return EventRuntimeContributionChanged }
func (SymlinkTargetContributionChanged) MutationID() MutationID {
	return MutationSymlinkTargetChanged
}
func (SymlinkTargetContributionChanged) SourceID() string { return "namespace" }
func (SymlinkTargetContributionChanged) metricsEvent()    {}
func (SymlinkTargetContributionChanged) Validate() error  { return nil }

type StripeCacheContribution struct {
	StripeCacheEntries   uint64
	StripeCacheDataBytes uint64
}

// MetricsMutation: stripe-cache-entry-changed
type StripeCacheContributionChanged struct {
	ObjectID     shared.ObjectID
	Contribution StripeCacheContribution
}

func (StripeCacheContributionChanged) Kind() EventKind { return EventRuntimeContributionChanged }
func (StripeCacheContributionChanged) MutationID() MutationID {
	return MutationStripeCacheEntryChanged
}
func (event StripeCacheContributionChanged) SourceID() string {
	return "file-cache:" + event.ObjectID.String()
}
func (StripeCacheContributionChanged) metricsEvent()         {}
func (event StripeCacheContributionChanged) Validate() error { return validateObjectID(event.ObjectID) }

type ZeroRangeContribution struct {
	ZeroStripeRangeCount uint64
}

// MetricsMutation: zero-range-changed
type ZeroRangeContributionChanged struct {
	ObjectID     shared.ObjectID
	Contribution ZeroRangeContribution
}

func (ZeroRangeContributionChanged) Kind() EventKind        { return EventRuntimeContributionChanged }
func (ZeroRangeContributionChanged) MutationID() MutationID { return MutationZeroRangeChanged }
func (event ZeroRangeContributionChanged) SourceID() string {
	return "file-zero-ranges:" + event.ObjectID.String()
}
func (ZeroRangeContributionChanged) metricsEvent()         {}
func (event ZeroRangeContributionChanged) Validate() error { return validateObjectID(event.ObjectID) }

type CacheLockContribution struct {
	StripeCacheLockEntries uint64
}

// MetricsMutation: cache-lock-changed
type CacheLockContributionChanged struct {
	ObjectID     shared.ObjectID
	Contribution CacheLockContribution
}

func (CacheLockContributionChanged) Kind() EventKind        { return EventRuntimeContributionChanged }
func (CacheLockContributionChanged) MutationID() MutationID { return MutationCacheLockChanged }
func (event CacheLockContributionChanged) SourceID() string {
	return "file-cache-locks:" + event.ObjectID.String()
}
func (CacheLockContributionChanged) metricsEvent()         {}
func (event CacheLockContributionChanged) Validate() error { return validateObjectID(event.ObjectID) }

type DeletionQueueContribution struct {
	DeletionQueueEntries uint64
}

// MetricsMutation: deletion-queue-changed
type DeletionQueueContributionChanged struct {
	Contribution DeletionQueueContribution
}

func (DeletionQueueContributionChanged) Kind() EventKind        { return EventRuntimeContributionChanged }
func (DeletionQueueContributionChanged) MutationID() MutationID { return MutationDeletionQueueChanged }
func (DeletionQueueContributionChanged) SourceID() string       { return "deletion-queue" }
func (DeletionQueueContributionChanged) metricsEvent()          {}
func (DeletionQueueContributionChanged) Validate() error        { return nil }

type CleanupCandidateContribution struct {
	CleanupCandidateCount            uint64
	CleanupCandidateFileCount        uint64
	CleanupCandidateFileBytes        uint64
	CleanupCandidateReclaimableBytes uint64
}

// CleanupMethod values mirror the public semantic values in the CUE contract.
type CleanupMethod uint8

const (
	CleanupMethodDeleteOldVersion CleanupMethod = 1
	CleanupMethodPreserveAbnormal CleanupMethod = 2
)

type CleanupCandidate struct {
	Method           CleanupMethod
	DriveIndex       int
	FileCount        uint64
	FileBytes        uint64
	ReclaimableBytes uint64
}

// MetricsMutation: cleanup-candidate-changed
type CleanupCandidateContributionChanged struct {
	Contribution      CleanupCandidateContribution
	CleanupCandidates []CleanupCandidate
}

func (CleanupCandidateContributionChanged) Kind() EventKind { return EventRuntimeContributionChanged }
func (CleanupCandidateContributionChanged) MutationID() MutationID {
	return MutationCleanupCandidateChanged
}
func (CleanupCandidateContributionChanged) SourceID() string { return "cleanup-candidates" }
func (CleanupCandidateContributionChanged) metricsEvent()    {}

type WritebackQueueContribution struct {
	WritebackQueueEntries uint64
}

// MetricsMutation: writeback-queue-changed
type WritebackQueueContributionChanged struct {
	Contribution WritebackQueueContribution
}

func (WritebackQueueContributionChanged) Kind() EventKind { return EventRuntimeContributionChanged }
func (WritebackQueueContributionChanged) MutationID() MutationID {
	return MutationWritebackQueueChanged
}
func (WritebackQueueContributionChanged) SourceID() string { return "writeback-queue" }
func (WritebackQueueContributionChanged) metricsEvent()    {}
func (WritebackQueueContributionChanged) Validate() error  { return nil }

type ProtectedObjectContribution struct {
	ProtectedObjectEntries uint64
}

// MetricsMutation: protected-object-changed
type ProtectedObjectContributionChanged struct {
	Contribution ProtectedObjectContribution
}

func (ProtectedObjectContributionChanged) Kind() EventKind { return EventRuntimeContributionChanged }
func (ProtectedObjectContributionChanged) MutationID() MutationID {
	return MutationProtectedObjectChanged
}
func (ProtectedObjectContributionChanged) SourceID() string { return "protected-objects" }
func (ProtectedObjectContributionChanged) metricsEvent()    {}
func (ProtectedObjectContributionChanged) Validate() error  { return nil }

type InitializationWarningContribution struct {
	InitializationWarnings uint64
}

// MetricsMutation: initialization-warning-changed
type InitializationWarningContributionChanged struct {
	Contribution InitializationWarningContribution
}

func (InitializationWarningContributionChanged) Kind() EventKind {
	return EventRuntimeContributionChanged
}
func (InitializationWarningContributionChanged) MutationID() MutationID {
	return MutationInitializationWarningChanged
}
func (InitializationWarningContributionChanged) SourceID() string { return "initialization-warnings" }
func (InitializationWarningContributionChanged) metricsEvent()    {}
func (InitializationWarningContributionChanged) Validate() error  { return nil }

// MetricsInventoryMutation: physical-file-created
// PhysicalFileCreated reports a newly committed physical chunk file.
type PhysicalFileCreated struct {
	FileKey storage.FileKey
}

func (PhysicalFileCreated) Kind() EventKind        { return EventPhysicalFileCreated }
func (PhysicalFileCreated) MutationID() MutationID { return MutationPhysicalFileCreated }
func (PhysicalFileCreated) metricsEvent()          {}

// MetricsInventoryMutation: physical-file-removed-present
// PhysicalFileRemoved reports deletion of a registered file that was not
// previously classified as missing.
type PhysicalFileRemoved struct {
	FileKey storage.FileKey
}

func (PhysicalFileRemoved) Kind() EventKind        { return EventPhysicalFileRemovedPresent }
func (PhysicalFileRemoved) MutationID() MutationID { return MutationPhysicalFileRemovedPresent }
func (PhysicalFileRemoved) metricsEvent()          {}

// MetricsInventoryMutation: physical-file-removed-missing
// PhysicalFileRemovedMissing reports deletion of a registered file that was
// already classified as missing.
type PhysicalFileRemovedMissing struct {
	FileKey storage.FileKey
}

func (PhysicalFileRemovedMissing) Kind() EventKind        { return EventPhysicalFileRemovedMissing }
func (PhysicalFileRemovedMissing) MutationID() MutationID { return MutationPhysicalFileRemovedMissing }
func (PhysicalFileRemovedMissing) metricsEvent()          {}

// MetricsInventoryMutation: physical-file-read-failed
// PhysicalFileMissingConfirmed reports confirmed physical absence discovered by a
// normal read. Transient I/O errors and decode failures alone are not this event.
type PhysicalFileMissingConfirmed struct {
	FileKey storage.FileKey
}

func (PhysicalFileMissingConfirmed) Kind() EventKind        { return EventPhysicalFileReadFailed }
func (PhysicalFileMissingConfirmed) MutationID() MutationID { return MutationPhysicalFileReadFailed }
func (PhysicalFileMissingConfirmed) metricsEvent()          {}

// MetricsInventoryMutation: physical-file-restored
// PhysicalFileRestored reports a committed repair or replacement of a
// previously missing physical chunk file.
type PhysicalFileRestored struct {
	FileKey storage.FileKey
}

func (PhysicalFileRestored) Kind() EventKind        { return EventPhysicalFileRestored }
func (PhysicalFileRestored) MutationID() MutationID { return MutationPhysicalFileRestored }
func (PhysicalFileRestored) metricsEvent()          {}

// MetricsInventoryMutation: namespace-unlinked
// NamespaceUnlinked reports a namespace reachability change. It does not
// imply physical deletion and must not change physical-file inventory.
type NamespaceUnlinked struct {
	ObjectID shared.ObjectID
}

func (NamespaceUnlinked) Kind() EventKind        { return EventNamespaceUnlinked }
func (NamespaceUnlinked) MutationID() MutationID { return MutationNamespaceUnlinked }
func (NamespaceUnlinked) metricsEvent()          {}

// OperationName is the closed set of operation metrics exposed by GetMetrics.
type OperationName string

const (
	OperationCreate                    OperationName = "Create"
	OperationMkdir                     OperationName = "Mkdir"
	OperationSymlink                   OperationName = "Symlink"
	OperationLink                      OperationName = "Link"
	OperationUnlink                    OperationName = "Unlink"
	OperationRmdir                     OperationName = "Rmdir"
	OperationRename                    OperationName = "Rename"
	OperationLookup                    OperationName = "Lookup"
	OperationGetAttr                   OperationName = "GetAttr"
	OperationReadDir                   OperationName = "ReadDir"
	OperationOpen                      OperationName = "Open"
	OperationRelease                   OperationName = "Release"
	OperationRead                      OperationName = "Read"
	OperationWrite                     OperationName = "Write"
	OperationTruncate                  OperationName = "Truncate"
	OperationSetAttr                   OperationName = "SetAttr"
	OperationReadLink                  OperationName = "ReadLink"
	OperationFlush                     OperationName = "Flush"
	OperationFsync                     OperationName = "Fsync"
	OperationStatFs                    OperationName = "StatFs"
	OperationCleanup                   OperationName = "Cleanup"
	OperationInspectNamespace          OperationName = "InspectNamespace"
	OperationGetMetrics                OperationName = "GetMetrics"
	OperationStartCleanupWorker        OperationName = "StartCleanupWorker"
	OperationStopCleanupWorker         OperationName = "StopCleanupWorker"
	OperationSetCleanupPermissionStore OperationName = "SetCleanupPermissionStore"
	OperationWritebackNext             OperationName = "WritebackNext"
	OperationEvictCleanStripeCache     OperationName = "EvictCleanStripeCache"
)

// MetricsEventContract: operation-completed
type OperationCompleted struct {
	Name      OperationName // operationName in the CUE payload
	Duration  time.Duration // durationNanos in the CUE payload
	Success   bool
	ErrorType string
}

func (OperationCompleted) Kind() EventKind { return EventOperationCompleted }
func (OperationCompleted) metricsEvent()   {}

func (event OperationCompleted) Validate() error {
	if !validOperationName(event.Name) || event.Duration < 0 {
		return errors.New("invalid operation metrics event")
	}
	if event.Success && event.ErrorType != "" {
		return errors.New("successful operation cannot have an error type")
	}
	if !event.Success && event.ErrorType == "" {
		return errors.New("failed operation requires an error type")
	}
	return nil
}

func validOperationName(name OperationName) bool {
	switch name {
	case OperationCreate, OperationMkdir, OperationSymlink, OperationLink, OperationUnlink,
		OperationRmdir, OperationRename, OperationLookup, OperationGetAttr, OperationReadDir,
		OperationOpen, OperationRelease, OperationRead, OperationWrite, OperationTruncate,
		OperationSetAttr, OperationReadLink, OperationFlush, OperationFsync, OperationStatFs,
		OperationCleanup, OperationInspectNamespace, OperationGetMetrics, OperationStartCleanupWorker,
		OperationStopCleanupWorker, OperationSetCleanupPermissionStore, OperationWritebackNext,
		OperationEvictCleanStripeCache:
		return true
	default:
		return false
	}
}

// MetricsEventContract: read-error-observed
type ReadErrorObserved struct {
	ObjectID  shared.ObjectID
	ErrorType string
}

func (ReadErrorObserved) Kind() EventKind { return EventReadErrorObserved }
func (ReadErrorObserved) metricsEvent()   {}

func (event ReadErrorObserved) Validate() error {
	if validateObjectID(event.ObjectID) != nil || event.ErrorType == "" ||
		event.ErrorType == "context_canceled" || event.ErrorType == "deadline_exceeded" {
		return errors.New("invalid read-error metrics event")
	}
	return nil
}

func validateObjectID(objectID shared.ObjectID) error {
	_, err := objectID.MarshalBinary()
	return err
}

func (event CleanupCandidateContributionChanged) Validate() error {
	var fileCount, fileBytes, reclaimableBytes uint64
	for _, candidate := range event.CleanupCandidates {
		if candidate.Method != CleanupMethodDeleteOldVersion && candidate.Method != CleanupMethodPreserveAbnormal {
			return errors.New("invalid cleanup candidate method")
		}
		if candidate.DriveIndex < 0 {
			return errors.New("invalid cleanup candidate drive index")
		}
		var ok bool
		if fileCount, ok = addMetricCount(fileCount, candidate.FileCount); !ok {
			return errors.New("cleanup candidate file count overflows")
		}
		if fileBytes, ok = addMetricCount(fileBytes, candidate.FileBytes); !ok {
			return errors.New("cleanup candidate file bytes overflow")
		}
		if reclaimableBytes, ok = addMetricCount(reclaimableBytes, candidate.ReclaimableBytes); !ok {
			return errors.New("cleanup candidate reclaimable bytes overflow")
		}
	}
	contribution := event.Contribution
	if contribution.CleanupCandidateCount == 0 && len(event.CleanupCandidates) != 0 || contribution.CleanupCandidateCount > 0 && len(event.CleanupCandidates) == 0 {
		return errors.New("cleanup candidate count does not match detail presence")
	}
	if contribution.CleanupCandidateFileCount != fileCount ||
		contribution.CleanupCandidateFileBytes != fileBytes ||
		contribution.CleanupCandidateReclaimableBytes != reclaimableBytes {
		return errors.New("cleanup candidate summary does not match candidate details")
	}
	return nil
}

func addMetricCount(current, next uint64) (uint64, bool) {
	if ^uint64(0)-current < next {
		return 0, false
	}
	return current + next, true
}

func (event PhysicalFileCreated) Validate() error {
	return validateInventoryFileKey(event.FileKey)
}

func (event PhysicalFileRemoved) Validate() error {
	return validateInventoryFileKey(event.FileKey)
}

func (event PhysicalFileRemovedMissing) Validate() error {
	return validateInventoryFileKey(event.FileKey)
}

func (event PhysicalFileMissingConfirmed) Validate() error {
	return validateInventoryFileKey(event.FileKey)
}

func (event PhysicalFileRestored) Validate() error {
	return validateInventoryFileKey(event.FileKey)
}

func (event NamespaceUnlinked) Validate() error {
	return validateObjectID(event.ObjectID)
}
