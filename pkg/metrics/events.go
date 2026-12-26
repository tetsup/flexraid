package metrics

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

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
	// MetricsEventKind: io-read-error-file-observed
	EventIOReadErrorFileObserved EventKind = "io-read-error-file-observed"
	// MetricsEventKind: distribution-chunk-operation-completed
	EventDistributionChunkCompleted EventKind = "distribution-chunk-operation-completed"
	// MetricsEventKind: distribution-integrity-error-observed
	EventDistributionIntegrityError EventKind = "distribution-integrity-error-observed"
	// MetricsEventKind: distribution-recovery-completed
	EventDistributionRecoveryCompleted EventKind = "distribution-recovery-completed"
	// MetricsEventKind: distribution-stripe-lock-count-changed
	EventDistributionStripeLockCountChanged EventKind = "distribution-stripe-lock-count-changed"
	// MetricsEventKind: distribution-orphan-changed
	EventDistributionOrphanChanged EventKind = "distribution-orphan-changed"
	// MetricsEventKind: distribution-current-stripe-changed
	EventDistributionCurrentStripeChanged EventKind = "distribution-current-stripe-changed"
	// MetricsEventKind: distribution-object-index-changed
	EventDistributionObjectIndexChanged EventKind = "distribution-object-index-changed"
	// MetricsEventKind: orchestration-object-membership-changed
	EventOrchestrationObjectMembershipChanged EventKind = "orchestration-object-membership-changed"
	// MetricsEventKind: orchestration-header-membership-changed
	EventOrchestrationHeaderMembershipChanged EventKind = "orchestration-header-membership-changed"
	// MetricsEventKind: orchestration-directory-entry-changed
	EventOrchestrationDirectoryEntryChanged EventKind = "orchestration-directory-entry-changed"
	// MetricsEventKind: orchestration-symlink-target-changed
	EventOrchestrationSymlinkTargetChanged EventKind = "orchestration-symlink-target-changed"
	// MetricsEventKind: orchestration-zero-stripe-range-changed
	EventOrchestrationZeroStripeRangeChanged EventKind = "orchestration-zero-stripe-range-changed"
	// MetricsEventKind: orchestration-protected-object-changed
	EventOrchestrationProtectedObjectChanged EventKind = "orchestration-protected-object-changed"
	// MetricsEventKind: orchestration-initialization-warning-changed
	EventOrchestrationInitializationWarningChanged EventKind = "orchestration-initialization-warning-changed"
	// MetricsEventKind: orchestration-deletion-queue-entry-changed
	EventOrchestrationDeletionQueueEntryChanged EventKind = "orchestration-deletion-queue-entry-changed"
	// MetricsEventKind: orchestration-writeback-queue-entry-changed
	EventOrchestrationWritebackQueueEntryChanged EventKind = "orchestration-writeback-queue-entry-changed"
	// MetricsEventKind: distribution-version-membership-changed
	EventDistributionVersionMembershipChanged EventKind = "distribution-version-membership-changed"
	// MetricsEventKind: distribution-chunk-cache-residency-changed
	EventDistributionChunkCacheResidencyChanged EventKind = "distribution-chunk-cache-residency-changed"
	// MetricsEventKind: distribution-version-state-changed
	EventDistributionVersionStateChanged EventKind = "distribution-version-state-changed"
	// MetricsEventKind: distribution-version-chunk-changed
	EventDistributionVersionChunkChanged EventKind = "distribution-version-chunk-changed"
	// MetricsEventKind: distribution-version-missing-changed
	EventDistributionVersionMissingChanged EventKind = "distribution-version-missing-changed"
	// MetricsEventKind: distribution-version-classification-changed
	EventDistributionVersionClassificationChanged EventKind = "distribution-version-classification-changed"
	// MetricsEventKind: distribution-stripe-classification-changed
	EventDistributionStripeClassificationChanged EventKind = "distribution-stripe-classification-changed"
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

// DistributionStripeLockCountChanged replaces one Object's active Stripe lock count.
// The source emits it on first acquisition / final release, without scanning Object state.
type DistributionStripeLockCountChanged struct {
	ObjectID shared.ObjectID
	Count    uint64
}

// DistributionOrphanChanged records one orphan FileKey membership transition.
type DistributionOrphanChanged struct {
	FileKey    storage.FileKey
	DriveIndex int
	Present    bool
}

// DistributionCurrentStripeChanged records membership in d.objects.
type DistributionCurrentStripeChanged struct {
	ObjectID shared.ObjectID
	StripeID storage.StripeID
	Present  bool
}

// DistributionObjectIndexChanged records membership in d.objects.
type DistributionObjectIndexChanged struct {
	ObjectID shared.ObjectID
	Present  bool
}

// OrchestrationObjectMembershipChanged records one Object map membership fact.
type OrchestrationObjectMembershipChanged struct {
	ObjectID shared.ObjectID
	Present  bool
}

func (OrchestrationObjectMembershipChanged) Kind() EventKind {
	return EventOrchestrationObjectMembershipChanged
}
func (OrchestrationObjectMembershipChanged) metricsEvent() {}
func (event OrchestrationObjectMembershipChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

// DirectoryEntryIdentity identifies one visible Namespace name binding.
type DirectoryEntryIdentity struct {
	ParentID   shared.ObjectID
	Name       string
	ObjectID   shared.ObjectID
	ObjectKind shared.ObjectKind
}

// OrchestrationDirectoryEntryChanged records one parent/name binding transition.
type OrchestrationDirectoryEntryChanged struct {
	DirectoryEntryIdentity
	Present bool
}

func (OrchestrationDirectoryEntryChanged) Kind() EventKind {
	return EventOrchestrationDirectoryEntryChanged
}
func (OrchestrationDirectoryEntryChanged) metricsEvent() {}
func (event OrchestrationDirectoryEntryChanged) Validate() error {
	if err := validateObjectID(event.ParentID); err != nil {
		return err
	}
	if err := validateObjectID(event.ObjectID); err != nil {
		return err
	}
	if event.Name == "" || event.Name == "." || event.Name == ".." || !utf8.ValidString(event.Name) || len(event.Name) > 255 || strings.ContainsAny(event.Name, "/\x00") {
		return fmt.Errorf("%w: invalid Directory entry name", ErrInvalidInventoryEvent)
	}
	if event.ObjectKind < shared.ObjectKind(1) || event.ObjectKind > shared.ObjectKind(4) {
		return fmt.Errorf("%w: invalid Directory entry kind", ErrInvalidInventoryEvent)
	}
	return nil
}

// OrchestrationSymlinkTargetChanged records one Symlink's retained target length.
// TargetBytes is present only when Present is true; removal uses the reducer's
// retained prior length rather than asking the producer to calculate a delta.
type OrchestrationSymlinkTargetChanged struct {
	ObjectID    shared.ObjectID
	TargetBytes uint64
	Present     bool
}

func (OrchestrationSymlinkTargetChanged) Kind() EventKind {
	return EventOrchestrationSymlinkTargetChanged
}
func (OrchestrationSymlinkTargetChanged) metricsEvent() {}
func (event OrchestrationSymlinkTargetChanged) MutationID() MutationID {
	return MutationSymlinkTargetChanged
}
func (event OrchestrationSymlinkTargetChanged) Validate() error {
	if err := validateObjectID(event.ObjectID); err != nil {
		return err
	}
	if event.Present && event.TargetBytes == 0 {
		return fmt.Errorf("%w: Symlink target length must be positive", ErrInvalidInventoryEvent)
	}
	if !event.Present && event.TargetBytes != 0 {
		return fmt.Errorf("%w: Symlink removal cannot carry a replacement length", ErrInvalidInventoryEvent)
	}
	return nil
}

// OrchestrationProtectedObjectChanged records membership in the protected Object set.
// The current Orchestration lifecycle only adds protection; Present=false is supported
// by the reducer for a future explicit release transition.
type OrchestrationProtectedObjectChanged struct {
	ObjectID shared.ObjectID
	Present  bool
}

func (OrchestrationProtectedObjectChanged) Kind() EventKind {
	return EventOrchestrationProtectedObjectChanged
}
func (OrchestrationProtectedObjectChanged) metricsEvent() {}
func (OrchestrationProtectedObjectChanged) MutationID() MutationID {
	return MutationProtectedObjectChanged
}
func (OrchestrationProtectedObjectChanged) SourceID() string { return "protected-objects" }
func (event OrchestrationProtectedObjectChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

// OrchestrationInitializationWarningChanged records one (ObjectID, reason) warning identity.
// The current Orchestration lifecycle is append-only; Present=false is supported for a
// future explicit warning-resolution transition, but no current owner emits one.
type OrchestrationInitializationWarningChanged struct {
	ObjectID shared.ObjectID
	Reason   string
	Present  bool
}

func (OrchestrationInitializationWarningChanged) Kind() EventKind {
	return EventOrchestrationInitializationWarningChanged
}
func (OrchestrationInitializationWarningChanged) metricsEvent() {}
func (OrchestrationInitializationWarningChanged) MutationID() MutationID {
	return MutationInitializationWarningChanged
}
func (OrchestrationInitializationWarningChanged) SourceID() string { return "initialization-warnings" }
func (event OrchestrationInitializationWarningChanged) Validate() error {
	if err := validateObjectID(event.ObjectID); err != nil {
		return err
	}
	if event.Reason == "" || !utf8.ValidString(event.Reason) || len(event.Reason) > 1024 || strings.ContainsRune(event.Reason, '\x00') {
		return fmt.Errorf("%w: invalid initialization warning reason", ErrInvalidInventoryEvent)
	}
	return nil
}

// OrchestrationHeaderMembershipChanged records one Header index membership fact.
type OrchestrationHeaderMembershipChanged struct {
	ObjectID shared.ObjectID
	Present  bool
}

func (OrchestrationHeaderMembershipChanged) Kind() EventKind {
	return EventOrchestrationHeaderMembershipChanged
}
func (OrchestrationHeaderMembershipChanged) metricsEvent() {}
func (event OrchestrationHeaderMembershipChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

// DistributionVersionMembershipChanged records one d.versions Version entry.
type DistributionVersionMembershipChanged struct {
	ObjectID shared.ObjectID
	StripeID storage.StripeID
	Version  storage.StripeVersion
	Present  bool
}

type DistributionChunkCacheSource string

const (
	DistributionChunkCacheCurrent DistributionChunkCacheSource = "current"
	DistributionChunkCacheVersion DistributionChunkCacheSource = "version"
)

// DistributionVersionStateChanged replaces one Version's source metadata.
type DistributionVersionStateChanged struct {
	ObjectID           shared.ObjectID
	StripeID           storage.StripeID
	Version            storage.StripeVersion
	LayoutType         string
	NumChunks          uint8
	ChunkSize          uint32
	TotalLength        uint64
	ExpectedChunkCount uint8
	Invalid            bool
	Recoverable        bool
	Present            bool
}

func (DistributionVersionStateChanged) Kind() EventKind { return EventDistributionVersionStateChanged }
func (DistributionVersionStateChanged) metricsEvent()   {}
func (event DistributionVersionStateChanged) Validate() error {
	if err := validateObjectID(event.ObjectID); err != nil {
		return err
	}
	if (event.LayoutType != "M" && event.LayoutType != "P") || event.NumChunks == 0 || event.ExpectedChunkCount == 0 || event.ExpectedChunkCount > 9 || event.NumChunks > event.ExpectedChunkCount {
		return ErrInvalidInventoryEvent
	}
	return nil
}

// DistributionVersionChunkChanged records one registered chunk identity.
type DistributionVersionChunkChanged struct {
	ObjectID   shared.ObjectID
	StripeID   storage.StripeID
	Version    storage.StripeVersion
	ChunkIndex uint8
	FileKey    storage.FileKey
	Present    bool
	SizeBytes  uint64
}

func (DistributionVersionChunkChanged) Kind() EventKind { return EventDistributionVersionChunkChanged }
func (DistributionVersionChunkChanged) metricsEvent()   {}
func (event DistributionVersionChunkChanged) Validate() error {
	if err := validateObjectID(event.ObjectID); err != nil {
		return err
	}
	if event.FileKey.ObjectID != event.ObjectID || event.FileKey.StripeID != event.StripeID || event.FileKey.StripeVersion != event.Version {
		return ErrInvalidInventoryEvent
	}
	return nil
}

// DistributionVersionMissingChanged records a confirmed missing chunk index.
type DistributionVersionMissingChanged struct {
	ObjectID   shared.ObjectID
	StripeID   storage.StripeID
	Version    storage.StripeVersion
	ChunkIndex uint8
	Missing    bool
}

func (DistributionVersionMissingChanged) Kind() EventKind {
	return EventDistributionVersionMissingChanged
}
func (DistributionVersionMissingChanged) metricsEvent() {}
func (event DistributionVersionMissingChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

// DistributionVersionClassificationChanged replaces a Version's source classification.
type DistributionVersionClassificationChanged struct {
	ObjectID    shared.ObjectID
	StripeID    storage.StripeID
	Version     storage.StripeVersion
	Invalid     bool
	Recoverable bool
}

func (DistributionVersionClassificationChanged) Kind() EventKind {
	return EventDistributionVersionClassificationChanged
}
func (DistributionVersionClassificationChanged) metricsEvent() {}
func (event DistributionVersionClassificationChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

// DistributionStripeClassificationChanged replaces the selected Stripe classification.
type DistributionStripeClassificationChanged struct {
	ObjectID    shared.ObjectID
	StripeID    storage.StripeID
	Version     storage.StripeVersion
	Present     bool
	Recoverable bool
	Corrupted   bool
}

func (DistributionStripeClassificationChanged) Kind() EventKind {
	return EventDistributionStripeClassificationChanged
}
func (DistributionStripeClassificationChanged) metricsEvent() {}
func (event DistributionStripeClassificationChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

// DistributionChunkCacheResidencyChanged records one cached payload slot.
type DistributionChunkCacheResidencyChanged struct {
	ObjectID   shared.ObjectID
	StripeID   storage.StripeID
	Version    storage.StripeVersion
	ChunkIndex uint8
	Source     DistributionChunkCacheSource
	ByteLength uint64
	Present    bool
}

func (DistributionChunkCacheResidencyChanged) Kind() EventKind {
	return EventDistributionChunkCacheResidencyChanged
}
func (DistributionChunkCacheResidencyChanged) metricsEvent() {}
func (event DistributionChunkCacheResidencyChanged) Validate() error {
	if err := validateObjectID(event.ObjectID); err != nil {
		return err
	}
	if event.Source != DistributionChunkCacheCurrent && event.Source != DistributionChunkCacheVersion {
		return ErrInvalidInventoryEvent
	}
	return nil
}

func (DistributionVersionMembershipChanged) Kind() EventKind {
	return EventDistributionVersionMembershipChanged
}
func (DistributionVersionMembershipChanged) metricsEvent() {}
func (event DistributionVersionMembershipChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

func (DistributionObjectIndexChanged) Kind() EventKind { return EventDistributionObjectIndexChanged }
func (DistributionObjectIndexChanged) metricsEvent()   {}
func (event DistributionObjectIndexChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

func (DistributionCurrentStripeChanged) Kind() EventKind {
	return EventDistributionCurrentStripeChanged
}
func (DistributionCurrentStripeChanged) metricsEvent() {}
func (event DistributionCurrentStripeChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

func (DistributionOrphanChanged) Kind() EventKind { return EventDistributionOrphanChanged }
func (DistributionOrphanChanged) metricsEvent()   {}
func (event DistributionOrphanChanged) Validate() error {
	if event.DriveIndex < 0 {
		return errors.New("invalid Distribution orphan drive index")
	}
	// Orphans include FileKeys rejected for malformed Object/Layout metadata.
	// Preserve those identities so diagnostics can report the invalid entry.
	return nil
}

func (DistributionStripeLockCountChanged) Kind() EventKind {
	return EventDistributionStripeLockCountChanged
}
func (DistributionStripeLockCountChanged) metricsEvent() {}
func (event DistributionStripeLockCountChanged) Validate() error {
	return validateObjectID(event.ObjectID)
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
	MutationSymlinkTargetChanged          MutationID = "symlink-target-changed"
	MutationStripeCacheEntryChanged       MutationID = "stripe-cache-entry-changed"
	MutationCacheLockChanged              MutationID = "cache-lock-changed"
	MutationDeletionQueueEntryChanged     MutationID = "deletion-queue-entry-changed"
	MutationCleanupCandidateChanged       MutationID = "cleanup-candidate-changed"
	MutationWritebackQueueEntryChanged    MutationID = "writeback-queue-entry-changed"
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

// ValidatableEvent exposes payload validation at the reducer boundary after queue acceptance.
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
// events. Layer GetMetrics methods read this reducer instead of maintaining layer-local diagnostic state.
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
type DistributionOrphanDetailsProvider interface {
	GetDistributionOrphans() ([]DistributionOrphanMetrics, error)
}
type DistributionDetailsProvider interface {
	GetDistributionDetails() (DistributionDetails, error)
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

type StripeCacheContribution struct {
	StripeCacheEntries   uint64
	StripeCacheDataBytes uint64
}

// MetricsMutation: stripe-cache-entry-changed
type StripeCacheContributionChanged struct {
	ObjectID     shared.ObjectID
	Revision     uint64
	Contribution StripeCacheContribution
}

func (StripeCacheContributionChanged) Kind() EventKind { return EventRuntimeContributionChanged }
func (StripeCacheContributionChanged) MutationID() MutationID {
	return MutationStripeCacheEntryChanged
}
func (event StripeCacheContributionChanged) SourceID() string {
	return "file-cache:" + event.ObjectID.String()
}
func (StripeCacheContributionChanged) metricsEvent() {}
func (event StripeCacheContributionChanged) Validate() error {
	if err := validateObjectID(event.ObjectID); err != nil {
		return err
	}
	if event.Revision == 0 {
		return errors.New("Stripe Cache contribution revision must be positive")
	}
	return nil
}

// ZeroStripeRangeIdentity identifies one contiguous range of zero-filled data stripes.
type ZeroStripeRangeIdentity struct {
	Start uint64
	End   uint64
}

// OrchestrationZeroStripeRangeChanged records one range membership transition.
type OrchestrationZeroStripeRangeChanged struct {
	ObjectID shared.ObjectID
	Range    ZeroStripeRangeIdentity
	Present  bool
}

func (OrchestrationZeroStripeRangeChanged) Kind() EventKind {
	return EventOrchestrationZeroStripeRangeChanged
}
func (OrchestrationZeroStripeRangeChanged) metricsEvent() {}
func (event OrchestrationZeroStripeRangeChanged) Validate() error {
	if err := validateObjectID(event.ObjectID); err != nil {
		return err
	}
	if event.Range.Start == 0 || event.Range.End < event.Range.Start {
		return fmt.Errorf("%w: invalid zero Stripe range [%d,%d]", ErrInvalidInventoryEvent, event.Range.Start, event.Range.End)
	}
	return nil
}

// StripeCacheLockCountChanged reports the owner-maintained number of live
// Stripe Cache lock identities for one File. The Producer captures this count
// at the lock-set membership transition; it does not scan the lock set later.
type StripeCacheLockCountChanged struct {
	ObjectID shared.ObjectID
	Count    uint64
}

func (StripeCacheLockCountChanged) Kind() EventKind        { return EventRuntimeContributionChanged }
func (StripeCacheLockCountChanged) MutationID() MutationID { return MutationCacheLockChanged }
func (event StripeCacheLockCountChanged) SourceID() string {
	return "file-cache-locks:" + event.ObjectID.String()
}
func (StripeCacheLockCountChanged) metricsEvent()         {}
func (event StripeCacheLockCountChanged) Validate() error { return validateObjectID(event.ObjectID) }

// OrchestrationDeletionQueueEntryChanged records one ObjectID membership fact.
// DeletionQueue is a set: duplicate enqueue and absent removal are no-ops.
type OrchestrationDeletionQueueEntryChanged struct {
	ObjectID shared.ObjectID
	Present  bool
}

func (OrchestrationDeletionQueueEntryChanged) Kind() EventKind {
	return EventOrchestrationDeletionQueueEntryChanged
}
func (OrchestrationDeletionQueueEntryChanged) MutationID() MutationID {
	return MutationDeletionQueueEntryChanged
}
func (OrchestrationDeletionQueueEntryChanged) metricsEvent() {}
func (event OrchestrationDeletionQueueEntryChanged) Validate() error {
	return validateObjectID(event.ObjectID)
}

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

// OrchestrationWritebackQueueEntryChanged records one FIFO notification occurrence.
// QueueEntryID distinguishes repeated notifications for the same ObjectID; retry
// removes the old entry and appends a new identity at the tail.
type OrchestrationWritebackQueueEntryChanged struct {
	QueueEntryID uint64
	ObjectID     shared.ObjectID
	Present      bool
}

func (OrchestrationWritebackQueueEntryChanged) Kind() EventKind {
	return EventOrchestrationWritebackQueueEntryChanged
}
func (OrchestrationWritebackQueueEntryChanged) MutationID() MutationID {
	return MutationWritebackQueueEntryChanged
}
func (OrchestrationWritebackQueueEntryChanged) metricsEvent() {}
func (event OrchestrationWritebackQueueEntryChanged) Validate() error {
	if event.QueueEntryID == 0 {
		return errors.New("Writeback QueueEntryID must be positive")
	}
	return validateObjectID(event.ObjectID)
}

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
