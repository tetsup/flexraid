package metrics

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

var (
	ErrInventoryNotInitialized         = errors.New("metrics inventory is not initialized")
	ErrInventoryAlreadyBuilt           = errors.New("metrics inventory is already initialized")
	ErrInvalidInventoryEvent           = errors.New("invalid metrics inventory event")
	ErrInventoryEventConflict          = errors.New("metrics inventory event conflicts with current state")
	ErrInventoryRevisionGap            = errors.New("metrics inventory event revision does not follow the current aggregate")
	ErrRuntimeInitialStateAlreadyBuilt = errors.New("metrics runtime initial state is already initialized")
	ErrRuntimeInitialStateInvalid      = errors.New("metrics runtime initial state is invalid")
)

// EventEnvelope binds an event to the aggregate revision it replaces.
type EventEnvelope struct {
	ID             string
	BaseRevision   uint64
	TargetRevision uint64
	Event          Event
}

type stripeIdentity struct {
	objectID shared.ObjectID
	stripeID storage.StripeID
}

type versionIdentity struct {
	version storage.StripeVersion
}

type directoryEntryIdentity struct {
	parentID shared.ObjectID
	name     string
	objectID shared.ObjectID
	kind     shared.ObjectKind
}

type initializationWarningIdentity struct {
	objectID shared.ObjectID
	reason   string
}

type distributionOrphanIdentity struct {
	driveIndex int
	fileKey    storage.FileKey
}

type distributionVersionIdentity struct {
	objectID shared.ObjectID
	stripeID storage.StripeID
	version  storage.StripeVersion
}

type distributionVersionState struct {
	objectID    shared.ObjectID
	stripeID    storage.StripeID
	version     storage.StripeVersion
	layoutType  string
	numChunks   uint8
	chunkSize   uint32
	totalLength uint64
	expected    uint64
	registered  uint64
	missing     uint64
	invalid     bool
	recoverable bool
	present     bool
}

type distributionStripeState struct {
	version   storage.StripeVersion
	corrupted bool
}

type distributionChunkCacheIdentity struct {
	objectID shared.ObjectID
	stripeID storage.StripeID
	version  storage.StripeVersion
	chunk    uint8
	source   DistributionChunkCacheSource
}

type versionInventory struct {
	layout        storage.LayoutID
	files         map[storage.FileKey]struct{}
	missing       map[storage.FileKey]struct{}
	recoverable   bool
	unrecoverable bool
}

type stripeInventory struct {
	versions              map[versionIdentity]*versionInventory
	summary               stripeSummary
	recoverableVersions   uint64
	unrecoverableVersions uint64
}

type stripeSummary struct {
	registered    uint64
	missing       uint64
	recoverable   bool
	unrecoverable bool
}

type objectInventory struct {
	stripes              map[stripeIdentity]stripeSummary
	registered           uint64
	missing              uint64
	recoverableStripes   uint64
	unrecoverableStripes uint64
}

// InventoryMetrics contains the eagerly maintained aggregate read by GetMetrics.
// ObjectCount includes Objects with at least one registered physical Stripe;
// the two Missing fields count Objects, not individual missing chunks.
type InventoryMetrics struct {
	Complete                    bool
	Revision                    uint64
	StripeCount                 uint64
	ObjectCount                 uint64
	RegisteredPhysicalFileCount uint64
	ConfirmedMissingFileCount   uint64
	RecoverableMissingFiles     uint64
	UnrecoverableMissingFiles   uint64
}

// ApplyResult distinguishes an accepted no-op from a state-changing event.
type ApplyResult struct {
	Applied bool
	Changed bool
}

type Inventory struct {
	mu                                    sync.RWMutex
	ready                                 bool
	runtimeInitialized                    bool
	lastRevision                          uint64
	lastEventID                           string
	stripes                               map[stripeIdentity]*stripeInventory
	objects                               map[shared.ObjectID]*objectInventory
	metrics                               InventoryMetrics
	cleanupCandidateAggregate             map[string]RuntimeValues
	orchestrationStripeCacheEntries       map[shared.ObjectID]map[uint64]uint64
	orchestrationStripeCacheRevisions     map[stripeCacheEntryIdentity]uint64
	orchestrationStripeCacheLocks         map[shared.ObjectID]map[uint64]struct{}
	orchestrationStripeCacheLockRevisions map[stripeCacheEntryIdentity]uint64
	orchestrationObjectIDs                map[shared.ObjectID]struct{}
	orchestrationHeaderIDs                map[shared.ObjectID]struct{}
	directoryEntriesByParent              map[shared.ObjectID]map[string]directoryEntryIdentity
	symlinkTargetBytesByObject            map[shared.ObjectID]uint64
	zeroStripeRangesByObject              map[shared.ObjectID]map[ZeroStripeRangeIdentity]struct{}
	orchestrationProtectedObjectIDs       map[shared.ObjectID]struct{}
	orchestrationInitializationWarnings   map[initializationWarningIdentity]struct{}
	orchestrationDeletionQueueIDs         map[shared.ObjectID]struct{}
	orchestrationWritebackQueueEntries    map[uint64]shared.ObjectID
	runtimeAggregate                      RuntimeAggregate
	cleanupCandidateFiles                 map[cleanupCandidateFileKey]uint64
	cleanupCandidateFilesByObject         map[shared.ObjectID]map[cleanupCandidateFileKey]struct{}
	cleanupCandidateFileRevisions         map[cleanupCandidateFileKey]uint64
	cleanupCandidateGroups                map[cleanupCandidateGroupKey]CleanupCandidate
	operations                            map[OperationName]*operationState
	readErrorOccurrences                  uint64
	readErrorObjects                      map[shared.ObjectID]uint64
	readErrorSamples                      [recentMetricsLimit]readErrorSample
	readErrorNext                         int
	readErrorCount                        int
	recentReadErrorObjects                map[shared.ObjectID]uint64
	recentReadErrorTypes                  map[string]uint64
	domainOperations                      map[DiagnosticDomain]map[string]*domainOperationState
	ioReadErrorFiles                      map[ioReadErrorIdentity]struct{}
	ioReadErrorOccurrences                map[string]uint64
	ioReadErrorUniqueByDriveOperation     map[string]uint64
	ioReadErrorUniqueByOperation          map[string]uint64
	ioReadErrorUniqueCount                uint64
	distributionChunks                    map[DistributionChunkOperation]*DistributionChunkMetrics
	distributionIntegrityErrors           uint64
	distributionRecoveries                uint64
	distributionRecoveryFailures          uint64
	distributionCacheAggregate            DistributionCacheContribution
	distributionStripeLockCounts          map[shared.ObjectID]uint64
	distributionOrphans                   map[distributionOrphanIdentity]struct{}
	distributionOrphanCountsByDrive       map[int]uint64
	distributionCurrentStripes            map[stripeIdentity]struct{}
	distributionObjectIndexes             map[shared.ObjectID]struct{}
	distributionObjectReferenceCounts     map[shared.ObjectID]uint64
	distributionStripeReferenceCounts     map[stripeIdentity]uint64
	distributionVersionIndexes            map[distributionVersionIdentity]struct{}
	distributionVersionCountsByObject     map[shared.ObjectID]uint64
	distributionVersionCountsByStripe     map[stripeIdentity]uint64
	distributionOrphanCountsByObject      map[shared.ObjectID]uint64
	distributionOrphanCountsByStripe      map[stripeIdentity]uint64
	distributionCachedChunks              map[distributionChunkCacheIdentity]uint64
	distributionVersionStates             map[distributionVersionIdentity]*distributionVersionState
	distributionVersionChunks             map[distributionVersionIdentity]map[uint8]storage.FileKey
	distributionVersionMissing            map[distributionVersionIdentity]map[uint8]struct{}
	distributionStripeStates              map[stripeIdentity]distributionStripeState
	distributionStripeAggregate           DistributionStripeAggregate
	backgroundWorkerStates                map[string]BackgroundWorkerStateChanged
	driveObservations                     map[string]DriveObservation
	namespaceObjects                      map[shared.ObjectID]NamespaceObjectState
	driveControlReferences                map[string]DriveControlReferenceChanged
	driveCapacityTotals                   [3]uint128
	driveCapacityAvailableCount           uint64
}

type cleanupCandidateFileKey struct {
	fileKey    storage.FileKey
	driveIndex int
	method     CleanupMethod
}

type stripeCacheEntryIdentity struct {
	objectID shared.ObjectID
	stripeID uint64
}

type cleanupCandidateGroupKey struct {
	driveIndex int
	method     CleanupMethod
}

func NewInventory() *Inventory {
	inventory := &Inventory{
		stripes:                               make(map[stripeIdentity]*stripeInventory),
		objects:                               make(map[shared.ObjectID]*objectInventory),
		cleanupCandidateAggregate:             make(map[string]RuntimeValues),
		orchestrationStripeCacheEntries:       make(map[shared.ObjectID]map[uint64]uint64),
		orchestrationStripeCacheRevisions:     make(map[stripeCacheEntryIdentity]uint64),
		orchestrationStripeCacheLocks:         make(map[shared.ObjectID]map[uint64]struct{}),
		orchestrationStripeCacheLockRevisions: make(map[stripeCacheEntryIdentity]uint64),
		orchestrationObjectIDs:                make(map[shared.ObjectID]struct{}),
		orchestrationHeaderIDs:                make(map[shared.ObjectID]struct{}),
		directoryEntriesByParent:              make(map[shared.ObjectID]map[string]directoryEntryIdentity),
		symlinkTargetBytesByObject:            make(map[shared.ObjectID]uint64),
		zeroStripeRangesByObject:              make(map[shared.ObjectID]map[ZeroStripeRangeIdentity]struct{}),
		orchestrationProtectedObjectIDs:       make(map[shared.ObjectID]struct{}),
		orchestrationInitializationWarnings:   make(map[initializationWarningIdentity]struct{}),
		orchestrationDeletionQueueIDs:         make(map[shared.ObjectID]struct{}),
		orchestrationWritebackQueueEntries:    make(map[uint64]shared.ObjectID),
		cleanupCandidateFiles:                 make(map[cleanupCandidateFileKey]uint64),
		cleanupCandidateFilesByObject:         make(map[shared.ObjectID]map[cleanupCandidateFileKey]struct{}),
		cleanupCandidateFileRevisions:         make(map[cleanupCandidateFileKey]uint64),
		cleanupCandidateGroups:                make(map[cleanupCandidateGroupKey]CleanupCandidate),
		operations:                            make(map[OperationName]*operationState),
		readErrorObjects:                      make(map[shared.ObjectID]uint64),
		recentReadErrorObjects:                make(map[shared.ObjectID]uint64),
		recentReadErrorTypes:                  make(map[string]uint64),
		domainOperations:                      make(map[DiagnosticDomain]map[string]*domainOperationState),
		ioReadErrorFiles:                      make(map[ioReadErrorIdentity]struct{}),
		ioReadErrorOccurrences:                make(map[string]uint64),
		ioReadErrorUniqueByDriveOperation:     make(map[string]uint64),
		ioReadErrorUniqueByOperation:          make(map[string]uint64),
		distributionChunks:                    make(map[DistributionChunkOperation]*DistributionChunkMetrics),
		distributionStripeLockCounts:          make(map[shared.ObjectID]uint64),
		distributionOrphans:                   make(map[distributionOrphanIdentity]struct{}),
		distributionOrphanCountsByDrive:       make(map[int]uint64),
		distributionCurrentStripes:            make(map[stripeIdentity]struct{}),
		distributionObjectIndexes:             make(map[shared.ObjectID]struct{}),
		distributionObjectReferenceCounts:     make(map[shared.ObjectID]uint64),
		distributionStripeReferenceCounts:     make(map[stripeIdentity]uint64),
		distributionVersionIndexes:            make(map[distributionVersionIdentity]struct{}),
		distributionVersionCountsByObject:     make(map[shared.ObjectID]uint64),
		distributionVersionCountsByStripe:     make(map[stripeIdentity]uint64),
		distributionOrphanCountsByObject:      make(map[shared.ObjectID]uint64),
		distributionOrphanCountsByStripe:      make(map[stripeIdentity]uint64),
		distributionCachedChunks:              make(map[distributionChunkCacheIdentity]uint64),
		distributionVersionStates:             make(map[distributionVersionIdentity]*distributionVersionState),
		distributionVersionChunks:             make(map[distributionVersionIdentity]map[uint8]storage.FileKey),
		distributionVersionMissing:            make(map[distributionVersionIdentity]map[uint8]struct{}),
		distributionStripeStates:              make(map[stripeIdentity]distributionStripeState),
	}
	for _, name := range allOperationNames() {
		inventory.operations[name] = &operationState{recent: RecentOperationMetrics{ErrorTypes: make(map[string]uint64)}}
	}
	return inventory
}

// Initialize builds the initial registered-file inventory from one complete
// Distribution metadata snapshot. Confirmed Missing state is deliberately not
// inferred or restored during initialization.
func (i *Inventory) Initialize(fileKeys []storage.FileKey) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.ready {
		return ErrInventoryAlreadyBuilt
	}

	stripes := make(map[stripeIdentity]*stripeInventory)
	for _, key := range fileKeys {
		if err := validateInventoryFileKey(key); err != nil {
			return err
		}
		identity := stripeIdentity{objectID: key.ObjectID, stripeID: key.StripeID}
		stripe := stripes[identity]
		if stripe == nil {
			stripe = &stripeInventory{versions: make(map[versionIdentity]*versionInventory)}
			stripes[identity] = stripe
		}
		versionKey := versionIdentity{version: key.StripeVersion}
		version := stripe.versions[versionKey]
		if version == nil {
			version = &versionInventory{
				layout: key.LayoutID, files: make(map[storage.FileKey]struct{}),
				missing: make(map[storage.FileKey]struct{}),
			}
			stripe.versions[versionKey] = version
		}
		if version.layout.Type != key.LayoutID.Type || version.layout.DriveCount != key.LayoutID.DriveCount {
			return fmt.Errorf("%w: inconsistent layout for %v", ErrInvalidInventoryEvent, key)
		}
		if _, exists := version.files[key]; exists {
			return fmt.Errorf("%w: duplicate registered FileKey %v", ErrInvalidInventoryEvent, key)
		}
		version.files[key] = struct{}{}
	}

	i.stripes = stripes
	i.objects = make(map[shared.ObjectID]*objectInventory)
	for identity, stripe := range stripes {
		for _, version := range stripe.versions {
			refreshVersionSummary(version)
			addVersionSummary(stripe, version)
		}
		summary := stripe.summary
		object := i.objects[identity.objectID]
		if object == nil {
			object = &objectInventory{stripes: make(map[stripeIdentity]stripeSummary)}
			i.objects[identity.objectID] = object
		}
		object.stripes[identity] = summary
		addStripeSummary(object, summary)
	}
	i.ready = true
	i.metrics = InventoryMetrics{Complete: true, StripeCount: uint64(len(i.stripes)), ObjectCount: uint64(len(i.objects))}
	for _, stripe := range i.stripes {
		i.metrics.RegisteredPhysicalFileCount += stripe.summary.registered
		i.metrics.ConfirmedMissingFileCount += stripe.summary.missing
	}
	for _, object := range i.objects {
		if object.unrecoverableStripes > 0 {
			i.metrics.UnrecoverableMissingFiles++
		} else if object.recoverableStripes > 0 {
			i.metrics.RecoverableMissingFiles++
		}
	}
	i.runtimeAggregate.RecoverableMissingFiles = i.metrics.RecoverableMissingFiles
	i.runtimeAggregate.UnrecoverableMissingFiles = i.metrics.UnrecoverableMissingFiles
	return nil
}

// InitializeRuntimeState installs the Orchestration-owned source contributions
// against the same applied revision as the already initialized physical inventory.
// It is a one-time bootstrap operation; subsequent changes must use typed events.
func (i *Inventory) InitializeRuntimeState(contributions []RuntimeContribution) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if !i.ready {
		return ErrInventoryNotInitialized
	}
	if i.runtimeInitialized {
		return ErrRuntimeInitialStateAlreadyBuilt
	}
	initial, err := buildRuntimeInitialState(i.lastRevision, i.metrics, contributions)
	if err != nil {
		return err
	}
	if initial.AppliedRevision != i.lastRevision || initial.InventoryAggregate != i.metrics {
		return fmt.Errorf("%w: source and inventory revisions do not match", ErrRuntimeInitialStateInvalid)
	}
	retained := make(map[string]RuntimeValues, len(initial.Contributions))
	objectIDs := make(map[shared.ObjectID]struct{})
	namespaceObjects := make(map[shared.ObjectID]NamespaceObjectState)
	headerIDs := make(map[shared.ObjectID]struct{})
	directoryEntries := make(map[shared.ObjectID]map[string]directoryEntryIdentity)
	symlinkTargets := make(map[shared.ObjectID]uint64)
	zeroStripeRanges := make(map[shared.ObjectID]map[ZeroStripeRangeIdentity]struct{})
	var zeroStripeRangeCount uint64
	protectedObjectIDs := make(map[shared.ObjectID]struct{})
	initializationWarnings := make(map[initializationWarningIdentity]struct{})
	deletionQueueIDs := make(map[shared.ObjectID]struct{})
	writebackQueueEntries := make(map[uint64]shared.ObjectID)
	stripeCacheEntries := make(map[shared.ObjectID]map[uint64]uint64)
	stripeCacheRevisions := make(map[stripeCacheEntryIdentity]uint64)
	stripeCacheLocks := make(map[shared.ObjectID]map[uint64]struct{})
	stripeCacheLockRevisions := make(map[stripeCacheEntryIdentity]uint64)
	var stripeCacheEntryCount, stripeCacheDataBytes, stripeCacheLockCount uint64
	var symlinkTargetBytes uint64
	for _, contribution := range initial.Contributions {
		retained[contribution.SourceID] = contribution.Values
		if contribution.SourceID == "namespace" {
			for _, object := range contribution.NamespaceObjects {
				event := OrchestrationNamespaceObjectChanged{Object: object}
				if err := event.Validate(); err != nil {
					return fmt.Errorf("%w: invalid initial Namespace object: %v", ErrRuntimeInitialStateInvalid, err)
				}
				if _, exists := namespaceObjects[object.ObjectID]; exists {
					return fmt.Errorf("%w: duplicate initial Namespace object", ErrRuntimeInitialStateInvalid)
				}
				namespaceObjects[object.ObjectID] = object
			}
		}
		if contribution.NamespaceIdentitySnapshotComplete && contribution.SourceID != "namespace" {
			return fmt.Errorf("%w: namespace identity snapshot on non-namespace source %q", ErrRuntimeInitialStateInvalid, contribution.SourceID)
		}
		if contribution.SourceID == "namespace" && !contribution.NamespaceIdentitySnapshotComplete {
			return fmt.Errorf("%w: namespace source requires a complete identity snapshot", ErrRuntimeInitialStateInvalid)
		}
		if contribution.Values.StripeCacheEntries != 0 || contribution.Values.StripeCacheDataBytes != 0 || contribution.Values.StripeCacheLockEntries != 0 {
			return fmt.Errorf("%w: Stripe Cache metrics must be derived from identities", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID != "namespace" && (len(contribution.StripeCacheEntries) != 0 || len(contribution.StripeCacheLockIdentities) != 0) {
			return fmt.Errorf("%w: Stripe Cache identities must belong to namespace source", ErrRuntimeInitialStateInvalid)
		}
		if !contribution.NamespaceIdentitySnapshotComplete && (len(contribution.NamespaceObjectIDs) != 0 || len(contribution.NamespaceObjects) != 0 || len(contribution.HeaderIndexObjectIDs) != 0 || len(contribution.DirectoryEntries) != 0 || len(contribution.SymlinkTargets) != 0 || len(contribution.ProtectedObjectIDs) != 0 || len(contribution.InitializationWarnings) != 0) {
			return fmt.Errorf("%w: incomplete namespace identity snapshot contains identities", ErrRuntimeInitialStateInvalid)
		}
		if contribution.NamespaceIdentitySnapshotComplete && (contribution.Values.NamespaceObjectCount != 0 || contribution.Values.HeaderIndexEntries != 0 || contribution.Values.DirectoryEntryCount != 0 || contribution.Values.SymlinkTargetBytes != 0 || contribution.Values.ProtectedObjectEntries != 0 || contribution.Values.InitializationWarnings != 0) {
			return fmt.Errorf("%w: Namespace aggregate values must be derived from identity facts", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID != "namespace" && (len(contribution.NamespaceObjectIDs) != 0 || len(contribution.NamespaceObjects) != 0 || len(contribution.HeaderIndexObjectIDs) != 0 || len(contribution.DirectoryEntries) != 0 || len(contribution.SymlinkTargets) != 0 || len(contribution.ProtectedObjectIDs) != 0 || len(contribution.InitializationWarnings) != 0) {
			return fmt.Errorf("%w: namespace identities on non-namespace source %q", ErrRuntimeInitialStateInvalid, contribution.SourceID)
		}
		if len(contribution.ZeroStripeRanges) != 0 && !strings.HasPrefix(contribution.SourceID, "file-zero-ranges:") {
			return fmt.Errorf("%w: zero Stripe ranges belong to a file-zero-ranges source", ErrRuntimeInitialStateInvalid)
		}
		if strings.HasPrefix(contribution.SourceID, "file-zero-ranges:") && contribution.Values.ZeroStripeRangeCount != 0 {
			return fmt.Errorf("%w: zero Stripe range count must be derived from identities", ErrRuntimeInitialStateInvalid)
		}
		if strings.HasPrefix(contribution.SourceID, "file-zero-ranges:") {
			objectID, err := shared.ParseObjectID(strings.TrimPrefix(contribution.SourceID, "file-zero-ranges:"))
			if err != nil {
				return fmt.Errorf("%w: invalid zero Stripe range source", ErrRuntimeInitialStateInvalid)
			}
			for _, identity := range contribution.ZeroStripeRanges {
				event := OrchestrationZeroStripeRangeChanged{ObjectID: objectID, Range: identity, Present: true}
				if err := event.Validate(); err != nil {
					return fmt.Errorf("%w: invalid initial zero Stripe range: %v", ErrRuntimeInitialStateInvalid, err)
				}
				if zeroStripeRanges[objectID] == nil {
					zeroStripeRanges[objectID] = make(map[ZeroStripeRangeIdentity]struct{})
				}
				if _, exists := zeroStripeRanges[objectID][identity]; exists {
					return fmt.Errorf("%w: duplicate initial zero Stripe range", ErrRuntimeInitialStateInvalid)
				}
				zeroStripeRanges[objectID][identity] = struct{}{}
				var ok bool
				zeroStripeRangeCount, ok = addMetricCount(zeroStripeRangeCount, 1)
				if !ok {
					return fmt.Errorf("%w: zero Stripe range count overflow", ErrRuntimeInitialStateInvalid)
				}
			}
		} else if contribution.Values.ZeroStripeRangeCount != 0 {
			return fmt.Errorf("%w: zero Stripe range counts must belong to identity sources", ErrRuntimeInitialStateInvalid)
		}
		for _, entry := range contribution.DirectoryEntries {
			event := OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: entry, Present: true}
			if err := event.Validate(); err != nil {
				return fmt.Errorf("%w: invalid initial Directory entry: %v", ErrRuntimeInitialStateInvalid, err)
			}
			if directoryEntries[entry.ParentID] == nil {
				directoryEntries[entry.ParentID] = make(map[string]directoryEntryIdentity)
			}
			if _, exists := directoryEntries[entry.ParentID][entry.Name]; exists {
				return fmt.Errorf("%w: duplicate initial Directory slot", ErrRuntimeInitialStateInvalid)
			}
			directoryEntries[entry.ParentID][entry.Name] = directoryEntryIdentity{parentID: entry.ParentID, name: entry.Name, objectID: entry.ObjectID, kind: entry.ObjectKind}
		}
		if contribution.SourceID == "namespace" {
			if contribution.Values.SymlinkTargetBytes != 0 {
				return fmt.Errorf("%w: Symlink target bytes must be derived from identities", ErrRuntimeInitialStateInvalid)
			}
			for _, target := range contribution.SymlinkTargets {
				if err := validateObjectID(target.ObjectID); err != nil || target.TargetBytes == 0 {
					return fmt.Errorf("%w: invalid initial Symlink target identity", ErrRuntimeInitialStateInvalid)
				}
				if _, exists := symlinkTargets[target.ObjectID]; exists {
					return fmt.Errorf("%w: duplicate initial Symlink target identity", ErrRuntimeInitialStateInvalid)
				}
				next, ok := addMetricCount(symlinkTargetBytes, target.TargetBytes)
				if !ok {
					return fmt.Errorf("%w: initial Symlink target byte overflow", ErrRuntimeInitialStateInvalid)
				}
				symlinkTargetBytes = next
				symlinkTargets[target.ObjectID] = target.TargetBytes
			}
		} else if contribution.Values.SymlinkTargetBytes != 0 {
			return fmt.Errorf("%w: Symlink target bytes on non-namespace source", ErrRuntimeInitialStateInvalid)
		}
		for _, objectID := range contribution.NamespaceObjectIDs {
			if err := validateObjectID(objectID); err != nil {
				return fmt.Errorf("%w: invalid initial namespace ObjectID", ErrRuntimeInitialStateInvalid)
			}
			if _, exists := objectIDs[objectID]; exists {
				return fmt.Errorf("%w: duplicate initial namespace ObjectID", ErrRuntimeInitialStateInvalid)
			}
			objectIDs[objectID] = struct{}{}
		}
		for _, objectID := range contribution.HeaderIndexObjectIDs {
			if err := validateObjectID(objectID); err != nil {
				return fmt.Errorf("%w: invalid initial Header ObjectID", ErrRuntimeInitialStateInvalid)
			}
			if _, exists := headerIDs[objectID]; exists {
				return fmt.Errorf("%w: duplicate initial Header ObjectID", ErrRuntimeInitialStateInvalid)
			}
			headerIDs[objectID] = struct{}{}
		}
		for _, objectID := range contribution.ProtectedObjectIDs {
			if err := validateObjectID(objectID); err != nil {
				return fmt.Errorf("%w: invalid initial Protected ObjectID", ErrRuntimeInitialStateInvalid)
			}
			if _, exists := protectedObjectIDs[objectID]; exists {
				return fmt.Errorf("%w: duplicate initial Protected ObjectID", ErrRuntimeInitialStateInvalid)
			}
			protectedObjectIDs[objectID] = struct{}{}
		}
		if contribution.SourceID != "deletion-queue" && (len(contribution.DeletionQueueObjectIDs) != 0 || contribution.Values.DeletionQueueEntries != 0) {
			return fmt.Errorf("%w: DeletionQueue identities and counts must belong to deletion-queue source", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID == "deletion-queue" && contribution.Values.DeletionQueueEntries != 0 {
			return fmt.Errorf("%w: DeletionQueue count must be derived from identities", ErrRuntimeInitialStateInvalid)
		}
		for _, objectID := range contribution.DeletionQueueObjectIDs {
			if err := validateObjectID(objectID); err != nil {
				return fmt.Errorf("%w: invalid initial DeletionQueue ObjectID", ErrRuntimeInitialStateInvalid)
			}
			if _, exists := deletionQueueIDs[objectID]; exists {
				return fmt.Errorf("%w: duplicate initial DeletionQueue ObjectID", ErrRuntimeInitialStateInvalid)
			}
			deletionQueueIDs[objectID] = struct{}{}
		}
		if contribution.SourceID != "writeback-queue" && (len(contribution.WritebackQueueEntries) != 0 || contribution.Values.WritebackQueueEntries != 0) {
			return fmt.Errorf("%w: WritebackQueue identities and counts must belong to writeback-queue source", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID == "writeback-queue" && contribution.Values.WritebackQueueEntries != 0 {
			return fmt.Errorf("%w: WritebackQueue count must be derived from entry identities", ErrRuntimeInitialStateInvalid)
		}
		for _, entry := range contribution.WritebackQueueEntries {
			event := OrchestrationWritebackQueueEntryChanged{QueueEntryID: entry.QueueEntryID, ObjectID: entry.ObjectID, Present: true}
			if err := event.Validate(); err != nil {
				return fmt.Errorf("%w: invalid initial WritebackQueue entry: %v", ErrRuntimeInitialStateInvalid, err)
			}
			if _, exists := writebackQueueEntries[entry.QueueEntryID]; exists {
				return fmt.Errorf("%w: duplicate initial WritebackQueue entry identity", ErrRuntimeInitialStateInvalid)
			}
			writebackQueueEntries[entry.QueueEntryID] = entry.ObjectID
		}
		for _, warning := range contribution.InitializationWarnings {
			event := OrchestrationInitializationWarningChanged{ObjectID: warning.ObjectID, Reason: warning.Reason, Present: true}
			if err := event.Validate(); err != nil {
				return fmt.Errorf("%w: invalid initial InitializationWarning: %v", ErrRuntimeInitialStateInvalid, err)
			}
			identity := initializationWarningIdentity{objectID: warning.ObjectID, reason: warning.Reason}
			if _, exists := initializationWarnings[identity]; exists {
				return fmt.Errorf("%w: duplicate initial InitializationWarning", ErrRuntimeInitialStateInvalid)
			}
			initializationWarnings[identity] = struct{}{}
		}
	}
	for _, contribution := range initial.Contributions {
		if contribution.SourceID != "namespace" {
			continue
		}
		for _, entry := range contribution.StripeCacheEntries {
			event := OrchestrationStripeCacheEntryChanged{ObjectID: entry.ObjectID, StripeID: entry.StripeID, SizeBytes: entry.SizeBytes, Present: true, Revision: entry.Revision}
			if err := event.Validate(); err != nil {
				return fmt.Errorf("%w: invalid initial Stripe Cache entry: %v", ErrRuntimeInitialStateInvalid, err)
			}
			if _, ok := objectIDs[event.ObjectID]; !ok {
				return fmt.Errorf("%w: initial Stripe Cache Object is not registered", ErrRuntimeInitialStateInvalid)
			}
			if stripeCacheEntries[event.ObjectID] == nil {
				stripeCacheEntries[event.ObjectID] = make(map[uint64]uint64)
			}
			if _, exists := stripeCacheEntries[event.ObjectID][entry.StripeID]; exists {
				return fmt.Errorf("%w: duplicate initial Stripe Cache entry", ErrRuntimeInitialStateInvalid)
			}
			stripeCacheEntries[event.ObjectID][entry.StripeID] = entry.SizeBytes
			stripeCacheRevisions[stripeCacheEntryIdentity{objectID: event.ObjectID, stripeID: entry.StripeID}] = entry.Revision
			var ok bool
			stripeCacheEntryCount, ok = addMetricCount(stripeCacheEntryCount, 1)
			if !ok {
				return fmt.Errorf("%w: Stripe Cache entry count overflow", ErrRuntimeInitialStateInvalid)
			}
			stripeCacheDataBytes, ok = addMetricCount(stripeCacheDataBytes, entry.SizeBytes)
			if !ok {
				return fmt.Errorf("%w: Stripe Cache byte count overflow", ErrRuntimeInitialStateInvalid)
			}
		}
		for _, lock := range contribution.StripeCacheLockIdentities {
			objectID := lock.ObjectID
			if _, ok := objectIDs[objectID]; !ok {
				return fmt.Errorf("%w: initial Stripe Cache lock Object is not registered", ErrRuntimeInitialStateInvalid)
			}
			if stripeCacheLocks[objectID] == nil {
				stripeCacheLocks[objectID] = make(map[uint64]struct{})
			}
			if _, exists := stripeCacheLocks[objectID][lock.StripeID]; exists {
				return fmt.Errorf("%w: duplicate initial Stripe Cache lock identity", ErrRuntimeInitialStateInvalid)
			}
			stripeCacheLocks[objectID][lock.StripeID] = struct{}{}
			if lock.Revision == 0 {
				return fmt.Errorf("%w: initial Stripe Cache lock revision must be positive", ErrRuntimeInitialStateInvalid)
			}
			stripeCacheLockRevisions[stripeCacheEntryIdentity{objectID: objectID, stripeID: lock.StripeID}] = lock.Revision
			var ok bool
			stripeCacheLockCount, ok = addMetricCount(stripeCacheLockCount, 1)
			if !ok {
				return fmt.Errorf("%w: Stripe Cache lock count overflow", ErrRuntimeInitialStateInvalid)
			}
		}
	}
	for objectID := range deletionQueueIDs {
		if _, exists := objectIDs[objectID]; !exists {
			return fmt.Errorf("%w: DeletionQueue Object is not registered in Namespace", ErrRuntimeInitialStateInvalid)
		}
	}
	for objectID := range protectedObjectIDs {
		if _, exists := objectIDs[objectID]; !exists {
			return fmt.Errorf("%w: protected Object is not registered in Namespace", ErrRuntimeInitialStateInvalid)
		}
	}
	for warning := range initializationWarnings {
		if _, exists := objectIDs[warning.objectID]; !exists {
			return fmt.Errorf("%w: InitializationWarning Object is not registered in Namespace", ErrRuntimeInitialStateInvalid)
		}
		if _, exists := headerIDs[warning.objectID]; !exists {
			return fmt.Errorf("%w: InitializationWarning Object has no Header index entry", ErrRuntimeInitialStateInvalid)
		}
	}
	for objectID := range zeroStripeRanges {
		if _, exists := objectIDs[objectID]; !exists {
			return fmt.Errorf("%w: initial zero Stripe range is not owned by a Namespace Object", ErrRuntimeInitialStateInvalid)
		}
	}
	for objectID := range symlinkTargets {
		if _, exists := objectIDs[objectID]; !exists {
			return fmt.Errorf("%w: initial Symlink target is not a Namespace Object", ErrRuntimeInitialStateInvalid)
		}
		if _, exists := headerIDs[objectID]; !exists {
			return fmt.Errorf("%w: initial Symlink target has no Header index entry", ErrRuntimeInitialStateInvalid)
		}
	}
	i.cleanupCandidateAggregate = retained
	i.orchestrationObjectIDs = objectIDs
	i.orchestrationHeaderIDs = headerIDs
	i.directoryEntriesByParent = directoryEntries
	i.namespaceObjects = namespaceObjects
	i.symlinkTargetBytesByObject = symlinkTargets
	i.zeroStripeRangesByObject = zeroStripeRanges
	i.orchestrationProtectedObjectIDs = protectedObjectIDs
	i.orchestrationInitializationWarnings = initializationWarnings
	i.orchestrationDeletionQueueIDs = deletionQueueIDs
	i.orchestrationWritebackQueueEntries = writebackQueueEntries
	i.orchestrationStripeCacheEntries = stripeCacheEntries
	i.orchestrationStripeCacheRevisions = stripeCacheRevisions
	i.orchestrationStripeCacheLocks = stripeCacheLocks
	i.orchestrationStripeCacheLockRevisions = stripeCacheLockRevisions
	initial.Aggregate.StripeCacheEntries = stripeCacheEntryCount
	initial.Aggregate.StripeCacheDataBytes = stripeCacheDataBytes
	initial.Aggregate.StripeCacheLockEntries = stripeCacheLockCount
	initial.Aggregate.WritebackQueueEntries = uint64(len(writebackQueueEntries))
	initial.Aggregate.DeletionQueueEntries = uint64(len(deletionQueueIDs))
	initial.Aggregate.SymlinkTargetBytes = symlinkTargetBytes
	initial.Aggregate.ZeroStripeRangeCount = zeroStripeRangeCount
	initial.Aggregate.ProtectedObjectEntries = uint64(len(protectedObjectIDs))
	initial.Aggregate.InitializationWarnings = uint64(len(initializationWarnings))
	cleanupFiles := make(map[cleanupCandidateFileKey]uint64)
	cleanupFilesByObject := make(map[shared.ObjectID]map[cleanupCandidateFileKey]struct{})
	cleanupGroups := make(map[cleanupCandidateGroupKey]CleanupCandidate)
	for _, contribution := range initial.Contributions {
		if contribution.SourceID != "cleanup-candidates" {
			continue
		}
		for _, candidate := range contribution.CleanupCandidateFiles {
			if _, exists := objectIDs[candidate.FileKey.ObjectID]; !exists {
				return fmt.Errorf("%w: Cleanup candidate FileKey Object is not registered in Namespace", ErrRuntimeInitialStateInvalid)
			}
			key := cleanupCandidateFileKey{fileKey: candidate.FileKey, driveIndex: candidate.DriveIndex, method: candidate.Method}
			cleanupFiles[key] = candidate.SizeBytes
			if cleanupFilesByObject[candidate.FileKey.ObjectID] == nil {
				cleanupFilesByObject[candidate.FileKey.ObjectID] = make(map[cleanupCandidateFileKey]struct{})
			}
			cleanupFilesByObject[candidate.FileKey.ObjectID][key] = struct{}{}
			groupKey := cleanupCandidateGroupKey{driveIndex: candidate.DriveIndex, method: candidate.Method}
			group := cleanupGroups[groupKey]
			group.Method = candidate.Method
			group.DriveIndex = candidate.DriveIndex
			group.FileCount++
			group.FileBytes += candidate.SizeBytes
			if candidate.Method == CleanupMethodDeleteOldVersion {
				group.ReclaimableBytes += candidate.SizeBytes
			}
			cleanupGroups[groupKey] = group
		}
		break
	}
	i.cleanupCandidateFiles = cleanupFiles
	i.cleanupCandidateFilesByObject = cleanupFilesByObject
	i.cleanupCandidateFileRevisions = make(map[cleanupCandidateFileKey]uint64)
	i.cleanupCandidateGroups = cleanupGroups
	var cleanupValues RuntimeValues
	for _, size := range cleanupFiles {
		cleanupValues.CleanupCandidateCount++
		cleanupValues.CleanupCandidateFileCount++
		cleanupValues.CleanupCandidateFileBytes += size
	}
	for key, group := range cleanupGroups {
		if key.method == CleanupMethodDeleteOldVersion {
			cleanupValues.CleanupCandidateReclaimableBytes += group.ReclaimableBytes
		}
	}
	i.cleanupCandidateAggregate["cleanup-candidates"] = cleanupValues
	i.runtimeAggregate = initial.Aggregate
	i.runtimeInitialized = true
	return nil
}

func buildRuntimeInitialState(revision uint64, inventory InventoryMetrics, contributions []RuntimeContribution) (RuntimeInitialState, error) {
	if !inventory.Complete || inventory.Revision != revision {
		return RuntimeInitialState{}, fmt.Errorf("%w: complete inventory at source revision %d is required", ErrRuntimeInitialStateInvalid, revision)
	}
	seen := make(map[string]struct{}, len(contributions))
	var aggregate RuntimeValues
	var symlinkTargetBytes uint64
	cleanupSourceFound := false
	retained := append([]RuntimeContribution(nil), contributions...)
	for index := range retained {
		contribution := &retained[index]
		if contribution.SourceID == "namespace" {
			if !contribution.NamespaceIdentitySnapshotComplete {
				return RuntimeInitialState{}, fmt.Errorf("%w: complete namespace identity snapshot is required", ErrRuntimeInitialStateInvalid)
			}
			if contribution.Values.NamespaceObjectCount != 0 || contribution.Values.HeaderIndexEntries != 0 || contribution.Values.DirectoryEntryCount != 0 || contribution.Values.SymlinkTargetBytes != 0 || contribution.Values.ProtectedObjectEntries != 0 || contribution.Values.InitializationWarnings != 0 {
				return RuntimeInitialState{}, fmt.Errorf("%w: Namespace aggregate values must be derived from identity facts", ErrRuntimeInitialStateInvalid)
			}
			for _, target := range contribution.SymlinkTargets {
				if target.TargetBytes == 0 {
					return RuntimeInitialState{}, fmt.Errorf("%w: initial Symlink target length must be positive", ErrRuntimeInitialStateInvalid)
				}
				next, ok := addMetricCount(symlinkTargetBytes, target.TargetBytes)
				if !ok {
					return RuntimeInitialState{}, fmt.Errorf("%w: initial Symlink target byte overflow", ErrRuntimeInitialStateInvalid)
				}
				symlinkTargetBytes = next
			}
		} else if len(contribution.NamespaceObjectIDs) != 0 || len(contribution.HeaderIndexObjectIDs) != 0 || len(contribution.DirectoryEntries) != 0 || len(contribution.SymlinkTargets) != 0 || len(contribution.ProtectedObjectIDs) != 0 || len(contribution.InitializationWarnings) != 0 || contribution.Values.NamespaceObjectCount != 0 || contribution.Values.HeaderIndexEntries != 0 || contribution.Values.DirectoryEntryCount != 0 || contribution.Values.SymlinkTargetBytes != 0 || contribution.Values.ProtectedObjectEntries != 0 || contribution.Values.InitializationWarnings != 0 {
			return RuntimeInitialState{}, fmt.Errorf("%w: Symlink target facts must belong to namespace source", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID != "deletion-queue" && (len(contribution.DeletionQueueObjectIDs) != 0 || contribution.Values.DeletionQueueEntries != 0) {
			return RuntimeInitialState{}, fmt.Errorf("%w: DeletionQueue identities and counts must belong to deletion-queue source", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID == "deletion-queue" && contribution.Values.DeletionQueueEntries != 0 {
			return RuntimeInitialState{}, fmt.Errorf("%w: DeletionQueue count must be derived from identities", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID != "writeback-queue" && (len(contribution.WritebackQueueEntries) != 0 || contribution.Values.WritebackQueueEntries != 0) {
			return RuntimeInitialState{}, fmt.Errorf("%w: WritebackQueue identities and counts must belong to writeback-queue source", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID == "writeback-queue" && contribution.Values.WritebackQueueEntries != 0 {
			return RuntimeInitialState{}, fmt.Errorf("%w: WritebackQueue count must be derived from entry identities", ErrRuntimeInitialStateInvalid)
		}
		for _, entry := range contribution.WritebackQueueEntries {
			if err := (OrchestrationWritebackQueueEntryChanged{QueueEntryID: entry.QueueEntryID, ObjectID: entry.ObjectID, Present: true}).Validate(); err != nil {
				return RuntimeInitialState{}, fmt.Errorf("%w: invalid initial WritebackQueue entry: %v", ErrRuntimeInitialStateInvalid, err)
			}
		}
		if contribution.SourceID != "namespace" && (len(contribution.StripeCacheEntries) != 0 || len(contribution.StripeCacheLockIdentities) != 0 || contribution.Values.StripeCacheEntries != 0 || contribution.Values.StripeCacheDataBytes != 0 || contribution.Values.StripeCacheLockEntries != 0) {
			return RuntimeInitialState{}, fmt.Errorf("%w: Stripe Cache identities must belong to namespace source and numeric aggregates must be zero", ErrRuntimeInitialStateInvalid)
		}
		if contribution.Values.StripeCacheEntries != 0 || contribution.Values.StripeCacheDataBytes != 0 || contribution.Values.StripeCacheLockEntries != 0 {
			return RuntimeInitialState{}, fmt.Errorf("%w: Stripe Cache metrics must be derived from identities", ErrRuntimeInitialStateInvalid)
		}
		if contribution.SourceID == "" {
			return RuntimeInitialState{}, fmt.Errorf("%w: source ID is required", ErrRuntimeInitialStateInvalid)
		}
		if _, exists := seen[contribution.SourceID]; exists {
			return RuntimeInitialState{}, fmt.Errorf("%w: duplicate source %q", ErrRuntimeInitialStateInvalid, contribution.SourceID)
		}
		seen[contribution.SourceID] = struct{}{}
		var err error
		aggregate, err = addRuntimeValues(aggregate, contribution.Values)
		if err != nil {
			return RuntimeInitialState{}, err
		}
		if contribution.SourceID == "cleanup-candidates" {
			cleanupSourceFound = true
			if contribution.Values.CleanupCandidateCount != 0 || contribution.Values.CleanupCandidateFileCount != 0 || contribution.Values.CleanupCandidateFileBytes != 0 || contribution.Values.CleanupCandidateReclaimableBytes != 0 {
				return RuntimeInitialState{}, fmt.Errorf("%w: cleanup aggregates must be derived from FileKey identities", ErrRuntimeInitialStateInvalid)
			}
			seenCandidates := make(map[cleanupCandidateFileKey]struct{}, len(contribution.CleanupCandidateFiles))
			for _, candidate := range contribution.CleanupCandidateFiles {
				event := OrchestrationCleanupCandidateFileChanged{FileKey: candidate.FileKey, DriveIndex: candidate.DriveIndex, Method: candidate.Method, SizeBytes: candidate.SizeBytes, Present: true, Revision: 1}
				if err := event.Validate(); err != nil {
					return RuntimeInitialState{}, fmt.Errorf("%w: invalid initial Cleanup candidate FileKey: %v", ErrRuntimeInitialStateInvalid, err)
				}
				key := cleanupCandidateFileKey{fileKey: candidate.FileKey, driveIndex: candidate.DriveIndex, method: candidate.Method}
				if _, exists := seenCandidates[key]; exists {
					return RuntimeInitialState{}, fmt.Errorf("%w: duplicate initial Cleanup candidate FileKey", ErrRuntimeInitialStateInvalid)
				}
				seenCandidates[key] = struct{}{}
				var ok bool
				aggregate.CleanupCandidateCount, ok = addMetricCount(aggregate.CleanupCandidateCount, 1)
				if !ok {
					return RuntimeInitialState{}, fmt.Errorf("%w: Cleanup candidate count overflow", ErrRuntimeInitialStateInvalid)
				}
				aggregate.CleanupCandidateFileCount, ok = addMetricCount(aggregate.CleanupCandidateFileCount, 1)
				if !ok {
					return RuntimeInitialState{}, fmt.Errorf("%w: Cleanup candidate file count overflow", ErrRuntimeInitialStateInvalid)
				}
				aggregate.CleanupCandidateFileBytes, ok = addMetricCount(aggregate.CleanupCandidateFileBytes, candidate.SizeBytes)
				if !ok {
					return RuntimeInitialState{}, fmt.Errorf("%w: Cleanup candidate file bytes overflow", ErrRuntimeInitialStateInvalid)
				}
				if candidate.Method == CleanupMethodDeleteOldVersion {
					aggregate.CleanupCandidateReclaimableBytes, ok = addMetricCount(aggregate.CleanupCandidateReclaimableBytes, candidate.SizeBytes)
					if !ok {
						return RuntimeInitialState{}, fmt.Errorf("%w: Cleanup candidate reclaimable bytes overflow", ErrRuntimeInitialStateInvalid)
					}
				}
			}
		} else if len(contribution.CleanupCandidateFiles) != 0 {
			return RuntimeInitialState{}, fmt.Errorf("%w: Cleanup candidate FileKeys on non-cleanup source %q", ErrRuntimeInitialStateInvalid, contribution.SourceID)
		}
	}
	if !cleanupSourceFound && (aggregate.CleanupCandidateCount != 0 || aggregate.CleanupCandidateFileCount != 0 || aggregate.CleanupCandidateFileBytes != 0 || aggregate.CleanupCandidateReclaimableBytes != 0) {
		return RuntimeInitialState{}, fmt.Errorf("%w: cleanup aggregate has no cleanup-candidates source", ErrRuntimeInitialStateInvalid)
	}
	for _, contribution := range retained {
		if contribution.SourceID == "writeback-queue" {
			aggregate.WritebackQueueEntries = uint64(len(contribution.WritebackQueueEntries))
		}
		if contribution.SourceID == "deletion-queue" {
			aggregate.DeletionQueueEntries = uint64(len(contribution.DeletionQueueObjectIDs))
		}
		if contribution.SourceID == "namespace" {
			aggregate.NamespaceObjectCount = uint64(len(contribution.NamespaceObjectIDs))
			aggregate.HeaderIndexEntries = uint64(len(contribution.HeaderIndexObjectIDs))
			aggregate.DirectoryEntryCount = uint64(len(contribution.DirectoryEntries))
			aggregate.ProtectedObjectEntries = uint64(len(contribution.ProtectedObjectIDs))
			aggregate.InitializationWarnings = uint64(len(contribution.InitializationWarnings))
			break
		}
	}
	aggregate.SymlinkTargetBytes = symlinkTargetBytes
	runtimeAggregate := RuntimeAggregate{RuntimeValues: aggregate, RecoverableMissingFiles: inventory.RecoverableMissingFiles, UnrecoverableMissingFiles: inventory.UnrecoverableMissingFiles}
	return RuntimeInitialState{
		SourceSnapshotComplete: true,
		SourceRevision:         revision,
		AppliedRevision:        revision,
		Contributions:          retained,
		InventoryAggregate:     inventory,
		Aggregate:              runtimeAggregate,
	}, nil
}

func addRuntimeValues(left, right RuntimeValues) (RuntimeValues, error) {
	add := func(a, b uint64) (uint64, error) {
		if ^uint64(0)-a < b {
			return 0, fmt.Errorf("%w: runtime aggregate overflow", ErrRuntimeInitialStateInvalid)
		}
		return a + b, nil
	}
	var result RuntimeValues
	fields := []struct {
		left, right uint64
		target      *uint64
	}{
		{left.NamespaceObjectCount, right.NamespaceObjectCount, &result.NamespaceObjectCount},
		{left.HeaderIndexEntries, right.HeaderIndexEntries, &result.HeaderIndexEntries},
		{left.DirectoryEntryCount, right.DirectoryEntryCount, &result.DirectoryEntryCount},
		{left.SymlinkTargetBytes, right.SymlinkTargetBytes, &result.SymlinkTargetBytes},
		{left.StripeCacheEntries, right.StripeCacheEntries, &result.StripeCacheEntries},
		{left.StripeCacheDataBytes, right.StripeCacheDataBytes, &result.StripeCacheDataBytes},
		{left.ZeroStripeRangeCount, right.ZeroStripeRangeCount, &result.ZeroStripeRangeCount},
		{left.StripeCacheLockEntries, right.StripeCacheLockEntries, &result.StripeCacheLockEntries},
		{left.DeletionQueueEntries, right.DeletionQueueEntries, &result.DeletionQueueEntries},
		{left.CleanupCandidateCount, right.CleanupCandidateCount, &result.CleanupCandidateCount},
		{left.CleanupCandidateFileCount, right.CleanupCandidateFileCount, &result.CleanupCandidateFileCount},
		{left.CleanupCandidateFileBytes, right.CleanupCandidateFileBytes, &result.CleanupCandidateFileBytes},
		{left.CleanupCandidateReclaimableBytes, right.CleanupCandidateReclaimableBytes, &result.CleanupCandidateReclaimableBytes},
		{left.WritebackQueueEntries, right.WritebackQueueEntries, &result.WritebackQueueEntries},
	}
	for _, field := range fields {
		value, err := add(field.left, field.right)
		if err != nil {
			return RuntimeValues{}, err
		}
		*field.target = value
	}
	return result, nil
}

// Apply replaces only the affected Stripe contribution and its containing
// Object contribution. Each envelope replaces the exact BaseRevision with its
// TargetRevision. Replayed deliveries are acknowledged; revision gaps are rejected.
func (i *Inventory) Apply(envelope EventEnvelope) (ApplyResult, error) {
	if envelope.ID == "" || envelope.TargetRevision == 0 || envelope.Event == nil || envelope.TargetRevision <= envelope.BaseRevision {
		return ApplyResult{}, fmt.Errorf("%w: event ID, advancing revision, and event are required", ErrInvalidInventoryEvent)
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if !i.ready {
		return ApplyResult{}, ErrInventoryNotInitialized
	}
	if envelope.TargetRevision <= i.lastRevision {
		return ApplyResult{}, nil
	}
	if envelope.BaseRevision != i.lastRevision {
		return ApplyResult{}, fmt.Errorf("%w: base=%d current=%d", ErrInventoryRevisionGap, envelope.BaseRevision, i.lastRevision)
	}
	if envelope.ID == i.lastEventID {
		return ApplyResult{}, fmt.Errorf("%w: event ID reused at a new revision", ErrInvalidInventoryEvent)
	}

	switch event := envelope.Event.(type) {
	case DriveControlReferenceChanged:
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.driveControlReferences == nil {
			i.driveControlReferences = make(map[string]DriveControlReferenceChanged)
		}
		old, exists := i.driveControlReferences[event.WWN]
		i.driveControlReferences[event.WWN] = event
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: !exists || old != event}, nil
	case *DriveControlReferenceChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.driveControlReferences == nil {
			i.driveControlReferences = make(map[string]DriveControlReferenceChanged)
		}
		old, exists := i.driveControlReferences[event.WWN]
		i.driveControlReferences[event.WWN] = *event
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: !exists || old != *event}, nil
	case OrchestrationNamespaceObjectChanged:
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.namespaceObjects == nil {
			i.namespaceObjects = make(map[shared.ObjectID]NamespaceObjectState)
		}
		old, exists := i.namespaceObjects[event.Object.ObjectID]
		if event.Object.Present {
			if exists && !event.Object.OpenCountKnown {
				event.Object.OpenCount = old.OpenCount
				event.Object.OpenCountKnown = old.OpenCountKnown
			}
			i.namespaceObjects[event.Object.ObjectID] = event.Object
		} else {
			delete(i.namespaceObjects, event.Object.ObjectID)
		}
		updated, remains := i.namespaceObjects[event.Object.ObjectID]
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: remains != exists || (remains && old != updated)}, nil
	case *OrchestrationNamespaceObjectChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.namespaceObjects == nil {
			i.namespaceObjects = make(map[shared.ObjectID]NamespaceObjectState)
		}
		old, exists := i.namespaceObjects[event.Object.ObjectID]
		if event.Object.Present {
			if exists && !event.Object.OpenCountKnown {
				event.Object.OpenCount = old.OpenCount
				event.Object.OpenCountKnown = old.OpenCountKnown
			}
			i.namespaceObjects[event.Object.ObjectID] = event.Object
		} else {
			delete(i.namespaceObjects, event.Object.ObjectID)
		}
		updated, remains := i.namespaceObjects[event.Object.ObjectID]
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: remains != exists || (remains && old != updated)}, nil
	case DriveObservationChanged:
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.driveObservations == nil {
			i.driveObservations = make(map[string]DriveObservation)
		}
		old, exists := i.driveObservations[event.Observation.DriveID]
		if exists && old.CapacityAvailable {
			i.adjustDriveCapacity(old.Capacity, false)
			i.driveCapacityAvailableCount--
		}
		if event.Observation.Present {
			i.driveObservations[event.Observation.DriveID] = event.Observation
			if event.Observation.CapacityAvailable {
				i.adjustDriveCapacity(event.Observation.Capacity, true)
				i.driveCapacityAvailableCount++
			}
		} else {
			delete(i.driveObservations, event.Observation.DriveID)
		}
		i.commitRevision(envelope)
		_, remains := i.driveObservations[event.Observation.DriveID]
		return ApplyResult{Applied: true, Changed: remains != exists || (remains && old != event.Observation)}, nil
	case *DriveObservationChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.driveObservations == nil {
			i.driveObservations = make(map[string]DriveObservation)
		}
		old, exists := i.driveObservations[event.Observation.DriveID]
		if exists && old.CapacityAvailable {
			i.adjustDriveCapacity(old.Capacity, false)
			i.driveCapacityAvailableCount--
		}
		if event.Observation.Present {
			i.driveObservations[event.Observation.DriveID] = event.Observation
			if event.Observation.CapacityAvailable {
				i.adjustDriveCapacity(event.Observation.Capacity, true)
				i.driveCapacityAvailableCount++
			}
		} else {
			delete(i.driveObservations, event.Observation.DriveID)
		}
		i.commitRevision(envelope)
		_, remains := i.driveObservations[event.Observation.DriveID]
		return ApplyResult{Applied: true, Changed: remains != exists || (remains && old != event.Observation)}, nil
	case BackgroundWorkerStateChanged:
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.backgroundWorkerStates == nil {
			i.backgroundWorkerStates = make(map[string]BackgroundWorkerStateChanged)
		}
		old, exists := i.backgroundWorkerStates[event.ID]
		if event.Present {
			i.backgroundWorkerStates[event.ID] = event
		} else {
			delete(i.backgroundWorkerStates, event.ID)
		}
		updated, remains := i.backgroundWorkerStates[event.ID]
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: remains != exists || (remains && old != updated)}, nil
	case *BackgroundWorkerStateChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.backgroundWorkerStates == nil {
			i.backgroundWorkerStates = make(map[string]BackgroundWorkerStateChanged)
		}
		old, exists := i.backgroundWorkerStates[event.ID]
		if event.Present {
			i.backgroundWorkerStates[event.ID] = *event
		} else {
			delete(i.backgroundWorkerStates, event.ID)
		}
		updated, remains := i.backgroundWorkerStates[event.ID]
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: remains != exists || (remains && old != updated)}, nil
	case OrchestrationObjectMembershipChanged:
		changed, err := i.applyOrchestrationObjectMembershipLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationObjectMembershipChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationObjectMembershipLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationHeaderMembershipChanged:
		changed, err := i.applyOrchestrationHeaderMembershipLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationHeaderMembershipChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationHeaderMembershipLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationDirectoryEntryChanged:
		changed, err := i.applyOrchestrationDirectoryEntryLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationDirectoryEntryChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationDirectoryEntryLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationSymlinkTargetChanged:
		changed, err := i.applyOrchestrationSymlinkTargetLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationStripeCacheEntryChanged:
		changed, err := i.applyOrchestrationStripeCacheEntryLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationStripeCacheEntryChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationStripeCacheEntryLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationStripeCacheLockChanged:
		changed, err := i.applyOrchestrationStripeCacheLockLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationStripeCacheLockChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationStripeCacheLockLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationCleanupCandidateFileChanged:
		changed, err := i.applyCleanupCandidateFileChangedLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationCleanupCandidateFileChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyCleanupCandidateFileChangedLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationZeroStripeRangeChanged:
		changed, err := i.applyOrchestrationZeroStripeRangeLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationZeroStripeRangeChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationZeroStripeRangeLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationSymlinkTargetChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationSymlinkTargetLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationWritebackQueueEntryChanged:
		changed, err := i.applyOrchestrationWritebackQueueEntryLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationWritebackQueueEntryChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationWritebackQueueEntryLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationDeletionQueueEntryChanged:
		changed, err := i.applyOrchestrationDeletionQueueEntryLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationDeletionQueueEntryChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationDeletionQueueEntryLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationProtectedObjectChanged:
		changed, err := i.applyOrchestrationProtectedObjectLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationProtectedObjectChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationProtectedObjectLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OrchestrationInitializationWarningChanged:
		changed, err := i.applyOrchestrationInitializationWarningLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *OrchestrationInitializationWarningChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyOrchestrationInitializationWarningLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case OperationCompleted:
		if err := i.applyOperationEventLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *OperationCompleted:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := i.applyOperationEventLocked(*event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case ReadErrorObserved:
		if err := i.applyReadErrorEventLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *ReadErrorObserved:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := i.applyReadErrorEventLocked(*event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case DomainOperationCompleted:
		if err := i.applyDomainOperationLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *DomainOperationCompleted:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := i.applyDomainOperationLocked(*event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case IOReadErrorFileObserved:
		if err := i.applyIOReadErrorFileLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *IOReadErrorFileObserved:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := i.applyIOReadErrorFileLocked(*event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case DistributionChunkOperationCompleted:
		if err := i.applyDistributionChunkLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *DistributionChunkOperationCompleted:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := i.applyDistributionChunkLocked(*event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case DistributionIntegrityErrorObserved:
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.distributionIntegrityErrors == ^uint64(0) {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		i.distributionIntegrityErrors++
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *DistributionIntegrityErrorObserved:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.distributionIntegrityErrors == ^uint64(0) {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		i.distributionIntegrityErrors++
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case DistributionRecoveryCompleted:
		if event.Success {
			if i.distributionRecoveries == ^uint64(0) {
				return ApplyResult{}, ErrInvalidInventoryEvent
			}
			i.distributionRecoveries++
		} else {
			if i.distributionRecoveryFailures == ^uint64(0) {
				return ApplyResult{}, ErrInvalidInventoryEvent
			}
			i.distributionRecoveryFailures++
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *DistributionRecoveryCompleted:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if event.Success {
			if i.distributionRecoveries == ^uint64(0) {
				return ApplyResult{}, ErrInvalidInventoryEvent
			}
			i.distributionRecoveries++
		} else {
			if i.distributionRecoveryFailures == ^uint64(0) {
				return ApplyResult{}, ErrInvalidInventoryEvent
			}
			i.distributionRecoveryFailures++
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case DistributionStripeLockCountChanged:
		if err := i.replaceDistributionStripeLockCountLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *DistributionStripeLockCountChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := i.replaceDistributionStripeLockCountLocked(*event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case DistributionChunkCacheResidencyChanged:
		changed, err := i.applyDistributionChunkCacheResidencyLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionChunkCacheResidencyChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionChunkCacheResidencyLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionVersionMembershipChanged:
		changed, err := i.applyDistributionVersionMembershipLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionVersionMembershipChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionVersionMembershipLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionObjectIndexChanged:
		changed, err := i.applyDistributionObjectIndexLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionObjectIndexChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionObjectIndexLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionCurrentStripeChanged:
		changed, err := i.applyDistributionCurrentStripeLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionCurrentStripeChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionCurrentStripeLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionOrphanChanged:
		changed, err := i.applyDistributionOrphanLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionOrphanChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionOrphanLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionVersionStateChanged:
		changed, err := i.applyDistributionVersionStateLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionVersionStateChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionVersionStateLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionVersionChunkChanged:
		changed, err := i.applyDistributionVersionChunkLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionVersionChunkChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionVersionChunkLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionVersionMissingChanged:
		changed, err := i.applyDistributionVersionMissingLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionVersionMissingChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionVersionMissingLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionVersionClassificationChanged:
		changed, err := i.applyDistributionVersionClassificationLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionVersionClassificationChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionVersionClassificationLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case DistributionStripeStateChanged:
		changed, err := i.applyDistributionStripeStateLocked(event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case *DistributionStripeStateChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		changed, err := i.applyDistributionStripeStateLocked(*event)
		if err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: changed}, nil
	case NamespaceUnlinked:
		i.commitRevision(envelope)
		return ApplyResult{Applied: true}, nil
	case *NamespaceUnlinked:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true}, nil
	}

	key, ok := inventoryEventFileKey(envelope.Event)
	if !ok {
		return ApplyResult{}, fmt.Errorf("%w: unsupported event type %T", ErrInvalidInventoryEvent, envelope.Event)
	}
	if err := validateInventoryFileKey(key); err != nil {
		return ApplyResult{}, err
	}
	identity := stripeIdentity{objectID: key.ObjectID, stripeID: key.StripeID}
	current := i.stripes[identity]

	stripe := current
	if stripe == nil {
		stripe = &stripeInventory{versions: make(map[versionIdentity]*versionInventory)}
	}
	wasActive := current != nil && len(current.versions) > 0
	oldSummary := stripe.summary
	versionKey := versionIdentity{version: key.StripeVersion}
	version := stripe.versions[versionKey]
	oldVersionSummary := summarizeVersion(version)
	changed, err := applyInventoryEvent(stripe, key, envelope.Event)
	if err != nil {
		return ApplyResult{}, err
	}
	version = stripe.versions[versionKey]
	newVersionSummary := summarizeVersion(version)
	applyVersionSummaryDelta(stripe, oldVersionSummary, newVersionSummary)
	newSummary := stripe.summary
	object := i.objects[key.ObjectID]
	objectExisted := object != nil
	if object == nil {
		object = &objectInventory{stripes: make(map[stripeIdentity]stripeSummary)}
	}
	oldRecoverable := object.recoverableStripes > 0 && object.unrecoverableStripes == 0
	oldUnrecoverable := object.unrecoverableStripes > 0
	isActive := len(stripe.versions) > 0
	if wasActive && !isActive {
		removeStripeSummary(object, identity, oldSummary)
	} else if isActive {
		replaceStripeSummary(object, identity, oldSummary, newSummary, wasActive)
	}
	if isActive {
		i.stripes[identity] = stripe
	} else {
		delete(i.stripes, identity)
	}
	if len(object.stripes) == 0 {
		delete(i.objects, key.ObjectID)
	} else {
		i.objects[key.ObjectID] = object
	}
	newRecoverable := object.recoverableStripes > 0 && object.unrecoverableStripes == 0
	newUnrecoverable := object.unrecoverableStripes > 0

	if !wasActive && isActive {
		i.metrics.StripeCount++
	} else if wasActive && !isActive {
		i.metrics.StripeCount--
	}
	i.metrics.RegisteredPhysicalFileCount = applyUnsignedDelta(i.metrics.RegisteredPhysicalFileCount, oldSummary.registered, newSummary.registered)
	i.metrics.ConfirmedMissingFileCount = applyUnsignedDelta(i.metrics.ConfirmedMissingFileCount, oldSummary.missing, newSummary.missing)
	if !objectExisted && len(object.stripes) > 0 {
		i.metrics.ObjectCount++
	} else if objectExisted && len(object.stripes) == 0 {
		i.metrics.ObjectCount--
	}
	if oldRecoverable != newRecoverable {
		if newRecoverable {
			i.metrics.RecoverableMissingFiles++
		} else {
			i.metrics.RecoverableMissingFiles--
		}
	}
	if oldUnrecoverable != newUnrecoverable {
		if newUnrecoverable {
			i.metrics.UnrecoverableMissingFiles++
		} else {
			i.metrics.UnrecoverableMissingFiles--
		}
	}
	i.runtimeAggregate.RecoverableMissingFiles = i.metrics.RecoverableMissingFiles
	i.runtimeAggregate.UnrecoverableMissingFiles = i.metrics.UnrecoverableMissingFiles
	i.commitRevision(envelope)
	return ApplyResult{Applied: true, Changed: changed}, nil
}

const recentMetricsLimit = 1000

type operationSample struct {
	success   bool
	duration  time.Duration
	errorType string
}

type durationEntry struct {
	sequence uint64
	duration time.Duration
}

// durationDeque is a fixed-capacity monotonic queue. Each sample enters and
// leaves at most once, so rolling extrema update in amortized O(1) without
// rescanning the retained 1,000-operation window.
type durationDeque struct {
	entries [recentMetricsLimit]durationEntry
	head    int
	tail    int
	count   int
}

func (queue *durationDeque) expire(sequence uint64) {
	for queue.count > 0 && queue.entries[queue.head].sequence <= sequence {
		queue.head = (queue.head + 1) % recentMetricsLimit
		queue.count--
	}
}

func (queue *durationDeque) push(sequence uint64, duration time.Duration, minimum bool) {
	for queue.count > 0 {
		last := (queue.tail - 1 + recentMetricsLimit) % recentMetricsLimit
		value := queue.entries[last].duration
		if (minimum && value < duration) || (!minimum && value > duration) {
			break
		}
		queue.tail = last
		queue.count--
	}
	queue.entries[queue.tail] = durationEntry{sequence: sequence, duration: duration}
	queue.tail = (queue.tail + 1) % recentMetricsLimit
	queue.count++
}

func (queue *durationDeque) value() time.Duration {
	if queue.count == 0 {
		return 0
	}
	return queue.entries[queue.head].duration
}

type operationState struct {
	successCount  uint64
	failureCount  uint64
	totalDuration time.Duration
	samples       [recentMetricsLimit]operationSample
	next          int
	count         int
	sequence      uint64
	maxDurations  durationDeque
	recent        RecentOperationMetrics
}

type readErrorSample struct {
	objectID  shared.ObjectID
	errorType string
}

type RecentOperationMetrics struct {
	ProcessedCount uint64
	SuccessCount   uint64
	FailureCount   uint64
	TotalDuration  time.Duration
	MaxDuration    time.Duration
	ErrorTypes     map[string]uint64
}

type OperationMetrics struct {
	SuccessCount  uint64
	FailureCount  uint64
	TotalDuration time.Duration
	Recent        RecentOperationMetrics
}

type ObjectReadErrorMetrics struct {
	ObjectID        shared.ObjectID
	OccurrenceCount uint64
}

type RecentReadErrorMetrics struct {
	OccurrenceCount   uint64
	UniqueObjectCount uint64
	ErrorTypes        map[string]uint64
}

type ReadErrorMetrics struct {
	OccurrenceCount   uint64
	UniqueObjectCount uint64
	ByObject          []ObjectReadErrorMetrics
	Recent            RecentReadErrorMetrics
}

type DistributionStripeAggregate struct {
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

// OrchestrationMetricsSnapshot contains only the fields returned by the
// detailed Orchestration GetMetrics API. It deliberately excludes unrelated
// domain and Distribution diagnostics.
type OrchestrationMetricsSnapshot struct {
	Runtime           RuntimeAggregate
	CleanupCandidates []CleanupCandidate
	Operations        map[OperationName]OperationMetrics
	ReadErrors        ReadErrorMetrics
}

type MetricsSnapshot struct {
	Inventory                    InventoryMetrics
	Runtime                      RuntimeAggregate
	CleanupCandidates            []CleanupCandidate
	Operations                   map[OperationName]OperationMetrics
	ReadErrors                   ReadErrorMetrics
	DomainOperations             map[DiagnosticDomain]map[string]DomainOperationMetrics
	IOReadErrors                 IOReadErrorMetrics
	DistributionChunks           map[DistributionChunkOperation]DistributionChunkMetrics
	DistributionIntegrityErrors  uint64
	DistributionRecoveries       uint64
	DistributionRecoveryFailures uint64
	DistributionCache            DistributionCacheContribution
	DistributionStripes          DistributionStripeAggregate
}

func allOperationNames() []OperationName {
	return []OperationName{
		OperationCreate, OperationMkdir, OperationSymlink, OperationLink, OperationUnlink,
		OperationRmdir, OperationRename, OperationLookup, OperationGetAttr, OperationReadDir,
		OperationOpen, OperationRelease, OperationRead, OperationWrite, OperationTruncate,
		OperationSetAttr, OperationReadLink, OperationFlush, OperationFsync, OperationStatFs,
		OperationCleanup, OperationInspectNamespace, OperationStartCleanupWorker,
		OperationStopCleanupWorker, OperationSetCleanupPermissionStore, OperationWritebackNext,
		OperationEvictCleanStripeCache,
	}
}

func (i *Inventory) commitRevision(envelope EventEnvelope) {
	i.lastRevision = envelope.TargetRevision
	i.lastEventID = envelope.ID
	i.metrics.Revision = envelope.TargetRevision
}

func (i *Inventory) applyOrchestrationWritebackQueueEntryLocked(event OrchestrationWritebackQueueEntryChanged) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	objectID, exists := i.orchestrationWritebackQueueEntries[event.QueueEntryID]
	if exists {
		if objectID != event.ObjectID {
			return false, fmt.Errorf("%w: Writeback QueueEntryID is bound to another Object", ErrInventoryEventConflict)
		}
		if event.Present {
			return false, nil
		}
		if i.runtimeAggregate.WritebackQueueEntries == 0 {
			return false, ErrInvalidInventoryEvent
		}
		delete(i.orchestrationWritebackQueueEntries, event.QueueEntryID)
		i.runtimeAggregate.WritebackQueueEntries--
		return true, nil
	}
	if !event.Present {
		return false, nil
	}
	next, ok := addMetricCount(i.runtimeAggregate.WritebackQueueEntries, 1)
	if !ok {
		return false, ErrInvalidInventoryEvent
	}
	i.orchestrationWritebackQueueEntries[event.QueueEntryID] = event.ObjectID
	i.runtimeAggregate.WritebackQueueEntries = next
	return true, nil
}

func (i *Inventory) applyOrchestrationDeletionQueueEntryLocked(event OrchestrationDeletionQueueEntryChanged) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	_, exists := i.orchestrationDeletionQueueIDs[event.ObjectID]
	if exists == event.Present {
		return false, nil
	}
	if event.Present {
		if _, objectExists := i.orchestrationObjectIDs[event.ObjectID]; !objectExists {
			return false, fmt.Errorf("%w: DeletionQueue Object is not registered", ErrInventoryEventConflict)
		}
		next, ok := addMetricCount(i.runtimeAggregate.DeletionQueueEntries, 1)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		i.orchestrationDeletionQueueIDs[event.ObjectID] = struct{}{}
		i.runtimeAggregate.DeletionQueueEntries = next
		return true, nil
	}
	if i.runtimeAggregate.DeletionQueueEntries == 0 {
		return false, ErrInvalidInventoryEvent
	}
	delete(i.orchestrationDeletionQueueIDs, event.ObjectID)
	i.runtimeAggregate.DeletionQueueEntries--
	return true, nil
}

func (i *Inventory) applyOrchestrationProtectedObjectLocked(event OrchestrationProtectedObjectChanged) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	_, exists := i.orchestrationProtectedObjectIDs[event.ObjectID]
	if exists == event.Present {
		return false, nil
	}
	if event.Present {
		if _, objectExists := i.orchestrationObjectIDs[event.ObjectID]; !objectExists {
			return false, fmt.Errorf("%w: protected Object is not registered", ErrInventoryEventConflict)
		}
		next, ok := addMetricCount(i.runtimeAggregate.ProtectedObjectEntries, 1)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		i.orchestrationProtectedObjectIDs[event.ObjectID] = struct{}{}
		i.runtimeAggregate.ProtectedObjectEntries = next
		return true, nil
	}
	if i.runtimeAggregate.ProtectedObjectEntries == 0 {
		return false, ErrInvalidInventoryEvent
	}
	delete(i.orchestrationProtectedObjectIDs, event.ObjectID)
	i.runtimeAggregate.ProtectedObjectEntries--
	return true, nil
}

func (i *Inventory) applyOrchestrationInitializationWarningLocked(event OrchestrationInitializationWarningChanged) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := initializationWarningIdentity{objectID: event.ObjectID, reason: event.Reason}
	_, exists := i.orchestrationInitializationWarnings[identity]
	if exists == event.Present {
		return false, nil
	}
	if event.Present {
		if _, objectExists := i.orchestrationObjectIDs[event.ObjectID]; !objectExists {
			return false, fmt.Errorf("%w: InitializationWarning Object is not registered", ErrInventoryEventConflict)
		}
		if _, headerExists := i.orchestrationHeaderIDs[event.ObjectID]; !headerExists {
			return false, fmt.Errorf("%w: InitializationWarning Header is not registered", ErrInventoryEventConflict)
		}
		next, ok := addMetricCount(i.runtimeAggregate.InitializationWarnings, 1)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		i.orchestrationInitializationWarnings[identity] = struct{}{}
		i.runtimeAggregate.InitializationWarnings = next
		return true, nil
	}
	if i.runtimeAggregate.InitializationWarnings == 0 {
		return false, ErrInvalidInventoryEvent
	}
	delete(i.orchestrationInitializationWarnings, identity)
	i.runtimeAggregate.InitializationWarnings--
	return true, nil
}

func (i *Inventory) applyOrchestrationSymlinkTargetLocked(event OrchestrationSymlinkTargetChanged) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	current, exists := i.symlinkTargetBytesByObject[event.ObjectID]
	if event.Present {
		if _, objectExists := i.orchestrationObjectIDs[event.ObjectID]; !objectExists {
			return false, fmt.Errorf("%w: Symlink target Object is not registered", ErrInventoryEventConflict)
		}
		if _, headerExists := i.orchestrationHeaderIDs[event.ObjectID]; !headerExists {
			return false, fmt.Errorf("%w: Symlink target Header is not registered", ErrInventoryEventConflict)
		}
		if exists && current == event.TargetBytes {
			return false, nil
		}
		base := i.runtimeAggregate.SymlinkTargetBytes
		if exists {
			if base < current {
				return false, ErrInvalidInventoryEvent
			}
			base -= current
		}
		next, ok := addMetricCount(base, event.TargetBytes)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		i.symlinkTargetBytesByObject[event.ObjectID] = event.TargetBytes
		i.runtimeAggregate.SymlinkTargetBytes = next
		return true, nil
	}
	if !exists {
		return false, nil
	}
	if i.runtimeAggregate.SymlinkTargetBytes < current {
		return false, ErrInvalidInventoryEvent
	}
	i.runtimeAggregate.SymlinkTargetBytes -= current
	delete(i.symlinkTargetBytesByObject, event.ObjectID)
	return true, nil
}

func (i *Inventory) applyOrchestrationDirectoryEntryLocked(event OrchestrationDirectoryEntryChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	entries := i.directoryEntriesByParent[event.ParentID]
	current, exists := entries[event.Name]
	next := directoryEntryIdentity{parentID: event.ParentID, name: event.Name, objectID: event.ObjectID, kind: event.ObjectKind}
	if event.Present {
		if exists {
			if current == next {
				return false, nil
			}
			return false, fmt.Errorf("%w: Directory slot %s/%s already identifies Object %s", ErrInventoryEventConflict, event.ParentID.String(), event.Name, current.objectID.String())
		}
		nextCount, ok := addMetricCount(i.runtimeAggregate.DirectoryEntryCount, 1)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		if entries == nil {
			entries = make(map[string]directoryEntryIdentity)
			i.directoryEntriesByParent[event.ParentID] = entries
		}
		entries[event.Name] = next
		i.runtimeAggregate.DirectoryEntryCount = nextCount
		return true, nil
	}
	if !exists {
		return false, nil
	}
	if current != next {
		return false, fmt.Errorf("%w: Directory removal identity does not match current slot", ErrInventoryEventConflict)
	}
	if i.runtimeAggregate.DirectoryEntryCount == 0 {
		return false, ErrInvalidInventoryEvent
	}
	delete(entries, event.Name)
	if len(entries) == 0 {
		delete(i.directoryEntriesByParent, event.ParentID)
	}
	i.runtimeAggregate.DirectoryEntryCount--
	return true, nil
}

func (i *Inventory) applyOrchestrationStripeCacheEntryLocked(event OrchestrationStripeCacheEntryChanged) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	if _, ok := i.orchestrationObjectIDs[event.ObjectID]; !ok {
		return false, fmt.Errorf("%w: Stripe Cache Object is not registered", ErrInventoryEventConflict)
	}
	identity := stripeCacheEntryIdentity{objectID: event.ObjectID, stripeID: event.StripeID}
	if event.Revision <= i.orchestrationStripeCacheRevisions[identity] {
		return false, nil
	}
	entries := i.orchestrationStripeCacheEntries[event.ObjectID]
	previous, exists := entries[event.StripeID]
	if event.Present == exists && (!event.Present || previous == event.SizeBytes) {
		i.orchestrationStripeCacheRevisions[identity] = event.Revision
		return false, nil
	}
	updated := i.runtimeAggregate
	if event.Present {
		if !exists {
			n, ok := addMetricCount(updated.StripeCacheEntries, 1)
			if !ok {
				return false, ErrInvalidInventoryEvent
			}
			updated.StripeCacheEntries = n
		} else {
			if updated.StripeCacheDataBytes < previous {
				return false, ErrInvalidInventoryEvent
			}
			updated.StripeCacheDataBytes -= previous
		}
		n, ok := addMetricCount(updated.StripeCacheDataBytes, event.SizeBytes)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		updated.StripeCacheDataBytes = n
		if entries == nil {
			entries = make(map[uint64]uint64)
			i.orchestrationStripeCacheEntries[event.ObjectID] = entries
		}
		entries[event.StripeID] = event.SizeBytes
	} else {
		if !exists {
			i.orchestrationStripeCacheRevisions[identity] = event.Revision
			return false, nil
		}
		if updated.StripeCacheEntries == 0 || updated.StripeCacheDataBytes < previous {
			return false, ErrInvalidInventoryEvent
		}
		updated.StripeCacheEntries--
		updated.StripeCacheDataBytes -= previous
		delete(entries, event.StripeID)
		if len(entries) == 0 {
			delete(i.orchestrationStripeCacheEntries, event.ObjectID)
		}
	}
	i.runtimeAggregate = updated
	i.orchestrationStripeCacheRevisions[identity] = event.Revision
	return true, nil
}

func (i *Inventory) applyOrchestrationStripeCacheLockLocked(event OrchestrationStripeCacheLockChanged) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	if _, ok := i.orchestrationObjectIDs[event.ObjectID]; !ok {
		// A runtimeFile may outlive Namespace membership briefly while its final
		// Stripe lock holder releases. Such late lock facts cannot contribute to
		// the public Namespace-scoped metric and are intentionally ignored.
		return false, nil
	}
	identity := stripeCacheEntryIdentity{objectID: event.ObjectID, stripeID: event.StripeID}
	if event.Revision <= i.orchestrationStripeCacheLockRevisions[identity] {
		return false, nil
	}
	locks := i.orchestrationStripeCacheLocks[event.ObjectID]
	_, exists := locks[event.StripeID]
	if exists == event.Present {
		i.orchestrationStripeCacheLockRevisions[identity] = event.Revision
		return false, nil
	}
	if event.Present {
		n, ok := addMetricCount(i.runtimeAggregate.StripeCacheLockEntries, 1)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		if locks == nil {
			locks = make(map[uint64]struct{})
			i.orchestrationStripeCacheLocks[event.ObjectID] = locks
		}
		locks[event.StripeID] = struct{}{}
		i.runtimeAggregate.StripeCacheLockEntries = n
	} else {
		if i.runtimeAggregate.StripeCacheLockEntries == 0 {
			return false, ErrInvalidInventoryEvent
		}
		delete(locks, event.StripeID)
		if len(locks) == 0 {
			delete(i.orchestrationStripeCacheLocks, event.ObjectID)
		}
		i.runtimeAggregate.StripeCacheLockEntries--
	}
	i.orchestrationStripeCacheLockRevisions[identity] = event.Revision
	return true, nil
}

func (i *Inventory) applyOrchestrationObjectMembershipLocked(event OrchestrationObjectMembershipChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	_, exists := i.orchestrationObjectIDs[event.ObjectID]
	if exists == event.Present {
		return false, nil
	}
	if event.Present {
		next, ok := addMetricCount(i.runtimeAggregate.NamespaceObjectCount, 1)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		i.orchestrationObjectIDs[event.ObjectID] = struct{}{}
		i.runtimeAggregate.NamespaceObjectCount = next
		return true, nil
	}
	if i.runtimeAggregate.NamespaceObjectCount == 0 {
		return false, ErrInvalidInventoryEvent
	}
	for key := range i.cleanupCandidateFilesByObject[event.ObjectID] {
		revision := i.cleanupCandidateFileRevisions[key] + 1
		if revision == 0 {
			return false, ErrInvalidInventoryEvent
		}
		if _, err := i.applyCleanupCandidateFileChangedLocked(OrchestrationCleanupCandidateFileChanged{FileKey: key.fileKey, DriveIndex: key.driveIndex, Method: key.method, Present: false, Revision: revision}); err != nil {
			return false, err
		}
	}
	ranges := i.zeroStripeRangesByObject[event.ObjectID]
	if i.runtimeAggregate.ZeroStripeRangeCount < uint64(len(ranges)) {
		return false, ErrInvalidInventoryEvent
	}
	if entries := i.orchestrationStripeCacheEntries[event.ObjectID]; len(entries) > 0 {
		for stripeID, size := range entries {
			if i.runtimeAggregate.StripeCacheEntries == 0 || i.runtimeAggregate.StripeCacheDataBytes < size {
				return false, ErrInvalidInventoryEvent
			}
			i.runtimeAggregate.StripeCacheEntries--
			i.runtimeAggregate.StripeCacheDataBytes -= size
			delete(i.orchestrationStripeCacheRevisions, stripeCacheEntryIdentity{objectID: event.ObjectID, stripeID: stripeID})
		}
		delete(i.orchestrationStripeCacheEntries, event.ObjectID)
	}
	if locks := i.orchestrationStripeCacheLocks[event.ObjectID]; len(locks) > 0 {
		if i.runtimeAggregate.StripeCacheLockEntries < uint64(len(locks)) {
			return false, ErrInvalidInventoryEvent
		}
		i.runtimeAggregate.StripeCacheLockEntries -= uint64(len(locks))
		delete(i.orchestrationStripeCacheLocks, event.ObjectID)
	}
	for identity := range i.orchestrationStripeCacheLockRevisions {
		if identity.objectID == event.ObjectID {
			delete(i.orchestrationStripeCacheLockRevisions, identity)
		}
	}
	delete(i.orchestrationObjectIDs, event.ObjectID)
	i.runtimeAggregate.NamespaceObjectCount--
	if len(ranges) > 0 {
		i.runtimeAggregate.ZeroStripeRangeCount -= uint64(len(ranges))
		delete(i.zeroStripeRangesByObject, event.ObjectID)
	}
	return true, nil
}

func (i *Inventory) applyOrchestrationHeaderMembershipLocked(event OrchestrationHeaderMembershipChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	_, exists := i.orchestrationHeaderIDs[event.ObjectID]
	if exists == event.Present {
		return false, nil
	}
	if event.Present {
		next, ok := addMetricCount(i.runtimeAggregate.HeaderIndexEntries, 1)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		i.orchestrationHeaderIDs[event.ObjectID] = struct{}{}
		i.runtimeAggregate.HeaderIndexEntries = next
		return true, nil
	}
	if i.runtimeAggregate.HeaderIndexEntries == 0 {
		return false, ErrInvalidInventoryEvent
	}
	delete(i.orchestrationHeaderIDs, event.ObjectID)
	i.runtimeAggregate.HeaderIndexEntries--
	return true, nil
}

func (i *Inventory) applyOrchestrationZeroStripeRangeLocked(event OrchestrationZeroStripeRangeChanged) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	if _, exists := i.orchestrationObjectIDs[event.ObjectID]; !exists {
		return false, fmt.Errorf("%w: zero Stripe range Object is not registered", ErrInventoryEventConflict)
	}
	ranges := i.zeroStripeRangesByObject[event.ObjectID]
	_, exists := ranges[event.Range]
	if exists == event.Present {
		return false, nil
	}
	if event.Present {
		next, ok := addMetricCount(i.runtimeAggregate.ZeroStripeRangeCount, 1)
		if !ok {
			return false, ErrInvalidInventoryEvent
		}
		if ranges == nil {
			ranges = make(map[ZeroStripeRangeIdentity]struct{})
			i.zeroStripeRangesByObject[event.ObjectID] = ranges
		}
		ranges[event.Range] = struct{}{}
		i.runtimeAggregate.ZeroStripeRangeCount = next
		return true, nil
	}
	if i.runtimeAggregate.ZeroStripeRangeCount == 0 {
		return false, ErrInvalidInventoryEvent
	}
	delete(ranges, event.Range)
	if len(ranges) == 0 {
		delete(i.zeroStripeRangesByObject, event.ObjectID)
	}
	i.runtimeAggregate.ZeroStripeRangeCount--
	return true, nil
}

func (i *Inventory) applyCleanupCandidateFileChangedLocked(event OrchestrationCleanupCandidateFileChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	key := cleanupCandidateFileKey{fileKey: event.FileKey, driveIndex: event.DriveIndex, method: event.Method}
	if event.Revision <= i.cleanupCandidateFileRevisions[key] {
		return false, nil
	}
	if event.Present {
		if _, exists := i.orchestrationObjectIDs[event.FileKey.ObjectID]; !exists {
			return false, fmt.Errorf("%w: Cleanup candidate Object is not registered", ErrInventoryEventConflict)
		}
	}
	previousSize, exists := i.cleanupCandidateFiles[key]
	if event.Present && exists && previousSize == event.SizeBytes {
		i.cleanupCandidateFileRevisions[key] = event.Revision
		return false, nil
	}
	if !event.Present && !exists {
		i.cleanupCandidateFileRevisions[key] = event.Revision
		return false, nil
	}
	before := i.cleanupCandidateAggregate["cleanup-candidates"]
	after := before
	groupKey := cleanupCandidateGroupKey{driveIndex: event.DriveIndex, method: event.Method}
	group := i.cleanupCandidateGroups[groupKey]
	group.Method = event.Method
	group.DriveIndex = event.DriveIndex
	if event.Present {
		if exists {
			if event.SizeBytes > previousSize {
				delta := event.SizeBytes - previousSize
				var ok bool
				after.CleanupCandidateFileBytes, ok = addMetricCount(after.CleanupCandidateFileBytes, delta)
				if !ok {
					return false, ErrInvalidInventoryEvent
				}
				group.FileBytes, ok = addMetricCount(group.FileBytes, delta)
				if !ok {
					return false, ErrInvalidInventoryEvent
				}
				if event.Method == CleanupMethodDeleteOldVersion {
					after.CleanupCandidateReclaimableBytes, ok = addMetricCount(after.CleanupCandidateReclaimableBytes, delta)
					if !ok {
						return false, ErrInvalidInventoryEvent
					}
					group.ReclaimableBytes, ok = addMetricCount(group.ReclaimableBytes, delta)
					if !ok {
						return false, ErrInvalidInventoryEvent
					}
				}
			} else {
				delta := previousSize - event.SizeBytes
				if after.CleanupCandidateFileBytes < delta || group.FileBytes < delta {
					return false, ErrInvalidInventoryEvent
				}
				after.CleanupCandidateFileBytes -= delta
				group.FileBytes -= delta
				if event.Method == CleanupMethodDeleteOldVersion {
					if after.CleanupCandidateReclaimableBytes < delta || group.ReclaimableBytes < delta {
						return false, ErrInvalidInventoryEvent
					}
					after.CleanupCandidateReclaimableBytes -= delta
					group.ReclaimableBytes -= delta
				}
			}

		} else {
			var ok bool
			after.CleanupCandidateCount, ok = addMetricCount(after.CleanupCandidateCount, 1)
			if !ok {
				return false, ErrInvalidInventoryEvent
			}
			after.CleanupCandidateFileCount, ok = addMetricCount(after.CleanupCandidateFileCount, 1)
			if !ok {
				return false, ErrInvalidInventoryEvent
			}
			after.CleanupCandidateFileBytes, ok = addMetricCount(after.CleanupCandidateFileBytes, event.SizeBytes)
			if !ok {
				return false, ErrInvalidInventoryEvent
			}
			group.FileCount++
			group.FileBytes += event.SizeBytes
			if event.Method == CleanupMethodDeleteOldVersion {
				after.CleanupCandidateReclaimableBytes, ok = addMetricCount(after.CleanupCandidateReclaimableBytes, event.SizeBytes)
				if !ok {
					return false, ErrInvalidInventoryEvent
				}
				group.ReclaimableBytes += event.SizeBytes
			}
		}
		i.cleanupCandidateFiles[key] = event.SizeBytes
		if i.cleanupCandidateFilesByObject[event.FileKey.ObjectID] == nil {
			i.cleanupCandidateFilesByObject[event.FileKey.ObjectID] = make(map[cleanupCandidateFileKey]struct{})
		}
		i.cleanupCandidateFilesByObject[event.FileKey.ObjectID][key] = struct{}{}
	} else {
		if after.CleanupCandidateCount == 0 || after.CleanupCandidateFileCount == 0 || after.CleanupCandidateFileBytes < previousSize || group.FileCount == 0 || group.FileBytes < previousSize {
			return false, ErrInvalidInventoryEvent
		}
		after.CleanupCandidateCount--
		after.CleanupCandidateFileCount--
		after.CleanupCandidateFileBytes -= previousSize
		group.FileCount--
		group.FileBytes -= previousSize
		if event.Method == CleanupMethodDeleteOldVersion {
			if after.CleanupCandidateReclaimableBytes < previousSize || group.ReclaimableBytes < previousSize {
				return false, ErrInvalidInventoryEvent
			}
			after.CleanupCandidateReclaimableBytes -= previousSize
			group.ReclaimableBytes -= previousSize
		}
		delete(i.cleanupCandidateFiles, key)
		delete(i.cleanupCandidateFilesByObject[event.FileKey.ObjectID], key)
		if len(i.cleanupCandidateFilesByObject[event.FileKey.ObjectID]) == 0 {
			delete(i.cleanupCandidateFilesByObject, event.FileKey.ObjectID)
		}
	}
	updated := i.runtimeAggregate
	if !applyRuntimeAggregateDelta(&updated, before, after) {
		return false, ErrInvalidInventoryEvent
	}
	i.runtimeAggregate = updated
	i.cleanupCandidateAggregate["cleanup-candidates"] = after
	i.cleanupCandidateFileRevisions[key] = event.Revision
	if group.FileCount == 0 {
		delete(i.cleanupCandidateGroups, groupKey)
	} else {
		i.cleanupCandidateGroups[groupKey] = group
	}
	return true, nil
}

func applyRuntimeAggregateDelta(aggregate *RuntimeAggregate, before, after RuntimeValues) bool {
	updated := *aggregate
	apply := func(current *uint64, old, next uint64) bool {
		value, ok := applyMetricDelta(*current, old, next)
		if ok {
			*current = value
		}
		return ok
	}
	if !apply(&updated.NamespaceObjectCount, before.NamespaceObjectCount, after.NamespaceObjectCount) ||
		!apply(&updated.HeaderIndexEntries, before.HeaderIndexEntries, after.HeaderIndexEntries) ||
		!apply(&updated.DirectoryEntryCount, before.DirectoryEntryCount, after.DirectoryEntryCount) ||
		!apply(&updated.SymlinkTargetBytes, before.SymlinkTargetBytes, after.SymlinkTargetBytes) ||
		!apply(&updated.StripeCacheEntries, before.StripeCacheEntries, after.StripeCacheEntries) ||
		!apply(&updated.StripeCacheDataBytes, before.StripeCacheDataBytes, after.StripeCacheDataBytes) ||
		!apply(&updated.ZeroStripeRangeCount, before.ZeroStripeRangeCount, after.ZeroStripeRangeCount) ||
		!apply(&updated.StripeCacheLockEntries, before.StripeCacheLockEntries, after.StripeCacheLockEntries) ||
		!apply(&updated.DeletionQueueEntries, before.DeletionQueueEntries, after.DeletionQueueEntries) ||
		!apply(&updated.CleanupCandidateCount, before.CleanupCandidateCount, after.CleanupCandidateCount) ||
		!apply(&updated.CleanupCandidateFileCount, before.CleanupCandidateFileCount, after.CleanupCandidateFileCount) ||
		!apply(&updated.CleanupCandidateFileBytes, before.CleanupCandidateFileBytes, after.CleanupCandidateFileBytes) ||
		!apply(&updated.CleanupCandidateReclaimableBytes, before.CleanupCandidateReclaimableBytes, after.CleanupCandidateReclaimableBytes) ||
		!apply(&updated.WritebackQueueEntries, before.WritebackQueueEntries, after.WritebackQueueEntries) {
		return false
	}
	*aggregate = updated
	return true
}

func applyMetricDelta(total, before, after uint64) (uint64, bool) {
	if after >= before {
		delta := after - before
		if ^uint64(0)-total < delta {
			return 0, false
		}
		return total + delta, true
	}
	delta := before - after
	if total < delta {
		return 0, false
	}
	return total - delta, true
}

func (i *Inventory) applyOperationEventLocked(event OperationCompleted) error {
	if err := event.Validate(); err != nil {
		return err
	}
	state := i.operations[event.Name]
	if state == nil {
		return fmt.Errorf("%w: unknown operation %q", ErrInvalidInventoryEvent, event.Name)
	}
	if event.Duration > 0 && state.totalDuration > time.Duration(1<<63-1)-event.Duration {
		return fmt.Errorf("%w: operation duration overflow", ErrInvalidInventoryEvent)
	}
	if event.Success {
		if state.successCount == ^uint64(0) {
			return fmt.Errorf("%w: operation success count overflow", ErrInvalidInventoryEvent)
		}
		state.successCount++
	} else {
		if state.failureCount == ^uint64(0) {
			return fmt.Errorf("%w: operation failure count overflow", ErrInvalidInventoryEvent)
		}
		state.failureCount++
	}
	state.totalDuration += event.Duration
	sample := operationSample{success: event.Success, duration: event.Duration, errorType: event.ErrorType}
	if state.count == recentMetricsLimit {
		evicted := state.samples[state.next]
		state.samples[state.next] = operationSample{}
		i.removeOperationSample(state, evicted)
		state.maxDurations.expire(state.sequence - uint64(state.count))
	} else {
		state.count++
	}
	state.samples[state.next] = sample
	state.next = (state.next + 1) % recentMetricsLimit
	state.maxDurations.push(state.sequence, sample.duration, false)
	state.sequence++
	state.recent.ProcessedCount = uint64(state.count)
	if sample.success {
		state.recent.SuccessCount++
	} else {
		state.recent.FailureCount++
		state.recent.ErrorTypes[sample.errorType]++
	}
	state.recent.TotalDuration += sample.duration
	state.recent.MaxDuration = state.maxDurations.value()
	return nil
}

func (i *Inventory) removeOperationSample(state *operationState, sample operationSample) {
	if sample.success {
		state.recent.SuccessCount--
	} else {
		state.recent.FailureCount--
		if state.recent.ErrorTypes[sample.errorType] <= 1 {
			delete(state.recent.ErrorTypes, sample.errorType)
		} else {
			state.recent.ErrorTypes[sample.errorType]--
		}
	}
	state.recent.TotalDuration -= sample.duration
}

func (i *Inventory) applyReadErrorEventLocked(event ReadErrorObserved) error {
	if err := event.Validate(); err != nil {
		return err
	}
	if i.readErrorOccurrences == ^uint64(0) || i.readErrorObjects[event.ObjectID] == ^uint64(0) {
		return fmt.Errorf("%w: read error count overflow", ErrInvalidInventoryEvent)
	}
	i.readErrorOccurrences++
	i.readErrorObjects[event.ObjectID]++
	sample := readErrorSample{objectID: event.ObjectID, errorType: event.ErrorType}
	if i.readErrorCount == recentMetricsLimit {
		evicted := i.readErrorSamples[i.readErrorNext]
		if i.recentReadErrorObjects[evicted.objectID] <= 1 {
			delete(i.recentReadErrorObjects, evicted.objectID)
		} else {
			i.recentReadErrorObjects[evicted.objectID]--
		}
		if i.recentReadErrorTypes[evicted.errorType] <= 1 {
			delete(i.recentReadErrorTypes, evicted.errorType)
		} else {
			i.recentReadErrorTypes[evicted.errorType]--
		}
	} else {
		i.readErrorCount++
	}
	i.readErrorSamples[i.readErrorNext] = sample
	i.readErrorNext = (i.readErrorNext + 1) % recentMetricsLimit
	i.recentReadErrorObjects[event.ObjectID]++
	i.recentReadErrorTypes[event.ErrorType]++
	return nil
}

type domainOperationSample struct {
	success    bool
	duration   time.Duration
	readErrors uint64
}
type DomainOperationMetrics struct {
	DriveID                  string
	Name                     string
	MinDuration              time.Duration
	MaxDuration              time.Duration
	SuccessCount             uint64
	FailureCount             uint64
	ReadErrorCount           uint64
	UniqueReadErrorFileCount uint64
	TotalDuration            time.Duration
	Recent                   DomainRecentOperationMetrics
}
type DomainRecentOperationMetrics struct {
	ProcessedCount uint64
	SuccessCount   uint64
	FailureCount   uint64
	ReadErrorCount uint64
	TotalDuration  time.Duration
	MinDuration    time.Duration
	MaxDuration    time.Duration
}
type domainOperationState struct {
	metrics      DomainOperationMetrics
	samples      [recentMetricsLimit]domainOperationSample
	next         int
	count        int
	sequence     uint64
	minDurations durationDeque
	maxDurations durationDeque
}

func (state *domainOperationState) apply(event DomainOperationCompleted) error {
	if err := event.Validate(); err != nil {
		return err
	}
	return state.applyValidated(event)
}

func (state *domainOperationState) applyValidated(event DomainOperationCompleted) error {
	if event.Duration > 0 && state.metrics.TotalDuration > time.Duration(1<<63-1)-event.Duration {
		return fmt.Errorf("%w: domain operation duration overflow", ErrInvalidInventoryEvent)
	}
	isFirstOperation := state.metrics.SuccessCount == 0 && state.metrics.FailureCount == 0
	if event.Success {
		if state.metrics.SuccessCount == ^uint64(0) {
			return ErrInvalidInventoryEvent
		}
	} else if state.metrics.FailureCount == ^uint64(0) {
		return ErrInvalidInventoryEvent
	}
	if ^uint64(0)-state.metrics.ReadErrorCount < event.ReadErrorCount {
		return ErrInvalidInventoryEvent
	}
	if event.Success {
		state.metrics.SuccessCount++
	} else {
		state.metrics.FailureCount++
	}
	state.metrics.TotalDuration += event.Duration
	state.metrics.ReadErrorCount += event.ReadErrorCount
	if isFirstOperation || event.Duration < state.metrics.MinDuration {
		state.metrics.MinDuration = event.Duration
	}
	if event.Duration > state.metrics.MaxDuration {
		state.metrics.MaxDuration = event.Duration
	}
	if state.count == recentMetricsLimit {
		old := state.samples[state.next]
		state.metrics.Recent.SuccessCount -= boolCount(old.success)
		state.metrics.Recent.FailureCount -= boolCount(!old.success)
		state.metrics.Recent.ReadErrorCount -= old.readErrors
		state.metrics.Recent.TotalDuration -= old.duration
		evictedSequence := state.sequence - uint64(state.count)
		state.minDurations.expire(evictedSequence)
		state.maxDurations.expire(evictedSequence)
	} else {
		state.count++
	}
	sample := domainOperationSample{success: event.Success, duration: event.Duration, readErrors: event.ReadErrorCount}
	state.samples[state.next] = sample
	state.next = (state.next + 1) % recentMetricsLimit
	state.minDurations.push(state.sequence, sample.duration, true)
	state.maxDurations.push(state.sequence, sample.duration, false)
	state.sequence++
	recent := &state.metrics.Recent
	recent.ProcessedCount = uint64(state.count)
	recent.SuccessCount += boolCount(event.Success)
	recent.FailureCount += boolCount(!event.Success)
	recent.ReadErrorCount += event.ReadErrorCount
	recent.TotalDuration += event.Duration
	recent.MinDuration = state.minDurations.value()
	recent.MaxDuration = state.maxDurations.value()
	return nil
}
func boolCount(value bool) uint64 {
	if value {
		return 1
	}
	return 0
}
func (state *domainOperationState) snapshot() DomainOperationMetrics { return state.metrics }

type ioReadErrorIdentity struct {
	operation, driveID string
	key                storage.FileKey
}
type IOReadErrorMetrics struct {
	UniqueFileCount        uint64
	ByOperation            map[string]uint64
	UniqueByOperation      map[string]uint64
	UniqueByDriveOperation map[string]uint64
}
type DistributionChunkMetrics struct {
	SuccessCount         uint64
	FailureCount         uint64
	RecentProcessedCount uint64
	RecentSuccessCount   uint64
	RecentFailureCount   uint64
	samples              [recentMetricsLimit]bool
	next                 int
	count                int
}

func (state *DistributionChunkMetrics) add(success bool) {
	if success {
		state.SuccessCount++
	} else {
		state.FailureCount++
	}
	if state.count == recentMetricsLimit {
		if state.samples[state.next] {
			state.RecentSuccessCount--
		} else {
			state.RecentFailureCount--
		}
	} else {
		state.count++
	}
	state.samples[state.next] = success
	state.next = (state.next + 1) % recentMetricsLimit
	state.RecentProcessedCount = uint64(state.count)
	if success {
		state.RecentSuccessCount++
	} else {
		state.RecentFailureCount++
	}
}

func domainOperationMapKey(driveID, name string) string {
	if driveID == "" {
		return name
	}
	return driveID + "\x00" + name
}

func (i *Inventory) applyDomainOperationLocked(event DomainOperationCompleted) error {
	if err := event.Validate(); err != nil {
		return err
	}
	operations := i.domainOperations[event.Domain]
	if operations == nil {
		operations = make(map[string]*domainOperationState)
		i.domainOperations[event.Domain] = operations
	}
	key := domainOperationMapKey(event.DriveID, event.Name)
	driveState := operations[key]
	var nextDriveState domainOperationState
	if driveState != nil {
		nextDriveState = *driveState
	} else {
		nextDriveState.metrics.DriveID = event.DriveID
		nextDriveState.metrics.Name = event.Name
	}
	if err := nextDriveState.apply(event); err != nil {
		return err
	}
	var nextAggregateState domainOperationState
	var aggregateKey string
	if event.Domain == DomainIO {
		aggregateKey = domainOperationMapKey("", event.Name)
		if aggregateState := operations[aggregateKey]; aggregateState != nil {
			nextAggregateState = *aggregateState
		} else {
			nextAggregateState.metrics.Name = event.Name
		}
		aggregateEvent := event
		aggregateEvent.Domain = DomainManagement
		aggregateEvent.DriveID = ""
		if err := nextAggregateState.applyValidated(aggregateEvent); err != nil {
			return err
		}
	}
	// Commit both retained states only after both calculations succeeded.
	operations[key] = &nextDriveState
	if event.Domain == DomainIO {
		operations[aggregateKey] = &nextAggregateState
	}
	return nil
}

func (i *Inventory) applyDistributionChunkLocked(event DistributionChunkOperationCompleted) error {
	if err := event.Validate(); err != nil {
		return err
	}
	state := i.distributionChunks[event.Operation]
	if state == nil {
		state = &DistributionChunkMetrics{}
		i.distributionChunks[event.Operation] = state
	}
	if (event.Success && state.SuccessCount == ^uint64(0)) || (!event.Success && state.FailureCount == ^uint64(0)) {
		return ErrInvalidInventoryEvent
	}
	state.add(event.Success)
	return nil
}
func (i *Inventory) applyIOReadErrorFileLocked(event IOReadErrorFileObserved) error {
	if err := event.Validate(); err != nil {
		return err
	}
	occurrences := event.OccurrenceCount
	if ^uint64(0)-i.ioReadErrorOccurrences[event.Operation] < occurrences {
		return fmt.Errorf("%w: IO read error count overflow", ErrInvalidInventoryEvent)
	}
	identity := ioReadErrorIdentity{operation: event.Operation, driveID: event.DriveID, key: event.FileKey}
	if _, exists := i.ioReadErrorFiles[identity]; !exists {
		key := event.DriveID + "\x00" + event.Operation
		if i.ioReadErrorUniqueByDriveOperation[key] == ^uint64(0) || i.ioReadErrorUniqueByOperation[event.Operation] == ^uint64(0) || i.ioReadErrorUniqueCount == ^uint64(0) {
			return ErrInvalidInventoryEvent
		}
		i.ioReadErrorFiles[identity] = struct{}{}
		i.ioReadErrorUniqueByDriveOperation[key]++
		i.ioReadErrorUniqueByOperation[event.Operation]++
		i.ioReadErrorUniqueCount++
	}
	i.ioReadErrorOccurrences[event.Operation] += occurrences
	return nil
}

func applyDistributionContributionDelta(total, before, after uint64) (uint64, error) {
	if after >= before {
		delta := after - before
		if ^uint64(0)-total < delta {
			return 0, ErrInvalidInventoryEvent
		}
		return total + delta, nil
	}
	delta := before - after
	if total < delta {
		return 0, ErrInvalidInventoryEvent
	}
	return total - delta, nil
}
func (i *Inventory) replaceDistributionStripeLockCountLocked(event DistributionStripeLockCountChanged) error {
	if err := event.Validate(); err != nil {
		return err
	}
	before := i.distributionStripeLockCounts[event.ObjectID]
	next, err := applyDistributionContributionDelta(i.distributionCacheAggregate.StripeLockEntries, before, event.Count)
	if err != nil {
		return err
	}
	if event.Count == 0 {
		delete(i.distributionStripeLockCounts, event.ObjectID)
	} else {
		i.distributionStripeLockCounts[event.ObjectID] = event.Count
	}
	i.distributionCacheAggregate.StripeLockEntries = next
	return nil
}

func distributionVersionMetricValues(state *distributionVersionState) DistributionStripeAggregate {
	if state == nil || !state.present {
		return DistributionStripeAggregate{}
	}
	value := DistributionStripeAggregate{}
	if state.recoverable {
		value.RecoverableVersionCount = 1
	} else {
		value.UnrecoverableVersionCount = 1
	}
	missing := uint64(0)
	if state.expected > state.registered {
		missing = state.expected - state.registered
	}
	missing += state.missing
	if missing > 0 {
		value.IncompleteVersionCount = 1
		value.MissingChunkCount = missing
	}
	return value
}

func adjustDistributionStripeAggregate(target *DistributionStripeAggregate, before, after DistributionStripeAggregate) error {
	fields := []struct {
		value     *uint64
		old, next uint64
	}{
		{&target.RecoverableVersionCount, before.RecoverableVersionCount, after.RecoverableVersionCount},
		{&target.UnrecoverableVersionCount, before.UnrecoverableVersionCount, after.UnrecoverableVersionCount},
		{&target.IncompleteVersionCount, before.IncompleteVersionCount, after.IncompleteVersionCount},
		{&target.MissingChunkCount, before.MissingChunkCount, after.MissingChunkCount},
		{&target.RecoverableStripeCount, before.RecoverableStripeCount, after.RecoverableStripeCount},
		{&target.UnrecoverableStripeCount, before.UnrecoverableStripeCount, after.UnrecoverableStripeCount},
		{&target.CorruptedStripeCount, before.CorruptedStripeCount, after.CorruptedStripeCount},
	}
	for _, field := range fields {
		next, err := applyDistributionContributionDelta(*field.value, field.old, field.next)
		if err != nil {
			return err
		}
		*field.value = next
	}
	return nil
}

func distributionStripeMetricValues(fact distributionStripeState, version *distributionVersionState) DistributionStripeAggregate {
	if version == nil || !version.present || version.version != fact.version {
		return DistributionStripeAggregate{}
	}
	value := DistributionStripeAggregate{}
	if version.recoverable && !version.invalid {
		value.RecoverableStripeCount = 1
	} else {
		value.UnrecoverableStripeCount = 1
	}
	if fact.corrupted || version.invalid || !version.recoverable {
		value.CorruptedStripeCount = 1
	}
	return value
}

func (i *Inventory) adjustSelectedStripeForVersionChange(identity distributionVersionIdentity, before, after *distributionVersionState) error {
	fact, exists := i.distributionStripeStates[stripeIdentity{objectID: identity.objectID, stripeID: identity.stripeID}]
	if !exists || fact.version != identity.version {
		return nil
	}
	return adjustDistributionStripeAggregate(&i.distributionStripeAggregate,
		distributionStripeMetricValues(fact, before), distributionStripeMetricValues(fact, after))
}

func (i *Inventory) applyDistributionVersionStateLocked(event DistributionVersionStateChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := distributionVersionIdentity{objectID: event.ObjectID, stripeID: event.StripeID, version: event.Version}
	state := i.distributionVersionStates[identity]
	var beforeState *distributionVersionState
	if state != nil {
		copy := *state
		beforeState = &copy
	}
	before := distributionVersionMetricValues(state)
	if !event.Present {
		if state == nil {
			return false, nil
		}
		if err := adjustDistributionStripeAggregate(&i.distributionStripeAggregate, before, DistributionStripeAggregate{}); err != nil {
			return false, err
		}
		if err := i.adjustSelectedStripeForVersionChange(identity, beforeState, nil); err != nil {
			return false, err
		}
		delete(i.distributionVersionStates, identity)
		delete(i.distributionVersionChunks, identity)
		delete(i.distributionVersionMissing, identity)
		return true, nil
	}
	if state == nil {
		state = &distributionVersionState{}
		i.distributionVersionStates[identity] = state
	}
	state.objectID = event.ObjectID
	state.stripeID = event.StripeID
	state.version = event.Version
	state.layoutType = event.LayoutType
	state.numChunks = event.NumChunks
	state.chunkSize = event.ChunkSize
	state.totalLength = event.TotalLength
	state.expected = uint64(event.ExpectedChunkCount)
	state.invalid = event.Invalid
	state.recoverable = event.Recoverable && !event.Invalid
	state.present = true
	after := distributionVersionMetricValues(state)
	if err := adjustDistributionStripeAggregate(&i.distributionStripeAggregate, before, after); err != nil {
		return false, err
	}
	if err := i.adjustSelectedStripeForVersionChange(identity, beforeState, state); err != nil {
		return false, err
	}
	return before != after || beforeState == nil || *beforeState != *state, nil
}

func (i *Inventory) applyDistributionVersionChunkLocked(event DistributionVersionChunkChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := distributionVersionIdentity{objectID: event.ObjectID, stripeID: event.StripeID, version: event.Version}
	state := i.distributionVersionStates[identity]
	if state == nil {
		return false, ErrInvalidInventoryEvent
	}
	chunks := i.distributionVersionChunks[identity]
	if chunks == nil {
		chunks = make(map[uint8]storage.FileKey)
		i.distributionVersionChunks[identity] = chunks
	}
	previous, exists := chunks[event.ChunkIndex]
	if event.Present && exists && previous == event.FileKey {
		return false, nil
	}
	if !event.Present && !exists {
		return false, nil
	}
	if !event.Present && previous != event.FileKey {
		return false, ErrInvalidInventoryEvent
	}
	before := distributionVersionMetricValues(state)
	if event.Present {
		chunks[event.ChunkIndex] = event.FileKey
		if !exists {
			state.registered++
		}
	} else {
		delete(chunks, event.ChunkIndex)
		if state.registered == 0 {
			return false, ErrInvalidInventoryEvent
		}
		state.registered--
	}
	after := distributionVersionMetricValues(state)
	if err := adjustDistributionStripeAggregate(&i.distributionStripeAggregate, before, after); err != nil {
		return false, err
	}
	return true, nil
}

func (i *Inventory) applyDistributionVersionMissingLocked(event DistributionVersionMissingChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := distributionVersionIdentity{objectID: event.ObjectID, stripeID: event.StripeID, version: event.Version}
	state := i.distributionVersionStates[identity]
	if state == nil {
		return false, ErrInvalidInventoryEvent
	}
	missing := i.distributionVersionMissing[identity]
	if missing == nil {
		missing = make(map[uint8]struct{})
		i.distributionVersionMissing[identity] = missing
	}
	_, exists := missing[event.ChunkIndex]
	if event.Missing == exists {
		return false, nil
	}
	before := distributionVersionMetricValues(state)
	if event.Missing {
		missing[event.ChunkIndex] = struct{}{}
		state.missing++
	} else {
		delete(missing, event.ChunkIndex)
		if state.missing == 0 {
			return false, ErrInvalidInventoryEvent
		}
		state.missing--
	}
	after := distributionVersionMetricValues(state)
	if err := adjustDistributionStripeAggregate(&i.distributionStripeAggregate, before, after); err != nil {
		return false, err
	}
	return true, nil
}

func (i *Inventory) applyDistributionVersionClassificationLocked(event DistributionVersionClassificationChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := distributionVersionIdentity{objectID: event.ObjectID, stripeID: event.StripeID, version: event.Version}
	state := i.distributionVersionStates[identity]
	if state == nil {
		return false, ErrInvalidInventoryEvent
	}
	beforeState := *state
	before := distributionVersionMetricValues(state)
	if state.invalid == event.Invalid && state.recoverable == (event.Recoverable && !event.Invalid) {
		return false, nil
	}
	state.invalid = event.Invalid
	state.recoverable = event.Recoverable && !event.Invalid
	after := distributionVersionMetricValues(state)
	if err := adjustDistributionStripeAggregate(&i.distributionStripeAggregate, before, after); err != nil {
		return false, err
	}
	if err := i.adjustSelectedStripeForVersionChange(identity, &beforeState, state); err != nil {
		return false, err
	}
	return true, nil
}

func (i *Inventory) applyDistributionStripeStateLocked(event DistributionStripeStateChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := stripeIdentity{objectID: event.ObjectID, stripeID: event.StripeID}
	beforeState, exists := i.distributionStripeStates[identity]
	before := DistributionStripeAggregate{}
	if exists {
		version := i.distributionVersionStates[distributionVersionIdentity{objectID: event.ObjectID, stripeID: event.StripeID, version: beforeState.version}]
		before = distributionStripeMetricValues(beforeState, version)
	}
	if !event.Present {
		if !exists {
			return false, nil
		}
		if err := adjustDistributionStripeAggregate(&i.distributionStripeAggregate, before, DistributionStripeAggregate{}); err != nil {
			return false, err
		}
		delete(i.distributionStripeStates, identity)
		return true, nil
	}
	versionIdentity := distributionVersionIdentity{objectID: event.ObjectID, stripeID: event.StripeID, version: event.Version}
	version := i.distributionVersionStates[versionIdentity]
	if version == nil || !version.present {
		return false, ErrInvalidInventoryEvent
	}
	afterState := distributionStripeState{version: event.Version, corrupted: event.Corrupted}
	after := distributionStripeMetricValues(afterState, version)
	if exists && beforeState == afterState {
		return false, nil
	}
	if err := adjustDistributionStripeAggregate(&i.distributionStripeAggregate, before, after); err != nil {
		return false, err
	}
	i.distributionStripeStates[identity] = afterState
	return true, nil
}

func (i *Inventory) applyDistributionChunkCacheResidencyLocked(event DistributionChunkCacheResidencyChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := distributionChunkCacheIdentity{objectID: event.ObjectID, stripeID: event.StripeID, version: event.Version, chunk: event.ChunkIndex, source: event.Source}
	oldBytes, exists := i.distributionCachedChunks[identity]
	if event.Present {
		if exists && oldBytes == event.ByteLength {
			return false, nil
		}
		count := i.distributionCacheAggregate.CachedChunkCount
		bytes := i.distributionCacheAggregate.CachedChunkBytes
		if !exists && count == ^uint64(0) {
			return false, ErrInvalidInventoryEvent
		}
		if exists {
			if bytes < oldBytes {
				return false, ErrInvalidInventoryEvent
			}
			bytes -= oldBytes
		} else {
			count++
		}
		if ^uint64(0)-bytes < event.ByteLength {
			return false, ErrInvalidInventoryEvent
		}
		i.distributionCachedChunks[identity] = event.ByteLength
		i.distributionCacheAggregate.CachedChunkCount = count
		i.distributionCacheAggregate.CachedChunkBytes = bytes + event.ByteLength
		return true, nil
	}
	if !exists {
		return false, nil
	}
	if i.distributionCacheAggregate.CachedChunkCount == 0 || i.distributionCacheAggregate.CachedChunkBytes < oldBytes {
		return false, ErrInvalidInventoryEvent
	}
	delete(i.distributionCachedChunks, identity)
	i.distributionCacheAggregate.CachedChunkCount--
	i.distributionCacheAggregate.CachedChunkBytes -= oldBytes
	return true, nil
}

func (i *Inventory) applyDistributionVersionMembershipLocked(event DistributionVersionMembershipChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := distributionVersionIdentity{objectID: event.ObjectID, stripeID: event.StripeID, version: event.Version}
	_, exists := i.distributionVersionIndexes[identity]
	if event.Present {
		if exists {
			return false, nil
		}
		if i.distributionCacheAggregate.VersionIndexEntries == ^uint64(0) {
			return false, ErrInvalidInventoryEvent
		}
		objectVersionCount := i.distributionVersionCountsByObject[event.ObjectID]
		stripeIdentity := stripeIdentity{objectID: event.ObjectID, stripeID: event.StripeID}
		stripeVersionCount := i.distributionVersionCountsByStripe[stripeIdentity]
		if objectVersionCount == ^uint64(0) || stripeVersionCount == ^uint64(0) {
			return false, ErrInvalidInventoryEvent
		}
		if objectVersionCount == 0 {
			if err := i.addDistributionObjectReferenceLocked(event.ObjectID); err != nil {
				return false, err
			}
		}
		if stripeVersionCount == 0 {
			if err := i.addDistributionStripeReferenceLocked(stripeIdentity); err != nil {
				if objectVersionCount == 0 {
					_ = i.removeDistributionObjectReferenceLocked(event.ObjectID)
				}
				return false, err
			}
		}
		i.distributionVersionCountsByObject[event.ObjectID] = objectVersionCount + 1
		i.distributionVersionCountsByStripe[stripeIdentity] = stripeVersionCount + 1
		i.distributionVersionIndexes[identity] = struct{}{}
		i.distributionCacheAggregate.VersionIndexEntries++
		return true, nil
	}
	if !exists {
		return false, nil
	}
	if i.distributionCacheAggregate.VersionIndexEntries == 0 {
		return false, ErrInvalidInventoryEvent
	}
	stripeIdentity := stripeIdentity{objectID: event.ObjectID, stripeID: event.StripeID}
	objectVersionCount := i.distributionVersionCountsByObject[event.ObjectID]
	stripeVersionCount := i.distributionVersionCountsByStripe[stripeIdentity]
	if objectVersionCount == 0 || stripeVersionCount == 0 {
		return false, ErrInvalidInventoryEvent
	}
	if objectVersionCount == 1 {
		if i.distributionObjectReferenceCounts[event.ObjectID] == 0 {
			return false, ErrInvalidInventoryEvent
		}
	}
	if stripeVersionCount == 1 {
		if i.distributionStripeReferenceCounts[stripeIdentity] == 0 {
			return false, ErrInvalidInventoryEvent
		}
	}
	if objectVersionCount == 1 {
		if err := i.removeDistributionObjectReferenceLocked(event.ObjectID); err != nil {
			return false, err
		}
		delete(i.distributionVersionCountsByObject, event.ObjectID)
	} else {
		i.distributionVersionCountsByObject[event.ObjectID] = objectVersionCount - 1
	}
	if stripeVersionCount == 1 {
		if err := i.removeDistributionStripeReferenceLocked(stripeIdentity); err != nil {
			return false, err
		}
		delete(i.distributionVersionCountsByStripe, stripeIdentity)
	} else {
		i.distributionVersionCountsByStripe[stripeIdentity] = stripeVersionCount - 1
	}
	delete(i.distributionVersionIndexes, identity)
	i.distributionCacheAggregate.VersionIndexEntries--
	return true, nil
}

func (i *Inventory) addDistributionObjectReferenceLocked(objectID shared.ObjectID) error {
	count := i.distributionObjectReferenceCounts[objectID]
	if count == ^uint64(0) || (count == 0 && i.distributionStripeAggregate.ObjectCount == ^uint64(0)) {
		return ErrInvalidInventoryEvent
	}
	i.distributionObjectReferenceCounts[objectID] = count + 1
	if count == 0 {
		i.distributionStripeAggregate.ObjectCount++
	}
	return nil
}

func (i *Inventory) removeDistributionObjectReferenceLocked(objectID shared.ObjectID) error {
	count := i.distributionObjectReferenceCounts[objectID]
	if count == 0 {
		return ErrInvalidInventoryEvent
	}
	if count == 1 {
		if i.distributionStripeAggregate.ObjectCount == 0 {
			return ErrInvalidInventoryEvent
		}
		delete(i.distributionObjectReferenceCounts, objectID)
		i.distributionStripeAggregate.ObjectCount--
	} else {
		i.distributionObjectReferenceCounts[objectID] = count - 1
	}
	return nil
}

func (i *Inventory) addDistributionStripeReferenceLocked(identity stripeIdentity) error {
	count := i.distributionStripeReferenceCounts[identity]
	if count == ^uint64(0) || (count == 0 && i.distributionStripeAggregate.StripeCount == ^uint64(0)) {
		return ErrInvalidInventoryEvent
	}
	i.distributionStripeReferenceCounts[identity] = count + 1
	if count == 0 {
		i.distributionStripeAggregate.StripeCount++
	}
	return nil
}

func (i *Inventory) removeDistributionStripeReferenceLocked(identity stripeIdentity) error {
	count := i.distributionStripeReferenceCounts[identity]
	if count == 0 {
		return ErrInvalidInventoryEvent
	}
	if count == 1 {
		if i.distributionStripeAggregate.StripeCount == 0 {
			return ErrInvalidInventoryEvent
		}
		delete(i.distributionStripeReferenceCounts, identity)
		i.distributionStripeAggregate.StripeCount--
	} else {
		i.distributionStripeReferenceCounts[identity] = count - 1
	}
	return nil
}

func (i *Inventory) applyDistributionObjectIndexLocked(event DistributionObjectIndexChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	_, exists := i.distributionObjectIndexes[event.ObjectID]
	if event.Present {
		if exists {
			return false, nil
		}
		if i.distributionCacheAggregate.ObjectIndexEntries == ^uint64(0) {
			return false, ErrInvalidInventoryEvent
		}
		if err := i.addDistributionObjectReferenceLocked(event.ObjectID); err != nil {
			return false, err
		}
		i.distributionObjectIndexes[event.ObjectID] = struct{}{}
		i.distributionCacheAggregate.ObjectIndexEntries++
		return true, nil
	}
	if !exists {
		return false, nil
	}
	if i.distributionCacheAggregate.ObjectIndexEntries == 0 {
		return false, ErrInvalidInventoryEvent
	}
	if err := i.removeDistributionObjectReferenceLocked(event.ObjectID); err != nil {
		return false, err
	}
	delete(i.distributionObjectIndexes, event.ObjectID)
	i.distributionCacheAggregate.ObjectIndexEntries--
	return true, nil
}

func (i *Inventory) applyDistributionCurrentStripeLocked(event DistributionCurrentStripeChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := stripeIdentity{objectID: event.ObjectID, stripeID: event.StripeID}
	_, exists := i.distributionCurrentStripes[identity]
	if event.Present {
		if exists {
			return false, nil
		}
		if i.distributionCacheAggregate.StripeIndexEntries == ^uint64(0) {
			return false, ErrInvalidInventoryEvent
		}
		if err := i.addDistributionStripeReferenceLocked(identity); err != nil {
			return false, err
		}
		i.distributionCurrentStripes[identity] = struct{}{}
		i.distributionCacheAggregate.StripeIndexEntries++
		return true, nil
	}
	if !exists {
		return false, nil
	}
	if i.distributionCacheAggregate.StripeIndexEntries == 0 {
		return false, ErrInvalidInventoryEvent
	}
	if err := i.removeDistributionStripeReferenceLocked(identity); err != nil {
		return false, err
	}
	delete(i.distributionCurrentStripes, identity)
	i.distributionCacheAggregate.StripeIndexEntries--
	return true, nil
}

func (i *Inventory) applyDistributionOrphanLocked(event DistributionOrphanChanged) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	identity := distributionOrphanIdentity{driveIndex: event.DriveIndex, fileKey: event.FileKey}
	_, exists := i.distributionOrphans[identity]
	if event.Present {
		if exists {
			return false, nil
		}
		if i.distributionOrphanCountsByDrive[event.DriveIndex] == ^uint64(0) || i.distributionCacheAggregate.OrphanChunkEntries == ^uint64(0) || i.distributionStripeAggregate.OrphanChunkCount == ^uint64(0) {
			return false, ErrInvalidInventoryEvent
		}
		objectOrphanCount := i.distributionOrphanCountsByObject[event.FileKey.ObjectID]
		stripeID := stripeIdentity{objectID: event.FileKey.ObjectID, stripeID: event.FileKey.StripeID}
		stripeOrphanCount := i.distributionOrphanCountsByStripe[stripeID]
		if objectOrphanCount == ^uint64(0) || stripeOrphanCount == ^uint64(0) {
			return false, ErrInvalidInventoryEvent
		}
		if objectOrphanCount == 0 {
			if err := i.addDistributionObjectReferenceLocked(event.FileKey.ObjectID); err != nil {
				return false, err
			}
		}
		if stripeOrphanCount == 0 {
			if err := i.addDistributionStripeReferenceLocked(stripeID); err != nil {
				if objectOrphanCount == 0 {
					_ = i.removeDistributionObjectReferenceLocked(event.FileKey.ObjectID)
				}
				return false, err
			}
		}
		i.distributionOrphanCountsByObject[event.FileKey.ObjectID] = objectOrphanCount + 1
		i.distributionOrphanCountsByStripe[stripeID] = stripeOrphanCount + 1
		i.distributionOrphans[identity] = struct{}{}
		i.distributionOrphanCountsByDrive[event.DriveIndex]++
		i.distributionCacheAggregate.OrphanChunkEntries++
		i.distributionStripeAggregate.OrphanChunkCount++
		return true, nil
	}
	if !exists {
		return false, nil
	}
	count := i.distributionOrphanCountsByDrive[event.DriveIndex]
	if count == 0 || i.distributionCacheAggregate.OrphanChunkEntries == 0 || i.distributionStripeAggregate.OrphanChunkCount == 0 {
		return false, ErrInvalidInventoryEvent
	}
	objectID := event.FileKey.ObjectID
	stripeID := stripeIdentity{objectID: objectID, stripeID: event.FileKey.StripeID}
	objectOrphanCount := i.distributionOrphanCountsByObject[objectID]
	stripeOrphanCount := i.distributionOrphanCountsByStripe[stripeID]
	if objectOrphanCount == 0 || stripeOrphanCount == 0 {
		return false, ErrInvalidInventoryEvent
	}
	if objectOrphanCount == 1 {
		if i.distributionObjectReferenceCounts[objectID] == 0 {
			return false, ErrInvalidInventoryEvent
		}
	}
	if stripeOrphanCount == 1 {
		if i.distributionStripeReferenceCounts[stripeID] == 0 {
			return false, ErrInvalidInventoryEvent
		}
	}
	if objectOrphanCount == 1 {
		if err := i.removeDistributionObjectReferenceLocked(objectID); err != nil {
			return false, err
		}
		delete(i.distributionOrphanCountsByObject, objectID)
	} else {
		i.distributionOrphanCountsByObject[objectID] = objectOrphanCount - 1
	}
	if stripeOrphanCount == 1 {
		if err := i.removeDistributionStripeReferenceLocked(stripeID); err != nil {
			return false, err
		}
		delete(i.distributionOrphanCountsByStripe, stripeID)
	} else {
		i.distributionOrphanCountsByStripe[stripeID] = stripeOrphanCount - 1
	}
	delete(i.distributionOrphans, identity)
	i.distributionCacheAggregate.OrphanChunkEntries--
	i.distributionStripeAggregate.OrphanChunkCount--
	if count == 1 {
		delete(i.distributionOrphanCountsByDrive, event.DriveIndex)
	} else {
		i.distributionOrphanCountsByDrive[event.DriveIndex] = count - 1
	}
	return true, nil
}

// GetDomainOperations returns only the selected diagnostic domain's retained operation states.
func (i *Inventory) GetDomainOperations(domain DiagnosticDomain, driveID string) (map[string]DomainOperationMetrics, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return nil, ErrInventoryNotInitialized
	}
	result := make(map[string]DomainOperationMetrics)
	operations := i.domainOperations[domain]
	if domain == DomainIO {
		for _, name := range []string{"Read", "Write", "Delete", "ListChunks", "ScanHeaders", "Preserve", "Sync"} {
			value := DomainOperationMetrics{DriveID: driveID, Name: name}
			if state := operations[domainOperationMapKey(driveID, name)]; state != nil {
				value = state.snapshot()
			}
			if driveID == "" {
				value.UniqueReadErrorFileCount = i.ioReadErrorUniqueByOperation[name]
			} else {
				value.UniqueReadErrorFileCount = i.ioReadErrorUniqueByDriveOperation[domainOperationMapKey(driveID, name)]
			}
			result[name] = value
		}
		return result, nil
	}
	for name, state := range operations {
		result[name] = state.snapshot()
	}
	return result, nil
}

// GetDistributionMetrics returns the bounded Distribution diagnostics without copying other domains.
func (i *Inventory) GetDistributionMetrics() (DistributionDomainMetrics, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return DistributionDomainMetrics{}, ErrInventoryNotInitialized
	}
	result := DistributionDomainMetrics{Cache: i.distributionCacheAggregate, Stripes: i.distributionStripeAggregate, Operations: make(map[string]DomainOperationMetrics), Chunks: make(map[DistributionChunkOperation]DistributionChunkMetrics), IntegrityErrors: i.distributionIntegrityErrors, Recoveries: i.distributionRecoveries, RecoveryFailures: i.distributionRecoveryFailures}
	for name, state := range i.domainOperations[DomainDistribution] {
		result.Operations[name] = state.snapshot()
	}
	for operation, state := range i.distributionChunks {
		result.Chunks[operation] = *state
	}
	for driveIndex, count := range i.distributionOrphanCountsByDrive {
		result.OrphanChunksByDrive = append(result.OrphanChunksByDrive, DistributionDriveOrphanMetrics{DriveIndex: driveIndex, OrphanChunkCount: count})
	}
	sort.Slice(result.OrphanChunksByDrive, func(a, b int) bool {
		return result.OrphanChunksByDrive[a].DriveIndex < result.OrphanChunksByDrive[b].DriveIndex
	})
	return result, nil
}

// GetDistributionOrphans returns retained orphan identities; its copy cost is proportional to the requested detail output.
func (i *Inventory) GetDistributionOrphans() ([]DistributionOrphanMetrics, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return nil, ErrInventoryNotInitialized
	}
	result := make([]DistributionOrphanMetrics, 0, len(i.distributionOrphans))
	for identity := range i.distributionOrphans {
		result = append(result, DistributionOrphanMetrics{DriveIndex: identity.driveIndex, Key: identity.fileKey})
	}
	sort.Slice(result, func(a, b int) bool {
		left, right := result[a], result[b]
		if left.DriveIndex != right.DriveIndex {
			return left.DriveIndex < right.DriveIndex
		}
		if left.Key.ObjectID != right.Key.ObjectID {
			return left.Key.ObjectID.String() < right.Key.ObjectID.String()
		}
		if left.Key.StripeID != right.Key.StripeID {
			return left.Key.StripeID < right.Key.StripeID
		}
		if left.Key.StripeVersion != right.Key.StripeVersion {
			return left.Key.StripeVersion < right.Key.StripeVersion
		}
		if left.Key.LayoutID.Type != right.Key.LayoutID.Type {
			return left.Key.LayoutID.Type < right.Key.LayoutID.Type
		}
		if left.Key.LayoutID.DriveCount != right.Key.LayoutID.DriveCount {
			return left.Key.LayoutID.DriveCount < right.Key.LayoutID.DriveCount
		}
		if left.Key.LayoutID.Role != right.Key.LayoutID.Role {
			return left.Key.LayoutID.Role < right.Key.LayoutID.Role
		}
		return left.Key.LayoutID.Index < right.Key.LayoutID.Index
	})
	return result, nil
}

// GetDistributionAggregate returns the retained Distribution summary in O(1).
func (i *Inventory) GetDistributionAggregate() (DistributionAggregate, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return DistributionAggregate{}, ErrInventoryNotInitialized
	}
	return DistributionAggregate{Cache: i.distributionCacheAggregate, Stripes: i.distributionStripeAggregate}, nil
}

type DistributionAggregate struct {
	Cache   DistributionCacheContribution
	Stripes DistributionStripeAggregate
}
type DistributionOrphanMetrics struct {
	DriveIndex int
	Key        storage.FileKey
}
type DistributionDetails struct {
	Objects []DistributionObjectMetrics
	Orphans []DistributionOrphanMetrics
}
type DistributionObjectMetrics struct {
	ObjectID         shared.ObjectID
	StripeCount      uint64
	OrphanChunkCount uint64
	Stripes          []DistributionVersionMetrics
}
type DistributionVersionMetrics struct {
	StripeID            storage.StripeID
	Version             storage.StripeVersion
	LayoutType          string
	NumChunks           uint8
	ChunkSize           uint32
	TotalLength         uint64
	ExpectedChunkCount  uint64
	PresentChunkCount   uint64
	RegisteredFileKeys  []storage.FileKey
	MissingChunkIndexes []uint8
	Invalid             bool
	Recoverable         bool
	Current             bool
	Corrupted           bool
}
type DistributionDriveOrphanMetrics struct {
	DriveIndex       int
	OrphanChunkCount uint64
}
type DistributionDomainMetrics struct {
	Cache               DistributionCacheContribution
	Stripes             DistributionStripeAggregate
	OrphanChunksByDrive []DistributionDriveOrphanMetrics
	Operations          map[string]DomainOperationMetrics
	Chunks              map[DistributionChunkOperation]DistributionChunkMetrics
	IntegrityErrors     uint64
	Recoveries          uint64
	RecoveryFailures    uint64
}

// GetRuntimeAggregate returns the retained runtime+inventory gauge aggregate in O(1).
func (i *Inventory) GetRuntimeAggregate() (RuntimeAggregate, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return RuntimeAggregate{}, ErrInventoryNotInitialized
	}
	return i.runtimeAggregate, nil
}

func cleanupCandidateGroupSnapshot(groups map[cleanupCandidateGroupKey]CleanupCandidate) []CleanupCandidate {
	result := make([]CleanupCandidate, 0, len(groups))
	for _, group := range groups {
		result = append(result, group)
	}
	sort.Slice(result, func(a, b int) bool {
		if result[a].DriveIndex != result[b].DriveIndex {
			return result[a].DriveIndex < result[b].DriveIndex
		}
		return result[a].Method < result[b].Method
	})
	return result
}

// GetCleanupCandidates returns only retained Cleanup candidate groups.
func (i *Inventory) getCleanupCandidates() ([]CleanupCandidate, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return nil, ErrInventoryNotInitialized
	}
	return cleanupCandidateGroupSnapshot(i.cleanupCandidateGroups), nil
}

// GetOrchestrationSnapshot returns only the state consumed by the detailed
// Orchestration GetMetrics response. Copy work is limited to those returned
// fields; unrelated IO and Distribution diagnostics are not traversed.
func (i *Inventory) GetOrchestrationSnapshot() (OrchestrationMetricsSnapshot, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return OrchestrationMetricsSnapshot{}, ErrInventoryNotInitialized
	}
	result := OrchestrationMetricsSnapshot{
		Runtime:           i.runtimeAggregate,
		CleanupCandidates: cleanupCandidateGroupSnapshot(i.cleanupCandidateGroups),
		Operations:        make(map[OperationName]OperationMetrics, len(i.operations)),
	}
	for name, state := range i.operations {
		recent := state.recent
		recent.ErrorTypes = cloneCounts(state.recent.ErrorTypes)
		result.Operations[name] = OperationMetrics{
			SuccessCount:  state.successCount,
			FailureCount:  state.failureCount,
			TotalDuration: state.totalDuration,
			Recent:        recent,
		}
	}
	result.ReadErrors = ReadErrorMetrics{
		OccurrenceCount:   i.readErrorOccurrences,
		UniqueObjectCount: uint64(len(i.readErrorObjects)),
		Recent: RecentReadErrorMetrics{
			OccurrenceCount:   uint64(i.readErrorCount),
			UniqueObjectCount: uint64(len(i.recentReadErrorObjects)),
			ErrorTypes:        cloneCounts(i.recentReadErrorTypes),
		},
		ByObject: make([]ObjectReadErrorMetrics, 0, len(i.readErrorObjects)),
	}
	for objectID, count := range i.readErrorObjects {
		result.ReadErrors.ByObject = append(result.ReadErrors.ByObject, ObjectReadErrorMetrics{ObjectID: objectID, OccurrenceCount: count})
	}
	sort.Slice(result.ReadErrors.ByObject, func(a, b int) bool {
		return result.ReadErrors.ByObject[a].ObjectID.String() < result.ReadErrors.ByObject[b].ObjectID.String()
	})
	return result, nil
}

// GetSnapshot returns retained gauges and copied diagnostic data.
func (i *Inventory) GetSnapshot() (MetricsSnapshot, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return MetricsSnapshot{}, ErrInventoryNotInitialized
	}
	result := MetricsSnapshot{
		Inventory:         i.metrics,
		Runtime:           i.runtimeAggregate,
		CleanupCandidates: cleanupCandidateGroupSnapshot(i.cleanupCandidateGroups),
		Operations:        make(map[OperationName]OperationMetrics, len(i.operations)),
	}
	for name, state := range i.operations {
		recent := state.recent
		recent.ErrorTypes = cloneCounts(state.recent.ErrorTypes)
		result.Operations[name] = OperationMetrics{
			SuccessCount: state.successCount, FailureCount: state.failureCount,
			TotalDuration: state.totalDuration, Recent: recent,
		}
	}
	result.ReadErrors = ReadErrorMetrics{
		OccurrenceCount:   i.readErrorOccurrences,
		UniqueObjectCount: uint64(len(i.readErrorObjects)),
		Recent: RecentReadErrorMetrics{
			OccurrenceCount:   uint64(i.readErrorCount),
			UniqueObjectCount: uint64(len(i.recentReadErrorObjects)),
			ErrorTypes:        cloneCounts(i.recentReadErrorTypes),
		},
	}
	result.ReadErrors.ByObject = make([]ObjectReadErrorMetrics, 0, len(i.readErrorObjects))
	for objectID, count := range i.readErrorObjects {
		result.ReadErrors.ByObject = append(result.ReadErrors.ByObject, ObjectReadErrorMetrics{ObjectID: objectID, OccurrenceCount: count})
	}
	sort.Slice(result.ReadErrors.ByObject, func(a, b int) bool {
		return result.ReadErrors.ByObject[a].ObjectID.String() < result.ReadErrors.ByObject[b].ObjectID.String()
	})
	result.DomainOperations = make(map[DiagnosticDomain]map[string]DomainOperationMetrics, len(i.domainOperations))
	for domain, operations := range i.domainOperations {
		copyOperations := make(map[string]DomainOperationMetrics, len(operations))
		for name, state := range operations {
			value := state.snapshot()
			if domain == DomainIO {
				if value.DriveID == "" {
					value.UniqueReadErrorFileCount = i.ioReadErrorUniqueByOperation[value.Name]
				} else {
					value.UniqueReadErrorFileCount = i.ioReadErrorUniqueByDriveOperation[domainOperationMapKey(value.DriveID, value.Name)]
				}
			}
			copyOperations[name] = value
		}
		result.DomainOperations[domain] = copyOperations
	}
	result.IOReadErrors = IOReadErrorMetrics{
		UniqueFileCount:        i.ioReadErrorUniqueCount,
		ByOperation:            cloneCounts(i.ioReadErrorOccurrences),
		UniqueByOperation:      cloneCounts(i.ioReadErrorUniqueByOperation),
		UniqueByDriveOperation: cloneCounts(i.ioReadErrorUniqueByDriveOperation),
	}
	result.DistributionChunks = make(map[DistributionChunkOperation]DistributionChunkMetrics, len(i.distributionChunks))
	for operation, state := range i.distributionChunks {
		result.DistributionChunks[operation] = *state
	}
	result.DistributionIntegrityErrors = i.distributionIntegrityErrors
	result.DistributionRecoveries = i.distributionRecoveries
	result.DistributionRecoveryFailures = i.distributionRecoveryFailures
	result.DistributionCache = i.distributionCacheAggregate
	result.DistributionStripes = i.distributionStripeAggregate
	return result, nil
}

func equalCleanupCandidates(left, right []CleanupCandidate) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func cloneCounts(source map[string]uint64) map[string]uint64 {
	result := make(map[string]uint64, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func inventoryEventFileKey(event Event) (storage.FileKey, bool) {
	switch value := event.(type) {
	case PhysicalFileCreated:
		return value.FileKey, true
	case *PhysicalFileCreated:
		if value != nil {
			return value.FileKey, true
		}
	case PhysicalFileRemoved:
		return value.FileKey, true
	case *PhysicalFileRemoved:
		if value != nil {
			return value.FileKey, true
		}
	case PhysicalFileRemovedMissing:
		return value.FileKey, true
	case *PhysicalFileRemovedMissing:
		if value != nil {
			return value.FileKey, true
		}
	case PhysicalFileMissingConfirmed:
		return value.FileKey, true
	case *PhysicalFileMissingConfirmed:
		if value != nil {
			return value.FileKey, true
		}
	case PhysicalFileRestored:
		return value.FileKey, true
	case *PhysicalFileRestored:
		if value != nil {
			return value.FileKey, true
		}
	}
	return storage.FileKey{}, false
}

func validateInventoryFileKey(key storage.FileKey) error {
	layout := key.LayoutID
	if _, err := layout.String(); err != nil {
		return fmt.Errorf("%w: invalid FileKey layout: %v", ErrInvalidInventoryEvent, err)
	}
	switch layout.Type {
	case 'M':
		if layout.Role != storage.ChunkRoleData || layout.Index > layout.DriveCount {
			return fmt.Errorf("%w: invalid mirror chunk layout", ErrInvalidInventoryEvent)
		}
	case 'P':
		if layout.DriveCount < 2 ||
			(layout.Role == storage.ChunkRoleData && layout.Index >= layout.DriveCount) ||
			(layout.Role == storage.ChunkRoleParity && layout.Index != 1) {
			return fmt.Errorf("%w: invalid parity chunk layout", ErrInvalidInventoryEvent)
		}
	default:
		return fmt.Errorf("%w: unsupported layout type %q", ErrInvalidInventoryEvent, byte(layout.Type))
	}
	return nil
}

func applyInventoryEvent(stripe *stripeInventory, key storage.FileKey, event Event) (bool, error) {
	versionKey := versionIdentity{version: key.StripeVersion}
	version := stripe.versions[versionKey]
	switch event.(type) {
	case PhysicalFileCreated, *PhysicalFileCreated:
		if version == nil {
			version = &versionInventory{
				layout: key.LayoutID, files: make(map[storage.FileKey]struct{}),
				missing: make(map[storage.FileKey]struct{}),
			}
			stripe.versions[versionKey] = version
		}
		if !sameInventoryLayout(version.layout, key.LayoutID) {
			return false, fmt.Errorf("%w: layout changed within a Stripe Version", ErrInventoryEventConflict)
		}
		if _, exists := version.files[key]; exists {
			return false, nil
		}
		version.files[key] = struct{}{}
		refreshVersionSummary(version)
		return true, nil

	case PhysicalFileRemoved, *PhysicalFileRemoved:
		if version == nil {
			return false, fmt.Errorf("%w: removing unknown physical file", ErrInventoryEventConflict)
		}
		if _, exists := version.files[key]; !exists {
			return false, fmt.Errorf("%w: removing unknown physical file", ErrInventoryEventConflict)
		}
		if _, missing := version.missing[key]; missing {
			return false, fmt.Errorf("%w: present-removal targets a Missing file", ErrInventoryEventConflict)
		}
		delete(version.files, key)
		if len(version.files) == 0 {
			delete(stripe.versions, versionKey)
		} else {
			refreshVersionSummary(version)
		}
		return true, nil

	case PhysicalFileRemovedMissing, *PhysicalFileRemovedMissing:
		if version == nil {
			return false, fmt.Errorf("%w: removing unknown Missing file", ErrInventoryEventConflict)
		}
		if _, exists := version.files[key]; !exists {
			return false, fmt.Errorf("%w: removing unknown Missing file", ErrInventoryEventConflict)
		}
		if _, missing := version.missing[key]; !missing {
			return false, fmt.Errorf("%w: Missing-removal targets a present file", ErrInventoryEventConflict)
		}
		delete(version.missing, key)
		delete(version.files, key)
		if len(version.files) == 0 {
			delete(stripe.versions, versionKey)
		} else {
			refreshVersionSummary(version)
		}
		return true, nil

	case PhysicalFileMissingConfirmed, *PhysicalFileMissingConfirmed:
		if version == nil {
			return false, fmt.Errorf("%w: Missing event targets unknown Stripe Version", ErrInventoryEventConflict)
		}
		if _, exists := version.files[key]; !exists {
			return false, fmt.Errorf("%w: Missing event targets unregistered file", ErrInventoryEventConflict)
		}
		if _, missing := version.missing[key]; missing {
			return false, nil
		}
		version.missing[key] = struct{}{}
		refreshVersionSummary(version)
		return true, nil

	case PhysicalFileRestored, *PhysicalFileRestored:
		if version == nil {
			return false, fmt.Errorf("%w: restore targets unknown Stripe Version", ErrInventoryEventConflict)
		}
		if _, exists := version.files[key]; !exists {
			return false, fmt.Errorf("%w: restore targets unregistered file", ErrInventoryEventConflict)
		}
		if _, missing := version.missing[key]; !missing {
			return false, fmt.Errorf("%w: restore targets a file not marked Missing", ErrInventoryEventConflict)
		}
		delete(version.missing, key)
		refreshVersionSummary(version)
		return true, nil
	default:
		return false, fmt.Errorf("%w: unsupported event type %T", ErrInvalidInventoryEvent, event)
	}
}

func sameInventoryLayout(left, right storage.LayoutID) bool {
	return left.Type == right.Type && left.DriveCount == right.DriveCount
}

func summarizeVersion(version *versionInventory) stripeSummary {
	if version == nil {
		return stripeSummary{}
	}
	return stripeSummary{
		registered:    uint64(len(version.files)),
		missing:       uint64(len(version.missing)),
		recoverable:   version.recoverable,
		unrecoverable: version.unrecoverable,
	}
}

func refreshVersionSummary(version *versionInventory) {
	if version == nil {
		return
	}
	version.recoverable = false
	version.unrecoverable = false
	missing := len(version.missing)
	if missing == 0 {
		return
	}
	available := len(version.files) - missing
	required := int(version.layout.DriveCount)
	if version.layout.Type == 'P' {
		required--
	} else {
		required = 1
	}
	if available >= required {
		version.recoverable = true
	} else {
		version.unrecoverable = true
	}
}

func addVersionSummary(stripe *stripeInventory, version *versionInventory) {
	summary := summarizeVersion(version)
	stripe.summary.registered += summary.registered
	stripe.summary.missing += summary.missing
	if summary.recoverable {
		stripe.recoverableVersions++
	}
	if summary.unrecoverable {
		stripe.unrecoverableVersions++
	}
	stripe.summary.recoverable = stripe.recoverableVersions > 0
	stripe.summary.unrecoverable = stripe.unrecoverableVersions > 0
	if stripe.summary.unrecoverable {
		stripe.summary.recoverable = false
	}
}

func applyVersionSummaryDelta(stripe *stripeInventory, before, after stripeSummary) {
	stripe.summary.registered = applyUnsignedDelta(stripe.summary.registered, before.registered, after.registered)
	stripe.summary.missing = applyUnsignedDelta(stripe.summary.missing, before.missing, after.missing)
	if before.recoverable != after.recoverable {
		if after.recoverable {
			stripe.recoverableVersions++
		} else {
			stripe.recoverableVersions--
		}
	}
	if before.unrecoverable != after.unrecoverable {
		if after.unrecoverable {
			stripe.unrecoverableVersions++
		} else {
			stripe.unrecoverableVersions--
		}
	}
	stripe.summary.recoverable = stripe.recoverableVersions > 0 && stripe.unrecoverableVersions == 0
	stripe.summary.unrecoverable = stripe.unrecoverableVersions > 0
}

func addStripeSummary(object *objectInventory, summary stripeSummary) {
	object.registered += summary.registered
	object.missing += summary.missing
	if summary.recoverable {
		object.recoverableStripes++
	}
	if summary.unrecoverable {
		object.unrecoverableStripes++
	}
}

func replaceStripeSummary(object *objectInventory, identity stripeIdentity, before, after stripeSummary, existed bool) {
	if existed {
		object.registered -= before.registered
		object.missing -= before.missing
		if before.recoverable {
			object.recoverableStripes--
		}
		if before.unrecoverable {
			object.unrecoverableStripes--
		}
	}
	object.stripes[identity] = after
	addStripeSummary(object, after)
}

func removeStripeSummary(object *objectInventory, identity stripeIdentity, before stripeSummary) {
	object.registered -= before.registered
	object.missing -= before.missing
	if before.recoverable {
		object.recoverableStripes--
	}
	if before.unrecoverable {
		object.unrecoverableStripes--
	}
	delete(object.stripes, identity)
}

func applyUnsignedDelta(total, before, after uint64) uint64 {
	if after >= before {
		return total + (after - before)
	}
	return total - (before - after)
}

// MetricsEagerAggregateRead: GetMetrics returns the eagerly maintained aggregate. The read lock protects
// the same values updated by Apply; no aggregation or inventory traversal occurs.
func (i *Inventory) GetMetrics() (InventoryMetrics, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return InventoryMetrics{}, ErrInventoryNotInitialized
	}
	return i.metrics, nil
}

// GetDistributionDetails returns reducer-retained detail records. Copy and sort cost is proportional to returned detail size.
func (i *Inventory) GetDistributionDetails() (DistributionDetails, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return DistributionDetails{}, ErrInventoryNotInitialized
	}

	objects := make(map[shared.ObjectID]*DistributionObjectMetrics)
	stripeIDs := make(map[shared.ObjectID]map[storage.StripeID]struct{})
	ensureObject := func(objectID shared.ObjectID) *DistributionObjectMetrics {
		object := objects[objectID]
		if object == nil {
			object = &DistributionObjectMetrics{ObjectID: objectID}
			objects[objectID] = object
			stripeIDs[objectID] = make(map[storage.StripeID]struct{})
		}
		return object
	}
	for identity, state := range i.distributionVersionStates {
		if state == nil || !state.present {
			continue
		}
		object := ensureObject(identity.objectID)
		stripeIDs[identity.objectID][identity.stripeID] = struct{}{}
		entry := DistributionVersionMetrics{
			StripeID: identity.stripeID, Version: identity.version, LayoutType: state.layoutType,
			NumChunks: state.numChunks, ChunkSize: state.chunkSize, TotalLength: state.totalLength,
			ExpectedChunkCount: state.expected, PresentChunkCount: state.registered,
			Invalid: state.invalid, Recoverable: state.recoverable,
		}
		for _, fileKey := range i.distributionVersionChunks[identity] {
			entry.RegisteredFileKeys = append(entry.RegisteredFileKeys, fileKey)
		}
		sort.Slice(entry.RegisteredFileKeys, func(a, b int) bool {
			left, _ := entry.RegisteredFileKeys[a].Path()
			right, _ := entry.RegisteredFileKeys[b].Path()
			return left < right
		})
		for chunk := range i.distributionVersionMissing[identity] {
			entry.MissingChunkIndexes = append(entry.MissingChunkIndexes, chunk)
		}
		sort.Slice(entry.MissingChunkIndexes, func(a, b int) bool { return entry.MissingChunkIndexes[a] < entry.MissingChunkIndexes[b] })
		if current, exists := i.distributionStripeStates[stripeIdentity{objectID: identity.objectID, stripeID: identity.stripeID}]; exists && current.version == identity.version {
			entry.Current = true
			entry.Corrupted = current.corrupted
		}
		entry.Corrupted = entry.Corrupted || state.invalid || !state.recoverable
		object.Stripes = append(object.Stripes, entry)
	}
	for objectID := range i.distributionObjectIndexes {
		ensureObject(objectID)
	}
	for identity := range i.distributionCurrentStripes {
		ensureObject(identity.objectID)
		stripeIDs[identity.objectID][identity.stripeID] = struct{}{}
	}
	orphans := make([]DistributionOrphanMetrics, 0, len(i.distributionOrphans))
	for identity := range i.distributionOrphans {
		object := ensureObject(identity.fileKey.ObjectID)
		object.OrphanChunkCount++
		stripeIDs[identity.fileKey.ObjectID][identity.fileKey.StripeID] = struct{}{}
		orphans = append(orphans, DistributionOrphanMetrics{DriveIndex: identity.driveIndex, Key: identity.fileKey})
	}
	result := DistributionDetails{Objects: make([]DistributionObjectMetrics, 0, len(objects)), Orphans: orphans}
	for objectID, object := range objects {
		object.StripeCount = uint64(len(stripeIDs[objectID]))
		sort.Slice(object.Stripes, func(a, b int) bool {
			if object.Stripes[a].StripeID != object.Stripes[b].StripeID {
				return object.Stripes[a].StripeID < object.Stripes[b].StripeID
			}
			return object.Stripes[a].Version < object.Stripes[b].Version
		})
		result.Objects = append(result.Objects, *object)
	}
	sort.Slice(result.Objects, func(a, b int) bool { return result.Objects[a].ObjectID.String() < result.Objects[b].ObjectID.String() })
	sort.Slice(result.Orphans, func(a, b int) bool {
		left, right := result.Orphans[a], result.Orphans[b]
		if left.DriveIndex != right.DriveIndex {
			return left.DriveIndex < right.DriveIndex
		}
		if left.Key.ObjectID != right.Key.ObjectID {
			return left.Key.ObjectID.String() < right.Key.ObjectID.String()
		}
		if left.Key.StripeID != right.Key.StripeID {
			return left.Key.StripeID < right.Key.StripeID
		}
		if left.Key.StripeVersion != right.Key.StripeVersion {
			return left.Key.StripeVersion < right.Key.StripeVersion
		}
		return left.Key.LayoutID.Index < right.Key.LayoutID.Index
	})
	return result, nil
}

// getBackgroundWorkerStates returns detached reducer-owned worker reference states.
func (i *Inventory) getBackgroundWorkerStates() ([]BackgroundWorkerStateChanged, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return nil, ErrInventoryNotInitialized
	}
	result := make([]BackgroundWorkerStateChanged, 0, len(i.backgroundWorkerStates))
	for _, state := range i.backgroundWorkerStates {
		result = append(result, state)
	}
	sort.Slice(result, func(a, b int) bool { return result[a].ID < result[b].ID })
	return result, nil
}

// namespaceObjectsLocked derives detached Namespace inspection fields from retained source facts.
func (i *Inventory) namespaceObjectsLocked() []NamespaceObjectState {
	result := make([]NamespaceObjectState, 0, len(i.namespaceObjects))
	root := shared.ObjectID{}
	for _, object := range i.namespaceObjects {
		if object.Present && !object.HasParent && object.Name == "" {
			root = object.ObjectID
		}
		result = append(result, object)
	}
	reachable := make(map[shared.ObjectID]struct{}, len(result))
	if root != (shared.ObjectID{}) {
		queue := []shared.ObjectID{root}
		for len(queue) > 0 {
			parent := queue[0]
			queue = queue[1:]
			if _, ok := reachable[parent]; ok {
				continue
			}
			reachable[parent] = struct{}{}
			for _, entry := range i.directoryEntriesByParent[parent] {
				queue = append(queue, entry.objectID)
			}
		}
	}
	hardLinkTargets := make(map[shared.ObjectID]struct{})
	objectsByID := make(map[shared.ObjectID]NamespaceObjectState, len(result))
	for _, object := range result {
		objectsByID[object.ObjectID] = object
	}
	for _, object := range result {
		if !object.Deleted {
			if _, ok := reachable[object.ObjectID]; ok && object.HasTarget {
				hardLinkTargets[object.TargetID] = struct{}{}
			}
		}
	}
	for index := range result {
		_, direct := reachable[result[index].ObjectID]
		_, linked := hardLinkTargets[result[index].ObjectID]
		result[index].Reachable = !result[index].Deleted && (direct || linked)
		if result[index].HasTarget {
			if target, exists := objectsByID[result[index].TargetID]; exists {
				result[index].OpenCount = target.OpenCount
			}
		}
		_, result[index].Protected = i.orchestrationProtectedObjectIDs[result[index].ObjectID]
	}
	sort.Slice(result, func(a, b int) bool { return result[a].ObjectID.String() < result[b].ObjectID.String() })
	return result
}

func (i *Inventory) getNamespaceSnapshot() (NamespaceSnapshot, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return NamespaceSnapshot{}, ErrInventoryNotInitialized
	}
	objects := i.namespaceObjectsLocked()
	result := NamespaceSnapshot{Objects: objects, DeletionQueueCount: i.runtimeAggregate.DeletionQueueEntries, ProtectedObjectCount: uint64(len(i.orchestrationProtectedObjectIDs))}
	for _, object := range objects {
		if !object.HasParent && object.Name == "" {
			result.RootID = object.ObjectID
		}
	}
	for warning := range i.orchestrationInitializationWarnings {
		result.Warnings = append(result.Warnings, NamespaceWarningState{ObjectID: warning.objectID, Reason: warning.reason})
	}
	sort.Slice(result.Warnings, func(a, b int) bool {
		if result.Warnings[a].ObjectID != result.Warnings[b].ObjectID {
			return result.Warnings[a].ObjectID.String() < result.Warnings[b].ObjectID.String()
		}
		return result.Warnings[a].Reason < result.Warnings[b].Reason
	})
	return result, nil
}

// getDriveReferenceSnapshot copies only the configured drives requested by this command.
// Physical capacity totals are maintained incrementally; logical free capacity is
// projected from the same retained per-drive observations using the layout model.
func (i *Inventory) getDriveReferenceSnapshot(driveIDs []string) (map[string]DriveObservation, map[string]DriveControlReferenceChanged, shared.Capacity, uint64, uint64, bool, string, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.ready {
		return nil, nil, shared.Capacity{}, 0, 0, false, "", ErrInventoryNotInitialized
	}
	observations := make(map[string]DriveObservation, len(driveIDs))
	controls := make(map[string]DriveControlReferenceChanged, len(driveIDs))
	availableBlocks := make([]uint64, 0, len(driveIDs))
	requestedCapacityCount := uint64(0)
	for _, id := range driveIDs {
		if value, ok := i.driveObservations[id]; ok {
			observations[id] = value
			if value.CapacityAvailable {
				availableBlocks = append(availableBlocks, value.Capacity.AvailableBytes/config.BlockSize)
				requestedCapacityCount++
			}
		}
		if value, ok := i.driveControlReferences[id]; ok {
			controls[id] = value
		}
	}
	capacity := shared.Capacity{TotalBytes: i.driveCapacityTotals[0].saturated(), FreeBytes: i.driveCapacityTotals[1].saturated(), AvailableBytes: i.driveCapacityTotals[2].saturated()}
	capacityCount := i.driveCapacityAvailableCount
	if len(driveIDs) == 0 || requestedCapacityCount != uint64(len(driveIDs)) {
		return observations, controls, capacity, capacityCount, 0, false, "one or more physical drive capacity observations are unavailable", nil
	}
	mirrorBlocks, parityBlocks := estimateLogicalCapacityBlocks(availableBlocks, config.BlockSize, 2, config.DefaultDataChunks, config.DefaultParityChunks)
	return observations, controls, capacity, capacityCount, min(mirrorBlocks, parityBlocks) * config.BlockSize, true, "", nil
}

func estimateLogicalCapacityBlocks(available []uint64, blockSize uint64, mirrorCopies, dataChunks, parityChunks int) (uint64, uint64) {
	mirrorStripes := maxCapacityStripeCount(available, mirrorCopies)
	mirrorBytes := subtractCapacityFloor(saturatingCapacityMultiply(mirrorStripes, blockSize), saturatingCapacityMultiply(mirrorStripes, config.HeaderReservedSize))
	parityStripes := maxCapacityStripeCount(available, dataChunks+parityChunks)
	parityBytes := saturatingCapacityMultiply(saturatingCapacityMultiply(parityStripes, uint64(dataChunks)), blockSize)
	if parityBytes > 0 {
		parityBytes = subtractCapacityFloor(parityBytes, config.HeaderReservedSize)
	}
	return mirrorBytes / blockSize, parityBytes / blockSize
}
func maxCapacityStripeCount(available []uint64, devicesPerStripe int) uint64 {
	if devicesPerStripe <= 0 || len(available) < devicesPerStripe {
		return 0
	}
	var total uint64
	for _, blocks := range available {
		total = saturatingCapacityAdd(total, blocks)
	}
	low, high := uint64(0), total/uint64(devicesPerStripe)
	for low < high {
		mid := low + (high-low+1)/2
		var usable uint64
		for _, blocks := range available {
			usable = saturatingCapacityAdd(usable, min(blocks, mid))
		}
		if usable >= saturatingCapacityMultiply(mid, uint64(devicesPerStripe)) {
			low = mid
		} else {
			high = mid - 1
		}
	}
	return low
}
func saturatingCapacityAdd(left, right uint64) uint64 {
	if math.MaxUint64-left < right {
		return math.MaxUint64
	}
	return left + right
}
func saturatingCapacityMultiply(left, right uint64) uint64 {
	if left != 0 && right > math.MaxUint64/left {
		return math.MaxUint64
	}
	return left * right
}
func subtractCapacityFloor(value, deduction uint64) uint64 {
	if deduction >= value {
		return 0
	}
	return value - deduction
}

type uint128 struct{ hi, lo uint64 }

func (value *uint128) add(amount uint64) {
	lo, carry := bits.Add64(value.lo, amount, 0)
	value.lo = lo
	value.hi += carry
}
func (value *uint128) sub(amount uint64) {
	lo, borrow := bits.Sub64(value.lo, amount, 0)
	value.lo = lo
	value.hi -= borrow
}
func (value uint128) saturated() uint64 {
	if value.hi != 0 {
		return ^uint64(0)
	}
	return value.lo
}
func (i *Inventory) adjustDriveCapacity(capacity shared.Capacity, add bool) {
	values := [3]uint64{capacity.TotalBytes, capacity.FreeBytes, capacity.AvailableBytes}
	for index, value := range values {
		if add {
			i.driveCapacityTotals[index].add(value)
		} else {
			i.driveCapacityTotals[index].sub(value)
		}
	}
}
