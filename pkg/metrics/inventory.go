package metrics

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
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
	mu                                      sync.RWMutex
	ready                                   bool
	runtimeInitialized                      bool
	lastRevision                            uint64
	lastEventID                             string
	stripes                                 map[stripeIdentity]*stripeInventory
	objects                                 map[shared.ObjectID]*objectInventory
	metrics                                 InventoryMetrics
	runtimeContributions                    map[string]RuntimeValues
	runtimeAggregate                        RuntimeAggregate
	cleanupCandidates                       []CleanupCandidate
	operations                              map[OperationName]*operationState
	readErrorOccurrences                    uint64
	readErrorObjects                        map[shared.ObjectID]uint64
	readErrorSamples                        [recentMetricsLimit]readErrorSample
	readErrorNext                           int
	readErrorCount                          int
	recentReadErrorObjects                  map[shared.ObjectID]uint64
	recentReadErrorTypes                    map[string]uint64
	domainOperations                        map[DiagnosticDomain]map[string]*domainOperationState
	ioReadErrorFiles                        map[ioReadErrorIdentity]struct{}
	ioReadErrorOccurrences                  map[string]uint64
	ioReadErrorUniqueByDriveOperation       map[string]uint64
	ioReadErrorUniqueCount                  uint64
	distributionChunks                      map[DistributionChunkOperation]*DistributionChunkMetrics
	distributionIntegrityErrors             uint64
	distributionRecoveries                  uint64
	distributionRecoveryFailures            uint64
	distributionRecoveryBaselineInitialized bool
	distributionCacheContributions          map[string]DistributionCacheContribution
	distributionCacheAggregate              DistributionCacheContribution
	distributionStripeContributions         map[string]DistributionStripeContribution
	distributionStripeAggregate             DistributionStripeContribution
}

func NewInventory() *Inventory {
	inventory := &Inventory{
		stripes:                           make(map[stripeIdentity]*stripeInventory),
		objects:                           make(map[shared.ObjectID]*objectInventory),
		runtimeContributions:              make(map[string]RuntimeValues),
		operations:                        make(map[OperationName]*operationState),
		readErrorObjects:                  make(map[shared.ObjectID]uint64),
		recentReadErrorObjects:            make(map[shared.ObjectID]uint64),
		recentReadErrorTypes:              make(map[string]uint64),
		domainOperations:                  make(map[DiagnosticDomain]map[string]*domainOperationState),
		ioReadErrorFiles:                  make(map[ioReadErrorIdentity]struct{}),
		ioReadErrorOccurrences:            make(map[string]uint64),
		ioReadErrorUniqueByDriveOperation: make(map[string]uint64),
		distributionChunks:                make(map[DistributionChunkOperation]*DistributionChunkMetrics),
		distributionCacheContributions:    make(map[string]DistributionCacheContribution),
		distributionStripeContributions:   make(map[string]DistributionStripeContribution),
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
	for _, contribution := range initial.Contributions {
		retained[contribution.SourceID] = contribution.Values
	}
	i.runtimeContributions = retained
	for _, contribution := range initial.Contributions {
		if contribution.SourceID == "cleanup-candidates" {
			i.cleanupCandidates = append([]CleanupCandidate(nil), contribution.CleanupCandidates...)
			break
		}
	}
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
	cleanupSourceFound := false
	retained := append([]RuntimeContribution(nil), contributions...)
	for _, contribution := range retained {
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
			validation := CleanupCandidateContributionChanged{
				Contribution: CleanupCandidateContribution{
					CleanupCandidateCount:            contribution.Values.CleanupCandidateCount,
					CleanupCandidateFileCount:        contribution.Values.CleanupCandidateFileCount,
					CleanupCandidateFileBytes:        contribution.Values.CleanupCandidateFileBytes,
					CleanupCandidateReclaimableBytes: contribution.Values.CleanupCandidateReclaimableBytes,
				},
				CleanupCandidates: contribution.CleanupCandidates,
			}
			if err := validation.Validate(); err != nil {
				return RuntimeInitialState{}, fmt.Errorf("%w: initial cleanup candidate details: %v", ErrRuntimeInitialStateInvalid, err)
			}
		} else if len(contribution.CleanupCandidates) != 0 {
			return RuntimeInitialState{}, fmt.Errorf("%w: cleanup details on non-cleanup source %q", ErrRuntimeInitialStateInvalid, contribution.SourceID)
		}
	}
	if !cleanupSourceFound && (aggregate.CleanupCandidateCount != 0 || aggregate.CleanupCandidateFileCount != 0 || aggregate.CleanupCandidateFileBytes != 0 || aggregate.CleanupCandidateReclaimableBytes != 0) {
		return RuntimeInitialState{}, fmt.Errorf("%w: cleanup aggregate has no cleanup-candidates source", ErrRuntimeInitialStateInvalid)
	}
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
		{left.ProtectedObjectEntries, right.ProtectedObjectEntries, &result.ProtectedObjectEntries},
		{left.InitializationWarnings, right.InitializationWarnings, &result.InitializationWarnings},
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
	case RuntimeContributionEvent:
		changed, err := i.applyRuntimeContributionLocked(event)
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
	case DomainOperationBaseline:
		if err := i.applyDomainOperationBaselineLocked(event); err != nil {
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
	case DistributionChunkBaselineInitialized:
		if err := i.applyDistributionChunkBaselineLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case DistributionRecoveryBaselineInitialized:
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if i.distributionRecoveryBaselineInitialized || i.distributionRecoveries != 0 || i.distributionRecoveryFailures != 0 {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		i.distributionRecoveryBaselineInitialized = true
		i.distributionRecoveries = event.SuccessCount
		i.distributionRecoveryFailures = event.FailureCount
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
		if ^uint64(0)-i.distributionIntegrityErrors < event.Count {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		i.distributionIntegrityErrors += event.Count
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *DistributionIntegrityErrorObserved:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := event.Validate(); err != nil {
			return ApplyResult{}, err
		}
		if ^uint64(0)-i.distributionIntegrityErrors < event.Count {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		i.distributionIntegrityErrors += event.Count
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
	case DistributionCacheContributionChanged:
		if err := i.replaceDistributionCacheContributionLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *DistributionCacheContributionChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := i.replaceDistributionCacheContributionLocked(*event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case DistributionStripeContributionChanged:
		if err := i.replaceDistributionStripeContributionLocked(event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
	case *DistributionStripeContributionChanged:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		if err := i.replaceDistributionStripeContributionLocked(*event); err != nil {
			return ApplyResult{}, err
		}
		i.commitRevision(envelope)
		return ApplyResult{Applied: true, Changed: true}, nil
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

type operationState struct {
	successCount  uint64
	failureCount  uint64
	totalDuration time.Duration
	samples       [recentMetricsLimit]operationSample
	next          int
	count         int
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
	DistributionStripes          DistributionStripeContribution
}

func allOperationNames() []OperationName {
	return []OperationName{
		OperationCreate, OperationMkdir, OperationSymlink, OperationLink, OperationUnlink,
		OperationRmdir, OperationRename, OperationLookup, OperationGetAttr, OperationReadDir,
		OperationOpen, OperationRelease, OperationRead, OperationWrite, OperationTruncate,
		OperationSetAttr, OperationReadLink, OperationFlush, OperationFsync, OperationStatFs,
		OperationCleanup, OperationInspectNamespace, OperationGetMetrics, OperationStartCleanupWorker,
		OperationStopCleanupWorker, OperationSetCleanupPermissionStore, OperationWritebackNext,
		OperationEvictCleanStripeCache,
	}
}

func (i *Inventory) commitRevision(envelope EventEnvelope) {
	i.lastRevision = envelope.TargetRevision
	i.lastEventID = envelope.ID
	i.metrics.Revision = envelope.TargetRevision
}

func (i *Inventory) applyRuntimeContributionLocked(event RuntimeContributionEvent) (bool, error) {
	if !i.runtimeInitialized {
		return false, ErrRuntimeInitialStateInvalid
	}
	switch value := event.(type) {
	case *NamespaceObjectContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *DirectoryEntryContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *SymlinkTargetContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *StripeCacheContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *ZeroRangeContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *CacheLockContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *DeletionQueueContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *CleanupCandidateContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *WritebackQueueContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *ProtectedObjectContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	case *InitializationWarningContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
	}
	sourceID := event.SourceID()
	if sourceID == "" {
		return false, fmt.Errorf("%w: runtime source identity is required", ErrInvalidInventoryEvent)
	}
	before := i.runtimeContributions[sourceID]
	after := before
	var nextCandidates []CleanupCandidate
	candidatesChanged := false
	switch value := event.(type) {
	case NamespaceObjectContributionChanged:
		after.NamespaceObjectCount = value.Contribution.NamespaceObjectCount
		after.HeaderIndexEntries = value.Contribution.HeaderIndexEntries
	case *NamespaceObjectContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		after.NamespaceObjectCount = value.Contribution.NamespaceObjectCount
		after.HeaderIndexEntries = value.Contribution.HeaderIndexEntries
	case DirectoryEntryContributionChanged:
		after.DirectoryEntryCount = value.Contribution.DirectoryEntryCount
	case *DirectoryEntryContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		after.DirectoryEntryCount = value.Contribution.DirectoryEntryCount
	case SymlinkTargetContributionChanged:
		after.SymlinkTargetBytes = value.Contribution.SymlinkTargetBytes
	case *SymlinkTargetContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		after.SymlinkTargetBytes = value.Contribution.SymlinkTargetBytes
	case StripeCacheContributionChanged:
		if err := validateObjectID(value.ObjectID); err != nil {
			return false, err
		}
		after.StripeCacheEntries = value.Contribution.StripeCacheEntries
		after.StripeCacheDataBytes = value.Contribution.StripeCacheDataBytes
	case *StripeCacheContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		if err := validateObjectID(value.ObjectID); err != nil {
			return false, err
		}
		after.StripeCacheEntries = value.Contribution.StripeCacheEntries
		after.StripeCacheDataBytes = value.Contribution.StripeCacheDataBytes
	case ZeroRangeContributionChanged:
		if err := validateObjectID(value.ObjectID); err != nil {
			return false, err
		}
		after.ZeroStripeRangeCount = value.Contribution.ZeroStripeRangeCount
	case *ZeroRangeContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		if err := validateObjectID(value.ObjectID); err != nil {
			return false, err
		}
		after.ZeroStripeRangeCount = value.Contribution.ZeroStripeRangeCount
	case CacheLockContributionChanged:
		if err := validateObjectID(value.ObjectID); err != nil {
			return false, err
		}
		after.StripeCacheLockEntries = value.Contribution.StripeCacheLockEntries
	case *CacheLockContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		if err := validateObjectID(value.ObjectID); err != nil {
			return false, err
		}
		after.StripeCacheLockEntries = value.Contribution.StripeCacheLockEntries
	case DeletionQueueContributionChanged:
		after.DeletionQueueEntries = value.Contribution.DeletionQueueEntries
	case *DeletionQueueContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		after.DeletionQueueEntries = value.Contribution.DeletionQueueEntries
	case CleanupCandidateContributionChanged:
		if err := value.Validate(); err != nil {
			return false, err
		}
		after.CleanupCandidateCount = value.Contribution.CleanupCandidateCount
		after.CleanupCandidateFileCount = value.Contribution.CleanupCandidateFileCount
		after.CleanupCandidateFileBytes = value.Contribution.CleanupCandidateFileBytes
		after.CleanupCandidateReclaimableBytes = value.Contribution.CleanupCandidateReclaimableBytes
		nextCandidates = append([]CleanupCandidate(nil), value.CleanupCandidates...)
		candidatesChanged = true
	case *CleanupCandidateContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		if err := value.Validate(); err != nil {
			return false, err
		}
		after.CleanupCandidateCount = value.Contribution.CleanupCandidateCount
		after.CleanupCandidateFileCount = value.Contribution.CleanupCandidateFileCount
		after.CleanupCandidateFileBytes = value.Contribution.CleanupCandidateFileBytes
		after.CleanupCandidateReclaimableBytes = value.Contribution.CleanupCandidateReclaimableBytes
		nextCandidates = append([]CleanupCandidate(nil), value.CleanupCandidates...)
		candidatesChanged = true
	case WritebackQueueContributionChanged:
		after.WritebackQueueEntries = value.Contribution.WritebackQueueEntries
	case *WritebackQueueContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		after.WritebackQueueEntries = value.Contribution.WritebackQueueEntries
	case ProtectedObjectContributionChanged:
		after.ProtectedObjectEntries = value.Contribution.ProtectedObjectEntries
	case *ProtectedObjectContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		after.ProtectedObjectEntries = value.Contribution.ProtectedObjectEntries
	case InitializationWarningContributionChanged:
		after.InitializationWarnings = value.Contribution.InitializationWarnings
	case *InitializationWarningContributionChanged:
		if value == nil {
			return false, ErrInvalidInventoryEvent
		}
		after.InitializationWarnings = value.Contribution.InitializationWarnings
	default:
		return false, fmt.Errorf("%w: unsupported runtime event %T", ErrInvalidInventoryEvent, event)
	}
	if before != after {
		updated := i.runtimeAggregate
		if !applyRuntimeContributionDelta(&updated, before, after) {
			return false, fmt.Errorf("%w: runtime aggregate delta underflow or overflow", ErrInvalidInventoryEvent)
		}
		i.runtimeAggregate = updated
		i.runtimeContributions[sourceID] = after
	}
	if candidatesChanged {
		candidatesChanged = !equalCleanupCandidates(i.cleanupCandidates, nextCandidates)
		if candidatesChanged {
			i.cleanupCandidates = nextCandidates
		}
	}
	return before != after || candidatesChanged, nil
}

func applyRuntimeContributionDelta(aggregate *RuntimeAggregate, before, after RuntimeValues) bool {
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
		!apply(&updated.WritebackQueueEntries, before.WritebackQueueEntries, after.WritebackQueueEntries) ||
		!apply(&updated.ProtectedObjectEntries, before.ProtectedObjectEntries, after.ProtectedObjectEntries) ||
		!apply(&updated.InitializationWarnings, before.InitializationWarnings, after.InitializationWarnings) {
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
	} else {
		state.count++
		state.recent.ProcessedCount++
	}
	state.samples[state.next] = sample
	state.next = (state.next + 1) % recentMetricsLimit
	state.recent.ProcessedCount = uint64(state.count)
	if sample.success {
		state.recent.SuccessCount++
	} else {
		state.recent.FailureCount++
		state.recent.ErrorTypes[sample.errorType]++
	}
	state.recent.TotalDuration += sample.duration
	if sample.duration > state.recent.MaxDuration {
		state.recent.MaxDuration = sample.duration
	}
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
	if sample.duration == state.recent.MaxDuration {
		state.recent.MaxDuration = 0
		for _, retained := range state.samples {
			if retained.duration > state.recent.MaxDuration {
				state.recent.MaxDuration = retained.duration
			}
		}
	}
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
	metrics DomainOperationMetrics
	samples [recentMetricsLimit]domainOperationSample
	next    int
	count   int
}

func (state *domainOperationState) apply(event DomainOperationCompleted) error {
	if err := event.Validate(); err != nil {
		return err
	}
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
	} else {
		state.count++
	}
	sample := domainOperationSample{success: event.Success, duration: event.Duration, readErrors: event.ReadErrorCount}
	state.samples[state.next] = sample
	state.next = (state.next + 1) % recentMetricsLimit
	recent := &state.metrics.Recent
	recent.ProcessedCount = uint64(state.count)
	recent.SuccessCount += boolCount(event.Success)
	recent.FailureCount += boolCount(!event.Success)
	recent.ReadErrorCount += event.ReadErrorCount
	recent.TotalDuration += event.Duration
	recent.MinDuration = 0
	recent.MaxDuration = 0
	for index := 0; index < state.count; index++ {
		sampleIndex := (state.next - state.count + index + recentMetricsLimit) % recentMetricsLimit
		sample := state.samples[sampleIndex]
		if index == 0 || sample.duration < recent.MinDuration {
			recent.MinDuration = sample.duration
		}
		if sample.duration > recent.MaxDuration {
			recent.MaxDuration = sample.duration
		}
	}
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

func (i *Inventory) applyDomainOperationBaselineLocked(event DomainOperationBaseline) error {
	if err := event.Validate(); err != nil {
		return err
	}
	operations := i.domainOperations[event.Domain]
	if operations == nil {
		operations = make(map[string]*domainOperationState)
		i.domainOperations[event.Domain] = operations
	}
	key := domainOperationMapKey(event.DriveID, event.Name)
	if _, exists := operations[key]; exists {
		return fmt.Errorf("%w: domain operation baseline already initialized", ErrInvalidInventoryEvent)
	}
	state := &domainOperationState{}
	state.metrics.SuccessCount = event.SuccessCount
	state.metrics.FailureCount = event.FailureCount
	state.metrics.ReadErrorCount = event.ReadErrorCount
	state.metrics.TotalDuration = event.TotalDuration
	state.metrics.MinDuration = event.MinDuration
	state.metrics.MaxDuration = event.MaxDuration
	for _, sample := range event.Recent {
		if state.count == recentMetricsLimit {
			return ErrInvalidInventoryEvent
		}
		state.samples[state.next] = domainOperationSample{success: sample.Success, duration: sample.Duration, readErrors: sample.ReadErrorCount}
		state.next = (state.next + 1) % recentMetricsLimit
		state.count++
		state.metrics.Recent.ProcessedCount++
		if sample.Success {
			state.metrics.Recent.SuccessCount++
		} else {
			state.metrics.Recent.FailureCount++
		}
		state.metrics.Recent.ReadErrorCount += sample.ReadErrorCount
		state.metrics.Recent.TotalDuration += sample.Duration
		if state.metrics.Recent.ProcessedCount == 1 || sample.Duration < state.metrics.Recent.MinDuration {
			state.metrics.Recent.MinDuration = sample.Duration
		}
		if sample.Duration > state.metrics.Recent.MaxDuration {
			state.metrics.Recent.MaxDuration = sample.Duration
		}
	}
	if len(event.Recent) > 0 && state.metrics.Recent.TotalDuration > event.TotalDuration {
		return fmt.Errorf("%w: baseline recent duration %s exceeds total %s for %s/%s", ErrInvalidInventoryEvent, state.metrics.Recent.TotalDuration, event.TotalDuration, event.Domain, event.Name)
	}
	if state.metrics.Recent.SuccessCount+state.metrics.Recent.FailureCount != uint64(len(event.Recent)) || state.metrics.Recent.ReadErrorCount > event.ReadErrorCount {
		return fmt.Errorf("%w: baseline recent counts mismatch for %s/%s", ErrInvalidInventoryEvent, event.Domain, event.Name)
	}
	if event.SuccessCount > ^uint64(0)-event.FailureCount || event.SuccessCount+event.FailureCount < uint64(len(event.Recent)) {
		return fmt.Errorf("%w: baseline lifetime counts smaller than recent window for %s/%s", ErrInvalidInventoryEvent, event.Domain, event.Name)
	}
	if event.MinDuration > event.MaxDuration || (len(event.Recent) > 0 && (event.MinDuration > state.metrics.Recent.MinDuration && event.MinDuration != 0 || event.MaxDuration < state.metrics.Recent.MaxDuration)) {
		return fmt.Errorf("%w: baseline duration extrema inconsistent for %s/%s: lifetime=%s..%s recent=%s..%s", ErrInvalidInventoryEvent, event.Domain, event.Name, event.MinDuration, event.MaxDuration, state.metrics.Recent.MinDuration, state.metrics.Recent.MaxDuration)
	}
	if len(event.Recent) > 0 && state.metrics.MinDuration == 0 && state.metrics.MaxDuration == 0 {
		state.metrics.MinDuration = state.metrics.Recent.MinDuration
		state.metrics.MaxDuration = state.metrics.Recent.MaxDuration
	}
	state.metrics.DriveID = event.DriveID
	state.metrics.Name = event.Name
	if event.Domain == DomainIO {
		if ^uint64(0)-i.ioReadErrorOccurrences[event.Name] < event.ReadErrorCount {
			return ErrInvalidInventoryEvent
		}
		i.ioReadErrorOccurrences[event.Name] += event.ReadErrorCount
	}
	operations[key] = state
	return nil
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
	state := operations[key]
	if state == nil {
		state = &domainOperationState{}
		state.metrics.DriveID = event.DriveID
		state.metrics.Name = event.Name
		operations[key] = state
	}
	return state.apply(event)
}
func (i *Inventory) applyDistributionChunkBaselineLocked(event DistributionChunkBaselineInitialized) error {
	if err := event.Validate(); err != nil {
		return err
	}
	if i.distributionChunks[event.Operation] != nil {
		return fmt.Errorf("%w: Distribution chunk baseline already initialized", ErrInvalidInventoryEvent)
	}
	state := &DistributionChunkMetrics{SuccessCount: event.SuccessCount, FailureCount: event.FailureCount}
	for _, success := range event.Recent {
		state.samples[state.next] = success
		state.next = (state.next + 1) % recentMetricsLimit
		state.count++
		state.RecentProcessedCount++
		if success {
			state.RecentSuccessCount++
		} else {
			state.RecentFailureCount++
		}
	}
	i.distributionChunks[event.Operation] = state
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
		if i.ioReadErrorUniqueByDriveOperation[key] == ^uint64(0) || i.ioReadErrorUniqueCount == ^uint64(0) {
			return ErrInvalidInventoryEvent
		}
		i.ioReadErrorFiles[identity] = struct{}{}
		i.ioReadErrorUniqueByDriveOperation[key]++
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
func (i *Inventory) replaceDistributionCacheContributionLocked(event DistributionCacheContributionChanged) error {
	if err := event.Validate(); err != nil {
		return err
	}
	before := i.distributionCacheContributions[event.SourceID]
	after := event.Contribution
	next := i.distributionCacheAggregate
	fields := []struct {
		total    *uint64
		old, new uint64
	}{
		{&next.ObjectIndexEntries, before.ObjectIndexEntries, after.ObjectIndexEntries}, {&next.StripeIndexEntries, before.StripeIndexEntries, after.StripeIndexEntries}, {&next.VersionIndexEntries, before.VersionIndexEntries, after.VersionIndexEntries}, {&next.OrphanChunkEntries, before.OrphanChunkEntries, after.OrphanChunkEntries}, {&next.StripeLockEntries, before.StripeLockEntries, after.StripeLockEntries}, {&next.CachedChunkCount, before.CachedChunkCount, after.CachedChunkCount}, {&next.CachedChunkBytes, before.CachedChunkBytes, after.CachedChunkBytes},
	}
	for _, field := range fields {
		value, err := applyDistributionContributionDelta(*field.total, field.old, field.new)
		if err != nil {
			return err
		}
		*field.total = value
	}
	if after == (DistributionCacheContribution{}) {
		delete(i.distributionCacheContributions, event.SourceID)
	} else {
		i.distributionCacheContributions[event.SourceID] = after
	}
	i.distributionCacheAggregate = next
	return nil
}
func (i *Inventory) replaceDistributionStripeContributionLocked(event DistributionStripeContributionChanged) error {
	if err := event.Validate(); err != nil {
		return err
	}
	before := i.distributionStripeContributions[event.SourceID]
	after := event.Contribution
	next := i.distributionStripeAggregate
	fields := []struct {
		total    *uint64
		old, new uint64
	}{
		{&next.ObjectCount, before.ObjectCount, after.ObjectCount}, {&next.StripeCount, before.StripeCount, after.StripeCount}, {&next.RecoverableStripeCount, before.RecoverableStripeCount, after.RecoverableStripeCount}, {&next.UnrecoverableStripeCount, before.UnrecoverableStripeCount, after.UnrecoverableStripeCount}, {&next.CorruptedStripeCount, before.CorruptedStripeCount, after.CorruptedStripeCount}, {&next.RecoverableVersionCount, before.RecoverableVersionCount, after.RecoverableVersionCount}, {&next.UnrecoverableVersionCount, before.UnrecoverableVersionCount, after.UnrecoverableVersionCount}, {&next.IncompleteVersionCount, before.IncompleteVersionCount, after.IncompleteVersionCount}, {&next.MissingChunkCount, before.MissingChunkCount, after.MissingChunkCount}, {&next.OrphanChunkCount, before.OrphanChunkCount, after.OrphanChunkCount},
	}
	for _, field := range fields {
		value, err := applyDistributionContributionDelta(*field.total, field.old, field.new)
		if err != nil {
			return err
		}
		*field.total = value
	}
	if after == (DistributionStripeContribution{}) {
		delete(i.distributionStripeContributions, event.SourceID)
	} else {
		i.distributionStripeContributions[event.SourceID] = after
	}
	i.distributionStripeAggregate = next
	return nil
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
		if driveID == "" {
			return nil, ErrInvalidInventoryEvent
		}
		for _, name := range []string{"Read", "Write", "Delete", "ListChunks", "ScanHeaders", "Preserve", "Sync"} {
			if state := operations[domainOperationMapKey(driveID, name)]; state != nil {
				value := state.snapshot()
				value.UniqueReadErrorFileCount = i.ioReadErrorUniqueByDriveOperation[domainOperationMapKey(driveID, name)]
				result[name] = value
			}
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
	Stripes DistributionStripeContribution
}
type DistributionDomainMetrics struct {
	Cache            DistributionCacheContribution
	Stripes          DistributionStripeContribution
	Operations       map[string]DomainOperationMetrics
	Chunks           map[DistributionChunkOperation]DistributionChunkMetrics
	IntegrityErrors  uint64
	Recoveries       uint64
	RecoveryFailures uint64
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
		CleanupCandidates: append([]CleanupCandidate(nil), i.cleanupCandidates...),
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
				value.UniqueReadErrorFileCount = i.ioReadErrorUniqueByDriveOperation[domainOperationMapKey(value.DriveID, value.Name)]
			}
			copyOperations[name] = value
		}
		result.DomainOperations[domain] = copyOperations
	}
	uniqueByOperation := make(map[string]uint64)
	for key, count := range i.ioReadErrorUniqueByDriveOperation {
		separator := strings.IndexByte(key, 0)
		if separator >= 0 {
			uniqueByOperation[key[separator+1:]] += count
		}
	}
	result.IOReadErrors = IOReadErrorMetrics{UniqueFileCount: i.ioReadErrorUniqueCount, ByOperation: cloneCounts(i.ioReadErrorOccurrences), UniqueByOperation: uniqueByOperation, UniqueByDriveOperation: cloneCounts(i.ioReadErrorUniqueByDriveOperation)}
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
