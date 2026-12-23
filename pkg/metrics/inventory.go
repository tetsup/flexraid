package metrics

import (
	"errors"
	"fmt"
	"sync"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

var (
	ErrInventoryNotInitialized = errors.New("metrics inventory is not initialized")
	ErrInventoryAlreadyBuilt   = errors.New("metrics inventory is already initialized")
	ErrInvalidInventoryEvent   = errors.New("invalid metrics inventory event")
	ErrInventoryEventConflict  = errors.New("metrics inventory event conflicts with current state")
	ErrInventoryRevisionGap    = errors.New("metrics inventory event revision does not follow the current aggregate")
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
	mu           sync.RWMutex
	ready        bool
	lastRevision uint64
	lastEventID  string
	stripes      map[stripeIdentity]*stripeInventory
	objects      map[shared.ObjectID]*objectInventory
	metrics      InventoryMetrics
}

func NewInventory() *Inventory {
	return &Inventory{
		stripes: make(map[stripeIdentity]*stripeInventory),
		objects: make(map[shared.ObjectID]*objectInventory),
	}
}

// InitializeFromDistribution consumes the detailed metadata snapshot directly.
// The caller must request IncludeDetails; this method never performs a second
// Distribution query or restores Missing state from diagnostic metadata.
func (i *Inventory) InitializeFromDistribution(snapshot distribution.GetMetricsResponse) error {
	if uint64(len(snapshot.Objects)) != snapshot.Stripes.ObjectCount {
		return fmt.Errorf("%w: Distribution detail snapshot is incomplete", ErrInvalidInventoryEvent)
	}
	var fileKeys []storage.FileKey
	for _, object := range snapshot.Objects {
		for _, stripe := range object.Stripes {
			if uint64(len(stripe.RegisteredFileKeys)) != stripe.PresentChunkCount {
				return fmt.Errorf("%w: incomplete registered FileKey list in Distribution detail snapshot", ErrInvalidInventoryEvent)
			}
			expectedDriveCount := stripe.Layout.NumChunks
			if stripe.Layout.Type == distribution.LayoutParity {
				expectedDriveCount++
			}
			for _, key := range stripe.RegisteredFileKeys {
				if key.ObjectID != object.ObjectID || key.StripeID != stripe.StripeID || key.StripeVersion != stripe.Version ||
					byte(key.LayoutID.Type) != byte(stripe.Layout.Type) || key.LayoutID.DriveCount != expectedDriveCount {
					return fmt.Errorf("%w: inconsistent Distribution FileKey in detail snapshot", ErrInvalidInventoryEvent)
				}
				fileKeys = append(fileKeys, key)
			}
		}
	}
	return i.Initialize(fileKeys)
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
	return nil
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
	case NamespaceUnlinked:
		i.lastRevision = envelope.TargetRevision
		i.lastEventID = envelope.ID
		i.metrics.Revision = envelope.TargetRevision
		return ApplyResult{Applied: true}, nil
	case *NamespaceUnlinked:
		if event == nil {
			return ApplyResult{}, ErrInvalidInventoryEvent
		}
		i.lastRevision = envelope.TargetRevision
		i.lastEventID = envelope.ID
		i.metrics.Revision = envelope.TargetRevision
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
	i.lastRevision = envelope.TargetRevision
	i.lastEventID = envelope.ID
	i.metrics.Revision = envelope.TargetRevision
	return ApplyResult{Applied: true, Changed: changed}, nil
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
