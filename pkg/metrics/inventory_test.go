package metrics

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func validInventoryObjectID(t *testing.T) shared.ObjectID {
	t.Helper()
	id, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func inventoryObjectID(value byte) shared.ObjectID {
	var id shared.ObjectID
	id[0] = value
	return id
}

func mirrorFile(object shared.ObjectID, stripe storage.StripeID, version storage.StripeVersion, index uint8) storage.FileKey {
	return storage.FileKey{
		ObjectID: object, StripeID: stripe, StripeVersion: version,
		LayoutID: storage.LayoutID{Type: 'M', DriveCount: 2, Role: storage.ChunkRoleData, Index: index},
	}
}

func parityFile(object shared.ObjectID, stripe storage.StripeID, version storage.StripeVersion, role storage.ChunkRole, index uint8) storage.FileKey {
	return storage.FileKey{
		ObjectID: object, StripeID: stripe, StripeVersion: version,
		LayoutID: storage.LayoutID{Type: 'P', DriveCount: 3, Role: role, Index: index},
	}
}

func applyInventoryEventForTest(t *testing.T, inventory *Inventory, id string, revision uint64, event Event) ApplyResult {
	t.Helper()
	result, err := inventory.Apply(EventEnvelope{ID: id, BaseRevision: revision - 1, TargetRevision: revision, Event: event})
	if err != nil {
		t.Fatalf("Apply(%s): %v", id, err)
	}
	return result
}

func initializeRuntimeStateForTest(t *testing.T, inventory *Inventory) {
	t.Helper()
	if err := inventory.InitializeRuntimeState(nil); err != nil {
		t.Fatalf("InitializeRuntimeState: %v", err)
	}
}

func getInventoryMetricsForTest(t *testing.T, inventory *Inventory) InventoryMetrics {
	t.Helper()
	snapshot, err := inventory.GetMetrics()
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestInventoryInitializeBuildsRegisteredFilesWithoutRestoringMissing(t *testing.T) {
	objectID := inventoryObjectID(1)
	keys := []storage.FileKey{
		mirrorFile(objectID, 1, 1, 1),
		mirrorFile(objectID, 1, 1, 2),
		parityFile(objectID, 2, 1, storage.ChunkRoleData, 1),
		parityFile(objectID, 2, 1, storage.ChunkRoleData, 2),
		parityFile(objectID, 2, 1, storage.ChunkRoleParity, 1),
	}
	inventory := NewInventory()
	if err := inventory.Initialize(keys); err != nil {
		t.Fatal(err)
	}

	snapshot := getInventoryMetricsForTest(t, inventory)
	if !snapshot.Complete || snapshot.ObjectCount != 1 || snapshot.StripeCount != 2 {
		t.Fatalf("unexpected initial snapshot: %+v", snapshot)
	}
	if snapshot.RegisteredPhysicalFileCount != 5 || snapshot.ConfirmedMissingFileCount != 0 {
		t.Fatalf("initial inventory restored or lost Missing state: %+v", snapshot)
	}
	if snapshot.RecoverableMissingFiles != 0 || snapshot.UnrecoverableMissingFiles != 0 {
		t.Fatalf("initial inventory inferred Missing classification: %+v", snapshot)
	}
	if err := inventory.Initialize(keys); !errors.Is(err, ErrInventoryAlreadyBuilt) {
		t.Fatalf("second Initialize error = %v, want %v", err, ErrInventoryAlreadyBuilt)
	}
}

// MetricsContractTest: physical-file-read-failed
func TestInventoryMissingEventsUpdateStripeAndObjectContributions(t *testing.T) {
	objectID := inventoryObjectID(2)
	first := mirrorFile(objectID, 7, 3, 1)
	second := mirrorFile(objectID, 7, 3, 2)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{first, second}); err != nil {
		t.Fatal(err)
	}

	result := applyInventoryEventForTest(t, inventory, "missing-1", 1, PhysicalFileMissingConfirmed{FileKey: first})
	if !result.Applied || !result.Changed {
		t.Fatalf("first Missing event result = %+v", result)
	}
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.ConfirmedMissingFileCount != 1 || snapshot.RecoverableMissingFiles != 1 || snapshot.UnrecoverableMissingFiles != 0 {
		t.Fatalf("one missing mirror copy should remain recoverable: %+v", snapshot)
	}

	result = applyInventoryEventForTest(t, inventory, "missing-2", 2, PhysicalFileMissingConfirmed{FileKey: second})
	if !result.Applied || !result.Changed {
		t.Fatalf("second Missing event result = %+v", result)
	}
	snapshot = getInventoryMetricsForTest(t, inventory)
	if snapshot.ConfirmedMissingFileCount != 2 || snapshot.RecoverableMissingFiles != 0 || snapshot.UnrecoverableMissingFiles != 1 {
		t.Fatalf("all mirror copies missing should be unrecoverable: %+v", snapshot)
	}
}

func TestInventoryParityRecoverabilityUsesDataThreshold(t *testing.T) {
	objectID := inventoryObjectID(3)
	data1 := parityFile(objectID, 9, 4, storage.ChunkRoleData, 1)
	data2 := parityFile(objectID, 9, 4, storage.ChunkRoleData, 2)
	parity := parityFile(objectID, 9, 4, storage.ChunkRoleParity, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{data1, data2, parity}); err != nil {
		t.Fatal(err)
	}

	applyInventoryEventForTest(t, inventory, "parity-missing-1", 1, PhysicalFileMissingConfirmed{FileKey: data1})
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.RecoverableMissingFiles != 1 || snapshot.UnrecoverableMissingFiles != 0 {
		t.Fatalf("one missing parity stripe chunk should be recoverable: %+v", snapshot)
	}

	applyInventoryEventForTest(t, inventory, "parity-missing-2", 2, PhysicalFileMissingConfirmed{FileKey: data2})
	snapshot = getInventoryMetricsForTest(t, inventory)
	if snapshot.RecoverableMissingFiles != 0 || snapshot.UnrecoverableMissingFiles != 1 {
		t.Fatalf("two missing parity stripe chunks should be unrecoverable: %+v", snapshot)
	}
}

// MetricsContractTest: physical-file-restored
// MetricsContractTest: physical-file-removed-missing
func TestInventoryRestoreAndMissingRemovalUpdateCounts(t *testing.T) {
	objectID := inventoryObjectID(4)
	first := mirrorFile(objectID, 1, 1, 1)
	second := mirrorFile(objectID, 1, 1, 2)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{first, second}); err != nil {
		t.Fatal(err)
	}

	applyInventoryEventForTest(t, inventory, "missing", 1, PhysicalFileMissingConfirmed{FileKey: first})
	applyInventoryEventForTest(t, inventory, "restored", 2, PhysicalFileRestored{FileKey: first})
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.ConfirmedMissingFileCount != 0 || snapshot.RecoverableMissingFiles != 0 || snapshot.UnrecoverableMissingFiles != 0 {
		t.Fatalf("restore did not clear Missing contribution: %+v", snapshot)
	}

	applyInventoryEventForTest(t, inventory, "missing-again", 3, PhysicalFileMissingConfirmed{FileKey: first})
	applyInventoryEventForTest(t, inventory, "remove-missing", 4, PhysicalFileRemovedMissing{FileKey: first})
	snapshot = getInventoryMetricsForTest(t, inventory)
	if snapshot.RegisteredPhysicalFileCount != 1 || snapshot.ConfirmedMissingFileCount != 0 {
		t.Fatalf("removing a Missing file did not update inventory: %+v", snapshot)
	}
	if snapshot.RecoverableMissingFiles != 0 || snapshot.UnrecoverableMissingFiles != 0 {
		t.Fatalf("removed Missing file left logical classification behind: %+v", snapshot)
	}
}

// MetricsContractTest: physical-file-removed-present
func TestInventoryPresentRemovalDoesNotCreateMissingState(t *testing.T) {
	objectID := inventoryObjectID(5)
	first := mirrorFile(objectID, 1, 1, 1)
	second := mirrorFile(objectID, 1, 1, 2)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{first, second}); err != nil {
		t.Fatal(err)
	}

	applyInventoryEventForTest(t, inventory, "remove-present", 1, PhysicalFileRemoved{FileKey: first})
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.RegisteredPhysicalFileCount != 1 || snapshot.ConfirmedMissingFileCount != 0 {
		t.Fatalf("present removal changed wrong inventory fields: %+v", snapshot)
	}
	if snapshot.RecoverableMissingFiles != 0 || snapshot.UnrecoverableMissingFiles != 0 {
		t.Fatalf("present removal created Missing classification: %+v", snapshot)
	}
}

// MetricsContractTest: physical-file-removed-missing
func TestInventoryRejectsInvalidTransitionsWithoutPartialMutation(t *testing.T) {
	objectID := inventoryObjectID(6)
	key := mirrorFile(objectID, 1, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{key}); err != nil {
		t.Fatal(err)
	}

	_, err := inventory.Apply(EventEnvelope{ID: "wrong-remove", BaseRevision: 0, TargetRevision: 1, Event: PhysicalFileRemovedMissing{FileKey: key}})
	if !errors.Is(err, ErrInventoryEventConflict) {
		t.Fatalf("invalid removal error = %v, want conflict", err)
	}
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.RegisteredPhysicalFileCount != 1 || snapshot.ConfirmedMissingFileCount != 0 || snapshot.Revision != 0 {
		t.Fatalf("invalid event partially changed inventory: %+v", snapshot)
	}
}

// MetricsContractTest: namespace-unlinked
func TestInventoryIgnoresStaleRevisionAndKeepsUnlinkInventoryUnchanged(t *testing.T) {
	objectID := inventoryObjectID(7)
	key := mirrorFile(objectID, 1, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{key}); err != nil {
		t.Fatal(err)
	}

	applyInventoryEventForTest(t, inventory, "unlink", 1, NamespaceUnlinked{ObjectID: objectID})
	result := applyInventoryEventForTest(t, inventory, "stale-create", 1, PhysicalFileCreated{FileKey: key})
	if result.Applied {
		t.Fatalf("stale event was applied: %+v", result)
	}
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.RegisteredPhysicalFileCount != 1 || snapshot.ConfirmedMissingFileCount != 0 || snapshot.Revision != 1 {
		t.Fatalf("Unlink or stale delivery changed inventory: %+v", snapshot)
	}
}

func TestInventoryRequiresInitializationBeforeApplyingEvents(t *testing.T) {
	inventory := NewInventory()
	_, err := inventory.Apply(EventEnvelope{
		ID: "create", BaseRevision: 0, TargetRevision: 1,
		Event: PhysicalFileCreated{FileKey: mirrorFile(inventoryObjectID(8), 1, 1, 1)},
	})
	if !errors.Is(err, ErrInventoryNotInitialized) {
		t.Fatalf("Apply before Initialize error = %v, want %v", err, ErrInventoryNotInitialized)
	}
}

// MetricsContractTest: physical-file-created
func TestInventoryPhysicalFileCreatedAddsOnlyItsStripeContribution(t *testing.T) {
	objectID := inventoryObjectID(9)
	existing := mirrorFile(objectID, 1, 1, 1)
	added := mirrorFile(objectID, 2, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{existing}); err != nil {
		t.Fatal(err)
	}

	result := applyInventoryEventForTest(t, inventory, "created", 1, PhysicalFileCreated{FileKey: added})
	if !result.Applied || !result.Changed {
		t.Fatalf("create result = %+v", result)
	}
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.ObjectCount != 1 || snapshot.StripeCount != 2 || snapshot.RegisteredPhysicalFileCount != 2 {
		t.Fatalf("new Stripe contribution was not added: %+v", snapshot)
	}
}

func TestInventoryObjectRollupUsesUnrecoverablePrecedenceAcrossStripes(t *testing.T) {
	objectID := inventoryObjectID(10)
	recoverableFirst := mirrorFile(objectID, 1, 1, 1)
	recoverableSecond := mirrorFile(objectID, 1, 1, 2)
	unrecoverable := mirrorFile(objectID, 2, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{recoverableFirst, recoverableSecond, unrecoverable}); err != nil {
		t.Fatal(err)
	}

	applyInventoryEventForTest(t, inventory, "recoverable", 1, PhysicalFileMissingConfirmed{FileKey: recoverableFirst})
	applyInventoryEventForTest(t, inventory, "unrecoverable", 2, PhysicalFileMissingConfirmed{FileKey: unrecoverable})
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.RecoverableMissingFiles != 0 || snapshot.UnrecoverableMissingFiles != 1 {
		t.Fatalf("Unrecoverable Stripe did not take precedence: %+v", snapshot)
	}

	applyInventoryEventForTest(t, inventory, "restore", 3, PhysicalFileRestored{FileKey: unrecoverable})
	snapshot = getInventoryMetricsForTest(t, inventory)
	if snapshot.RecoverableMissingFiles != 1 || snapshot.UnrecoverableMissingFiles != 0 {
		t.Fatalf("Object did not return to Recoverable after restoration: %+v", snapshot)
	}
}

func TestInventoryRemovingLastPhysicalFileRemovesEmptyStripeAndObject(t *testing.T) {
	objectID := inventoryObjectID(11)
	key := mirrorFile(objectID, 1, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{key}); err != nil {
		t.Fatal(err)
	}

	applyInventoryEventForTest(t, inventory, "remove", 1, PhysicalFileRemoved{FileKey: key})
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.ObjectCount != 0 || snapshot.StripeCount != 0 || snapshot.RegisteredPhysicalFileCount != 0 {
		t.Fatalf("empty inventory owners were retained: %+v", snapshot)
	}
}
func TestInventoryRejectsRevisionGapsAndEventIDReuse(t *testing.T) {
	objectID := inventoryObjectID(12)
	key := mirrorFile(objectID, 1, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{key}); err != nil {
		t.Fatal(err)
	}

	first := EventEnvelope{
		ID: "missing", BaseRevision: 0, TargetRevision: 1,
		Event: PhysicalFileMissingConfirmed{FileKey: key},
	}
	if result, err := inventory.Apply(first); err != nil || !result.Applied {
		t.Fatalf("first event result=%+v error=%v", result, err)
	}
	if result, err := inventory.Apply(first); err != nil || result.Applied {
		t.Fatalf("replay result=%+v error=%v, want ignored replay", result, err)
	}

	_, err := inventory.Apply(EventEnvelope{
		ID: "gap", BaseRevision: 0, TargetRevision: 3,
		Event: PhysicalFileRestored{FileKey: key},
	})
	if !errors.Is(err, ErrInventoryRevisionGap) {
		t.Fatalf("revision gap error = %v, want %v", err, ErrInventoryRevisionGap)
	}

	_, err = inventory.Apply(EventEnvelope{
		ID: "missing", BaseRevision: 1, TargetRevision: 2,
		Event: PhysicalFileRestored{FileKey: key},
	})
	if !errors.Is(err, ErrInvalidInventoryEvent) {
		t.Fatalf("event ID reuse error = %v, want %v", err, ErrInvalidInventoryEvent)
	}

	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.Revision != 1 || snapshot.ConfirmedMissingFileCount != 1 {
		t.Fatalf("rejected deliveries changed the snapshot: %+v", snapshot)
	}
}

func TestInventoryInitializeFromCompleteRegisteredFileKeys(t *testing.T) {
	objectID := inventoryObjectID(13)
	first := mirrorFile(objectID, 1, 2, 1)
	second := mirrorFile(objectID, 1, 2, 2)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{first, second}); err != nil {
		t.Fatal(err)
	}
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.RegisteredPhysicalFileCount != 2 || snapshot.ConfirmedMissingFileCount != 0 {
		t.Fatalf("startup unexpectedly restored Missing diagnostics: %+v", snapshot)
	}
}

func TestInventoryAcceptsPointerEventsForEveryEventKind(t *testing.T) {
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	base := mirrorFile(objectID, 1, 1, 1)
	extra := mirrorFile(objectID, 2, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{base}); err != nil {
		t.Fatal(err)
	}

	events := []Event{
		&PhysicalFileCreated{FileKey: extra},
		&PhysicalFileMissingConfirmed{FileKey: extra},
		&PhysicalFileRestored{FileKey: extra},
		&PhysicalFileRemoved{FileKey: extra},
		&PhysicalFileCreated{FileKey: extra},
		&PhysicalFileMissingConfirmed{FileKey: extra},
		&PhysicalFileRemovedMissing{FileKey: extra},
		&NamespaceUnlinked{ObjectID: objectID},
		&OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: true},
		&OrchestrationHeaderMembershipChanged{ObjectID: objectID, Present: true},
		&OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: DirectoryEntryIdentity{ParentID: objectID, Name: "pointer-entry", ObjectID: objectID, ObjectKind: shared.ObjectKind(1)}, Present: true},
	}
	for index, event := range events {
		result := applyInventoryEventForTest(t, inventory, fmt.Sprintf("pointer-%d", index+1), uint64(index+1), event)
		if !result.Applied {
			t.Fatalf("pointer event %d was not applied", index+1)
		}
	}
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.Revision != uint64(len(events)) || snapshot.RegisteredPhysicalFileCount != 1 || snapshot.ConfirmedMissingFileCount != 0 {
		t.Fatalf("pointer event sequence produced wrong inventory: %+v", snapshot)
	}
}

// MetricsEagerAggregateRead: reads the retained aggregate concurrently with eager reducer updates.
func TestInventoryMetricsCanBeReadConcurrentlyWithDeltaUpdates(t *testing.T) {
	objectID := inventoryObjectID(15)
	first := mirrorFile(objectID, 1, 1, 1)
	second := mirrorFile(objectID, 1, 1, 2)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{first, second}); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	readErr := make(chan error, 1)
	go func() {
		defer close(done)
		for index := 0; index < 1000; index++ {
			snapshot, err := inventory.GetMetrics()
			if err != nil {
				readErr <- err
				return
			}
			if !snapshot.Complete || snapshot.RegisteredPhysicalFileCount != 2 {
				readErr <- fmt.Errorf("inconsistent snapshot: %+v", snapshot)
				return
			}
		}
	}()

	for index := 0; index < 100; index++ {
		revision := uint64(index*2 + 1)
		applyInventoryEventForTest(t, inventory, fmt.Sprintf("concurrent-missing-%d", index), revision, PhysicalFileMissingConfirmed{FileKey: first})
		applyInventoryEventForTest(t, inventory, fmt.Sprintf("concurrent-restore-%d", index), revision+1, PhysicalFileRestored{FileKey: first})
	}
	<-done
	select {
	case err := <-readErr:
		t.Fatal(err)
	default:
	}
}
func TestInventoryInitializeRejectsDuplicateAndInvalidFileKeys(t *testing.T) {
	objectID := inventoryObjectID(16)
	key := mirrorFile(objectID, 1, 1, 1)

	duplicateInventory := NewInventory()
	if err := duplicateInventory.Initialize([]storage.FileKey{key, key}); !errors.Is(err, ErrInvalidInventoryEvent) {
		t.Fatalf("duplicate seed error = %v, want %v", err, ErrInvalidInventoryEvent)
	}
	if _, err := duplicateInventory.GetMetrics(); !errors.Is(err, ErrInventoryNotInitialized) {
		t.Fatalf("failed initialization exposed metrics: %v", err)
	}

	invalid := key
	invalid.LayoutID.Type = 'X'
	invalidInventory := NewInventory()
	if err := invalidInventory.Initialize([]storage.FileKey{invalid}); !errors.Is(err, ErrInvalidInventoryEvent) {
		t.Fatalf("invalid layout seed error = %v, want %v", err, ErrInvalidInventoryEvent)
	}
}

func TestInventoryRejectsRestoringAFileThatIsNotMissing(t *testing.T) {
	objectID := inventoryObjectID(18)
	key := mirrorFile(objectID, 1, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{key}); err != nil {
		t.Fatal(err)
	}

	_, err := inventory.Apply(EventEnvelope{
		ID: "restore-present", BaseRevision: 0, TargetRevision: 1,
		Event: PhysicalFileRestored{FileKey: key},
	})
	if !errors.Is(err, ErrInventoryEventConflict) {
		t.Fatalf("restore-present error = %v, want %v", err, ErrInventoryEventConflict)
	}
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.Revision != 0 || snapshot.RegisteredPhysicalFileCount != 1 || snapshot.ConfirmedMissingFileCount != 0 {
		t.Fatalf("invalid restore changed inventory: %+v", snapshot)
	}
}

func mustMetricsUUID(t *testing.T, value string) shared.ObjectID {
	t.Helper()
	id, err := shared.ParseObjectID(value)
	if err != nil {
		t.Fatalf("ParseObjectID(%q): %v", value, err)
	}
	return id
}

func TestOrchestrationDirectoryEntryReducerTracksParentNameIdentity(t *testing.T) {
	parentID := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174000")
	objectID := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174001")
	otherID := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174002")
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	initializeRuntimeStateForTest(t, inventory)
	entry := DirectoryEntryIdentity{ParentID: parentID, Name: "item", ObjectID: objectID, ObjectKind: shared.ObjectKind(1)}
	if result := applyInventoryEventForTest(t, inventory, "entry-add", 1, OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: entry, Present: true}); !result.Changed {
		t.Fatal("entry add was not applied")
	}
	if result := applyInventoryEventForTest(t, inventory, "entry-duplicate", 2, OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: entry, Present: true}); result.Changed {
		t.Fatal("duplicate entry add changed state")
	}
	conflict := OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: DirectoryEntryIdentity{ParentID: parentID, Name: "item", ObjectID: otherID, ObjectKind: shared.ObjectKind(1)}, Present: true}
	if _, err := inventory.Apply(EventEnvelope{ID: "entry-conflict", BaseRevision: 2, TargetRevision: 3, Event: conflict}); !errors.Is(err, ErrInventoryEventConflict) {
		t.Fatalf("occupied slot add error = %v", err)
	}
	if result := applyInventoryEventForTest(t, inventory, "entry-remove", 3, OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: entry, Present: false}); !result.Changed {
		t.Fatal("entry removal was not applied")
	}
	if result := applyInventoryEventForTest(t, inventory, "entry-remove-again", 4, OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: entry, Present: false}); result.Changed {
		t.Fatal("absent entry removal changed state")
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.DirectoryEntryCount != 0 {
		t.Fatalf("DirectoryEntryCount = %d, want 0", snapshot.Runtime.DirectoryEntryCount)
	}
}

func TestInitializeRuntimeStateSeedsDirectoryEntryIdentityIndex(t *testing.T) {
	parentID := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174000")
	objectID := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174001")
	entry := DirectoryEntryIdentity{ParentID: parentID, Name: "seeded", ObjectID: objectID, ObjectKind: shared.ObjectKind(2)}
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", Values: RuntimeValues{}, DirectoryEntries: []DirectoryEntryIdentity{entry}, NamespaceIdentitySnapshotComplete: true}}); err != nil {
		t.Fatal(err)
	}
	if result := applyInventoryEventForTest(t, inventory, "seeded-remove", 1, OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: entry, Present: false}); !result.Changed {
		t.Fatal("bootstrap did not seed Directory entry identity")
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.DirectoryEntryCount != 0 {
		t.Fatalf("DirectoryEntryCount = %d, want 0", snapshot.Runtime.DirectoryEntryCount)
	}
}

func TestZeroStripeRangeBootstrapRequiresNamespaceObject(t *testing.T) {
	objectID := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174001")
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	err := inventory.InitializeRuntimeState([]RuntimeContribution{{
		SourceID: "namespace", NamespaceIdentitySnapshotComplete: true,
	}, {
		SourceID:         "file-zero-ranges:" + objectID.String(),
		ZeroStripeRanges: []ZeroStripeRangeIdentity{{Start: 1, End: 1}},
	}})
	if !errors.Is(err, ErrRuntimeInitialStateInvalid) {
		t.Fatalf("unknown Object zero range bootstrap error = %v, want %v", err, ErrRuntimeInitialStateInvalid)
	}
}

func TestZeroStripeRangeIdentityBootstrapAndReducerTransitions(t *testing.T) {
	objectID := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174000")
	first := ZeroStripeRangeIdentity{Start: 2, End: 5}
	second := ZeroStripeRangeIdentity{Start: 9, End: 9}
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{
		{SourceID: "namespace", NamespaceObjectIDs: []shared.ObjectID{objectID}, NamespaceIdentitySnapshotComplete: true},
		{SourceID: "file-zero-ranges:" + objectID.String(), ZeroStripeRanges: []ZeroStripeRangeIdentity{first, second}},
	}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.ZeroStripeRangeCount != 2 {
		t.Fatalf("bootstrap ZeroStripeRangeCount = %d, want 2", snapshot.Runtime.ZeroStripeRangeCount)
	}
	if result := applyInventoryEventForTest(t, inventory, "zero-remove", 1, OrchestrationZeroStripeRangeChanged{ObjectID: objectID, Range: first, Present: false}); !result.Changed {
		t.Fatal("range removal was not applied")
	}
	if result := applyInventoryEventForTest(t, inventory, "zero-remove-duplicate", 2, OrchestrationZeroStripeRangeChanged{ObjectID: objectID, Range: first, Present: false}); result.Changed {
		t.Fatal("absent range removal changed state")
	}
	if result := applyInventoryEventForTest(t, inventory, "zero-add-duplicate", 3, OrchestrationZeroStripeRangeChanged{ObjectID: objectID, Range: second, Present: true}); result.Changed {
		t.Fatal("duplicate range add changed state")
	}
	if result := applyInventoryEventForTest(t, inventory, "zero-add", 4, OrchestrationZeroStripeRangeChanged{ObjectID: objectID, Range: first, Present: true}); !result.Changed {
		t.Fatal("range addition was not applied")
	}
	if result := applyInventoryEventForTest(t, inventory, "object-remove", 5, OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: false}); !result.Changed {
		t.Fatal("Object removal was not applied")
	}
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.ZeroStripeRangeCount != 0 {
		t.Fatalf("ZeroStripeRangeCount after Object removal = %d, want 0", snapshot.Runtime.ZeroStripeRangeCount)
	}
}

func TestCleanupCandidateBootstrapRejectsDuplicateAndUnknownFileKeys(t *testing.T) {
	ownerID := validInventoryObjectID(t)
	otherID := validInventoryObjectID(t)
	file := CleanupCandidateFileIdentity{FileKey: mirrorFile(ownerID, 1, 1, 1), DriveIndex: 0, Method: CleanupMethodDeleteOldVersion, SizeBytes: 4096}
	for _, test := range []struct {
		name  string
		files []CleanupCandidateFileIdentity
	}{
		{name: "duplicate", files: []CleanupCandidateFileIdentity{file, file}},
		{name: "unknown Object", files: []CleanupCandidateFileIdentity{{FileKey: mirrorFile(otherID, 1, 1, 1), DriveIndex: 0, Method: CleanupMethodDeleteOldVersion, SizeBytes: 4096}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			inventory := NewInventory()
			if err := inventory.Initialize(nil); err != nil {
				t.Fatal(err)
			}
			err := inventory.InitializeRuntimeState([]RuntimeContribution{
				{SourceID: "namespace", NamespaceObjectIDs: []shared.ObjectID{ownerID}, NamespaceIdentitySnapshotComplete: true},
				{SourceID: "cleanup-candidates", CleanupCandidateFiles: test.files},
			})
			if !errors.Is(err, ErrRuntimeInitialStateInvalid) {
				t.Fatalf("invalid Cleanup candidate bootstrap error = %v, want %v", err, ErrRuntimeInitialStateInvalid)
			}
		})
	}
}

func TestCleanupCandidateFileIdentityReducerMaintainsGroupsAndRemovesObjectState(t *testing.T) {
	objectID := validInventoryObjectID(t)
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{
		{SourceID: "namespace", NamespaceObjectIDs: []shared.ObjectID{objectID}, NamespaceIdentitySnapshotComplete: true},
		{SourceID: "cleanup-candidates"},
	}); err != nil {
		t.Fatal(err)
	}

	first := OrchestrationCleanupCandidateFileChanged{FileKey: mirrorFile(objectID, 1, 1, 1), DriveIndex: 0, Method: CleanupMethodDeleteOldVersion, SizeBytes: 4096, Present: true, Revision: 1}
	second := OrchestrationCleanupCandidateFileChanged{FileKey: mirrorFile(objectID, 2, 1, 1), DriveIndex: 0, Method: CleanupMethodPreserveAbnormal, SizeBytes: 8192, Present: true, Revision: 1}
	third := OrchestrationCleanupCandidateFileChanged{FileKey: mirrorFile(objectID, 3, 1, 1), DriveIndex: 1, Method: CleanupMethodDeleteOldVersion, SizeBytes: 2048, Present: true, Revision: 1}
	for index, event := range []OrchestrationCleanupCandidateFileChanged{first, second, third} {
		if result := applyInventoryEventForTest(t, inventory, fmt.Sprintf("candidate-add-%d", index), uint64(index+1), event); !result.Changed {
			t.Fatalf("candidate addition %d was not applied", index)
		}
	}
	if result := applyInventoryEventForTest(t, inventory, "candidate-duplicate", 4, first); result.Changed {
		t.Fatal("duplicate candidate addition changed state")
	}
	first.SizeBytes = 8192
	first.Revision = 2
	if result := applyInventoryEventForTest(t, inventory, "candidate-size-update", 5, first); !result.Changed {
		t.Fatal("candidate size replacement was not applied")
	}
	staleRemoval := first
	staleRemoval.Present = false
	staleRemoval.SizeBytes = 0
	staleRemoval.Revision = 1
	if result := applyInventoryEventForTest(t, inventory, "candidate-stale-remove", 6, staleRemoval); result.Changed {
		t.Fatal("stale candidate removal changed newer state")
	}
	second.Present = false
	second.SizeBytes = 0
	second.Revision = 2
	if result := applyInventoryEventForTest(t, inventory, "candidate-remove", 7, second); !result.Changed {
		t.Fatal("candidate removal was not applied")
	}
	if result := applyInventoryEventForTest(t, inventory, "candidate-remove-absent", 8, second); result.Changed {
		t.Fatal("absent candidate removal changed state")
	}

	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.CleanupCandidateCount != 2 || snapshot.Runtime.CleanupCandidateFileCount != 2 ||
		snapshot.Runtime.CleanupCandidateFileBytes != 10240 || snapshot.Runtime.CleanupCandidateReclaimableBytes != 10240 {
		t.Fatalf("candidate aggregate after transitions = %+v", snapshot.Runtime.RuntimeValues)
	}
	if len(snapshot.CleanupCandidates) != 2 {
		t.Fatalf("candidate groups = %+v, want two drive groups", snapshot.CleanupCandidates)
	}
	for _, group := range snapshot.CleanupCandidates {
		if group.Method != CleanupMethodDeleteOldVersion || group.FileCount != 1 || group.FileBytes == 0 || group.ReclaimableBytes != group.FileBytes {
			t.Errorf("candidate group = %+v", group)
		}
	}

	if result := applyInventoryEventForTest(t, inventory, "candidate-owner-remove", 9, OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: false}); !result.Changed {
		t.Fatal("Object removal was not applied")
	}
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.CleanupCandidateCount != 0 || snapshot.Runtime.CleanupCandidateFileCount != 0 ||
		snapshot.Runtime.CleanupCandidateFileBytes != 0 || snapshot.Runtime.CleanupCandidateReclaimableBytes != 0 ||
		len(snapshot.CleanupCandidates) != 0 {
		t.Fatalf("candidate state remained after Object removal: runtime=%+v groups=%+v", snapshot.Runtime, snapshot.CleanupCandidates)
	}
}

func TestInitializeRuntimeStateSeedsStripeCacheAndLockIdentityRevisions(t *testing.T) {
	objectID := validInventoryObjectID(t)
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	initial := RuntimeContribution{SourceID: "namespace", NamespaceObjectIDs: []shared.ObjectID{objectID}, NamespaceIdentitySnapshotComplete: true,
		StripeCacheEntries:        []StripeCacheEntryIdentity{{ObjectID: objectID, StripeID: 11, SizeBytes: 2048, Revision: 5}},
		StripeCacheLockIdentities: []StripeCacheLockIdentity{{ObjectID: objectID, StripeID: 11, Revision: 7}},
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{initial}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.StripeCacheEntries != 1 || snapshot.Runtime.StripeCacheDataBytes != 2048 || snapshot.Runtime.StripeCacheLockEntries != 1 {
		t.Fatalf("bootstrap identity aggregate = %+v", snapshot.Runtime)
	}
	if result := applyInventoryEventForTest(t, inventory, "cache-stale-after-bootstrap", 1, OrchestrationStripeCacheEntryChanged{ObjectID: objectID, StripeID: 11, Present: false, Revision: 4}); result.Changed {
		t.Fatal("stale cache event changed bootstrapped identity")
	}
	if result := applyInventoryEventForTest(t, inventory, "lock-stale-after-bootstrap", 2, OrchestrationStripeCacheLockChanged{ObjectID: objectID, StripeID: 11, Present: false, Revision: 6}); result.Changed {
		t.Fatal("stale lock event changed bootstrapped identity")
	}
	applyInventoryEventForTest(t, inventory, "cache-remove-after-bootstrap", 3, OrchestrationStripeCacheEntryChanged{ObjectID: objectID, StripeID: 11, Present: false, Revision: 6})
	applyInventoryEventForTest(t, inventory, "lock-remove-after-bootstrap", 4, OrchestrationStripeCacheLockChanged{ObjectID: objectID, StripeID: 11, Present: false, Revision: 8})
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.StripeCacheEntries != 0 || snapshot.Runtime.StripeCacheDataBytes != 0 || snapshot.Runtime.StripeCacheLockEntries != 0 {
		t.Fatalf("post-bootstrap removal aggregate = %+v", snapshot.Runtime)
	}
}

func TestOrchestrationStripeCacheIdentityFactsReduceAndCascade(t *testing.T) {
	objectID := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174000")
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", NamespaceObjectIDs: []shared.ObjectID{objectID}, NamespaceIdentitySnapshotComplete: true}}); err != nil {
		t.Fatal(err)
	}
	applyInventoryEventForTest(t, inventory, "cache-add", 1, OrchestrationStripeCacheEntryChanged{ObjectID: objectID, StripeID: 7, SizeBytes: 4096, Present: true, Revision: 1})
	applyInventoryEventForTest(t, inventory, "lock-add", 2, OrchestrationStripeCacheLockChanged{ObjectID: objectID, StripeID: 7, Present: true, Revision: 1})
	applyInventoryEventForTest(t, inventory, "lock-remove-new", 3, OrchestrationStripeCacheLockChanged{ObjectID: objectID, StripeID: 7, Present: false, Revision: 3})
	if result := applyInventoryEventForTest(t, inventory, "lock-add-stale", 4, OrchestrationStripeCacheLockChanged{ObjectID: objectID, StripeID: 7, Present: true, Revision: 2}); result.Changed {
		t.Fatal("stale lock identity fact changed state")
	}
	applyInventoryEventForTest(t, inventory, "lock-add-current", 5, OrchestrationStripeCacheLockChanged{ObjectID: objectID, StripeID: 7, Present: true, Revision: 4})
	if result := applyInventoryEventForTest(t, inventory, "cache-stale", 6, OrchestrationStripeCacheEntryChanged{ObjectID: objectID, StripeID: 7, SizeBytes: 1, Present: true, Revision: 1}); result.Changed {
		t.Fatal("stale cache fact changed identity state")
	}
	if result := applyInventoryEventForTest(t, inventory, "cache-replace", 7, OrchestrationStripeCacheEntryChanged{ObjectID: objectID, StripeID: 7, SizeBytes: 8192, Present: true, Revision: 2}); !result.Changed {
		t.Fatal("cache size replacement was not applied")
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.StripeCacheEntries != 1 || snapshot.Runtime.StripeCacheDataBytes != 8192 || snapshot.Runtime.StripeCacheLockEntries != 1 {
		t.Fatalf("identity-derived cache aggregate = %+v", snapshot.Runtime)
	}
	applyInventoryEventForTest(t, inventory, "object-remove-cache", 8, OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: false})
	if result := applyInventoryEventForTest(t, inventory, "late-lock-release", 9, OrchestrationStripeCacheLockChanged{ObjectID: objectID, StripeID: 7, Present: false, Revision: 5}); result.Changed {
		t.Fatal("late lock release changed state after Object removal")
	}
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.StripeCacheEntries != 0 || snapshot.Runtime.StripeCacheDataBytes != 0 || snapshot.Runtime.StripeCacheLockEntries != 0 {
		t.Fatalf("Object removal did not cascade cache identities: %+v", snapshot.Runtime)
	}
}

func TestInitializeRuntimeStateSeedsDeletionQueueIdentityAndDerivesCount(t *testing.T) {
	objectID := mustMetricsUUID(t, "d23e4567-e89b-42d3-a456-426614174000")
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	contributions := []RuntimeContribution{
		{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, NamespaceObjectIDs: []shared.ObjectID{objectID}, HeaderIndexObjectIDs: []shared.ObjectID{objectID}},
		{SourceID: "deletion-queue", DeletionQueueObjectIDs: []shared.ObjectID{objectID}},
	}
	if err := inventory.InitializeRuntimeState(contributions); err != nil {
		t.Fatal(err)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.DeletionQueueEntries != 1 {
		t.Fatalf("DeletionQueueEntries = %d, want 1", snapshot.Runtime.DeletionQueueEntries)
	}
	if result := applyInventoryEventForTest(t, inventory, "duplicate-enqueue", 1, OrchestrationDeletionQueueEntryChanged{ObjectID: objectID, Present: true}); result.Changed {
		t.Fatal("duplicate enqueue changed the set")
	}
	if result := applyInventoryEventForTest(t, inventory, "dequeue", 2, OrchestrationDeletionQueueEntryChanged{ObjectID: objectID, Present: false}); !result.Changed {
		t.Fatal("dequeue did not remove seeded identity")
	}
	if result := applyInventoryEventForTest(t, inventory, "absent-dequeue", 3, OrchestrationDeletionQueueEntryChanged{ObjectID: objectID, Present: false}); result.Changed {
		t.Fatal("absent dequeue changed the set")
	}
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.DeletionQueueEntries != 0 {
		t.Fatalf("DeletionQueueEntries after removal = %d, want 0", snapshot.Runtime.DeletionQueueEntries)
	}
}

func TestInitializeRuntimeStateRejectsInvalidDeletionQueueIdentities(t *testing.T) {
	objectID := mustMetricsUUID(t, "e23e4567-e89b-42d3-a456-426614174000")
	tests := []struct {
		name          string
		contributions []RuntimeContribution
	}{
		{name: "unknown object", contributions: []RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true}, {SourceID: "deletion-queue", DeletionQueueObjectIDs: []shared.ObjectID{objectID}}}},
		{name: "duplicate identity", contributions: []RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, NamespaceObjectIDs: []shared.ObjectID{objectID}}, {SourceID: "deletion-queue", DeletionQueueObjectIDs: []shared.ObjectID{objectID, objectID}}}},
		{name: "numeric contribution", contributions: []RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true}, {SourceID: "deletion-queue", Values: RuntimeValues{DeletionQueueEntries: 1}}}},
		{name: "wrong source", contributions: []RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, DeletionQueueObjectIDs: []shared.ObjectID{objectID}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inventory := NewInventory()
			if err := inventory.Initialize(nil); err != nil {
				t.Fatal(err)
			}
			if err := inventory.InitializeRuntimeState(test.contributions); !errors.Is(err, ErrRuntimeInitialStateInvalid) {
				t.Fatalf("InitializeRuntimeState error = %v", err)
			}
		})
	}
}

func TestOrchestrationDeletionQueueReducerRejectsUnknownObjectAndHandlesNoOps(t *testing.T) {
	objectID := mustMetricsUUID(t, "f23e4567-e89b-42d3-a456-426614174000")
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := inventory.Apply(EventEnvelope{ID: "unknown", BaseRevision: 0, TargetRevision: 1, Event: OrchestrationDeletionQueueEntryChanged{ObjectID: objectID, Present: true}}); !errors.Is(err, ErrInventoryEventConflict) {
		t.Fatalf("unknown Object enqueue error = %v", err)
	}
}

func TestInitializeRuntimeStateSeedsWritebackQueueOccurrencesAndReducesByEntryID(t *testing.T) {
	objectA := mustMetricsUUID(t, "a23e4567-e89b-42d3-a456-426614174000")
	objectB := mustMetricsUUID(t, "b23e4567-e89b-42d3-a456-426614174000")
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	contributions := []RuntimeContribution{
		{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true},
		{SourceID: "writeback-queue", WritebackQueueEntries: []WritebackQueueEntryIdentity{{QueueEntryID: 1, ObjectID: objectA}, {QueueEntryID: 2, ObjectID: objectA}}},
	}
	if err := inventory.InitializeRuntimeState(contributions); err != nil {
		t.Fatal(err)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.WritebackQueueEntries != 2 {
		t.Fatalf("WritebackQueueEntries = %d, want 2 duplicate ObjectID occurrences", snapshot.Runtime.WritebackQueueEntries)
	}
	if result := applyInventoryEventForTest(t, inventory, "duplicate-enqueue", 1, OrchestrationWritebackQueueEntryChanged{QueueEntryID: 1, ObjectID: objectA, Present: true}); result.Changed {
		t.Fatal("duplicate QueueEntryID add changed the retained set")
	}
	if result := applyInventoryEventForTest(t, inventory, "dequeue-first", 2, OrchestrationWritebackQueueEntryChanged{QueueEntryID: 1, ObjectID: objectA, Present: false}); !result.Changed {
		t.Fatal("dequeue did not remove the exact occurrence")
	}
	if result := applyInventoryEventForTest(t, inventory, "duplicate-dequeue", 3, OrchestrationWritebackQueueEntryChanged{QueueEntryID: 1, ObjectID: objectA, Present: false}); result.Changed {
		t.Fatal("absent QueueEntryID removal changed the retained set")
	}
	if _, err := inventory.Apply(EventEnvelope{ID: "entry-id-object-conflict", BaseRevision: 3, TargetRevision: 4, Event: OrchestrationWritebackQueueEntryChanged{QueueEntryID: 2, ObjectID: objectB, Present: false}}); !errors.Is(err, ErrInventoryEventConflict) {
		t.Fatalf("QueueEntryID/ObjectID mismatch error = %v", err)
	}
	if result := applyInventoryEventForTest(t, inventory, "retry-new-entry", 4, OrchestrationWritebackQueueEntryChanged{QueueEntryID: 3, ObjectID: objectA, Present: true}); !result.Changed {
		t.Fatal("retry with a new QueueEntryID was not added")
	}
	if result := applyInventoryEventForTest(t, inventory, "stale-object-entry", 5, OrchestrationWritebackQueueEntryChanged{QueueEntryID: 4, ObjectID: objectB, Present: true}); !result.Changed {
		t.Fatal("stale notification for an Object no longer in Namespace was rejected")
	}
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.WritebackQueueEntries != 3 {
		t.Fatalf("WritebackQueueEntries after dequeue/retry/stale add = %d, want 3", snapshot.Runtime.WritebackQueueEntries)
	}
}

func TestInitializeRuntimeStateRejectsInvalidWritebackQueueIdentities(t *testing.T) {
	objectID := mustMetricsUUID(t, "c23e4567-e89b-42d3-a456-426614174000")
	tests := []struct {
		name          string
		contributions []RuntimeContribution
	}{
		{name: "duplicate QueueEntryID", contributions: []RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true}, {SourceID: "writeback-queue", WritebackQueueEntries: []WritebackQueueEntryIdentity{{QueueEntryID: 7, ObjectID: objectID}, {QueueEntryID: 7, ObjectID: objectID}}}}},
		{name: "zero QueueEntryID", contributions: []RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true}, {SourceID: "writeback-queue", WritebackQueueEntries: []WritebackQueueEntryIdentity{{ObjectID: objectID}}}}},
		{name: "numeric contribution", contributions: []RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true}, {SourceID: "writeback-queue", Values: RuntimeValues{WritebackQueueEntries: 1}}}},
		{name: "wrong source", contributions: []RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, WritebackQueueEntries: []WritebackQueueEntryIdentity{{QueueEntryID: 1, ObjectID: objectID}}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inventory := NewInventory()
			if err := inventory.Initialize(nil); err != nil {
				t.Fatal(err)
			}
			if err := inventory.InitializeRuntimeState(test.contributions); !errors.Is(err, ErrRuntimeInitialStateInvalid) {
				t.Fatalf("InitializeRuntimeState error = %v", err)
			}
		})
	}
}

func TestInitializeRuntimeStateSeedsProtectedAndWarningIdentities(t *testing.T) {
	objectA := mustMetricsUUID(t, "b23e4567-e89b-42d3-a456-426614174000")
	objectB := mustMetricsUUID(t, "c23e4567-e89b-42d3-a456-426614174000")
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	contribution := RuntimeContribution{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true,
		NamespaceObjectIDs: []shared.ObjectID{objectA, objectB}, HeaderIndexObjectIDs: []shared.ObjectID{objectA, objectB},
		ProtectedObjectIDs:     []shared.ObjectID{objectB},
		InitializationWarnings: []InitializationWarningIdentity{{ObjectID: objectA, Reason: "invalid name"}, {ObjectID: objectB, Reason: "unreachable"}},
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{contribution}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.ProtectedObjectEntries != 1 || snapshot.Runtime.InitializationWarnings != 2 {
		t.Fatalf("seeded identity counts = protected %d warnings %d, want 1/2", snapshot.Runtime.ProtectedObjectEntries, snapshot.Runtime.InitializationWarnings)
	}
}

func TestInitializeRuntimeStateRejectsInvalidProtectionAndWarningIdentities(t *testing.T) {
	objectID := mustMetricsUUID(t, "d23e4567-e89b-42d3-a456-426614174000")
	tests := []struct {
		name         string
		contribution RuntimeContribution
	}{
		{name: "protected object outside namespace", contribution: RuntimeContribution{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, ProtectedObjectIDs: []shared.ObjectID{mustMetricsUUID(t, "e23e4567-e89b-42d3-a456-426614174000")}}},
		{name: "warning without header", contribution: RuntimeContribution{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, NamespaceObjectIDs: []shared.ObjectID{objectID}, InitializationWarnings: []InitializationWarningIdentity{{ObjectID: objectID, Reason: "invalid"}}}},
		{name: "numeric protected count", contribution: RuntimeContribution{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, Values: RuntimeValues{ProtectedObjectEntries: 1}}},
		{name: "duplicate warning identity", contribution: RuntimeContribution{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, NamespaceObjectIDs: []shared.ObjectID{objectID}, HeaderIndexObjectIDs: []shared.ObjectID{objectID}, InitializationWarnings: []InitializationWarningIdentity{{ObjectID: objectID, Reason: "same"}, {ObjectID: objectID, Reason: "same"}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inventory := NewInventory()
			if err := inventory.Initialize(nil); err != nil {
				t.Fatal(err)
			}
			if err := inventory.InitializeRuntimeState([]RuntimeContribution{test.contribution}); !errors.Is(err, ErrRuntimeInitialStateInvalid) {
				t.Fatalf("InitializeRuntimeState error = %v", err)
			}
		})
	}
}

func TestOrchestrationProtectedObjectReducerTracksMembership(t *testing.T) {
	objectID := validInventoryObjectID(t)
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, NamespaceObjectIDs: []shared.ObjectID{objectID}, HeaderIndexObjectIDs: []shared.ObjectID{objectID}}}); err != nil {
		t.Fatal(err)
	}
	if result := applyInventoryEventForTest(t, inventory, "protected-add", 1, OrchestrationProtectedObjectChanged{ObjectID: objectID, Present: true}); !result.Changed {
		t.Fatalf("add result = %+v", result)
	}
	if result := applyInventoryEventForTest(t, inventory, "protected-duplicate", 2, OrchestrationProtectedObjectChanged{ObjectID: objectID, Present: true}); result.Changed {
		t.Fatalf("duplicate add changed state: %+v", result)
	}
	if result := applyInventoryEventForTest(t, inventory, "protected-remove", 3, OrchestrationProtectedObjectChanged{ObjectID: objectID, Present: false}); !result.Changed {
		t.Fatalf("remove result = %+v", result)
	}
	if result := applyInventoryEventForTest(t, inventory, "protected-absent-remove", 4, OrchestrationProtectedObjectChanged{ObjectID: objectID, Present: false}); result.Changed {
		t.Fatalf("absent remove changed state: %+v", result)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.ProtectedObjectEntries != 0 {
		t.Fatalf("ProtectedObjectEntries = %d, want 0", snapshot.Runtime.ProtectedObjectEntries)
	}
	if _, err := inventory.Apply(EventEnvelope{ID: "protected-unknown", BaseRevision: 4, TargetRevision: 5, Event: OrchestrationProtectedObjectChanged{ObjectID: mustMetricsUUID(t, "923e4567-e89b-42d3-a456-426614174000"), Present: true}}); !errors.Is(err, ErrInventoryEventConflict) {
		t.Fatalf("unknown protected Object error = %v", err)
	}
}

func TestOrchestrationInitializationWarningReducerTracksObjectReasonIdentity(t *testing.T) {
	objectID := validInventoryObjectID(t)
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, NamespaceObjectIDs: []shared.ObjectID{objectID}, HeaderIndexObjectIDs: []shared.ObjectID{objectID}}}); err != nil {
		t.Fatal(err)
	}
	first := OrchestrationInitializationWarningChanged{ObjectID: objectID, Reason: "invalid name", Present: true}
	second := OrchestrationInitializationWarningChanged{ObjectID: objectID, Reason: "unreachable", Present: true}
	applyInventoryEventForTest(t, inventory, "warning-add-one", 1, first)
	applyInventoryEventForTest(t, inventory, "warning-add-two", 2, second)
	if result := applyInventoryEventForTest(t, inventory, "warning-duplicate", 3, first); result.Changed {
		t.Fatalf("duplicate warning changed state: %+v", result)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.InitializationWarnings != 2 {
		t.Fatalf("InitializationWarnings = %d, want 2 distinct reasons", snapshot.Runtime.InitializationWarnings)
	}
	applyInventoryEventForTest(t, inventory, "warning-resolve-one", 4, OrchestrationInitializationWarningChanged{ObjectID: objectID, Reason: "invalid name", Present: false})
	applyInventoryEventForTest(t, inventory, "warning-resolve-absent", 5, OrchestrationInitializationWarningChanged{ObjectID: objectID, Reason: "invalid name", Present: false})
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.InitializationWarnings != 1 {
		t.Fatalf("InitializationWarnings after one resolution = %d, want 1", snapshot.Runtime.InitializationWarnings)
	}
	if _, err := inventory.Apply(EventEnvelope{ID: "warning-unknown", BaseRevision: 5, TargetRevision: 6, Event: OrchestrationInitializationWarningChanged{ObjectID: mustMetricsUUID(t, "a23e4567-e89b-42d3-a456-426614174000"), Reason: "unknown", Present: true}}); !errors.Is(err, ErrInventoryEventConflict) {
		t.Fatalf("unknown warning Object error = %v", err)
	}
}

func TestOrchestrationSymlinkTargetReducerTracksIdentityAndRetainedLength(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	initializeRuntimeStateForTest(t, inventory)
	objectID := validInventoryObjectID(t)
	applyInventoryEventForTest(t, inventory, "symlink-object-add", 1, OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: true})
	applyInventoryEventForTest(t, inventory, "symlink-header-add", 2, OrchestrationHeaderMembershipChanged{ObjectID: objectID, Present: true})
	applyInventoryEventForTest(t, inventory, "symlink-add", 3, OrchestrationSymlinkTargetChanged{ObjectID: objectID, TargetBytes: 12, Present: true})
	applyInventoryEventForTest(t, inventory, "symlink-duplicate", 4, OrchestrationSymlinkTargetChanged{ObjectID: objectID, TargetBytes: 12, Present: true})
	if got, _ := inventory.GetRuntimeAggregate(); got.SymlinkTargetBytes != 12 {
		t.Fatalf("after duplicate add: %d", got.SymlinkTargetBytes)
	}
	applyInventoryEventForTest(t, inventory, "symlink-replace", 5, OrchestrationSymlinkTargetChanged{ObjectID: objectID, TargetBytes: 27, Present: true})
	if got, _ := inventory.GetRuntimeAggregate(); got.SymlinkTargetBytes != 27 {
		t.Fatalf("after target replacement: %d", got.SymlinkTargetBytes)
	}
	applyInventoryEventForTest(t, inventory, "symlink-remove", 6, OrchestrationSymlinkTargetChanged{ObjectID: objectID, Present: false})
	applyInventoryEventForTest(t, inventory, "symlink-absent-remove", 7, OrchestrationSymlinkTargetChanged{ObjectID: objectID, Present: false})
	if got, _ := inventory.GetRuntimeAggregate(); got.SymlinkTargetBytes != 0 {
		t.Fatalf("after removal: %d", got.SymlinkTargetBytes)
	}
}

func TestInitializeRuntimeStateRejectsSymlinkTargetOutsideNamespaceIdentity(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID := validInventoryObjectID(t)
	err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, SymlinkTargets: []SymlinkTargetIdentity{{ObjectID: objectID, TargetBytes: 9}}}})
	if !errors.Is(err, ErrRuntimeInitialStateInvalid) {
		t.Fatalf("InitializeRuntimeState error = %v", err)
	}
}

func TestInitializeRuntimeStateSeedsSymlinkTargetIdentityLengths(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID := validInventoryObjectID(t)
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", NamespaceIdentitySnapshotComplete: true, NamespaceObjectIDs: []shared.ObjectID{objectID}, HeaderIndexObjectIDs: []shared.ObjectID{objectID}, SymlinkTargets: []SymlinkTargetIdentity{{ObjectID: objectID, TargetBytes: 19}}}}); err != nil {
		t.Fatal(err)
	}
	got, err := inventory.GetRuntimeAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if got.SymlinkTargetBytes != 19 {
		t.Fatalf("bootstrap SymlinkTargetBytes = %d, want 19", got.SymlinkTargetBytes)
	}
	applyInventoryEventForTest(t, inventory, "seeded-symlink-remove", 1, OrchestrationSymlinkTargetChanged{ObjectID: objectID, Present: false})
	got, _ = inventory.GetRuntimeAggregate()
	if got.SymlinkTargetBytes != 0 {
		t.Fatalf("seeded target removal left %d bytes", got.SymlinkTargetBytes)
	}
}

func TestRuntimeContributionRejectsInvalidCleanupDetailsWithoutMutation(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	initializeRuntimeStateForTest(t, inventory)
	event := OrchestrationCleanupCandidateFileChanged{FileKey: mirrorFile(validInventoryObjectID(t), 1, 1, 1), DriveIndex: -1, Method: CleanupMethodDeleteOldVersion, SizeBytes: 1, Present: true, Revision: 1}
	_, err := inventory.Apply(EventEnvelope{ID: "invalid-cleanup", TargetRevision: 1, Event: event})
	if err == nil {
		t.Fatal("expected invalid candidate identity to fail")
	}
	metrics, snapshotErr := inventory.GetSnapshot()
	if snapshotErr != nil {
		t.Fatal(snapshotErr)
	}
	if metrics.Inventory.Revision != 0 || metrics.Runtime.CleanupCandidateCount != 0 || len(metrics.CleanupCandidates) != 0 {
		t.Fatalf("invalid event mutated reducer state: %+v", metrics)
	}
}

func TestOperationReducerMaintainsLifetimeAndRecentWindow(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	events := []OperationCompleted{
		{Name: OperationRead, Duration: 5 * time.Millisecond, Success: true},
		{Name: OperationRead, Duration: 7 * time.Millisecond, Success: false, ErrorType: "io"},
	}
	for index, event := range events {
		if _, err := inventory.Apply(EventEnvelope{
			ID: fmt.Sprintf("operation-%d", index+1), BaseRevision: uint64(index), TargetRevision: uint64(index + 1), Event: event,
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	got := snapshot.Operations[OperationRead]
	if got.SuccessCount != 1 || got.FailureCount != 1 || got.TotalDuration != 12*time.Millisecond {
		t.Fatalf("lifetime operation metrics = %+v", got)
	}
	if got.Recent.ProcessedCount != 2 || got.Recent.SuccessCount != 1 || got.Recent.FailureCount != 1 ||
		got.Recent.TotalDuration != 12*time.Millisecond || got.Recent.ErrorTypes["io"] != 1 {
		t.Fatalf("recent operation metrics = %+v", got.Recent)
	}
}

func TestOperationReducerEvictsOldestSampleAndRecomputesRecentMaximum(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	for index := 0; index < recentMetricsLimit; index++ {
		duration := time.Millisecond
		if index == 0 {
			duration = time.Second
		}
		if _, err := inventory.Apply(EventEnvelope{
			ID: fmt.Sprintf("operation-%d", index+1), BaseRevision: uint64(index), TargetRevision: uint64(index + 1),
			Event: OperationCompleted{Name: OperationRead, Duration: duration, Success: true},
		}); err != nil {
			t.Fatalf("apply operation %d: %v", index, err)
		}
	}
	if _, err := inventory.Apply(EventEnvelope{
		ID: "operation-overflow", BaseRevision: recentMetricsLimit, TargetRevision: recentMetricsLimit + 1,
		Event: OperationCompleted{Name: OperationRead, Duration: 5 * time.Millisecond, Success: true},
	}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	got := snapshot.Operations[OperationRead]
	if got.SuccessCount != recentMetricsLimit+1 || got.Recent.ProcessedCount != recentMetricsLimit {
		t.Fatalf("lifetime/recent counts = %d/%d", got.SuccessCount, got.Recent.ProcessedCount)
	}
	if got.Recent.MaxDuration != 5*time.Millisecond {
		t.Fatalf("recent max duration = %s, want 5ms after evicting previous max", got.Recent.MaxDuration)
	}
}

func TestReadErrorReducerTracksPerObjectAndRecentWindowEviction(t *testing.T) {
	first := mustMetricsUUID(t, "123e4567-e89b-42d3-a456-426614174000")
	second := mustMetricsUUID(t, "223e4567-e89b-42d3-a456-426614174001")
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	for index := 0; index < recentMetricsLimit+1; index++ {
		objectID := second
		if index == 0 {
			objectID = first
		}
		if _, err := inventory.Apply(EventEnvelope{
			ID: fmt.Sprintf("read-error-%d", index+1), BaseRevision: uint64(index), TargetRevision: uint64(index + 1),
			Event: ReadErrorObserved{ObjectID: objectID, ErrorType: "io"},
		}); err != nil {
			t.Fatalf("apply read error %d: %v", index, err)
		}
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	got := snapshot.ReadErrors
	if got.OccurrenceCount != recentMetricsLimit+1 || got.UniqueObjectCount != 2 || len(got.ByObject) != 2 {
		t.Fatalf("lifetime read-error metrics = %+v", got)
	}
	if got.Recent.OccurrenceCount != recentMetricsLimit || got.Recent.UniqueObjectCount != 1 || got.Recent.ErrorTypes["io"] != recentMetricsLimit {
		t.Fatalf("recent read-error metrics = %+v", got.Recent)
	}
}

func TestInventoryInitializeRuntimeStateRetainsGroupedCleanupDetailsAtInventoryRevision(t *testing.T) {
	objectID := validInventoryObjectID(t)
	first := mirrorFile(objectID, 3, 1, 1)
	second := mirrorFile(objectID, 3, 1, 2)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{first, second}); err != nil {
		t.Fatal(err)
	}
	if _, err := inventory.Apply(EventEnvelope{ID: "initial-missing", TargetRevision: 1, Event: PhysicalFileMissingConfirmed{FileKey: first}}); err != nil {
		t.Fatal(err)
	}
	parentID := validInventoryObjectID(t)
	contributions := []RuntimeContribution{
		{SourceID: "namespace", Values: RuntimeValues{}, NamespaceObjectIDs: []shared.ObjectID{objectID, validInventoryObjectID(t), validInventoryObjectID(t)}, HeaderIndexObjectIDs: []shared.ObjectID{validInventoryObjectID(t), validInventoryObjectID(t), validInventoryObjectID(t)}, DirectoryEntries: []DirectoryEntryIdentity{{ParentID: parentID, Name: "a", ObjectID: validInventoryObjectID(t), ObjectKind: shared.ObjectKind(1)}, {ParentID: parentID, Name: "b", ObjectID: validInventoryObjectID(t), ObjectKind: shared.ObjectKind(1)}}, NamespaceIdentitySnapshotComplete: true},
		{SourceID: "cleanup-candidates", CleanupCandidateFiles: []CleanupCandidateFileIdentity{
			{FileKey: mirrorFile(objectID, 1, 1, 1), DriveIndex: 0, Method: CleanupMethodDeleteOldVersion, SizeBytes: 2048},
			{FileKey: mirrorFile(objectID, 2, 1, 1), DriveIndex: 0, Method: CleanupMethodDeleteOldVersion, SizeBytes: 2048},
			{FileKey: mirrorFile(objectID, 3, 1, 1), DriveIndex: 0, Method: CleanupMethodDeleteOldVersion, SizeBytes: 2048},
			{FileKey: mirrorFile(objectID, 4, 1, 1), DriveIndex: 0, Method: CleanupMethodDeleteOldVersion, SizeBytes: 2048},
			{FileKey: mirrorFile(objectID, 5, 1, 1), DriveIndex: 0, Method: CleanupMethodPreserveAbnormal, SizeBytes: 2048},
			{FileKey: mirrorFile(objectID, 6, 1, 1), DriveIndex: 0, Method: CleanupMethodPreserveAbnormal, SizeBytes: 2048},
		}},
	}
	if err := inventory.InitializeRuntimeState(contributions); err != nil {
		t.Fatal(err)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Inventory.Revision != 1 || snapshot.Runtime.NamespaceObjectCount != 3 || snapshot.Runtime.RecoverableMissingFiles != 1 {
		t.Fatalf("unified initial aggregate = inventory:%+v runtime:%+v", snapshot.Inventory, snapshot.Runtime)
	}
	if snapshot.Runtime.CleanupCandidateCount != 6 || len(snapshot.CleanupCandidates) != 2 || snapshot.CleanupCandidates[0].FileCount+snapshot.CleanupCandidates[1].FileCount != 6 {
		t.Fatalf("initial grouped cleanup details = %+v, runtime=%+v", snapshot.CleanupCandidates, snapshot.Runtime)
	}
	if err := inventory.InitializeRuntimeState(contributions); !errors.Is(err, ErrRuntimeInitialStateAlreadyBuilt) {
		t.Fatalf("second runtime initialization error = %v", err)
	}
}

// MetricsEventContractTest: orchestration-object-membership-changed
// MetricsEventContractTest: orchestration-header-membership-changed
func TestOrchestrationMembershipFactsAreIdentityBasedAndIdempotent(t *testing.T) {
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	headerID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{{
		SourceID:                          "namespace",
		Values:                            RuntimeValues{},
		NamespaceObjectIDs:                []shared.ObjectID{objectID},
		HeaderIndexObjectIDs:              []shared.ObjectID{headerID},
		NamespaceIdentitySnapshotComplete: true,
	}}); err != nil {
		t.Fatal(err)
	}

	result := applyInventoryEventForTest(t, inventory, "object-duplicate-add", 1, OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: true})
	if result.Changed {
		t.Fatal("duplicate Object membership changed the aggregate")
	}
	result = applyInventoryEventForTest(t, inventory, "header-duplicate-add", 2, OrchestrationHeaderMembershipChanged{ObjectID: headerID, Present: true})
	if result.Changed {
		t.Fatal("duplicate Header membership changed the aggregate")
	}
	result = applyInventoryEventForTest(t, inventory, "object-remove", 3, OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: false})
	if !result.Changed {
		t.Fatal("Object removal was not applied")
	}
	result = applyInventoryEventForTest(t, inventory, "object-duplicate-remove", 4, OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: false})
	if result.Changed {
		t.Fatal("duplicate Object removal changed the aggregate")
	}
	result = applyInventoryEventForTest(t, inventory, "header-remove", 5, OrchestrationHeaderMembershipChanged{ObjectID: headerID, Present: false})
	if !result.Changed {
		t.Fatal("Header removal was not applied")
	}
	result = applyInventoryEventForTest(t, inventory, "header-duplicate-remove", 6, OrchestrationHeaderMembershipChanged{ObjectID: headerID, Present: false})
	if result.Changed {
		t.Fatal("duplicate Header removal changed the aggregate")
	}

	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.NamespaceObjectCount != 0 || snapshot.Runtime.HeaderIndexEntries != 0 {
		t.Fatalf("membership aggregates after removal = namespace:%d header:%d", snapshot.Runtime.NamespaceObjectCount, snapshot.Runtime.HeaderIndexEntries)
	}
}

func TestOrchestrationMembershipFactsKeepObjectAndHeaderIndexesIndependent(t *testing.T) {
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState(nil); err != nil {
		t.Fatal(err)
	}
	applyInventoryEventForTest(t, inventory, "object-add", 1, OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: true})
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.NamespaceObjectCount != 1 || snapshot.Runtime.HeaderIndexEntries != 0 {
		t.Fatalf("Object membership leaked into Header index: %+v", snapshot.Runtime)
	}
	applyInventoryEventForTest(t, inventory, "header-add", 2, OrchestrationHeaderMembershipChanged{ObjectID: objectID, Present: true})
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.NamespaceObjectCount != 1 || snapshot.Runtime.HeaderIndexEntries != 1 {
		t.Fatalf("independent membership aggregates = %+v", snapshot.Runtime)
	}
}

func TestInventoryInitializeRuntimeStateRejectsIncompleteNamespaceIdentitySnapshot(t *testing.T) {
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	err = inventory.InitializeRuntimeState([]RuntimeContribution{{
		SourceID:                          "namespace",
		Values:                            RuntimeValues{NamespaceObjectCount: 2, HeaderIndexEntries: 1},
		NamespaceObjectIDs:                []shared.ObjectID{objectID},
		HeaderIndexObjectIDs:              []shared.ObjectID{objectID},
		NamespaceIdentitySnapshotComplete: true,
	}})
	if !errors.Is(err, ErrRuntimeInitialStateInvalid) {
		t.Fatalf("InitializeRuntimeState error = %v", err)
	}
	if inventory.runtimeInitialized || len(inventory.orchestrationObjectIDs) != 0 || len(inventory.orchestrationHeaderIDs) != 0 {
		t.Fatal("rejected identity snapshot partially mutated reducer bootstrap state")
	}
}

func TestInventoryInitializeRuntimeStateRequiresCompleteNamespaceIdentitySnapshot(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", Values: RuntimeValues{}}})
	if !errors.Is(err, ErrRuntimeInitialStateInvalid) {
		t.Fatalf("InitializeRuntimeState error = %v", err)
	}
	if inventory.runtimeInitialized || len(inventory.directoryEntriesByParent) != 0 {
		t.Fatal("incomplete Namespace snapshot partially initialized reducer")
	}
}

func TestInventoryInitializeRuntimeStateRejectsCleanupDetailsWithoutMatchingSource(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", Values: RuntimeValues{CleanupCandidateCount: 1}}})
	if !errors.Is(err, ErrRuntimeInitialStateInvalid) {
		t.Fatalf("InitializeRuntimeState error = %v", err)
	}
}

// MetricsEventContractTest: domain-operation-completed
// MetricsEventContractTest: io-read-error-file-observed
// MetricsEventContractTest: distribution-chunk-operation-completed
// MetricsEventContractTest: distribution-integrity-error-observed
// MetricsEventContractTest: distribution-recovery-completed
func TestInventoryReducesAllDiagnosticDomainEvents(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}

	applyInventoryEventForTest(t, inventory, "domain-op-1", 1, DomainOperationCompleted{Domain: DomainIO, Name: "Read", DriveID: "drive-a", Duration: 5 * time.Millisecond, Success: true, ReadErrorCount: 2})
	applyInventoryEventForTest(t, inventory, "domain-op-2", 2, DomainOperationCompleted{Domain: DomainIO, Name: "Read", DriveID: "drive-b", Duration: 7 * time.Millisecond, Success: false, ErrorType: "io_error", ReadErrorCount: 3})

	validObjectID, idErr := shared.NewObjectID()
	if idErr != nil {
		t.Fatal(idErr)
	}
	key := mirrorFile(validObjectID, 3, 1, 1)
	for revision := uint64(3); revision <= 4; revision++ {
		applyInventoryEventForTest(t, inventory, fmt.Sprintf("io-read-error-%d", revision), revision, IOReadErrorFileObserved{Operation: "Read", DriveID: "drive-a", FileKey: key, OccurrenceCount: func() uint64 {
			if revision == 4 {
				return 2
			}
			return 1
		}()})
	}
	applyInventoryEventForTest(t, inventory, "io-read-error-drive-b", 5, IOReadErrorFileObserved{Operation: "Read", DriveID: "drive-b", FileKey: key, OccurrenceCount: 1})
	applyInventoryEventForTest(t, inventory, "chunk-read", 6, DistributionChunkOperationCompleted{Operation: DistributionChunkRead, Success: true})
	applyInventoryEventForTest(t, inventory, "chunk-read-fail", 7, DistributionChunkOperationCompleted{Operation: DistributionChunkRead, Success: false})
	applyInventoryEventForTest(t, inventory, "chunk-write", 8, DistributionChunkOperationCompleted{Operation: DistributionChunkWrite, Success: true})
	applyInventoryEventForTest(t, inventory, "integrity-1", 9, DistributionIntegrityErrorObserved{})
	applyInventoryEventForTest(t, inventory, "integrity-2", 10, DistributionIntegrityErrorObserved{})
	applyInventoryEventForTest(t, inventory, "recovery-ok", 11, DistributionRecoveryCompleted{Success: true})
	applyInventoryEventForTest(t, inventory, "recovery-fail", 12, DistributionRecoveryCompleted{Success: false})

	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	ioRead := snapshot.DomainOperations[DomainIO][domainOperationMapKey("drive-a", "Read")]
	if ioRead.SuccessCount != 1 || ioRead.FailureCount != 0 || ioRead.Recent.ProcessedCount != 1 || ioRead.DriveID != "drive-a" {
		t.Fatalf("drive-a IO metrics: %+v", ioRead)
	}
	ioReadB := snapshot.DomainOperations[DomainIO][domainOperationMapKey("drive-b", "Read")]
	if ioReadB.FailureCount != 1 {
		t.Fatalf("drive-b IO metrics: %+v", ioReadB)
	}
	ioAggregate := snapshot.DomainOperations[DomainIO]["Read"]
	if ioAggregate.DriveID != "" || ioAggregate.SuccessCount != 1 || ioAggregate.FailureCount != 1 || ioAggregate.ReadErrorCount != 5 || ioAggregate.TotalDuration != 12*time.Millisecond || ioAggregate.Recent.ProcessedCount != 2 || ioAggregate.Recent.ReadErrorCount != 5 || ioAggregate.UniqueReadErrorFileCount != 2 {
		t.Fatalf("cross-drive IO aggregate: %+v", ioAggregate)
	}
	if snapshot.IOReadErrors.UniqueFileCount != 2 || snapshot.IOReadErrors.ByOperation["Read"] != 4 || snapshot.IOReadErrors.UniqueByOperation["Read"] != 2 || snapshot.IOReadErrors.UniqueByDriveOperation["drive-a\x00Read"] != 1 || snapshot.IOReadErrors.UniqueByDriveOperation["drive-b\x00Read"] != 1 {
		t.Fatalf("IO read errors: %+v", snapshot.IOReadErrors)
	}
	chunk := snapshot.DistributionChunks[DistributionChunkRead]
	if chunk.SuccessCount != 1 || chunk.FailureCount != 1 || chunk.RecentProcessedCount != 2 || chunk.RecentSuccessCount != 1 || chunk.RecentFailureCount != 1 {
		t.Fatalf("Distribution chunk metrics: %+v", chunk)
	}
	chunkWrite := snapshot.DistributionChunks[DistributionChunkWrite]
	if chunkWrite.SuccessCount != 1 || chunkWrite.FailureCount != 0 || chunkWrite.RecentProcessedCount != 1 || chunkWrite.RecentSuccessCount != 1 || chunkWrite.RecentFailureCount != 0 {
		t.Fatalf("Distribution chunk metrics: %+v", chunkWrite)
	}
	if snapshot.DistributionIntegrityErrors != 2 || snapshot.DistributionRecoveries != 1 || snapshot.DistributionRecoveryFailures != 1 {
		t.Fatalf("Distribution diagnostic totals: %+v", snapshot)
	}
}

func TestDomainOperationRejectsInvalidDriveIdentityAndOperation(t *testing.T) {
	invalid := DomainOperationCompleted{Domain: DomainIO, Name: "Read", Success: true}
	if err := invalid.Validate(); err == nil {
		t.Fatal("IO operation without drive identity was accepted")
	}
	invalid = DomainOperationCompleted{Domain: DomainDistribution, Name: "NotAnOperation", Success: true}
	if err := invalid.Validate(); err == nil {
		t.Fatal("unknown Distribution operation was accepted")
	}
}

// MetricsEventContractTest: distribution-orphan-changed
func TestDistributionOrphanEventsRetainDetailsAndDriveCounts(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID, err := shared.ParseObjectID("12345678-9abc-4def-8abc-1234567890ab")
	if err != nil {
		t.Fatal(err)
	}
	first := mirrorFile(objectID, 4, 2, 1)
	second := mirrorFile(objectID, 5, 3, 2)
	applyInventoryEventForTest(t, inventory, "orphan-add-first", 1, DistributionOrphanChanged{FileKey: first, DriveIndex: 2, Present: true})
	applyInventoryEventForTest(t, inventory, "orphan-add-second", 2, DistributionOrphanChanged{FileKey: second, DriveIndex: 1, Present: true})
	// Repeated add/remove notifications must not drift the retained counters.
	duplicateAdd := applyInventoryEventForTest(t, inventory, "orphan-add-duplicate", 3, DistributionOrphanChanged{FileKey: first, DriveIndex: 2, Present: true})
	if duplicateAdd.Changed {
		t.Fatal("duplicate orphan add changed retained state")
	}
	metricsSnapshot, err := inventory.GetDistributionMetrics()
	if err != nil {
		t.Fatal(err)
	}
	if metricsSnapshot.Cache.OrphanChunkEntries != 2 || metricsSnapshot.Stripes.OrphanChunkCount != 2 || len(metricsSnapshot.OrphanChunksByDrive) != 2 || metricsSnapshot.OrphanChunksByDrive[0] != (DistributionDriveOrphanMetrics{DriveIndex: 1, OrphanChunkCount: 1}) || metricsSnapshot.OrphanChunksByDrive[1] != (DistributionDriveOrphanMetrics{DriveIndex: 2, OrphanChunkCount: 1}) {
		t.Fatalf("orphan drive counts = %+v", metricsSnapshot.OrphanChunksByDrive)
	}
	details, err := inventory.GetDistributionOrphans()
	if err != nil {
		t.Fatal(err)
	}
	if len(details) != 2 || details[0].Key != second || details[1].Key != first {
		t.Fatalf("orphan details = %+v", details)
	}
	applyInventoryEventForTest(t, inventory, "orphan-remove-first", 4, DistributionOrphanChanged{FileKey: first, DriveIndex: 2, Present: false})
	duplicateRemove := applyInventoryEventForTest(t, inventory, "orphan-remove-duplicate", 5, DistributionOrphanChanged{FileKey: first, DriveIndex: 2, Present: false})
	if duplicateRemove.Changed {
		t.Fatal("duplicate orphan removal changed retained state")
	}
	details, err = inventory.GetDistributionOrphans()
	if err != nil {
		t.Fatal(err)
	}
	if len(details) != 1 || details[0].Key != second {
		t.Fatalf("orphan details after removal = %+v", details)
	}
	metricsSnapshot, err = inventory.GetDistributionMetrics()
	if err != nil {
		t.Fatal(err)
	}
	if metricsSnapshot.Cache.OrphanChunkEntries != 1 || metricsSnapshot.Stripes.OrphanChunkCount != 1 {
		t.Fatalf("orphan aggregate after removal = cache:%d stripes:%d", metricsSnapshot.Cache.OrphanChunkEntries, metricsSnapshot.Stripes.OrphanChunkCount)
	}
}

// MetricsEventContractTest: distribution-chunk-cache-residency-changed
func TestDistributionChunkCacheResidencyEventsApplyByteDeltas(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID, err := shared.ParseObjectID("12345678-9abc-4def-8abc-1234567890ab")
	if err != nil {
		t.Fatal(err)
	}
	event := DistributionChunkCacheResidencyChanged{ObjectID: objectID, StripeID: 3, Version: 2, ChunkIndex: 1, Source: DistributionChunkCacheVersion, ByteLength: 10, Present: true}
	applyInventoryEventForTest(t, inventory, "cache-add", 1, event)
	aggregate, err := inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.Cache.CachedChunkCount != 1 || aggregate.Cache.CachedChunkBytes != 10 {
		t.Fatalf("cache aggregate after add = %+v", aggregate.Cache)
	}
	event.ByteLength = 15
	applyInventoryEventForTest(t, inventory, "cache-resize", 2, event)
	aggregate, err = inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.Cache.CachedChunkCount != 1 || aggregate.Cache.CachedChunkBytes != 15 {
		t.Fatalf("cache aggregate after resize = %+v", aggregate.Cache)
	}
	event.Present = false
	applyInventoryEventForTest(t, inventory, "cache-remove", 3, event)
	aggregate, err = inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.Cache.CachedChunkCount != 0 || aggregate.Cache.CachedChunkBytes != 0 {
		t.Fatalf("cache aggregate after removal = %+v", aggregate.Cache)
	}
}

// MetricsEventContractTest: distribution-version-membership-changed
func TestDistributionVersionMembershipEventsUpdateCacheCount(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID, err := shared.ParseObjectID("12345678-9abc-4def-8abc-1234567890ab")
	if err != nil {
		t.Fatal(err)
	}
	event := DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: 7, Version: 2, Present: true}
	applyInventoryEventForTest(t, inventory, "version-add", 1, event)
	duplicate := applyInventoryEventForTest(t, inventory, "version-add-duplicate", 2, event)
	if duplicate.Changed {
		t.Fatal("duplicate Version add changed retained state")
	}
	aggregate, err := inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.Cache.VersionIndexEntries != 1 {
		t.Fatalf("Version index count after add = %d", aggregate.Cache.VersionIndexEntries)
	}
	event.Present = false
	applyInventoryEventForTest(t, inventory, "version-remove", 3, event)
	aggregate, err = inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.Cache.VersionIndexEntries != 0 {
		t.Fatalf("Version index count after removal = %d", aggregate.Cache.VersionIndexEntries)
	}
}

// MetricsEventContractTest: distribution-object-index-changed
// MetricsEventContractTest: distribution-current-stripe-changed
func TestDistributionObjectAndStripeIndexEventsUpdateCacheCounts(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID, err := shared.ParseObjectID("12345678-9abc-4def-8abc-1234567890ab")
	if err != nil {
		t.Fatal(err)
	}
	applyInventoryEventForTest(t, inventory, "object-index-add", 1, DistributionObjectIndexChanged{ObjectID: objectID, Present: true})
	applyInventoryEventForTest(t, inventory, "stripe-index-add-a", 2, DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: 3, Present: true})
	applyInventoryEventForTest(t, inventory, "stripe-index-add-b", 3, DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: 4, Present: true})
	aggregate, err := inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.Cache.ObjectIndexEntries != 1 || aggregate.Cache.StripeIndexEntries != 2 {
		t.Fatalf("cache index counts after additions = %+v", aggregate.Cache)
	}
	applyInventoryEventForTest(t, inventory, "stripe-index-remove-a", 4, DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: 3, Present: false})
	applyInventoryEventForTest(t, inventory, "stripe-index-remove-b", 5, DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: 4, Present: false})
	applyInventoryEventForTest(t, inventory, "object-index-remove", 6, DistributionObjectIndexChanged{ObjectID: objectID, Present: false})
	aggregate, err = inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.Cache.ObjectIndexEntries != 0 || aggregate.Cache.StripeIndexEntries != 0 {
		t.Fatalf("cache index counts after removals = %+v", aggregate.Cache)
	}
}

func TestDistributionObjectAndStripeCountsUseUnionOfAllSources(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID, err := shared.ParseObjectID("12345678-9abc-4def-8abc-1234567890ab")
	if err != nil {
		t.Fatal(err)
	}
	fileKey := storage.FileKey{ObjectID: objectID, StripeID: 5, StripeVersion: 2}
	applyInventoryEventForTest(t, inventory, "union-current-object-add", 1, DistributionObjectIndexChanged{ObjectID: objectID, Present: true})
	applyInventoryEventForTest(t, inventory, "union-current-stripe-add", 2, DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: 5, Present: true})
	applyInventoryEventForTest(t, inventory, "union-version-add", 3, DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: 5, Version: 2, Present: true})
	applyInventoryEventForTest(t, inventory, "union-orphan-add", 4, DistributionOrphanChanged{FileKey: fileKey, DriveIndex: 1, Present: true})
	assertUnion := func(wantObjects, wantStripes uint64) {
		t.Helper()
		aggregate, err := inventory.GetDistributionAggregate()
		if err != nil {
			t.Fatal(err)
		}
		if aggregate.Stripes.ObjectCount != wantObjects || aggregate.Stripes.StripeCount != wantStripes {
			t.Fatalf("Object/Stripe union = %d/%d, want %d/%d", aggregate.Stripes.ObjectCount, aggregate.Stripes.StripeCount, wantObjects, wantStripes)
		}
	}
	assertUnion(1, 1)
	applyInventoryEventForTest(t, inventory, "union-current-object-remove", 5, DistributionObjectIndexChanged{ObjectID: objectID, Present: false})
	applyInventoryEventForTest(t, inventory, "union-current-stripe-remove", 6, DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: 5, Present: false})
	assertUnion(1, 1)
	applyInventoryEventForTest(t, inventory, "union-version-remove", 7, DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: 5, Version: 2, Present: false})
	assertUnion(1, 1)
	applyInventoryEventForTest(t, inventory, "union-orphan-remove", 8, DistributionOrphanChanged{FileKey: fileKey, DriveIndex: 1, Present: false})
	assertUnion(0, 0)
}

func TestDistributionOrphanEventRetainsMalformedFileKey(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	malformed := storage.FileKey{ObjectID: inventoryObjectID(1), StripeID: 9, StripeVersion: 4}
	applyInventoryEventForTest(t, inventory, "malformed-orphan", 1, DistributionOrphanChanged{FileKey: malformed, DriveIndex: 0, Present: true})
	details, err := inventory.GetDistributionOrphans()
	if err != nil {
		t.Fatal(err)
	}
	if len(details) != 1 || details[0].Key != malformed {
		t.Fatalf("malformed orphan was not retained: %+v", details)
	}
}

// MetricsEventContractTest: distribution-version-state-changed
// MetricsEventContractTest: distribution-version-chunk-changed
// MetricsEventContractTest: distribution-version-missing-changed
// MetricsEventContractTest: distribution-version-classification-changed
// MetricsEventContractTest: distribution-stripe-state-changed
func TestDistributionVersionAndStripeFactsUpdateSummaryByDelta(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	base := DistributionVersionStateChanged{ObjectID: objectID, StripeID: 5, Version: 2, LayoutType: "M", NumChunks: 3, ExpectedChunkCount: 3, Recoverable: true, Present: true}
	applyInventoryEventForTest(t, inventory, "version-state", 1, base)
	fileKey := storage.FileKey{ObjectID: objectID, StripeID: 5, StripeVersion: 2, LayoutID: storage.LayoutID{Type: storage.LayoutType('M'), DriveCount: 3, Role: storage.ChunkRoleData, Index: 1}}
	applyInventoryEventForTest(t, inventory, "chunk-a", 2, DistributionVersionChunkChanged{ObjectID: objectID, StripeID: 5, Version: 2, ChunkIndex: 0, FileKey: fileKey, Present: true, SizeBytes: 128})
	fileKey.LayoutID.Index = 2
	applyInventoryEventForTest(t, inventory, "chunk-b", 3, DistributionVersionChunkChanged{ObjectID: objectID, StripeID: 5, Version: 2, ChunkIndex: 1, FileKey: fileKey, Present: true, SizeBytes: 128})
	applyInventoryEventForTest(t, inventory, "missing-b", 4, DistributionVersionMissingChanged{ObjectID: objectID, StripeID: 5, Version: 2, ChunkIndex: 1, Missing: true})
	applyInventoryEventForTest(t, inventory, "version-classification", 5, DistributionVersionClassificationChanged{ObjectID: objectID, StripeID: 5, Version: 2, Invalid: true, Recoverable: false})
	applyInventoryEventForTest(t, inventory, "stripe-classification", 6, DistributionStripeStateChanged{ObjectID: objectID, StripeID: 5, Version: 2, Present: true, Corrupted: true})
	aggregate, err := inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	want := DistributionStripeAggregate{UnrecoverableStripeCount: 1, CorruptedStripeCount: 1, UnrecoverableVersionCount: 1, IncompleteVersionCount: 1, MissingChunkCount: 2}
	if aggregate.Stripes != want {
		t.Fatalf("delta summary mismatch: got %+v want %+v", aggregate.Stripes, want)
	}
	// Version classification is a separate source fact. The reducer must
	// recompute the selected Stripe contribution without another Stripe event.
	applyInventoryEventForTest(t, inventory, "version-recovered", 7, DistributionVersionClassificationChanged{ObjectID: objectID, StripeID: 5, Version: 2, Invalid: false, Recoverable: true})
	aggregate, err = inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	want.RecoverableVersionCount = 1
	want.UnrecoverableVersionCount = 0
	want.RecoverableStripeCount = 1
	want.UnrecoverableStripeCount = 0
	if aggregate.Stripes != want {
		t.Fatalf("selected Stripe did not follow Version source facts: got %+v want %+v", aggregate.Stripes, want)
	}
	details, err := inventory.GetDistributionDetails()
	if err != nil {
		t.Fatal(err)
	}
	if len(details.Objects) != 1 || len(details.Objects[0].Stripes) != 1 {
		t.Fatalf("reducer detail membership mismatch: %+v", details.Objects)
	}
	stripeDetail := details.Objects[0].Stripes[0]
	if stripeDetail.PresentChunkCount != 2 || len(stripeDetail.RegisteredFileKeys) != 2 || len(stripeDetail.MissingChunkIndexes) != 1 || !stripeDetail.Current || !stripeDetail.Corrupted {
		t.Fatalf("reducer detail facts mismatch: %+v", stripeDetail)
	}
	applyInventoryEventForTest(t, inventory, "version-remove", 8, DistributionVersionStateChanged{ObjectID: objectID, StripeID: 5, Version: 2, LayoutType: "M", NumChunks: 3, ExpectedChunkCount: 3, Present: false})
	applyInventoryEventForTest(t, inventory, "stripe-remove", 9, DistributionStripeStateChanged{ObjectID: objectID, StripeID: 5, Present: false})
	aggregate, err = inventory.GetDistributionAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.Stripes != (DistributionStripeAggregate{}) {
		t.Fatalf("removal left stale summary: %+v", aggregate.Stripes)
	}
}

func TestDomainOperationRecentExtremaUseRollingWindowWithoutRescan(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	for index := uint64(1); index <= recentMetricsLimit+1; index++ {
		event := DomainOperationCompleted{Domain: DomainManagement, Name: "GetStatus", Duration: time.Duration(index), Success: true}
		applyInventoryEventForTest(t, inventory, fmt.Sprintf("rolling-%d", index), index, event)
	}
	operations, err := inventory.GetDomainOperations(DomainManagement, "")
	if err != nil {
		t.Fatal(err)
	}
	got := operations["GetStatus"]
	if got.MinDuration != time.Nanosecond || got.MaxDuration != time.Duration(recentMetricsLimit+1) {
		t.Fatalf("lifetime extrema = (%s, %s)", got.MinDuration, got.MaxDuration)
	}
	if got.Recent.MinDuration != 2*time.Nanosecond || got.Recent.MaxDuration != time.Duration(recentMetricsLimit+1) {
		t.Fatalf("recent extrema after oldest sample eviction = (%s, %s)", got.Recent.MinDuration, got.Recent.MaxDuration)
	}

	for index := uint64(recentMetricsLimit + 2); index <= 2*recentMetricsLimit+1; index++ {
		duration := time.Duration(2*recentMetricsLimit + 2 - index)
		event := DomainOperationCompleted{Domain: DomainManagement, Name: "GetStatus", Duration: duration, Success: true}
		applyInventoryEventForTest(t, inventory, fmt.Sprintf("rolling-%d", index), index, event)
	}
	operations, err = inventory.GetDomainOperations(DomainManagement, "")
	if err != nil {
		t.Fatal(err)
	}
	got = operations["GetStatus"]
	if got.Recent.MinDuration != time.Nanosecond || got.Recent.MaxDuration != time.Duration(recentMetricsLimit) {
		t.Fatalf("recent extrema after second ring wrap = (%s, %s)", got.Recent.MinDuration, got.Recent.MaxDuration)
	}
}

func TestOperationRecentMaximumUsesRollingWindowWithoutRescan(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	for index := uint64(1); index <= recentMetricsLimit+1; index++ {
		event := OperationCompleted{Name: OperationCreate, Duration: time.Duration(index), Success: true}
		applyInventoryEventForTest(t, inventory, fmt.Sprintf("operation-%d", index), index, event)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	got := snapshot.Operations[OperationCreate]
	if got.Recent.MaxDuration != time.Duration(recentMetricsLimit+1) {
		t.Fatalf("recent max before max eviction = %s", got.Recent.MaxDuration)
	}
	for index := uint64(recentMetricsLimit + 2); index <= 2*recentMetricsLimit+1; index++ {
		event := OperationCompleted{Name: OperationCreate, Duration: time.Nanosecond, Success: true}
		applyInventoryEventForTest(t, inventory, fmt.Sprintf("operation-%d", index), index, event)
	}
	snapshot, err = inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	got = snapshot.Operations[OperationCreate]
	if got.Recent.MaxDuration != time.Nanosecond {
		t.Fatalf("recent max after max eviction = %s", got.Recent.MaxDuration)
	}
}

func TestDistributionStripeLockCountDeltaReplacesOneObjectInConstantWork(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	objectID, err := shared.ParseObjectID("12345678-9abc-4def-8abc-1234567890ab")
	if err != nil {
		t.Fatal(err)
	}
	applyInventoryEventForTest(t, inventory, "stripe-lock-1", 1, DistributionStripeLockCountChanged{ObjectID: objectID, Count: 1})
	applyInventoryEventForTest(t, inventory, "stripe-lock-2", 2, DistributionStripeLockCountChanged{ObjectID: objectID, Count: 3})
	snapshot, err := inventory.GetDistributionMetrics()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Cache.StripeLockEntries != 3 {
		t.Fatalf("StripeLockEntries after replacement = %d, want 3", snapshot.Cache.StripeLockEntries)
	}
	applyInventoryEventForTest(t, inventory, "stripe-lock-3", 3, DistributionStripeLockCountChanged{ObjectID: objectID})
	snapshot, err = inventory.GetDistributionMetrics()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Cache.StripeLockEntries != 0 {
		t.Fatalf("StripeLockEntries after release = %d, want 0", snapshot.Cache.StripeLockEntries)
	}
}

func TestStripeCacheIdentityIgnoresOutOfOrderPerStripeRevision(t *testing.T) {
	objectID := validInventoryObjectID(t)
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	if err := inventory.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", NamespaceObjectIDs: []shared.ObjectID{objectID}, NamespaceIdentitySnapshotComplete: true}}); err != nil {
		t.Fatal(err)
	}
	newer := OrchestrationStripeCacheEntryChanged{ObjectID: objectID, StripeID: 4, Revision: 2, Present: true, SizeBytes: 20}
	older := OrchestrationStripeCacheEntryChanged{ObjectID: objectID, StripeID: 4, Revision: 1, Present: true, SizeBytes: 10}
	if _, err := inventory.Apply(EventEnvelope{ID: "cache-rev-2", BaseRevision: 0, TargetRevision: 1, Event: newer}); err != nil {
		t.Fatal(err)
	}
	result, err := inventory.Apply(EventEnvelope{ID: "cache-rev-1", BaseRevision: 1, TargetRevision: 2, Event: older})
	if err != nil {
		t.Fatal(err)
	}
	if result.Changed {
		t.Fatalf("stale identity revision changed inventory: %+v", result)
	}
	got, err := inventory.GetRuntimeAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if got.StripeCacheEntries != 1 || got.StripeCacheDataBytes != 20 {
		t.Fatalf("aggregate = (%d entries, %d bytes), want (1, 20)", got.StripeCacheEntries, got.StripeCacheDataBytes)
	}
}
