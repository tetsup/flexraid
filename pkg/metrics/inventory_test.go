package metrics

import (
	"errors"
	"fmt"
	"testing"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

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

func TestInventoryInitializeFromDistributionDetailSnapshot(t *testing.T) {
	objectID := inventoryObjectID(13)
	first := mirrorFile(objectID, 1, 2, 1)
	second := mirrorFile(objectID, 1, 2, 2)
	source := distribution.GetMetricsResponse{
		Stripes: distribution.StripeMetrics{ObjectCount: 1},
		Objects: []distribution.ObjectMetrics{{
			ObjectID: objectID,
			Stripes: []distribution.StripeVersionMetrics{{
				StripeID: 1, Version: 2,
				Layout:              distribution.Layout{Type: distribution.LayoutMirror, NumChunks: 2},
				PresentChunkCount:   2,
				RegisteredFileKeys:  []storage.FileKey{first, second},
				MissingChunkIndexes: []uint8{0},
			}},
		}},
	}
	inventory := NewInventory()
	if err := inventory.InitializeFromDistribution(source); err != nil {
		t.Fatal(err)
	}
	snapshot := getInventoryMetricsForTest(t, inventory)
	if snapshot.RegisteredPhysicalFileCount != 2 || snapshot.ConfirmedMissingFileCount != 0 {
		t.Fatalf("startup restored Distribution Missing diagnostics: %+v", snapshot)
	}
}

func TestInventoryInitializeFromDistributionRejectsIncompleteDetails(t *testing.T) {
	inventory := NewInventory()
	err := inventory.InitializeFromDistribution(distribution.GetMetricsResponse{
		Stripes: distribution.StripeMetrics{ObjectCount: 1},
	})
	if !errors.Is(err, ErrInvalidInventoryEvent) {
		t.Fatalf("incomplete snapshot error = %v, want %v", err, ErrInvalidInventoryEvent)
	}
}
func TestInventoryAcceptsPointerEventsForEveryEventKind(t *testing.T) {
	objectID := inventoryObjectID(14)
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

func TestInventoryRejectsInconsistentDistributionFileKey(t *testing.T) {
	objectID := inventoryObjectID(17)
	key := mirrorFile(objectID, 1, 1, 1)
	source := distribution.GetMetricsResponse{
		Stripes: distribution.StripeMetrics{ObjectCount: 1},
		Objects: []distribution.ObjectMetrics{{
			ObjectID: objectID,
			Stripes: []distribution.StripeVersionMetrics{{
				StripeID: 1, Version: 1,
				Layout:            distribution.Layout{Type: distribution.LayoutMirror, NumChunks: 2},
				PresentChunkCount: 1,
				RegisteredFileKeys: []storage.FileKey{
					{ObjectID: objectID, StripeID: 2, StripeVersion: 1, LayoutID: key.LayoutID},
				},
			}},
		}},
	}
	inventory := NewInventory()
	if err := inventory.InitializeFromDistribution(source); !errors.Is(err, ErrInvalidInventoryEvent) {
		t.Fatalf("inconsistent Distribution key error = %v, want %v", err, ErrInvalidInventoryEvent)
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
