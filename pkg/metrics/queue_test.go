package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func TestEventQueuePublishDoesNotWaitForReducerAndCloseDrains(t *testing.T) {
	objectID, err := shared.ParseObjectID("123e4567-e89b-42d3-a456-426614174000")
	if err != nil {
		t.Fatal(err)
	}
	key := storage.FileKey{ObjectID: objectID, StripeID: 1, StripeVersion: 1, LayoutID: storage.LayoutID{Type: 'M', DriveCount: 2, Role: storage.ChunkRoleData, Index: 1}}
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{key}); err != nil {
		t.Fatal(err)
	}
	var reported error
	queue, err := NewEventQueue(inventory, func(err error) { reported = err })
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())

	inventory.mu.Lock()
	published := make(chan error, 1)
	go func() { published <- queue.Publish(context.Background(), PhysicalFileMissingConfirmed{FileKey: key}) }()
	select {
	case err := <-published:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(100 * time.Millisecond):
		inventory.mu.Unlock()
		t.Fatal("Publish waited for the reducer lock")
	}
	inventory.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := queue.WaitIdle(ctx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	got, err := inventory.GetMetrics()
	if err != nil {
		t.Fatal(err)
	}
	if got.ConfirmedMissingFileCount != 1 || got.Revision != 1 {
		t.Fatalf("metrics after queued event: %+v", got)
	}
	queue.Close()
	if err := queue.Wait(ctx); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if !errors.Is(reported, nil) {
		t.Fatalf("unexpected reducer error: %v", reported)
	}
}

func TestEventQueueReportsInvalidTransitionAndContinues(t *testing.T) {
	objectID, err := shared.ParseObjectID("223e4567-e89b-42d3-a456-426614174001")
	if err != nil {
		t.Fatal(err)
	}
	key := storage.FileKey{ObjectID: objectID, StripeID: 1, StripeVersion: 1, LayoutID: storage.LayoutID{Type: 'M', DriveCount: 2, Role: storage.ChunkRoleData, Index: 1}}
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{key}); err != nil {
		t.Fatal(err)
	}
	reported := make(chan error, 2)
	queue, err := NewEventQueue(inventory, func(err error) { reported <- err })
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	if err := queue.Publish(context.Background(), PhysicalFileRestored{FileKey: key}); err != nil {
		t.Fatal(err)
	}
	if err := queue.Publish(context.Background(), NamespaceUnlinked{ObjectID: objectID}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := queue.WaitIdle(ctx); err == nil {
		t.Fatal("WaitIdle did not report invalid event")
	}
	if err := <-reported; err == nil {
		t.Fatal("missing invalid transition report")
	}
	if got := queue.InvalidEventCount(); got != 1 {
		t.Fatalf("invalid event count = %d, want 1", got)
	}
	got, err := inventory.GetMetrics()
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != 1 {
		t.Fatalf("revision after invalid event and following event = %d, want 1", got.Revision)
	}
	queue.Close()
	if err := queue.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestEventQueueCountsInvalidPayloadAndContinues(t *testing.T) {
	objectID, err := shared.ParseObjectID("123e4567-e89b-42d3-a456-426614174000")
	if err != nil {
		t.Fatalf("parse ObjectID: %v", err)
	}
	layoutID, err := storage.ParseLayoutID("M2D1")
	if err != nil {
		t.Fatalf("parse layout ID: %v", err)
	}
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{{
		ObjectID: objectID, StripeVersion: 1, LayoutID: layoutID, StripeID: 1,
	}}); err != nil {
		t.Fatalf("initialize inventory: %v", err)
	}
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatalf("create queue: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go queue.Run(ctx)
	defer func() {
		queue.Close()
		waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
		defer waitCancel()
		if err := queue.Wait(waitCtx); err != nil {
			t.Errorf("wait for queue: %v", err)
		}
	}()

	err = queue.Publish(context.Background(), OperationCompleted{
		Name: OperationRead, Success: false,
	})
	if err != nil {
		t.Fatalf("Publish must accept facts for reducer-side validation: %v", err)
	}
	if err := queue.Publish(context.Background(), OperationCompleted{
		Name: OperationRead, Success: true, Duration: time.Millisecond,
	}); err != nil {
		t.Fatalf("Publish valid event after invalid event: %v", err)
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	if err := queue.WaitIdle(waitCtx); err == nil {
		t.Fatal("WaitIdle must report the invalid event")
	}
	if got := queue.InvalidEventCount(); got != 1 {
		t.Fatalf("invalid event count = %d, want 1", got)
	}
	got, err := inventory.GetMetrics()
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != 1 {
		t.Fatalf("revision = %d, want valid event after invalid event to apply at revision 1", got.Revision)
	}
}

func TestEventQueueReducesRuntimeOperationAndReadErrorEvents(t *testing.T) {
	objectID, err := shared.ParseObjectID("123e4567-e89b-42d3-a456-426614174000")
	if err != nil {
		t.Fatal(err)
	}
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	initializeRuntimeStateForTest(t, inventory)
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go queue.Run(ctx)

	events := []Event{
		NamespaceObjectContributionChanged{Contribution: NamespaceObjectContribution{NamespaceObjectCount: 1}},
		OperationCompleted{Name: OperationRead, Duration: time.Millisecond, Success: true},
		ReadErrorObserved{ObjectID: objectID, ErrorType: "io"},
	}
	for _, event := range events {
		if err := queue.Publish(context.Background(), event); err != nil {
			t.Fatalf("Publish(%s): %v", event.Kind(), err)
		}
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	if err := queue.WaitIdle(waitCtx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	snapshot, err := inventory.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Runtime.NamespaceObjectCount != 1 {
		t.Fatalf("runtime aggregate = %+v", snapshot.Runtime)
	}
	if snapshot.Operations[OperationRead].SuccessCount != 1 {
		t.Fatalf("operation metrics = %+v", snapshot.Operations[OperationRead])
	}
	if snapshot.ReadErrors.OccurrenceCount != 1 || snapshot.ReadErrors.UniqueObjectCount != 1 {
		t.Fatalf("read error metrics = %+v", snapshot.ReadErrors)
	}
	queue.Close()
	if err := queue.Wait(waitCtx); err != nil {
		t.Fatalf("Wait: %v", err)
	}
}

func TestEventQueueRejectsTypedNilEvent(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	var event *NamespaceObjectContributionChanged
	if err := queue.Publish(context.Background(), event); err == nil {
		t.Fatal("expected typed nil event to be rejected")
	}
	queue.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go queue.Run(context.Background())
	if err := queue.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestEventQueueRuntimeInitializationWaitsForAcceptedInventoryEvents(t *testing.T) {
	objectID := inventoryObjectID(45)
	file := mirrorFile(objectID, 9, 1, 1)
	inventory := NewInventory()
	if err := inventory.Initialize([]storage.FileKey{file, mirrorFile(objectID, 9, 1, 2)}); err != nil {
		t.Fatal(err)
	}
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	t.Cleanup(func() {
		queue.Close()
		if err := queue.Wait(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := queue.Publish(context.Background(), PhysicalFileMissingConfirmed{FileKey: file}); err != nil {
		t.Fatal(err)
	}
	if err := queue.InitializeRuntimeState([]RuntimeContribution{{SourceID: "namespace", Values: RuntimeValues{}, NamespaceObjectIDs: []shared.ObjectID{validInventoryObjectID(t), validInventoryObjectID(t)}, NamespaceIdentitySnapshotComplete: true}}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := queue.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Inventory.Revision != 1 || snapshot.Runtime.NamespaceObjectCount != 2 || snapshot.Runtime.RecoverableMissingFiles != 1 {
		t.Fatalf("runtime initial state was not aligned with accepted inventory event: %+v", snapshot)
	}
}
