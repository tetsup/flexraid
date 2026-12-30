package orchestration

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

type recordingMetricsPublisher struct {
	mu     sync.Mutex
	events []metrics.Event
}

func (publisher *recordingMetricsPublisher) Publish(_ context.Context, event metrics.Event) error {
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	publisher.events = append(publisher.events, event)
	return nil
}

func (publisher *recordingMetricsPublisher) snapshot() []metrics.Event {
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	return append([]metrics.Event(nil), publisher.events...)
}

func TestOperationAndReadErrorSourcesPublishTypedMetricsEvents(t *testing.T) {
	publisher := &recordingMetricsPublisher{}
	objectID := shared.ObjectID{1}
	layer := &Orchestration{
		metrics:          newRuntimeMetricsSources(),
		metricsPublisher: publisher,
	}

	layer.recordOperation("Read", time.Now().Add(-2*time.Millisecond), errors.New("read failed"))
	layer.recordOperationWithMetadata("Write", time.Now().Add(-3*time.Millisecond), nil, shared.TraceMetadata{})
	layer.recordReadError(objectID, errors.New("read failed"))
	layer.recordReadError(objectID, context.Canceled)
	layer.recordReadError(objectID, context.DeadlineExceeded)

	events := publisher.snapshot()
	if len(events) != 3 {
		t.Fatalf("published %d events, want 3", len(events))
	}
	failedRead, ok := events[0].(metrics.OperationCompleted)
	if !ok || failedRead.Name != metrics.OperationRead || failedRead.Success || failedRead.ErrorType == "" {
		t.Fatalf("failed Read event = %#v", events[0])
	}
	successfulWrite, ok := events[1].(metrics.OperationCompleted)
	if !ok || successfulWrite.Name != metrics.OperationWrite || !successfulWrite.Success || successfulWrite.ErrorType != "" {
		t.Fatalf("successful Write event = %#v", events[1])
	}
	readError, ok := events[2].(metrics.ReadErrorObserved)
	if !ok || readError.ObjectID != objectID || readError.ErrorType == "" {
		t.Fatalf("Read error event = %#v", events[2])
	}
}

type lockCheckingMetricsPublisher struct {
	check  func() error
	mu     sync.Mutex
	events []metrics.Event
}

func (publisher *lockCheckingMetricsPublisher) Publish(_ context.Context, event metrics.Event) error {
	if err := publisher.check(); err != nil {
		return err
	}
	publisher.mu.Lock()
	publisher.events = append(publisher.events, event)
	publisher.mu.Unlock()
	return nil
}

func (publisher *lockCheckingMetricsPublisher) snapshot() []metrics.Event {
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	return append([]metrics.Event(nil), publisher.events...)
}

func TestProtectedObjectAndInitializationWarningFactsPublishAfterOwnerUnlock(t *testing.T) {
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), protectedObjects: make(map[shared.ObjectID]struct{})}
	publisher := &lockCheckingMetricsPublisher{}
	publisher.check = func() error {
		if !layer.protectedObjectsMu.TryRLock() {
			return fmt.Errorf("protected Object owner lock held during Publish")
		}
		layer.protectedObjectsMu.RUnlock()
		if !layer.warningsMu.TryRLock() {
			return fmt.Errorf("InitializationWarning owner lock held during Publish")
		}
		layer.warningsMu.RUnlock()
		return nil
	}
	layer.metricsPublisher = publisher
	objectID := testID("32345678-9abc-4def-8abc-1234567890ab")
	layer.addProtected(objectID)
	layer.addProtected(objectID)
	layer.addInitializationWarning(objectID, "invalid parent")
	layer.addInitializationWarning(objectID, "invalid parent")
	layer.addInitializationWarning(objectID, "unreachable")
	events := publisher.snapshot()
	if len(events) != 3 {
		t.Fatalf("published %d events, want one protection and two distinct warnings", len(events))
	}
	if event, ok := events[0].(metrics.OrchestrationProtectedObjectChanged); !ok || event.ObjectID != objectID || !event.Present {
		t.Fatalf("protected fact = %#v", events[0])
	}
	for index, reason := range []string{"invalid parent", "unreachable"} {
		event, ok := events[index+1].(metrics.OrchestrationInitializationWarningChanged)
		if !ok || event.ObjectID != objectID || event.Reason != reason || !event.Present {
			t.Fatalf("warning fact %d = %#v", index, events[index+1])
		}
	}
}

// MetricsContractTest: deletion-queue-entry-changed
func TestDeletionQueueIdentityFactsPublishAfterOwnerUnlockAndDeduplicate(t *testing.T) {
	objectID := testID("42345678-9abc-4def-8abc-1234567890ab")
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), deletionQueue: make(map[shared.ObjectID]struct{})}
	publisher := &lockCheckingMetricsPublisher{}
	publisher.check = func() error {
		if !layer.deletionQueueMu.TryRLock() {
			return fmt.Errorf("DeletionQueue owner lock held during Publish")
		}
		layer.deletionQueueMu.RUnlock()
		return nil
	}
	layer.metricsPublisher = publisher
	layer.enqueueDeletion(objectID)
	layer.enqueueDeletion(objectID)
	layer.removeDeletion(testID("52345678-9abc-4def-8abc-1234567890ab"))
	layer.removeDeletion(objectID)
	layer.removeDeletion(objectID)
	events := publisher.snapshot()
	if len(events) != 2 {
		t.Fatalf("published %d events, want one add and one remove", len(events))
	}
	added, ok := events[0].(metrics.OrchestrationDeletionQueueEntryChanged)
	if !ok || added.ObjectID != objectID || !added.Present {
		t.Fatalf("add fact = %#v", events[0])
	}
	removed, ok := events[1].(metrics.OrchestrationDeletionQueueEntryChanged)
	if !ok || removed.ObjectID != objectID || removed.Present {
		t.Fatalf("remove fact = %#v", events[1])
	}
}

// MetricsContractTest: writeback-queue-entry-changed
func TestWritebackQueueEntryFactsPreserveOccurrencesAndPublishOutsideOwnerLocks(t *testing.T) {
	objectID := testID("82345678-9abc-4def-8abc-1234567890ab")
	file := &runtimeFile{objectID: objectID, stripeCache: map[uint64]*stripeCacheEntry{0: {state: stripeCacheDirty}}}
	object := &runtimeObject{header: header{ObjectID: objectID, Kind: objectKindFile}, file: file}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), objects: map[shared.ObjectID]*runtimeObject{objectID: object}}
	publisher := &lockCheckingMetricsPublisher{}
	publisher.check = func() error {
		if !layer.writebackQueueMu.TryLock() {
			return fmt.Errorf("Writeback Queue owner lock held during Publish")
		}
		layer.writebackQueueMu.Unlock()
		if !file.mu.TryLock() {
			return fmt.Errorf("RuntimeFile owner lock held during Publish")
		}
		file.mu.Unlock()
		return nil
	}
	layer.metricsPublisher = publisher
	group := newObjectLockGroup(layer)
	if err := group.Add(objectID, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	file.mu.Lock()
	layer.enqueueDirtyWritebackLocked(file)
	layer.enqueueDirtyWritebackLocked(file)
	file.mu.Unlock()
	if got := len(publisher.snapshot()); got != 0 {
		t.Fatalf("published %d events before Object lock group unlock", got)
	}
	group.Unlock()
	events := publisher.snapshot()
	if len(events) != 2 {
		t.Fatalf("published %d enqueue events, want 2 duplicate ObjectID occurrences", len(events))
	}
	for index, event := range events {
		fact, ok := event.(metrics.OrchestrationWritebackQueueEntryChanged)
		if !ok || fact.QueueEntryID != uint64(index+1) || fact.ObjectID != objectID || !fact.Present {
			t.Fatalf("enqueue event %d = %#v", index, event)
		}
	}
	if got, ok := layer.dequeueWriteback(); !ok || got != objectID {
		t.Fatalf("first dequeue = %s, %v", got, ok)
	}
	layer.requeueWriteback(objectID)
	events = publisher.snapshot()
	if len(events) != 4 {
		t.Fatalf("published %d total events, want 4", len(events))
	}
	dequeued := events[2].(metrics.OrchestrationWritebackQueueEntryChanged)
	retried := events[3].(metrics.OrchestrationWritebackQueueEntryChanged)
	if dequeued.QueueEntryID != 1 || dequeued.ObjectID != objectID || dequeued.Present {
		t.Fatalf("dequeue event = %+v", dequeued)
	}
	if retried.QueueEntryID != 3 || retried.ObjectID != objectID || !retried.Present {
		t.Fatalf("retry event = %+v", retried)
	}
	entries := layer.snapshotWritebackQueue()
	if len(entries) != 2 || entries[0].id != 2 || entries[1].id != 3 {
		t.Fatalf("FIFO queue after retry = %+v, want IDs [2 3]", entries)
	}
}

func TestDirectoryEntryFactPublishesAfterParentObjectUnlock(t *testing.T) {
	parentID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	childID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	parent := &runtimeObject{header: header{ObjectID: parentID, Kind: objectKindDirectory}, children: make(map[string]*runtimeObject)}
	child := &runtimeObject{header: header{ObjectID: childID, Kind: objectKindFile}}
	publisher := &recordingMetricsPublisher{}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), metricsPublisher: publisher, objects: map[shared.ObjectID]*runtimeObject{parentID: parent}}
	group := newObjectLockGroup(layer)
	if err := group.Add(parentID, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	parent.children["entry"] = child
	layer.enqueueDirectoryEntryFact(parent, "entry", child, true)
	if got := len(publisher.snapshot()); got != 0 {
		t.Fatalf("published %d events while parent Object was locked", got)
	}
	group.Unlock()
	events := publisher.snapshot()
	if len(events) != 1 {
		t.Fatalf("published %d events, want one", len(events))
	}
	event, ok := events[0].(metrics.OrchestrationDirectoryEntryChanged)
	if !ok || event.ParentID != (shared.ObjectID{}) { /* promoted fields are checked below */
	}
	if !ok || event.DirectoryEntryIdentity.ParentID != parentID || event.Name != "entry" || event.ObjectID != childID || event.ObjectKind != objectKindFile || !event.Present {
		t.Fatalf("directory entry event = %#v", events[0])
	}
}

func TestMetricsFallbackPublisherSeedsProtectedAndWarningIdentityFacts(t *testing.T) {
	fixture := newNamespaceFixture(t)
	if err := fixture.layer.SetMetricsPublisher(nil); err != nil {
		t.Fatal(err)
	}
	fixture.layer.addProtected(fixture.rootID)
	fixture.layer.addInitializationWarning(fixture.rootID, "fallback bootstrap warning")
	fixture.layer.enqueueDeletion(fixture.rootID)
	fixture.layer.enqueueWritebackEntry(fixture.rootID)
	publisher := &recordingMetricsPublisher{}
	if err := fixture.layer.SetMetricsPublisher(publisher); err != nil {
		t.Fatal(err)
	}
	var protectedFound, warningFound, deletionFound, writebackFound bool
	for _, event := range publisher.snapshot() {
		switch fact := event.(type) {
		case metrics.OrchestrationWritebackQueueEntryChanged:
			writebackFound = writebackFound || (fact.QueueEntryID == 1 && fact.ObjectID == fixture.rootID && fact.Present)
		case metrics.OrchestrationDeletionQueueEntryChanged:
			deletionFound = deletionFound || (fact.ObjectID == fixture.rootID && fact.Present)
		case metrics.OrchestrationProtectedObjectChanged:
			protectedFound = protectedFound || (fact.ObjectID == fixture.rootID && fact.Present)
		case metrics.OrchestrationInitializationWarningChanged:
			warningFound = warningFound || (fact.ObjectID == fixture.rootID && fact.Reason == "fallback bootstrap warning" && fact.Present)
		}
	}
	if !protectedFound || !warningFound {
		t.Fatalf("fallback bootstrap identity facts missing: protected=%v warning=%v", protectedFound, warningFound)
	}
}

func TestMetricsBootstrapCutDoesNotLoseOrDoubleCountConcurrentDirectoryEntries(t *testing.T) {
	fixture := newNamespaceFixture(t)
	if err := fixture.layer.SetMetricsPublisher(nil); err != nil {
		t.Fatal(err)
	}
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, func(err error) { t.Errorf("metrics reducer: %v", err) })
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

	const creates = 32
	start := make(chan struct{})
	var workers sync.WaitGroup
	workers.Add(creates)
	for index := 0; index < creates; index++ {
		go func(index int) {
			defer workers.Done()
			<-start
			_, err := fixture.layer.Create(CreateRequest{Context: context.Background(), ParentID: fixture.rootID, Name: fmt.Sprintf("bootstrap-%02d", index), Mode: 0644})
			if err != nil {
				t.Errorf("Create(%d): %v", index, err)
			}
		}(index)
	}
	close(start)
	if err := fixture.layer.SetMetricsPublisher(queue); err != nil {
		t.Fatal(err)
	}
	workers.Wait()
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.RuntimeMemory.DirectoryEntryCount != creates {
		t.Fatalf("DirectoryEntryCount after bootstrap cut = %d, want %d", got.RuntimeMemory.DirectoryEntryCount, creates)
	}
	if got.RuntimeMemory.NamespaceObjectCount != creates+1 {
		t.Fatalf("NamespaceObjectCount after bootstrap cut = %d, want %d", got.RuntimeMemory.NamespaceObjectCount, creates+1)
	}
	inspection, err := queue.GetMetrics(metrics.MetricsQuery{Context: context.Background(), Command: metrics.MetricsCommandInspect})
	if err != nil {
		t.Fatal(err)
	}
	if inspection.Namespace.RootID != fixture.rootID || len(inspection.Namespace.Objects) != creates+1 {
		t.Fatalf("Namespace source facts after bootstrap cut = root %s, objects %d; want root %s, objects %d", inspection.Namespace.RootID, len(inspection.Namespace.Objects), fixture.rootID, creates+1)
	}
	for _, object := range inspection.Namespace.Objects {
		if object.ObjectID != fixture.rootID && !object.Reachable {
			t.Fatalf("created Namespace object is not reachable in Metrics snapshot: %+v", object)
		}
	}
}

func TestConcurrentDirectoryEntryFactsRemainOrderedInReducer(t *testing.T) {
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, func(err error) { t.Errorf("metrics reducer: %v", err) })
	if err != nil {
		t.Fatal(err)
	}
	if err := queue.InitializeRuntimeState(nil); err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	t.Cleanup(func() {
		queue.Close()
		if err := queue.Wait(context.Background()); err != nil {
			t.Error(err)
		}
	})
	parentID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	parent := &runtimeObject{header: header{ObjectID: parentID, Kind: objectKindDirectory}, children: make(map[string]*runtimeObject)}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), metricsPublisher: queue, objects: map[shared.ObjectID]*runtimeObject{parentID: parent}}
	const updates = 128
	var workers sync.WaitGroup
	workers.Add(updates)
	for i := 0; i < updates; i++ {
		go func(index int) {
			defer workers.Done()
			childID, err := shared.NewObjectID()
			if err != nil {
				t.Errorf("NewObjectID: %v", err)
				return
			}
			name := fmt.Sprintf("entry-%03d", index)
			child := &runtimeObject{header: header{ObjectID: childID, Kind: objectKindFile}}
			group := newObjectLockGroup(layer)
			if err := group.Add(parentID, objectLockExclusive); err != nil {
				t.Errorf("Add: %v", err)
				return
			}
			if err := group.Lock(); err != nil {
				t.Errorf("Lock: %v", err)
				return
			}
			parent.children[name] = child
			layer.enqueueDirectoryEntryFact(parent, name, child, true)
			group.Unlock()
		}(i)
	}
	workers.Wait()
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	aggregate, err := queue.GetRuntimeAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.DirectoryEntryCount != updates {
		t.Fatalf("reduced DirectoryEntryCount = %d, want %d", aggregate.DirectoryEntryCount, updates)
	}
}

type sourceLockCheckingPublisher struct {
	layer  *Orchestration
	failed bool
}

func (publisher *sourceLockCheckingPublisher) Publish(_ context.Context, event metrics.Event) error {
	if !publisher.layer.metrics.mu.TryLock() {
		publisher.failed = true
		return nil
	}
	publisher.layer.metrics.mu.Unlock()
	return nil
}

// [MetricsPublishOutsideSourceLock]
func TestDirectoryEntryFactPublishesAfterSourceLockRelease(t *testing.T) {
	parentID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	childID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	parent := &runtimeObject{header: header{ObjectID: parentID, Kind: objectKindDirectory}, children: make(map[string]*runtimeObject)}
	child := &runtimeObject{header: header{ObjectID: childID, Kind: objectKindFile}}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), objects: map[shared.ObjectID]*runtimeObject{parentID: parent}}
	publisher := &sourceLockCheckingPublisher{layer: layer}
	layer.metricsPublisher = publisher
	group := newObjectLockGroup(layer)
	if err := group.Add(parentID, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	parent.children["entry"] = child
	layer.enqueueDirectoryEntryFact(parent, "entry", child, true)
	group.Unlock()
	if publisher.failed {
		t.Fatal("Orchestration published a Metrics event while source lock was held")
	}
}

func TestObjectAndHeaderMembershipPublishIdentityFactsOnlyForTransitions(t *testing.T) {
	publisher := &recordingMetricsPublisher{}
	parentID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	parent := &runtimeObject{header: header{ObjectID: parentID, Kind: objectKindDirectory}, children: make(map[string]*runtimeObject)}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), metricsPublisher: publisher, objects: map[shared.ObjectID]*runtimeObject{parentID: parent}}
	group := newObjectLockGroup(layer)
	if err := group.Add(parentID, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	headerID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}

	layer.putObject(objectID, nil)
	layer.putObject(objectID, nil) // replacement is not a membership transition.
	layer.deleteObject(objectID)
	layer.deleteObject(objectID) // absent deletion is a no-op.
	layer.putHeader(headerID, header{})
	layer.putHeader(headerID, header{}) // replacement is not a membership transition.
	layer.deleteHeader(headerID)
	layer.deleteHeader(headerID)
	group.Unlock()

	events := publisher.snapshot()
	if len(events) != 7 {
		t.Fatalf("published %d events, want four membership and three namespace source-fact transitions: %#v", len(events), events)
	}
	want := []struct {
		objectID shared.ObjectID
		present  bool
		header   bool
	}{
		{objectID, true, false}, {objectID, false, false}, {headerID, true, true}, {headerID, false, true},
	}
	positions := []int{0, 1, 2, 5}
	for wantIndex, expected := range want {
		index := positions[wantIndex]
		if expected.header {
			event, ok := events[index].(metrics.OrchestrationHeaderMembershipChanged)
			if !ok || event.ObjectID != expected.objectID || event.Present != expected.present {
				t.Fatalf("event[%d] = %#v", index, events[index])
			}
		} else {
			event, ok := events[index].(metrics.OrchestrationObjectMembershipChanged)
			if !ok || event.ObjectID != expected.objectID || event.Present != expected.present {
				t.Fatalf("event[%d] = %#v", index, events[index])
			}
		}
	}
	for _, index := range []int{3, 4, 6} {
		if _, ok := events[index].(metrics.OrchestrationNamespaceObjectChanged); !ok {
			t.Fatalf("event[%d] = %#v; want namespace object source fact", index, events[index])
		}
	}
}

func TestPublicOperationMetricsPublishExactlyOnceAfterObjectUnlock(t *testing.T) {
	fixture := newNamespaceFixture(t)
	object := fixture.layer.objects[fixture.rootID]
	publisher := &lockCheckingMetricsPublisher{}
	publisher.check = func() error {
		if !object.mu.TryLock() {
			return fmt.Errorf("Object lock held during OperationCompleted Publish")
		}
		object.mu.Unlock()
		return nil
	}
	fixture.layer.metrics = newRuntimeMetricsSources()
	fixture.layer.metricsPublisher = publisher

	if _, err := fixture.layer.GetAttr(GetAttrRequest{Context: context.Background(), ObjectID: fixture.rootID}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Fsync(FsyncRequest{}); err == nil {
		t.Fatal("Fsync with nil handle succeeded")
	}

	events := publisher.snapshot()
	if len(events) != 2 {
		t.Fatalf("published %d operation events, want exactly 2: %#v", len(events), events)
	}
	first, ok := events[0].(metrics.OperationCompleted)
	if !ok || first.Name != metrics.OperationGetAttr || !first.Success {
		t.Fatalf("GetAttr event = %#v", events[0])
	}
	second, ok := events[1].(metrics.OperationCompleted)
	if !ok || second.Name != metrics.OperationFsync || second.Success || second.ErrorType == "" {
		t.Fatalf("Fsync failure event = %#v", events[1])
	}
}

func TestReadErrorEventWaitsForObjectLockReleaseAndPublishesOnce(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "read-error"})
	if err != nil {
		t.Fatal(err)
	}
	publisher := &lockCheckingMetricsPublisher{}
	object := fixture.layer.objects[created.ObjectID]
	publisher.check = func() error {
		if !object.mu.TryLock() {
			return fmt.Errorf("Object lock held during ReadErrorObserved Publish")
		}
		object.mu.Unlock()
		return nil
	}
	fixture.layer.metrics = newRuntimeMetricsSources()
	fixture.layer.metricsPublisher = publisher

	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: created.ObjectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	header := object.file.header
	geometry, err := geometryFor(header, 0)
	if err != nil {
		group.Unlock()
		t.Fatal(err)
	}
	missingID := testID("62345678-9abc-4def-8abc-1234567890ab")
	if _, _, _, err := fixture.layer.readStripeValidatedWithVersion(context.Background(), missingID, header, geometry); err == nil {
		group.Unlock()
		t.Fatal("read of missing Object unexpectedly succeeded")
	}
	if events := publisher.snapshot(); len(events) != 0 {
		group.Unlock()
		t.Fatalf("ReadError published while Object lock was held: %#v", events)
	}
	group.Unlock()

	events := publisher.snapshot()
	if len(events) != 1 {
		t.Fatalf("published %d ReadError events, want exactly 1: %#v", len(events), events)
	}
	readError, ok := events[0].(metrics.ReadErrorObserved)
	if !ok || readError.ObjectID != missingID || readError.ErrorType == "" {
		t.Fatalf("ReadError event = %#v", events[0])
	}
}
