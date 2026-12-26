package orchestration

import (
	"context"
	"errors"
	"os"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

func TestGetMetricsTracksLogicalOperationsAndReadErrors(t *testing.T) {
	_, distributed := newEmptyDistribution(t)
	createdRoot, err := CreateRoot(CreateRootRequest{Distribution: distributed})
	if err != nil {
		t.Fatal(err)
	}
	layer := createdRoot.Layer
	attachMetricsEventReducerForTest(t, layer)
	file, err := layer.Create(CreateRequest{ParentID: createdRoot.RootID, Name: "metrics-file"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Lookup(LookupRequest{ParentID: createdRoot.RootID, Name: "metrics-file"}); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Lookup(LookupRequest{ParentID: createdRoot.RootID, Name: "missing"}); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing Lookup unexpectedly succeeded")
	}

	firstGeometry, err := geometryFor(layer.objects[file.ObjectID].file.header, 0)
	if err != nil {
		t.Fatal(err)
	}
	missingID := testID("42345678-9abc-4def-8abc-1234567890ab")
	otherMissingID := testID("52345678-9abc-4def-8abc-1234567890ab")
	for _, objectID := range []shared.ObjectID{missingID, missingID, otherMissingID} {
		if _, readErr := layer.readStripeValidated(context.Background(), objectID, layer.objects[file.ObjectID].file.header, firstGeometry); !errors.Is(readErr, distribution.ErrStripeNotFound) {
			t.Fatalf("readStripeValidated(%s) = %v, want ErrStripeNotFound", objectID, readErr)
		}
	}

	waitForMetricsEvents(t, layer)

	got, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if got.Operations["Create"].SuccessCount != 1 || got.Operations["Create"].FailureCount != 0 {
		t.Fatalf("Create operation metrics = %+v", got.Operations["Create"])
	}
	if got.Operations["Lookup"].SuccessCount != 1 || got.Operations["Lookup"].FailureCount != 1 ||
		got.Operations["Lookup"].Recent.ProcessedCount != 2 {
		t.Fatalf("Lookup operation metrics = %+v", got.Operations["Lookup"])
	}
	if got.ReadErrors.OccurrenceCount != 3 || got.ReadErrors.UniqueObjectCount != 2 ||
		len(got.ReadErrors.ByObject) != 2 || got.ReadErrors.Recent.OccurrenceCount != 3 ||
		got.ReadErrors.Recent.UniqueObjectCount != 2 {
		t.Fatalf("logical read error metrics = %+v", got.ReadErrors)
	}
	if got.RecoverableMissingFileCount != 0 || got.UnrecoverableMissingFileCount != 0 {
		t.Fatalf("healthy logical file classified missing: %+v", got)
	}

	// Returned maps and slices must not alias reducer state.
	delete(got.Operations, "Create")
	got.ReadErrors.ByObject[0].OccurrenceCount = 999
	waitForMetricsEvents(t, layer)
	next, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if next.Operations["Create"].SuccessCount != 1 || next.ReadErrors.ByObject[0].OccurrenceCount == 999 {
		t.Fatalf("GetMetrics returned aliased state: %+v", next)
	}
}

func TestZeroStripeRangeFactsTrackRangeMutationAndBootstrap(t *testing.T) {
	fixture, _ := newMultiStripeWriteFixture(t, 16*1024, 5, 777)
	layer := fixture.layer
	if err := layer.SetMetricsPublisher(nil); err != nil {
		t.Fatal(err)
	}
	group, err := layer.lockFileObjects(fixture.fileID, objectLockExclusive)
	if err != nil {
		t.Fatal(err)
	}
	file := layer.objects[fixture.fileID].file
	file.mu.Lock()
	layer.replaceZeroStripeRangesLocked(file, []stripeRange{{start: 1, end: 1}, {start: 3, end: 5}}, group)
	file.mu.Unlock()
	group.Unlock()
	attachMetricsEventReducerForTest(t, layer)
	waitForMetricsEvents(t, layer)
	got, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.RuntimeMemory.ZeroStripeRangeCount != 2 {
		t.Fatalf("bootstrapped ZeroStripeRangeCount = %d, want 2", got.RuntimeMemory.ZeroStripeRangeCount)
	}

	handle := openWriteHandle(t, layer, fixture.fileID, uint32(syscall.O_RDWR))
	geometry, err := geometryFor(file.header, 4)
	if err != nil {
		t.Fatal(err)
	}
	offset := geometry.FileOffset + 10
	if _, err := layer.Write(WriteRequest{Context: context.Background(), Handle: handle, ObjectID: fixture.fileID, Offset: offset, Data: []byte("x")}); err != nil {
		t.Fatalf("Write into zero Stripe range: %v", err)
	}
	waitForMetricsEvents(t, layer)
	got, err = layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.RuntimeMemory.ZeroStripeRangeCount != 3 {
		t.Fatalf("ZeroStripeRangeCount after Write split = %d, want 3; ranges=%+v syncMode=%d size=%d", got.RuntimeMemory.ZeroStripeRangeCount, file.zeroStripeRanges, handle.syncMode, file.header.Size)
	}
	if want := []stripeRange{{start: 1, end: 1}, {start: 3, end: 3}, {start: 5, end: 5}}; !reflect.DeepEqual(file.zeroStripeRanges, want) {
		t.Fatalf("zero Stripe ranges after Write = %+v, want %+v", file.zeroStripeRanges, want)
	}
}

func TestProtectedObjectAndInitializationWarningFactsAreReducedAndBootstrapped(t *testing.T) {
	fixture := newNamespaceFixture(t)
	layer := fixture.layer
	objectID := fixture.rootID

	// Disconnect the initial reducer, mutate the owner state, then reconnect to
	// force the second publisher attachment to seed from identity snapshots.
	if err := layer.SetMetricsPublisher(nil); err != nil {
		t.Fatal(err)
	}
	layer.addProtected(objectID)
	layer.addInitializationWarning(objectID, "startup namespace inconsistency")
	attachMetricsEventReducerForTest(t, layer)

	got, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.RuntimeMemory.ProtectedObjectEntries != 1 || got.RuntimeMemory.InitializationWarnings != 1 {
		t.Fatalf("bootstrap identity-derived metrics = protected %d warnings %d, want 1/1", got.RuntimeMemory.ProtectedObjectEntries, got.RuntimeMemory.InitializationWarnings)
	}

	layer.addProtected(objectID)
	layer.addInitializationWarning(objectID, "startup namespace inconsistency")
	layer.addInitializationWarning(objectID, "second distinct warning")
	waitForMetricsEvents(t, layer)
	got, err = layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.RuntimeMemory.ProtectedObjectEntries != 1 || got.RuntimeMemory.InitializationWarnings != 2 {
		t.Fatalf("live identity-derived metrics = protected %d warnings %d, want 1/2", got.RuntimeMemory.ProtectedObjectEntries, got.RuntimeMemory.InitializationWarnings)
	}
	layer.updateRuntimeSource("protected-objects", metrics.MutationProtectedObjectChanged, func(memory *RuntimeMemoryMetrics) { memory.ProtectedObjectEntries += 99 })
	layer.updateRuntimeSource("initialization-warnings", metrics.MutationInitializationWarningChanged, func(memory *RuntimeMemoryMetrics) { memory.InitializationWarnings += 99 })
	layer.metrics.mu.RLock()
	_, protectedContributionExists := layer.metrics.contributions["protected-objects"]
	_, warningContributionExists := layer.metrics.contributions["initialization-warnings"]
	layer.metrics.mu.RUnlock()
	if protectedContributionExists || warningContributionExists {
		t.Fatal("identity metrics still retain numeric Producer contributions")
	}
	if got.RuntimeMemory.ProtectedObjectEntries != 1 || got.RuntimeMemory.InitializationWarnings != 2 {
		t.Fatalf("legacy numeric update changed identity-derived metrics: %+v", got.RuntimeMemory)
	}
}

func TestGetMetricsRequiresLiveContext(t *testing.T) {
	_, distributed := newEmptyDistribution(t)
	created, err := CreateRoot(CreateRootRequest{Distribution: distributed})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.GetMetrics(GetMetricsRequest{}); err == nil {
		t.Fatal("GetMetrics accepted a nil context")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetMetrics with canceled context = %v, want context.Canceled", err)
	}
}

func TestOrchestrationMetricsRecentWindowIsBounded(t *testing.T) {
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
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), metricsPublisher: queue}
	objectA := testID("32345678-9abc-4def-8abc-1234567890ab")
	objectB := testID("42345678-9abc-4def-8abc-1234567890ab")
	for i := 0; i < recentMetricsLimit+5; i++ {
		var operationErr error
		if i%2 == 0 {
			operationErr = distribution.ErrStripeNotFound
		}
		layer.recordOperation("Read", time.Now().Add(-time.Duration(i)), operationErr)
		if i%2 == 0 {
			layer.recordReadError(objectA, operationErr)
		} else {
			layer.recordReadError(objectB, distribution.ErrDataCorrupted)
		}
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := queue.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	recent := snapshot.Operations[metrics.OperationRead].Recent
	if recent.ProcessedCount != recentMetricsLimit || recent.SuccessCount != 500 || recent.FailureCount != 500 {
		t.Fatalf("recent operation window = %+v", recent)
	}
	if snapshot.ReadErrors.Recent.OccurrenceCount != recentMetricsLimit || snapshot.ReadErrors.Recent.UniqueObjectCount != 2 {
		t.Fatalf("recent read-error window = %+v", snapshot.ReadErrors.Recent)
	}
}

// MetricsContractTest: stripe-cache-entry-changed
// MetricsContractTest: cache-lock-changed
func TestGetMetricsReturnsRetainedFileCacheSnapshot(t *testing.T) {
	fixture := newWriteFixture(t)
	waitForMetricsEvents(t, fixture.layer)
	before, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	if _, err := fixture.layer.Write(WriteRequest{
		Context: context.Background(), Handle: writer, ObjectID: fixture.fileID,
		Offset: uint64(len(fixture.payload) + 8192), Data: []byte("snapshot-update"),
	}); err != nil {
		t.Fatal(err)
	}
	waitForMetricsEvents(t, fixture.layer)
	after, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if after.RuntimeMemory.StripeCacheDataBytes <= before.RuntimeMemory.StripeCacheDataBytes {
		t.Fatalf("Stripe cache bytes did not reflect Write: before=%d after=%d",
			before.RuntimeMemory.StripeCacheDataBytes, after.RuntimeMemory.StripeCacheDataBytes)
	}
	// GetMetrics must remain usable when Distribution is unavailable after the
	// retained snapshot has been built; it must not rebuild from lower layers.
	fixture.layer.distribution = nil
	if _, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background()}); err != nil {
		t.Fatalf("GetMetrics accessed Distribution instead of retained snapshot: %v", err)
	}
}

// MetricsContractTest: namespace-object-created-removed
// MetricsEventContractTest: orchestration-symlink-target-changed
func TestSymlinkTargetFactPublishesIdentityAndLengthAfterOwnerUnlock(t *testing.T) {
	fixture := newNamespaceFixture(t)
	if err := fixture.layer.SetMetricsPublisher(nil); err != nil {
		t.Fatal(err)
	}
	publisher := &recordingMetricsPublisher{}
	if err := fixture.layer.SetMetricsPublisher(publisher); err != nil {
		t.Fatal(err)
	}
	publisher.mu.Lock()
	publisher.events = nil
	publisher.mu.Unlock()
	target := "../対象/with-length"
	created, err := fixture.layer.Symlink(SymlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "symbol", Target: target})
	if err != nil {
		t.Fatal(err)
	}
	events := publisher.snapshot()
	var found bool
	for _, event := range events {
		fact, ok := event.(metrics.OrchestrationSymlinkTargetChanged)
		if ok && fact.ObjectID == created.ObjectID && fact.Present && fact.TargetBytes == uint64(len(target)) {
			found = true
		}
		if _, legacy := event.(metrics.RuntimeContributionEvent); legacy && event.Kind() == metrics.EventRuntimeContributionChanged {
			t.Fatalf("Symlink mutation published legacy runtime contribution: %#v", event)
		}
	}
	if !found {
		t.Fatalf("Symlink target fact not published: %#v", events)
	}
	fixture.layer.updateRuntimeSource("namespace", metrics.MutationSymlinkTargetChanged, func(memory *RuntimeMemoryMetrics) { memory.SymlinkTargetBytes += 999 })
	fixture.layer.metrics.mu.RLock()
	legacyBytes := fixture.layer.metrics.contributions["namespace"].SymlinkTargetBytes
	fixture.layer.metrics.mu.RUnlock()
	if legacyBytes != 0 {
		t.Fatalf("Symlink Producer retained an aggregate byte count: %d", legacyBytes)
	}
}

func TestSymlinkTargetBootstrapSeedsLoadedTargetsAndRemovalUsesRetainedLength(t *testing.T) {
	fixture := newNamespaceFixture(t)
	if err := fixture.layer.SetMetricsPublisher(nil); err != nil {
		t.Fatal(err)
	}
	target := "bootstrap/target/path"
	created, err := fixture.layer.Symlink(SymlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "bootstrap-link", Target: target})
	if err != nil {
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
	if err := fixture.layer.SetMetricsPublisher(queue); err != nil {
		t.Fatal(err)
	}
	got, err := queue.GetRuntimeAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if got.SymlinkTargetBytes != uint64(len(target)) || got.NamespaceObjectCount != 2 || got.HeaderIndexEntries != 2 || got.DirectoryEntryCount != 1 {
		t.Fatalf("bootstrapped runtime aggregate = %+v, want symlink bytes %d and namespace/header/directory counts 2/2/1", got, len(target))
	}
	if _, err := fixture.layer.Unlink(UnlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "bootstrap-link"}); err != nil {
		t.Fatal(err)
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err = queue.GetRuntimeAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if got.SymlinkTargetBytes != 0 {
		t.Fatalf("SymlinkTargetBytes after seeded target removal = %d, want 0", got.SymlinkTargetBytes)
	}
	_ = created
}

// MetricsEventContractTest: orchestration-directory-entry-changed
// MetricsContractTest: symlink-target-changed
func TestGetMetricsTracksNamespaceAndSymlinkMutations(t *testing.T) {
	fixture := newNamespaceFixture(t)
	waitForMetricsEvents(t, fixture.layer)
	initial, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	created, err := fixture.layer.Create(CreateRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "file", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	target := "../target/file"
	link, err := fixture.layer.Symlink(SymlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "link", Target: target})
	if err != nil {
		t.Fatal(err)
	}
	waitForMetricsEvents(t, fixture.layer)
	current, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if current.RuntimeMemory.NamespaceObjectCount != initial.RuntimeMemory.NamespaceObjectCount+2 ||
		current.RuntimeMemory.HeaderIndexEntries != initial.RuntimeMemory.HeaderIndexEntries+2 ||
		current.RuntimeMemory.DirectoryEntryCount != initial.RuntimeMemory.DirectoryEntryCount+2 ||
		current.RuntimeMemory.SymlinkTargetBytes != initial.RuntimeMemory.SymlinkTargetBytes+uint64(len(target)) {
		t.Fatalf("metrics after Create/Symlink = %+v; initial = %+v", current.RuntimeMemory, initial.RuntimeMemory)
	}
	if _, err := fixture.layer.Unlink(UnlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "link"}); err != nil {
		t.Fatal(err)
	}
	waitForMetricsEvents(t, fixture.layer)
	afterRemoval, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if afterRemoval.RuntimeMemory.NamespaceObjectCount != initial.RuntimeMemory.NamespaceObjectCount+2 ||
		afterRemoval.RuntimeMemory.HeaderIndexEntries != initial.RuntimeMemory.HeaderIndexEntries+2 ||
		afterRemoval.RuntimeMemory.DirectoryEntryCount != initial.RuntimeMemory.DirectoryEntryCount+1 ||
		afterRemoval.RuntimeMemory.DeletionQueueEntries != initial.RuntimeMemory.DeletionQueueEntries+1 ||
		afterRemoval.RuntimeMemory.SymlinkTargetBytes != initial.RuntimeMemory.SymlinkTargetBytes {
		t.Fatalf("metrics after Symlink removal = %+v; initial = %+v", afterRemoval.RuntimeMemory, initial.RuntimeMemory)
	}
	if _, err := fixture.layer.Unlink(UnlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "file"}); err != nil {
		t.Fatal(err)
	}

	replacementTarget := "destination-symlink-target"
	if _, err := fixture.layer.Symlink(SymlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "replace-link", Target: replacementTarget}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Create(CreateRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "replacement-source", Mode: 0644}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Rename(RenameRequest{Context: context.Background(), SourceParentID: fixture.rootID, SourceName: "replacement-source", DestinationParentID: fixture.rootID, DestinationName: "replace-link"}); err != nil {
		t.Fatal(err)
	}
	waitForMetricsEvents(t, fixture.layer)
	afterReplacement, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if afterReplacement.RuntimeMemory.SymlinkTargetBytes != initial.RuntimeMemory.SymlinkTargetBytes {
		t.Fatalf("SymlinkTargetBytes after Rename destination replacement = %d, want %d", afterReplacement.RuntimeMemory.SymlinkTargetBytes, initial.RuntimeMemory.SymlinkTargetBytes)
	}
	_ = created
	_ = link
}

// MetricsInventoryContractTest: physical-file-removed-present
func TestDistributionObjectRemovalUpdatesPhysicalInventoryEvents(t *testing.T) {
	fixture := newWriteFixture(t)
	before := metricsInventorySnapshotForTest(t, fixture.layer)
	if before.Inventory.RegisteredPhysicalFileCount == 0 {
		t.Fatal("fixture has no registered physical files")
	}
	if _, err := fixture.layer.distribution.DeleteObject(distribution.DeleteObjectRequest{Context: context.Background(), ObjectID: fixture.fileID}); err != nil {
		t.Fatal(err)
	}
	after := metricsInventorySnapshotForTest(t, fixture.layer)
	if after.Inventory.RegisteredPhysicalFileCount >= before.Inventory.RegisteredPhysicalFileCount {
		t.Fatalf("registered physical files did not decrease after DeleteObject: before=%d after=%d", before.Inventory.RegisteredPhysicalFileCount, after.Inventory.RegisteredPhysicalFileCount)
	}
	if after.Inventory.ConfirmedMissingFileCount != before.Inventory.ConfirmedMissingFileCount {
		t.Fatalf("DeleteObject incorrectly changed confirmed Missing count: before=%d after=%d", before.Inventory.ConfirmedMissingFileCount, after.Inventory.ConfirmedMissingFileCount)
	}
}

// MetricsInventoryContractTest: namespace-unlinked
func TestUnlinkDoesNotChangePhysicalInventory(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "unlink-file", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	before := metricsInventorySnapshotForTest(t, fixture.layer)
	object := fixture.layer.getObject(created.ObjectID)
	if object == nil || object.header.ParentID == nil {
		t.Fatal("fixture File is not linked into Namespace")
	}
	if _, err := fixture.layer.Unlink(UnlinkRequest{Context: context.Background(), ParentID: *object.header.ParentID, Name: object.header.Name}); err != nil {
		t.Fatal(err)
	}
	after := metricsInventorySnapshotForTest(t, fixture.layer)
	if after.Inventory.RegisteredPhysicalFileCount < before.Inventory.RegisteredPhysicalFileCount || after.Inventory.ConfirmedMissingFileCount != before.Inventory.ConfirmedMissingFileCount {
		t.Fatalf("Unlink removed physical inventory or changed Missing classification: before=%+v after=%+v", before.Inventory, after.Inventory)
	}
}

func TestGetMetricsDoesNotAcquireAllObjectLocks(t *testing.T) {
	fixture := newWriteFixture(t)
	group, err := fixture.layer.lockAllObjects(objectLockExclusive)
	if err != nil {
		t.Fatal(err)
	}
	completed := make(chan error, 1)
	go func() {
		_, metricsErr := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
		completed <- metricsErr
	}()
	select {
	case err := <-completed:
		group.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(250 * time.Millisecond):
		group.Unlock()
		<-completed
		t.Fatal("GetMetrics waited for the all-Object lock")
	}
}

type aggregateOnlyMetricsPublisher struct {
	aggregate metrics.RuntimeAggregate
}

func (publisher aggregateOnlyMetricsPublisher) Publish(context.Context, metrics.Event) error {
	return nil
}
func (publisher aggregateOnlyMetricsPublisher) GetRuntimeAggregate() (metrics.RuntimeAggregate, error) {
	return publisher.aggregate, nil
}

func TestGetMetricsSummaryOnlyReadsO1ReducerAggregate(t *testing.T) {
	publisher := aggregateOnlyMetricsPublisher{aggregate: metrics.RuntimeAggregate{
		RuntimeValues:             metrics.RuntimeValues{NamespaceObjectCount: 42, DirectoryEntryCount: 17},
		RecoverableMissingFiles:   3,
		UnrecoverableMissingFiles: 2,
	}}
	layer := &Orchestration{metricsPublisher: publisher}
	got, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.RuntimeMemory.NamespaceObjectCount != 42 || got.RuntimeMemory.DirectoryEntryCount != 17 || got.RecoverableMissingFileCount != 3 || got.UnrecoverableMissingFileCount != 2 {
		t.Fatalf("summary metrics = %+v", got)
	}
}

// MetricsEventContractTest: orchestration-directory-entry-changed
func TestDirectoryEntryReducerTracksLinkRenameMoveAndRemoval(t *testing.T) {
	fixture := newNamespaceFixture(t)
	assertCount := func(want uint64) {
		t.Helper()
		waitForMetricsEvents(t, fixture.layer)
		got, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		if got.RuntimeMemory.DirectoryEntryCount != want {
			t.Fatalf("DirectoryEntryCount = %d, want %d", got.RuntimeMemory.DirectoryEntryCount, want)
		}
	}

	file, err := fixture.layer.Create(CreateRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "file", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	assertCount(1)
	if _, err := fixture.layer.Link(LinkRequest{Context: context.Background(), SourceID: file.ObjectID, ParentID: fixture.rootID, Name: "alias"}); err != nil {
		t.Fatal(err)
	}
	assertCount(2)
	if _, err := fixture.layer.Rename(RenameRequest{Context: context.Background(), SourceParentID: fixture.rootID, SourceName: "alias", DestinationParentID: fixture.rootID, DestinationName: "renamed-alias"}); err != nil {
		t.Fatal(err)
	}
	assertCount(2)

	sourceDir, err := fixture.layer.Mkdir(MkdirRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "source-dir", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	assertCount(3)
	destinationDir, err := fixture.layer.Mkdir(MkdirRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "destination-dir", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	assertCount(4)
	childDir, err := fixture.layer.Mkdir(MkdirRequest{Context: context.Background(), ParentID: sourceDir.ObjectID, Name: "child", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	assertCount(5)
	if _, err := fixture.layer.Rename(RenameRequest{Context: context.Background(), SourceParentID: sourceDir.ObjectID, SourceName: "child", DestinationParentID: destinationDir.ObjectID, DestinationName: "moved-child"}); err != nil {
		t.Fatal(err)
	}
	assertCount(5)
	if _, err := fixture.layer.Rmdir(RmdirRequest{Context: context.Background(), ParentID: destinationDir.ObjectID, Name: "moved-child"}); err != nil {
		t.Fatal(err)
	}
	assertCount(4)
	if _, err := fixture.layer.Rmdir(RmdirRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "source-dir"}); err != nil {
		t.Fatal(err)
	}
	assertCount(3)
	if _, err := fixture.layer.Rmdir(RmdirRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "destination-dir"}); err != nil {
		t.Fatal(err)
	}
	assertCount(2)

	if _, err := fixture.layer.Symlink(SymlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "symbol", Target: "target"}); err != nil {
		t.Fatal(err)
	}
	assertCount(3)
	if _, err := fixture.layer.Rename(RenameRequest{Context: context.Background(), SourceParentID: fixture.rootID, SourceName: "symbol", DestinationParentID: fixture.rootID, DestinationName: "renamed-symbol"}); err != nil {
		t.Fatal(err)
	}
	assertCount(3)
	if _, err := fixture.layer.Unlink(UnlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "renamed-symbol"}); err != nil {
		t.Fatal(err)
	}
	assertCount(2)
	if _, err := fixture.layer.Unlink(UnlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "renamed-alias"}); err != nil {
		t.Fatal(err)
	}
	assertCount(1)
	if _, err := fixture.layer.Unlink(UnlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "file"}); err != nil {
		t.Fatal(err)
	}
	assertCount(0)
	_ = childDir
}

func TestRenameReplacingDirectoryPublishesEntryCountChange(t *testing.T) {
	fixture := newNamespaceFixture(t)
	if _, err := fixture.layer.Mkdir(MkdirRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "source", Mode: 0755}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Mkdir(MkdirRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "destination", Mode: 0755}); err != nil {
		t.Fatal(err)
	}
	waitForMetricsEvents(t, fixture.layer)
	before, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Rename(RenameRequest{Context: context.Background(), SourceParentID: fixture.rootID, SourceName: "source", DestinationParentID: fixture.rootID, DestinationName: "destination"}); err != nil {
		t.Fatal(err)
	}
	waitForMetricsEvents(t, fixture.layer)
	after, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if after.RuntimeMemory.DirectoryEntryCount+1 != before.RuntimeMemory.DirectoryEntryCount {
		t.Fatalf("DirectoryEntryCount after replacing an empty directory = %d, before=%d", after.RuntimeMemory.DirectoryEntryCount, before.RuntimeMemory.DirectoryEntryCount)
	}
}
