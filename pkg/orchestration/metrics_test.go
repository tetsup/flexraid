package orchestration

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
)

func TestGetMetricsTracksLogicalOperationsAndReadErrors(t *testing.T) {
	_, distributed := newEmptyDistribution(t)
	createdRoot, err := CreateRoot(CreateRootRequest{Distribution: distributed})
	if err != nil {
		t.Fatal(err)
	}
	layer := createdRoot.Layer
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

	// Returned maps and slices must not alias collector state.
	delete(got.Operations, "Create")
	got.ReadErrors.ByObject[0].OccurrenceCount = 999
	next, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if next.Operations["Create"].SuccessCount != 1 || next.ReadErrors.ByObject[0].OccurrenceCount == 999 {
		t.Fatalf("GetMetrics returned aliased state: %+v", next)
	}
}

func TestLogicalFileMissingStateUsesStripeRecoverability(t *testing.T) {
	fileID := testID("32345678-9abc-4def-8abc-1234567890ab")
	fileHeader := testHeader(objectKindFile, fileID, nil, nil, "file")
	fileHeader.Layout = layout{Mode: layoutModeMirror, ChunkSize: 64, DataChunks: 2}
	fileHeader.Size = 128

	cases := []struct {
		name            string
		stripes         []distribution.StripeVersionMetrics
		wantMissing     bool
		wantRecoverable bool
	}{
		{
			name: "current version missing one chunk but recoverable",
			stripes: []distribution.StripeVersionMetrics{{
				StripeID: 0, Current: true, Recoverable: true, Corrupted: true,
				ExpectedChunkCount: 2, PresentChunkCount: 1, MissingChunkIndexes: []uint8{1},
			}},
			wantMissing: true, wantRecoverable: true,
		},
		{
			name: "current version unrecoverable",
			stripes: []distribution.StripeVersionMetrics{{
				StripeID: 0, Current: true, Recoverable: false, Corrupted: true,
				ExpectedChunkCount: 2, PresentChunkCount: 0, MissingChunkIndexes: []uint8{0, 1},
			}},
			wantMissing: true, wantRecoverable: false,
		},
		{
			name: "no current version but recoverable version remains",
			stripes: []distribution.StripeVersionMetrics{{
				StripeID: 0, Recoverable: true,
			}},
			wantMissing: true, wantRecoverable: true,
		},
		{
			name:        "stripe absent",
			wantMissing: true, wantRecoverable: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotMissing, gotRecoverable := logicalFileMissingState(fileHeader, distribution.ObjectMetrics{
				ObjectID: fileID, Stripes: tc.stripes,
			})
			if gotMissing != tc.wantMissing || gotRecoverable != tc.wantRecoverable {
				t.Fatalf("logicalFileMissingState() = (%v,%v), want (%v,%v)",
					gotMissing, gotRecoverable, tc.wantMissing, tc.wantRecoverable)
			}
		})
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
	collector := newMetricsCollector()
	layer := &Orchestration{metrics: collector}
	objectA := testID("32345678-9abc-4def-8abc-1234567890ab")
	objectB := testID("42345678-9abc-4def-8abc-1234567890ab")
	for i := 0; i < recentMetricsLimit+5; i++ {
		var err error
		if i%2 == 0 {
			err = distribution.ErrStripeNotFound
		}
		collector.recordOperation("Read", time.Duration(i), err)
		if i%2 == 0 {
			layer.recordReadError(objectA, err)
		} else {
			layer.recordReadError(objectB, distribution.ErrDataCorrupted)
		}
	}
	operations, readErrors := collector.snapshot()
	recent := operations["Read"].Recent
	if recent.ProcessedCount != recentMetricsLimit || recent.SuccessCount != 500 || recent.FailureCount != 500 {
		t.Fatalf("recent operation window = %+v", recent)
	}
	if readErrors.Recent.OccurrenceCount != recentMetricsLimit || readErrors.Recent.UniqueObjectCount != 2 {
		t.Fatalf("recent read-error window = %+v", readErrors.Recent)
	}
}

// MetricsContractTest: stripe-cache-entry-changed
// MetricsContractTest: zero-range-changed
// MetricsContractTest: cache-lock-changed
func TestGetMetricsReturnsRetainedFileCacheSnapshot(t *testing.T) {
	fixture := newWriteFixture(t)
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
// MetricsContractTest: directory-entry-added-removed
// MetricsContractTest: symlink-target-changed
func TestGetMetricsTracksNamespaceAndSymlinkMutations(t *testing.T) {
	fixture := newNamespaceFixture(t)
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
	_ = created
	_ = link
}

// MetricsContractTest: distribution-state-changed
func TestMissingFileMetricsRefreshAfterDistributionObjectRemoval(t *testing.T) {
	fixture := newWriteFixture(t)
	fileObject := fixture.layer.objects[fixture.fileID]
	rootID := *fileObject.header.ParentID
	rootHeader := testHeader(objectKindDirectory, rootID, nil, nil, "")
	root := &runtimeObject{header: rootHeader, children: map[string]*runtimeObject{"file": fileObject}}
	fixture.layer.root = root
	fixture.layer.objects[rootID] = root
	fixture.layer.headers = map[shared.ObjectID]header{rootID: rootHeader, fixture.fileID: fileObject.header}
	if err := fixture.layer.refreshMetricsSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	before, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if before.RecoverableMissingFileCount != 0 || before.UnrecoverableMissingFileCount != 0 {
		t.Fatalf("initial missing-file metrics = (%d,%d), want (0,0)", before.RecoverableMissingFileCount, before.UnrecoverableMissingFileCount)
	}
	if _, err := fixture.layer.distribution.DeleteObject(distribution.DeleteObjectRequest{Context: context.Background(), ObjectID: fixture.fileID}); err != nil {
		t.Fatal(err)
	}
	if err := fixture.layer.refreshMissingFileStates(context.Background()); err != nil {
		t.Fatal(err)
	}
	after, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if after.UnrecoverableMissingFileCount != 1 || after.RecoverableMissingFileCount != 0 {
		t.Fatalf("missing-file metrics after Distribution removal = (%d,%d), want (0,1)", after.RecoverableMissingFileCount, after.UnrecoverableMissingFileCount)
	}
}

// MetricsContractTest: namespace-object-created-removed
func TestRuntimeMetricsContributionReplacementIsIdempotentAndExact(t *testing.T) {
	collector := newMetricsCollector()
	initial := RuntimeMemoryMetrics{NamespaceObjectCount: 2, HeaderIndexEntries: 2}
	if !collector.applyRuntimeContribution("event-1", "namespace-object-created-removed", "namespace", 1, initial) {
		t.Fatal("initial source contribution was rejected")
	}
	if collector.runtimeMemory != initial {
		t.Fatalf("initial aggregate = %+v, want %+v", collector.runtimeMemory, initial)
	}

	if collector.applyRuntimeContribution("event-1", "namespace-object-created-removed", "namespace", 1, initial) {
		t.Fatal("duplicate event was applied more than once")
	}
	if collector.applyRuntimeContribution("stale-event", "namespace-object-created-removed", "namespace", 1, initial) {
		t.Fatal("stale revision was applied")
	}

	next := RuntimeMemoryMetrics{NamespaceObjectCount: 5, HeaderIndexEntries: 4}
	if !collector.applyRuntimeContribution("event-2", "namespace-object-created-removed", "namespace", 2, next) {
		t.Fatal("source replacement was rejected")
	}
	if collector.runtimeMemory != next {
		t.Fatalf("aggregate after replacement = %+v, want %+v", collector.runtimeMemory, next)
	}
	if len(collector.runtimeContributions) != 1 {
		t.Fatalf("source contribution count = %d, want one replacement", len(collector.runtimeContributions))
	}

	aggregate, ok := aggregateRuntimeContributions(collector.runtimeContributions)
	if !ok || aggregate != collector.runtimeMemory {
		t.Fatalf("aggregate from unique sources = (%+v,%v), retained aggregate = %+v", aggregate, ok, collector.runtimeMemory)
	}
}

// MetricsContractTest: namespace-object-created-removed
func TestRuntimeMetricsContributionRejectsUnrelatedFieldsAndInvalidArithmetic(t *testing.T) {
	collector := newMetricsCollector()
	initial := RuntimeMemoryMetrics{NamespaceObjectCount: 1}
	if !collector.applyRuntimeContribution("event-1", "namespace-object-created-removed", "namespace", 1, initial) {
		t.Fatal("initial source contribution was rejected")
	}

	unrelated := RuntimeMemoryMetrics{NamespaceObjectCount: 1, DirectoryEntryCount: 1}
	if collector.applyRuntimeContribution("event-2", "namespace-object-created-removed", "namespace", 2, unrelated) {
		t.Fatal("mutation changed a field outside its declared coverage")
	}
	if collector.runtimeMemory != initial {
		t.Fatalf("rejected mutation changed aggregate: %+v", collector.runtimeMemory)
	}

	if _, ok := applyMetricDelta(0, 1, 0); ok {
		t.Fatal("aggregate underflow was silently clamped")
	}
	if _, ok := applyMetricDelta(^uint64(0), 0, 1); ok {
		t.Fatal("aggregate overflow was accepted")
	}
}

// MetricsContractTest: directory-entry-added-removed
// MetricsContractTest: distribution-state-changed
func TestUnlinkPreservesLogicalMissingFileMetricsForUnreachableFiles(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "missing-file", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	collector := fixture.layer.metrics
	collector.mu.Lock()
	collector.recoverableMissingFiles[created.ObjectID] = struct{}{}
	collector.mu.Unlock()
	collector.updateRuntimeSource("distribution-missing-files", "distribution-state-changed", func(value *RuntimeMemoryMetrics) {
		value.RecoverableMissingFiles = 1
	})
	before, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if before.RecoverableMissingFileCount != 1 {
		t.Fatalf("initial missing-file count = %d, want one", before.RecoverableMissingFileCount)
	}
	object := fixture.layer.getObject(created.ObjectID)
	if object == nil || object.header.ParentID == nil {
		t.Fatal("fixture File is not linked into Namespace")
	}
	if _, err := fixture.layer.Unlink(UnlinkRequest{
		Context: context.Background(), ParentID: *object.header.ParentID, Name: object.header.Name,
	}); err != nil {
		t.Fatal(err)
	}
	after, err := fixture.layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if after.RecoverableMissingFileCount != before.RecoverableMissingFileCount || after.UnrecoverableMissingFileCount != before.UnrecoverableMissingFileCount {
		t.Fatalf("missing-file counts after unlink = (%d,%d), want unchanged (%d,%d)", after.RecoverableMissingFileCount, after.UnrecoverableMissingFileCount, before.RecoverableMissingFileCount, before.UnrecoverableMissingFileCount)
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
