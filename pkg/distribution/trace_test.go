package distribution

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type testTraceRecorder struct {
	mu         sync.Mutex
	enabled    bool
	operations []string
}

func (r *testTraceRecorder) IsEnabled() bool { return r.enabled }

func (r *testTraceRecorder) Record(operation string, _ time.Time, _ error) {
	r.mu.Lock()
	r.operations = append(r.operations, operation)
	r.mu.Unlock()
}

func TestLockStripeRecordsWaitAndHoldWhenTracingEnabled(t *testing.T) {
	recorder := &testTraceRecorder{enabled: true}
	layer := &Distribution{stripeLocks: make(map[stripeIDKey]*stripeLockEntry), versionLocks: make(map[versionIDKey]*versionLockEntry), trace: recorder}
	key := stripeIDKey{}

	unlockStripe, unlockMap := layer.lockStripe(key, false)
	unlockMap()
	unlockStripe()

	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if len(recorder.operations) != 2 {
		t.Fatalf("recorded operations = %v, want lock wait and hold", recorder.operations)
	}
	if recorder.operations[0] != "Distribution.StripeLockWait" || recorder.operations[1] != "Distribution.StripeLockHold" {
		t.Fatalf("recorded operations = %v, want [StripeLockWait StripeLockHold]", recorder.operations)
	}
}

func TestInternalTraceSpanIsNoopWhenTracingDisabled(t *testing.T) {
	recorder := &testTraceRecorder{}
	layer := &Distribution{trace: recorder}
	finish := layer.startTraceSpan("NotRecorded")
	finish(nil)

	if len(recorder.operations) != 0 {
		t.Fatalf("recorded operations = %v, want none", recorder.operations)
	}
}

func TestReadWriteRecordsInternalProcessingSpans(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 4)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	recorder := &testTraceRecorder{enabled: true}
	created.Layer.SetTraceRecorder(recorder)
	objectID := testObjectID()
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 0, ChunkSize: 8,
		Layout: Layout{Type: LayoutParity, NumChunks: 3}, IOIndexes: []int{0, 1, 2, 3}, Data: []byte("internal trace"),
	}); err != nil {
		t.Fatal(err)
	}

	created.Layer.mapMu.Lock()
	for no, location := range created.Layer.objects[objectID][0].chunks {
		location.data = nil
		created.Layer.objects[objectID][0].chunks[no] = location
		created.Layer.versions[stripeIDKey{objectID: objectID, stripeID: 0}][created.Layer.objects[objectID][0].version].chunks[no] = location
	}
	created.Layer.mapMu.Unlock()

	if _, err := created.Layer.ReadStripe(ReadStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 0, ChunkSize: 8,
	}); err != nil {
		t.Fatal(err)
	}

	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	found := make(map[string]bool)
	for _, operation := range recorder.operations {
		found[operation] = true
	}
	for _, operation := range []string{
		"Distribution.StripeLockWait",
		"Distribution.StripeLockHold",
		"Distribution.StripeVersionAllocate",
		"Distribution.StripeVersionPublish",
		"Distribution.StripeVersionSelect",
		"Distribution.StripeSplit",
		"Distribution.ParityGenerate",
		"Distribution.ChunkEncode",
		"Distribution.VersionLockWait",
		"Distribution.ChunkDecode",
		"Distribution.StripeRestore",
		"IO.Write",
		"IO.Read",
	} {
		if !found[operation] {
			t.Errorf("trace missing %q; recorded %v", operation, recorder.operations)
		}
	}
}

func TestEvictChunkPayloadCacheClearsStripeAndVersionPayloads(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 4)})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachDistributionMetricsReducer(t, created.Layer)
	objectID := testObjectID()
	written, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 3, ChunkSize: 8,
		Layout: Layout{Type: LayoutParity, NumChunks: 3}, IOIndexes: []int{0, 1, 2, 3}, Data: []byte("evict me"),
	})
	if err != nil {
		t.Fatal(err)
	}
	key := stripeIDKey{objectID: objectID, stripeID: 3}
	created.Layer.mapMu.Lock()
	var wantEntries, wantBytes uint64
	for no, location := range created.Layer.objects[objectID][3].chunks {
		location.data = []byte("cached-payload")
		created.Layer.objects[objectID][3].chunks[no] = location
		created.Layer.enqueueChunkCacheResidency(objectID, 3, created.Layer.objects[objectID][3].version, no, metrics.DistributionChunkCacheCurrent, location, true)
		wantEntries++
		wantBytes += uint64(len(location.data))
	}
	for no, location := range created.Layer.versions[key][written.Version].chunks {
		location.data = []byte("cached-payload")
		created.Layer.versions[key][written.Version].chunks[no] = location
		created.Layer.enqueueChunkCacheResidency(objectID, 3, written.Version, no, metrics.DistributionChunkCacheVersion, location, true)
		wantEntries++
		wantBytes += uint64(len(location.data))
	}
	created.Layer.mapMu.Unlock()
	created.Layer.publishObjectMetrics()
	waitDistributionMetricsReducer(t, queue)
	before, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if before.CacheMemory.CachedChunkCount != wantEntries || before.CacheMemory.CachedChunkBytes != wantBytes {
		t.Fatalf("cached payload aggregate before eviction = %+v, want entries=%d bytes=%d", before.CacheMemory, wantEntries, wantBytes)
	}

	got, err := created.Layer.EvictChunkPayloadCache(EvictChunkPayloadCacheRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if got.EvictedEntries != wantEntries || got.EvictedBytes != wantBytes {
		t.Fatalf("eviction = %+v, want entries=%d bytes=%d", got, wantEntries, wantBytes)
	}
	waitDistributionMetricsReducer(t, queue)
	after, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if after.CacheMemory.CachedChunkCount != 0 || after.CacheMemory.CachedChunkBytes != 0 {
		t.Fatalf("cached payload aggregate after eviction = %+v", after.CacheMemory)
	}
	created.Layer.mapMu.RLock()
	defer created.Layer.mapMu.RUnlock()
	for no, location := range created.Layer.objects[objectID][3].chunks {
		if location.data != nil {
			t.Errorf("current Stripe chunk %d payload remains cached", no)
		}
	}
	for no, location := range created.Layer.versions[key][written.Version].chunks {
		if location.data != nil {
			t.Errorf("Version chunk %d payload remains cached", no)
		}
	}
}

type metadataTraceRecorder struct {
	mu                 sync.Mutex
	enabled            bool
	metadataOperations []string
	metadata           []shared.TraceMetadata
	operations         []string
}

func (r *metadataTraceRecorder) IsEnabled() bool { return r.enabled }
func (r *metadataTraceRecorder) Record(operation string, _ time.Time, _ error) {
	r.mu.Lock()
	r.operations = append(r.operations, operation)
	r.mu.Unlock()
}
func (r *metadataTraceRecorder) RecordWithMetadata(operation string, _ time.Time, _ error, metadata shared.TraceMetadata) {
	r.mu.Lock()
	r.operations = append(r.operations, operation)
	r.metadataOperations = append(r.metadataOperations, operation)
	r.metadata = append(r.metadata, metadata)
	r.mu.Unlock()
}

func TestWriteStripeSetTraceIncludesObjectAndStripeIDs(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 4)})
	if err != nil {
		t.Fatal(err)
	}
	recorder := &metadataTraceRecorder{enabled: true}
	created.Layer.SetTraceRecorder(recorder)
	objectID := testObjectID()
	_, err = created.Layer.WriteStripeSet(WriteStripeSetRequest{
		Context: context.Background(), ObjectID: objectID, Version: 1,
		StripeIDs: []storage.StripeID{0},
		LoadStripe: func(ctx context.Context, stripeID storage.StripeID) (WriteStripeRequest, error) {
			return WriteStripeRequest{
				Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: 8,
				Layout: Layout{Type: LayoutParity, NumChunks: 3}, IOIndexes: []int{0, 1, 2, 3}, Data: []byte("stripe data"),
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	for index, operation := range recorder.metadataOperations {
		if operation == "Distribution.WriteStripeSetWriteStripe" {
			metadata := recorder.metadata[index]
			if metadata.ObjectID != objectID.String() || metadata.StripeID != "0" {
				t.Fatalf("Stripe write trace metadata = %+v", metadata)
			}
			return
		}
	}
	t.Fatal("WriteStripeSetWriteStripe span was not recorded")
}
