package distribution

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/storage"
)

const recentOperationLimit = 1000

func attachDistributionMetricsReducer(t *testing.T, layer *Distribution) *metrics.EventQueue {
	t.Helper()
	return attachDistributionMetricsReducerWithInitialFiles(t, layer, nil)
}

func attachDistributionMetricsReducerWithInitialFiles(t *testing.T, layer *Distribution, initialFiles []storage.FileKey) *metrics.EventQueue {
	t.Helper()
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(initialFiles); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	layer.SetMetricsPublisher(queue)
	t.Cleanup(func() {
		queue.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := queue.Wait(ctx); err != nil {
			t.Errorf("wait Metrics reducer: %v", err)
		}
	})
	return queue
}
func waitDistributionMetricsReducer(t *testing.T, queue *metrics.EventQueue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := queue.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
}

// MetricsEventContractTest: distribution-integrity-error-observed
func TestIntegrityErrorsBeforePublisherAreRetainedAsIndividualFacts(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	created.Layer.recordIntegrityError()
	created.Layer.recordIntegrityError()
	created.Layer.metricsEventsMu.Lock()
	pending := append([]metrics.Event(nil), created.Layer.metricsPendingEvents...)
	created.Layer.metricsEventsMu.Unlock()
	if len(pending) != 2 {
		t.Fatalf("pending integrity facts = %d, want 2", len(pending))
	}
	for index, event := range pending {
		if _, ok := event.(metrics.DistributionIntegrityErrorObserved); !ok {
			t.Fatalf("pending fact %d = %T, want individual integrity observation", index, event)
		}
	}
	queue := attachDistributionMetricsReducer(t, created.Layer)
	waitDistributionMetricsReducer(t, queue)
	got, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.IntegrityErrorCount != 2 {
		t.Fatalf("integrity error count = %d, want 2", got.IntegrityErrorCount)
	}
}

func TestGetMetricsTracksOperationsAndState(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachDistributionMetricsReducer(t, created.Layer)
	id := testObjectID()
	data := []byte("metrics stripe")
	if _, err := created.Layer.writeStripe(WriteStripeRequest{Context: ctx, ObjectID: id, StripeID: 3, ChunkSize: 16, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: data}); err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 3, ChunkSize: 0}); err == nil {
		t.Fatal("expected invalid read")
	}
	read, err := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 3, ChunkSize: 16})
	if err != nil || !bytes.Equal(read.Data, data) {
		t.Fatalf("read = %q, %v", read.Data, err)
	}
	waitDistributionMetricsReducer(t, queue)
	got, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	write := got.Operations["WriteStripe"]
	if write.SuccessCount != 1 || write.FailureCount != 0 || write.Recent.ProcessedCount != 1 {
		t.Fatalf("write metrics: %+v", write)
	}
	if got.Chunks.Write.SuccessCount != 2 || got.Chunks.Write.RecentProcessedCount != 2 {
		t.Fatalf("chunk write metrics: %+v", got.Chunks.Write)
	}
	readMetrics := got.Operations["ReadStripe"]
	if readMetrics.SuccessCount != 1 || readMetrics.FailureCount != 1 || readMetrics.Recent.ProcessedCount != 2 {
		t.Fatalf("read metrics: %+v", readMetrics)
	}
	if got.Stripes.ObjectCount != 1 || got.Stripes.StripeCount != 1 || got.Stripes.RecoverableStripeCount != 1 {
		t.Fatalf("stripe metrics: %+v", got.Stripes)
	}
	if got.CacheMemory.ObjectIndexEntries != 1 || got.CacheMemory.StripeIndexEntries != 1 || got.CacheMemory.VersionIndexEntries != 1 {
		t.Fatalf("current index metrics: %+v", got.CacheMemory)
	}
	if _, ok := got.Operations["GetMetrics"]; ok {
		t.Fatal("GetMetrics must not count itself")
	}
	detailed, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx, IncludeDetails: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(detailed.Objects) != 1 || len(detailed.Objects[0].Stripes) != 1 {
		t.Fatalf("detailed inventory snapshot: %+v", detailed.Objects)
	}
	registered := detailed.Objects[0].Stripes[0].RegisteredFileKeys
	if len(registered) != 2 {
		t.Fatalf("registered FileKeys = %v, want two physical files", registered)
	}
	for _, key := range registered {
		if key.ObjectID != id || key.StripeID != 3 {
			t.Fatalf("unexpected registered FileKey: %+v", key)
		}
	}
}

func TestGetMetricsTracksCurrentObjectAndStripeIndexMembership(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	_, err = created.Layer.WriteStripeSet(WriteStripeSetRequest{
		Context: ctx, ObjectID: objectID, Version: 1, StripeIDs: []storage.StripeID{0, 1},
		LoadStripe: func(_ context.Context, stripeID storage.StripeID) (WriteStripeRequest, error) {
			return WriteStripeRequest{StripeID: stripeID, ChunkSize: 16, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("index metrics")}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	created.Layer.mapMu.RLock()
	initialFiles := make([]storage.FileKey, 0)
	for _, versions := range created.Layer.versions {
		for _, version := range versions {
			for _, location := range version.chunks {
				initialFiles = append(initialFiles, location.key)
			}
		}
	}
	created.Layer.mapMu.RUnlock()
	queue := attachDistributionMetricsReducerWithInitialFiles(t, created.Layer, initialFiles)
	waitDistributionMetricsReducer(t, queue)
	got, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx, SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.CacheMemory.ObjectIndexEntries != 1 || got.CacheMemory.StripeIndexEntries != 2 || got.CacheMemory.VersionIndexEntries != 2 {
		t.Fatalf("cache index counts after Stripe-set bootstrap = %+v", got.CacheMemory)
	}
	if got.Stripes.ObjectCount != 1 || got.Stripes.StripeCount != 2 {
		t.Fatalf("Object/Stripe union after bootstrap = %+v", got.Stripes)
	}
	created.Layer.mapMu.Lock()
	var cachedEntries, cachedBytes uint64
	for stripeID, stripe := range created.Layer.objects[objectID] {
		for chunk, location := range stripe.chunks {
			location.data = []byte("resident")
			stripe.chunks[chunk] = location
			created.Layer.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, true)
			cachedEntries++
			cachedBytes += uint64(len(location.data))
		}
	}
	for key, versions := range created.Layer.versions {
		for versionID, version := range versions {
			for chunk, location := range version.chunks {
				location.data = []byte("resident")
				version.chunks[chunk] = location
				created.Layer.enqueueChunkCacheResidency(key.objectID, key.stripeID, versionID, chunk, metrics.DistributionChunkCacheVersion, location, true)
				cachedEntries++
				cachedBytes += uint64(len(location.data))
			}
		}
	}
	created.Layer.mapMu.Unlock()
	created.Layer.publishObjectMetrics()
	waitDistributionMetricsReducer(t, queue)
	got, err = created.Layer.GetMetrics(GetMetricsRequest{Context: ctx, SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.CacheMemory.CachedChunkCount != cachedEntries || got.CacheMemory.CachedChunkBytes != cachedBytes {
		t.Fatalf("cached payload metrics before Object deletion = %+v, want entries=%d bytes=%d", got.CacheMemory, cachedEntries, cachedBytes)
	}
	if _, err := created.Layer.DeleteObject(DeleteObjectRequest{Context: ctx, ObjectID: objectID}); err != nil {
		t.Fatal(err)
	}
	waitDistributionMetricsReducer(t, queue)
	got, err = created.Layer.GetMetrics(GetMetricsRequest{Context: ctx, SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.CacheMemory.ObjectIndexEntries != 0 || got.CacheMemory.StripeIndexEntries != 0 || got.CacheMemory.VersionIndexEntries != 0 || got.CacheMemory.CachedChunkCount != 0 || got.CacheMemory.CachedChunkBytes != 0 {
		t.Fatalf("cache index/residency counts after Object deletion = %+v", got.CacheMemory)
	}
	if got.Stripes.ObjectCount != 0 || got.Stripes.StripeCount != 0 {
		t.Fatalf("Object/Stripe union after deletion = %+v", got.Stripes)
	}
}

func TestGetMetricsCountsRecoverableMissingChunk(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 3)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	id := testObjectID()
	written, err := created.Layer.writeStripe(WriteStripeRequest{Context: ctx, ObjectID: id, StripeID: 4, ChunkSize: 4, Layout: Layout{Type: LayoutParity, NumChunks: 2}, IOIndexes: []int{0, 1, 2}, Data: []byte("12345678")})
	if err != nil {
		t.Fatal(err)
	}
	key := storage.FileKey{ObjectID: id, StripeVersion: written.Version, StripeID: 4, LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutParity), DriveCount: 3, Role: storage.ChunkRoleData, Index: 2}}
	if _, err := ios[1].Delete(physicalio.DeleteRequest{Context: ctx, Key: key}); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachDistributionMetricsReducer(t, restarted.Layer)
	if _, err := restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 4, ChunkSize: 4}); err != nil {
		t.Fatal(err)
	}
	waitDistributionMetricsReducer(t, queue)
	got, err := restarted.Layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if got.Stripes.MissingChunkCount != 1 || got.RecoveryCount != 1 {
		t.Fatalf("metrics: %+v", got)
	}
}

func TestGetMetricsSnapshotIsIndependent(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	queue := attachDistributionMetricsReducer(t, created.Layer)
	if _, err := created.Layer.writeStripe(WriteStripeRequest{Context: ctx, ObjectID: testObjectID(), StripeID: 1, ChunkSize: 8, Layout: Layout{Type: LayoutMirror, NumChunks: 1}, IOIndexes: []int{0}, Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	waitDistributionMetricsReducer(t, queue)
	first, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	first.Operations["WriteStripe"] = OperationMetrics{FailureCount: 99}
	first.Stripes.StripeCount = 99
	second, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if second.Operations["WriteStripe"].SuccessCount != 1 || second.Stripes.StripeCount != 1 {
		t.Fatalf("snapshot leaked mutation: %+v", second)
	}
}

func TestGetMetricsRequiresContext(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.GetMetrics(GetMetricsRequest{}); err == nil {
		t.Fatal("expected nil context error")
	}
}

func TestGetMetricsRequiresReducerConnection(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background()}); err == nil {
		t.Fatal("GetMetrics succeeded without the shared Metrics reducer")
	}
}

func TestMetricsKeepOnlyLatestThousandSamples(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachDistributionMetricsReducer(t, created.Layer)
	for i := 0; i < recentOperationLimit+2; i++ {
		event := metrics.DomainOperationCompleted{Domain: metrics.DomainDistribution, Name: "WriteStripe", Duration: time.Duration(i), Success: true}
		if err := queue.Publish(context.Background(), event); err != nil {
			t.Fatal(err)
		}
		created.Layer.recordChunkOperation("Write", nil)
	}
	created.Layer.publishObjectMetrics()
	waitDistributionMetricsReducer(t, queue)
	got, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	operation := got.Operations["WriteStripe"]
	if operation.SuccessCount != recentOperationLimit+2 || operation.Recent.ProcessedCount != recentOperationLimit {
		t.Fatalf("operation recent window: %+v", operation)
	}
	if got.Chunks.Write.SuccessCount != recentOperationLimit+2 || got.Chunks.Write.RecentProcessedCount != recentOperationLimit {
		t.Fatalf("chunk recent window: %+v", got.Chunks.Write)
	}
}

func TestGetMetricsRetainsRuntimeUnreadableChunk(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachDistributionMetricsReducer(t, created.Layer)
	id := testObjectID()
	data := []byte("runtime missing")
	written, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: id, StripeID: 9, ChunkSize: 16,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: data,
	})
	if err != nil {
		t.Fatal(err)
	}
	key := storage.FileKey{
		ObjectID: id, StripeVersion: written.Version, StripeID: 9,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1},
	}
	if _, err := ios[0].Delete(physicalio.DeleteRequest{Context: ctx, Key: key}); err != nil {
		t.Fatal(err)
	}
	created.Layer.mapMu.Lock()
	info := created.Layer.objects[id][9]
	location := info.chunks[0]
	location.data = nil
	info.chunks[0] = location
	created.Layer.versions[stripeIDKey{objectID: id, stripeID: 9}][written.Version].chunks[0] = location
	created.Layer.mapMu.Unlock()

	read, err := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: id, StripeID: 9, ChunkSize: 16})
	if err != nil || !bytes.Equal(read.Data, data) {
		t.Fatalf("read = %q, %v", read.Data, err)
	}
	waitDistributionMetricsReducer(t, queue)
	got, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if got.Stripes.MissingChunkCount != 1 || got.Stripes.CorruptedStripeCount != 1 || got.RecoveryCount != 1 {
		t.Fatalf("runtime missing metrics: %+v", got)
	}
	if got.Chunks.Read.FailureCount == 0 {
		t.Fatalf("read failures not counted: %+v", got.Chunks.Read)
	}
}

func TestGetMetricsReadsReducerOwnedDistributionAggregates(t *testing.T) {
	ctx := context.Background()
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	created.Layer.SetMetricsPublisher(queue)
	objectID := testObjectID()
	if _, err := created.Layer.writeStripe(WriteStripeRequest{Context: ctx, ObjectID: objectID, StripeID: 7, ChunkSize: 8, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("metrics")}); err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := queue.WaitIdle(waitCtx); err != nil {
		t.Fatal(err)
	}
	got, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx, SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.CacheMemory.ObjectIndexEntries != 1 || got.CacheMemory.StripeIndexEntries != 1 || got.CacheMemory.VersionIndexEntries != 1 {
		t.Fatalf("cache aggregate: %+v", got.CacheMemory)
	}
	if got.Stripes.ObjectCount != 1 || got.Stripes.StripeCount != 1 || got.Stripes.RecoverableStripeCount != 1 || got.Stripes.RecoverableVersionCount != 1 {
		t.Fatalf("stripe aggregate: %+v", got.Stripes)
	}
	if got.Operations["WriteStripe"].SuccessCount != 1 || got.Chunks.Write.SuccessCount != 2 {
		snapshot, _ := queue.GetSnapshot()
		t.Fatalf("operation/chunk reducer metrics: %+v / %+v; revision=%d domain=%+v chunks=%+v lastErr=%v", got.Operations, got.Chunks, snapshot.Inventory.Revision, snapshot.DomainOperations, snapshot.DistributionChunks, queue.LastError())
	}

	// SummaryOnly must not wait for Distribution's metadata lock: the retained
	// aggregate is read directly from Metrics while mapMu is unavailable.
	created.Layer.mapMu.Lock()
	result := make(chan error, 1)
	go func() {
		_, readErr := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx, SummaryOnly: true})
		result <- readErr
	}()
	select {
	case readErr := <-result:
		if readErr != nil {
			t.Fatal(readErr)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("SummaryOnly GetMetrics waited for Distribution mapMu")
	}
	created.Layer.mapMu.Unlock()
	if _, err := created.Layer.DeleteObject(DeleteObjectRequest{Context: ctx, ObjectID: objectID}); err != nil {
		t.Fatal(err)
	}
	if err := queue.WaitIdle(waitCtx); err != nil {
		t.Fatal(err)
	}
	deleted, err := created.Layer.GetMetrics(GetMetricsRequest{Context: ctx, SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if deleted.CacheMemory.ObjectIndexEntries != 0 || deleted.CacheMemory.StripeIndexEntries != 0 || deleted.CacheMemory.VersionIndexEntries != 0 || deleted.Stripes.ObjectCount != 0 || deleted.Stripes.StripeCount != 0 {
		t.Fatalf("deleted Object contribution remained: %+v / %+v", deleted.CacheMemory, deleted.Stripes)
	}
	queue.Close()
	if err := queue.Wait(waitCtx); err != nil {
		t.Fatal(err)
	}
}

// MetricsEventContractTest: distribution-stripe-lock-count-changed
func TestStripeLockMetricsUseBoundedLockCountEvents(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachDistributionMetricsReducer(t, created.Layer)
	key := stripeIDKey{objectID: testObjectID(), stripeID: 11}
	unlockStripe, unlockMap := created.Layer.lockStripe(key, true)
	unlockMap()
	waitDistributionMetricsReducer(t, queue)

	locked, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if locked.CacheMemory.StripeLockEntries != 0 {
		t.Fatalf("active Stripe lock count was Published before unlock: %d", locked.CacheMemory.StripeLockEntries)
	}

	unlockStripe()
	created.Layer.publishObjectMetrics()
	waitDistributionMetricsReducer(t, queue)
	unlocked, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if unlocked.CacheMemory.StripeLockEntries != 0 {
		t.Fatalf("released Stripe lock count = %d, want 0", unlocked.CacheMemory.StripeLockEntries)
	}
}

func TestReadStripeRecoveryAndIntegrityEventsAreExactlyOnce(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	initial, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	data := []byte("recover me")
	written, err := initial.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 21, ChunkSize: 16,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: data,
	})
	if err != nil {
		t.Fatal(err)
	}
	key := storage.FileKey{ObjectID: objectID, StripeVersion: written.Version, StripeID: 21,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1}}
	path, err := key.Path()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ios[0].RootPath(), filepath.FromSlash(path)), []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachDistributionMetricsReducer(t, restarted.Layer)
	read, err := restarted.Layer.ReadStripe(ReadStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 21, ChunkSize: 16, RepairIOIndexes: []int{1},
	})
	if err != nil || !bytes.Equal(read.Data, data) || !read.Repaired {
		t.Fatalf("ReadStripe = %+v, %v", read, err)
	}
	waitDistributionMetricsReducer(t, queue)
	got, err := restarted.Layer.GetMetrics(GetMetricsRequest{Context: ctx, SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.IntegrityErrorCount != 1 || got.RecoveryCount != 1 || got.RecoveryFailureCount != 0 {
		t.Fatalf("recovery/integrity metrics = integrity:%d recovery:%d failures:%d; want 1/1/0", got.IntegrityErrorCount, got.RecoveryCount, got.RecoveryFailureCount)
	}
	if got.Chunks.Read.SuccessCount != 2 || got.Chunks.Read.FailureCount != 0 || got.Chunks.Delete.SuccessCount != 1 || got.Chunks.Write.SuccessCount != 1 || got.Chunks.Write.FailureCount != 0 {
		t.Fatalf("physical chunk attempts did not match the two replicas read and one corrupt replica replaced: %+v", got.Chunks)
	}
}

func TestReadStripeFailedRecoveryAndIntegrityEventsAreExactlyOnce(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	initial, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	written, err := initial.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 22, ChunkSize: 16,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("unrecoverable"),
	})
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	queue := attachDistributionMetricsReducer(t, restarted.Layer)
	stripeKey := stripeIDKey{objectID: objectID, stripeID: 22}
	restarted.Layer.mapMu.Lock()
	stripe := restarted.Layer.objects[objectID][22]
	version := restarted.Layer.versions[stripeKey][written.Version]
	stripe.chunks = make(map[chunkNo]chunkLocation)
	version.chunks = make(map[chunkNo]chunkLocation)
	restarted.Layer.mapMu.Unlock()
	if _, err := restarted.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: objectID, StripeID: 22, ChunkSize: 16}); err == nil {
		t.Fatal("ReadStripe unexpectedly recovered a Stripe with no physical chunks")
	}
	waitDistributionMetricsReducer(t, queue)
	got, err := restarted.Layer.GetMetrics(GetMetricsRequest{Context: ctx, SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.IntegrityErrorCount != 1 || got.RecoveryCount != 0 || got.RecoveryFailureCount != 1 {
		t.Fatalf("failed recovery/integrity metrics = integrity:%d recovery:%d failures:%d; want 1/0/1", got.IntegrityErrorCount, got.RecoveryCount, got.RecoveryFailureCount)
	}
	if got.Chunks.Read.FailureCount != 0 {
		t.Fatalf("no physical read was attempted after the in-memory chunk index was empty: %+v", got.Chunks.Read)
	}
}
