package distribution

import (
	"context"
	"fmt"
	"testing"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/storage"
)

type recordingMetricsPublisher struct{ events []metrics.Event }

func (p *recordingMetricsPublisher) Publish(_ context.Context, event metrics.Event) error {
	p.events = append(p.events, event)
	return nil
}

func TestDistributionOrphanMetricsAreSeededAndRemovedByEvents(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	location := chunkLocation{
		ioIndex: 1,
		key:     storage.FileKey{ObjectID: objectID, StripeID: 7, StripeVersion: 3, LayoutID: storage.LayoutID{Type: 'M', DriveCount: 2, Role: storage.ChunkRoleData, Index: 1}},
	}
	created.Layer.mapMu.Lock()
	created.Layer.orphans[objectID] = []chunkLocation{location}
	created.Layer.mapMu.Unlock()
	queue := attachDistributionMetricsReducer(t, created.Layer)
	if err := queue.Publish(context.Background(), metrics.PhysicalFileCreated{FileKey: location.key}); err != nil {
		t.Fatal(err)
	}
	waitDistributionMetricsReducer(t, queue)
	details, err := queue.GetDistributionOrphans()
	if err != nil {
		t.Fatal(err)
	}
	if len(details) != 1 || details[0].DriveIndex != location.ioIndex || details[0].Key != location.key {
		t.Fatalf("seeded orphan details = %+v", details)
	}
	detailedMetrics, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), IncludeDetails: true})
	if err != nil {
		t.Fatal(err)
	}
	if detailedMetrics.CacheMemory.OrphanChunkEntries != 1 || detailedMetrics.Stripes.OrphanChunkCount != 1 || detailedMetrics.Stripes.ObjectCount != 1 || detailedMetrics.Stripes.StripeCount != 1 || len(detailedMetrics.OrphanChunks) != 1 || len(detailedMetrics.OrphanChunksByDrive) != 1 || detailedMetrics.OrphanChunksByDrive[0].OrphanChunkCount != 1 || len(detailedMetrics.Objects) != 1 || detailedMetrics.Objects[0].OrphanChunkCount != 1 {
		t.Fatalf("GetMetrics orphan projection = %+v", detailedMetrics)
	}
	unlockVersion := created.Layer.lockVersion(stripeIDKey{objectID: objectID, stripeID: location.key.StripeID}, location.key.StripeVersion, true)
	if _, err := created.Layer.deletePhysicalLocation(context.Background(), objectID, location); err != nil {
		unlockVersion()
		t.Fatal(err)
	}
	unlockVersion()
	created.Layer.publishObjectMetrics()
	waitDistributionMetricsReducer(t, queue)
	details, err = queue.GetDistributionOrphans()
	if err != nil {
		t.Fatal(err)
	}
	if len(details) != 0 {
		t.Fatalf("orphan details after removal = %+v", details)
	}
	detailedMetrics, err = created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), IncludeDetails: true})
	if err != nil {
		t.Fatal(err)
	}
	if detailedMetrics.CacheMemory.OrphanChunkEntries != 0 || detailedMetrics.Stripes.OrphanChunkCount != 0 || detailedMetrics.Stripes.ObjectCount != 0 || detailedMetrics.Stripes.StripeCount != 0 || len(detailedMetrics.OrphanChunks) != 0 || len(detailedMetrics.OrphanChunksByDrive) != 0 || len(detailedMetrics.Objects) != 0 {
		t.Fatalf("GetMetrics orphan projection after removal = %+v", detailedMetrics)
	}
}

func TestWriteStripePublishesCreatedPhysicalFiles(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	publisher := &recordingMetricsPublisher{}
	created.Layer.SetMetricsPublisher(publisher)
	if _, err := created.Layer.writeStripe(WriteStripeRequest{Context: context.Background(), ObjectID: testObjectID(), StripeID: 3, ChunkSize: 8, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("metrics")}); err != nil {
		t.Fatal(err)
	}
	createdCount := 0
	for _, event := range publisher.events {
		if _, ok := event.(metrics.PhysicalFileCreated); ok {
			createdCount++
		}
	}
	if createdCount != 2 {
		t.Fatalf("PhysicalFileCreated events = %d, want 2 (all events: %d)", createdCount, len(publisher.events))
	}
}

func TestReadStripePublishesMissingAndRestoredPhysicalFile(t *testing.T) {
	ios := makeIOs(t, 3)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	written, err := created.Layer.writeStripe(WriteStripeRequest{Context: context.Background(), ObjectID: testObjectID(), StripeID: 4, ChunkSize: 4, Layout: Layout{Type: LayoutParity, NumChunks: 2}, IOIndexes: []int{0, 1, 2}, Data: []byte("12345678")})
	if err != nil {
		t.Fatal(err)
	}
	key := storage.FileKey{ObjectID: testObjectID(), StripeVersion: written.Version, StripeID: 4, LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutParity), DriveCount: 3, Role: storage.ChunkRoleData, Index: 2}}
	if _, err := ios[1].Delete(physicalio.DeleteRequest{Context: context.Background(), Key: key}); err != nil {
		t.Fatal(err)
	}
	publisher := &recordingMetricsPublisher{}
	created.Layer.SetMetricsPublisher(publisher)
	if _, err := created.Layer.ReadStripe(ReadStripeRequest{Context: context.Background(), ObjectID: testObjectID(), StripeID: 4, ChunkSize: 4, RepairIOIndexes: []int{1, 0, 2}}); err != nil {
		t.Fatal(err)
	}
	missingCount, restoredCount := 0, 0
	for _, event := range publisher.events {
		switch event.(type) {
		case metrics.PhysicalFileMissingConfirmed:
			missingCount++
		case metrics.PhysicalFileRestored:
			restoredCount++
		}
	}
	if missingCount != 1 || restoredCount != 1 {
		t.Fatalf("physical transition events missing=%d restored=%d (all events: %d)", missingCount, restoredCount, len(publisher.events))
	}
	if _, err := ios[1].Read(physicalio.ReadRequest{Context: context.Background(), Key: key}); err != nil {
		t.Fatalf("restored physical file is not readable: %v", err)
	}
}

// MetricsEventContractTest: distribution-object-index-changed
// MetricsEventContractTest: distribution-current-stripe-changed
func TestDeletePhysicalLocationRemovesLastObjectAndStripeIndexes(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	written, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 5, ChunkSize: 8,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("metrics"),
	})
	if err != nil {
		t.Fatal(err)
	}
	initialFiles := []storage.FileKey{
		{ObjectID: objectID, StripeID: 5, StripeVersion: written.Version, LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1}},
		{ObjectID: objectID, StripeID: 5, StripeVersion: written.Version, LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 2}},
	}
	queue := attachDistributionMetricsReducerWithInitialFiles(t, created.Layer, initialFiles)
	waitDistributionMetricsReducer(t, queue)
	before, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if before.CacheMemory.ObjectIndexEntries != 1 || before.CacheMemory.StripeIndexEntries != 1 || before.CacheMemory.VersionIndexEntries != 1 {
		t.Fatalf("initial Distribution indexes = %+v", before.CacheMemory)
	}

	key := stripeIDKey{objectID: objectID, stripeID: 5}
	created.Layer.mapMu.RLock()
	locations := make([]chunkLocation, 0, len(created.Layer.versions[key][written.Version].chunks))
	for _, location := range created.Layer.versions[key][written.Version].chunks {
		locations = append(locations, location)
	}
	created.Layer.mapMu.RUnlock()
	if len(locations) != 2 {
		t.Fatalf("registered chunk locations = %d, want 2", len(locations))
	}
	for _, location := range locations {
		unlockVersion := created.Layer.lockVersion(key, written.Version, true)
		if _, err := created.Layer.deletePhysicalLocation(context.Background(), objectID, location); err != nil {
			unlockVersion()
			t.Fatal(err)
		}
		unlockVersion()
	}
	waitDistributionMetricsReducer(t, queue)
	after, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if after.CacheMemory.ObjectIndexEntries != 0 || after.CacheMemory.StripeIndexEntries != 0 || after.CacheMemory.VersionIndexEntries != 0 {
		t.Fatalf("Distribution indexes remained after final Stripe removal: %+v", after.CacheMemory)
	}
	if after.Stripes.ObjectCount != 0 || after.Stripes.StripeCount != 0 || after.Stripes.RecoverableVersionCount != 0 {
		t.Fatalf("Stripe aggregates remained after final Stripe removal: %+v", after.Stripes)
	}
	created.Layer.mapMu.RLock()
	_, objectIndexRetained := created.Layer.objects[objectID]
	created.Layer.mapMu.RUnlock()
	if objectIndexRetained {
		t.Fatal("empty Distribution Object index remained after deleting its last current Stripe")
	}
}

// MetricsEventContractTest: distribution-chunk-cache-residency-changed
func TestSetMetricsPublisherSeedsExistingChunkCacheResidency(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	written, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: context.Background(), ObjectID: objectID, StripeID: 8, ChunkSize: 8,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("cache"),
	})
	if err != nil {
		t.Fatal(err)
	}
	created.Layer.mapMu.Lock()
	var wantEntries, wantBytes uint64
	for no, location := range created.Layer.objects[objectID][8].chunks {
		location.data = []byte("current-payload")
		created.Layer.objects[objectID][8].chunks[no] = location
		wantEntries++
		wantBytes += uint64(len(location.data))
	}
	key := stripeIDKey{objectID: objectID, stripeID: 8}
	for no, location := range created.Layer.versions[key][written.Version].chunks {
		location.data = []byte("version-payload")
		created.Layer.versions[key][written.Version].chunks[no] = location
		wantEntries++
		wantBytes += uint64(len(location.data))
	}
	created.Layer.mapMu.Unlock()

	queue := attachDistributionMetricsReducer(t, created.Layer)
	waitDistributionMetricsReducer(t, queue)
	seeded, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if seeded.CacheMemory.CachedChunkCount != wantEntries || seeded.CacheMemory.CachedChunkBytes != wantBytes {
		t.Fatalf("publisher cache bootstrap = %+v, want entries=%d bytes=%d", seeded.CacheMemory, wantEntries, wantBytes)
	}
	if _, err := created.Layer.EvictChunkPayloadCache(EvictChunkPayloadCacheRequest{Context: context.Background()}); err != nil {
		t.Fatal(err)
	}
	waitDistributionMetricsReducer(t, queue)
	evicted, err := created.Layer.GetMetrics(GetMetricsRequest{Context: context.Background(), SummaryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if evicted.CacheMemory.CachedChunkCount != 0 || evicted.CacheMemory.CachedChunkBytes != 0 {
		t.Fatalf("cache aggregate after eviction = %+v", evicted.CacheMemory)
	}
}

func TestDeletePhysicalLocationPublishesRemoval(t *testing.T) {
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	written, err := created.Layer.writeStripe(WriteStripeRequest{Context: context.Background(), ObjectID: testObjectID(), StripeID: 5, ChunkSize: 8, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("metrics")})
	if err != nil {
		t.Fatal(err)
	}
	key := storage.FileKey{ObjectID: testObjectID(), StripeVersion: written.Version, StripeID: 5, LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 2}}
	location := created.Layer.versions[stripeIDKey{objectID: testObjectID(), stripeID: 5}][written.Version].chunks[chunkNo(0)]
	publisher := &recordingMetricsPublisher{}
	created.Layer.SetMetricsPublisher(publisher)
	if _, err := created.Layer.deletePhysicalLocation(context.Background(), testObjectID(), location); err != nil {
		t.Fatal(err)
	}
	created.Layer.publishObjectMetrics()
	removedCount := 0
	cacheRemovalCount := 0
	for _, event := range publisher.events {
		if _, ok := event.(metrics.DistributionChunkCacheResidencyChanged); ok {
			cacheRemovalCount++
		}
		if removed, ok := event.(metrics.PhysicalFileRemoved); ok {
			if removed.FileKey != location.key {
				t.Fatalf("removed FileKey = %+v, want %+v", removed.FileKey, key)
			}
			removedCount++
		}
	}
	if removedCount != 1 {
		t.Fatalf("PhysicalFileRemoved events = %d, want 1 (all events: %d)", removedCount, len(publisher.events))
	}
	if cacheRemovalCount != 0 {
		t.Fatalf("uncached physical deletion emitted %d cache-residency removals", cacheRemovalCount)
	}
}

type lockCheckingMetricsPublisher struct {
	layer  *Distribution
	failed bool
}

func (p *lockCheckingMetricsPublisher) Publish(_ context.Context, event metrics.Event) error {
	if !p.layer.mapMu.TryLock() {
		p.failed = true
		return nil
	}
	p.layer.mapMu.Unlock()
	if !p.layer.metricsPublisherMu.TryRLock() {
		p.failed = true
		return nil
	}
	p.layer.metricsPublisherMu.RUnlock()
	if !p.layer.metricsEventsMu.TryLock() {
		p.failed = true
		return nil
	}
	p.layer.metricsEventsMu.Unlock()
	return nil
}

// [MetricsPublishOutsideSourceLock]
func TestDistributionMetricsEventsPublishAfterMapUnlock(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	objectID := testObjectID()
	if _, err := created.Layer.writeStripe(WriteStripeRequest{Context: context.Background(), ObjectID: objectID, StripeID: 12, ChunkSize: 8, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("initial")}); err != nil {
		t.Fatal(err)
	}
	publisher := &lockCheckingMetricsPublisher{layer: created.Layer}
	created.Layer.SetMetricsPublisher(publisher)
	if _, err := created.Layer.writeStripe(WriteStripeRequest{Context: context.Background(), ObjectID: objectID, StripeID: 13, ChunkSize: 8, Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("metrics")}); err != nil {
		t.Fatal(err)
	}
	if publisher.failed {
		t.Fatal("Distribution published a Metrics event while mapMu was held")
	}
}

type lockCheckingDistributionPublisher struct {
	layer    *Distribution
	events   []metrics.Event
	lockHeld bool
}

func (p *lockCheckingDistributionPublisher) Publish(_ context.Context, event metrics.Event) error {
	if !p.layer.mapMu.TryLock() {
		p.lockHeld = true
		return fmt.Errorf("Distribution map lock held during Metrics Publish")
	}
	for _, entry := range p.layer.stripeLocks {
		if !entry.mu.TryLock() {
			p.lockHeld = true
			p.layer.mapMu.Unlock()
			return fmt.Errorf("Stripe lock held during Metrics Publish")
		}
		entry.mu.Unlock()
	}
	for _, entry := range p.layer.versionLocks {
		if !entry.mu.TryLock() {
			p.lockHeld = true
			p.layer.mapMu.Unlock()
			return fmt.Errorf("Version lock held during Metrics Publish")
		}
		entry.mu.Unlock()
	}
	p.layer.mapMu.Unlock()
	p.events = append(p.events, event)
	return nil
}

func TestChunkOperationAndOperationCompletionPublishExactlyOnceAfterUnlock(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	publisher := &lockCheckingDistributionPublisher{layer: created.Layer}
	created.Layer.SetMetricsPublisher(publisher)
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: context.Background(), ObjectID: testObjectID(), StripeID: 17,
		ChunkSize: 8, Layout: Layout{Type: LayoutMirror, NumChunks: 2},
		IOIndexes: []int{0, 1}, Data: []byte("exactly"),
	}); err != nil {
		t.Fatal(err)
	}
	if publisher.lockHeld {
		t.Fatal("Metrics Publisher ran while a Distribution lock was held")
	}
	var operationCount, chunkWriteCount int
	operationIndex, lastChunkWriteIndex := -1, -1
	for index, event := range publisher.events {
		switch value := event.(type) {
		case metrics.DomainOperationCompleted:
			if value.Name == "WriteStripe" {
				operationCount++
				operationIndex = index
				if !value.Success {
					t.Fatalf("WriteStripe operation unexpectedly failed: %+v", value)
				}
			}
		case metrics.DistributionChunkOperationCompleted:
			if value.Operation == metrics.DistributionChunkWrite {
				chunkWriteCount++
				lastChunkWriteIndex = index
				if !value.Success {
					t.Fatalf("chunk write unexpectedly failed: %+v", value)
				}
			}
		}
	}
	if operationCount != 1 || chunkWriteCount != 2 {
		t.Fatalf("WriteStripe operation events=%d, physical Chunk Write events=%d; want 1 and 2 (all=%#v)", operationCount, chunkWriteCount, publisher.events)
	}
	if lastChunkWriteIndex >= operationIndex {
		t.Fatalf("OperationCompleted preceded its Chunk Write facts: %#v", publisher.events)
	}
}

func TestDistributionOperationWrappersPublishExactlyOnceOnEarlyReturn(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	publisher := &recordingMetricsPublisher{}
	created.Layer.SetMetricsPublisher(publisher)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	objectID := testObjectID()
	operations := []struct {
		name string
		call func() error
	}{
		{"ReadStripe", func() error {
			_, err := created.Layer.ReadStripe(ReadStripeRequest{Context: ctx, ObjectID: objectID, ChunkSize: 8})
			return err
		}},
		{"WriteStripe", func() error {
			_, err := created.Layer.writeStripe(WriteStripeRequest{Context: ctx, ObjectID: objectID, ChunkSize: 8})
			return err
		}},
		{"WriteStripeSet", func() error {
			_, err := created.Layer.WriteStripeSet(WriteStripeSetRequest{Context: ctx, ObjectID: objectID})
			return err
		}},
		{"DeleteObject", func() error {
			_, err := created.Layer.DeleteObject(DeleteObjectRequest{Context: ctx, ObjectID: objectID})
			return err
		}},
		{"ListObjects", func() error { _, err := created.Layer.ListObjects(ListObjectsRequest{Context: ctx}); return err }},
		{"GetStripeInfo", func() error {
			_, err := created.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: objectID})
			return err
		}},
		{"ListStripeInfos", func() error {
			_, err := created.Layer.ListStripeInfos(ListStripeInfosRequest{Context: ctx, ObjectID: objectID})
			return err
		}},
		{"SyncObject", func() error {
			_, err := created.Layer.SyncObject(SyncObjectRequest{Context: ctx, ObjectID: objectID})
			return err
		}},
		{"GetCapacity", func() error { _, err := created.Layer.GetCapacity(CapacityRequest{Context: ctx}); return err }},
		{"ListObjectPhysicalVersions", func() error {
			_, err := created.Layer.ListObjectPhysicalVersions(ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: objectID})
			return err
		}},
		{"CleanupPhysicalVersion", func() error {
			_, err := created.Layer.CleanupPhysicalVersion(CleanupPhysicalVersionRequest{IOIndex: -1})
			return err
		}},
		{"ObjectDriveIndexes", func() error {
			_, err := created.Layer.ObjectDriveIndexes(ObjectDriveIndexesRequest{Context: ctx, ObjectID: objectID})
			return err
		}},
		{"EvictChunkPayloadCache", func() error {
			_, err := created.Layer.EvictChunkPayloadCache(EvictChunkPayloadCacheRequest{Context: ctx})
			return err
		}},
	}
	for _, operation := range operations {
		before := len(publisher.events)
		if err := operation.call(); err == nil {
			t.Errorf("%s early-return fixture unexpectedly succeeded", operation.name)
		}
		count := 0
		for _, event := range publisher.events[before:] {
			if completed, ok := event.(metrics.DomainOperationCompleted); ok && completed.Domain == metrics.DomainDistribution && completed.Name == operation.name {
				count++
				if completed.Success {
					t.Errorf("%s early-return event marked success", operation.name)
				}
			}
		}
		if count != 1 {
			t.Errorf("%s emitted %d completion events, want exactly one; events=%#v", operation.name, count, publisher.events[before:])
		}
	}
}

func TestChunkWriteFailureIsCountedOncePerPhysicalAttempt(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 2)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	publisher := &lockCheckingDistributionPublisher{layer: created.Layer}
	created.Layer.SetMetricsPublisher(publisher)
	objectID := testObjectID()
	occupied := storage.FileKey{
		ObjectID: objectID, StripeVersion: 1, StripeID: 23,
		LayoutID: storage.LayoutID{Type: storage.LayoutType(LayoutMirror), DriveCount: 2, Role: storage.ChunkRoleData, Index: 1},
	}
	if _, err := ios[0].Write(physicalio.WriteRequest{Context: ctx, Key: occupied, Data: []byte("occupied")}); err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 23, ChunkSize: 8,
		Layout: Layout{Type: LayoutMirror, NumChunks: 2}, IOIndexes: []int{0, 1}, Data: []byte("partial"),
	}); err == nil {
		t.Fatal("WriteStripe succeeded despite the injected physical FileKey collision")
	}
	if publisher.lockHeld {
		t.Fatal("Metrics Publisher ran while a Distribution lock was held")
	}
	var operationFailures, chunkWriteSuccess, chunkWriteFailure int
	for _, event := range publisher.events {
		switch value := event.(type) {
		case metrics.DomainOperationCompleted:
			if value.Name == "WriteStripe" && !value.Success {
				operationFailures++
			}
		case metrics.DistributionChunkOperationCompleted:
			if value.Operation == metrics.DistributionChunkWrite {
				if value.Success {
					chunkWriteSuccess++
				} else {
					chunkWriteFailure++
				}
			}
		}
	}
	if operationFailures != 1 || chunkWriteSuccess != 1 || chunkWriteFailure != 1 {
		t.Fatalf("operation failures=%d, Chunk Write success=%d failure=%d; want 1/1/1 (events=%#v)", operationFailures, chunkWriteSuccess, chunkWriteFailure, publisher.events)
	}
}

func TestDistributionMetricsWaitForAllActiveStripeAndVersionLocks(t *testing.T) {
	created, err := New(NewRequest{IOs: makeIOs(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	publisher := &lockCheckingDistributionPublisher{layer: created.Layer}
	created.Layer.SetMetricsPublisher(publisher)
	firstStripe, firstMap := created.Layer.lockStripe(stripeIDKey{objectID: testObjectID(), stripeID: 31}, true)
	firstMap()
	firstVersion := created.Layer.lockVersion(stripeIDKey{objectID: testObjectID(), stripeID: 31}, 1, true)
	created.Layer.recordChunkOperation("Write", nil)
	firstVersion()
	if len(publisher.events) != 0 {
		t.Fatalf("event published while first Stripe lock remained active: %#v", publisher.events)
	}
	secondStripe, secondMap := created.Layer.lockStripe(stripeIDKey{objectID: testObjectID(), stripeID: 32}, true)
	secondMap()
	firstStripe()
	if len(publisher.events) != 0 {
		t.Fatalf("event published while another Stripe lock remained active: %#v", publisher.events)
	}
	secondStripe()
	if publisher.lockHeld {
		t.Fatal("Metrics Publisher ran while a Distribution lock was held")
	}
	chunkWrites := 0
	for _, event := range publisher.events {
		if value, ok := event.(metrics.DistributionChunkOperationCompleted); ok && value.Operation == metrics.DistributionChunkWrite {
			chunkWrites++
		}
	}
	if chunkWrites != 1 {
		t.Fatalf("queued Chunk Write events = %d, want exactly 1: %#v", chunkWrites, publisher.events)
	}
}
