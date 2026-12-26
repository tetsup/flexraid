package distribution

import (
	"context"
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
	for _, event := range publisher.events {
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
