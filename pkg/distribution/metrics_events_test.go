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
	if len(publisher.events) != 2 {
		t.Fatalf("published events = %d, want 2", len(publisher.events))
	}
	for _, event := range publisher.events {
		if _, ok := event.(metrics.PhysicalFileCreated); !ok {
			t.Fatalf("event = %T, want PhysicalFileCreated", event)
		}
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
	if len(publisher.events) != 2 {
		t.Fatalf("published events = %d, want MissingConfirmed + Restored: %#v", len(publisher.events), publisher.events)
	}
	if _, ok := publisher.events[0].(metrics.PhysicalFileMissingConfirmed); !ok {
		t.Fatalf("first event = %T", publisher.events[0])
	}
	if _, ok := publisher.events[1].(metrics.PhysicalFileRestored); !ok {
		t.Fatalf("second event = %T", publisher.events[1])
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
	if len(publisher.events) != 1 {
		t.Fatalf("published events = %d", len(publisher.events))
	}
	removed, ok := publisher.events[0].(metrics.PhysicalFileRemoved)
	if !ok || removed.FileKey != location.key {
		t.Fatalf("event = %#v, want removal for %+v", publisher.events[0], key)
	}
}
