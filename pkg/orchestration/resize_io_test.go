package orchestration

import (
	"bytes"
	"context"
	"testing"

	"github.com/tetsup/flexraid/pkg/distribution"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

// [PlacementResizeTransition]
// removePhysicalStripeForTest makes a removed source Stripe unavailable. A
// resize that only retains an earlier logical range must not need this data.
func removePhysicalStripeForTest(t *testing.T, fixture writeFixture, stripeID storage.StripeID) {
	t.Helper()
	inventory, err := fixture.layer.distribution.ListObjectPhysicalVersions(
		distribution.ListObjectPhysicalVersionsRequest{
			Context: context.Background(), ObjectID: fixture.fileID,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	removed := false
	for _, version := range inventory.Versions {
		if version.StripeID != stripeID {
			continue
		}
		removed = true
		drives := make(map[int]struct{}, len(version.Locations))
		for _, location := range version.Locations {
			drives[location.IOIndex] = struct{}{}
		}
		for drive := range drives {
			_, err := fixture.layer.distribution.CleanupPhysicalVersion(
				distribution.CleanupPhysicalVersionRequest{
					Context: context.Background(), IOIndex: drive, ObjectID: fixture.fileID,
					StripeID: stripeID, Version: version.Version,
					Method: distribution.CleanupMethodDeleteOldVersion,
				},
			)
			if err != nil {
				t.Fatalf("remove physical Stripe %d on Drive %d: %v", stripeID, drive, err)
			}
		}
	}
	if !removed {
		t.Fatalf("fixture has no physical Version for Stripe %d", stripeID)
	}
}

// [PlacementResizeTransition]
// [PlacementResizeStripeChange]
func TestTruncateToStripeZeroDoesNotReadRemovedDataStripes(t *testing.T) {
	fixture, payload := newMultiStripeWriteFixture(t, cfg.DefaultChunkSize, 3, 777)
	for _, stripeID := range []storage.StripeID{1, 2, 3} {
		removePhysicalStripeForTest(t, fixture, stripeID)
	}

	size := uint64(1024)
	if _, err := fixture.layer.SetAttrLocked(SetAttrRequest{
		ObjectID: fixture.fileID, Size: &size,
	}); err != nil {
		t.Fatalf("truncate with unavailable removed Stripes: %v", err)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if file.header.Size != size || file.header.Layout.Mode != layoutModeMirror {
		t.Fatalf("truncated Header = %+v, want Mirror size %d", file.header, size)
	}
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, 0)
	got, err := fixture.layer.ReadLocked(ReadRequest{
		Handle: reader, ObjectID: fixture.fileID, Offset: 0, Size: uint32(size),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Data, payload[:size]) {
		t.Fatal("truncate did not preserve the retained Stripe 0 prefix")
	}
}

// [PlacementResizeTransition]
// [PlacementResizeStripeChange]
func TestTruncateRetainedStripeDoesNotReadRemovedTailStripes(t *testing.T) {
	fixture, payload := newMultiStripeWriteFixture(t, cfg.DefaultChunkSize, 3, 777)
	for _, stripeID := range []storage.StripeID{2, 3} {
		removePhysicalStripeForTest(t, fixture, stripeID)
	}

	firstCapacity := uint64(cfg.MinimumChunkSize)*3 - cfg.HeaderReservedSize
	size := firstCapacity + 4096
	if _, err := fixture.layer.SetAttrLocked(SetAttrRequest{
		ObjectID: fixture.fileID, Size: &size,
	}); err != nil {
		t.Fatalf("truncate with unavailable removed tail Stripes: %v", err)
	}
	file := fixture.layer.objects[fixture.fileID].file
	if file.header.Size != size || file.header.Layout.ChunkSize != 4096 {
		t.Fatalf("resized Header = %+v, want size %d and first data ChunkSize 4096", file.header, size)
	}
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, 0)
	got, err := fixture.layer.ReadLocked(ReadRequest{
		Handle: reader, ObjectID: fixture.fileID, Offset: 0, Size: uint32(size),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Data, payload[:size]) {
		t.Fatal("truncate did not preserve the retained logical prefix")
	}
}
