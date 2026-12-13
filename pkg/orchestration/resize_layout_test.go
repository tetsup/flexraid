package orchestration

import (
	"bytes"
	"syscall"
	"testing"
)

// [PlacementResizeTransition]
// [GeometryBackedObjectPlacementPlan]
func TestGrowthReplansMirrorToParityWithinStripeZero(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDWR))
	const offset = uint64(3500)
	patch := []byte("x")
	if _, err := fixture.layer.WriteLocked(WriteRequest{
		Handle: writer, ObjectID: fixture.fileID, Offset: offset, Data: patch,
	}); err != nil {
		t.Fatalf("grow across Mirror Stripe 0 capacity: %v", err)
	}

	file := fixture.layer.objects[fixture.fileID].file
	if file.header.Layout.Mode != layoutModeStripe ||
		file.header.Layout.DataChunks != 3 ||
		file.header.Layout.ParityChunks != 1 {
		t.Fatalf("grown Layout = %+v, want 3+1 parity", file.header.Layout)
	}
	if len(file.stripeCache) != 1 || file.stripeCache[0] == nil {
		t.Fatalf("replanned cache = %v, want only Stripe 0", file.stripeCache)
	}

	reader := openWriteHandle(t, fixture.layer, fixture.fileID, uint32(syscall.O_RDONLY))
	got, err := fixture.layer.ReadLocked(ReadRequest{
		Handle: reader, ObjectID: fixture.fileID, Offset: 0, Size: uint32(offset + 1),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, int(offset+1))
	copy(want, fixture.payload)
	copy(want[int(offset):], patch)
	if !bytes.Equal(got.Data, want) {
		t.Fatal("Mirror-to-Parity growth changed existing data or sparse gap")
	}
}
