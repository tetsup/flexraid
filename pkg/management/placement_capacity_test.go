// [DrivePlacementCapacity] [PlacementReservationAdmission]
package management

import (
	"context"
	"errors"
	"syscall"
	"testing"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
)

func newPlacementCapacityManagement(t *testing.T, driveCount int) *Management {
	t.Helper()
	drives := make([]DriveConfig, driveCount)
	ios := make([]*physicalio.IO, driveCount)
	for index := range drives {
		root := t.TempDir()
		drives[index] = DriveConfig{Root: root, Mountpoint: root, WWN: "wwn-" + string(rune('0'+index))}
		ios[index] = physicalio.New(physicalio.NewRequest{Root: root}).Layer
	}
	layer, err := New(NewRequest{
		Config: Config{Disks: drives}, IOs: ios,
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
	})
	if err != nil {
		t.Fatalf("New Management: %v", err)
	}
	layer.scheduler = nil
	return layer
}

func TestPlacementCapacitySnapshotReadsIOOwnedLedger(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	if err := layer.ios[0].ReserveCapacity(context.Background(), []physicalio.CapacityReservation{
		{ID: "file-a", Bytes: 128}, {ID: "file-b", Bytes: 256},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := layer.PlacementCapacitySnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ReservedBytes != 384 {
		t.Fatalf("capacity projection = %+v", got)
	}
	if got[0].OperationalState != string(DriveOperationalUnavailable) || got[0].AllocatableBytes != 0 {
		t.Fatalf("uninitialized device must fail closed: %+v", got[0])
	}
}

func TestReservePlacementFilesRejectsUnavailableDriveWithoutMutation(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	err := layer.ReservePlacementFiles(context.Background(), []shared.PhysicalFileReservation{{IOIndex: 0, ID: "file-a", Bytes: 128}})
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("reserve error = %v, want ENOSPC", err)
	}
	snapshot, snapshotErr := layer.ios[0].GetCapacitySnapshot(context.Background())
	if snapshotErr != nil {
		t.Fatal(snapshotErr)
	}
	if snapshot.ReservedBytes != 0 {
		t.Fatalf("failed admission left I/O reservation behind: %+v", snapshot)
	}
}

func TestReleasePlacementFileDelegatesToOwningIO(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 2)
	if err := layer.ios[0].ReserveCapacity(context.Background(), []physicalio.CapacityReservation{
		{ID: "file-a", Bytes: 128}, {ID: "file-b", Bytes: 256},
	}); err != nil {
		t.Fatal(err)
	}
	if !layer.ReleasePlacementFile(0, "file-a") {
		t.Fatal("first physical file reservation was not released")
	}
	if layer.ReleasePlacementFile(0, "file-a") {
		t.Fatal("second release should be a no-op")
	}
	snapshot, err := layer.ios[0].GetCapacitySnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.ReservedBytes != 256 {
		t.Fatalf("releasing one file changed another file reservation: %+v", snapshot)
	}
	if layer.ReleasePlacementFile(1, "file-b") {
		t.Fatal("release used an I/O index that does not own the reservation")
	}
}

func TestReservePlacementFilesRejectsCancelledContext(t *testing.T) {
	layer := newPlacementCapacityManagement(t, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := layer.ReservePlacementFiles(ctx, []shared.PhysicalFileReservation{{IOIndex: 0, ID: "file-a", Bytes: 128}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("reserve error = %v, want context.Canceled", err)
	}
}
