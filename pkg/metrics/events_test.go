package metrics

import (
	"testing"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

var (
	_ Event = PhysicalFileCreated{}
	_ Event = PhysicalFileRemoved{}
	_ Event = PhysicalFileRemovedMissing{}
	_ Event = PhysicalFileMissingConfirmed{}
	_ Event = PhysicalFileRestored{}
	_ Event = NamespaceUnlinked{}
)

// MetricsContractTest: physical-file-created
// MetricsContractTest: physical-file-removed-present
// MetricsContractTest: physical-file-removed-missing
// MetricsContractTest: physical-file-read-failed
// MetricsContractTest: physical-file-restored
func TestPhysicalFileEventsCarryOnlyFileKey(t *testing.T) {
	key := storage.FileKey{
		ObjectID: shared.ObjectID{
			0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0x4d, 0xef,
			0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab,
		},
		StripeVersion: 7,
		LayoutID: storage.LayoutID{
			Type: 'X', DriveCount: 2, Role: storage.ChunkRoleData, Index: 1,
		},
		StripeID: 3,
	}

	tests := []struct {
		name  string
		event Event
		kind  EventKind
	}{
		{"created", PhysicalFileCreated{FileKey: key}, EventPhysicalFileCreated},
		{"removed-present", PhysicalFileRemoved{FileKey: key}, EventPhysicalFileRemovedPresent},
		{"removed-missing", PhysicalFileRemovedMissing{FileKey: key}, EventPhysicalFileRemovedMissing},
		{"read-failed", PhysicalFileMissingConfirmed{FileKey: key}, EventPhysicalFileReadFailed},
		{"restored", PhysicalFileRestored{FileKey: key}, EventPhysicalFileRestored},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := test.event.Kind(); got != test.kind {
				t.Fatalf("Kind() = %q, want %q", got, test.kind)
			}
			switch event := test.event.(type) {
			case PhysicalFileCreated:
				if event.FileKey != key {
					t.Fatalf("FileKey = %#v, want %#v", event.FileKey, key)
				}
			case PhysicalFileRemoved:
				if event.FileKey != key {
					t.Fatalf("FileKey = %#v, want %#v", event.FileKey, key)
				}
			case PhysicalFileRemovedMissing:
				if event.FileKey != key {
					t.Fatalf("FileKey = %#v, want %#v", event.FileKey, key)
				}
			case PhysicalFileMissingConfirmed:
				if event.FileKey != key {
					t.Fatalf("FileKey = %#v, want %#v", event.FileKey, key)
				}
			case PhysicalFileRestored:
				if event.FileKey != key {
					t.Fatalf("FileKey = %#v, want %#v", event.FileKey, key)
				}
			default:
				t.Fatalf("unexpected event type %T", test.event)
			}
		})
	}
}

// MetricsContractTest: namespace-unlinked
func TestNamespaceUnlinkedDoesNotCarryPhysicalInventory(t *testing.T) {
	objectID := shared.ObjectID{
		0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0x4d, 0xef,
		0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab,
	}
	event := NamespaceUnlinked{ObjectID: objectID}
	if event.Kind() != EventNamespaceUnlinked {
		t.Fatalf("Kind() = %q, want %q", event.Kind(), EventNamespaceUnlinked)
	}
	if event.ObjectID != objectID {
		t.Fatalf("ObjectID = %v, want %v", event.ObjectID, objectID)
	}
}
