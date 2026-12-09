package management

import (
	"testing"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
)

func TestDeriveDriveControlState(t *testing.T) {
	policy := shared.DriveCleanupPermission{
		DeleteDeprecatedVersionsAllowed: true,
		PreserveAbnormalDataAllowed:     true,
		DeleteLogicalObjectsAllowed:     false,
	}
	available := physicalio.DeviceStatus{
		DeviceStatusAvailable:   true,
		DeviceIdentityAvailable: true,
		CapacityAvailable:       true,
		Capacity:                shared.Capacity{TotalBytes: 1000, FreeBytes: 700, AvailableBytes: 600},
		SMARTHealth:             physicalio.DeviceValue[string]{State: physicalio.ObservationSupported, Value: "passed"},
		PowerState:              physicalio.DeviceValue[string]{State: physicalio.ObservationSupported, Value: "standby"},
	}

	tests := []struct {
		name            string
		device          physicalio.DeviceStatus
		wantOperational DriveOperationalState
		wantPlacement   uint64
		wantSMART       string
		wantCleanup     shared.DriveCleanupPermission
	}{
		{
			name:            "available",
			device:          available,
			wantOperational: DriveOperationalAvailable,
			wantPlacement:   600,
			wantSMART:       "Healthy",
			wantCleanup:     policy,
		},
		{
			name: "device status unavailable",
			device: physicalio.DeviceStatus{
				DeviceIdentityAvailable: true,
				CapacityAvailable:       true,
				Capacity:                available.Capacity,
			},
			wantOperational: DriveOperationalUnavailable,
			wantSMART:       "Unknown",
		},
		{
			name: "identity unavailable",
			device: physicalio.DeviceStatus{
				DeviceStatusAvailable: true,
				CapacityAvailable:     true,
				Capacity:              available.Capacity,
			},
			wantOperational: DriveOperationalUnavailable,
			wantSMART:       "Unknown",
		},
		{
			name: "filesystem capacity unavailable",
			device: physicalio.DeviceStatus{
				DeviceStatusAvailable:   true,
				DeviceIdentityAvailable: true,
				Capacity:                available.Capacity,
			},
			wantOperational: DriveOperationalUnavailable,
			wantSMART:       "Unknown",
		},
		{
			name: "SMART failure is advisory",
			device: physicalio.DeviceStatus{
				DeviceStatusAvailable:   true,
				DeviceIdentityAvailable: true,
				CapacityAvailable:       true,
				Capacity:                available.Capacity,
				SMARTHealth:             physicalio.DeviceValue[string]{State: physicalio.ObservationSupported, Value: "failed: bad-sector"},
			},
			wantOperational: DriveOperationalAvailable,
			wantPlacement:   600,
			wantSMART:       "Degraded",
			wantCleanup:     policy,
		},
		{
			name: "unsupported SMART and standby are advisory",
			device: physicalio.DeviceStatus{
				DeviceStatusAvailable:   true,
				DeviceIdentityAvailable: true,
				CapacityAvailable:       true,
				Capacity:                available.Capacity,
				SMARTHealth:             physicalio.DeviceValue[string]{State: physicalio.ObservationUnsupported},
				PowerState:              physicalio.DeviceValue[string]{State: physicalio.ObservationSupported, Value: "standby"},
			},
			wantOperational: DriveOperationalAvailable,
			wantPlacement:   600,
			wantSMART:       "Unknown",
			wantCleanup:     policy,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := deriveDriveControlState("wwn-test", test.device, policy)
			if got.Observation.WWN != "wwn-test" {
				t.Fatalf("observation WWN = %q", got.Observation.WWN)
			}
			if got.OperationalState != test.wantOperational {
				t.Errorf("operational state = %q, want %q", got.OperationalState, test.wantOperational)
			}
			if got.PlacementAvailableBytes != test.wantPlacement {
				t.Errorf("placement available bytes = %d, want %d", got.PlacementAvailableBytes, test.wantPlacement)
			}
			if got.SMARTHealthAssessment != test.wantSMART {
				t.Errorf("SMART assessment = %q, want %q", got.SMARTHealthAssessment, test.wantSMART)
			}
			if got.CleanupPermission != test.wantCleanup {
				t.Errorf("cleanup permission = %+v, want %+v", got.CleanupPermission, test.wantCleanup)
			}
		})
	}
}

func TestStoreDriveControlStateRetainsLatestSnapshot(t *testing.T) {
	layer := &Management{}
	state := deriveDriveControlState("wwn-1", physicalio.DeviceStatus{
		DeviceStatusAvailable:   true,
		DeviceIdentityAvailable: true,
		CapacityAvailable:       true,
		Capacity:                shared.Capacity{AvailableBytes: 42},
	}, shared.DriveCleanupPermission{})
	layer.storeDriveControlState("wwn-1", state)

	snapshot := layer.driveControlStateSnapshot()
	if len(snapshot) != 1 {
		t.Fatalf("snapshot contains %d drives, want 1", len(snapshot))
	}
	if got := snapshot["wwn-1"].PlacementAvailableBytes; got != 42 {
		t.Fatalf("stored placement capacity = %d, want 42", got)
	}

	state.PlacementAvailableBytes = 99
	if got := layer.driveControlStateSnapshot()["wwn-1"].PlacementAvailableBytes; got != 42 {
		t.Fatalf("stored state was changed through caller value: %d", got)
	}
}

func TestCleanupPolicyUpdateRefreshesRetainedDriveControlState(t *testing.T) {
	layer := &Management{}
	initial := shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: true}
	state := deriveDriveControlState("wwn-1", physicalio.DeviceStatus{
		DeviceStatusAvailable:   true,
		DeviceIdentityAvailable: true,
		CapacityAvailable:       true,
	}, initial)
	layer.storeDriveControlState("wwn-1", state)

	updated := shared.DriveCleanupPermission{PreserveAbnormalDataAllowed: true}
	layer.updateDriveControlStateCleanupPolicy("wwn-1", updated)
	got := layer.driveControlStateSnapshot()["wwn-1"]
	if got.Observation.CleanupPolicy != updated || got.CleanupPermission != updated {
		t.Fatalf("available drive cleanup projection = %+v, want %+v", got, updated)
	}

	state.OperationalState = DriveOperationalUnavailable
	layer.storeDriveControlState("wwn-1", state)
	layer.updateDriveControlStateCleanupPolicy("wwn-1", initial)
	got = layer.driveControlStateSnapshot()["wwn-1"]
	if got.Observation.CleanupPolicy != initial || got.CleanupPermission != (shared.DriveCleanupPermission{}) {
		t.Fatalf("unavailable drive cleanup projection = %+v, policy=%+v", got.CleanupPermission, got.Observation.CleanupPolicy)
	}
}
