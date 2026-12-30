package management

import (
	"context"
	"sync"
	"testing"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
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
		{
			name: "supported SMART without a value remains unknown",
			device: physicalio.DeviceStatus{
				DeviceStatusAvailable: true, DeviceIdentityAvailable: true, CapacityAvailable: true,
				Capacity:    available.Capacity,
				SMARTHealth: physicalio.DeviceValue[string]{State: physicalio.ObservationSupported},
			},
			wantOperational: DriveOperationalAvailable,
			wantPlacement:   600,
			wantSMART:       "Unknown",
			wantCleanup:     policy,
		},
		{
			name: "SMART observation failure remains unknown",
			device: physicalio.DeviceStatus{
				DeviceStatusAvailable: true, DeviceIdentityAvailable: true, CapacityAvailable: true,
				Capacity:    available.Capacity,
				SMARTHealth: physicalio.DeviceValue[string]{State: physicalio.ObservationUnavailable, Error: "probe failed"},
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

func TestDriveControlStateCleanupPermissionsAreIndependent(t *testing.T) {
	device := physicalio.DeviceStatus{
		DeviceStatusAvailable: true, DeviceIdentityAvailable: true, CapacityAvailable: true,
	}
	tests := []struct {
		name   string
		policy shared.DriveCleanupPermission
		want   shared.DriveCleanupPermission
	}{
		{name: "deprecated versions", policy: shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: true}, want: shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: true}},
		{name: "abnormal data", policy: shared.DriveCleanupPermission{PreserveAbnormalDataAllowed: true}, want: shared.DriveCleanupPermission{PreserveAbnormalDataAllowed: true}},
		{name: "logical objects", policy: shared.DriveCleanupPermission{DeleteLogicalObjectsAllowed: true}, want: shared.DriveCleanupPermission{DeleteLogicalObjectsAllowed: true}},
		{name: "all disabled", policy: shared.DriveCleanupPermission{}, want: shared.DriveCleanupPermission{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := deriveDriveControlState("wwn-test", device, test.policy)
			if got.CleanupPermission != test.want {
				t.Fatalf("cleanup permission = %+v, want %+v", got.CleanupPermission, test.want)
			}
		})
	}
}

func TestDriveControlStatePreservesObservationDetails(t *testing.T) {
	device := physicalio.DeviceStatus{
		DeviceStatusAvailable: true, DeviceIdentityAvailable: true, CapacityAvailable: true,
		CapacitySource: "statfs", CapacityRetrievedAt: time.Now(),
		Model:        physicalio.DeviceValue[string]{Value: "model", State: physicalio.ObservationSupported, Source: "sysfs"},
		MediaType:    physicalio.DeviceValue[string]{Value: "ssd", State: physicalio.ObservationSupported, Source: "sysfs"},
		HasSpindle:   physicalio.DeviceValue[bool]{Value: false, State: physicalio.ObservationSupported, Source: "sysfs"},
		SMARTHealth:  physicalio.DeviceValue[string]{Value: "passed", State: physicalio.ObservationSupported, Source: "smartctl"},
		TemperatureC: physicalio.DeviceValue[float64]{Value: 35, State: physicalio.ObservationSupported, Source: "smartctl"},
		SpinState:    physicalio.DeviceValue[string]{State: physicalio.ObservationUnsupported, Source: "hdparm"},
		PowerState:   physicalio.DeviceValue[string]{Value: "active", State: physicalio.ObservationSupported, Source: "hdparm"},
		Capabilities: physicalio.DeviceCapabilities{SMARTHealthProbeAvailable: true, TemperatureProbeAvailable: true, PowerStateProbeAvailable: true},
	}
	policy := shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true, DeleteLogicalObjectsAllowed: true}
	got := deriveDriveControlState("wwn-test", device, policy)
	if got.Observation.Model != device.Model || got.Observation.MediaType != device.MediaType || got.Observation.HasSpindle != device.HasSpindle ||
		got.Observation.SMARTHealth != device.SMARTHealth || got.Observation.TemperatureC != device.TemperatureC ||
		got.Observation.SpinState != device.SpinState || got.Observation.PowerState != device.PowerState ||
		got.Observation.Capabilities != device.Capabilities || got.Observation.Capacity != device.Capacity {
		t.Fatalf("runtime observation details were not preserved: %+v", got.Observation)
	}
	if got.Observation.CleanupPolicy != policy {
		t.Fatalf("cleanup policy = %+v, want %+v", got.Observation.CleanupPolicy, policy)
	}
}

func TestDriveControlStateConcurrentSnapshotAndPolicyUpdates(t *testing.T) {
	layer := &Management{}
	state := deriveDriveControlState("wwn-1", physicalio.DeviceStatus{
		DeviceStatusAvailable: true, DeviceIdentityAvailable: true, CapacityAvailable: true,
		Capacity: shared.Capacity{AvailableBytes: 128},
	}, shared.DriveCleanupPermission{})
	layer.storeDriveControlState("wwn-1", state)

	var workers sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			for iteration := 0; iteration < 100; iteration++ {
				switch worker {
				case 0:
					state := deriveDriveControlState("wwn-1", physicalio.DeviceStatus{
						DeviceStatusAvailable: true, DeviceIdentityAvailable: true, CapacityAvailable: true,
						Capacity: shared.Capacity{AvailableBytes: uint64(iteration)},
					}, shared.DriveCleanupPermission{})
					layer.storeDriveControlState("wwn-1", state)
				case 1:
					layer.updateDriveControlStateCleanupPolicy("wwn-1", shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: iteration%2 == 0})
				default:
					_ = layer.driveControlStateSnapshot()
				}
			}
		}(worker)
	}
	workers.Wait()

	if got := layer.driveControlStateSnapshot()["wwn-1"]; got.Observation.WWN != "wwn-1" || got.OperationalState != DriveOperationalAvailable {
		t.Fatalf("final concurrent snapshot is invalid: %+v", got)
	}
}

func TestDriveControlReferencePreservesConfiguredPolicyWhenDriveUnavailable(t *testing.T) {
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	t.Cleanup(func() {
		queue.Close()
		if err := queue.Wait(context.Background()); err != nil {
			t.Error(err)
		}
	})
	layer := &Management{metricsQueue: queue}
	policy := shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: true, PreserveAbnormalDataAllowed: true, DeleteLogicalObjectsAllowed: true}
	state := deriveDriveControlState("wwn-unavailable", physicalio.DeviceStatus{}, policy)
	if state.OperationalState != DriveOperationalUnavailable || state.CleanupPermission != (shared.DriveCleanupPermission{}) {
		t.Fatalf("initial control state = %+v", state)
	}
	layer.storeDriveControlState("wwn-unavailable", state)
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := queue.GetMetrics(metrics.MetricsQuery{Context: context.Background(), Command: metrics.MetricsCommandDetailedStatus, DriveIDs: []string{"wwn-unavailable"}})
	if err != nil {
		t.Fatal(err)
	}
	reference, ok := snapshot.DriveControlReferences["wwn-unavailable"]
	if !ok || !reference.DeleteDeprecatedVersionsAllowed || !reference.PreserveAbnormalDataAllowed || !reference.DeleteLogicalObjectsAllowed {
		t.Fatalf("configured policy reference = %+v (present=%t)", reference, ok)
	}
	projected := driveControlStateFromMetrics("wwn-unavailable", physicalio.DeviceStatus{}, reference)
	if projected.Observation.CleanupPolicy != policy || projected.CleanupPermission != (shared.DriveCleanupPermission{}) {
		t.Fatalf("unavailable projected policy = %+v", projected)
	}
}
