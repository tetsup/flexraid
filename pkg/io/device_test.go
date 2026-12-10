package io

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDeviceRefreshDuePerObservation(t *testing.T) {
	now := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	if !due(time.Time{}, now, time.Minute) {
		t.Fatal("never-observed value must be due")
	}
	if due(now.Add(-59*time.Second), now, time.Minute) {
		t.Fatal("value refreshed less than one minute ago must not be due")
	}
	if !due(now.Add(-time.Minute), now, time.Minute) {
		t.Fatal("value refreshed one minute ago must be due")
	}
}

func TestRecordAccessNotifiesMonitorWithoutBlocking(t *testing.T) {
	layer := New(NewRequest{Root: t.TempDir()}).Layer
	layer.monitorWake = make(chan struct{}, 1)
	layer.recordAccess()
	select {
	case <-layer.monitorWake:
	default:
		t.Fatal("physical access did not notify the monitor")
	}

	// A full notification channel is coalesced rather than blocking I/O.
	layer.monitorWake <- struct{}{}
	layer.recordAccess()
	if got := layer.lastAccessTime(); got.IsZero() {
		t.Fatal("physical access timestamp was not updated")
	}
}

func TestDeviceStatusSnapshotIsValueCopy(t *testing.T) {
	original := DeviceStatus{
		WWN: "wwn-test",
		SMARTHealth: DeviceValue[string]{
			Value: "passed", State: ObservationSupported, Source: "test",
		},
	}
	snapshot := cloneDeviceStatus(original)
	snapshot.SMARTHealth.Value = "failed"
	if original.SMARTHealth.Value != "passed" {
		t.Fatal("snapshot mutation changed the original device status")
	}
}

func TestParsePowerState(t *testing.T) {
	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "active", text: "drive state is: active/idle", want: "active"},
		{name: "standby", text: "drive state is: standby", want: "standby"},
		{name: "sleeping", text: "drive state is: sleeping", want: "sleeping"},
		{name: "unknown", text: "drive state is: unknown", want: "unknown"},
		{name: "unrecognized", text: "no state reported"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := parsePowerState(test.text); got != test.want {
				t.Fatalf("parsePowerState() = %q, want %q", got, test.want)
			}
		})
	}
}

// [DriveRuntimeObservation] Device and filesystem observations remain independently available.
func TestRefreshDeviceActiveSeparatesDeviceAndCapacityAvailability(t *testing.T) {
	root := t.TempDir()
	status := DeviceStatus{
		WWN:                     "wwn-not-present",
		DeviceStatusAvailable:   true,
		DeviceIdentityAvailable: true,
		DevicePath:              "/dev/not-present",
	}

	refreshDeviceActive(context.Background(), DeviceConfig{Root: root, Mountpoint: root, WWN: "wwn-not-present"}, &status, time.Now(), time.Minute)

	if status.DeviceStatusAvailable || status.DeviceIdentityAvailable {
		t.Fatalf("device observation remained available after WWN resolution failed: %+v", status)
	}
	if status.DeviceStatusError == "" || status.DeviceIdentityError == "" {
		t.Fatalf("device observation errors were not retained: %+v", status)
	}
	if !status.CapacityAvailable {
		t.Fatalf("filesystem capacity should remain independently observable: %+v", status)
	}
	if status.CapacityRetrievedAt.IsZero() || status.CapacitySource == "" {
		t.Fatalf("capacity provenance was not retained: %+v", status)
	}
}

func TestRefreshFilesystemCapacityReportsUnavailableRoot(t *testing.T) {
	status := DeviceStatus{}
	refreshFilesystemCapacity(context.Background(), DeviceConfig{Root: "/path/that/does/not/exist"}, &status)
	if status.CapacityAvailable || status.CapacityError == "" {
		t.Fatalf("capacity observation = %+v, want unavailable with reason", status)
	}
	if status.CapacityRetrievedAt.IsZero() || status.CapacitySource == "" {
		t.Fatalf("capacity observation provenance missing: %+v", status)
	}
}

// [DriveObservationState] A passive refresh never treats a stale value as a new observation.
func TestGetDeviceStatusRefreshesPassiveObservations(t *testing.T) {
	root := t.TempDir()
	layer := New(NewRequest{Root: root}).Layer
	layer.device = &deviceState{
		config: DeviceConfig{Root: root, Mountpoint: root, WWN: "wwn-not-present"},
		status: DeviceStatus{
			WWN: "wwn-not-present", DeviceStatusAvailable: true, DeviceIdentityAvailable: true,
			DevicePath:  "/dev/stale",
			SMARTHealth: DeviceValue[string]{Value: "passed", State: ObservationSupported, Source: "prior-smartctl", UpdatedAt: time.Date(2026, 11, 22, 11, 0, 0, 0, time.UTC)},
			PowerState:  DeviceValue[string]{Value: "active", State: ObservationSupported, Source: "prior-hdparm", UpdatedAt: time.Date(2026, 11, 22, 11, 1, 0, 0, time.UTC)},
		},
	}

	result, err := layer.GetDeviceStatus(GetDeviceStatusRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status.DeviceStatusAvailable || result.Status.DeviceIdentityAvailable {
		t.Fatalf("stale device identity remained available: %+v", result.Status)
	}
	if result.Status.SMARTHealth.Value != "passed" || result.Status.PowerState.Value != "active" {
		t.Fatalf("last-known device observations were discarded: %+v", result.Status)
	}
	if result.Status.SMARTHealth.Source != "prior-smartctl" || result.Status.SMARTHealth.UpdatedAt != time.Date(2026, 11, 22, 11, 0, 0, 0, time.UTC) ||
		result.Status.PowerState.Source != "prior-hdparm" || result.Status.PowerState.UpdatedAt != time.Date(2026, 11, 22, 11, 1, 0, 0, time.UTC) {
		t.Fatalf("last-known observation provenance was rewritten: SMART=%+v Power=%+v", result.Status.SMARTHealth, result.Status.PowerState)
	}
	if !result.Status.CapacityAvailable {
		t.Fatalf("filesystem capacity should be observed independently: %+v", result.Status)
	}
}

func TestGetDeviceStatusRejectsCancelledContextWithoutChangingSnapshot(t *testing.T) {
	root := t.TempDir()
	layer := New(NewRequest{Root: root}).Layer
	before := DeviceStatus{
		WWN: "wwn-test", DeviceStatusAvailable: true, DeviceIdentityAvailable: true,
		SMARTHealth: DeviceValue[string]{Value: "passed", State: ObservationSupported, Source: "test"},
	}
	layer.device = &deviceState{
		config: DeviceConfig{Root: root, Mountpoint: root, WWN: "wwn-test"},
		status: before,
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := layer.GetDeviceStatus(GetDeviceStatusRequest{Context: ctx})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("GetDeviceStatus error = %v, want context.Canceled", err)
	}
	layer.device.mu.Lock()
	after := cloneDeviceStatus(layer.device.status)
	layer.device.mu.Unlock()
	if after.WWN != before.WWN || after.DeviceStatusAvailable != before.DeviceStatusAvailable ||
		after.DeviceIdentityAvailable != before.DeviceIdentityAvailable || after.SMARTHealth != before.SMARTHealth {
		t.Fatalf("cancelled observation changed the stored snapshot: before=%+v after=%+v", before, after)
	}
}
