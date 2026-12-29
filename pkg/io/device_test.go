package io

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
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

// [IOInitializeDevice]
func TestInitializeDeviceRejectsMissingAndCancelledContext(t *testing.T) {
	layer := New(NewRequest{Root: t.TempDir()}).Layer

	if _, err := layer.InitializeDevice(InitializeDeviceRequest{}); err == nil {
		t.Fatal("InitializeDevice accepted a nil context")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := layer.InitializeDevice(InitializeDeviceRequest{
		Context: ctx,
		Config:  DeviceConfig{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-test"},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("InitializeDevice error = %v, want context.Canceled", err)
	}
	if layer.device != nil {
		t.Fatal("cancelled initialization installed a device state")
	}
}

func TestInitializeDeviceRejectsIncompleteConfiguration(t *testing.T) {
	layer := New(NewRequest{Root: t.TempDir()}).Layer
	for _, test := range []struct {
		name   string
		config DeviceConfig
	}{
		{name: "missing root", config: DeviceConfig{Mountpoint: "/mnt/test", WWN: "wwn-test"}},
		{name: "missing mountpoint", config: DeviceConfig{Root: t.TempDir(), WWN: "wwn-test"}},
		{name: "missing WWN", config: DeviceConfig{Root: t.TempDir(), Mountpoint: "/mnt/test"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := layer.InitializeDevice(InitializeDeviceRequest{
				Context: context.Background(), Config: test.config,
			}); err == nil {
				t.Fatal("InitializeDevice accepted incomplete device configuration")
			}
			if layer.device != nil {
				t.Fatal("invalid initialization installed a device state")
			}
		})
	}
}

// [IOStartMonitoring] [IOStopMonitoring]
func TestMonitoringLifecycleWithoutInitializedDevice(t *testing.T) {
	layer := New(NewRequest{Root: t.TempDir()}).Layer
	if err := layer.StartMonitoring(); err != nil {
		t.Fatalf("StartMonitoring without a device: %v", err)
	}
	if err := layer.StartMonitoring(); err != nil {
		t.Fatalf("repeated StartMonitoring without a device: %v", err)
	}
	if err := layer.StopMonitoring(nil); err == nil {
		t.Fatal("StopMonitoring accepted a nil context")
	}
	if err := layer.StopMonitoring(context.Background()); err != nil {
		t.Fatalf("StopMonitoring without a running worker: %v", err)
	}
}

// [IOStartMonitoring] [IOStopMonitoring]
func TestMonitoringLifecycleStartsOnceAndStopsWorker(t *testing.T) {
	root := t.TempDir()
	layer := New(NewRequest{Root: root}).Layer
	layer.device = &deviceState{config: DeviceConfig{Root: root, Mountpoint: root, WWN: "wwn-not-present"}}

	if err := layer.StartMonitoring(); err != nil {
		t.Fatal(err)
	}
	layer.monitorMu.Lock()
	firstDone := layer.monitorDone
	layer.monitorMu.Unlock()
	if firstDone == nil {
		t.Fatal("StartMonitoring did not publish a worker completion channel")
	}

	if err := layer.StartMonitoring(); err != nil {
		t.Fatal(err)
	}
	layer.monitorMu.Lock()
	secondDone := layer.monitorDone
	layer.monitorMu.Unlock()
	if secondDone != firstDone {
		t.Fatal("repeated StartMonitoring started a second worker")
	}

	if err := layer.StopMonitoring(context.Background()); err != nil {
		t.Fatalf("StopMonitoring: %v", err)
	}
	select {
	case <-firstDone:
	default:
		t.Fatal("StopMonitoring returned before the worker exited")
	}
	layer.monitorMu.Lock()
	defer layer.monitorMu.Unlock()
	if layer.monitorCancel != nil || layer.monitorDone != nil || layer.monitorWake != nil {
		t.Fatal("monitor worker state was not cleared after stopping")
	}
}

// [IOStartMonitoring]
func TestMonitoringConcurrentStartCallsShareOneWorker(t *testing.T) {
	root := t.TempDir()
	layer := New(NewRequest{Root: root}).Layer
	layer.device = &deviceState{config: DeviceConfig{Root: root, Mountpoint: root, WWN: "wwn-not-present"}}

	const starters = 16
	start := make(chan struct{})
	results := make(chan error, starters)
	for range starters {
		go func() {
			<-start
			results <- layer.StartMonitoring()
		}()
	}
	close(start)
	for range starters {
		if err := <-results; err != nil {
			t.Fatalf("StartMonitoring: %v", err)
		}
	}

	layer.monitorMu.Lock()
	done := layer.monitorDone
	layer.monitorMu.Unlock()
	if done == nil {
		t.Fatal("concurrent StartMonitoring calls did not start a worker")
	}
	if err := layer.StopMonitoring(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// [IOStopMonitoring]
func TestMonitoringConcurrentStopCallsWaitForSameWorker(t *testing.T) {
	root := t.TempDir()
	layer := New(NewRequest{Root: root}).Layer
	layer.device = &deviceState{config: DeviceConfig{Root: root, Mountpoint: root, WWN: "wwn-not-present"}}
	if err := layer.StartMonitoring(); err != nil {
		t.Fatal(err)
	}

	const stoppers = 8
	start := make(chan struct{})
	results := make(chan error, stoppers)
	for range stoppers {
		go func() {
			<-start
			results <- layer.StopMonitoring(context.Background())
		}()
	}
	close(start)
	for range stoppers {
		if err := <-results; err != nil {
			t.Fatalf("StopMonitoring: %v", err)
		}
	}
}

// [IOInitializeDevice]
func TestInitializeDeviceUsesProbeAndPublishesIndependentSnapshot(t *testing.T) {
	layer := New(NewRequest{Root: t.TempDir()}).Layer
	wantConfig := DeviceConfig{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-test"}
	wantStatus := DeviceStatus{
		WWN:         "wwn-test",
		SMARTHealth: DeviceValue[string]{Value: "passed", State: ObservationSupported, Source: "test-probe"},
	}
	called := false
	layer.deviceProbe = func(ctx context.Context, config DeviceConfig) (DeviceStatus, error) {
		called = true
		if err := ctx.Err(); err != nil {
			return DeviceStatus{}, err
		}
		if config != wantConfig {
			t.Fatalf("probe config = %+v, want %+v", config, wantConfig)
		}
		return wantStatus, nil
	}

	response, err := layer.InitializeDevice(InitializeDeviceRequest{Context: context.Background(), Config: wantConfig})
	if err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("InitializeDevice did not invoke the device probe")
	}
	if response.Status != wantStatus {
		t.Fatalf("initial status = %+v, want %+v", response.Status, wantStatus)
	}
	response.Status.SMARTHealth.Value = "modified"
	if layer.device.status.SMARTHealth.Value != "passed" {
		t.Fatal("response mutation changed the installed device status")
	}
}

// [IOInitializeDevice]
func TestInitializeDeviceProbeFailureDoesNotPublishDevice(t *testing.T) {
	layer := New(NewRequest{Root: t.TempDir()}).Layer
	wantErr := errors.New("probe failed")
	layer.deviceProbe = func(context.Context, DeviceConfig) (DeviceStatus, error) {
		return DeviceStatus{}, wantErr
	}

	_, err := layer.InitializeDevice(InitializeDeviceRequest{
		Context: context.Background(),
		Config:  DeviceConfig{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-test"},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("InitializeDevice error = %v, want wrapped probe error", err)
	}
	if layer.device != nil {
		t.Fatal("failed probe published a device state")
	}
}

type deviceObservationLockCheckingPublisher struct {
	layer    *IO
	delegate metrics.Publisher
	failed   bool
}

func (publisher *deviceObservationLockCheckingPublisher) Publish(ctx context.Context, event metrics.Event) error {
	if !publisher.layer.metricsMu.TryLock() {
		publisher.failed = true
	} else {
		publisher.layer.metricsMu.Unlock()
	}
	if publisher.layer.device != nil {
		if !publisher.layer.device.mu.TryLock() {
			publisher.failed = true
		} else {
			publisher.layer.device.mu.Unlock()
		}
	}
	return publisher.delegate.Publish(ctx, event)
}

func TestInitializeDevicePublishesMetricsObservation(t *testing.T) {
	layer := New(NewRequest{Root: t.TempDir()}).Layer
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
	publisher := &deviceObservationLockCheckingPublisher{layer: layer, delegate: queue}
	layer.SetMetricsPublisher(publisher, "wwn-observed")
	layer.deviceProbe = func(context.Context, DeviceConfig) (DeviceStatus, error) {
		return DeviceStatus{WWN: "wwn-observed", DeviceStatusAvailable: true, DeviceIdentityAvailable: true, Capacity: shared.Capacity{TotalBytes: 4096, FreeBytes: 2048, AvailableBytes: 1024}, CapacityAvailable: true, Capabilities: DeviceCapabilities{SMARTHealthProbeAvailable: true, TemperatureProbeAvailable: true}, SMARTHealth: DeviceValue[string]{Value: "passed", State: ObservationSupported, Source: "probe"}}, nil
	}
	if _, err := layer.InitializeDevice(InitializeDeviceRequest{Context: context.Background(), Config: DeviceConfig{Root: layer.RootPath(), Mountpoint: t.TempDir(), WWN: "wwn-observed"}}); err != nil {
		t.Fatal(err)
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := queue.GetMetrics(metrics.MetricsQuery{Context: context.Background(), Command: metrics.MetricsCommandDetailedStatus, DriveIDs: []string{"wwn-observed"}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := snapshot.DriveObservations["wwn-observed"]
	if !ok || !got.CapacityAvailable || got.Capacity.AvailableBytes != 1024 || got.SMARTHealth.Value != "passed" || got.SMARTHealth.State != metrics.DeviceObservationSupported || !got.SMARTHealthProbeAvailable || !got.TemperatureProbeAvailable {
		t.Fatalf("Metrics device observation = %+v (present=%t)", got, ok)
	}
	if publisher.failed {
		t.Fatal("Device observation event was published while IO state or publisher lock was held")
	}
}
