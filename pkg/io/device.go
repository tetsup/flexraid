package io

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

const deviceRefreshInterval = time.Minute

var errDeviceMonitoringStopped = errors.New("device monitoring stopped")

// DeviceConfig binds one I/O root to its physical drive.
type DeviceConfig struct {
	Root       string
	Mountpoint string
	WWN        string
}

// [DriveObservationState] ObservationState distinguishes unknown, supported, unsupported, and unavailable values.
type ObservationState string

const (
	ObservationUnknown     ObservationState = "unknown"
	ObservationSupported   ObservationState = "supported"
	ObservationUnsupported ObservationState = "unsupported"
	ObservationUnavailable ObservationState = "unavailable"
)

// DeviceValue carries one observation together with its provenance and freshness.
type DeviceValue[T any] struct {
	Value     T
	State     ObservationState
	Source    string
	UpdatedAt time.Time
	Error     string
}

// DeviceCapabilities describes which observations can be collected.
type DeviceCapabilities struct {
	SMARTHealthProbeAvailable bool
	TemperatureProbeAvailable bool
	SpinStateProbeAvailable   bool
	PowerStateProbeAvailable  bool
}

// [DriveRuntimeObservation] DeviceStatus is an independent snapshot of one physical drive's observations.
type DeviceStatus struct {
	WWN                     string
	DeviceStatusAvailable   bool
	DeviceStatusError       string
	DeviceIdentityAvailable bool
	DeviceIdentityError     string
	Capacity                shared.Capacity
	CapacityAvailable       bool
	CapacityError           string
	CapacitySource          string
	CapacityRetrievedAt     time.Time
	Mountpoint              string
	DevicePath              string
	Model                   DeviceValue[string]
	MediaType               DeviceValue[string]
	HasSpindle              DeviceValue[bool]
	SMARTHealth             DeviceValue[string]
	TemperatureC            DeviceValue[float64]
	SpinState               DeviceValue[string]
	PowerState              DeviceValue[string]
	Capabilities            DeviceCapabilities
}

type deviceState struct {
	mu     sync.RWMutex
	config DeviceConfig
	status DeviceStatus
}

// MetricsMutation: drive-observation-changed
func (layer *IO) InitializeDevice(request InitializeDeviceRequest) (InitializeDeviceResponse, error) {
	if request.Context == nil {
		return InitializeDeviceResponse{}, errors.New("device initialization context is required")
	}
	if err := request.Context.Err(); err != nil {
		return InitializeDeviceResponse{}, err
	}
	if request.Config.Root == "" || request.Config.WWN == "" || request.Config.Mountpoint == "" {
		return InitializeDeviceResponse{}, errors.New("device root, WWN, and mountpoint are required")
	}
	probe := layer.deviceProbe
	if probe == nil {
		probe = probeDevice
	}
	status, err := probe(request.Context, request.Config)
	if err != nil {
		return InitializeDeviceResponse{}, fmt.Errorf("initialize physical device %q: %w", request.Config.WWN, err)
	}
	if err := request.Context.Err(); err != nil {
		return InitializeDeviceResponse{}, err
	}
	if status.WWN == "" {
		status.WWN = request.Config.WWN
	}
	layer.capacityRefreshMu.Lock()
	layer.device = &deviceState{config: request.Config, status: status}
	layer.updateCapacity(status.Capacity, status.CapacityAvailable, status.CapacityRetrievedAt)
	layer.capacityRefreshMu.Unlock()
	layer.publishDeviceObservation(status)
	return InitializeDeviceResponse{Status: cloneDeviceStatus(status)}, nil
}

// InitializeDeviceRequest configures and probes the physical drive owned by this I/O layer.
type InitializeDeviceRequest struct {
	Context context.Context
	Config  DeviceConfig
}

// InitializeDeviceResponse contains the initial capability snapshot.
type InitializeDeviceResponse struct {
	Status DeviceStatus
}

// StartMonitoring starts event-driven refreshes for values requiring an active drive.
func (layer *IO) StartMonitoring() error {
	if layer.device == nil {
		return nil
	}
	layer.monitorMu.Lock()
	defer layer.monitorMu.Unlock()
	if layer.monitorCancel != nil {
		return nil
	}
	layer.monitorWake = make(chan struct{}, 1)
	layer.monitorDone = make(chan struct{})
	monitorCtx, cancel := context.WithCancelCause(context.Background())
	layer.monitorCancel = cancel
	go layer.monitorDevice(monitorCtx, layer.monitorWake, layer.monitorDone)
	return nil
}

// StopMonitoring stops the device observation worker and waits for it to exit.
func (layer *IO) StopMonitoring(ctx context.Context) error {
	if ctx == nil {
		return errors.New("monitor stop context is required")
	}
	layer.monitorMu.Lock()
	done, cancel := layer.monitorDone, layer.monitorCancel
	if cancel == nil {
		layer.monitorMu.Unlock()
		return nil
	}
	cancel(errDeviceMonitoringStopped)
	layer.monitorMu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GetDeviceStatus refreshes passive observations without issuing device commands.
// MetricsMutation: drive-observation-changed
func (layer *IO) GetDeviceStatus(request GetDeviceStatusRequest) (GetDeviceStatusResponse, error) {
	if request.Context == nil {
		return GetDeviceStatusResponse{}, errors.New("device status context is required")
	}
	if err := request.Context.Err(); err != nil {
		return GetDeviceStatusResponse{}, err
	}
	if layer.device == nil {
		return GetDeviceStatusResponse{}, errors.New("physical device is not initialized")
	}
	layer.capacityRefreshMu.Lock()
	layer.device.mu.Lock()
	refreshDevicePassive(request.Context, layer.device.config, &layer.device.status)
	if err := request.Context.Err(); err != nil {
		layer.device.mu.Unlock()
		layer.capacityRefreshMu.Unlock()
		return GetDeviceStatusResponse{}, err
	}
	status := cloneDeviceStatus(layer.device.status)
	layer.device.mu.Unlock()
	layer.updateCapacity(status.Capacity, status.CapacityAvailable, status.CapacityRetrievedAt)
	layer.capacityRefreshMu.Unlock()
	layer.publishDeviceObservation(status)
	return GetDeviceStatusResponse{Status: status}, nil
}

// GetDeviceStatusRequest requests the current physical device observations.
type GetDeviceStatusRequest struct {
	Context context.Context
}

// GetDeviceStatusResponse contains an independent physical device snapshot.
type GetDeviceStatusResponse struct {
	Status DeviceStatus
}

// MetricsMutation: drive-observation-changed
func (layer *IO) monitorDevice(ctx context.Context, wake <-chan struct{}, done chan struct{}) {
	defer func() {
		if cause := context.Cause(ctx); cause != nil {
			layer.logger.Debug("device monitoring context ended", "cause", cause)
		}
		layer.monitorMu.Lock()
		if layer.monitorDone == done {
			layer.monitorCancel = nil
			layer.monitorDone = nil
			layer.monitorWake = nil
		}
		layer.monitorMu.Unlock()
		close(done)
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
			if layer.device == nil {
				continue
			}
			layer.capacityRefreshMu.Lock()
			layer.device.mu.Lock()
			refreshDeviceActive(ctx, layer.device.config, &layer.device.status, time.Now(), deviceRefreshInterval)
			status := cloneDeviceStatus(layer.device.status)
			layer.device.mu.Unlock()
			layer.updateCapacity(status.Capacity, status.CapacityAvailable, status.CapacityRetrievedAt)
			layer.capacityRefreshMu.Unlock()
			layer.publishDeviceObservation(status)
		}
	}
}

func cloneDeviceStatus(status DeviceStatus) DeviceStatus {
	return status
}

// MetricsMutation: drive-observation-changed
func (layer *IO) publishDeviceObservation(status DeviceStatus) {
	if status.WWN == "" && layer.device != nil {
		layer.device.mu.RLock()
		status.WWN = layer.device.config.WWN
		layer.device.mu.RUnlock()
	}
	layer.metricsMu.RLock()
	publisher, driveID := layer.metricsPublisher, layer.metricsDriveID
	layer.metricsMu.RUnlock()
	if publisher == nil || driveID == "" {
		return
	}
	event := metrics.DriveObservationChanged{Observation: metrics.DriveObservation{
		DriveID: driveID, WWN: status.WWN, DeviceStatusAvailable: status.DeviceStatusAvailable, DeviceStatusError: status.DeviceStatusError,
		DeviceIdentityAvailable: status.DeviceIdentityAvailable, DeviceIdentityError: status.DeviceIdentityError,
		Capacity: status.Capacity, CapacityAvailable: status.CapacityAvailable, CapacityError: status.CapacityError,
		CapacitySource: status.CapacitySource, CapacityRetrievedAt: status.CapacityRetrievedAt, Mountpoint: status.Mountpoint,
		DevicePath: status.DevicePath, SMARTHealthProbeAvailable: status.Capabilities.SMARTHealthProbeAvailable, TemperatureProbeAvailable: status.Capabilities.TemperatureProbeAvailable, SpinStateProbeAvailable: status.Capabilities.SpinStateProbeAvailable, PowerStateProbeAvailable: status.Capabilities.PowerStateProbeAvailable, Model: deviceObservationValue(status.Model), MediaType: deviceObservationValue(status.MediaType), HasSpindle: deviceObservationValue(status.HasSpindle),
		SMARTHealth: deviceObservationValue(status.SMARTHealth), TemperatureC: deviceObservationValue(status.TemperatureC), SpinState: deviceObservationValue(status.SpinState),
		PowerState: deviceObservationValue(status.PowerState), Present: true,
	}}
	if err := publisher.Publish(context.Background(), event); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) {
		layer.logger.Warn("publish device observation failed", "drive", driveID, "error", err)
	}
}

func deviceObservationValue[T any](value DeviceValue[T]) metrics.DeviceObservationValue[T] {
	state := metrics.DeviceObservationState(value.State)
	if state == "" {
		state = metrics.DeviceObservationUnknown
	}
	return metrics.DeviceObservationValue[T]{Value: value.Value, State: state, Source: value.Source, UpdatedAt: value.UpdatedAt, Error: value.Error}
}
