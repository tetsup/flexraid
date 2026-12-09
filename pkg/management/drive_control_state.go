package management

import (
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
)

// DriveOperationalState is the observed availability of a configured drive's I/O path.
type DriveOperationalState string

const (
	DriveOperationalAvailable   DriveOperationalState = "Available"
	DriveOperationalUnavailable DriveOperationalState = "Unavailable"
)

// DriveRuntimeObservation contains the physical observations and configured cleanup policy.
type DriveRuntimeObservation struct {
	WWN                         string
	DeviceStatusAvailable       bool
	DeviceIdentityAvailable     bool
	FilesystemCapacityAvailable bool
	Capacity                    shared.Capacity
	Model                       physicalio.DeviceValue[string]
	MediaType                   physicalio.DeviceValue[string]
	HasSpindle                  physicalio.DeviceValue[bool]
	SMARTHealth                 physicalio.DeviceValue[string]
	TemperatureC                physicalio.DeviceValue[float64]
	SpinState                   physicalio.DeviceValue[string]
	PowerState                  physicalio.DeviceValue[string]
	Capabilities                physicalio.DeviceCapabilities
	CleanupPolicy               shared.DriveCleanupPermission
}

// [DriveControlState] DriveControlState is the Management-owned projection derived from one observation snapshot.
type DriveControlState struct {
	Observation             DriveRuntimeObservation
	OperationalState        DriveOperationalState
	PlacementAvailableBytes uint64
	SMARTHealthAssessment   string
	CleanupPermission       shared.DriveCleanupPermission
}

// [DrivePlacementProjection] [DriveCleanupPermission]
func deriveDriveControlState(wwn string, device physicalio.DeviceStatus, cleanupPolicy shared.DriveCleanupPermission) DriveControlState {
	observation := DriveRuntimeObservation{
		WWN:                         wwn,
		DeviceStatusAvailable:       device.DeviceStatusAvailable,
		DeviceIdentityAvailable:     device.DeviceIdentityAvailable,
		FilesystemCapacityAvailable: device.CapacityAvailable,
		Capacity:                    device.Capacity,
		Model:                       device.Model,
		MediaType:                   device.MediaType,
		HasSpindle:                  device.HasSpindle,
		SMARTHealth:                 device.SMARTHealth,
		TemperatureC:                device.TemperatureC,
		SpinState:                   device.SpinState,
		PowerState:                  device.PowerState,
		Capabilities:                device.Capabilities,
		CleanupPolicy:               cleanupPolicy,
	}
	state := DriveControlState{
		Observation:           observation,
		OperationalState:      DriveOperationalUnavailable,
		SMARTHealthAssessment: "Unknown",
	}
	if observation.DeviceStatusAvailable && observation.DeviceIdentityAvailable && observation.FilesystemCapacityAvailable {
		state.OperationalState = DriveOperationalAvailable
		state.PlacementAvailableBytes = observation.Capacity.AvailableBytes
	}
	if observation.SMARTHealth.State == physicalio.ObservationSupported {
		if observation.SMARTHealth.Value == "passed" || observation.SMARTHealth.Value == "ok" {
			state.SMARTHealthAssessment = "Healthy"
		} else {
			state.SMARTHealthAssessment = "Degraded"
		}
	}
	if state.OperationalState == DriveOperationalAvailable {
		state.CleanupPermission = cleanupPolicy
	}
	return state
}

// storeDriveControlState replaces the latest derived state for one configured drive.
func (layer *Management) storeDriveControlState(wwn string, state DriveControlState) {
	layer.mu.Lock()
	defer layer.mu.Unlock()
	if layer.driveControlStates == nil {
		layer.driveControlStates = make(map[string]DriveControlState)
	}
	layer.driveControlStates[wwn] = state
}

// driveControlStateSnapshot returns an independent copy of the latest per-drive states.
func (layer *Management) driveControlStateSnapshot() map[string]DriveControlState {
	layer.mu.Lock()
	defer layer.mu.Unlock()
	result := make(map[string]DriveControlState, len(layer.driveControlStates))
	for wwn, state := range layer.driveControlStates {
		result[wwn] = state
	}
	return result
}
