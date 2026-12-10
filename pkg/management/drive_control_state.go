package management

import (
	"time"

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
	CapacityRetrievedAt         time.Time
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
		CapacityRetrievedAt:         device.CapacityRetrievedAt,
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
	if observation.SMARTHealth.State == physicalio.ObservationSupported && observation.SMARTHealth.Value != "" {
		if observation.SMARTHealth.Value == "passed" || observation.SMARTHealth.Value == "ok" {
			state.SMARTHealthAssessment = "Healthy"
		} else {
			state.SMARTHealthAssessment = "Degraded"
		}
	}
	applyDriveCleanupPolicy(&state, cleanupPolicy)
	return state
}

func applyDriveCleanupPolicy(state *DriveControlState, policy shared.DriveCleanupPermission) {
	state.Observation.CleanupPolicy = policy
	state.CleanupPermission = shared.DriveCleanupPermission{}
	if state.OperationalState == DriveOperationalAvailable {
		state.CleanupPermission = policy
	}
}

// storeDriveControlState replaces the latest derived state for one configured drive.
func (layer *Management) storeDriveControlState(wwn string, state DriveControlState) {
	layer.placementReservationMu.Lock()
	defer layer.placementReservationMu.Unlock()
	layer.driveControlStateMu.Lock()
	defer layer.driveControlStateMu.Unlock()
	layer.reconcileObservedReservationsLocked(wwn, state.Observation)
	if layer.driveControlStates == nil {
		layer.driveControlStates = make(map[string]DriveControlState)
	}
	layer.driveControlStates[wwn] = state
}

// driveControlStateSnapshot returns an independent copy of the latest per-drive states.
func (layer *Management) driveControlStateSnapshot() map[string]DriveControlState {
	layer.driveControlStateMu.RLock()
	defer layer.driveControlStateMu.RUnlock()
	result := make(map[string]DriveControlState, len(layer.driveControlStates))
	for wwn, state := range layer.driveControlStates {
		result[wwn] = state
	}
	return result
}

// updateDriveControlStateCleanupPolicy keeps the retained projection aligned with Management's policy store.
func (layer *Management) updateDriveControlStateCleanupPolicy(wwn string, policy shared.DriveCleanupPermission) {
	layer.placementReservationMu.Lock()
	defer layer.placementReservationMu.Unlock()
	layer.driveControlStateMu.Lock()
	defer layer.driveControlStateMu.Unlock()
	state, exists := layer.driveControlStates[wwn]
	if !exists {
		return
	}
	applyDriveCleanupPolicy(&state, policy)
	layer.driveControlStates[wwn] = state
}
