package metrics

import (
	"errors"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type DeviceObservationState string

const (
	DeviceObservationUnknown     DeviceObservationState = "unknown"
	DeviceObservationSupported   DeviceObservationState = "supported"
	DeviceObservationUnsupported DeviceObservationState = "unsupported"
	DeviceObservationUnavailable DeviceObservationState = "unavailable"
)

type DeviceObservationValue[T any] struct {
	Value     T
	State     DeviceObservationState
	Source    string
	UpdatedAt time.Time
	Error     string
}

type DriveObservation struct {
	SMARTHealthProbeAvailable bool
	TemperatureProbeAvailable bool
	SpinStateProbeAvailable   bool
	PowerStateProbeAvailable  bool
	DriveID                   string
	WWN                       string
	DeviceStatusAvailable     bool
	DeviceStatusError         string
	DeviceIdentityAvailable   bool
	DeviceIdentityError       string
	Capacity                  shared.Capacity
	CapacityAvailable         bool
	CapacityError             string
	CapacitySource            string
	CapacityRetrievedAt       time.Time
	Mountpoint                string
	DevicePath                string
	Model                     DeviceObservationValue[string]
	MediaType                 DeviceObservationValue[string]
	HasSpindle                DeviceObservationValue[bool]
	SMARTHealth               DeviceObservationValue[string]
	TemperatureC              DeviceObservationValue[float64]
	SpinState                 DeviceObservationValue[string]
	PowerState                DeviceObservationValue[string]
	Present                   bool
}

type DriveObservationChanged struct{ Observation DriveObservation }

func (DriveObservationChanged) Kind() EventKind { return EventDriveObservationChanged }
func (DriveObservationChanged) metricsEvent()   {}
func (event DriveObservationChanged) Validate() error {
	if event.Observation.DriveID == "" || event.Observation.WWN == "" {
		return errors.New("drive observation requires drive identity")
	}
	if !event.Observation.Present {
		return nil
	}
	states := []DeviceObservationState{event.Observation.Model.State, event.Observation.MediaType.State, event.Observation.HasSpindle.State, event.Observation.SMARTHealth.State, event.Observation.TemperatureC.State, event.Observation.SpinState.State, event.Observation.PowerState.State}
	for _, state := range states {
		switch state {
		case DeviceObservationUnknown, DeviceObservationSupported, DeviceObservationUnsupported, DeviceObservationUnavailable:
		default:
			return errors.New("drive observation contains an invalid value state")
		}
	}
	return nil
}

// DriveControlReferenceChanged mirrors the latest Management control observation;
// the live placement/reservation state remains authoritative in Management.
type DriveControlReferenceChanged struct {
	WWN                             string
	OperationalState                string
	PlacementAvailableBytes         uint64
	SMARTHealthAssessment           string
	DeleteDeprecatedVersionsAllowed bool
	PreserveAbnormalDataAllowed     bool
	DeleteLogicalObjectsAllowed     bool
}

func (DriveControlReferenceChanged) Kind() EventKind { return EventDriveControlReferenceChanged }
func (DriveControlReferenceChanged) metricsEvent()   {}
func (event DriveControlReferenceChanged) Validate() error {
	if event.WWN == "" || event.OperationalState == "" {
		return errors.New("drive control reference requires identity and state")
	}
	return nil
}
