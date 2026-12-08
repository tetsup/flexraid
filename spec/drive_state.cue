package spec

// [DriveObservationState]
#DriveObservationState: "unknown" | "supported" | "unsupported" | "unavailable"

// [DriveRuntimeObservation]
#DriveRuntimeObservation: close({
	wwn:                          string & != ""
	deviceStatusAvailable:        bool
	deviceIdentityAvailable:      bool
	filesystemCapacityAvailable:  bool
	capacity: close({
		totalBytes:     int & >=0
		freeBytes:      int & >=0 & <=totalBytes
		availableBytes: int & >=0 & <=freeBytes
	})
	model: close({state: #DriveObservationState, value?: string})
	mediaType: close({state: #DriveObservationState, value?: string})
	hasSpindle: close({state: #DriveObservationState, value?: bool})
	smartHealth: close({state: #DriveObservationState, value?: string})
	temperatureC: close({state: #DriveObservationState, value?: number})
	spinState: close({state: #DriveObservationState, value?: "spinning" | "stopped"})
	powerState: close({state: #DriveObservationState, value?: "active" | "standby" | "sleeping" | "unknown"})
	capabilities: close({
		smartHealthProbeAvailable: bool
		temperatureProbeAvailable: bool
		spinStateProbeAvailable: bool
		powerStateProbeAvailable: bool
	})
	cleanupPolicy: close({
		deleteDeprecatedVersionsAllowed: bool
		preserveAbnormalDataAllowed:     bool
		deleteLogicalObjectsAllowed:     bool
	})
})

// [DriveCleanupPermission]
#DriveCleanupPermission: close({
	deleteAllowed:               bool
	preserveAllowed:             bool
	deleteLogicalObjectsAllowed: bool
})

// [DrivePlacementProjection]
#DrivePlacementProjection: {
	operationalState:       "Available" | "Unavailable"
	placementAvailableBytes: int & >=0
}

// [DriveControlState]
#DriveControlState: {
	#DrivePlacementProjection
	observation: #DriveRuntimeObservation

	// Availability requires successful device-status observation, a resolved
	// configured identity, and an available filesystem-capacity observation.
	// SMART and power observations are advisory and do not independently disable I/O.
	operationalState: "Available" | "Unavailable"
	if observation.deviceStatusAvailable && observation.deviceIdentityAvailable && observation.filesystemCapacityAvailable {
		operationalState: "Available"
	}
	if !observation.deviceStatusAvailable || !observation.deviceIdentityAvailable || !observation.filesystemCapacityAvailable {
		operationalState: "Unavailable"
	}

	// Placement ranks only capacity from drives whose storage path is currently observed.
	placementAvailableBytes: int & >=0
	if operationalState == "Available" {
		placementAvailableBytes: observation.capacity.availableBytes
	}
	if operationalState == "Unavailable" {
		placementAvailableBytes: 0
	}

	if observation.smartHealth.state == "supported" && observation.smartHealth.value != _|_ {
		smartHealthAssessment: "Healthy" | "Degraded"
		if observation.smartHealth.value == "passed" || observation.smartHealth.value == "ok" {
			smartHealthAssessment: "Healthy"
		}
		if observation.smartHealth.value != "passed" && observation.smartHealth.value != "ok" {
			smartHealthAssessment: "Degraded"
		}
	}
	if observation.smartHealth.state != "supported" || observation.smartHealth.value == _|_ {
		smartHealthAssessment: "Unknown"
	}

	cleanupPermission: #DriveCleanupPermission & {
		deleteAllowed:               operationalState == "Available" && observation.cleanupPolicy.deleteDeprecatedVersionsAllowed
		preserveAllowed:             operationalState == "Available" && observation.cleanupPolicy.preserveAbnormalDataAllowed
		deleteLogicalObjectsAllowed: operationalState == "Available" && observation.cleanupPolicy.deleteLogicalObjectsAllowed
	}
}
