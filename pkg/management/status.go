package management

import (
	"context"
	"fmt"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/orchestration"
	"github.com/tetsup/flexraid/pkg/shared"
)

// StatusLevel is the coarse health classification returned by GetStatus.
type StatusLevel string

const (
	StatusHealthy  StatusLevel = "healthy"
	StatusDegraded StatusLevel = "degraded"
	StatusFailed   StatusLevel = "failed"
)

// GetStatusRequest requests a low-detail health summary.
type GetStatusRequest struct{ Context context.Context }

// GetStatusResponse contains only lifecycle and aggregate health indicators.
type GetStatusResponse struct {
	Level                 StatusLevel                 `json:",omitempty"`
	Lifecycle             LifecyclePhase              `json:"Lifecycle"`
	IntegrityErrorCount   uint64                      `json:",omitempty"`
	RecoveryFailureCount  uint64                      `json:",omitempty"`
	CleanupWorkersStarted bool                        `json:",omitempty"`
	Operations            map[string]OperationMetrics `json:",omitempty"`
	DistributionAvailable bool                        `json:",omitempty"`
	DistributionError     string                      `json:",omitempty"`
}

// DriveMonitoringStatus identifies the configured physical drive and reports
// which observations could be retrieved. Unknown values are never fabricated.
type DriveMonitoringStatus struct {
	WWN                         string
	Root                        string
	Mountpoint                  string
	DevicePath                  string
	Device                      physicalio.DeviceStatus
	DeviceStatusAvailable       bool
	DeviceStatusError           string
	DeviceIdentityAvailable     bool
	DeviceIdentityError         string
	Capacity                    shared.Capacity
	CapacityAvailable           bool
	CapacityError               string
	CapacitySource              string
	CapacityRetrievedAt         time.Time
	IOMetrics                   physicalio.GetMetricsResponse
	IOMetricsAvailable          bool
	IOMetricsError              string
	OrphanChunkCount            uint64
	CleanupPermissions          shared.DriveCleanupPermission
	CleanupPermissionsAvailable bool
	ControlState                DriveControlState
}

// GetDetailedStatusRequest requests operational monitoring for every configured drive.
type GetDetailedStatusRequest struct{ Context context.Context }

// GetDetailedStatusResponse combines layer metrics and per-drive I/O, device identity,
// filesystem capacity, and Orchestration Cleanup candidate count.
type GetDetailedStatusResponse struct {
	IOMetricsAggregate       physicalio.GetMetricsResponse
	CapacityAggregate        shared.Capacity
	CapacityDriveCount       uint64
	LogicalFreeBytes         uint64
	LogicalCapacityAvailable bool
	LogicalCapacityError     string
	CleanupWorkersStarted    bool
	CleanupCandidateCount    uint64
	Operations               map[string]OperationMetrics
	Status                   GetStatusResponse
	Distribution             distribution.GetMetricsResponse
	DistributionAvailable    bool
	DistributionError        string
	Drives                   []DriveMonitoringStatus
	CollectedAt              time.Time
}

// InspectRequest requests the detailed physical layout audit.
type InspectRequest struct{ Context context.Context }

// InspectResponse contains detailed monitoring, physical inventory, logical Namespace,
// and Orchestration-owned Cleanup candidate metrics.
type InspectResponse struct {
	IOMetricsAggregate       physicalio.GetMetricsResponse
	CapacityAggregate        shared.Capacity
	CapacityDriveCount       uint64
	LogicalFreeBytes         uint64
	LogicalCapacityAvailable bool
	LogicalCapacityError     string
	CleanupWorkersStarted    bool
	CleanupCandidates        []orchestration.CleanupCandidateMetrics
	Operations               map[string]OperationMetrics
	Namespace                orchestration.InspectNamespaceResponse
	NamespaceAvailable       bool
	NamespaceError           string
	Status                   GetStatusResponse
	Distribution             distribution.GetMetricsResponse
	DistributionAvailable    bool
	DistributionError        string
	Drives                   []DriveMonitoringStatus
	CollectedAt              time.Time
}

func validateMonitoringContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is required")
	}
	return ctx.Err()
}

// statusFromMetrics converts a Distribution snapshot into the coarse health view.
func statusFromMetrics(phase LifecyclePhase, metrics distribution.GetMetricsResponse) GetStatusResponse {
	result := GetStatusResponse{
		Lifecycle: phase, Level: StatusHealthy,
		IntegrityErrorCount:  metrics.IntegrityErrorCount,
		RecoveryFailureCount: metrics.RecoveryFailureCount,
	}
	if phase == LifecycleFailed {
		result.Level = StatusFailed
	} else if phase != LifecycleReady || result.IntegrityErrorCount > 0 || result.RecoveryFailureCount > 0 {
		result.Level = StatusDegraded
	}
	return result
}

// GetStatus provides Lifecycle status in every phase. During Initializing it
// returns only the Lifecycle phase; operational observations belong to the
// post-initialization Observation APIs.
func (layer *Management) GetStatus(request GetStatusRequest) (response GetStatusResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("GetStatus", started, err) }()
	if err := layer.admit(operationNatureStatus); err != nil {
		return GetStatusResponse{}, err
	}
	if err := validateMonitoringContext(request.Context); err != nil {
		return GetStatusResponse{}, err
	}
	phase := layer.Phase()
	if phase == LifecycleInitializing {
		return GetStatusResponse{Lifecycle: phase}, nil
	}
	_, distributionLayer, _, backgroundProcessesStarted := layer.stateSnapshot()
	if layer.metricsQueue == nil {
		return GetStatusResponse{}, fmt.Errorf("Management Metrics reducer is not initialized")
	}
	metricsSnapshot, operationErr := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: request.Context, Command: metrics.MetricsCommandStatus})
	if operationErr != nil {
		return GetStatusResponse{}, operationErr
	}
	operations := managementOperationsFromMetrics(metricsSnapshot.ManagementOperations)
	distributionSnapshot := distribution.GetMetricsResponse{IntegrityErrorCount: metricsSnapshot.IntegrityErrorCount, RecoveryFailureCount: metricsSnapshot.RecoveryFailureCount}
	result := statusFromMetrics(phase, distribution.GetMetricsResponse{})
	result.Operations = operations
	if distributionLayer == nil {
		result.DistributionError = "Distribution layer is not initialized"
	} else {
		result.DistributionAvailable = true
		result.IntegrityErrorCount = distributionSnapshot.IntegrityErrorCount
		result.RecoveryFailureCount = distributionSnapshot.RecoveryFailureCount
		result = statusFromMetrics(phase, distributionSnapshot)
		result.Operations = operations
		result.DistributionAvailable = true
	}
	result.CleanupWorkersStarted = backgroundProcessesStarted && !layer.disableCleanupWorker
	if phase == LifecycleReady && ((!result.CleanupWorkersStarted && !layer.disableCleanupWorker) || !result.DistributionAvailable) {
		result.Level = StatusDegraded
	}
	return result, nil
}

// GetDetailedStatus gathers a current snapshot from each layer. A failure to
// observe one drive is represented on that drive and does not hide other drives.
func (layer *Management) GetDetailedStatus(request GetDetailedStatusRequest) (response GetDetailedStatusResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("GetDetailedStatus", started, err) }()
	if err := layer.admit(operationNatureObservation); err != nil {
		return GetDetailedStatusResponse{}, err
	}
	if err := validateMonitoringContext(request.Context); err != nil {
		return GetDetailedStatusResponse{}, err
	}
	orchestrationLayer, distributionLayer, ios, backgroundProcessesStarted := layer.stateSnapshot()
	if layer.metricsQueue == nil {
		return GetDetailedStatusResponse{}, fmt.Errorf("Management Metrics reducer is not initialized")
	}
	metricsSnapshot, operationErr := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: request.Context, Command: metrics.MetricsCommandDetailedStatus, DriveIDs: metricsDriveIDs(layer.driveOrder, ios)})
	if operationErr != nil {
		return GetDetailedStatusResponse{}, operationErr
	}
	operations := managementOperationsFromMetrics(metricsSnapshot.ManagementOperations)
	distributionSnapshot := distributionMetricsFromReducer(metricsSnapshot.Distribution, nil)
	result := GetDetailedStatusResponse{CollectedAt: time.Now(), Drives: make([]DriveMonitoringStatus, 0, len(layer.driveOrder)), Operations: operations}
	result.Status = statusFromMetrics(layer.Phase(), distribution.GetMetricsResponse{})
	if distributionLayer == nil {
		result.DistributionError = "Distribution layer is not initialized"
	} else {
		result.Distribution = distributionSnapshot
		result.DistributionAvailable = true
		result.Status = statusFromMetrics(layer.Phase(), distributionSnapshot)
	}
	result.CleanupWorkersStarted = backgroundProcessesStarted && !layer.disableCleanupWorker
	result.Status.CleanupWorkersStarted = result.CleanupWorkersStarted
	result.Status.DistributionAvailable = result.DistributionAvailable
	result.Status.DistributionError = result.DistributionError
	if layer.Phase() == LifecycleReady && ((!layer.disableCleanupWorker && !result.CleanupWorkersStarted) || !result.DistributionAvailable) {
		result.Status.Level = StatusDegraded
	}
	if orchestrationLayer != nil {
		result.CleanupCandidateCount = metricsSnapshot.CleanupCandidateCount
		result.LogicalFreeBytes = metricsSnapshot.LogicalFreeBytes
		result.LogicalCapacityAvailable = metricsSnapshot.LogicalCapacityAvailable
		result.LogicalCapacityError = metricsSnapshot.LogicalCapacityError
	} else {
		result.LogicalCapacityError = "Orchestration layer is not initialized"
	}
	for index, wwn := range layer.driveOrder {
		if err := request.Context.Err(); err != nil {
			return GetDetailedStatusResponse{}, err
		}
		config := layer.drives[wwn]
		drive := DriveMonitoringStatus{WWN: wwn, Root: config.Root, Mountpoint: config.Mountpoint}
		for _, orphan := range result.Distribution.OrphanChunksByDrive {
			if orphan.DriveIndex == index {
				drive.OrphanChunkCount = orphan.OrphanChunkCount
				break
			}
		}
		controlReference, hasControlReference := metricsSnapshot.DriveControlReferences[wwn]
		if hasControlReference {
			drive.CleanupPermissions = shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: controlReference.DeleteDeprecatedVersionsAllowed, PreserveAbnormalDataAllowed: controlReference.PreserveAbnormalDataAllowed, DeleteLogicalObjectsAllowed: controlReference.DeleteLogicalObjectsAllowed}
			drive.CleanupPermissionsAvailable = true
		}
		if observation, exists := metricsSnapshot.DriveObservations[wwn]; exists {
			drive.Device = deviceStatusFromMetrics(observation)
			drive.DeviceStatusAvailable = observation.DeviceStatusAvailable
			drive.DeviceStatusError = observation.DeviceStatusError
			drive.DevicePath = observation.DevicePath
			drive.DeviceIdentityAvailable = observation.DeviceIdentityAvailable
			drive.DeviceIdentityError = observation.DeviceIdentityError
			drive.Capacity = observation.Capacity
			drive.CapacityAvailable = observation.CapacityAvailable
			drive.CapacityError = observation.CapacityError
			drive.CapacitySource = observation.CapacitySource
			drive.CapacityRetrievedAt = observation.CapacityRetrievedAt
			drive.IOMetrics = ioMetricsFromReducer(metricsSnapshot.IOByDrive[wwn])
			drive.IOMetricsAvailable = true
		} else {
			drive.DeviceStatusError = "No device observation has been published to Metrics"
			drive.DeviceIdentityError = drive.DeviceStatusError
			drive.CapacityError = drive.DeviceStatusError
			if index < len(ios) && ios[index] != nil {
				drive.IOMetrics = ioMetricsFromReducer(metricsSnapshot.IOByDrive[wwn])
				drive.IOMetricsAvailable = true
			} else {
				drive.IOMetricsError = "I/O metrics source is not configured for this drive"
			}
		}
		if hasControlReference {
			drive.ControlState = driveControlStateFromMetrics(wwn, drive.Device, controlReference)
		} else {
			drive.ControlState = DriveControlState{Observation: DriveRuntimeObservation{WWN: wwn}, OperationalState: DriveOperationalUnavailable, SMARTHealthAssessment: "Unknown"}
		}
		if !drive.DeviceIdentityAvailable || !drive.CapacityAvailable || !drive.IOMetricsAvailable {
			if result.Status.Level == StatusHealthy {
				result.Status.Level = StatusDegraded
			}
		}
		result.Drives = append(result.Drives, drive)
	}
	result.IOMetricsAggregate = ioMetricsFromReducer(metricsSnapshot.IOAggregate)
	result.CapacityAggregate, result.CapacityDriveCount = metricsSnapshot.CapacityAggregate, metricsSnapshot.CapacityDriveCount
	return result, nil
}

// Inspect performs the detailed monitoring collection and includes the
// Distribution-owned physical inventory. It does not wake standby drives.
func (layer *Management) Inspect(request InspectRequest) (response InspectResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Inspect", started, err) }()
	if err := layer.admit(operationNatureAudit); err != nil {
		return InspectResponse{}, err
	}
	if err := validateMonitoringContext(request.Context); err != nil {
		return InspectResponse{}, err
	}
	orchestrationLayer, distributionLayer, ios, backgroundProcessesStarted := layer.stateSnapshot()
	if layer.metricsQueue == nil {
		return InspectResponse{}, fmt.Errorf("Management Metrics reducer is not initialized")
	}
	metricsSnapshot, operationErr := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: request.Context, Command: metrics.MetricsCommandInspect, DriveIDs: metricsDriveIDs(layer.driveOrder, ios)})
	if operationErr != nil {
		return InspectResponse{}, operationErr
	}
	operations := managementOperationsFromMetrics(metricsSnapshot.ManagementOperations)
	distributionSnapshot := distributionMetricsFromReducer(metricsSnapshot.Distribution, &metricsSnapshot.DistributionDetails)
	result := InspectResponse{CollectedAt: time.Now(), Drives: make([]DriveMonitoringStatus, 0, len(layer.driveOrder)), Operations: operations}
	result.Status = statusFromMetrics(layer.Phase(), distribution.GetMetricsResponse{})
	if distributionLayer == nil {
		result.DistributionError = "Distribution layer is not initialized"
	} else {
		result.Distribution = distributionSnapshot
		result.DistributionAvailable = true
		result.Status = statusFromMetrics(layer.Phase(), distributionSnapshot)
	}
	result.CleanupWorkersStarted = backgroundProcessesStarted && !layer.disableCleanupWorker
	result.Status.CleanupWorkersStarted = result.CleanupWorkersStarted
	result.Status.DistributionAvailable = result.DistributionAvailable
	result.Status.DistributionError = result.DistributionError
	if layer.Phase() == LifecycleReady && ((!layer.disableCleanupWorker && !result.CleanupWorkersStarted) || !result.DistributionAvailable) {
		result.Status.Level = StatusDegraded
	}
	if orchestrationLayer != nil {
		result.CleanupCandidates = cleanupCandidatesFromMetrics(metricsSnapshot.CleanupCandidates)
		result.Namespace = namespaceFromMetrics(metricsSnapshot.Namespace)
		result.NamespaceAvailable = true
		result.LogicalFreeBytes = metricsSnapshot.LogicalFreeBytes
		result.LogicalCapacityAvailable = metricsSnapshot.LogicalCapacityAvailable
		result.LogicalCapacityError = metricsSnapshot.LogicalCapacityError
	} else {
		result.NamespaceError = "Orchestration layer is not initialized"
		result.LogicalCapacityError = result.NamespaceError
	}
	for index, wwn := range layer.driveOrder {
		if err := request.Context.Err(); err != nil {
			return InspectResponse{}, err
		}
		config := layer.drives[wwn]
		drive := DriveMonitoringStatus{WWN: wwn, Root: config.Root, Mountpoint: config.Mountpoint}
		for _, orphan := range result.Distribution.OrphanChunksByDrive {
			if orphan.DriveIndex == index {
				drive.OrphanChunkCount = orphan.OrphanChunkCount
				break
			}
		}
		controlReference, hasControlReference := metricsSnapshot.DriveControlReferences[wwn]
		if hasControlReference {
			drive.CleanupPermissions = shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: controlReference.DeleteDeprecatedVersionsAllowed, PreserveAbnormalDataAllowed: controlReference.PreserveAbnormalDataAllowed, DeleteLogicalObjectsAllowed: controlReference.DeleteLogicalObjectsAllowed}
			drive.CleanupPermissionsAvailable = true
		}
		if observation, exists := metricsSnapshot.DriveObservations[wwn]; exists {
			drive.Device = deviceStatusFromMetrics(observation)
			drive.DeviceStatusAvailable = observation.DeviceStatusAvailable
			drive.DeviceStatusError = observation.DeviceStatusError
			drive.DevicePath = observation.DevicePath
			drive.DeviceIdentityAvailable = observation.DeviceIdentityAvailable
			drive.DeviceIdentityError = observation.DeviceIdentityError
			drive.Capacity = observation.Capacity
			drive.CapacityAvailable = observation.CapacityAvailable
			drive.CapacityError = observation.CapacityError
			drive.CapacitySource = observation.CapacitySource
			drive.CapacityRetrievedAt = observation.CapacityRetrievedAt
			drive.IOMetrics = ioMetricsFromReducer(metricsSnapshot.IOByDrive[wwn])
			drive.IOMetricsAvailable = true
		} else {
			drive.DeviceStatusError = "No device observation has been published to Metrics"
			drive.DeviceIdentityError = drive.DeviceStatusError
			drive.CapacityError = drive.DeviceStatusError
			if index < len(ios) && ios[index] != nil {
				drive.IOMetrics = ioMetricsFromReducer(metricsSnapshot.IOByDrive[wwn])
				drive.IOMetricsAvailable = true
			} else {
				drive.IOMetricsError = "I/O metrics source is not configured for this drive"
			}
		}
		if hasControlReference {
			drive.ControlState = driveControlStateFromMetrics(wwn, drive.Device, controlReference)
		} else {
			drive.ControlState = DriveControlState{Observation: DriveRuntimeObservation{WWN: wwn}, OperationalState: DriveOperationalUnavailable, SMARTHealthAssessment: "Unknown"}
		}
		result.Drives = append(result.Drives, drive)
		if (!drive.DeviceIdentityAvailable || !drive.CapacityAvailable || !drive.IOMetricsAvailable) && result.Status.Level == StatusHealthy {
			result.Status.Level = StatusDegraded
		}
	}
	result.IOMetricsAggregate = ioMetricsFromReducer(metricsSnapshot.IOAggregate)
	result.CapacityAggregate, result.CapacityDriveCount = metricsSnapshot.CapacityAggregate, metricsSnapshot.CapacityDriveCount
	return result, nil
}
