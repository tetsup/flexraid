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
	operations, operationErr := layer.snapshotOperationMetrics()
	if operationErr != nil {
		return GetStatusResponse{}, operationErr
	}
	result := statusFromMetrics(phase, distribution.GetMetricsResponse{})
	result.Operations = operations
	if distributionLayer == nil {
		result.DistributionError = "Distribution layer is not initialized"
	} else {
		metrics, metricsErr := distributionLayer.GetMetrics(distribution.GetMetricsRequest{Context: request.Context, SummaryOnly: true})
		if metricsErr != nil {
			result.DistributionError = metricsErr.Error()
		} else {
			result.DistributionAvailable = true
			result.IntegrityErrorCount = metrics.IntegrityErrorCount
			result.RecoveryFailureCount = metrics.RecoveryFailureCount
			result = statusFromMetrics(phase, metrics)
			result.Operations = operations
			result.DistributionAvailable = true
		}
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
	operations, operationErr := layer.snapshotOperationMetrics()
	if operationErr != nil {
		return GetDetailedStatusResponse{}, operationErr
	}
	result := GetDetailedStatusResponse{CollectedAt: time.Now(), Drives: make([]DriveMonitoringStatus, 0, len(layer.driveOrder)), Operations: operations}
	result.Status = statusFromMetrics(layer.Phase(), distribution.GetMetricsResponse{})
	if distributionLayer == nil {
		result.DistributionError = "Distribution layer is not initialized"
	} else {
		metrics, metricsErr := distributionLayer.GetMetrics(distribution.GetMetricsRequest{Context: request.Context})
		if metricsErr != nil {
			result.DistributionError = metricsErr.Error()
		} else {
			result.Distribution = metrics
			result.DistributionAvailable = true
			result.Status = statusFromMetrics(layer.Phase(), metrics)
		}
	}
	result.CleanupWorkersStarted = backgroundProcessesStarted && !layer.disableCleanupWorker
	result.Status.CleanupWorkersStarted = result.CleanupWorkersStarted
	result.Status.DistributionAvailable = result.DistributionAvailable
	result.Status.DistributionError = result.DistributionError
	if layer.Phase() == LifecycleReady && ((!layer.disableCleanupWorker && !result.CleanupWorkersStarted) || !result.DistributionAvailable) {
		result.Status.Level = StatusDegraded
	}
	if orchestrationLayer != nil {
		cache, cacheErr := orchestrationLayer.GetMetrics(orchestration.GetMetricsRequest{Context: request.Context, SummaryOnly: true})
		if cacheErr != nil {
			return GetDetailedStatusResponse{}, cacheErr
		}
		result.CleanupCandidateCount = cache.RuntimeMemory.CleanupCandidateCount
		statfs, statErr := orchestrationLayer.StatFs(orchestration.StatFsRequest{Context: request.Context})
		if statErr != nil {
			result.LogicalCapacityError = statErr.Error()
		} else {
			result.LogicalFreeBytes = statfs.Bavail * statfs.Bsize
			result.LogicalCapacityAvailable = true
		}
	} else {
		result.LogicalCapacityError = "Orchestration layer is not initialized"
	}
	permissionSnapshot := layer.cleanupPermissionStore.Snapshot()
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
		if index < len(permissionSnapshot.Drives) {
			drive.CleanupPermissions = permissionSnapshot.Drives[index]
			drive.CleanupPermissionsAvailable = true
		}
		if index < len(ios) && ios[index] != nil {
			device, deviceErr := ios[index].GetDeviceStatus(physicalio.GetDeviceStatusRequest{Context: request.Context})
			if ctxErr := request.Context.Err(); ctxErr != nil {
				return GetDetailedStatusResponse{}, ctxErr
			}
			if deviceErr != nil {
				drive.DeviceStatusError = deviceErr.Error()
				drive.DeviceIdentityError = deviceErr.Error()
				drive.CapacityError = deviceErr.Error()
			} else {
				drive.Device = device.Status
				drive.DeviceStatusAvailable = device.Status.DeviceStatusAvailable
				drive.DeviceStatusError = device.Status.DeviceStatusError
				drive.DevicePath = device.Status.DevicePath
				drive.DeviceIdentityAvailable = device.Status.DeviceIdentityAvailable
				drive.DeviceIdentityError = device.Status.DeviceIdentityError
				drive.Capacity = device.Status.Capacity
				drive.CapacityAvailable = device.Status.CapacityAvailable
				drive.CapacityError = device.Status.CapacityError
				drive.CapacitySource = device.Status.CapacitySource
				drive.CapacityRetrievedAt = device.Status.CapacityRetrievedAt
			}
			drive.IOMetrics, deviceErr = ios[index].GetMetrics(physicalio.GetMetricsRequest{Context: request.Context})
			if ctxErr := request.Context.Err(); ctxErr != nil {
				return GetDetailedStatusResponse{}, ctxErr
			}
			if deviceErr != nil {
				drive.IOMetricsError = deviceErr.Error()
			} else {
				drive.IOMetricsAvailable = true
			}
		} else {
			drive.DeviceStatusError = "I/O device status source is not configured for this drive"
			drive.DeviceIdentityError = drive.DeviceStatusError
			drive.CapacityError = drive.DeviceStatusError
			drive.IOMetricsError = "I/O metrics source is not configured for this drive"
		}
		drive.ControlState = deriveDriveControlState(wwn, drive.Device, drive.CleanupPermissions)
		layer.storeDriveControlState(wwn, drive.ControlState)
		if !drive.DeviceIdentityAvailable || !drive.CapacityAvailable || !drive.IOMetricsAvailable {
			if result.Status.Level == StatusHealthy {
				result.Status.Level = StatusDegraded
			}
		}
		result.Drives = append(result.Drives, drive)
	}
	result.IOMetricsAggregate, err = layer.snapshotIOMetricsAggregate()
	if err != nil {
		return GetDetailedStatusResponse{}, err
	}
	result.CapacityAggregate, result.CapacityDriveCount = aggregateCapacity(result.Drives)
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
	operations, operationErr := layer.snapshotOperationMetrics()
	if operationErr != nil {
		return InspectResponse{}, operationErr
	}
	result := InspectResponse{CollectedAt: time.Now(), Drives: make([]DriveMonitoringStatus, 0, len(layer.driveOrder)), Operations: operations}
	result.Status = statusFromMetrics(layer.Phase(), distribution.GetMetricsResponse{})
	if distributionLayer == nil {
		result.DistributionError = "Distribution layer is not initialized"
	} else {
		metrics, metricsErr := distributionLayer.GetMetrics(distribution.GetMetricsRequest{Context: request.Context, IncludeDetails: true})
		if metricsErr != nil {
			result.DistributionError = metricsErr.Error()
		} else {
			result.Distribution = metrics
			result.DistributionAvailable = true
			result.Status = statusFromMetrics(layer.Phase(), metrics)
		}
	}
	result.CleanupWorkersStarted = backgroundProcessesStarted && !layer.disableCleanupWorker
	result.Status.CleanupWorkersStarted = result.CleanupWorkersStarted
	result.Status.DistributionAvailable = result.DistributionAvailable
	result.Status.DistributionError = result.DistributionError
	if layer.Phase() == LifecycleReady && ((!layer.disableCleanupWorker && !result.CleanupWorkersStarted) || !result.DistributionAvailable) {
		result.Status.Level = StatusDegraded
	}
	permissionSnapshot := layer.cleanupPermissionStore.Snapshot()
	if orchestrationLayer != nil {
		cleanupMetrics, cleanupMetricsErr := orchestrationLayer.GetMetrics(orchestration.GetMetricsRequest{Context: request.Context})
		if cleanupMetricsErr != nil {
			return InspectResponse{}, cleanupMetricsErr
		}
		result.CleanupCandidates = cleanupMetrics.CleanupCandidates
		namespace, namespaceErr := orchestrationLayer.InspectNamespace(orchestration.InspectNamespaceRequest{Context: request.Context})
		if namespaceErr != nil {
			result.NamespaceError = namespaceErr.Error()
		} else {
			result.Namespace = namespace
			result.NamespaceAvailable = true
		}
		statfs, statErr := orchestrationLayer.StatFs(orchestration.StatFsRequest{Context: request.Context})
		if statErr != nil {
			result.LogicalCapacityError = statErr.Error()
		} else {
			result.LogicalFreeBytes = statfs.Bavail * statfs.Bsize
			result.LogicalCapacityAvailable = true
		}
	} else {
		result.NamespaceError = "Orchestration layer is not initialized"
		result.LogicalCapacityError = result.NamespaceError
	}
	for _, orphan := range result.Distribution.OrphanChunks {
		if orphan.DriveIndex >= 0 && orphan.DriveIndex < len(layer.driveOrder) {
			_ = orphan
		}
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
		if index < len(permissionSnapshot.Drives) {
			drive.CleanupPermissions = permissionSnapshot.Drives[index]
			drive.CleanupPermissionsAvailable = true
		}
		for _, orphan := range result.Distribution.OrphanChunks {
			if orphan.DriveIndex == index {
				drive.OrphanChunkCount++
			}
		}
		if index < len(ios) && ios[index] != nil {
			device, deviceErr := ios[index].GetDeviceStatus(physicalio.GetDeviceStatusRequest{Context: request.Context})
			if ctxErr := request.Context.Err(); ctxErr != nil {
				return InspectResponse{}, ctxErr
			}
			if deviceErr != nil {
				drive.DeviceStatusError = deviceErr.Error()
				drive.DeviceIdentityError = deviceErr.Error()
				drive.CapacityError = deviceErr.Error()
			} else {
				drive.Device = device.Status
				drive.DeviceStatusAvailable = device.Status.DeviceStatusAvailable
				drive.DeviceStatusError = device.Status.DeviceStatusError
				drive.DevicePath = device.Status.DevicePath
				drive.DeviceIdentityAvailable = device.Status.DeviceIdentityAvailable
				drive.DeviceIdentityError = device.Status.DeviceIdentityError
				drive.Capacity = device.Status.Capacity
				drive.CapacityAvailable = device.Status.CapacityAvailable
				drive.CapacityError = device.Status.CapacityError
				drive.CapacitySource = device.Status.CapacitySource
				drive.CapacityRetrievedAt = device.Status.CapacityRetrievedAt
			}
			drive.IOMetrics, deviceErr = ios[index].GetMetrics(physicalio.GetMetricsRequest{Context: request.Context})
			if ctxErr := request.Context.Err(); ctxErr != nil {
				return InspectResponse{}, ctxErr
			}
			if deviceErr != nil {
				drive.IOMetricsError = deviceErr.Error()
			} else {
				drive.IOMetricsAvailable = true
			}
		} else {
			drive.DeviceStatusError = "I/O device status source is not configured for this drive"
			drive.DeviceIdentityError = drive.DeviceStatusError
			drive.CapacityError = drive.DeviceStatusError
			drive.IOMetricsError = "I/O metrics source is not configured for this drive"
		}
		drive.ControlState = deriveDriveControlState(wwn, drive.Device, drive.CleanupPermissions)
		layer.storeDriveControlState(wwn, drive.ControlState)
		result.Drives = append(result.Drives, drive)
		if (!drive.DeviceIdentityAvailable || !drive.CapacityAvailable || !drive.IOMetricsAvailable) && result.Status.Level == StatusHealthy {
			result.Status.Level = StatusDegraded
		}
	}
	result.IOMetricsAggregate, err = layer.snapshotIOMetricsAggregate()
	if err != nil {
		return InspectResponse{}, err
	}
	result.CapacityAggregate, result.CapacityDriveCount = aggregateCapacity(result.Drives)
	return result, nil
}

func (layer *Management) snapshotIOMetricsAggregate() (physicalio.GetMetricsResponse, error) {
	if layer.metricsQueue == nil {
		return physicalio.GetMetricsResponse{}, fmt.Errorf("Management Metrics reducer is not initialized")
	}
	values, err := layer.metricsQueue.GetDomainOperations(metrics.DomainIO, "")
	if err != nil {
		return physicalio.GetMetricsResponse{}, err
	}
	result := physicalio.GetMetricsResponse{Operations: make(map[physicalio.Operation]physicalio.OperationMetrics, len(values))}
	for name, value := range values {
		result.Operations[physicalio.Operation(name)] = physicalio.OperationMetrics{
			SuccessCount: value.SuccessCount, FailureCount: value.FailureCount,
			ReadErrorCount: value.ReadErrorCount, UniqueReadErrorFileCount: value.UniqueReadErrorFileCount,
			TotalDuration: value.TotalDuration,
			Recent: physicalio.RecentOperationMetrics{
				ProcessedCount: value.Recent.ProcessedCount, SuccessCount: value.Recent.SuccessCount,
				FailureCount: value.Recent.FailureCount, ReadErrorCount: value.Recent.ReadErrorCount,
				TotalDuration: value.Recent.TotalDuration, MaxDuration: value.Recent.MaxDuration,
			},
		}
	}
	return result, nil
}

func aggregateCapacity(drives []DriveMonitoringStatus) (shared.Capacity, uint64) {
	var result shared.Capacity
	var count uint64
	for _, drive := range drives {
		if !drive.CapacityAvailable {
			continue
		}
		result.TotalBytes = saturatingAddBytes(result.TotalBytes, drive.Capacity.TotalBytes)
		result.FreeBytes = saturatingAddBytes(result.FreeBytes, drive.Capacity.FreeBytes)
		result.AvailableBytes = saturatingAddBytes(result.AvailableBytes, drive.Capacity.AvailableBytes)
		count++
	}
	return result, count
}

func saturatingAddBytes(a, b uint64) uint64 {
	const maxUint64 = ^uint64(0)
	if maxUint64-a < b {
		return maxUint64
	}
	return a + b
}
