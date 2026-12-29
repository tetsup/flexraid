package metrics

import (
	"context"
	"fmt"

	"github.com/tetsup/flexraid/pkg/shared"
)

// MetricsCommand identifies a Management observation command. Each command
// selects only the reducer state needed to build that command's response.
type MetricsCommand string

const (
	MetricsCommandManagement     MetricsCommand = "management"
	MetricsCommandRuntime        MetricsCommand = "runtime"
	MetricsCommandStatus         MetricsCommand = "status"
	MetricsCommandDetailedStatus MetricsCommand = "detailed-status"
	MetricsCommandInspect        MetricsCommand = "inspect"
)

type MetricsQuery struct {
	Context  context.Context
	Command  MetricsCommand
	DriveIDs []string
}

type MetricsResponse struct {
	ManagementOperations     map[string]DomainOperationMetrics
	BackgroundWorkers        []BackgroundWorkerStateChanged
	DriveObservations        map[string]DriveObservation
	DriveControlReferences   map[string]DriveControlReferenceChanged
	CapacityAggregate        shared.Capacity
	CapacityDriveCount       uint64
	LogicalFreeBytes         uint64
	LogicalCapacityAvailable bool
	LogicalCapacityError     string
	Namespace                NamespaceSnapshot
	HealthIncluded           bool
	DistributionIncluded     bool
	RuntimeIncluded          bool
	IOIncluded               bool
	Distribution             DistributionDomainMetrics
	Runtime                  RuntimeAggregate
	DistributionAggregate    DistributionAggregate
	CleanupCandidateCount    uint64
	IntegrityErrorCount      uint64
	RecoveryFailureCount     uint64
	IOByDrive                map[string]map[string]DomainOperationMetrics
	IOAggregate              map[string]DomainOperationMetrics
	CleanupCandidates        []CleanupCandidate
	DistributionDetails      DistributionDetails
}

// GetMetrics is the sole command-oriented diagnostics read API. It selects
// reducer-owned fields by Management command instead of exposing layer-local
// GetMetrics methods that independently assemble diagnostic responses.
func (q *EventQueue) GetMetrics(query MetricsQuery) (MetricsResponse, error) {
	if query.Context == nil {
		return MetricsResponse{}, fmt.Errorf("metrics query context is required")
	}
	if err := query.Context.Err(); err != nil {
		return MetricsResponse{}, err
	}
	if q == nil || q.inventory == nil {
		return MetricsResponse{}, fmt.Errorf("metrics reducer is not initialized")
	}
	return q.inventory.getMetricsForCommand(query)
}

// GetMetrics collects only the reducer facts required by one Management command.
func (i *Inventory) getMetricsForCommand(query MetricsQuery) (MetricsResponse, error) {
	if query.Context == nil {
		return MetricsResponse{}, fmt.Errorf("metrics query context is required")
	}
	if err := query.Context.Err(); err != nil {
		return MetricsResponse{}, err
	}
	if query.Command != MetricsCommandManagement && query.Command != MetricsCommandRuntime && query.Command != MetricsCommandStatus && query.Command != MetricsCommandDetailedStatus && query.Command != MetricsCommandInspect {
		return MetricsResponse{}, fmt.Errorf("unsupported metrics command %q", query.Command)
	}
	result := MetricsResponse{}
	var err error
	if query.Command == MetricsCommandManagement || query.Command == MetricsCommandStatus || query.Command == MetricsCommandDetailedStatus || query.Command == MetricsCommandInspect {
		result.ManagementOperations, err = i.GetDomainOperations(DomainManagement, "")
		if err != nil {
			return MetricsResponse{}, err
		}
	}
	if query.Command == MetricsCommandManagement {
		result.BackgroundWorkers, err = i.getBackgroundWorkerStates()
		if err != nil {
			return MetricsResponse{}, err
		}
	}
	if query.Command == MetricsCommandRuntime {
		result.RuntimeIncluded = true
		result.DistributionIncluded = true
		result.Runtime, err = i.GetRuntimeAggregate()
		if err != nil {
			return MetricsResponse{}, err
		}
		result.DistributionAggregate, err = i.GetDistributionAggregate()
		if err != nil {
			return MetricsResponse{}, err
		}
		if err := query.Context.Err(); err != nil {
			return MetricsResponse{}, err
		}
		return result, nil
	}
	if query.Command == MetricsCommandStatus {
		result.HealthIncluded = true
		i.mu.RLock()
		if !i.ready {
			i.mu.RUnlock()
			return MetricsResponse{}, ErrInventoryNotInitialized
		}
		result.IntegrityErrorCount = i.distributionIntegrityErrors
		result.RecoveryFailureCount = i.distributionRecoveryFailures
		i.mu.RUnlock()
	} else if query.Command == MetricsCommandDetailedStatus || query.Command == MetricsCommandInspect {
		result.DistributionIncluded = true
		result.Distribution, err = i.GetDistributionMetrics()
		if err != nil {
			return MetricsResponse{}, err
		}
	}
	if query.Command == MetricsCommandDetailedStatus || query.Command == MetricsCommandInspect {
		result.DriveObservations, result.DriveControlReferences, result.CapacityAggregate, result.CapacityDriveCount, result.LogicalFreeBytes, result.LogicalCapacityAvailable, result.LogicalCapacityError, err = i.getDriveReferenceSnapshot(query.DriveIDs)
		if err != nil {
			return MetricsResponse{}, err
		}
		result.RuntimeIncluded = true
		result.IOIncluded = true
		i.mu.RLock()
		if !i.ready {
			i.mu.RUnlock()
			return MetricsResponse{}, ErrInventoryNotInitialized
		}
		result.CleanupCandidateCount = i.runtimeAggregate.CleanupCandidateCount
		i.mu.RUnlock()
		result.IOByDrive = make(map[string]map[string]DomainOperationMetrics, len(query.DriveIDs))
		for _, driveID := range query.DriveIDs {
			if err := query.Context.Err(); err != nil {
				return MetricsResponse{}, err
			}
			operations, readErr := i.GetDomainOperations(DomainIO, driveID)
			if readErr != nil {
				return MetricsResponse{}, readErr
			}
			result.IOByDrive[driveID] = operations
		}
		result.IOAggregate, err = i.GetDomainOperations(DomainIO, "")
		if err != nil {
			return MetricsResponse{}, err
		}
	}
	if query.Command == MetricsCommandInspect {
		result.Namespace, err = i.getNamespaceSnapshot()
		if err != nil {
			return MetricsResponse{}, err
		}
		result.CleanupCandidates, err = i.getCleanupCandidates()
		if err != nil {
			return MetricsResponse{}, err
		}
		result.DistributionDetails, err = i.GetDistributionDetails()
		if err != nil {
			return MetricsResponse{}, err
		}
	}
	if err := query.Context.Err(); err != nil {
		return MetricsResponse{}, err
	}
	return result, nil
}
