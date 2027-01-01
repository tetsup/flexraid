package management

import (
	"fmt"
	"syscall"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/orchestration"
)

type operationNature string

const (
	operationNaturePOSIX                 operationNature = "POSIX"
	operationNatureCacheRead             operationNature = "CacheRead"
	operationNatureBookkeeping           operationNature = "Bookkeeping"
	operationNatureStatus                operationNature = "Status"
	operationNatureObservation           operationNature = "Observation"
	operationNatureAudit                 operationNature = "Audit"
	operationNatureMaintenanceRequest    operationNature = "MaintenanceRequest"
	operationNatureReinitialize          operationNature = "Reinitialize"
	operationNatureStop                  operationNature = "Stop"
	operationNatureCleanupExecution      operationNature = "CleanupExecution"
	operationNatureCleanupPolicyMutation operationNature = "CleanupPolicyMutation"
	operationNatureTaskControl           operationNature = "TaskControl"
	operationNatureOrchestrationCleanup  operationNature = "OrchestrationCleanup"
	operationNatureManagementBackground  operationNature = "ManagementBackgroundWork"
	operationNatureRecovery              operationNature = "Recovery"
	operationNatureScrub                 operationNature = "Scrub"
)

// lifecycleAdmission mirrors spec/lifecycle.cue's generated Phase × OperationNature matrix.
var lifecycleAdmission = map[operationNature]map[LifecyclePhase]bool{
	operationNaturePOSIX:                 {LifecycleReady: true, LifecycleCacheLimited: true},
	operationNatureCacheRead:             {LifecycleReady: true, LifecycleCacheLimited: true},
	operationNatureBookkeeping:           {LifecycleReady: true, LifecycleCacheLimited: true, LifecycleDraining: true, LifecycleMaintenance: true, LifecycleFailed: true},
	operationNatureStatus:                {LifecycleInitializing: true, LifecycleReady: true, LifecycleCacheLimited: true, LifecycleDraining: true, LifecycleMaintenance: true, LifecycleFailed: true},
	operationNatureObservation:           {LifecycleReady: true, LifecycleCacheLimited: true, LifecycleDraining: true, LifecycleMaintenance: true, LifecycleFailed: true},
	operationNatureAudit:                 {LifecycleReady: true, LifecycleMaintenance: true, LifecycleFailed: true},
	operationNatureMaintenanceRequest:    {LifecycleReady: true, LifecycleCacheLimited: true, LifecycleDraining: true, LifecycleMaintenance: true, LifecycleFailed: true},
	operationNatureReinitialize:          {LifecycleMaintenance: true},
	operationNatureStop:                  {LifecycleInitializing: true, LifecycleReady: true, LifecycleCacheLimited: true, LifecycleDraining: true, LifecycleMaintenance: true, LifecycleFailed: true},
	operationNatureCleanupExecution:      {LifecycleReady: true},
	operationNatureCleanupPolicyMutation: {LifecycleReady: true, LifecycleCacheLimited: true, LifecycleDraining: true, LifecycleMaintenance: true, LifecycleFailed: true},
	operationNatureTaskControl:           {LifecycleReady: true, LifecycleCacheLimited: true, LifecycleDraining: true, LifecycleMaintenance: true, LifecycleFailed: true},
	operationNatureOrchestrationCleanup:  {LifecycleReady: true, LifecycleCacheLimited: true},
	operationNatureManagementBackground:  {LifecycleReady: true},
	operationNatureRecovery:              {LifecycleMaintenance: true},
	operationNatureScrub:                 {LifecycleMaintenance: true},
}

func admissionErrno(phase LifecyclePhase, nature operationNature) syscall.Errno {
	if lifecycleAdmission[nature][phase] {
		return 0
	}
	if phase == LifecycleFailed && (nature == operationNaturePOSIX || nature == operationNatureCleanupExecution) {
		return syscall.EIO
	}
	return syscall.EBUSY
}

func (layer *Management) admit(nature operationNature) error {
	phase := layer.Phase()
	if errno := admissionErrno(phase, nature); errno != 0 {
		return fmt.Errorf("%s operation is not admitted during lifecycle phase %d: %w", nature, phase, errno)
	}
	return nil
}

func (layer *Management) orchestrationFor(nature operationNature) (*orchestration.Orchestration, error) {
	if err := layer.admit(nature); err != nil {
		return nil, err
	}
	layer.stateMu.RLock()
	orchestrationLayer := layer.orchestration
	layer.stateMu.RUnlock()
	if orchestrationLayer == nil {
		return nil, fmt.Errorf("Orchestration layer is not initialized")
	}
	return orchestrationLayer, nil
}

func (layer *Management) stateSnapshot() (*orchestration.Orchestration, *distribution.Distribution, []*physicalio.IO, bool) {
	layer.stateMu.RLock()
	defer layer.stateMu.RUnlock()
	return layer.orchestration, layer.distribution, append([]*physicalio.IO(nil), layer.ios...), layer.backgroundProcessesStarted
}
