package management

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/orchestration"
)

// Start begins the Management lifecycle. Startup initialization runs before
// the instance can be used by FUSE.
func (layer *Management) Start() error {
	if err := layer.startGRPCServer(context.Background()); err != nil {
		return fmt.Errorf("start Worker gRPC server: %w", err)
	}
	if layer.scheduler == nil {
		return nil
	}
	if err := layer.scheduler.Start(); err != nil {
		if errors.Is(err, ErrSchedulerAlreadyStarted) {
			return err
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return errors.Join(err, layer.stopGRPCServer(stopCtx))
	}
	return nil
}

// WaitReady waits until all startup initialization units have completed.
func (layer *Management) WaitReady(ctx context.Context) error {
	if layer.scheduler == nil {
		return nil
	}
	return layer.scheduler.WaitReady(ctx)
}

// Phase returns the current Management lifecycle phase.
func (layer *Management) Phase() LifecyclePhase {
	if layer.scheduler == nil {
		return LifecycleReady
	}
	return layer.scheduler.Phase()
}

// Stop stops the lifecycle scheduler at a safe execution-unit boundary.
func (layer *Management) Stop(ctx context.Context) error {
	if err := layer.admit(operationNatureStop); err != nil {
		return err
	}
	if ctx == nil {
		return fmt.Errorf("stop context is required")
	}
	var stopErr error
	if layer.scheduler != nil {
		stopErr = layer.scheduler.Stop(ctx)
	}
	return errors.Join(stopErr, layer.stopGRPCServer(ctx))
}

// SetOrchestration publishes the fully initialized Orchestration layer.
// It is only valid from an InitializationTask before the scheduler enters Ready.
func (layer *Management) SetOrchestration(orchestrationLayer *orchestration.Orchestration) error {
	if orchestrationLayer == nil {
		return fmt.Errorf("Orchestration layer is required")
	}
	if layer.scheduler == nil || layer.scheduler.Phase() != LifecycleInitializing {
		return fmt.Errorf("Orchestration can only be set during initialization")
	}
	layer.stateMu.RLock()
	alreadySet := layer.orchestration != nil
	hasIOs := len(layer.ios) == len(layer.driveOrder) && len(layer.ios) > 0
	layer.stateMu.RUnlock()
	if alreadySet {
		return fmt.Errorf("Orchestration layer is already set")
	}
	if err := orchestrationLayer.SetCleanupPermissionStore(layer.cleanupPermissionStore); err != nil {
		return err
	}
	if hasIOs {
		orchestrationLayer.SetPlacementReservationCoordinator(layer)
	}
	orchestrationLayer.SetTraceRecorder(layer.trace)
	layer.stateMu.Lock()
	defer layer.stateMu.Unlock()
	if layer.scheduler == nil || layer.scheduler.Phase() != LifecycleInitializing {
		return fmt.Errorf("Orchestration can only be set during initialization")
	}
	if layer.orchestration != nil {
		return fmt.Errorf("Orchestration layer is already set")
	}
	layer.orchestration = orchestrationLayer
	return nil
}

// LifecycleErrno returns the CUE POSIX admission errno for FUSE callbacks.
// Bookkeeping operations use their own Management API admission category.
func (layer *Management) LifecycleErrno() syscall.Errno {
	return admissionErrno(layer.Phase(), operationNaturePOSIX)
}

// StartBackgroundProcesses starts the autonomous processes owned by the
// initialized layers. It must be called after WaitReady and before accepting
// external filesystem requests. Publishing a layer during initialization must
// not start its worker before the remaining layers have been initialized.
func (layer *Management) StartBackgroundProcesses(ctx context.Context) error {
	if err := layer.admit(operationNatureManagementBackground); err != nil {
		return err
	}
	if ctx == nil {
		return fmt.Errorf("background process context is required")
	}
	return layer.startBackgroundProcesses(ctx)
}

func (layer *Management) startBackgroundProcesses(ctx context.Context) error {
	layer.workerLifecycleMu.Lock()
	defer layer.workerLifecycleMu.Unlock()
	if ctx == nil {
		return fmt.Errorf("background process context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	orchestrationLayer, distributionLayer, ios, started := layer.stateSnapshot()
	if started {
		return nil
	}
	if distributionLayer == nil {
		return fmt.Errorf("Distribution layer is not initialized")
	}
	if orchestrationLayer != nil && !layer.disableCleanupWorker {
		if err := orchestrationLayer.StartCleanupWorker(ctx, layer.runOrchestrationCleanup); err != nil {
			return fmt.Errorf("start Orchestration cleanup worker: %w", err)
		}
	}
	for index, device := range ios {
		if err := device.StartMonitoring(); err != nil {
			for stopped := index - 1; stopped >= 0; stopped-- {
				stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = ios[stopped].StopMonitoring(stopCtx)
				cancel()
			}
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if orchestrationLayer != nil {
				_ = orchestrationLayer.StopCleanupWorker(stopCtx)
			}
			return fmt.Errorf("start device monitoring for drive %d: %w", index+1, err)
		}
	}
	layer.stateMu.Lock()
	layer.backgroundProcessesStarted = true
	layer.stateMu.Unlock()
	return nil
}

// StopBackgroundProcesses stops the Orchestration-owned Cleanup worker.
// The lifecycle mutex serializes complete start/stop transitions. The state
// mutex is used only to snapshot pointers and flags, never while waiting for workers.
func (layer *Management) StopBackgroundProcesses(ctx context.Context) error {
	layer.workerLifecycleMu.Lock()
	defer layer.workerLifecycleMu.Unlock()
	if ctx == nil {
		return fmt.Errorf("background process stop context is required")
	}
	orchestrationLayer, _, ios, _ := layer.stateSnapshot()

	var stopErr error
	if orchestrationLayer != nil {
		if err := orchestrationLayer.StopCleanupWorker(ctx); err != nil {
			stopErr = errors.Join(stopErr, fmt.Errorf("stop Orchestration cleanup worker: %w", err))
		}
	}
	for index, device := range ios {
		if err := device.StopMonitoring(ctx); err != nil {
			stopErr = errors.Join(stopErr, fmt.Errorf("stop device monitoring for drive %d: %w", index+1, err))
		}
	}
	layer.stateMu.Lock()
	layer.backgroundProcessesStarted = false
	layer.stateMu.Unlock()
	return stopErr
}

func (layer *Management) lifecycleHooks() StateHookRegistry {
	return StateHookRegistry{
		LifecycleReady: {
			OnEnter: func(ctx context.Context) error {
				layer.stateMu.RLock()
				hasDistribution := layer.distribution != nil
				layer.stateMu.RUnlock()
				if !hasDistribution {
					return nil
				}
				return layer.startBackgroundProcesses(ctx)
			},
			OnExit: func(ctx context.Context) error {
				return layer.StopBackgroundProcesses(ctx)
			},
		},
	}
}
