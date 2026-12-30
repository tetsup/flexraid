package management

import (
	"context"
	"fmt"
	"time"
)

const orchestrationCleanupWorkerID BackgroundWorkerID = "orchestration-cleanup"

type orchestrationCleanupWorker struct {
	management *Management
}

func (layer *Management) registerOrchestrationCleanupWorker() error {
	return layer.RegisterBackgroundWorker(
		orchestrationCleanupWorkerID,
		BackgroundPriorityCleanup,
		&orchestrationCleanupWorker{management: layer},
	)
}

func (worker *orchestrationCleanupWorker) RunUnit(ctx context.Context) (worked bool, err error) {
	if worker == nil || worker.management == nil {
		return false, fmt.Errorf("Orchestration Cleanup worker is not initialized")
	}
	layer := worker.management
	if phase := layer.Phase(); phase != LifecycleReady && phase != LifecycleCacheLimited {
		return false, nil
	}
	layer.stateMu.RLock()
	orchestrationLayer := layer.orchestration
	layer.stateMu.RUnlock()
	if orchestrationLayer == nil {
		return false, nil
	}
	started := time.Now()
	defer func() { layer.recordOperation("OrchestrationCleanup", started, err) }()
	response, cleanupErr := orchestrationLayer.CleanupBackgroundUnit(ctx)
	if cleanupErr != nil {
		return false, cleanupErr
	}
	worked = response.ProcessedUnits > 0
	return worked, nil
}
