package management

import (
	"context"
	"fmt"
	"time"

	"github.com/tetsup/flexraid/pkg/orchestration"
)

const (
	orchestrationWritebackWorkerID        BackgroundWorkerID = "orchestration-writeback"
	orchestrationWritebackMinimumDirtyAge                    = time.Second
)

type orchestrationWritebackWorker struct {
	management *Management
}

func (layer *Management) registerOrchestrationWritebackWorker() error {
	return layer.RegisterBackgroundWorker(
		orchestrationWritebackWorkerID,
		BackgroundPriorityWriteback,
		&orchestrationWritebackWorker{management: layer},
	)
}

func (worker *orchestrationWritebackWorker) RunUnit(ctx context.Context) (worked bool, err error) {
	if worker == nil || worker.management == nil {
		return false, fmt.Errorf("Orchestration Writeback worker is not initialized")
	}
	if ctx == nil {
		return false, fmt.Errorf("Orchestration Writeback context is required")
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
	defer func() { layer.recordOperation("OrchestrationWriteback", started, err) }()
	response, writebackErr := orchestrationLayer.WritebackNext(orchestration.WritebackNextRequest{Context: ctx, MinimumDirtyAge: orchestrationWritebackMinimumDirtyAge})
	if writebackErr != nil {
		return false, writebackErr
	}
	return response.Processed, nil
}
