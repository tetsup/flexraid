package management

import (
	"fmt"

	"github.com/tetsup/flexraid/pkg/distribution"
)

// SetDistribution publishes the initialized Distribution layer. Background
// processes are started separately after all startup initialization completes.
func (layer *Management) SetDistribution(distributed *distribution.Distribution) error {
	if distributed == nil {
		return fmt.Errorf("Distribution layer is required")
	}
	if layer.scheduler == nil || layer.scheduler.Phase() != LifecycleInitializing {
		return fmt.Errorf("Distribution can only be set during initialization")
	}
	layer.stateMu.Lock()
	defer layer.stateMu.Unlock()
	if layer.scheduler.Phase() != LifecycleInitializing {
		return fmt.Errorf("Distribution can only be set during initialization")
	}
	if layer.distribution != nil {
		return fmt.Errorf("Distribution layer is already set")
	}
	distributed.SetTraceRecorder(layer.trace)
	layer.distribution = distributed
	if err := layer.initializeMetricsQueue(distributed); err != nil {
		layer.distribution = nil
		return fmt.Errorf("initialize Metrics event queue: %w", err)
	}
	if layer.orchestration != nil {
		if err := layer.orchestration.SetMetricsPublisher(layer.metricsQueue); err != nil {
			return fmt.Errorf("connect Orchestration Metrics reducer: %w", err)
		}
	}
	return nil
}
