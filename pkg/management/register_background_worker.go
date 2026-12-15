package management

import "fmt"

// RegisterBackgroundWorker registers an independent worker queue with the
// Management-owned dispatcher. Lower priority values are selected first.
// Registration during Initializing remains available after Scheduler.Start so
// initialization can publish workers before Lifecycle enters Ready.
func (layer *Management) RegisterBackgroundWorker(id BackgroundWorkerID, priority int, worker BackgroundWorker) error {
	if layer == nil {
		return fmt.Errorf("Management layer is required")
	}
	phase := layer.Phase()
	if phase != LifecycleInitializing && phase != LifecycleReady {
		return fmt.Errorf("Background workers can only be registered while Initializing or Ready")
	}
	if layer.scheduler != nil {
		layer.scheduler.mu.Lock()
		started := layer.scheduler.started
		layer.scheduler.mu.Unlock()
		if started && phase != LifecycleInitializing {
			return fmt.Errorf("Background workers must be registered before Lifecycle Ready")
		}
	}
	if layer.backgroundDispatcher == nil {
		return fmt.Errorf("Management Background dispatcher is required")
	}
	if err := layer.backgroundDispatcher.Register(id, priority, worker); err != nil {
		return err
	}
	if layer.scheduler != nil {
		layer.scheduler.notifyBackgroundWork()
	}
	return nil
}

// SetBackgroundPriorityPolicy installs the Management policy evaluated before
// every Background safe unit. A nil policy restores the base-priority policy.
func (layer *Management) SetBackgroundPriorityPolicy(policy BackgroundPriorityPolicy) error {
	if layer == nil || layer.backgroundDispatcher == nil {
		return fmt.Errorf("Management Background dispatcher is required")
	}
	layer.backgroundDispatcher.setPriorityPolicy(policy)
	return nil
}
