package metrics

import (
	"errors"
	"time"
)

// BackgroundWorkerStateChanged replaces the latest observable worker state.
// Dispatcher control remains authoritative in Management; Metrics retains only
// the detached reference state used by monitoring APIs.
type BackgroundWorkerStateChanged struct {
	ID                  string
	BasePriority        int
	EffectivePriority   int
	DeferredToTail      bool
	RunCount            uint64
	CompletedUnits      uint64
	NoWorkCount         uint64
	FailureCount        uint64
	ConsecutiveFailures uint64
	TotalDuration       time.Duration
	LastDuration        time.Duration
	LastRunAt           time.Time
	LastError           string
	Present             bool
}

func (BackgroundWorkerStateChanged) Kind() EventKind { return EventBackgroundWorkerStateChanged }
func (BackgroundWorkerStateChanged) metricsEvent()   {}
func (event BackgroundWorkerStateChanged) Validate() error {
	if event.ID == "" || event.TotalDuration < 0 || event.LastDuration < 0 {
		return errors.New("invalid background worker reference state")
	}
	return nil
}
