package management

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
)

// BackgroundWorkerID identifies an independently owned Background work queue.
type BackgroundWorkerID string

const (
	BackgroundPriorityWriteback = 100
	BackgroundPriorityCleanup   = 200
)

// BackgroundWorker executes at most one safe unit and reports whether it did work.
type BackgroundWorker interface {
	RunUnit(context.Context) (worked bool, err error)
}

// BackgroundWorkerFunc adapts a function to BackgroundWorker.
type BackgroundWorkerFunc func(context.Context) (worked bool, err error)

func (run BackgroundWorkerFunc) RunUnit(ctx context.Context) (bool, error) {
	return run(ctx)
}

// BackgroundWorkerMetrics is the Management-owned execution snapshot for one worker.
type BackgroundWorkerMetrics struct {
	ID                  BackgroundWorkerID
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
}

// BackgroundPriorityPolicy selects priorities from the latest worker metrics.
// It is evaluated before every safe unit; omitted IDs retain their base priority.
type BackgroundPriorityPolicy func([]BackgroundWorkerMetrics) map[BackgroundWorkerID]int

type registeredBackgroundWorker struct {
	id       BackgroundWorkerID
	priority int
	worker   BackgroundWorker
	metrics  BackgroundWorkerMetrics
}

// BackgroundDispatcher selects one independently owned worker for each safe unit.
// Workers retain their queues and candidate state; Management owns their order.
type BackgroundDispatcher struct {
	runMu            sync.Mutex
	mu               sync.RWMutex
	workers          []*registeredBackgroundWorker
	ids              map[BackgroundWorkerID]*registeredBackgroundWorker
	priorityPolicy   BackgroundPriorityPolicy
	metricsPublisher metrics.Publisher
}

func NewBackgroundDispatcher() *BackgroundDispatcher {
	return &BackgroundDispatcher{
		ids:            make(map[BackgroundWorkerID]*registeredBackgroundWorker),
		priorityPolicy: defaultBackgroundPriorityPolicy,
	}
}

func defaultBackgroundPriorityPolicy(metrics []BackgroundWorkerMetrics) map[BackgroundWorkerID]int {
	priorities := make(map[BackgroundWorkerID]int, len(metrics))
	for _, metric := range metrics {
		priorities[metric.ID] = metric.BasePriority
	}
	return priorities
}

// Register adds a worker to the Management-owned priority order.
// MetricsMutation: background-worker-state-changed
func (dispatcher *BackgroundDispatcher) Register(id BackgroundWorkerID, priority int, worker BackgroundWorker) error {
	if dispatcher == nil {
		return fmt.Errorf("background dispatcher is required")
	}
	if id == "" {
		return fmt.Errorf("background worker ID is required")
	}
	if worker == nil {
		return fmt.Errorf("background worker %q is required", id)
	}
	dispatcher.mu.Lock()
	if dispatcher.ids == nil {
		dispatcher.ids = make(map[BackgroundWorkerID]*registeredBackgroundWorker)
	}
	if _, exists := dispatcher.ids[id]; exists {
		return fmt.Errorf("background worker %q is already registered", id)
	}
	registered := &registeredBackgroundWorker{
		id:       id,
		priority: priority,
		worker:   worker,
		metrics: BackgroundWorkerMetrics{
			ID:           id,
			BasePriority: priority,
		},
	}
	dispatcher.ids[id] = registered
	dispatcher.workers = append(dispatcher.workers, registered)
	initialState := registered.metrics
	dispatcher.mu.Unlock()
	dispatcher.publishWorkerMetrics(initialState)
	return nil
}

// setPriorityPolicy replaces the Management-owned per-unit selection policy.
func (dispatcher *BackgroundDispatcher) setPriorityPolicy(policy BackgroundPriorityPolicy) {
	dispatcher.mu.Lock()
	defer dispatcher.mu.Unlock()
	if policy == nil {
		dispatcher.priorityPolicy = defaultBackgroundPriorityPolicy
		return
	}
	dispatcher.priorityPolicy = policy
}

// Metrics returns a stable snapshot of worker execution statistics.
func (dispatcher *BackgroundDispatcher) snapshotWorkerState() []BackgroundWorkerMetrics {
	if dispatcher == nil {
		return nil
	}
	dispatcher.mu.RLock()
	defer dispatcher.mu.RUnlock()
	result := make([]BackgroundWorkerMetrics, 0, len(dispatcher.workers))
	for _, worker := range dispatcher.workers {
		result = append(result, worker.metrics)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Next evaluates current priorities and executes no more than one safe unit.
// A failed worker is deferred behind every worker that has not failed, while
// other workers remain eligible in the same dispatch pass.
// MetricsMutation: background-worker-state-changed
func (dispatcher *BackgroundDispatcher) Next(ctx context.Context) (done bool, err error) {
	if dispatcher == nil {
		return true, fmt.Errorf("background dispatcher is required")
	}
	if ctx == nil {
		return true, fmt.Errorf("background dispatch context is required")
	}
	dispatcher.runMu.Lock()
	var pendingStates []BackgroundWorkerMetrics
	defer func() {
		dispatcher.runMu.Unlock()
		for _, state := range pendingStates {
			dispatcher.publishWorkerMetrics(state)
		}
	}()

	dispatcher.mu.RLock()
	workers := append([]*registeredBackgroundWorker(nil), dispatcher.workers...)
	metrics := make([]BackgroundWorkerMetrics, len(workers))
	for index, worker := range workers {
		metrics[index] = worker.metrics
	}
	policy := dispatcher.priorityPolicy
	dispatcher.mu.RUnlock()
	if policy == nil {
		policy = defaultBackgroundPriorityPolicy
	}

	priorities := policy(metrics)
	effectivePriorities := make(map[BackgroundWorkerID]int, len(workers))
	for _, worker := range workers {
		priority, exists := priorities[worker.id]
		if !exists {
			priority = worker.priority
		}
		effectivePriorities[worker.id] = priority
	}
	sort.SliceStable(workers, func(i, j int) bool {
		left, right := workers[i], workers[j]
		leftFailed := left.metrics.ConsecutiveFailures > 0
		rightFailed := right.metrics.ConsecutiveFailures > 0
		if leftFailed != rightFailed {
			return !leftFailed
		}
		leftPriority := effectivePriorities[left.id]
		rightPriority := effectivePriorities[right.id]
		if leftPriority != rightPriority {
			return leftPriority < rightPriority
		}
		return left.id < right.id
	})

	dispatcher.mu.Lock()
	var changedStates []BackgroundWorkerMetrics
	for _, registered := range workers {
		effective := effectivePriorities[registered.id]
		deferred := registered.metrics.ConsecutiveFailures > 0
		if registered.metrics.EffectivePriority != effective || registered.metrics.DeferredToTail != deferred {
			registered.metrics.EffectivePriority = effective
			registered.metrics.DeferredToTail = deferred
			changedStates = append(changedStates, registered.metrics)
		}
	}
	dispatcher.mu.Unlock()
	pendingStates = append(pendingStates, changedStates...)

	var dispatchErrors []error
	for _, registered := range workers {
		if err := ctx.Err(); err != nil {
			return true, errors.Join(append(dispatchErrors, err)...)
		}
		started := time.Now()
		worked, runErr := registered.worker.RunUnit(ctx)
		duration := time.Since(started)
		if state, changed := dispatcher.recordRun(registered.id, duration, worked, runErr); changed {
			pendingStates = append(pendingStates, state)
		}
		if runErr != nil {
			dispatchErrors = append(dispatchErrors, fmt.Errorf("run Background worker %q: %w", registered.id, runErr))
			continue
		}
		if worked {
			return false, errors.Join(dispatchErrors...)
		}
	}
	return true, errors.Join(dispatchErrors...)
}

// MetricsMutation: background-worker-state-changed
func (dispatcher *BackgroundDispatcher) recordRun(id BackgroundWorkerID, duration time.Duration, worked bool, err error) (BackgroundWorkerMetrics, bool) {
	dispatcher.mu.Lock()
	defer dispatcher.mu.Unlock()
	registered := dispatcher.ids[id]
	if registered == nil {
		return BackgroundWorkerMetrics{}, false
	}
	metric := &registered.metrics
	metric.RunCount++
	metric.LastDuration = duration
	metric.TotalDuration += duration
	metric.LastRunAt = time.Now()
	if err != nil {
		metric.FailureCount++
		metric.ConsecutiveFailures++
		metric.DeferredToTail = true
		metric.LastError = err.Error()
	} else {
		metric.ConsecutiveFailures = 0
		metric.DeferredToTail = false
		metric.LastError = ""
		if worked {
			metric.CompletedUnits++
		} else {
			metric.NoWorkCount++
		}
	}
	return *metric, true
}

// SetMetricsPublisher attaches the shared reducer after it is initialized and seeds
// one state event per already registered worker.
func (dispatcher *BackgroundDispatcher) SetMetricsPublisher(publisher metrics.Publisher) {
	if dispatcher == nil {
		return
	}
	dispatcher.mu.Lock()
	dispatcher.metricsPublisher = publisher
	states := make([]BackgroundWorkerMetrics, 0, len(dispatcher.workers))
	for _, worker := range dispatcher.workers {
		states = append(states, worker.metrics)
	}
	dispatcher.mu.Unlock()
	for _, state := range states {
		dispatcher.publishWorkerMetrics(state)
	}
}

// MetricsMutation: background-worker-state-changed
func (dispatcher *BackgroundDispatcher) publishWorkerMetrics(state BackgroundWorkerMetrics) {
	if dispatcher == nil {
		return
	}
	dispatcher.mu.RLock()
	publisher := dispatcher.metricsPublisher
	dispatcher.mu.RUnlock()
	if publisher == nil {
		return
	}
	event := metrics.BackgroundWorkerStateChanged{
		ID: string(state.ID), BasePriority: state.BasePriority, EffectivePriority: state.EffectivePriority,
		DeferredToTail: state.DeferredToTail, RunCount: state.RunCount, CompletedUnits: state.CompletedUnits,
		NoWorkCount: state.NoWorkCount, FailureCount: state.FailureCount, ConsecutiveFailures: state.ConsecutiveFailures,
		TotalDuration: state.TotalDuration, LastDuration: state.LastDuration, LastRunAt: state.LastRunAt,
		LastError: state.LastError, Present: true,
	}
	if err := publisher.Publish(context.Background(), event); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) {
		slog.Error("publish Background worker reference failed", "worker", state.ID, "error", err)
	}
}
