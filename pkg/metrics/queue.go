package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"time"
)

var ErrEventQueueClosed = errors.New("metrics event queue is closed")

type queuedEvent struct {
	id    string
	event Event
}

// EventQueue accepts facts independently from the reducer lock and applies
// them serially in acceptance order. Its pending slice is unbounded so Publish
// never waits for aggregation or a bounded channel to become writable.
type EventQueue struct {
	inventory     *Inventory
	onError       func(error)
	mu            sync.Mutex
	cond          *sync.Cond
	pending       []queuedEvent
	nextID        uint64
	closed        bool
	running       bool
	active        bool
	done          chan struct{}
	lastError     error
	invalidEvents uint64
}

func NewEventQueue(inventory *Inventory, onError func(error)) (*EventQueue, error) {
	if inventory == nil {
		return nil, fmt.Errorf("metrics inventory is required")
	}
	if _, err := inventory.GetMetrics(); err != nil {
		return nil, err
	}
	queue := &EventQueue{inventory: inventory, onError: onError, done: make(chan struct{})}
	queue.cond = sync.NewCond(&queue.mu)
	return queue, nil
}

// Publish returns once the event is appended. Cancellation is honored only
// before acceptance; an accepted event is drained even if the caller cancels.
func (q *EventQueue) Publish(ctx context.Context, event Event) error {
	if event == nil {
		return fmt.Errorf("metrics event is required")
	}
	value := reflect.ValueOf(event)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return fmt.Errorf("metrics event is required")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrEventQueueClosed
	}
	q.nextID++
	q.pending = append(q.pending, queuedEvent{id: fmt.Sprintf("metrics-event-%d", q.nextID), event: event})
	q.cond.Signal()
	return nil
}

// Run consumes accepted events in order and drains the queue after Close.
func (q *EventQueue) Run(ctx context.Context) {
	q.mu.Lock()
	if q.running {
		q.mu.Unlock()
		return
	}
	q.running = true
	q.mu.Unlock()
	defer close(q.done)
	go func() {
		select {
		case <-ctx.Done():
			q.Close()
		case <-q.done:
		}
	}()
	for {
		q.mu.Lock()
		for len(q.pending) == 0 && !q.closed {
			q.cond.Wait()
		}
		if len(q.pending) == 0 && q.closed {
			q.mu.Unlock()
			return
		}
		next := q.pending[0]
		q.active = true
		q.pending[0] = queuedEvent{}
		q.pending = q.pending[1:]
		q.mu.Unlock()

		q.reduceAcceptedEvent(next)
		q.mu.Lock()
		q.active = false
		q.cond.Broadcast()
		q.mu.Unlock()
	}
}

// reduceAcceptedEvent is the single validation and application boundary for
// every event accepted by Publish. Invalid facts are isolated here so they
// cannot interrupt the FIFO or escape back to the producer.
func (q *EventQueue) reduceAcceptedEvent(next queuedEvent) {
	current, err := q.inventory.GetMetrics()
	if err != nil {
		q.reportReducerError(fmt.Errorf("read metrics state before event %s: %w", next.id, err))
		return
	}
	if validatable, ok := next.event.(ValidatableEvent); ok {
		if err := validatable.Validate(); err != nil {
			q.rejectInvalidEvent(next, err)
			return
		}
	}
	_, err = q.inventory.Apply(EventEnvelope{
		ID: next.id, BaseRevision: current.Revision,
		TargetRevision: current.Revision + 1, Event: next.event,
	})
	if err != nil {
		q.rejectInvalidEvent(next, err)
	}
}

// rejectInvalidEvent is the only path that records a rejected accepted event.
func (q *EventQueue) rejectInvalidEvent(next queuedEvent, cause error) {
	err := fmt.Errorf("invalid metrics event %s (%s): %w", next.id, next.event.Kind(), cause)
	q.mu.Lock()
	q.lastError = err
	q.invalidEvents++
	q.mu.Unlock()
	slog.Error("metrics reducer rejected invalid event", "event_id", next.id, "event_kind", next.event.Kind(), "error", err)
	if q.onError != nil {
		q.onError(err)
	}
}

// reportReducerError reports an internal reducer failure without classifying
// the accepted event as invalid.
func (q *EventQueue) reportReducerError(err error) {
	q.mu.Lock()
	q.lastError = err
	q.mu.Unlock()
	slog.Error("metrics reducer failed to read state", "error", err)
	if q.onError != nil {
		q.onError(err)
	}
}

func (q *EventQueue) Close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *EventQueue) Wait(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("metrics queue wait context is required")
	}
	select {
	case <-q.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *EventQueue) LastError() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.lastError
}

// InvalidEventCount returns the number of accepted events rejected by the reducer.
func (q *EventQueue) InvalidEventCount() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.invalidEvents
}

// WaitIdle waits until all accepted events have been reduced.
func (q *EventQueue) WaitIdle(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("metrics queue wait context is required")
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		q.mu.Lock()
		idle := len(q.pending) == 0 && !q.active
		err := q.lastError
		q.mu.Unlock()
		if idle {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// InitializeRuntimeState waits for accepted physical events to drain, then
// installs the runtime source snapshot while Publish and the reducer are paused.
func (q *EventQueue) InitializeRuntimeState(contributions []RuntimeContribution) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.active || len(q.pending) > 0 {
		if q.closed {
			return ErrEventQueueClosed
		}
		q.cond.Wait()
	}
	if q.closed {
		return ErrEventQueueClosed
	}
	return q.inventory.InitializeRuntimeState(contributions)
}

// GetOrchestrationSnapshot returns only the fields consumed by Orchestration.
func (q *EventQueue) GetOrchestrationSnapshot() (OrchestrationMetricsSnapshot, error) {
	return q.inventory.GetOrchestrationSnapshot()
}

// GetSnapshot returns the reducer's retained aggregate and copied diagnostics.
func (q *EventQueue) GetSnapshot() (MetricsSnapshot, error) {
	return q.inventory.GetSnapshot()
}

// GetRuntimeAggregate returns only the retained gauge aggregate in O(1),
// without copying operation/read-error diagnostics.
func (q *EventQueue) GetRuntimeAggregate() (RuntimeAggregate, error) {
	return q.inventory.GetRuntimeAggregate()
}

// GetDistributionAggregate returns the retained Distribution gauges without copying diagnostics.
func (q *EventQueue) GetDistributionAggregate() (DistributionAggregate, error) {
	return q.inventory.GetDistributionAggregate()
}

func (q *EventQueue) GetDomainOperations(domain DiagnosticDomain, driveID string) (map[string]DomainOperationMetrics, error) {
	return q.inventory.GetDomainOperations(domain, driveID)
}
func (q *EventQueue) GetDistributionMetrics() (DistributionDomainMetrics, error) {
	return q.inventory.GetDistributionMetrics()
}
func (q *EventQueue) GetDistributionOrphans() ([]DistributionOrphanMetrics, error) {
	return q.inventory.GetDistributionOrphans()
}
func (q *EventQueue) GetDistributionDetails() (DistributionDetails, error) {
	return q.inventory.GetDistributionDetails()
}
