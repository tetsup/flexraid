package orchestration

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

type recordingMetricsPublisher struct {
	mu     sync.Mutex
	events []metrics.Event
}

func (publisher *recordingMetricsPublisher) Publish(_ context.Context, event metrics.Event) error {
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	publisher.events = append(publisher.events, event)
	return nil
}

func (publisher *recordingMetricsPublisher) snapshot() []metrics.Event {
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	return append([]metrics.Event(nil), publisher.events...)
}

func TestOperationAndReadErrorSourcesPublishTypedMetricsEvents(t *testing.T) {
	publisher := &recordingMetricsPublisher{}
	objectID := shared.ObjectID{1}
	layer := &Orchestration{
		metrics:          newRuntimeMetricsSources(),
		metricsPublisher: publisher,
	}

	layer.recordOperation("Read", time.Now().Add(-2*time.Millisecond), errors.New("read failed"))
	layer.recordOperationWithMetadata("Write", time.Now().Add(-3*time.Millisecond), nil, shared.TraceMetadata{})
	layer.recordReadError(objectID, errors.New("read failed"))
	layer.recordReadError(objectID, context.Canceled)
	layer.recordReadError(objectID, context.DeadlineExceeded)

	events := publisher.snapshot()
	if len(events) != 3 {
		t.Fatalf("published %d events, want 3", len(events))
	}
	failedRead, ok := events[0].(metrics.OperationCompleted)
	if !ok || failedRead.Name != metrics.OperationRead || failedRead.Success || failedRead.ErrorType == "" {
		t.Fatalf("failed Read event = %#v", events[0])
	}
	successfulWrite, ok := events[1].(metrics.OperationCompleted)
	if !ok || successfulWrite.Name != metrics.OperationWrite || !successfulWrite.Success || successfulWrite.ErrorType != "" {
		t.Fatalf("successful Write event = %#v", events[1])
	}
	readError, ok := events[2].(metrics.ReadErrorObserved)
	if !ok || readError.ObjectID != objectID || readError.ErrorType == "" {
		t.Fatalf("Read error event = %#v", events[2])
	}
}

func TestRuntimeMutationPublishesTypedContributionEvent(t *testing.T) {
	publisher := &recordingMetricsPublisher{}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), metricsPublisher: publisher}
	layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(value *RuntimeMemoryMetrics) {
		value.DirectoryEntryCount++
	})
	events := publisher.snapshot()
	if len(events) != 1 {
		t.Fatalf("published %d events, want one", len(events))
	}
	event, ok := events[0].(metrics.DirectoryEntryContributionChanged)
	if !ok || event.Contribution.DirectoryEntryCount != 1 {
		t.Fatalf("runtime mutation event = %#v", events[0])
	}
	layer.metrics.mu.RLock()
	contribution := layer.metrics.contributions["namespace"]
	layer.metrics.mu.RUnlock()
	if contribution.DirectoryEntryCount != 1 {
		t.Fatalf("source contribution = %+v", contribution)
	}
}

func TestConcurrentRuntimeMutationsRemainOrderedInReducer(t *testing.T) {
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, func(err error) { t.Errorf("metrics reducer: %v", err) })
	if err != nil {
		t.Fatal(err)
	}
	if err := queue.InitializeRuntimeState(nil); err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	t.Cleanup(func() {
		queue.Close()
		if err := queue.Wait(context.Background()); err != nil {
			t.Error(err)
		}
	})
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), metricsPublisher: queue}
	const updates = 128
	var workers sync.WaitGroup
	workers.Add(updates)
	for i := 0; i < updates; i++ {
		go func() {
			defer workers.Done()
			layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(value *RuntimeMemoryMetrics) {
				value.DirectoryEntryCount++
			})
		}()
	}
	workers.Wait()
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	aggregate, err := queue.GetRuntimeAggregate()
	if err != nil {
		t.Fatal(err)
	}
	if aggregate.DirectoryEntryCount != updates {
		t.Fatalf("reduced DirectoryEntryCount = %d, want %d", aggregate.DirectoryEntryCount, updates)
	}
}

type sourceLockCheckingPublisher struct {
	layer  *Orchestration
	failed bool
}

func (publisher *sourceLockCheckingPublisher) Publish(_ context.Context, event metrics.Event) error {
	if !publisher.layer.metrics.mu.TryLock() {
		publisher.failed = true
		return nil
	}
	publisher.layer.metrics.mu.Unlock()
	return nil
}

// [MetricsPublishOutsideSourceLock]
func TestRuntimeContributionPublishesAfterSourceLockRelease(t *testing.T) {
	layer := &Orchestration{metrics: newRuntimeMetricsSources()}
	publisher := &sourceLockCheckingPublisher{layer: layer}
	if err := layer.SetMetricsPublisher(publisher); err != nil {
		t.Fatal(err)
	}
	layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(value *RuntimeMemoryMetrics) {
		value.DirectoryEntryCount++
	})
	if publisher.failed {
		t.Fatal("Orchestration published a Metrics event while its source lock was held")
	}
}

func TestObjectAndHeaderMembershipPublishIdentityFactsOnlyForTransitions(t *testing.T) {
	publisher := &recordingMetricsPublisher{}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), metricsPublisher: publisher}
	objectID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	headerID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}

	layer.putObject(objectID, nil)
	layer.putObject(objectID, nil) // replacement is not a membership transition.
	layer.deleteObject(objectID)
	layer.deleteObject(objectID) // absent deletion is a no-op.
	layer.putHeader(headerID, header{})
	layer.putHeader(headerID, header{}) // replacement is not a membership transition.
	layer.deleteHeader(headerID)
	layer.deleteHeader(headerID)

	events := publisher.snapshot()
	if len(events) != 4 {
		t.Fatalf("published %d events, want four identity transitions: %#v", len(events), events)
	}
	want := []struct {
		objectID shared.ObjectID
		present  bool
		header   bool
	}{
		{objectID, true, false}, {objectID, false, false}, {headerID, true, true}, {headerID, false, true},
	}
	for index, expected := range want {
		if expected.header {
			event, ok := events[index].(metrics.OrchestrationHeaderMembershipChanged)
			if !ok || event.ObjectID != expected.objectID || event.Present != expected.present {
				t.Fatalf("event[%d] = %#v", index, events[index])
			}
		} else {
			event, ok := events[index].(metrics.OrchestrationObjectMembershipChanged)
			if !ok || event.ObjectID != expected.objectID || event.Present != expected.present {
				t.Fatalf("event[%d] = %#v", index, events[index])
			}
		}
	}
}
