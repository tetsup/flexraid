package management

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
)

func TestBackgroundDispatcherSelectsPriorityPerSafeUnit(t *testing.T) {
	dispatcher := NewBackgroundDispatcher()
	var calls []string
	writebackUnits := 2
	cleanupUnits := 1
	if err := dispatcher.Register("cleanup", BackgroundPriorityCleanup, BackgroundWorkerFunc(func(context.Context) (bool, error) {
		calls = append(calls, "cleanup")
		if cleanupUnits == 0 {
			return false, nil
		}
		cleanupUnits--
		return true, nil
	})); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Register("writeback", BackgroundPriorityWriteback, BackgroundWorkerFunc(func(context.Context) (bool, error) {
		calls = append(calls, "writeback")
		if writebackUnits == 0 {
			return false, nil
		}
		writebackUnits--
		return true, nil
	})); err != nil {
		t.Fatal(err)
	}

	for unit := 0; unit < 3; unit++ {
		done, err := dispatcher.Next(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if done {
			t.Fatalf("dispatch %d unexpectedly reported no work", unit)
		}
	}
	if !reflect.DeepEqual(calls, []string{"writeback", "writeback", "writeback", "cleanup"}) {
		t.Fatalf("worker execution order = %v", calls)
	}
	done, err := dispatcher.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("dispatcher reported work after all worker queues were drained")
	}
}

func TestBackgroundDispatcherRejectsDuplicateWorker(t *testing.T) {
	dispatcher := NewBackgroundDispatcher()
	worker := BackgroundWorkerFunc(func(context.Context) (bool, error) { return false, nil })
	if err := dispatcher.Register("cleanup", BackgroundPriorityCleanup, worker); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Register("cleanup", BackgroundPriorityWriteback, worker); err == nil {
		t.Fatal("Register accepted a duplicate worker ID")
	}
}

func TestBackgroundDispatcherSerializesConcurrentNextCalls(t *testing.T) {
	dispatcher := NewBackgroundDispatcher()
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{})
	var calls atomic.Int32
	worker := BackgroundWorkerFunc(func(context.Context) (bool, error) {
		switch calls.Add(1) {
		case 1:
			close(firstStarted)
			<-releaseFirst
		case 2:
			close(secondStarted)
		}
		return true, nil
	})
	if err := dispatcher.Register("writeback", BackgroundPriorityWriteback, worker); err != nil {
		t.Fatal(err)
	}

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = dispatcher.Next(context.Background())
	}()
	<-firstStarted
	secondCalling := make(chan struct{})
	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		close(secondCalling)
		_, _ = dispatcher.Next(context.Background())
	}()
	<-secondCalling
	select {
	case <-secondStarted:
		t.Fatal("second Background unit started before the first completed")
	default:
	}
	close(releaseFirst)
	<-firstDone
	<-secondStarted
	<-secondDone
}

func TestBackgroundDispatcherEvaluatesPriorityForEverySafeUnit(t *testing.T) {
	dispatcher := NewBackgroundDispatcher()
	var calls []string
	if err := dispatcher.Register("writeback", BackgroundPriorityWriteback, BackgroundWorkerFunc(func(context.Context) (bool, error) {
		calls = append(calls, "writeback")
		return true, nil
	})); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Register("cleanup", BackgroundPriorityCleanup, BackgroundWorkerFunc(func(context.Context) (bool, error) {
		calls = append(calls, "cleanup")
		return true, nil
	})); err != nil {
		t.Fatal(err)
	}

	policyCalls := 0
	dispatcher.setPriorityPolicy(func(metrics []BackgroundWorkerMetrics) map[BackgroundWorkerID]int {
		policyCalls++
		if policyCalls == 1 {
			return map[BackgroundWorkerID]int{"cleanup": 1, "writeback": 2}
		}
		if len(metrics) != 2 {
			t.Fatalf("priority policy received %d worker metrics; want 2", len(metrics))
		}
		for _, metric := range metrics {
			if metric.ID == "cleanup" && metric.CompletedUnits != 1 {
				t.Fatalf("priority policy did not receive the latest metrics: %+v", metric)
			}
		}
		return map[BackgroundWorkerID]int{"writeback": 1, "cleanup": 2}
	})

	for range 2 {
		if done, err := dispatcher.Next(context.Background()); done || err != nil {
			t.Fatalf("Next() = (%t, %v); want one completed unit", done, err)
		}
	}
	if policyCalls != 2 {
		t.Fatalf("priority policy calls = %d; want 2", policyCalls)
	}
	if !reflect.DeepEqual(calls, []string{"cleanup", "writeback"}) {
		t.Fatalf("worker selection order = %v", calls)
	}
	metrics := dispatcher.snapshotWorkerState()
	if len(metrics) != 2 || metrics[0].CompletedUnits != 1 || metrics[1].CompletedUnits != 1 {
		t.Fatalf("worker metrics = %+v; want one completed unit per worker", metrics)
	}
}

func TestBackgroundDispatcherDefersFailedWorkerAndContinuesOtherWorkers(t *testing.T) {
	dispatcher := NewBackgroundDispatcher()
	var calls []string
	writebackCalls := 0
	cleanupUnits := 2
	if err := dispatcher.Register("writeback", BackgroundPriorityWriteback, BackgroundWorkerFunc(func(context.Context) (bool, error) {
		calls = append(calls, "writeback")
		writebackCalls++
		if writebackCalls == 1 {
			return false, errors.New("temporary writeback failure")
		}
		return true, nil
	})); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Register("cleanup", BackgroundPriorityCleanup, BackgroundWorkerFunc(func(context.Context) (bool, error) {
		calls = append(calls, "cleanup")
		if cleanupUnits == 0 {
			return false, nil
		}
		cleanupUnits--
		return true, nil
	})); err != nil {
		t.Fatal(err)
	}

	if done, err := dispatcher.Next(context.Background()); done || err == nil {
		t.Fatalf("first Next() = (%t, %v); want cleanup work and the writeback error", done, err)
	}
	for _, metric := range dispatcher.snapshotWorkerState() {
		if metric.ID == "writeback" && !metric.DeferredToTail {
			t.Fatalf("failed worker was not moved to the tail: %+v", metric)
		}
	}
	if done, err := dispatcher.Next(context.Background()); done || err != nil {
		t.Fatalf("second Next() = (%t, %v); want cleanup work while writeback is deferred", done, err)
	}
	if done, err := dispatcher.Next(context.Background()); done || err != nil {
		t.Fatalf("third Next() = (%t, %v); want writeback retry after cleanup drains", done, err)
	}
	if !reflect.DeepEqual(calls, []string{"writeback", "cleanup", "cleanup", "cleanup", "writeback"}) {
		t.Fatalf("worker execution order = %v", calls)
	}
	metrics := dispatcher.snapshotWorkerState()
	for _, metric := range metrics {
		if metric.ID == "writeback" && (metric.FailureCount != 1 || metric.ConsecutiveFailures != 0 || metric.CompletedUnits != 1 || metric.DeferredToTail) {
			t.Fatalf("writeback metrics = %+v", metric)
		}
	}
}

func TestManagementCanRegisterBackgroundWorkerDuringInitializationAfterSchedulerStart(t *testing.T) {
	initializationStarted := make(chan struct{})
	finishInitialization := make(chan struct{})
	workerStarted := make(chan struct{})
	layer := &Management{backgroundDispatcher: NewBackgroundDispatcher()}
	layer.scheduler = NewSchedulerWithInitialization(
		InitializationTaskFunc(func(context.Context) (bool, error) {
			close(initializationStarted)
			<-finishInitialization
			return true, nil
		}),
		BackgroundTaskFunc(layer.nextBackgroundUnit),
	)
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	defer stopAndWaitScheduler(t, layer.scheduler)
	<-initializationStarted
	if err := layer.RegisterBackgroundWorker("registered-during-initialization", 1, BackgroundWorkerFunc(func(context.Context) (bool, error) {
		close(workerStarted)
		return true, nil
	})); err != nil {
		t.Fatalf("RegisterBackgroundWorker during initialization: %v", err)
	}
	close(finishInitialization)
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := layer.WaitReady(readyContext); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	waitSignal(t, workerStarted, "worker registered during initialization")
}

type dispatcherLockCheckingPublisher struct {
	dispatcher *BackgroundDispatcher
	failed     atomic.Bool
}

func (publisher *dispatcherLockCheckingPublisher) Publish(_ context.Context, _ metrics.Event) error {
	if !publisher.dispatcher.mu.TryLock() {
		publisher.failed.Store(true)
	} else {
		publisher.dispatcher.mu.Unlock()
	}
	if !publisher.dispatcher.runMu.TryLock() {
		publisher.failed.Store(true)
	} else {
		publisher.dispatcher.runMu.Unlock()
	}
	return nil
}

func TestBackgroundWorkerReferencePublishesAfterDispatcherLocksRelease(t *testing.T) {
	dispatcher := NewBackgroundDispatcher()
	publisher := &dispatcherLockCheckingPublisher{dispatcher: dispatcher}
	dispatcher.SetMetricsPublisher(publisher)
	if err := dispatcher.Register("cleanup", BackgroundPriorityCleanup, BackgroundWorkerFunc(func(context.Context) (bool, error) { return true, nil })); err != nil {
		t.Fatal(err)
	}
	if _, err := dispatcher.Next(context.Background()); err != nil {
		t.Fatal(err)
	}
	if publisher.failed.Load() {
		t.Fatal("BackgroundWorker reference event was published while dispatcher state or run lock was held")
	}
}
