package management

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func waitSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func waitForStopRequest(t *testing.T, scheduler *Scheduler) {
	t.Helper()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		scheduler.mu.Lock()
		requested := scheduler.stopRequested
		scheduler.mu.Unlock()
		if requested {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("Stop did not close admission")
		case <-ticker.C:
		}
	}
}

func stopAndWaitScheduler(t *testing.T, scheduler *Scheduler) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := scheduler.Stop(ctx); err != nil {
		t.Fatalf("scheduler did not stop: %v", err)
	}
}

func TestSchedulerRunsInitializationUnitsBeforeReady(t *testing.T) {
	initializationStarted := make(chan struct{})
	releaseInitialization := make(chan struct{})
	var units atomic.Int32
	scheduler := NewSchedulerWithInitialization(
		InitializationTaskFunc(func(context.Context) (bool, error) {
			switch units.Add(1) {
			case 1:
				close(initializationStarted)
				<-releaseInitialization
				return false, nil
			case 2:
				return true, nil
			default:
				return true, errors.New("initialization ran more than two units")
			}
		}),
		nil,
	)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, initializationStarted, "first initialization unit")
	if _, err := scheduler.SubmitForeground(context.Background(), "too-early", func(context.Context) error {
		return nil
	}); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("expected EBUSY during initialization, got %v", err)
	}

	close(releaseInitialization)
	readyCtx, readyCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer readyCancel()
	if err := scheduler.WaitReady(readyCtx); err != nil {
		t.Fatalf("scheduler did not reach Ready: %v", err)
	}
	if scheduler.Phase() != LifecycleReady {
		t.Fatalf("phase = %v, want Ready", scheduler.Phase())
	}
	deadline := time.After(2 * time.Second)
	for {
		handle, err := scheduler.SubmitForeground(context.Background(), "after-init", func(context.Context) error {
			return nil
		})
		if err == nil {
			if err := handle.Wait(context.Background()); err != nil {
				t.Fatal(err)
			}
			break
		}
		if !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("unexpected admission error after initialization: %v", err)
		}
		select {
		case <-deadline:
			t.Fatal("initialization did not complete")
		case <-time.After(time.Millisecond):
		}
	}
	if got := units.Load(); got != 2 {
		t.Fatalf("expected two initialization units, got %d", got)
	}
	stopAndWaitScheduler(t, scheduler)
}

func TestSchedulerInitializationFailureEntersFailedAndAllowsStop(t *testing.T) {
	expected := errors.New("initialization failure")
	scheduler := NewSchedulerWithInitialization(
		InitializationTaskFunc(func(context.Context) (bool, error) {
			return true, expected
		}),
		nil,
	)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}

	deadline := time.After(2 * time.Second)
	for scheduler.InitializationError() == nil {
		select {
		case <-deadline:
			t.Fatal("initialization failure was not recorded")
		case <-time.After(time.Millisecond):
		}
	}
	if !errors.Is(scheduler.InitializationError(), expected) {
		t.Fatalf("unexpected initialization error: %v", scheduler.InitializationError())
	}
	readyCtx, readyCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer readyCancel()
	if err := scheduler.WaitReady(readyCtx); !errors.Is(err, expected) {
		t.Fatalf("WaitReady error = %v, want initialization error", err)
	}
	if scheduler.Phase() != LifecycleFailed {
		t.Fatalf("phase = %v, want Failed", scheduler.Phase())
	}
	if _, err := scheduler.SubmitForeground(context.Background(), "after-init-failure", func(context.Context) error {
		return nil
	}); !errors.Is(err, syscall.EIO) {
		t.Fatalf("expected EIO after initialization failure, got %v", err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExecutionSchedulerState]
// [ExecutionAdmission]
func TestSchedulerForegroundStartsDuringBackgroundSafeUnit(t *testing.T) {
	backgroundStarted := make(chan struct{})
	releaseBackground := make(chan struct{})
	foregroundStarted := make(chan struct{})
	releaseForeground := make(chan struct{})
	secondBackgroundStarted := make(chan struct{})
	var units atomic.Int32

	task := BackgroundTaskFunc(func(context.Context) (bool, error) {
		switch units.Add(1) {
		case 1:
			close(backgroundStarted)
			<-releaseBackground
			return false, nil
		case 2:
			close(secondBackgroundStarted)
			return true, nil
		default:
			return true, nil
		}
	})
	scheduler := NewScheduler(task)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, backgroundStarted, "first background unit")

	handle, err := scheduler.SubmitForeground(context.Background(), "read-1", func(context.Context) error {
		close(foregroundStarted)
		<-releaseForeground
		return nil
	})
	if err != nil {
		t.Fatalf("foreground request was not admitted during background work: %v", err)
	}
	waitSignal(t, foregroundStarted, "foreground operation during Background unit")
	select {
	case <-secondBackgroundStarted:
		t.Fatal("background started another unit while the first unit was still running")
	default:
	}

	close(releaseBackground)
	select {
	case <-secondBackgroundStarted:
		t.Fatal("background started another unit while foreground work was active")
	default:
	}

	close(releaseForeground)
	if err := handle.Wait(context.Background()); err != nil {
		t.Fatalf("foreground operation failed: %v", err)
	}
	waitSignal(t, secondBackgroundStarted, "second background unit")
	stopAndWaitScheduler(t, scheduler)
}

// [ExecutionSchedulerState]
// [ExecutionAdmission]
func TestSchedulerAllowsConcurrentForegroundOperations(t *testing.T) {
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{})
	first, err := scheduler.SubmitForeground(context.Background(), "first", func(context.Context) error {
		close(firstStarted)
		<-releaseFirst
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, firstStarted, "first foreground operation")

	second, err := scheduler.SubmitForeground(context.Background(), "second", func(context.Context) error {
		close(secondStarted)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, secondStarted, "concurrent second foreground operation")

	close(releaseFirst)
	if err := first.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, secondStarted, "second foreground operation")
	if err := second.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExclusiveAdmission]
func TestSchedulerExclusiveDrainsForegroundAndBlocksNewRequests(t *testing.T) {
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}

	foregroundStarted := make(chan struct{})
	releaseForeground := make(chan struct{})
	foreground, err := scheduler.SubmitForeground(context.Background(), "foreground", func(context.Context) error {
		close(foregroundStarted)
		<-releaseForeground
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, foregroundStarted, "foreground operation")

	var units atomic.Int32
	exclusiveStarted := make(chan struct{})
	exclusive, err := scheduler.SubmitExclusive(context.Background(), "maintenance", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		if units.Add(1) == 1 {
			close(exclusiveStarted)
			return true, nil
		}
		return true, nil
	}))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := scheduler.SubmitForeground(context.Background(), "during-maintenance", func(context.Context) error { return nil }); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("expected EBUSY while draining, got %v", err)
	}
	select {
	case <-exclusiveStarted:
		t.Fatal("exclusive task started before foreground drained")
	default:
	}
	close(releaseForeground)
	if err := foreground.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, exclusiveStarted, "exclusive task")
	if err := exclusive.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduler.SubmitForeground(context.Background(), "after-maintenance", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("foreground admission did not reopen: %v", err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExclusiveAdmission]

func TestSchedulerDrainsBackgroundQueuesBeforeMaintenance(t *testing.T) {
	var backgroundUnits atomic.Int32
	background := BackgroundTaskFunc(func(context.Context) (bool, error) {
		return backgroundUnits.Add(1) >= 3, nil
	})
	scheduler := NewScheduler(background)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}
	exclusiveStarted := make(chan struct{})
	exclusive, err := scheduler.SubmitExclusive(context.Background(), "maintenance-after-background-drain", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		if backgroundUnits.Load() != 3 {
			t.Errorf("Maintenance started after %d Background units; want 3", backgroundUnits.Load())
		}
		close(exclusiveStarted)
		return true, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, exclusiveStarted, "Maintenance after Background queues drained")
	if err := exclusive.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := backgroundUnits.Load(); got != 3 {
		t.Fatalf("Background units = %d; want 3 before Maintenance", got)
	}
	stopAndWaitScheduler(t, scheduler)
}

func TestSchedulerStopDrainsBackgroundQueues(t *testing.T) {
	var backgroundUnits atomic.Int32
	scheduler := NewScheduler(BackgroundTaskFunc(func(context.Context) (bool, error) {
		n := backgroundUnits.Add(1)
		return n >= 3, nil
	}))
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
	if got := backgroundUnits.Load(); got != 3 {
		t.Fatalf("Scheduler.Stop returned after %d Background units; want all 3 queued units drained", got)
	}
}

func TestSchedulerStopWaitsForBackgroundAndAcceptedForeground(t *testing.T) {
	backgroundStarted := make(chan struct{})
	releaseBackground := make(chan struct{})
	foregroundRan := make(chan struct{})
	task := BackgroundTaskFunc(func(context.Context) (bool, error) {
		close(backgroundStarted)
		<-releaseBackground
		return true, nil
	})
	scheduler := NewScheduler(task)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, backgroundStarted, "background unit")

	handle, err := scheduler.SubmitForeground(context.Background(), "accepted-before-stop", func(context.Context) error {
		close(foregroundRan)
		return nil
	})
	if err != nil {
		t.Fatalf("foreground request was not accepted: %v", err)
	}

	stopped := make(chan error, 1)
	go func() {
		stopped <- scheduler.Stop(context.Background())
	}()
	waitForStopRequest(t, scheduler)
	select {
	case err := <-stopped:
		t.Fatalf("Stop returned before the background safe boundary: %v", err)
	default:
	}

	close(releaseBackground)
	waitSignal(t, foregroundRan, "accepted foreground operation during shutdown")
	if err := handle.Wait(context.Background()); err != nil {
		t.Fatalf("accepted foreground operation failed: %v", err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return after accepted work completed")
	}
}

func TestSchedulerBackgroundFailureDoesNotBlockForeground(t *testing.T) {
	expected := errors.New("background failure")
	scheduler := NewScheduler(BackgroundTaskFunc(func(context.Context) (bool, error) {
		return true, expected
	}))
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}

	deadline := time.After(2 * time.Second)
	for scheduler.BackgroundError() == nil {
		select {
		case <-deadline:
			t.Fatal("background error was not recorded")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if !errors.Is(scheduler.BackgroundError(), expected) {
		t.Fatalf("unexpected background error: %v", scheduler.BackgroundError())
	}

	handle, err := scheduler.SubmitForeground(context.Background(), "after-background-error", func(context.Context) error {
		return nil
	})
	if err != nil {
		t.Fatalf("foreground request rejected after background failure: %v", err)
	}
	if err := handle.Wait(context.Background()); err != nil {
		t.Fatalf("foreground operation failed: %v", err)
	}
	stopAndWaitScheduler(t, scheduler)
}

func TestSchedulerRejectsRequestsBeforeStartAndAfterStop(t *testing.T) {
	scheduler := NewScheduler(nil)
	operation := func(context.Context) error { return nil }
	if _, err := scheduler.SubmitForeground(context.Background(), "before-start", operation); !errors.Is(err, ErrSchedulerNotStarted) {
		t.Fatalf("expected not-started error, got %v", err)
	}
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
	if _, err := scheduler.SubmitForeground(context.Background(), "after-stop", operation); !errors.Is(err, ErrSchedulerStopping) {
		t.Fatalf("expected stopping error, got %v", err)
	}
}

func TestSchedulerStopPreemptsAndCancelsQueuedExclusiveTasks(t *testing.T) {
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	first, err := scheduler.SubmitExclusive(context.Background(), "running", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		close(firstStarted)
		<-releaseFirst
		return false, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, firstStarted, "running exclusive unit")

	var secondRan atomic.Bool
	second, err := scheduler.SubmitExclusive(context.Background(), "queued", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		secondRan.Store(true)
		return true, nil
	}))
	if err != nil {
		t.Fatal(err)
	}

	stopped := make(chan error, 1)
	go func() {
		stopped <- scheduler.Stop(context.Background())
	}()
	waitForStopRequest(t, scheduler)
	select {
	case err := <-stopped:
		t.Fatalf("Stop returned before the active safe unit completed: %v", err)
	default:
	}
	close(releaseFirst)
	if err := <-stopped; err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if err := first.Wait(context.Background()); !errors.Is(err, ErrSchedulerStopping) {
		t.Fatalf("running exclusive task should be interrupted by Stop, got %v", err)
	}
	if err := second.Wait(context.Background()); !errors.Is(err, ErrSchedulerStopping) {
		t.Fatalf("queued exclusive task should be cancelled by Stop, got %v", err)
	}
	if secondRan.Load() {
		t.Fatal("queued exclusive task ran after Stop was requested")
	}
}

func TestSchedulerExclusiveTasksRunInQueueOrder(t *testing.T) {
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	var order atomic.Int32
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	first, err := scheduler.SubmitExclusive(context.Background(), "first", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		if order.Add(1) == 1 {
			close(firstStarted)
			<-releaseFirst
		}
		return true, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, firstStarted, "first exclusive task")
	secondStarted := make(chan struct{})
	second, err := scheduler.SubmitExclusive(context.Background(), "second", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		close(secondStarted)
		return true, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	close(releaseFirst)
	if err := first.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, secondStarted, "second exclusive task")
	if err := second.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}

func TestTaskFunctionAdaptersInvokeTheirCallbacks(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name string
		task interface {
			Next(context.Context) (bool, error)
		}
	}{
		{name: "initialization", task: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil })},
		{name: "background", task: BackgroundTaskFunc(func(context.Context) (bool, error) { return true, nil })},
		{name: "exclusive", task: ExclusiveTaskFunc(func(context.Context) (bool, error) { return true, nil })},
	} {
		t.Run(test.name, func(t *testing.T) {
			done, err := test.task.Next(ctx)
			if err != nil || !done {
				t.Fatalf("Next() = %v, %v; want true, nil", done, err)
			}
		})
	}
}

func TestNewSchedulerWithLifecycleHooks(t *testing.T) {
	scheduler := NewSchedulerWithLifecycleHooks(
		InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
		nil,
		nil,
	)
	if scheduler == nil {
		t.Fatal("NewSchedulerWithLifecycleHooks returned nil")
	}
	if scheduler.Phase() != LifecycleInitializing {
		t.Fatalf("initial scheduler phase = %v", scheduler.Phase())
	}
}

func TestSchedulerStartsBackgroundImmediatelyWhenForegroundIsIdle(t *testing.T) {
	backgroundStarted := make(chan struct{}, 2)
	var units int
	scheduler := NewScheduler(BackgroundTaskFunc(func(context.Context) (bool, error) {
		units++
		backgroundStarted <- struct{}{}
		return units >= 2, nil
	}))
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	foreground, err := scheduler.SubmitForeground(context.Background(), "foreground-before-background", func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := foreground.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, backgroundStarted, "Background immediately after Foreground completion")
	select {
	case <-backgroundStarted:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("Background inserted an inter-unit delay while work remained")
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExecutionAdmission]
func TestSchedulerBackgroundPermitYieldsToForeground(t *testing.T) {
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	backgroundStarted := make(chan struct{})
	releaseBackground := make(chan struct{})
	backgroundDone := make(chan error, 1)
	go func() {
		backgroundDone <- scheduler.runBackground(context.Background(), func(context.Context) error {
			close(backgroundStarted)
			<-releaseBackground
			return nil
		})
	}()
	waitSignal(t, backgroundStarted, "external background unit")

	foregroundStarted := make(chan struct{})
	releaseForeground := make(chan struct{})
	foreground, err := scheduler.SubmitForeground(context.Background(), "foreground-after-background", func(context.Context) error {
		close(foregroundStarted)
		<-releaseForeground
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	scheduler.admissionMu.Lock()
	waiting, backgroundActive := scheduler.foregroundWaiting, scheduler.backgroundActive
	scheduler.admissionMu.Unlock()
	waitSignal(t, foregroundStarted, "foreground while external background unit is active")
	scheduler.admissionMu.Lock()
	active, waiting, backgroundActive := scheduler.foregroundActive, scheduler.foregroundWaiting, scheduler.backgroundActive
	scheduler.admissionMu.Unlock()
	if active != 1 || waiting != 0 || !backgroundActive {
		t.Fatalf("Foreground / Background admission state = active:%d waiting:%d background:%t; want active:1 waiting:0 background:true", active, waiting, backgroundActive)
	}

	close(releaseBackground)
	if err := <-backgroundDone; err != nil {
		t.Fatalf("background unit failed: %v", err)
	}
	close(releaseForeground)
	if err := foreground.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExclusiveAdmission]
func TestSchedulerClosesForegroundAdmissionBeforeExclusiveTransitionHooks(t *testing.T) {
	enteredHook := make(chan struct{})
	releaseHook := make(chan struct{})
	var hookOnce sync.Once
	scheduler := NewSchedulerWithLifecycleHooks(nil, nil, StateHookRegistry{
		LifecycleReady: {
			OnExit: func(context.Context) error {
				hookOnce.Do(func() {
					close(enteredHook)
					<-releaseHook
				})
				return nil
			},
		},
	})
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	exclusiveDone := make(chan error, 1)
	go func() {
		handle, err := scheduler.SubmitExclusive(context.Background(), "exclusive-hook", ExclusiveTaskFunc(func(context.Context) (bool, error) {
			return true, nil
		}))
		if err == nil {
			err = handle.Wait(context.Background())
		}
		exclusiveDone <- err
	}()
	waitSignal(t, enteredHook, "exclusive lifecycle hook")
	if _, err := scheduler.SubmitForeground(context.Background(), "during-hook", func(context.Context) error { return nil }); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("Foreground admission during exclusive hook = %v, want EBUSY", err)
	}
	close(releaseHook)
	if err := <-exclusiveDone; err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExclusiveAdmission]
func TestSchedulerCancelsBackgroundWaiterWithoutBlockingShutdown(t *testing.T) {
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	foregroundStarted := make(chan struct{})
	releaseForeground := make(chan struct{})
	foreground, err := scheduler.SubmitForeground(context.Background(), "foreground-for-cancel", func(context.Context) error {
		close(foregroundStarted)
		<-releaseForeground
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, foregroundStarted, "foreground operation")

	backgroundContext, cancelBackground := context.WithCancel(context.Background())
	backgroundDone := make(chan error, 1)
	go func() {
		backgroundDone <- scheduler.runBackground(backgroundContext, func(context.Context) error {
			t.Error("background operation ran after its waiting context was cancelled")
			return nil
		})
	}()
	cancelBackground()
	if err := <-backgroundDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled background admission error = %v, want context.Canceled", err)
	}
	close(releaseForeground)
	if err := foreground.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExecutionSchedulerState]
// [ExecutionAdmission]
func TestSchedulerMultipleForegroundWaitersDrainBeforeBackgroundResumes(t *testing.T) {
	backgroundStarted := make(chan struct{})
	releaseBackground := make(chan struct{})
	secondBackgroundStarted := make(chan struct{})
	var units atomic.Int32
	scheduler := NewScheduler(BackgroundTaskFunc(func(context.Context) (bool, error) {
		switch units.Add(1) {
		case 1:
			close(backgroundStarted)
			<-releaseBackground
			return false, nil
		case 2:
			close(secondBackgroundStarted)
			return true, nil
		default:
			return true, nil
		}
	}))
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, backgroundStarted, "first Background unit")

	const foregroundCount = 3
	foregroundStarted := make(chan struct{}, foregroundCount)
	releaseForeground := make(chan struct{})
	handles := make([]*ForegroundHandle, 0, foregroundCount)
	for index := 0; index < foregroundCount; index++ {
		handle, err := scheduler.SubmitForeground(context.Background(), fmt.Sprintf("foreground-%d", index), func(context.Context) error {
			foregroundStarted <- struct{}{}
			<-releaseForeground
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, handle)
	}

	close(releaseBackground)
	for index := 0; index < foregroundCount; index++ {
		waitSignal(t, foregroundStarted, "concurrent waiting Foreground operation")
	}
	select {
	case <-secondBackgroundStarted:
		t.Fatal("Background resumed before all accepted Foreground operations completed")
	default:
	}

	close(releaseForeground)
	for _, handle := range handles {
		if err := handle.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	waitSignal(t, secondBackgroundStarted, "Background after all Foreground operations")
	stopAndWaitScheduler(t, scheduler)
}

// [ExecutionSchedulerState]
// [ExecutionAdmission]
func TestSchedulerAllowsFourConcurrentForegroundOperations(t *testing.T) {
	const foregroundCount = 4
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{}, foregroundCount)
	release := make(chan struct{})
	handles := make([]*ForegroundHandle, 0, foregroundCount)
	for index := 0; index < foregroundCount; index++ {
		handle, err := scheduler.SubmitForeground(context.Background(), fmt.Sprintf("parallel-%d", index), func(context.Context) error {
			started <- struct{}{}
			<-release
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, handle)
	}
	for index := 0; index < foregroundCount; index++ {
		waitSignal(t, started, "concurrent Foreground operation")
	}
	close(release)
	for _, handle := range handles {
		if err := handle.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExclusiveAdmission]
func TestSchedulerRunsBookkeepingBetweenExclusiveUnits(t *testing.T) {
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	exclusiveFirstStarted := make(chan struct{})
	releaseExclusiveFirst := make(chan struct{})
	exclusiveSecondStarted := make(chan struct{})
	var exclusiveUnits atomic.Int32
	exclusive, err := scheduler.SubmitExclusive(context.Background(), "exclusive-with-bookkeeping", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		switch exclusiveUnits.Add(1) {
		case 1:
			close(exclusiveFirstStarted)
			<-releaseExclusiveFirst
			return false, nil
		case 2:
			close(exclusiveSecondStarted)
			return true, nil
		default:
			return true, nil
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, exclusiveFirstStarted, "first Exclusive safe unit")

	bookkeepingStarted := make(chan struct{})
	releaseBookkeeping := make(chan struct{})
	bookkeeping, err := scheduler.submitForeground(context.Background(), "release-handle", func(context.Context) error {
		close(bookkeepingStarted)
		<-releaseBookkeeping
		return nil
	}, true, false)
	if err != nil {
		t.Fatalf("Bookkeeping was rejected during Exclusive drain: %v", err)
	}

	close(releaseExclusiveFirst)
	waitSignal(t, bookkeepingStarted, "Bookkeeping between Exclusive units")
	select {
	case <-exclusiveSecondStarted:
		t.Fatal("the next Exclusive unit started before accepted Bookkeeping completed")
	default:
	}

	close(releaseBookkeeping)
	if err := bookkeeping.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, exclusiveSecondStarted, "second Exclusive unit after Bookkeeping")
	if err := exclusive.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExclusiveAdmission]
func TestSchedulerAcceptedForegroundDrainsWhenExclusiveEnqueuesFirst(t *testing.T) {
	state := LifecycleState{Phase: LifecycleDraining}
	_, outputs, err := (LifecycleMachine{}).Transition(state, NormalOperationRequested{
		ID: "accepted-before-exclusive", AcceptedBeforeClosure: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rejected := rejectedNormalOperation(outputs); rejected != nil {
		t.Fatalf("accepted Foreground request was rejected after Exclusive entered Draining: %v", rejected)
	}
	if _, outputs, err = (LifecycleMachine{}).Transition(LifecycleState{Phase: LifecycleDraining}, NormalOperationRequested{
		ID: "new-after-closure",
	}); err != nil {
		t.Fatal(err)
	}
	if rejected := rejectedNormalOperation(outputs); rejected == nil {
		t.Fatal("new Foreground request was accepted after Exclusive closed admission")
	}
	if _, outputs, err = (LifecycleMachine{}).Transition(LifecycleState{Phase: LifecycleFailed}, NormalOperationRequested{
		ID: "accepted-before-failure", AcceptedBeforeClosure: true,
	}); err != nil {
		t.Fatal(err)
	}
	if rejected := rejectedNormalOperation(outputs); rejected == nil || !errors.Is(rejected, syscall.EIO) {
		t.Fatalf("accepted-before-closure request in Failed phase = %v; want EIO rejection", rejected)
	}
}

// [ExecutionAdmission]
func TestBookkeepingForegroundIgnoresRequestCancellation(t *testing.T) {
	scheduler := NewScheduler(nil)
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}
	defer stopAndWaitScheduler(t, scheduler)

	type contextKey struct{}
	requestContext, cancelRequest := context.WithCancel(context.WithValue(context.Background(), contextKey{}, "retained"))
	cancelRequest()

	var operationContext context.Context
	layer := &Management{scheduler: scheduler}
	if err := layer.runForegroundMode(requestContext, func(ctx context.Context) error {
		operationContext = ctx
		return nil
	}, true); err != nil {
		t.Fatalf("bookkeeping operation returned error: %v", err)
	}
	if operationContext == nil {
		t.Fatal("bookkeeping operation did not run")
	}
	if err := operationContext.Err(); err != nil {
		t.Fatalf("bookkeeping operation context is cancelled: %v", err)
	}
	if got := operationContext.Value(contextKey{}); got != "retained" {
		t.Fatalf("bookkeeping context value = %v, want retained request value", got)
	}
}

// [ExecutionSchedulerContract]
func TestSchedulerDoesNotDelayBackgroundAfterForegroundCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	backgroundStarted := make(chan time.Time, 1)
	scheduler := NewScheduler(BackgroundTaskFunc(func(context.Context) (bool, error) {
		select {
		case backgroundStarted <- time.Now():
		default:
		}
		return true, nil
	}))
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	if err := scheduler.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}

	foregroundStarted := make(chan struct{})
	releaseForeground := make(chan struct{})
	handle, err := scheduler.submitForeground(ctx, "foreground-idle-window", func(context.Context) error {
		close(foregroundStarted)
		<-releaseForeground
		return nil
	}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, foregroundStarted, "Foreground operation start")
	close(releaseForeground)
	if err := handle.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	foregroundFinished := time.Now()

	select {
	case started := <-backgroundStarted:
		if elapsed := started.Sub(foregroundFinished); elapsed > 500*time.Millisecond {
			t.Fatalf("Background started after %s; want immediate dispatch", elapsed)
		}
	case <-ctx.Done():
		t.Fatal("Background did not start after Foreground completion")
	}
	if err := scheduler.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

// [ExecutionSchedulerContract]
func TestSchedulerRunsConsecutiveBackgroundUnitsWithoutInterUnitDelay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	started := make(chan time.Time, 3)
	var units atomic.Int32
	scheduler := NewScheduler(BackgroundTaskFunc(func(context.Context) (bool, error) {
		started <- time.Now()
		return units.Add(1) >= 3, nil
	}))
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	if err := scheduler.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	times := []time.Time{<-started, <-started, <-started}
	for index := 1; index < len(times); index++ {
		if elapsed := times[index].Sub(times[index-1]); elapsed > 500*time.Millisecond {
			t.Fatalf("Background unit %d started after %s; want immediate continuation", index+1, elapsed)
		}
	}
	if err := scheduler.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}
