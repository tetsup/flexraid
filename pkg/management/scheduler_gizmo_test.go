//go:build gizmo

package management

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const managementPackagePath = "github.com/tetsup/flexraid/pkg/management"

// [ExecutionAdmission]
func TestSchedulerForegroundWaiterBlocksNextBackgroundUnitWithGizmo(t *testing.T) {
	backgroundStarted := make(chan struct{})
	releaseBackground := make(chan struct{})
	secondBackgroundStarted := make(chan struct{})
	foregroundStarted := make(chan struct{})
	releaseForeground := make(chan struct{})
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

	adapter := NewGizmoAdapterModule()
	scope := adapter.For(scheduler)
	waiterRegistered := make(chan struct{})
	var waiterOnce sync.Once
	scope.SetFunc(managementPackagePath, "registerForegroundWaiter", func(original func(bool) bool, bookkeeping bool) bool {
		registered := original(bookkeeping)
		if registered {
			waiterOnce.Do(func() { close(waiterRegistered) })
		}
		return registered
	})
	adapter.Activate(t)

	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, backgroundStarted, "first scheduled Background unit")

	type submission struct {
		handle *ForegroundHandle
		err    error
	}
	submitted := make(chan submission, 1)
	go func() {
		handle, err := scheduler.SubmitForeground(context.Background(), "foreground-after-background", func(context.Context) error {
			close(foregroundStarted)
			<-releaseForeground
			return nil
		})
		submitted <- submission{handle: handle, err: err}
	}()
	waitSignal(t, waiterRegistered, "atomic Foreground waiter registration")
	result := <-submitted
	if result.err != nil {
		t.Fatal(result.err)
	}

	close(releaseBackground)
	waitSignal(t, foregroundStarted, "Foreground operation after the Background safe boundary")
	scope.AssertCalledCount(t, managementPackagePath, "runScheduledBackgroundUnit", 1)
	select {
	case <-secondBackgroundStarted:
		t.Fatal("a second Background unit started while Foreground was active")
	default:
	}

	close(releaseForeground)
	if err := result.handle.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, secondBackgroundStarted, "next Background unit after Foreground completion")
	stopAndWaitScheduler(t, scheduler)
}

// [ExclusiveAdmission]
func TestSchedulerExclusiveDrainsExternalBackgroundAndBlocksNextUnitWithGizmo(t *testing.T) {
	scheduler := NewScheduler(nil)
	adapter := NewGizmoAdapterModule()
	scope := adapter.For(scheduler)

	backgroundStarted := make(chan struct{})
	releaseBackground := make(chan struct{})
	secondBackgroundWaiterEntered := make(chan struct{})
	secondBackgroundAcquired := make(chan struct{})
	exclusiveObservedBackground := make(chan struct{})
	exclusiveStarted := make(chan struct{})
	releaseExclusive := make(chan struct{})
	var observedOnce sync.Once
	var waiterOnce sync.Once

	scope.SetFunc(managementPackagePath, "backgroundPermitBlocked", func(original func() bool) bool {
		blocked := original()
		if blocked {
			waiterOnce.Do(func() { close(secondBackgroundWaiterEntered) })
		}
		return blocked
	})
	scope.SetFunc(managementPackagePath, "backgroundPermitActive", func(original func() bool) bool {
		active := original()
		if active {
			observedOnce.Do(func() { close(exclusiveObservedBackground) })
		}
		return active
	})
	adapter.Activate(t)

	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	firstBackgroundDone := make(chan error, 1)
	go func() {
		firstBackgroundDone <- scheduler.runBackground(context.Background(), func(context.Context) error {
			close(backgroundStarted)
			<-releaseBackground
			return nil
		})
	}()
	waitSignal(t, backgroundStarted, "first external Background unit")

	exclusive, err := scheduler.SubmitExclusive(context.Background(), "exclusive-after-background", ExclusiveTaskFunc(func(context.Context) (bool, error) {
		close(exclusiveStarted)
		<-releaseExclusive
		return true, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, exclusiveObservedBackground, "Exclusive observing the active external Background permit")

	secondBackgroundDone := make(chan error, 1)
	go func() {
		err := scheduler.acquireBackgroundPermit(context.Background())
		if err == nil {
			close(secondBackgroundAcquired)
			scheduler.releaseBackgroundPermit()
		}
		secondBackgroundDone <- err
	}()
	waitSignal(t, secondBackgroundWaiterEntered, "second Background permit blocked by Exclusive")

	close(releaseBackground)
	if err := <-firstBackgroundDone; err != nil {
		t.Fatal(err)
	}
	waitSignal(t, exclusiveStarted, "Exclusive after the external Background safe boundary")
	select {
	case <-secondBackgroundAcquired:
		t.Fatal("a new Background unit acquired a permit after Exclusive admission closed")
	default:
	}

	close(releaseExclusive)
	if err := exclusive.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, secondBackgroundAcquired, "Background permit after Exclusive returned to Ready")
	if err := <-secondBackgroundDone; err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExclusiveAdmission]
func TestSchedulerStopDrainsExternalBackgroundAndRejectsWaitingPermitWithGizmo(t *testing.T) {
	scheduler := NewScheduler(nil)
	adapter := NewGizmoAdapterModule()
	scope := adapter.For(scheduler)

	backgroundStarted := make(chan struct{})
	releaseBackground := make(chan struct{})
	backgroundWaiterBlocked := make(chan struct{})
	stopObservedBackground := make(chan struct{})
	secondPermitDone := make(chan error, 1)
	stopDone := make(chan error, 1)
	var waiterOnce sync.Once
	var stopOnce sync.Once

	scope.SetFunc(managementPackagePath, "backgroundPermitBlocked", func(original func() bool) bool {
		blocked := original()
		if blocked {
			waiterOnce.Do(func() { close(backgroundWaiterBlocked) })
		}
		return blocked
	})
	scope.SetFunc(managementPackagePath, "backgroundPermitActive", func(original func() bool) bool {
		active := original()
		if active {
			stopOnce.Do(func() { close(stopObservedBackground) })
		}
		return active
	})
	adapter.Activate(t)

	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	backgroundDone := make(chan error, 1)
	go func() {
		backgroundDone <- scheduler.runBackground(context.Background(), func(context.Context) error {
			close(backgroundStarted)
			<-releaseBackground
			return nil
		})
	}()
	waitSignal(t, backgroundStarted, "active external Background unit")

	go func() {
		err := scheduler.acquireBackgroundPermit(context.Background())
		if err == nil {
			scheduler.releaseBackgroundPermit()
		}
		secondPermitDone <- err
	}()
	waitSignal(t, backgroundWaiterBlocked, "waiting Background permit")

	stopContext, cancelStop := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelStop()
	go func() { stopDone <- scheduler.Stop(stopContext) }()
	waitSignal(t, stopObservedBackground, "Stop waiting for active Background unit")
	select {
	case err := <-secondPermitDone:
		if err != ErrSchedulerStopping {
			t.Fatalf("waiting Background permit error = %v, want ErrSchedulerStopping", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiting Background permit was not rejected by Stop")
	}
	select {
	case err := <-stopDone:
		t.Fatalf("Stop completed before the active Background safe unit: %v", err)
	default:
	}

	close(releaseBackground)
	if err := <-backgroundDone; err != nil {
		t.Fatal(err)
	}
	if err := <-stopDone; err != nil {
		t.Fatal(err)
	}
}

// [ExclusiveAdmission]
func TestSchedulerAcceptedForegroundDrainsWhenExclusiveEnqueuesFirstWithGizmo(t *testing.T) {
	scheduler := NewScheduler(nil)
	adapter := NewGizmoAdapterModule()
	scope := adapter.For(scheduler)

	foregroundEnqueueReached := make(chan struct{})
	releaseForegroundEnqueue := make(chan struct{})
	foregroundStarted := make(chan struct{})
	releaseForeground := make(chan struct{})
	exclusiveStarted := make(chan struct{})
	releaseExclusive := make(chan struct{})
	var enqueueOnce sync.Once

	scope.SetFunc(managementPackagePath, "enqueueForegroundRequest", func(original func(*foregroundRequest) error, request *foregroundRequest) error {
		enqueueOnce.Do(func() {
			close(foregroundEnqueueReached)
			<-releaseForegroundEnqueue
		})
		return original(request)
	})
	adapter.Activate(t)

	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyContext, cancelReady := context.WithTimeout(context.Background(), time.Second)
	defer cancelReady()
	if err := scheduler.WaitReady(readyContext); err != nil {
		t.Fatal(err)
	}

	type foregroundResult struct {
		handle *ForegroundHandle
		err    error
	}
	foregroundDone := make(chan foregroundResult, 1)
	go func() {
		handle, err := scheduler.SubmitForeground(context.Background(), "accepted-before-exclusive", func(context.Context) error {
			close(foregroundStarted)
			<-releaseForeground
			return nil
		})
		foregroundDone <- foregroundResult{handle: handle, err: err}
	}()
	waitSignal(t, foregroundEnqueueReached, "Foreground admission registered before queue publication")

	exclusiveDone := make(chan struct {
		handle *ExclusiveHandle
		err    error
	}, 1)
	go func() {
		handle, err := scheduler.SubmitExclusive(context.Background(), "exclusive-after-accepted-foreground", ExclusiveTaskFunc(func(context.Context) (bool, error) {
			close(exclusiveStarted)
			<-releaseExclusive
			return true, nil
		}))
		exclusiveDone <- struct {
			handle *ExclusiveHandle
			err    error
		}{handle: handle, err: err}
	}()
	var exclusive *ExclusiveHandle
	select {
	case result := <-exclusiveDone:
		if result.err != nil {
			t.Fatal(result.err)
		}
		exclusive = result.handle
	case <-time.After(time.Second):
		t.Fatal("Exclusive request was not accepted")
	}

	select {
	case <-exclusiveStarted:
		t.Fatal("Exclusive safe unit started while a previously accepted Foreground request was not yet queued")
	default:
	}
	close(releaseForegroundEnqueue)

	var foreground *ForegroundHandle
	select {
	case result := <-foregroundDone:
		if result.err != nil {
			t.Fatalf("previously accepted Foreground request was rejected after Exclusive enqueue: %v", result.err)
		}
		foreground = result.handle
	case <-time.After(time.Second):
		t.Fatal("previously accepted Foreground request was not admitted")
	}
	waitSignal(t, foregroundStarted, "previously accepted Foreground operation during Exclusive drain")
	select {
	case <-exclusiveStarted:
		t.Fatal("Exclusive safe unit overlapped the accepted Foreground operation")
	default:
	}

	close(releaseForeground)
	if err := foreground.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, exclusiveStarted, "Exclusive after accepted Foreground drained")
	close(releaseExclusive)
	if err := exclusive.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}

// [ExecutionAdmission]
func TestSchedulerBackgroundPermitWaitsForForegroundWithGizmo(t *testing.T) {
	scheduler := NewScheduler(nil)
	adapter := NewGizmoAdapterModule()
	scope := adapter.For(scheduler)
	backgroundWaiterEntered := make(chan struct{})
	var waiterOnce sync.Once
	scope.SetFunc(managementPackagePath, "backgroundPermitBlocked", func(original func() bool) bool {
		blocked := original()
		if blocked {
			waiterOnce.Do(func() { close(backgroundWaiterEntered) })
		}
		return blocked
	})
	adapter.Activate(t)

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
	foreground, err := scheduler.SubmitForeground(context.Background(), "foreground-before-background", func(context.Context) error {
		close(foregroundStarted)
		<-releaseForeground
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, foregroundStarted, "active Foreground operation")

	backgroundStarted := make(chan struct{})
	backgroundDone := make(chan error, 1)
	go func() {
		backgroundDone <- scheduler.runBackground(context.Background(), func(context.Context) error {
			close(backgroundStarted)
			return nil
		})
	}()
	waitSignal(t, backgroundWaiterEntered, "Background permit blocked by Foreground")
	select {
	case <-backgroundStarted:
		t.Fatal("Background started while Foreground was active")
	default:
	}

	close(releaseForeground)
	if err := foreground.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, backgroundStarted, "Background after Foreground completion")
	if err := <-backgroundDone; err != nil {
		t.Fatal(err)
	}
	stopAndWaitScheduler(t, scheduler)
}
