package management

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"time"
)

var (
	ErrSchedulerAlreadyStarted = errors.New("scheduler already started")
	ErrSchedulerNotStarted     = errors.New("scheduler has not started")
	ErrSchedulerStopping       = errors.New("scheduler is stopping")
)

// InitializationTask advances one safe initialization unit.
type InitializationTask interface {
	Next(context.Context) (done bool, err error)
}

// InitializationTaskFunc adapts a function to InitializationTask.
type InitializationTaskFunc func(context.Context) (done bool, err error)

func (run InitializationTaskFunc) Next(ctx context.Context) (bool, error) {
	return run(ctx)
}

// BackgroundTask advances one reconstructible unit. Progress is memory-only;
// after restart the task must rescan current state and safely reconsider work.
type BackgroundTask interface {
	Next(context.Context) (done bool, err error)
}

// BackgroundTaskFunc adapts a function to BackgroundTask.
type BackgroundTaskFunc func(context.Context) (done bool, err error)

func (run BackgroundTaskFunc) Next(ctx context.Context) (bool, error) {
	return run(ctx)
}

// ForegroundOperation is one accepted foreground execution unit.
type ForegroundOperation func(context.Context) error

// ExclusiveTask advances one unit of an exclusive maintenance request.
type ExclusiveTask interface {
	Next(context.Context) (done bool, err error)
}

// ExclusiveTaskFunc adapts a function to ExclusiveTask.
type ExclusiveTaskFunc func(context.Context) (done bool, err error)

func (run ExclusiveTaskFunc) Next(ctx context.Context) (bool, error) {
	return run(ctx)
}

// ForegroundHandle represents an accepted foreground request.
type ForegroundHandle struct {
	done chan struct{}
	err  error
}

// Wait waits for the operation to complete. A wait-context timeout does not
// cancel the operation; cancellation is controlled by the submitted context.
func (handle *ForegroundHandle) Wait(ctx context.Context) error {
	if ctx == nil {
		return errors.New("wait context is required")
	}
	select {
	case <-handle.done:
		return handle.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ExclusiveHandle represents an accepted exclusive task.
type ExclusiveHandle struct {
	done chan struct{}
	err  error
}

// Wait waits for the exclusive task to complete.
func (handle *ExclusiveHandle) Wait(ctx context.Context) error {
	if ctx == nil {
		return errors.New("wait context is required")
	}
	select {
	case <-handle.done:
		return handle.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type foregroundRequest struct {
	id                       string
	ctx                      context.Context
	run                      ForegroundOperation
	handle                   *ForegroundHandle
	bookkeeping              bool
	cacheRead                bool
	foregroundGateRegistered bool
	accepted                 chan error
}

type exclusiveRequest struct {
	request  ExclusiveRequest
	ctx      context.Context
	task     ExclusiveTask
	handle   *ExclusiveHandle
	accepted chan error
}

type foregroundCompleted struct {
	id      string
	handle  *ForegroundHandle
	err     error
	release func()
}

type initializationCompleted struct {
	done    bool
	err     error
	release func()
}

type backgroundCompleted struct {
	done    bool
	err     error
	release func()
}

type exclusiveCompleted struct {
	id      string
	done    bool
	err     error
	release func()
}

type stopScheduler struct {
	accepted chan error
}

type stopCompleted struct {
	release func()
}

// [ExecutionSchedulerState]
// Scheduler admits concurrent Foreground operations while ensuring that
// Background units yield between safe units whenever Foreground work is active or waiting.
type Scheduler struct {
	initialization          InitializationTask
	background              BackgroundTask
	stateHooks              StateHookRegistry
	cacheSafetyCheck        func(context.Context) (CacheSafetyObservation, error)
	execution               sync.Mutex
	commands                chan any
	backgroundPermitChanged chan struct{}
	done                    chan struct{}
	ready                   chan struct{}
	initializationDone      chan struct{}
	readyOnce               sync.Once
	initializationOnce      sync.Once

	phaseMu sync.RWMutex
	phase   LifecyclePhase

	mu                sync.Mutex
	started           bool
	stopRequested     bool
	foregroundPending int
	exclusivePending  int

	admissionMu              sync.Mutex
	admissionChanged         *sync.Cond
	foregroundWaiting        int
	foregroundActive         int
	backgroundActive         bool
	exclusiveAdmissionClosed bool
	admissionStopping        bool
	backgroundError          error
	initializationError      error
}

func NewScheduler(background BackgroundTask) *Scheduler {
	return NewSchedulerWithInitialization(nil, background)
}

// NewSchedulerWithInitialization configures initialization and background
// tasks. Initialization runs in safe units before the scheduler enters Ready.
func NewSchedulerWithInitialization(initialization InitializationTask, background BackgroundTask) *Scheduler {
	return NewSchedulerWithLifecycleHooks(initialization, background, nil)
}

// NewSchedulerWithLifecycleHooks configures lifecycle transition side effects.
func NewSchedulerWithLifecycleHooks(initialization InitializationTask, background BackgroundTask, hooks StateHookRegistry) *Scheduler {
	scheduler := &Scheduler{
		initialization:          initialization,
		background:              background,
		stateHooks:              hooks,
		commands:                make(chan any, 128),
		backgroundPermitChanged: make(chan struct{}, 1),
		done:                    make(chan struct{}),
		ready:                   make(chan struct{}),
		initializationDone:      make(chan struct{}),
	}
	scheduler.admissionChanged = sync.NewCond(&scheduler.admissionMu)
	return scheduler
}

// SetCacheSafetyCheck configures periodic cache/host-memory observation before Start.
func (scheduler *Scheduler) SetCacheSafetyCheck(check func(context.Context) (CacheSafetyObservation, error)) {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	if !scheduler.started {
		scheduler.cacheSafetyCheck = check
	}
}

// Start starts the scheduler coordinator.
func (scheduler *Scheduler) Start() error {
	scheduler.mu.Lock()
	if scheduler.started {
		scheduler.mu.Unlock()
		return ErrSchedulerAlreadyStarted
	}
	scheduler.started = true
	scheduler.mu.Unlock()

	go scheduler.run()
	return nil
}

// WaitReady waits until initialization has completed successfully or failed.
func (scheduler *Scheduler) WaitReady(ctx context.Context) error {
	if ctx == nil {
		return errors.New("wait context is required")
	}
	select {
	case <-scheduler.ready:
		return nil
	case <-scheduler.initializationDone:
		select {
		case <-scheduler.ready:
			return nil
		default:
		}
		if err := scheduler.InitializationError(); err != nil {
			return err
		}
		return errors.New("initialization completed without entering Ready")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Phase returns the latest lifecycle phase published by the scheduler.
func (scheduler *Scheduler) Phase() LifecyclePhase {
	scheduler.phaseMu.RLock()
	defer scheduler.phaseMu.RUnlock()
	return scheduler.phase
}

// SubmitForeground queues a foreground operation. Accepted Foreground
// operations may execute concurrently and take priority over Background units.
func (scheduler *Scheduler) SubmitForeground(
	ctx context.Context,
	id string,
	run ForegroundOperation,
) (*ForegroundHandle, error) {
	return scheduler.submitForeground(ctx, id, run, false, false)
}

// [ExecutionAdmission]
func (scheduler *Scheduler) submitForeground(
	ctx context.Context,
	id string,
	run ForegroundOperation,
	bookkeeping bool,
	cacheRead bool,
) (*ForegroundHandle, error) {
	if ctx == nil {
		return nil, errors.New("operation context is required")
	}
	if id == "" {
		return nil, errors.New("foreground operation ID is required")
	}
	if run == nil {
		return nil, errors.New("foreground operation is required")
	}
	scheduler.mu.Lock()
	if !scheduler.started {
		scheduler.mu.Unlock()
		return nil, ErrSchedulerNotStarted
	}
	if scheduler.stopRequested {
		scheduler.mu.Unlock()
		return nil, ErrSchedulerStopping
	}
	gateRegistered := scheduler.registerForegroundWaiter(bookkeeping)
	if !gateRegistered && !bookkeeping {
		scheduler.mu.Unlock()
		return nil, fmt.Errorf("foreground admission is closed: %w", syscall.EBUSY)
	}
	scheduler.foregroundPending++
	scheduler.mu.Unlock()

	handle := &ForegroundHandle{done: make(chan struct{})}
	request := &foregroundRequest{
		id:                       id,
		ctx:                      ctx,
		run:                      run,
		handle:                   handle,
		bookkeeping:              bookkeeping,
		cacheRead:                cacheRead,
		foregroundGateRegistered: gateRegistered,
		accepted:                 make(chan error, 1),
	}
	if err := scheduler.enqueueForegroundRequest(request); err != nil {
		return nil, err
	}
	select {
	case err := <-request.accepted:
		if err != nil {
			return nil, err
		}
		return handle, nil
	case <-scheduler.done:
		return nil, ErrSchedulerStopping
	}
}

// SubmitExclusive queues a maintenance task. It closes normal admission,
// waits for the current safe unit and accepted foreground work to finish, and
// then executes each exclusive unit with the same shared execution lock.
// [ExclusiveAdmission]
func (scheduler *Scheduler) SubmitExclusive(
	ctx context.Context,
	id string,
	task ExclusiveTask,
) (*ExclusiveHandle, error) {
	if ctx == nil {
		return nil, errors.New("operation context is required")
	}
	if id == "" {
		return nil, errors.New("exclusive request ID is required")
	}
	if task == nil {
		return nil, errors.New("exclusive task is required")
	}
	scheduler.mu.Lock()
	if !scheduler.started {
		scheduler.mu.Unlock()
		return nil, ErrSchedulerNotStarted
	}
	if scheduler.stopRequested {
		scheduler.mu.Unlock()
		return nil, ErrSchedulerStopping
	}
	scheduler.closeForegroundAdmission(false)
	scheduler.exclusivePending++
	scheduler.mu.Unlock()

	handle := &ExclusiveHandle{done: make(chan struct{})}
	request := &exclusiveRequest{
		request:  ExclusiveRequest{ID: id, Kind: ExclusiveMaintenance},
		ctx:      ctx,
		task:     task,
		handle:   handle,
		accepted: make(chan error, 1),
	}
	select {
	case scheduler.commands <- request:
	case <-scheduler.done:
		scheduler.mu.Lock()
		scheduler.exclusivePending--
		scheduler.mu.Unlock()
		return nil, ErrSchedulerStopping
	}
	select {
	case err := <-request.accepted:
		if err != nil {
			return nil, err
		}
		return handle, nil
	case <-scheduler.done:
		return nil, ErrSchedulerStopping
	}
}

// [ExclusiveAdmission]
func (scheduler *Scheduler) Stop(ctx context.Context) error {
	if ctx == nil {
		return errors.New("stop context is required")
	}
	scheduler.mu.Lock()
	if !scheduler.started {
		scheduler.mu.Unlock()
		return ErrSchedulerNotStarted
	}
	firstRequest := !scheduler.stopRequested
	scheduler.stopRequested = true
	scheduler.closeForegroundAdmission(true)
	scheduler.mu.Unlock()

	if firstRequest {
		request := stopScheduler{accepted: make(chan error, 1)}
		select {
		case scheduler.commands <- request:
		case <-scheduler.done:
		}
		select {
		case err := <-request.accepted:
			if err != nil && !errors.Is(err, ErrSchedulerStopping) {
				return err
			}
		case <-scheduler.done:
		}
	}

	select {
	case <-scheduler.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// BackgroundError returns the error that stopped Background processing.
func (scheduler *Scheduler) BackgroundError() error {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	return scheduler.backgroundError
}

// InitializationError returns the error that prevented the scheduler from
// entering Ready.
func (scheduler *Scheduler) InitializationError() error {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	return scheduler.initializationError
}

func (scheduler *Scheduler) setInitializationError(err error) {
	scheduler.mu.Lock()
	scheduler.initializationError = err
	scheduler.mu.Unlock()
}

func (scheduler *Scheduler) setBackgroundError(err error) {
	scheduler.mu.Lock()
	scheduler.backgroundError = err
	scheduler.mu.Unlock()
}

// [ExecutionSchedulerContract]
func (scheduler *Scheduler) run() {
	machine := LifecycleMachine{}
	state := LifecycleState{Phase: LifecycleInitializing, BackgroundQueuesEmpty: true}
	foregroundQueue := make([]*foregroundRequest, 0)
	activeForeground := make(map[string]*foregroundRequest)
	exclusiveTasks := make(map[string]*exclusiveRequest)
	backgroundMore := scheduler.background != nil
	initializationStarted := false
	initializationActive := false
	backgroundActive := false
	exclusiveActive := false
	stopping := false
	finished := false
	backgroundPoll := time.NewTicker(time.Second)
	defer backgroundPoll.Stop()
	publishPhase := func() {
		scheduler.phaseMu.Lock()
		scheduler.phase = state.Phase
		scheduler.phaseMu.Unlock()
	}
	completeInitialization := func() {
		if state.Phase == LifecycleReady {
			scheduler.readyOnce.Do(func() { close(scheduler.ready) })
		}
		scheduler.initializationOnce.Do(func() { close(scheduler.initializationDone) })
	}
	transitionExecutor := LifecycleTransitionExecutor{Hooks: scheduler.stateHooks}
	transition := func(input LifecycleInput) ([]LifecycleOutput, error) {
		next, outputs, err := transitionExecutor.Transition(context.Background(), machine, state, input)
		if err != nil && next.Phase != LifecycleFailed {
			return nil, err
		}
		state = next
		publishPhase()
		if err != nil {
			if state.Phase == LifecycleFailed {
				scheduler.setBackgroundError(err)
				if inputIsInitializationCompletion(input) {
					scheduler.setInitializationError(err)
				}
			}
			return outputs, err
		}
		return outputs, nil
	}
	publishPhase()
	finishForeground := func(request *ForegroundHandle, err error) {
		request.err = err
		close(request.done)
	}
	finishExclusive := func(request *exclusiveRequest, err error) {
		if request == nil {
			return
		}
		delete(exclusiveTasks, request.request.ID)
		if len(exclusiveTasks) == 0 && state.Phase == LifecycleReady && state.RunningExclusive == nil && !stopping {
			scheduler.mu.Lock()
			if scheduler.exclusivePending == 0 && !scheduler.stopRequested {
				// Completing the handle also promises that Foreground admission
				// has reopened; publish the gate before waking Wait callers.
				scheduler.openForegroundAdmission()
			}
			scheduler.mu.Unlock()
		}
		request.handle.err = err
		close(request.handle.done)
	}

	var dispatch func()
	dispatch = func() {
		if finished {
			return
		}

		if state.Phase == LifecycleInitializing {
			if initializationActive {
				return
			}
			if !initializationStarted {
				if _, err := transition(InitializationStarted{}); err != nil {
					_, _ = transition(InitializationFailed{Reason: err.Error()})
					return
				}
				initializationStarted = true
			}
			if scheduler.initialization == nil {
				_, err := transition(InitializationUnitCompleted{})
				if err != nil {
					scheduler.setInitializationError(err)
				}
				completeInitialization()
				dispatch()
				return
			}
			initializationActive = true
			go func() {
				done, err, release := runInitializationUnit(&scheduler.execution, scheduler.initialization)
				scheduler.commands <- initializationCompleted{done: done, err: err, release: release}
			}()
			return
		}

		if state.RunningExclusive != nil {
			if len(foregroundQueue) > 0 && !backgroundActive && !exclusiveActive && !scheduler.backgroundPermitActive() {
				queued := foregroundQueue
				foregroundQueue = nil
				for _, request := range queued {
					activeForeground[request.id] = request
					go func(request *foregroundRequest) {
						err := scheduler.runForegroundOperation(request.ctx, request.run)
						scheduler.commands <- foregroundCompleted{id: request.id, handle: request.handle, err: err}
					}(request)
				}
				return
			}
			if len(activeForeground) != 0 || scheduler.pendingForeground() > 0 || backgroundActive || exclusiveActive || scheduler.backgroundPermitActive() {
				return
			}
			running := *state.RunningExclusive
			if running.Kind == ExclusiveStop {
				exclusiveActive = true
				go func() {
					scheduler.execution.Lock()
					scheduler.commands <- stopCompleted{release: scheduler.execution.Unlock}
				}()
				return
			}
			request := exclusiveTasks[running.ID]
			if request == nil {
				_, err := transition(ExclusiveFailed{RequestID: running.ID, Reason: "exclusive task is missing"})
				if err != nil {
					finished = true
					close(scheduler.done)
					return
				}
				dispatch()
				return
			}
			exclusiveActive = true
			go func() {
				done, err, release := runExclusiveUnit(&scheduler.execution, request.ctx, request.task)
				scheduler.commands <- exclusiveCompleted{id: running.ID, done: done, err: err, release: release}
			}()
			return
		}

		if len(foregroundQueue) > 0 {
			queued := foregroundQueue
			foregroundQueue = nil
			for _, request := range queued {
				activeForeground[request.id] = request
				go func(request *foregroundRequest) {
					err := scheduler.runForegroundOperation(request.ctx, request.run)
					scheduler.commands <- foregroundCompleted{id: request.id, handle: request.handle, err: err}
				}(request)
			}
			return
		}

		canDrainBackground := state.Phase == LifecycleDraining && len(state.ExclusiveQueue) > 0 && !state.BackgroundQueuesEmpty
		if (!stopping || canDrainBackground) && backgroundMore && !backgroundActive && len(activeForeground) == 0 &&
			(state.Phase == LifecycleReady || state.Phase == LifecycleCacheLimited || canDrainBackground) && state.BackgroundUnit == "" &&
			scheduler.pendingForeground() == 0 && scheduler.pendingExclusive() == 0 && len(scheduler.commands) == 0 {
			if !scheduler.tryAcquireBackgroundPermit(state.Phase == LifecycleDraining) {
				return
			}
			if _, err := transition(BackgroundUnitRequested{TaskID: "background"}); err != nil {
				scheduler.releaseBackgroundPermit()
				scheduler.setBackgroundError(err)
				backgroundMore = false
				return
			}
			backgroundActive = true
			go func() {
				done, err, release := scheduler.runScheduledBackgroundUnit(scheduler.background)
				scheduler.commands <- backgroundCompleted{done: done, err: err, release: release}
			}()
			return
		}

		if stopping && state.RunningExclusive == nil && len(state.ActiveOperations) == 0 &&
			state.BackgroundUnit == "" && len(activeForeground) == 0 && !backgroundActive && !exclusiveActive &&
			scheduler.pendingForeground() == 0 && scheduler.pendingExclusive() == 0 && len(scheduler.commands) == 0 {
			finished = true
			close(scheduler.done)
		}
	}

	dispatch()
	for !finished {
		var command any
		select {
		case command = <-scheduler.commands:
		case <-scheduler.backgroundPermitChanged:
			if scheduler.background != nil {
				state.BackgroundQueuesEmpty = false
				backgroundMore = true
			}
		case <-backgroundPoll.C:
			scheduler.mu.Lock()
			stopRequested := scheduler.stopRequested
			scheduler.mu.Unlock()
			if check := scheduler.cacheSafetyCheck; check != nil && !stopping && !stopRequested && (state.Phase == LifecycleReady || state.Phase == LifecycleCacheLimited) {
				observation, err := check(context.Background())
				if err != nil {
					// An unavailable safety sample must not reopen cache growth.
					observation.LimitReached = true
				}
				_, _ = transition(CacheSafetyObserved{LimitReached: observation.LimitReached, LimitsRecovered: observation.LimitsRecovered})
			}
			if scheduler.background != nil && (state.Phase == LifecycleReady || state.Phase == LifecycleCacheLimited || (state.Phase == LifecycleDraining && !state.BackgroundQueuesEmpty)) && !backgroundMore {
				backgroundMore = true
			}
		}
		if command == nil {
			dispatch()
			continue
		}
		switch event := command.(type) {
		case *foregroundRequest:
			if stopping {
				scheduler.decrementForegroundPending()
				if event.foregroundGateRegistered {
					scheduler.cancelForegroundWaiter()
				}
				event.accepted <- ErrSchedulerStopping
				continue
			}
			if event.bookkeeping && !event.foregroundGateRegistered {
				event.foregroundGateRegistered = scheduler.registerForegroundWaiter(true)
			}
			outputs, err := transition(NormalOperationRequested{
				ID: event.id, Bookkeeping: event.bookkeeping, CacheRead: event.cacheRead,
				AcceptedBeforeClosure: event.foregroundGateRegistered && scheduler.foregroundAdmissionClosed() && !event.bookkeeping,
			})
			if err == nil {
				err = rejectedNormalOperation(outputs)
			}
			if err != nil {
				scheduler.decrementForegroundPending()
				if event.foregroundGateRegistered {
					scheduler.cancelForegroundWaiter()
				}
				event.accepted <- err
				continue
			}
			foregroundQueue = append(foregroundQueue, event)
			scheduler.decrementForegroundPending()
			event.accepted <- nil

		case *exclusiveRequest:
			if stopping {
				scheduler.mu.Lock()
				scheduler.exclusivePending--
				scheduler.mu.Unlock()
				event.accepted <- ErrSchedulerStopping
				continue
			}
			_, err := transition(ExclusiveRequested{
				Request: event.request, BackgroundQueuesEmpty: state.BackgroundQueuesEmpty && !backgroundMore,
			})
			if err == nil && state.Phase == LifecycleDraining && scheduler.background != nil {
				backgroundMore = true
			}
			if err != nil {
				scheduler.mu.Lock()
				scheduler.exclusivePending--
				if scheduler.exclusivePending == 0 && len(exclusiveTasks) == 0 && state.Phase == LifecycleReady && !scheduler.stopRequested {
					scheduler.openForegroundAdmission()
				}
				scheduler.mu.Unlock()
				event.accepted <- err
				continue
			}
			exclusiveTasks[event.request.ID] = event
			scheduler.mu.Lock()
			scheduler.exclusivePending--
			scheduler.mu.Unlock()
			event.accepted <- nil

		case initializationCompleted:
			initializationActive = false
			if event.err != nil {
				_, err := transition(InitializationFailed{Reason: event.err.Error()})
				if err != nil {
					event.err = errors.Join(event.err, err)
				}
				scheduler.setInitializationError(event.err)
			} else {
				_, err := transition(InitializationUnitCompleted{More: !event.done})
				if err != nil {
					scheduler.setInitializationError(err)
				}
			}
			event.release()
			if state.Phase != LifecycleInitializing {
				completeInitialization()
			}

		case foregroundCompleted:
			delete(activeForeground, event.id)
			_, err := transition(NormalOperationCompleted{ID: event.id})
			if err != nil {
				event.err = errors.Join(event.err, err)
			}
			finishForeground(event.handle, event.err)
			if state.Phase == LifecycleReady || state.Phase == LifecycleCacheLimited || (state.Phase == LifecycleDraining && !state.BackgroundQueuesEmpty) {
				backgroundMore = true
			}

		case backgroundCompleted:
			backgroundActive = false
			queueEmpty := event.done && event.err == nil
			_, err := transition(BackgroundUnitCompleted{TaskID: "background", QueueEmpty: queueEmpty})
			if err != nil {
				event.err = errors.Join(event.err, err)
			}
			backgroundMore = !event.done
			if event.err != nil {
				scheduler.setBackgroundError(event.err)
			}
			event.release()

		case exclusiveCompleted:
			exclusiveActive = false
			request := exclusiveTasks[event.id]
			stopPending := scheduler.stopRequestedSnapshot()
			if stopPending {
				event.done = true
			}
			var completionErr error
			complete := false
			if event.err != nil {
				_, err := transition(ExclusiveFailed{RequestID: event.id, Reason: event.err.Error()})
				if err != nil {
					event.err = errors.Join(event.err, err)
				}
				completionErr = event.err
				complete = true
			} else {
				outputs, err := transition(ExclusiveUnitCompleted{RequestID: event.id, More: !event.done})
				if err != nil {
					completionErr = err
					complete = true
				} else if containsCompleteExclusive(outputs, event.id) {
					if stopping || stopPending {
						completionErr = ErrSchedulerStopping
					}
					complete = true
				}
			}
			event.release()
			if complete {
				finishExclusive(request, completionErr)
			}

		case stopScheduler:
			if stopping {
				event.accepted <- nil
				continue
			}
			stopping = true
			runningID := ""
			if state.RunningExclusive != nil {
				runningID = state.RunningExclusive.ID
			}
			for id, request := range exclusiveTasks {
				if id != runningID {
					finishExclusive(request, ErrSchedulerStopping)
				}
			}
			_, err := transition(ExclusiveRequested{
				Request:               ExclusiveRequest{ID: "scheduler-stop", Kind: ExclusiveStop},
				BackgroundQueuesEmpty: state.BackgroundQueuesEmpty && !backgroundMore,
			})
			if err == nil && state.Phase == LifecycleDraining && scheduler.background != nil {
				backgroundMore = true
			}
			event.accepted <- err

		case stopCompleted:
			exclusiveActive = false
			_, err := transition(ExclusiveUnitCompleted{RequestID: "scheduler-stop"})
			if err != nil {
				scheduler.setBackgroundError(fmt.Errorf("stop lifecycle transition: %w", err))
			}
			event.release()
			finished = true
			close(scheduler.done)
		}
		dispatch()
	}
}

func (scheduler *Scheduler) pendingForeground() int {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	return scheduler.foregroundPending
}

func (scheduler *Scheduler) pendingExclusive() int {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	return scheduler.exclusivePending
}

func (scheduler *Scheduler) stopRequestedSnapshot() bool {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	return scheduler.stopRequested
}

func (scheduler *Scheduler) decrementForegroundPending() {
	scheduler.mu.Lock()
	scheduler.foregroundPending--
	scheduler.mu.Unlock()
}

func rejectedNormalOperation(outputs []LifecycleOutput) error {
	for _, output := range outputs {
		if rejected, ok := output.(RejectNormalOperation); ok {
			return rejected.Errno
		}
	}
	return nil
}

func containsCompleteExclusive(outputs []LifecycleOutput, id string) bool {
	for _, output := range outputs {
		if completed, ok := output.(CompleteExclusive); ok && completed.RequestID == id {
			return true
		}
	}
	return false
}

// enqueueForegroundRequest publishes a request after its admission registration.
// Keeping this boundary separate makes the registration-to-queue ordering explicit.
func (scheduler *Scheduler) enqueueForegroundRequest(request *foregroundRequest) error {
	select {
	case scheduler.commands <- request:
		return nil
	case <-scheduler.done:
		scheduler.mu.Lock()
		scheduler.foregroundPending--
		scheduler.mu.Unlock()
		if request.foregroundGateRegistered {
			scheduler.cancelForegroundWaiter()
		}
		return ErrSchedulerStopping
	}
}

// [ExecutionAdmission]
func (scheduler *Scheduler) registerForegroundWaiter(bookkeeping bool) bool {
	scheduler.admissionMu.Lock()
	defer scheduler.admissionMu.Unlock()
	if scheduler.admissionStopping || (scheduler.exclusiveAdmissionClosed && !bookkeeping) {
		return false
	}
	scheduler.foregroundWaiting++
	scheduler.admissionChanged.Broadcast()
	return true
}

// [ExclusiveAdmission]
func (scheduler *Scheduler) closeForegroundAdmission(stopping bool) {
	scheduler.admissionMu.Lock()
	scheduler.exclusiveAdmissionClosed = true
	scheduler.admissionStopping = scheduler.admissionStopping || stopping
	scheduler.admissionChanged.Broadcast()
	scheduler.admissionMu.Unlock()
}

// [ExclusiveAdmission]
func (scheduler *Scheduler) openForegroundAdmission() {
	scheduler.admissionMu.Lock()
	if !scheduler.admissionStopping {
		scheduler.exclusiveAdmissionClosed = false
	}
	scheduler.admissionChanged.Broadcast()
	scheduler.admissionMu.Unlock()
}

func (scheduler *Scheduler) foregroundAdmissionClosed() bool {
	scheduler.admissionMu.Lock()
	defer scheduler.admissionMu.Unlock()
	return scheduler.exclusiveAdmissionClosed
}

func (scheduler *Scheduler) backgroundPermitActive() bool {
	scheduler.admissionMu.Lock()
	defer scheduler.admissionMu.Unlock()
	return scheduler.backgroundActive
}

// [ExecutionAdmission]
func (scheduler *Scheduler) tryAcquireBackgroundPermit(allowDuringDrain bool) bool {
	scheduler.admissionMu.Lock()
	defer scheduler.admissionMu.Unlock()
	if ((scheduler.exclusiveAdmissionClosed || scheduler.admissionStopping) && !allowDuringDrain) || scheduler.backgroundActive ||
		scheduler.foregroundActive > 0 || scheduler.foregroundWaiting > 0 {
		return false
	}
	scheduler.backgroundActive = true
	return true
}

func (scheduler *Scheduler) runForegroundOperation(ctx context.Context, run ForegroundOperation) (err error) {
	scheduler.admissionMu.Lock()
	scheduler.foregroundWaiting--
	scheduler.foregroundActive++
	scheduler.admissionChanged.Broadcast()
	scheduler.admissionMu.Unlock()

	defer func() {
		scheduler.admissionMu.Lock()
		scheduler.foregroundActive--
		scheduler.admissionChanged.Broadcast()
		scheduler.admissionMu.Unlock()
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("foreground operation panicked: %v", recovered)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	return run(ctx)
}

func (scheduler *Scheduler) cancelForegroundWaiter() {
	scheduler.admissionMu.Lock()
	scheduler.foregroundWaiting--
	scheduler.admissionChanged.Broadcast()
	scheduler.admissionMu.Unlock()
}

// backgroundPermitBlocked is evaluated while admissionMu is held.
func (scheduler *Scheduler) backgroundPermitBlocked() bool {
	return scheduler.backgroundActive || scheduler.foregroundActive > 0 || scheduler.foregroundWaiting > 0 || scheduler.exclusiveAdmissionClosed
}

// [ExecutionAdmission]
func (scheduler *Scheduler) acquireBackgroundPermit(ctx context.Context) error {
	wakeOnCancel := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			scheduler.admissionMu.Lock()
			scheduler.admissionChanged.Broadcast()
			scheduler.admissionMu.Unlock()
		case <-wakeOnCancel:
		}
	}()

	scheduler.admissionMu.Lock()
	for scheduler.backgroundPermitBlocked() && ctx.Err() == nil && !scheduler.admissionStopping {
		scheduler.admissionChanged.Wait()
	}
	if scheduler.admissionStopping {
		scheduler.admissionMu.Unlock()
		close(wakeOnCancel)
		return ErrSchedulerStopping
	}
	if err := ctx.Err(); err != nil {
		scheduler.admissionMu.Unlock()
		close(wakeOnCancel)
		return err
	}
	scheduler.backgroundActive = true
	scheduler.admissionMu.Unlock()
	close(wakeOnCancel)
	return nil
}

func (scheduler *Scheduler) releaseBackgroundPermit() {
	scheduler.admissionMu.Lock()
	scheduler.backgroundActive = false
	scheduler.admissionChanged.Broadcast()
	scheduler.admissionMu.Unlock()
}

func (scheduler *Scheduler) notifyBackgroundWork() {
	if scheduler == nil || scheduler.background == nil {
		return
	}
	select {
	case scheduler.backgroundPermitChanged <- struct{}{}:
	default:
	}
}

func (scheduler *Scheduler) releaseBackgroundPermitAndNotify() {
	scheduler.releaseBackgroundPermit()
	select {
	case scheduler.backgroundPermitChanged <- struct{}{}:
	default:
	}
}

func (scheduler *Scheduler) runScheduledBackgroundUnit(task BackgroundTask) (done bool, err error, release func()) {
	done, err, release = runBackgroundUnit(&scheduler.execution, task)
	unlock := release
	return done, err, func() {
		unlock()
		scheduler.releaseBackgroundPermit()
	}
}

// RunBackground admits one externally owned Background safe unit. The owner
// retains its own worker loop and calls this method once per unit.
func (scheduler *Scheduler) runBackground(ctx context.Context, run func(context.Context) error) error {
	if ctx == nil {
		return errors.New("background context is required")
	}
	if run == nil {
		return errors.New("background operation is required")
	}
	if scheduler.Phase() != LifecycleReady {
		return nil
	}
	if err := scheduler.acquireBackgroundPermit(ctx); err != nil {
		return err
	}
	defer scheduler.releaseBackgroundPermitAndNotify()
	if scheduler.Phase() != LifecycleReady {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return run(ctx)
}

func runInitializationUnit(lock *sync.Mutex, task InitializationTask) (done bool, err error, release func()) {
	lock.Lock()
	release = lock.Unlock
	defer func() {
		if recovered := recover(); recovered != nil {
			done = true
			err = fmt.Errorf("initialization unit panicked: %v", recovered)
		}
	}()
	done, err = task.Next(context.Background())
	return done, err, release
}

func runBackgroundUnit(lock *sync.Mutex, task BackgroundTask) (done bool, err error, release func()) {
	lock.Lock()
	release = lock.Unlock
	defer func() {
		if recovered := recover(); recovered != nil {
			done = true
			err = fmt.Errorf("background unit panicked: %v", recovered)
		}
	}()
	done, err = task.Next(context.Background())
	return done, err, release
}

func runExclusiveUnit(lock *sync.Mutex, ctx context.Context, task ExclusiveTask) (done bool, err error, release func()) {
	lock.Lock()
	release = lock.Unlock
	defer func() {
		if recovered := recover(); recovered != nil {
			done = true
			err = fmt.Errorf("exclusive unit panicked: %v", recovered)
		}
	}()
	if err := ctx.Err(); err != nil {
		return true, err, release
	}
	done, err = task.Next(ctx)
	return done, err, release
}

func inputIsInitializationCompletion(input LifecycleInput) bool {
	switch input.(type) {
	case InitializationUnitCompleted, InitializationFailed:
		return true
	default:
		return false
	}
}
