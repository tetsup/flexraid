package management

import (
	"fmt"
	"syscall"
)

// LifecyclePhase is the externally meaningful phase of the filesystem lifecycle.
type LifecyclePhase uint8

const (
	LifecycleInitializing LifecyclePhase = iota
	LifecycleReady
	LifecycleCacheLimited
	LifecycleDraining
	LifecycleMaintenance
	LifecycleFailed
)

// ExclusiveKind identifies a task that requires exclusive execution rights.
type ExclusiveKind uint8

const (
	ExclusiveMaintenance ExclusiveKind = iota
	ExclusiveStop
)

// ExclusiveRequest is a queued request for exclusive execution.
type ExclusiveRequest struct {
	ID   string
	Kind ExclusiveKind
}

// LifecycleState contains every fact needed to make deterministic lifecycle
// transition decisions. The scheduler must treat the returned state as the
// authoritative snapshot and must not mutate its slices or pointers.
type LifecycleState struct {
	Phase                 LifecyclePhase
	ActiveOperations      []string
	ExclusiveQueue        []ExclusiveRequest
	RunningExclusive      *ExclusiveRequest
	StopRequested         bool
	BackgroundUnit        string
	BackgroundQueuesEmpty bool
	InitializationStarted bool
}

// LifecycleMachine is a pure lifecycle state reducer.
type LifecycleMachine struct{}

type LifecycleInput interface {
	isLifecycleInput()
}

type LifecycleOutput interface {
	isLifecycleOutput()
}

type InitializationStarted struct{}
type InitializationUnitCompleted struct {
	More bool
}
type InitializationFailed struct {
	Reason string
}

type NormalOperationRequested struct {
	ID                    string
	Bookkeeping           bool
	CacheRead             bool
	AcceptedBeforeClosure bool
}
type NormalOperationCompleted struct {
	ID string
}

type BackgroundUnitRequested struct {
	TaskID string
}
type BackgroundUnitCompleted struct {
	TaskID     string
	QueueEmpty bool
}

type ExclusiveRequested struct {
	Request               ExclusiveRequest
	BackgroundQueuesEmpty bool
}
type ExclusiveUnitCompleted struct {
	RequestID string
	More      bool
}
type ExclusiveFailed struct {
	RequestID string
	Reason    string
}

type FatalError struct {
	Reason string
}

// CacheSafetyObserved carries one periodic resource observation into the lifecycle reducer.
type CacheSafetyObserved struct {
	LimitReached    bool
	LimitsRecovered bool
}

type AdmitNormalOperation struct {
	ID string
}
type RejectNormalOperation struct {
	ID    string
	Errno syscall.Errno
}
type RunInitializationUnit struct{}
type RunBackgroundUnit struct {
	TaskID string
}
type PauseBackground struct{}
type StartExclusive struct {
	Request ExclusiveRequest
}
type RunExclusiveUnit struct {
	Request ExclusiveRequest
}
type InterruptExclusiveAtBoundary struct {
	RequestID string
}
type CompleteExclusive struct {
	RequestID   string
	Interrupted bool
	Reason      string
}
type LifecycleChanged struct {
	From LifecyclePhase
	To   LifecyclePhase
}
type LifecycleFailureReported struct {
	Reason string
}
type ExitProcess struct{}

func (InitializationStarted) isLifecycleInput()       {}
func (InitializationUnitCompleted) isLifecycleInput() {}
func (InitializationFailed) isLifecycleInput()        {}
func (NormalOperationRequested) isLifecycleInput()    {}
func (NormalOperationCompleted) isLifecycleInput()    {}
func (BackgroundUnitRequested) isLifecycleInput()     {}
func (BackgroundUnitCompleted) isLifecycleInput()     {}
func (ExclusiveRequested) isLifecycleInput()          {}
func (ExclusiveUnitCompleted) isLifecycleInput()      {}
func (ExclusiveFailed) isLifecycleInput()             {}
func (FatalError) isLifecycleInput()                  {}
func (CacheSafetyObserved) isLifecycleInput()         {}

func (AdmitNormalOperation) isLifecycleOutput()         {}
func (RejectNormalOperation) isLifecycleOutput()        {}
func (RunInitializationUnit) isLifecycleOutput()        {}
func (RunBackgroundUnit) isLifecycleOutput()            {}
func (PauseBackground) isLifecycleOutput()              {}
func (StartExclusive) isLifecycleOutput()               {}
func (RunExclusiveUnit) isLifecycleOutput()             {}
func (InterruptExclusiveAtBoundary) isLifecycleOutput() {}
func (CompleteExclusive) isLifecycleOutput()            {}
func (LifecycleChanged) isLifecycleOutput()             {}
func (LifecycleFailureReported) isLifecycleOutput()     {}
func (ExitProcess) isLifecycleOutput()                  {}

var _ StateMachine[LifecycleState, LifecycleInput, LifecycleOutput] = LifecycleMachine{}

// StateMachine transforms a state and an input event into a new state and
// declarative outputs. Implementations must not perform I/O or side effects.
type StateMachine[S, I, O any] interface {
	Transition(state S, input I) (S, []O, error)
}

func (LifecycleMachine) Transition(state LifecycleState, input LifecycleInput) (LifecycleState, []LifecycleOutput, error) {
	next := cloneLifecycleState(state)
	var outputs []LifecycleOutput

	switch event := input.(type) {
	case InitializationStarted:
		if state.Phase != LifecycleInitializing || state.InitializationStarted {
			return cloneLifecycleState(state), nil, fmt.Errorf("initialization cannot start in phase %d", state.Phase)
		}
		next.InitializationStarted = true
		outputs = append(outputs, RunInitializationUnit{})

	case InitializationUnitCompleted:
		if state.Phase != LifecycleInitializing || !state.InitializationStarted {
			return cloneLifecycleState(state), nil, fmt.Errorf("initialization unit completed while initialization is not running")
		}
		if state.StopRequested {
			next.InitializationStarted = false
			next.BackgroundQueuesEmpty = true
			next.Phase = LifecycleMaintenance
			outputs = append(outputs, LifecycleChanged{From: state.Phase, To: next.Phase})
			outputs = append(outputs, startNextExclusive(&next)...)
			break
		}
		if event.More {
			outputs = append(outputs, RunInitializationUnit{})
			break
		}
		next.InitializationStarted = false
		if len(next.ExclusiveQueue) > 0 {
			next.Phase = LifecycleDraining
			outputs = append(outputs, LifecycleChanged{From: state.Phase, To: next.Phase})
			outputs = append(outputs, PauseBackground{})
			outputs = append(outputs, startNextExclusive(&next)...)
		} else {
			next.Phase = LifecycleReady
			outputs = append(outputs, LifecycleChanged{From: state.Phase, To: next.Phase})
		}

	case InitializationFailed:
		if state.Phase != LifecycleInitializing {
			return cloneLifecycleState(state), nil, fmt.Errorf("initialization failed in phase %d", state.Phase)
		}
		next.Phase = LifecycleFailed
		next.InitializationStarted = false
		outputs = append(outputs, LifecycleChanged{From: state.Phase, To: next.Phase}, LifecycleFailureReported{Reason: event.Reason})
		outputs = append(outputs, startNextExclusive(&next)...)

	case NormalOperationRequested:
		if event.ID == "" {
			return cloneLifecycleState(state), nil, fmt.Errorf("normal operation ID is required")
		}
		acceptedDuringExclusiveDrain := event.AcceptedBeforeClosure &&
			(state.Phase == LifecycleDraining || state.Phase == LifecycleMaintenance)
		cacheReadInLimited := state.Phase == LifecycleCacheLimited && event.CacheRead
		if state.Phase != LifecycleReady && !cacheReadInLimited && ((!event.Bookkeeping && !acceptedDuringExclusiveDrain) || state.Phase == LifecycleInitializing) {
			errno := syscall.EBUSY
			if state.Phase == LifecycleFailed && !event.Bookkeeping {
				errno = syscall.EIO
			}
			outputs = append(outputs, RejectNormalOperation{ID: event.ID, Errno: errno})
			break
		}
		if containsString(state.ActiveOperations, event.ID) {
			return cloneLifecycleState(state), nil, fmt.Errorf("normal operation %q is already active", event.ID)
		}
		next.ActiveOperations = append(next.ActiveOperations, event.ID)
		if state.Phase == LifecycleDraining {
			next.BackgroundQueuesEmpty = false
		}
		outputs = append(outputs, AdmitNormalOperation{ID: event.ID})

	case NormalOperationCompleted:
		var found bool
		next.ActiveOperations, found = removeString(next.ActiveOperations, event.ID)
		if !found {
			return cloneLifecycleState(state), nil, fmt.Errorf("normal operation %q is not active", event.ID)
		}
		outputs = append(outputs, startNextExclusive(&next)...)

	case BackgroundUnitRequested:
		if event.TaskID == "" {
			return cloneLifecycleState(state), nil, fmt.Errorf("background task ID is required")
		}
		canRunWhileDraining := state.Phase == LifecycleDraining && len(state.ExclusiveQueue) > 0 && !state.BackgroundQueuesEmpty
		if (state.Phase != LifecycleReady && state.Phase != LifecycleCacheLimited && !canRunWhileDraining) || len(state.ActiveOperations) != 0 || state.BackgroundUnit != "" {
			break
		}
		next.BackgroundUnit = event.TaskID
		next.BackgroundQueuesEmpty = false
		outputs = append(outputs, RunBackgroundUnit{TaskID: event.TaskID})

	case BackgroundUnitCompleted:
		if state.BackgroundUnit == "" || state.BackgroundUnit != event.TaskID {
			return cloneLifecycleState(state), nil, fmt.Errorf("background task %q is not running", event.TaskID)
		}
		next.BackgroundUnit = ""
		next.BackgroundQueuesEmpty = event.QueueEmpty
		outputs = append(outputs, startNextExclusive(&next)...)

	case ExclusiveRequested:
		request := event.Request
		if request.ID == "" {
			return cloneLifecycleState(state), nil, fmt.Errorf("exclusive request ID is required")
		}
		if request.Kind != ExclusiveMaintenance && request.Kind != ExclusiveStop {
			return cloneLifecycleState(state), nil, fmt.Errorf("unsupported exclusive kind %d", request.Kind)
		}
		if state.Phase == LifecycleFailed && request.Kind != ExclusiveStop {
			return cloneLifecycleState(state), nil, fmt.Errorf("only stop is accepted in failed lifecycle")
		}
		if containsRequest(next.ExclusiveQueue, request.ID) ||
			(next.RunningExclusive != nil && next.RunningExclusive.ID == request.ID) {
			return cloneLifecycleState(state), nil, fmt.Errorf("exclusive request %q already exists", request.ID)
		}
		if state.Phase == LifecycleInitializing {
			next.BackgroundQueuesEmpty = true
		} else if state.Phase == LifecycleReady || state.Phase == LifecycleCacheLimited || state.Phase == LifecycleDraining {
			next.BackgroundQueuesEmpty = event.BackgroundQueuesEmpty
		}
		if request.Kind == ExclusiveStop {
			next.StopRequested = true
			next.ExclusiveQueue = append([]ExclusiveRequest{request}, next.ExclusiveQueue...)
			if state.Phase == LifecycleInitializing {
				outputs = append(outputs, PauseBackground{})
				break
			}
			if state.RunningExclusive != nil {
				outputs = append(outputs, InterruptExclusiveAtBoundary{RequestID: state.RunningExclusive.ID})
				break
			}
		} else {
			next.ExclusiveQueue = append(next.ExclusiveQueue, request)
		}
		if state.Phase == LifecycleReady || state.Phase == LifecycleCacheLimited {
			next.Phase = LifecycleDraining
			outputs = append(outputs, LifecycleChanged{From: state.Phase, To: next.Phase}, PauseBackground{})
		}
		outputs = append(outputs, startNextExclusive(&next)...)

	case ExclusiveUnitCompleted:
		if state.RunningExclusive == nil || state.RunningExclusive.ID != event.RequestID {
			return cloneLifecycleState(state), nil, fmt.Errorf("exclusive request %q is not running", event.RequestID)
		}
		request := *state.RunningExclusive
		if (state.StopRequested || state.Phase == LifecycleFailed) && request.Kind != ExclusiveStop {
			next.RunningExclusive = nil
			reason := "preempted by stop"
			if state.Phase == LifecycleFailed {
				reason = "interrupted by fatal lifecycle failure"
			}
			outputs = append(outputs, CompleteExclusive{RequestID: request.ID, Interrupted: true, Reason: reason})
			outputs = append(outputs, startNextExclusive(&next)...)
			break
		}
		if event.More {
			outputs = append(outputs, RunExclusiveUnit{Request: request})
			break
		}
		next.RunningExclusive = nil
		if request.Kind == ExclusiveStop {
			next.StopRequested = false
			outputs = append(outputs, CompleteExclusive{RequestID: request.ID}, ExitProcess{})
			break
		}
		outputs = append(outputs, CompleteExclusive{RequestID: request.ID})
		outputs = append(outputs, startNextExclusive(&next)...)
		outputs = append(outputs, settleLifecycle(&next)...)

	case ExclusiveFailed:
		if state.RunningExclusive == nil || state.RunningExclusive.ID != event.RequestID {
			return cloneLifecycleState(state), nil, fmt.Errorf("exclusive request %q is not running", event.RequestID)
		}
		request := *state.RunningExclusive
		next.RunningExclusive = nil
		outputs = append(outputs, CompleteExclusive{RequestID: request.ID, Reason: event.Reason})
		if request.Kind == ExclusiveStop {
			next.StopRequested = false
			outputs = append(outputs, ExitProcess{})
			break
		}
		outputs = append(outputs, startNextExclusive(&next)...)
		outputs = append(outputs, settleLifecycle(&next)...)

	case CacheSafetyObserved:
		if state.StopRequested || state.Phase == LifecycleFailed || state.Phase == LifecycleInitializing ||
			state.Phase == LifecycleDraining || state.Phase == LifecycleMaintenance {
			break
		}
		if state.Phase == LifecycleReady && event.LimitReached {
			next.Phase = LifecycleCacheLimited
			outputs = append(outputs, LifecycleChanged{From: state.Phase, To: next.Phase})
		} else if state.Phase == LifecycleCacheLimited && event.LimitsRecovered && !event.LimitReached {
			next.Phase = LifecycleReady
			outputs = append(outputs, LifecycleChanged{From: state.Phase, To: next.Phase})
		}

	case FatalError:
		if state.Phase == LifecycleFailed {
			return cloneLifecycleState(state), nil, fmt.Errorf("lifecycle is already failed")
		}
		next.Phase = LifecycleFailed
		outputs = append(outputs, LifecycleChanged{From: state.Phase, To: next.Phase}, LifecycleFailureReported{Reason: event.Reason}, PauseBackground{})
		if state.RunningExclusive != nil {
			outputs = append(outputs, InterruptExclusiveAtBoundary{RequestID: state.RunningExclusive.ID})
		}
		outputs = append(outputs, startNextExclusive(&next)...)

	default:
		return cloneLifecycleState(state), nil, fmt.Errorf("unsupported lifecycle input %T", input)
	}

	return next, outputs, nil
}

func startNextExclusive(state *LifecycleState) []LifecycleOutput {
	if state.Phase == LifecycleInitializing ||
		state.RunningExclusive != nil || len(state.ActiveOperations) != 0 ||
		state.BackgroundUnit != "" || !state.BackgroundQueuesEmpty || len(state.ExclusiveQueue) == 0 {
		return nil
	}
	if state.Phase == LifecycleFailed && state.ExclusiveQueue[0].Kind != ExclusiveStop {
		return nil
	}
	request := state.ExclusiveQueue[0]
	state.ExclusiveQueue = state.ExclusiveQueue[1:]
	state.RunningExclusive = &request
	if state.Phase != LifecycleMaintenance && state.Phase != LifecycleFailed {
		from := state.Phase
		state.Phase = LifecycleMaintenance
		return []LifecycleOutput{
			LifecycleChanged{From: from, To: state.Phase},
			StartExclusive{Request: request},
		}
	}
	return []LifecycleOutput{StartExclusive{Request: request}}
}

func settleLifecycle(state *LifecycleState) []LifecycleOutput {
	if state.Phase != LifecycleMaintenance || state.RunningExclusive != nil ||
		len(state.ExclusiveQueue) != 0 || state.StopRequested {
		return nil
	}
	state.Phase = LifecycleReady
	return []LifecycleOutput{LifecycleChanged{From: LifecycleMaintenance, To: LifecycleReady}}
}

func cloneLifecycleState(state LifecycleState) LifecycleState {
	state.ActiveOperations = append([]string(nil), state.ActiveOperations...)
	state.ExclusiveQueue = append([]ExclusiveRequest(nil), state.ExclusiveQueue...)
	if state.RunningExclusive != nil {
		request := *state.RunningExclusive
		state.RunningExclusive = &request
	}
	return state
}

func containsString(values []string, value string) bool {
	for _, item := range values {
		if item == value {
			return true
		}
	}
	return false
}

func removeString(values []string, value string) ([]string, bool) {
	for index, item := range values {
		if item == value {
			return append(values[:index], values[index+1:]...), true
		}
	}
	return values, false
}

func containsRequest(values []ExclusiveRequest, id string) bool {
	for _, request := range values {
		if request.ID == id {
			return true
		}
	}
	return false
}
