package management

import (
	"syscall"
	"testing"
)

func transition(t *testing.T, state LifecycleState, input LifecycleInput) (LifecycleState, []LifecycleOutput) {
	t.Helper()
	next, outputs, err := (LifecycleMachine{}).Transition(state, input)
	if err != nil {
		t.Fatalf("Transition(%T): %v", input, err)
	}
	return next, outputs
}

func hasOutput[T LifecycleOutput](outputs []LifecycleOutput) bool {
	for _, output := range outputs {
		if _, ok := output.(T); ok {
			return true
		}
	}
	return false
}

// LifecycleSnapshotIntegrity verifies that reducer transitions preserve the
// phase-specific execution-state constraints defined by the lifecycle model.
func TestLifecycleSnapshotIntegrity(t *testing.T) {
	check := func(state LifecycleState) {
		t.Helper()
		if state.InitializationStarted && state.Phase != LifecycleInitializing {
			t.Errorf("initialization active outside Initializing: %+v", state)
		}
		if state.Phase == LifecycleInitializing && (len(state.ActiveOperations) != 0 || state.BackgroundUnit != "") {
			t.Errorf("Initializing contains other execution units: %+v", state)
		}
		if state.Phase == LifecycleMaintenance && (state.InitializationStarted || len(state.ActiveOperations) != 0 || state.BackgroundUnit != "") {
			t.Errorf("Maintenance contains non-exclusive execution units: %+v", state)
		}
		if state.RunningExclusive != nil && state.Phase != LifecycleMaintenance && state.Phase != LifecycleFailed {
			t.Errorf("exclusive execution is invalid in phase %v: %+v", state.Phase, state)
		}
	}

	state := LifecycleState{Phase: LifecycleInitializing, BackgroundQueuesEmpty: true}
	check(state)
	state, _ = transition(t, state, InitializationStarted{})
	check(state)
	state, _ = transition(t, state, InitializationUnitCompleted{})
	check(state)
	state, _ = transition(t, state, BackgroundUnitRequested{TaskID: "background"})
	check(state)
	state, _ = transition(t, state, NormalOperationRequested{ID: "foreground"})
	check(state)
	state, _ = transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "maintenance", Kind: ExclusiveMaintenance}, BackgroundQueuesEmpty: true})
	check(state)
	state, _ = transition(t, state, BackgroundUnitCompleted{TaskID: "background", QueueEmpty: true})
	check(state)
	state, _ = transition(t, state, NormalOperationCompleted{ID: "foreground"})
	check(state)
	state, _ = transition(t, state, FatalError{Reason: "test"})
	check(state)
}

func TestLifecycleInitialization(t *testing.T) {
	state := LifecycleState{Phase: LifecycleInitializing, BackgroundQueuesEmpty: true}
	state, outputs := transition(t, state, InitializationStarted{})
	if !state.InitializationStarted || !hasOutput[RunInitializationUnit](outputs) {
		t.Fatalf("initialization did not start: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, InitializationUnitCompleted{More: true})
	if state.Phase != LifecycleInitializing || !hasOutput[RunInitializationUnit](outputs) {
		t.Fatalf("initialization did not continue: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, InitializationUnitCompleted{})
	if state.Phase != LifecycleReady || state.InitializationStarted || !hasOutput[LifecycleChanged](outputs) {
		t.Fatalf("initialization did not enter Ready: state=%+v outputs=%#v", state, outputs)
	}
}

func TestNormalAdmissionAndDrain(t *testing.T) {
	state := LifecycleState{Phase: LifecycleReady, BackgroundQueuesEmpty: true}
	state, outputs := transition(t, state, NormalOperationRequested{ID: "op-1"})
	if len(state.ActiveOperations) != 1 || !hasOutput[AdmitNormalOperation](outputs) {
		t.Fatalf("normal operation was not admitted: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "maintenance", Kind: ExclusiveMaintenance}, BackgroundQueuesEmpty: true})
	if state.Phase != LifecycleDraining || state.RunningExclusive != nil || !hasOutput[PauseBackground](outputs) {
		t.Fatalf("exclusive request did not drain: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, NormalOperationRequested{ID: "op-2"})
	if !hasOutput[RejectNormalOperation](outputs) {
		t.Fatalf("normal operation admitted during drain: %#v", outputs)
	}
	rejected := false
	for _, output := range outputs {
		if result, ok := output.(RejectNormalOperation); ok {
			rejected = result.Errno == syscall.EBUSY
		}
	}
	if !rejected {
		t.Fatalf("draining rejection must use EBUSY: %#v", outputs)
	}
	state, outputs = transition(t, state, NormalOperationCompleted{ID: "op-1"})
	if state.Phase != LifecycleMaintenance || state.RunningExclusive == nil ||
		state.RunningExclusive.ID != "maintenance" || !hasOutput[StartExclusive](outputs) {
		t.Fatalf("exclusive did not start after drain: state=%+v outputs=%#v", state, outputs)
	}
}

func TestExclusiveWaitsUntilBackgroundQueuesAreEmpty(t *testing.T) {
	state := LifecycleState{Phase: LifecycleReady, BackgroundQueuesEmpty: true}
	state, _ = transition(t, state, BackgroundUnitRequested{TaskID: "writeback"})
	state, outputs := transition(t, state, ExclusiveRequested{
		Request:               ExclusiveRequest{ID: "maintenance", Kind: ExclusiveMaintenance},
		BackgroundQueuesEmpty: false,
	})
	if state.Phase != LifecycleDraining || state.RunningExclusive != nil || !hasOutput[PauseBackground](outputs) {
		t.Fatalf("exclusive started before Background queues drained: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, BackgroundUnitCompleted{TaskID: "writeback", QueueEmpty: false})
	if state.BackgroundQueuesEmpty || state.RunningExclusive != nil || hasOutput[StartExclusive](outputs) {
		t.Fatalf("exclusive started while Background work remained: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, BackgroundUnitRequested{TaskID: "cleanup"})
	if state.BackgroundUnit != "cleanup" || !hasOutput[RunBackgroundUnit](outputs) {
		t.Fatalf("Background queue could not drain during Draining: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, BackgroundUnitCompleted{TaskID: "cleanup", QueueEmpty: true})
	if !state.BackgroundQueuesEmpty || state.RunningExclusive == nil || !hasOutput[StartExclusive](outputs) {
		t.Fatalf("exclusive did not start after Background queues emptied: state=%+v outputs=%#v", state, outputs)
	}
}

func TestExclusiveQueueStaysClosedUntilEmpty(t *testing.T) {
	state := LifecycleState{Phase: LifecycleReady, BackgroundQueuesEmpty: true}
	state, _ = transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "one", Kind: ExclusiveMaintenance}, BackgroundQueuesEmpty: true})
	state, _ = transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "two", Kind: ExclusiveMaintenance}, BackgroundQueuesEmpty: true})
	state, outputs := transition(t, state, ExclusiveUnitCompleted{RequestID: "one"})
	if state.Phase != LifecycleMaintenance || state.RunningExclusive == nil ||
		state.RunningExclusive.ID != "two" || !hasOutput[StartExclusive](outputs) {
		t.Fatalf("second exclusive did not start without reopening: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, ExclusiveUnitCompleted{RequestID: "two"})
	if state.Phase != LifecycleReady || state.RunningExclusive != nil || !hasOutput[LifecycleChanged](outputs) {
		t.Fatalf("lifecycle did not reopen after queue emptied: state=%+v outputs=%#v", state, outputs)
	}
}

func TestBackgroundYieldsToForegroundAndExclusive(t *testing.T) {
	state := LifecycleState{Phase: LifecycleReady, BackgroundQueuesEmpty: true}
	state, outputs := transition(t, state, BackgroundUnitRequested{TaskID: "cleanup"})
	if state.BackgroundUnit != "cleanup" || !hasOutput[RunBackgroundUnit](outputs) {
		t.Fatalf("background unit did not start: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, NormalOperationRequested{ID: "foreground"})
	if len(state.ActiveOperations) != 1 || !hasOutput[AdmitNormalOperation](outputs) {
		t.Fatalf("foreground operation was not admitted while background unit runs: state=%+v outputs=%#v", state, outputs)
	}
	state, _ = transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "maintenance", Kind: ExclusiveMaintenance}, BackgroundQueuesEmpty: true})
	state, outputs = transition(t, state, BackgroundUnitCompleted{TaskID: "cleanup", QueueEmpty: true})
	if state.RunningExclusive != nil || hasOutput[StartExclusive](outputs) {
		t.Fatalf("exclusive started before foreground operation completed: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, NormalOperationCompleted{ID: "foreground"})
	if state.RunningExclusive == nil || !hasOutput[StartExclusive](outputs) {
		t.Fatalf("exclusive did not start after foreground operation: state=%+v outputs=%#v", state, outputs)
	}
}

func TestStopInterruptsExclusiveAtSafeBoundary(t *testing.T) {
	state := LifecycleState{Phase: LifecycleReady, BackgroundQueuesEmpty: true}
	state, _ = transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "maintenance", Kind: ExclusiveMaintenance}, BackgroundQueuesEmpty: true})
	state, outputs := transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "stop", Kind: ExclusiveStop}})
	if !state.StopRequested || !hasOutput[InterruptExclusiveAtBoundary](outputs) {
		t.Fatalf("stop did not request boundary interruption: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, ExclusiveUnitCompleted{RequestID: "maintenance", More: true})
	if state.RunningExclusive == nil || state.RunningExclusive.ID != "stop" ||
		!hasOutput[CompleteExclusive](outputs) || !hasOutput[StartExclusive](outputs) {
		t.Fatalf("stop did not take priority after safe boundary: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, ExclusiveUnitCompleted{RequestID: "stop"})
	if !hasOutput[ExitProcess](outputs) || state.RunningExclusive != nil {
		t.Fatalf("stop completion did not request process exit: state=%+v outputs=%#v", state, outputs)
	}
}

func TestStopDuringInitialization(t *testing.T) {
	state := LifecycleState{Phase: LifecycleInitializing, InitializationStarted: true, BackgroundQueuesEmpty: true}
	state, outputs := transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "stop", Kind: ExclusiveStop}})
	if !state.StopRequested || state.Phase != LifecycleInitializing || !hasOutput[PauseBackground](outputs) {
		t.Fatalf("stop changed initialization before safe boundary: state=%+v outputs=%#v", state, outputs)
	}
	state, outputs = transition(t, state, InitializationUnitCompleted{More: true})
	if state.Phase != LifecycleMaintenance || state.RunningExclusive == nil ||
		state.RunningExclusive.ID != "stop" || !hasOutput[StartExclusive](outputs) {
		t.Fatalf("stop did not start after initialization unit: state=%+v outputs=%#v", state, outputs)
	}
}

func TestFailedLifecycleAdmissionAndStop(t *testing.T) {
	state := LifecycleState{Phase: LifecycleFailed, BackgroundQueuesEmpty: true}
	state, outputs := transition(t, state, NormalOperationRequested{ID: "op"})
	foundEIO := false
	for _, output := range outputs {
		if rejected, ok := output.(RejectNormalOperation); ok && rejected.Errno == syscall.EIO {
			foundEIO = true
		}
	}
	if !foundEIO {
		t.Fatalf("failed lifecycle must reject normal operations with EIO: %#v", outputs)
	}
	state, outputs = transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "stop", Kind: ExclusiveStop}})
	if state.RunningExclusive == nil || state.RunningExclusive.ID != "stop" || !hasOutput[StartExclusive](outputs) {
		t.Fatalf("stop was not accepted in failed lifecycle: state=%+v outputs=%#v", state, outputs)
	}
}

func TestInvalidEventsDoNotMutateInputState(t *testing.T) {
	state := LifecycleState{Phase: LifecycleReady, ActiveOperations: []string{"active"}}
	next, _, err := (LifecycleMachine{}).Transition(state, NormalOperationCompleted{ID: "unknown"})
	if err == nil {
		t.Fatal("expected unknown completion to fail")
	}
	if len(state.ActiveOperations) != 1 || state.ActiveOperations[0] != "active" ||
		len(next.ActiveOperations) != 1 || next.ActiveOperations[0] != "active" {
		t.Fatalf("expected rejected transition to preserve both independent states: input=%+v next=%+v", state, next)
	}
	next.ActiveOperations[0] = "changed"
	if state.ActiveOperations[0] != "active" {
		t.Fatalf("returned state aliases input state: input=%+v next=%+v", state, next)
	}
}

func TestLifecycleCacheLimitedAdmitsNormalOperationsAndBookkeeping(t *testing.T) {
	state := LifecycleState{Phase: LifecycleCacheLimited}
	for _, test := range []struct {
		name     string
		input    NormalOperationRequested
		admitted bool
	}{
		{name: "cache read", input: NormalOperationRequested{ID: "read", CacheRead: true}, admitted: true},
		{name: "bookkeeping", input: NormalOperationRequested{ID: "release", Bookkeeping: true}, admitted: true},
		{name: "ordinary POSIX write", input: NormalOperationRequested{ID: "write"}, admitted: true},
		{name: "ordinary POSIX metadata", input: NormalOperationRequested{ID: "rename"}, admitted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, outputs, err := (LifecycleMachine{}).Transition(state, test.input)
			if err != nil {
				t.Fatal(err)
			}
			if got := hasOutput[AdmitNormalOperation](outputs); got != test.admitted {
				t.Fatalf("admitted = %v, want %v (outputs=%#v)", got, test.admitted, outputs)
			}
		})
	}
}

func TestLifecycleCacheSafetyTransitionsUseImmediateEntryAndHystereticRecovery(t *testing.T) {
	machine := LifecycleMachine{}
	ready := LifecycleState{Phase: LifecycleReady, BackgroundQueuesEmpty: true}
	limited, outputs, err := machine.Transition(ready, CacheSafetyObserved{LimitReached: true})
	if err != nil {
		t.Fatal(err)
	}
	if limited.Phase != LifecycleCacheLimited || !hasOutput[LifecycleChanged](outputs) {
		t.Fatalf("limit observation phase = %v, outputs = %#v", limited.Phase, outputs)
	}
	stillLimited, _, err := machine.Transition(limited, CacheSafetyObserved{LimitsRecovered: false})
	if err != nil {
		t.Fatal(err)
	}
	if stillLimited.Phase != LifecycleCacheLimited {
		t.Fatalf("phase without both recovery conditions = %v, want CacheLimited", stillLimited.Phase)
	}
	recovered, outputs, err := machine.Transition(stillLimited, CacheSafetyObserved{LimitsRecovered: true})
	if err != nil {
		t.Fatal(err)
	}
	if recovered.Phase != LifecycleReady || !hasOutput[LifecycleChanged](outputs) {
		t.Fatalf("recovered phase = %v, outputs = %#v", recovered.Phase, outputs)
	}
}

func TestLifecycleOperationAdmissionByPhase(t *testing.T) {
	tests := []struct {
		name             string
		phase            LifecyclePhase
		normalAdmitted   bool
		backgroundStarts bool
		maintenanceOK    bool
		stopOK           bool
	}{
		{name: "initializing", phase: LifecycleInitializing, maintenanceOK: true, stopOK: true},
		{name: "ready", phase: LifecycleReady, normalAdmitted: true, backgroundStarts: true, maintenanceOK: true, stopOK: true},
		{name: "cache-limited", phase: LifecycleCacheLimited, normalAdmitted: true, backgroundStarts: true, maintenanceOK: true, stopOK: true},
		{name: "draining", phase: LifecycleDraining, maintenanceOK: true, stopOK: true},
		{name: "maintenance", phase: LifecycleMaintenance, maintenanceOK: true, stopOK: true},
		{name: "failed", phase: LifecycleFailed, stopOK: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := LifecycleState{Phase: test.phase}
			_, outputs, err := (LifecycleMachine{}).Transition(state, NormalOperationRequested{ID: "normal"})
			if err != nil {
				t.Fatal(err)
			}
			if got := hasOutput[AdmitNormalOperation](outputs); got != test.normalAdmitted {
				t.Fatalf("normal admission = %v, want %v (outputs=%#v)", got, test.normalAdmitted, outputs)
			}
			if !test.normalAdmitted {
				wantErrno := syscall.EBUSY
				if test.phase == LifecycleFailed {
					wantErrno = syscall.EIO
				}
				found := false
				for _, output := range outputs {
					if rejected, ok := output.(RejectNormalOperation); ok && rejected.Errno == wantErrno {
						found = true
					}
				}
				if !found {
					t.Fatalf("normal operation rejection did not use %v: %#v", wantErrno, outputs)
				}
			}

			_, outputs, err = (LifecycleMachine{}).Transition(state, BackgroundUnitRequested{TaskID: "background"})
			if err != nil {
				t.Fatal(err)
			}
			if got := hasOutput[RunBackgroundUnit](outputs); got != test.backgroundStarts {
				t.Fatalf("background unit start = %v, want %v (outputs=%#v)", got, test.backgroundStarts, outputs)
			}

			maintenanceState, maintenanceOutputs, maintenanceErr := (LifecycleMachine{}).Transition(
				state,
				ExclusiveRequested{Request: ExclusiveRequest{ID: "maintenance", Kind: ExclusiveMaintenance}, BackgroundQueuesEmpty: true},
			)
			if got := maintenanceErr == nil; got != test.maintenanceOK {
				t.Fatalf("maintenance request accepted = %v, want %v (state=%+v outputs=%#v err=%v)",
					got, test.maintenanceOK, maintenanceState, maintenanceOutputs, maintenanceErr)
			}

			stopState, stopOutputs, stopErr := (LifecycleMachine{}).Transition(
				state,
				ExclusiveRequested{Request: ExclusiveRequest{ID: "stop", Kind: ExclusiveStop}},
			)
			if got := stopErr == nil; got != test.stopOK {
				t.Fatalf("stop request accepted = %v, want %v (state=%+v outputs=%#v err=%v)",
					got, test.stopOK, stopState, stopOutputs, stopErr)
			}
		})
	}
}

func TestLifecycleReadyEntryIsOnlyReachedAfterInitializationOrMaintenance(t *testing.T) {
	state := LifecycleState{Phase: LifecycleInitializing, BackgroundQueuesEmpty: true}
	state, outputs := transition(t, state, InitializationStarted{})
	state, outputs = transition(t, state, InitializationUnitCompleted{})
	if state.Phase != LifecycleReady {
		t.Fatalf("initialization completion phase = %v, want Ready", state.Phase)
	}
	if !hasOutput[LifecycleChanged](outputs) {
		t.Fatalf("entering Ready did not publish lifecycle change: %#v", outputs)
	}
	if hasOutput[RunInitializationUnit](outputs) || hasOutput[RunExclusiveUnit](outputs) {
		t.Fatalf("Ready entry unexpectedly scheduled another lifecycle unit: %#v", outputs)
	}

	state, _ = transition(t, state, ExclusiveRequested{Request: ExclusiveRequest{ID: "maintenance", Kind: ExclusiveMaintenance}, BackgroundQueuesEmpty: true})
	if state.Phase != LifecycleMaintenance {
		t.Fatalf("exclusive start phase = %v, want Maintenance", state.Phase)
	}
	state, outputs = transition(t, state, ExclusiveUnitCompleted{RequestID: "maintenance"})
	if state.Phase != LifecycleReady || !hasOutput[LifecycleChanged](outputs) {
		t.Fatalf("maintenance completion did not return to Ready: state=%+v outputs=%#v", state, outputs)
	}
}
