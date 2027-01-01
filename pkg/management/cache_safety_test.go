package management

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestCacheSafetyObservationUsesIndependentHysteresis(t *testing.T) {
	policy := CacheSafetyPolicy{
		FlexRAIDCacheLimitBytes:   1000,
		CacheHysteresisBytes:      100,
		HostMemoryMinimumBytes:    2000,
		HostMemoryHysteresisBytes: 500,
	}

	cacheLimit := observeCacheSafety(policy, 1000, 3000)
	if !cacheLimit.LimitReached || cacheLimit.LimitsRecovered {
		t.Fatalf("cache threshold observation = %+v", cacheLimit)
	}
	hostLimit := observeCacheSafety(policy, 500, 2000)
	if !hostLimit.LimitReached || hostLimit.LimitsRecovered {
		t.Fatalf("host threshold observation = %+v", hostLimit)
	}
	cacheOnlyRecovered := observeCacheSafety(policy, 900, 2499)
	if cacheOnlyRecovered.LimitReached || cacheOnlyRecovered.LimitsRecovered {
		t.Fatalf("cache-only recovery observation = %+v", cacheOnlyRecovered)
	}
	bothRecovered := observeCacheSafety(policy, 900, 2500)
	if bothRecovered.LimitReached || !bothRecovered.LimitsRecovered {
		t.Fatalf("combined recovery observation = %+v", bothRecovered)
	}
	zeroWidth := policy
	zeroWidth.CacheHysteresisBytes = 0
	zeroWidth.HostMemoryHysteresisBytes = 0
	atThreshold := observeCacheSafety(zeroWidth, zeroWidth.FlexRAIDCacheLimitBytes, zeroWidth.HostMemoryMinimumBytes)
	if !atThreshold.LimitReached || !atThreshold.LimitsRecovered {
		t.Fatalf("zero-width threshold observation = %+v", atThreshold)
	}
	state, _, err := (LifecycleMachine{}).Transition(LifecycleState{Phase: LifecycleCacheLimited}, CacheSafetyObserved{
		LimitReached: atThreshold.LimitReached, LimitsRecovered: atThreshold.LimitsRecovered,
	})
	if err != nil || state.Phase != LifecycleCacheLimited {
		t.Fatalf("stop threshold did not take priority over zero-width recovery: phase=%v err=%v", state.Phase, err)
	}
}

func TestCacheSafetyObservationWithoutRuntimeIsNeutral(t *testing.T) {
	observation, err := (&Management{}).observeCacheSafety(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if observation.LimitReached || !observation.LimitsRecovered {
		t.Fatalf("no-runtime observation = %+v", observation)
	}
}

func TestReadHostMemoryAvailableBytes(t *testing.T) {
	available, err := readHostMemoryAvailableBytes()
	if err != nil {
		t.Fatal(err)
	}
	if available == 0 {
		t.Fatal("host available memory is zero")
	}
}

func TestCacheSafetyPolicyDefaultsAndValidation(t *testing.T) {
	policy := DefaultCacheSafetyPolicy()
	if policy.FlexRAIDCacheLimitBytes != 2<<30 || policy.CacheHysteresisBytes != 256<<20 ||
		policy.HostMemoryMinimumBytes != 2<<30 || policy.HostMemoryHysteresisBytes != 1<<30 {
		t.Fatalf("default cache safety policy = %+v", policy)
	}
	if err := policy.validate(); err != nil {
		t.Fatalf("default policy is invalid: %v", err)
	}
	policy.CacheHysteresisBytes = policy.FlexRAIDCacheLimitBytes
	if err := policy.validate(); err == nil {
		t.Fatal("policy accepted cache hysteresis equal to cache limit")
	}
}

func TestSchedulerPeriodicallyTransitionsCacheSafetyState(t *testing.T) {
	var limited atomic.Bool
	limited.Store(true)
	scheduler := NewScheduler(nil)
	scheduler.SetCacheSafetyCheck(func(context.Context) (CacheSafetyObservation, error) {
		if limited.Load() {
			return CacheSafetyObservation{LimitReached: true}, nil
		}
		return CacheSafetyObservation{LimitsRecovered: true}, nil
	})
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := scheduler.WaitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	waitForPhase := func(want LifecyclePhase) {
		t.Helper()
		deadline := time.NewTimer(2500 * time.Millisecond)
		defer deadline.Stop()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for scheduler.Phase() != want {
			select {
			case <-deadline.C:
				t.Fatalf("scheduler phase = %v, want %v", scheduler.Phase(), want)
			case <-ticker.C:
			}
		}
	}
	waitForPhase(LifecycleCacheLimited)
	limited.Store(false)
	waitForPhase(LifecycleReady)
	stopAndWaitScheduler(t, scheduler)
}

func TestSchedulerFailsClosedWhenCacheSafetyObservationFails(t *testing.T) {
	scheduler := NewScheduler(nil)
	scheduler.SetCacheSafetyCheck(func(context.Context) (CacheSafetyObservation, error) {
		return CacheSafetyObservation{}, context.DeadlineExceeded
	})
	if err := scheduler.Start(); err != nil {
		t.Fatal(err)
	}
	readyCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := scheduler.WaitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(2500 * time.Millisecond)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for scheduler.Phase() != LifecycleCacheLimited {
		select {
		case <-deadline.C:
			t.Fatalf("scheduler phase = %v, want CacheLimited after observation failure", scheduler.Phase())
		case <-ticker.C:
		}
	}
	stopAndWaitScheduler(t, scheduler)
}
