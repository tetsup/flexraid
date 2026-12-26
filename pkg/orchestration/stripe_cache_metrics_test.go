package orchestration

import (
	"fmt"
	"testing"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

func TestStripeCacheMapMutationCapturesAbsoluteTotals(t *testing.T) {
	objectID := testObjectID(231)
	file := &runtimeFile{objectID: objectID, stripeCache: map[uint64]*stripeCacheEntry{0: {data: make([]byte, 8)}}}
	file.stripeCacheEntries = 1
	file.stripeCacheDataBytes = 8
	group := newObjectLockGroup(&Orchestration{})

	file.stripeCacheMu.Lock()
	recordStripeCacheMapMutationLocked(file, 1, &stripeCacheEntry{data: make([]byte, 4)}, group)
	recordStripeCacheMapMutationLocked(file, 1, &stripeCacheEntry{data: make([]byte, 10)}, group)
	recordStripeCacheMapMutationLocked(file, 1, nil, group)
	file.stripeCacheMu.Unlock()

	if file.stripeCacheEntries != 1 || file.stripeCacheDataBytes != 8 {
		t.Fatalf("totals = (%d entries, %d bytes), want (1, 8)", file.stripeCacheEntries, file.stripeCacheDataBytes)
	}
	want := []metrics.StripeCacheContribution{{StripeCacheEntries: 2, StripeCacheDataBytes: 12}, {StripeCacheEntries: 2, StripeCacheDataBytes: 18}, {StripeCacheEntries: 1, StripeCacheDataBytes: 8}}
	if len(group.metricsEvents) != len(want) {
		t.Fatalf("captured %d events, want %d", len(group.metricsEvents), len(want))
	}
	for i, raw := range group.metricsEvents {
		event, ok := raw.(metrics.StripeCacheContributionChanged)
		if !ok {
			t.Fatalf("event %d type = %T", i, raw)
		}
		if event.ObjectID != objectID || event.Revision != uint64(i+1) || event.Contribution != want[i] {
			t.Fatalf("event %d = %+v, want %+v", i, event, want[i])
		}
	}
}

func TestStripeCacheMutationPublishesAfterMapAndObjectLocksRelease(t *testing.T) {
	objectID := testObjectID(232)
	file := &runtimeFile{objectID: objectID}
	object := &runtimeObject{header: header{ObjectID: objectID, Kind: objectKindFile}, file: file}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), objects: map[shared.ObjectID]*runtimeObject{objectID: object}}
	publisher := &lockCheckingMetricsPublisher{}
	publisher.check = func() error {
		if !file.stripeCacheMu.TryLock() {
			return fmt.Errorf("Stripe Cache map lock held during Publish")
		}
		file.stripeCacheMu.Unlock()
		if !file.mu.TryLock() {
			return fmt.Errorf("File owner lock held during Publish")
		}
		file.mu.Unlock()
		if !object.mu.TryLock() {
			return fmt.Errorf("Object lock held during Publish")
		}
		object.mu.Unlock()
		return nil
	}
	layer.metricsPublisher = publisher
	group := newObjectLockGroup(layer)
	if err := group.Add(objectID, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	file.mu.Lock()
	file.stripeCacheMu.Lock()
	recordStripeCacheMapMutationLocked(file, 1, &stripeCacheEntry{data: make([]byte, 7)}, group)
	file.stripeCacheMu.Unlock()
	file.mu.Unlock()
	group.Unlock()
	if events := publisher.snapshot(); len(events) != 1 {
		t.Fatalf("published %d events, want 1", len(events))
	}
}

// MetricsEventContractTest: orchestration-zero-stripe-range-changed
func TestZeroStripeRangeFactsPublishAfterFileAndStripeCacheLocksRelease(t *testing.T) {
	objectID := testObjectID(233)
	file := &runtimeFile{objectID: objectID}
	object := &runtimeObject{header: header{ObjectID: objectID, Kind: objectKindFile}, file: file}
	layer := &Orchestration{metrics: newRuntimeMetricsSources(), objects: map[shared.ObjectID]*runtimeObject{objectID: object}}
	publisher := &lockCheckingMetricsPublisher{}
	publisher.check = func() error {
		if !file.mu.TryLock() {
			return fmt.Errorf("File owner lock held during ZeroStripeRange Publish")
		}
		file.mu.Unlock()
		if !file.stripeCacheMu.TryLock() {
			return fmt.Errorf("Stripe Cache lock held during ZeroStripeRange Publish")
		}
		file.stripeCacheMu.Unlock()
		if !object.mu.TryLock() {
			return fmt.Errorf("Object lock held during ZeroStripeRange Publish")
		}
		object.mu.Unlock()
		return nil
	}
	layer.metricsPublisher = publisher

	group := newObjectLockGroup(layer)
	if err := group.Add(objectID, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	file.mu.Lock()
	layer.replaceZeroStripeRangesLocked(file, []stripeRange{{start: 1, end: 3}}, group)
	file.mu.Unlock()
	group.Unlock()
	if events := publisher.snapshot(); len(events) != 1 {
		t.Fatalf("initial range facts = %d, want one", len(events))
	}

	group = newObjectLockGroup(layer)
	if err := group.Add(objectID, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	file.mu.Lock()
	layer.replaceZeroStripeRangesLocked(file, []stripeRange{{start: 1, end: 3}}, group)
	file.mu.Unlock()
	group.Unlock()
	if events := publisher.snapshot(); len(events) != 1 {
		t.Fatalf("identical range replacement emitted facts: %d", len(events)-1)
	}

	group = newObjectLockGroup(layer)
	if err := group.Add(objectID, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	file.mu.Lock()
	layer.removeZeroStripeRangeLocked(file, 2, group)
	file.mu.Unlock()
	group.Unlock()
	events := publisher.snapshot()
	if len(events) != 4 {
		t.Fatalf("range split published %d total events, want 4", len(events))
	}
	for index, event := range events {
		if _, ok := event.(metrics.OrchestrationZeroStripeRangeChanged); !ok {
			t.Fatalf("event %d type = %T", index, event)
		}
	}
}
