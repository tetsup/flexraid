package orchestration

import (
	"runtime"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
)

func TestStripeCacheLocksAreIndependentAcrossStripes(t *testing.T) {
	file := &runtimeFile{}
	unlock := lockStripeCacheIDs(file, []uint64{1}, true)
	defer unlockStripeCacheIDs(unlock)

	acquired := make(chan []func(), 1)
	go func() {
		acquired <- lockStripeCacheIDs(file, []uint64{2}, true)
	}()
	select {
	case other := <-acquired:
		unlockStripeCacheIDs(other)
	case <-time.After(time.Second):
		t.Fatal("an unrelated Stripe Cache lock was blocked")
	}
}

func TestStripeCacheLockExcludesWriterButAllowsReaders(t *testing.T) {
	file := &runtimeFile{}
	readers := lockStripeCacheIDs(file, []uint64{3}, false)
	secondReader := make(chan []func(), 1)
	go func() {
		secondReader <- lockStripeCacheIDs(file, []uint64{3}, false)
	}()
	var second []func()
	select {
	case second = <-secondReader:
	case <-time.After(time.Second):
		unlockStripeCacheIDs(readers)
		t.Fatal("shared Stripe Cache lock did not allow a concurrent reader")
	}

	writer := make(chan []func(), 1)
	go func() {
		writer <- lockStripeCacheIDs(file, []uint64{3}, true)
	}()
	select {
	case locked := <-writer:
		unlockStripeCacheIDs(locked)
		unlockStripeCacheIDs(second)
		unlockStripeCacheIDs(readers)
		t.Fatal("exclusive Stripe Cache lock acquired while readers were active")
	case <-time.After(30 * time.Millisecond):
	}
	unlockStripeCacheIDs(second)
	unlockStripeCacheIDs(readers)
	select {
	case locked := <-writer:
		unlockStripeCacheIDs(locked)
	case <-time.After(time.Second):
		t.Fatal("exclusive Stripe Cache lock did not acquire after readers released")
	}
}

func TestDirtyStripeCacheIDsExcludeImplicitZeroStripes(t *testing.T) {
	file := &runtimeFile{
		stripeCache: map[uint64]*stripeCacheEntry{
			0: {state: stripeCacheDirty},
			4: {state: stripeCacheClean},
			7: {state: stripeCacheDirty},
		},
		zeroStripeRanges: []stripeRange{{start: 2, end: 3}, {start: 9, end: 9}},
	}
	got := dirtyStripeCacheIDs(file)
	want := []uint64{0, 7}
	if len(got) != len(want) {
		t.Fatalf("dirty Stripe IDs = %v, want %v", got, want)
	}
	seen := make(map[uint64]bool, len(got))
	for _, id := range got {
		seen[id] = true
	}
	for _, id := range want {
		if !seen[id] {
			t.Errorf("dirty Stripe ID %d missing from %v", id, got)
		}
	}
}

func TestWriteLocksOnlyAffectedStripeCachesInAscendingOrder(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, 2)
	file := writer.runtimeFile
	offset := uint64(20000)
	ids, err := fixture.layer.writeCacheStripeIDs(file.header, offset+1, offset, 1)
	if err != nil {
		t.Fatal(err)
	}
	var blockedStripe uint64
	for _, id := range ids {
		if id > 0 {
			blockedStripe = id
			break
		}
	}
	if blockedStripe == 0 {
		t.Fatalf("test range did not select a data Stripe: %v", ids)
	}
	held := lockStripeCacheIDs(file, []uint64{blockedStripe}, true)
	finished := make(chan error, 1)
	go func() {
		_, writeErr := fixture.layer.Write(WriteRequest{
			Context:  nil,
			Handle:   writer,
			ObjectID: fixture.fileID,
			Offset:   offset,
			Data:     []byte("x"),
		})
		finished <- writeErr
	}()

	set := stripeCacheLockSetFor(file)
	deadline := time.Now().Add(time.Second)
	for {
		set.mu.Lock()
		entry := set.locks[0]
		stripe0Held := entry != nil && !entry.mu.TryLock()
		if entry != nil && !stripe0Held {
			entry.mu.Unlock()
		}
		set.mu.Unlock()
		if stripe0Held {
			break
		}
		if time.Now().After(deadline) {
			unlockStripeCacheIDs(held)
			t.Fatal("Write did not acquire Stripe 0 before the blocked data Stripe")
		}
		time.Sleep(time.Millisecond)
	}

	unrelated := lockStripeCacheIDs(file, []uint64{blockedStripe + 100}, true)
	unlockStripeCacheIDs(unrelated)

	unlockStripeCacheIDs(held)
	select {
	case writeErr := <-finished:
		if writeErr != nil {
			t.Fatalf("Write failed after Stripe lock became available: %v", writeErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Write did not continue after the affected Stripe lock was released")
	}
}

func TestReadLocksOnlyRequestedStripeCache(t *testing.T) {
	fixture := newWriteFixture(t)
	reader := openWriteHandle(t, fixture.layer, fixture.fileID, 0)
	file := reader.runtimeFile

	unrelated := lockStripeCacheIDs(file, []uint64{1}, true)
	readResult := make(chan error, 1)
	go func() {
		_, err := fixture.layer.Read(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Size: 8})
		readResult <- err
	}()
	select {
	case err := <-readResult:
		if err != nil {
			unlockStripeCacheIDs(unrelated)
			t.Fatalf("Read of Stripe 0 failed while unrelated Stripe 1 was locked: %v", err)
		}
	case <-time.After(time.Second):
		unlockStripeCacheIDs(unrelated)
		t.Fatal("Read was blocked by an unrelated Stripe Cache lock")
	}
	unlockStripeCacheIDs(unrelated)

	target := lockStripeCacheIDs(file, []uint64{0}, true)
	go func() {
		_, err := fixture.layer.Read(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Size: 8})
		readResult <- err
	}()
	select {
	case err := <-readResult:
		unlockStripeCacheIDs(target)
		t.Fatalf("Read bypassed its requested Stripe Cache lock: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	unlockStripeCacheIDs(target)
	select {
	case err := <-readResult:
		if err != nil {
			t.Fatalf("Read failed after requested Stripe lock release: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Read did not continue after requested Stripe lock release")
	}
}

func TestFlushLocksOnlyDirtyStripeCacheSet(t *testing.T) {
	fixture := newWriteFixture(t)
	writer := openWriteHandle(t, fixture.layer, fixture.fileID, 2)
	if _, err := fixture.layer.Write(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Data: []byte("dirty")}); err != nil {
		t.Fatal(err)
	}
	file := writer.runtimeFile
	if got := dirtyStripeCacheIDs(file); len(got) != 1 || got[0] != 0 {
		t.Fatalf("dirty Stripe set = %v, want [0]", got)
	}

	held := lockStripeCacheIDs(file, []uint64{0}, true)
	finished := make(chan error, 1)
	go func() {
		_, err := fixture.layer.Flush(FlushRequest{Handle: writer})
		finished <- err
	}()
	deadline := time.Now().Add(time.Second)
	for file.mu.TryLock() {
		file.mu.Unlock()
		if time.Now().After(deadline) {
			unlockStripeCacheIDs(held)
			t.Fatal("Flush did not acquire the Object lock before waiting for Dirty Stripe 0")
		}
		time.Sleep(time.Millisecond)
	}
	set := stripeCacheLockSetFor(file)
	set.mu.Lock()
	entry := set.locks[1]
	set.mu.Unlock()
	if entry != nil && !entry.mu.TryLock() {
		unlockStripeCacheIDs(held)
		t.Fatal("Flush locked a clean Stripe Cache")
	} else if entry != nil {
		entry.mu.Unlock()
	}
	unlockStripeCacheIDs(held)
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("Flush failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Flush did not continue after dirty Stripe lock release")
	}
}

func TestStripeCacheLockEntryIsRetainedForWaitersAndRemovedAfterLastUnlock(t *testing.T) {
	file := &runtimeFile{}
	held := stripeCacheLock(file, 17)
	held.Lock()
	waiterAcquired := make(chan *stripeCacheLockHandle, 1)
	go func() {
		waiter := stripeCacheLock(file, 17)
		waiter.RLock()
		waiterAcquired <- waiter
	}()

	set := stripeCacheLockSetFor(file)
	deadline := time.Now().Add(time.Second)
	for {
		set.mu.Lock()
		entry := set.locks[17]
		refs := uint64(0)
		if entry != nil {
			refs = entry.refs
		}
		set.mu.Unlock()
		if refs == 2 {
			break
		}
		if time.Now().After(deadline) {
			held.Unlock()
			t.Fatalf("waiting Stripe lock did not retain its entry; refs=%d", refs)
		}
		runtime.Gosched()
	}

	held.Unlock()
	var waiter *stripeCacheLockHandle
	select {
	case waiter = <-waiterAcquired:
	case <-time.After(time.Second):
		t.Fatal("waiting Stripe Cache lock did not acquire after Unlock")
	}
	set.mu.Lock()
	entry := set.locks[17]
	if entry == nil || entry.refs != 1 {
		set.mu.Unlock()
		t.Fatalf("Stripe lock after first Unlock = %v, want one waiter reference", entry)
	}
	set.mu.Unlock()

	waiter.RUnlock()
	set.mu.Lock()
	_, exists := set.locks[17]
	set.mu.Unlock()
	if exists {
		t.Fatal("Stripe lock entry remained after its reference count reached zero")
	}
}

func stripeCacheLockEntryCount(file *runtimeFile) uint64 {
	file.stripeLockSetMu.Lock()
	set := file.stripeLockSet
	file.stripeLockSetMu.Unlock()
	if set == nil {
		return 0
	}
	set.mu.Lock()
	count := uint64(len(set.locks))
	set.mu.Unlock()
	return count
}

func TestStripeCacheLockEntryCount(t *testing.T) {
	file := &runtimeFile{}
	if got := stripeCacheLockEntryCount(file); got != 0 {
		t.Fatalf("empty lock set count = %d, want 0", got)
	}
	handle := stripeCacheLock(file, 12)
	handle.RLock()
	if got := stripeCacheLockEntryCount(file); got != 1 {
		t.Fatalf("active lock set count = %d, want 1", got)
	}
	handle.RUnlock()
	if got := stripeCacheLockEntryCount(file); got != 0 {
		t.Fatalf("released lock set count = %d, want 0", got)
	}
}

// MetricsContractTest: cache-lock-changed
// MetricsEventContractTest: orchestration-stripe-cache-lock-changed
func TestStripeCacheLockFactsStayInObjectLockGroupBatch(t *testing.T) {
	file := &runtimeFile{}
	group := &objectLockGroup{}
	file.metricsLockIdentityChanged = func(uint64, bool, uint64) { t.Fatal("group-owned lock fact bypassed the Object lock event batch") }
	file.metricsDispatch = func() { t.Fatal("group-owned lock fact dispatched before Object lock group release") }
	lock := stripeCacheLock(file, 12, group)
	lock.RLock()
	lock.RUnlock()
	if len(group.metricsEvents) != 2 {
		t.Fatalf("group lock facts = %d, want add/remove", len(group.metricsEvents))
	}
	added, ok := group.metricsEvents[0].(metrics.OrchestrationStripeCacheLockChanged)
	if !ok || !added.Present || added.Revision != 1 {
		t.Fatalf("add fact = %#v", group.metricsEvents[0])
	}
	removed, ok := group.metricsEvents[1].(metrics.OrchestrationStripeCacheLockChanged)
	if !ok || removed.Present || removed.Revision != 2 {
		t.Fatalf("remove fact = %#v", group.metricsEvents[1])
	}
}

func TestStripeCacheLockIdentityFactsTrackMembership(t *testing.T) {
	file := &runtimeFile{}
	var changes []struct {
		stripeID uint64
		present  bool
		revision uint64
	}
	var dispatches int
	file.metricsLockIdentityChanged = func(stripeID uint64, present bool, revision uint64) {
		set := stripeCacheLockSetFor(file)
		set.mu.Lock()
		set.mu.Unlock()
		changes = append(changes, struct {
			stripeID uint64
			present  bool
			revision uint64
		}{stripeID, present, revision})
	}
	file.metricsDispatch = func() {
		set := stripeCacheLockSetFor(file)
		set.mu.Lock()
		set.mu.Unlock()
		dispatches++
	}

	first := stripeCacheLock(file, 4)
	first.RLock()
	second := stripeCacheLock(file, 4)
	second.RLock()
	third := stripeCacheLock(file, 9)
	third.Lock()
	second.RUnlock()
	first.RUnlock()
	third.Unlock()

	want := []struct {
		stripeID uint64
		present  bool
		revision uint64
	}{{4, true, 1}, {9, true, 2}, {4, false, 3}, {9, false, 4}}
	if len(changes) != len(want) {
		t.Fatalf("lock identity facts = %+v, want %+v", changes, want)
	}
	for index := range want {
		if changes[index] != want[index] {
			t.Fatalf("lock identity facts = %+v, want %+v", changes, want)
		}
	}
	if dispatches != len(want) {
		t.Fatalf("dispatches = %d, want %d", dispatches, len(want))
	}
}
