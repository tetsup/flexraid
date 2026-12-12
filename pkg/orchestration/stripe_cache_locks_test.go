package orchestration

import (
	"testing"
	"time"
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

func TestDirtyStripeCacheIDsIncludeZeroRanges(t *testing.T) {
	file := &runtimeFile{
		stripeCache: map[uint64]*stripeCacheEntry{
			0: {state: stripeCacheDirty},
			4: {state: stripeCacheClean},
			7: {state: stripeCacheDirty},
		},
		zeroStripeRanges: []stripeRange{{start: 2, end: 3}, {start: 9, end: 9}},
	}
	got := dirtyStripeCacheIDs(file)
	want := []uint64{0, 7, 2, 3, 9}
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
		_, writeErr := fixture.layer.WriteLocked(WriteRequest{
			Context:  nil,
			Handle:   writer,
			ObjectID: fixture.fileID,
			Offset:   offset,
			Data:     []byte("x"),
		})
		finished <- writeErr
	}()

	stripe0 := stripeCacheLock(file, 0)
	deadline := time.Now().Add(time.Second)
	for stripe0.TryLock() {
		stripe0.Unlock()
		if time.Now().After(deadline) {
			unlockStripeCacheIDs(held)
			t.Fatal("Write did not acquire Stripe 0 before the blocked data Stripe")
		}
		time.Sleep(time.Millisecond)
	}

	unrelated := stripeCacheLock(file, blockedStripe+100)
	if !unrelated.TryLock() {
		unlockStripeCacheIDs(held)
		t.Fatal("Write locked a Stripe outside its changed range")
	}
	unrelated.Unlock()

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
		_, err := fixture.layer.ReadLocked(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Size: 8})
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
		_, err := fixture.layer.ReadLocked(ReadRequest{Handle: reader, ObjectID: fixture.fileID, Size: 8})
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
	if _, err := fixture.layer.WriteLocked(WriteRequest{Handle: writer, ObjectID: fixture.fileID, Data: []byte("dirty")}); err != nil {
		t.Fatal(err)
	}
	file := writer.runtimeFile
	if got := dirtyStripeCacheIDs(file); len(got) != 1 || got[0] != 0 {
		t.Fatalf("dirty Stripe set = %v, want [0]", got)
	}

	held := lockStripeCacheIDs(file, []uint64{0}, true)
	finished := make(chan error, 1)
	go func() {
		_, err := fixture.layer.FlushLocked(FlushRequest{Handle: writer})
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
	unrelated := stripeCacheLock(file, 1)
	if !unrelated.TryLock() {
		unlockStripeCacheIDs(held)
		t.Fatal("Flush locked a clean Stripe Cache")
	}
	unrelated.Unlock()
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
