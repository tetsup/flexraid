package distribution

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func TestStripeLockAllowsConcurrentReadsAndExcludesWrite(t *testing.T) {
	layer := &Distribution{stripeLocks: make(map[stripeIDKey]*sync.RWMutex)}
	key := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 7}
	unlockRead1, unlockMap := layer.lockStripe(key, false)
	unlockMap()

	read2Acquired := make(chan func(), 1)
	go func() {
		unlockRead2, unlockMap := layer.lockStripe(key, false)
		unlockMap()
		read2Acquired <- unlockRead2
	}()
	var unlockRead2 func()
	select {
	case unlockRead2 = <-read2Acquired:
	case <-time.After(time.Second):
		unlockRead1()
		t.Fatal("second shared Stripe lock did not acquire")
	}

	writerStarted := make(chan struct{})
	writerAcquired := make(chan func(), 1)
	go func() {
		close(writerStarted)
		unlockWriter, unlockMap := layer.lockStripe(key, true)
		unlockMap()
		writerAcquired <- unlockWriter
	}()
	<-writerStarted
	select {
	case unlockWriter := <-writerAcquired:
		unlockWriter()
		unlockRead2()
		unlockRead1()
		t.Fatal("exclusive Stripe lock acquired while shared locks were held")
	case <-time.After(30 * time.Millisecond):
	}
	unlockRead2()
	unlockRead1()
	select {
	case unlockWriter := <-writerAcquired:
		unlockWriter()
	case <-time.After(time.Second):
		t.Fatal("exclusive Stripe lock did not acquire after readers released")
	}
}

func TestVersionLockAllowsConcurrentReadsAndExcludesWrite(t *testing.T) {
	layer := &Distribution{versionLocks: make(map[versionIDKey]*versionLockEntry)}
	key := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 7}
	unlockRead1 := layer.lockVersion(key, storage.StripeVersion(3), false)
	unlockRead2 := layer.lockVersion(key, storage.StripeVersion(3), false)

	writerAcquired := make(chan func(), 1)
	go func() {
		writerAcquired <- layer.lockVersion(key, storage.StripeVersion(3), true)
	}()
	select {
	case unlockWriter := <-writerAcquired:
		unlockWriter()
		unlockRead2()
		unlockRead1()
		t.Fatal("exclusive Version lock acquired while shared locks were held")
	case <-time.After(30 * time.Millisecond):
	}
	unlockRead2()
	unlockRead1()
	select {
	case unlockWriter := <-writerAcquired:
		unlockWriter()
	case <-time.After(time.Second):
		t.Fatal("exclusive Version lock did not acquire after readers released")
	}
}

func TestStripeLocksAreIndependentAcrossResources(t *testing.T) {
	layer := &Distribution{stripeLocks: make(map[stripeIDKey]*sync.RWMutex)}
	first := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 1}
	secondStripe := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 2}
	secondObject := stripeIDKey{objectID: shared.ObjectID{2}, stripeID: 1}

	unlockFirst, unlockMap := layer.lockStripe(first, true)
	unlockMap()
	defer unlockFirst()

	for name, key := range map[string]stripeIDKey{"different stripe": secondStripe, "different object": secondObject} {
		t.Run(name, func(t *testing.T) {
			acquired := make(chan func(), 1)
			go func() {
				unlock, unlockMap := layer.lockStripe(key, true)
				unlockMap()
				acquired <- unlock
			}()
			select {
			case unlock := <-acquired:
				unlock()
			case <-time.After(time.Second):
				t.Fatal("unrelated Stripe lock was blocked")
			}
		})
	}
}

func TestStripeLockWaitDoesNotRetainMapMutex(t *testing.T) {
	layer := &Distribution{stripeLocks: make(map[stripeIDKey]*sync.RWMutex)}
	key := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 4}
	unlockHeld, unlockMap := layer.lockStripe(key, true)
	unlockMap()
	held := true
	t.Cleanup(func() {
		if held {
			unlockHeld()
		}
	})

	started := make(chan struct{})
	acquired := make(chan func(), 1)
	go func() {
		close(started)
		unlock, unlockMap := layer.lockStripe(key, false)
		unlockMap()
		acquired <- unlock
	}()
	<-started
	time.Sleep(10 * time.Millisecond)

	mapAcquired := make(chan struct{})
	go func() {
		layer.mapMu.Lock()
		layer.mapMu.Unlock()
		close(mapAcquired)
	}()
	select {
	case <-mapAcquired:
	case <-time.After(time.Second):
		t.Fatal("Stripe lock waiter retained mapMu while waiting")
	}
	unlockHeld()
	held = false
	select {
	case unlock := <-acquired:
		unlock()
	case <-time.After(time.Second):
		t.Fatal("waiting shared Stripe lock did not acquire after release")
	}
}

func TestVersionLocksAreIndependentAcrossVersionsAndStripes(t *testing.T) {
	layer := &Distribution{versionLocks: make(map[versionIDKey]*versionLockEntry)}
	base := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 1}
	otherStripe := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 2}
	unlockHeld := layer.lockVersion(base, storage.StripeVersion(3), true)
	defer unlockHeld()

	for name, target := range map[string]struct {
		key     stripeIDKey
		version storage.StripeVersion
	}{
		"different version": {key: base, version: 4},
		"different stripe":  {key: otherStripe, version: 3},
	} {
		t.Run(name, func(t *testing.T) {
			acquired := make(chan func(), 1)
			go func() {
				acquired <- layer.lockVersion(target.key, target.version, true)
			}()
			select {
			case unlock := <-acquired:
				unlock()
			case <-time.After(time.Second):
				t.Fatal("unrelated Version lock was blocked")
			}
		})
	}
}

func TestVersionLockWaitDoesNotRetainMapMutex(t *testing.T) {
	layer := &Distribution{versionLocks: make(map[versionIDKey]*versionLockEntry)}
	key := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 9}
	version := storage.StripeVersion(5)
	unlockHeld := layer.lockVersion(key, version, true)
	held := true
	t.Cleanup(func() {
		if held {
			unlockHeld()
		}
	})

	started := make(chan struct{})
	acquired := make(chan func(), 1)
	go func() {
		close(started)
		acquired <- layer.lockVersion(key, version, false)
	}()
	<-started
	time.Sleep(10 * time.Millisecond)

	mapAcquired := make(chan struct{})
	go func() {
		layer.mapMu.Lock()
		layer.mapMu.Unlock()
		close(mapAcquired)
	}()
	select {
	case <-mapAcquired:
	case <-time.After(time.Second):
		t.Fatal("Version lock waiter retained mapMu while waiting")
	}
	unlockHeld()
	held = false
	select {
	case unlock := <-acquired:
		unlock()
	case <-time.After(time.Second):
		t.Fatal("waiting shared Version lock did not acquire after release")
	}
}

func TestVersionLockEntryIsRetainedForWaitersAndRemovedAfterLastRelease(t *testing.T) {
	layer := &Distribution{versionLocks: make(map[versionIDKey]*versionLockEntry)}
	key := stripeIDKey{objectID: shared.ObjectID{1}, stripeID: 6}
	version := storage.StripeVersion(2)
	versionKey := versionIDKey{stripeIDKey: key, version: version}
	unlockHeld := layer.lockVersion(key, version, true)

	waiterAcquired := make(chan func(), 1)
	go func() {
		waiterAcquired <- layer.lockVersion(key, version, false)
	}()

	deadline := time.Now().Add(time.Second)
	for {
		layer.mapMu.RLock()
		entry := layer.versionLocks[versionKey]
		refs := uint64(0)
		if entry != nil {
			refs = entry.refs
		}
		layer.mapMu.RUnlock()
		if refs == 2 {
			break
		}
		if time.Now().After(deadline) {
			unlockHeld()
			t.Fatalf("waiter did not retain Version lock entry; refs=%d", refs)
		}
		runtime.Gosched()
	}

	unlockHeld()
	unlockWaiter := <-waiterAcquired
	layer.mapMu.RLock()
	entry := layer.versionLocks[versionKey]
	layer.mapMu.RUnlock()
	if entry == nil || entry.refs != 1 {
		t.Fatalf("Version lock entry after first release = %#v, want one active reference", entry)
	}
	unlockWaiter()
	layer.mapMu.RLock()
	_, exists := layer.versionLocks[versionKey]
	layer.mapMu.RUnlock()
	if exists {
		t.Fatal("Version lock entry remained after its final holder released")
	}
}
