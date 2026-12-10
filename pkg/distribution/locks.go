package distribution

import (
	"runtime"
	"sync"

	"github.com/tetsup/flexraid/pkg/storage"
)

// lockStripe waits without retaining mapMu. Read-only operations share the
// Stripe lock; writes and in-place recovery acquire it exclusively.
func (d *Distribution) lockStripe(key stripeIDKey, exclusive bool) (unlockStripe func(), unlockMap func()) {
	finishWait := d.startTraceSpan("StripeLockWait")
	d.mapMu.Lock()
	if d.stripeLocks == nil {
		d.stripeLocks = make(map[stripeIDKey]*sync.RWMutex)
	}
	lock := d.stripeLocks[key]
	if lock == nil {
		lock = &sync.RWMutex{}
		d.stripeLocks[key] = lock
	}
	for {
		var acquired bool
		if exclusive {
			acquired = lock.TryLock()
		} else {
			acquired = lock.TryRLock()
		}
		if acquired {
			break
		}
		d.mapMu.Unlock()
		runtime.Gosched()
		d.mapMu.Lock()
	}
	finishWait(nil)
	finishHold := d.startTraceSpan("StripeLockHold")
	return func() {
		if exclusive {
			lock.Unlock()
		} else {
			lock.RUnlock()
		}
		finishHold(nil)
	}, d.mapMu.Unlock
}

type versionIDKey struct {
	stripeIDKey
	version storage.StripeVersion
}

type versionLockEntry struct {
	mu   sync.RWMutex
	refs uint64 // Holders and waiters; keeps the Mutex identity stable.
}

// lockVersion waits without retaining mapMu. Callers acquire it after the
// parent Stripe lock, except autonomous Cleanup / WriteStart which own only
// the individual Version lock.
func (d *Distribution) lockVersion(key stripeIDKey, version storage.StripeVersion, exclusive bool) func() {
	versionKey := versionIDKey{stripeIDKey: key, version: version}
	d.mapMu.Lock()
	if d.versionLocks == nil {
		d.versionLocks = make(map[versionIDKey]*versionLockEntry)
	}
	entry := d.versionLocks[versionKey]
	if entry == nil {
		entry = &versionLockEntry{}
		d.versionLocks[versionKey] = entry
	}
	entry.refs++
	d.mapMu.Unlock()
	finishWait := d.startTraceSpan("VersionLockWait")
	if exclusive {
		entry.mu.Lock()
	} else {
		entry.mu.RLock()
	}
	finishWait(nil)
	finishHold := d.startTraceSpan("VersionLockHold")
	return func() {
		if exclusive {
			entry.mu.Unlock()
		} else {
			entry.mu.RUnlock()
		}
		finishHold(nil)
		d.mapMu.Lock()
		entry.refs--
		if entry.refs == 0 && d.versionLocks[versionKey] == entry {
			delete(d.versionLocks, versionKey)
		}
		d.mapMu.Unlock()
	}
}
