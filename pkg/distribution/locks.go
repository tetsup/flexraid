package distribution

import (
	"runtime"
	"sync"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

// stripeLockEntry keeps one Mutex identity for all holders and waiters of a
// resource. refs is protected by Distribution.mapMu.
type stripeLockEntry struct {
	mu   sync.RWMutex
	refs uint64
}

// lockStripe waits without retaining mapMu. Read-only operations share the
// Stripe lock; writes and in-place recovery acquire it exclusively.
func (d *Distribution) lockStripe(key stripeIDKey, exclusive bool) (unlockStripe func(), unlockMap func()) {
	finishWait := d.startTraceSpan("StripeLockWait")
	d.mapMu.Lock()
	if d.stripeLocks == nil {
		d.stripeLocks = make(map[stripeIDKey]*stripeLockEntry)
	}
	if d.stripeLocks == nil {
		d.stripeLocks = make(map[stripeIDKey]*stripeLockEntry)
	}
	if d.stripeLockCountByObject == nil {
		d.stripeLockCountByObject = make(map[shared.ObjectID]uint64)
	}
	entry := d.stripeLocks[key]
	if entry == nil {
		entry = &stripeLockEntry{}
		d.stripeLocks[key] = entry
	}
	entry.refs++ // Include waiters before releasing mapMu.
	d.metricsEventsMu.Lock()
	d.activeMetricsLockRefs++
	d.metricsEventsMu.Unlock()
	firstReference := entry.refs == 1
	if firstReference {
		d.stripeLockCountByObject[key.objectID]++
	}
	for {
		var acquired bool
		if exclusive {
			acquired = entry.mu.TryLock()
		} else {
			acquired = entry.mu.TryRLock()
		}
		if acquired {
			break
		}
		d.mapMu.Unlock()
		runtime.Gosched()
		d.mapMu.Lock()
	}
	if firstReference {
		d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: key.objectID, Count: d.stripeLockCountByObject[key.objectID]})
	}
	finishWait(nil)
	finishHold := d.startTraceSpan("StripeLockHold")
	return func() {
			if exclusive {
				entry.mu.Unlock()
			} else {
				entry.mu.RUnlock()
			}
			finishHold(nil)
			d.mapMu.Lock()
			entry.refs--
			if entry.refs == 0 && d.stripeLocks[key] == entry {
				delete(d.stripeLocks, key)
				if d.stripeLockCountByObject[key.objectID] > 1 {
					d.stripeLockCountByObject[key.objectID]--
				} else {
					delete(d.stripeLockCountByObject, key.objectID)
				}
				d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: key.objectID, Count: d.stripeLockCountByObject[key.objectID]})
			}
			d.mapMu.Unlock()
			d.metricsEventsMu.Lock()
			if d.activeMetricsLockRefs > 0 {
				d.activeMetricsLockRefs--
			}
			d.metricsEventsMu.Unlock()
			d.publishObjectMetrics()
		}, func() {
			d.mapMu.Unlock()
		}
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
	d.metricsEventsMu.Lock()
	d.activeMetricsLockRefs++
	d.metricsEventsMu.Unlock()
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
		d.metricsEventsMu.Lock()
		if d.activeMetricsLockRefs > 0 {
			d.activeMetricsLockRefs--
		}
		d.metricsEventsMu.Unlock()
		d.publishObjectMetrics()
	}
}
