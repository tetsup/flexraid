package orchestration

import (
	"sort"
	"sync"

	"github.com/tetsup/flexraid/pkg/metrics"
)

// MetricsMutation: cache-lock-changed
type stripeCacheLockEntry struct {
	mu   sync.RWMutex
	refs uint64 // Holders and waiters; keeps the Mutex identity stable.
}

type stripeCacheLockSet struct {
	mu       sync.Mutex
	locks    map[uint64]*stripeCacheLockEntry
	revision uint64
}

// stripeCacheLockHandle preserves the RWMutex lock/unlock interface while
// tracking holders and waiters so unused entries can be removed safely.
type stripeCacheLockHandle struct {
	set      *stripeCacheLockSet
	stripeID uint64
	entry    *stripeCacheLockEntry
	file     *runtimeFile
	group    *objectLockGroup
}

func stripeCacheLockSetFor(file *runtimeFile) *stripeCacheLockSet {
	file.stripeLockSetMu.Lock()
	defer file.stripeLockSetMu.Unlock()
	if file.stripeLockSet == nil {
		file.stripeLockSet = &stripeCacheLockSet{locks: make(map[uint64]*stripeCacheLockEntry)}
	}
	return file.stripeLockSet
}

func stripeCacheLock(file *runtimeFile, stripeID uint64, groups ...*objectLockGroup) *stripeCacheLockHandle {
	var group *objectLockGroup
	if len(groups) > 0 {
		group = groups[0]
	}
	return &stripeCacheLockHandle{set: stripeCacheLockSetFor(file), stripeID: stripeID, file: file, group: group}
}

func (handle *stripeCacheLockHandle) recordIdentityChange(present bool, revision uint64) {
	if handle.group != nil {
		handle.group.addMetricsEvent(metrics.OrchestrationStripeCacheLockChanged{ObjectID: handle.file.objectID, StripeID: handle.stripeID, Present: present, Revision: revision})
		return
	}
	if handle.file != nil && handle.file.metricsLockIdentityChanged != nil {
		handle.file.metricsLockIdentityChanged(handle.stripeID, present, revision)
		handle.file.dispatchMetricsEvents()
	}
}

func (handle *stripeCacheLockHandle) acquire(exclusive bool) {
	set := handle.set
	set.mu.Lock()
	entry := set.locks[handle.stripeID]
	created := entry == nil
	var revision uint64
	if created {
		entry = &stripeCacheLockEntry{}
		set.locks[handle.stripeID] = entry
		set.revision++
		revision = set.revision
	}
	entry.refs++
	handle.entry = entry
	set.mu.Unlock()
	if created {
		handle.recordIdentityChange(true, revision)
	}
	if exclusive {
		entry.mu.Lock()
	} else {
		entry.mu.RLock()
	}
}

func (handle *stripeCacheLockHandle) Lock() {
	handle.acquire(true)
}

func (handle *stripeCacheLockHandle) RLock() {
	handle.acquire(false)
}

func (handle *stripeCacheLockHandle) release(exclusive bool) {
	entry := handle.entry
	if exclusive {
		entry.mu.Unlock()
	} else {
		entry.mu.RUnlock()
	}
	set := handle.set
	set.mu.Lock()
	entry.refs--
	removed := entry.refs == 0 && set.locks[handle.stripeID] == entry
	var revision uint64
	if removed {
		delete(set.locks, handle.stripeID)
		set.revision++
		revision = set.revision
	}
	set.mu.Unlock()
	if removed {
		handle.recordIdentityChange(false, revision)
	}
	handle.entry = nil
}

func (handle *stripeCacheLockHandle) Unlock() {
	handle.release(true)
}

func (handle *stripeCacheLockHandle) RUnlock() {
	handle.release(false)
}

func acquireStripeCacheLock(file *runtimeFile, stripeID uint64, exclusive bool, groups ...*objectLockGroup) func() {
	lock := stripeCacheLock(file, stripeID, groups...)
	if exclusive {
		lock.Lock()
		return lock.Unlock
	}
	lock.RLock()
	return lock.RUnlock
}

func lockStripeCacheIDs(file *runtimeFile, stripeIDs []uint64, exclusive bool, groups ...*objectLockGroup) []func() {
	ids := append([]uint64(nil), stripeIDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	unlocks := make([]func(), 0, len(ids))
	var previous uint64
	for index, id := range ids {
		if index > 0 && id == previous {
			continue
		}
		previous = id
		unlocks = append(unlocks, acquireStripeCacheLock(file, id, exclusive, groups...))
	}
	return unlocks
}

func unlockStripeCacheIDs(unlocks []func()) {
	for index := len(unlocks) - 1; index >= 0; index-- {
		unlocks[index]()
	}
}

func dirtyStripeCacheIDs(file *runtimeFile) []uint64 {
	ids := make([]uint64, 0, len(file.stripeCache))
	for id, entry := range file.stripeCache {
		if entry != nil && entry.state == stripeCacheDirty {
			ids = append(ids, id)
		}
	}
	if len(ids) > 0 {
		ids = append(ids, 0)
		if flagID, maxStripeID, err := zeroStripeFlagFileID(file.header); err == nil &&
			hasExtendedZeroStripeFlags(file.zeroStripeRanges, maxStripeID) {
			ids = append(ids, uint64(flagID))
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	unique := ids[:0]
	for _, id := range ids {
		if len(unique) == 0 || unique[len(unique)-1] != id {
			unique = append(unique, id)
		}
	}
	return unique
}
