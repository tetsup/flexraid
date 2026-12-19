package orchestration

import (
	"sort"
	"sync"
)

type stripeCacheLockEntry struct {
	mu   sync.RWMutex
	refs uint64 // Holders and waiters; keeps the Mutex identity stable.
}

type stripeCacheLockSet struct {
	mu    sync.Mutex
	locks map[uint64]*stripeCacheLockEntry
}

// stripeCacheLockHandle preserves the RWMutex lock/unlock interface while
// tracking holders and waiters so unused entries can be removed safely.
type stripeCacheLockHandle struct {
	set      *stripeCacheLockSet
	stripeID uint64
	entry    *stripeCacheLockEntry
}

func stripeCacheLockSetFor(file *runtimeFile) *stripeCacheLockSet {
	file.stripeLockSetMu.Lock()
	defer file.stripeLockSetMu.Unlock()
	if file.stripeLockSet == nil {
		file.stripeLockSet = &stripeCacheLockSet{locks: make(map[uint64]*stripeCacheLockEntry)}
	}
	return file.stripeLockSet
}

func stripeCacheLock(file *runtimeFile, stripeID uint64) *stripeCacheLockHandle {
	return &stripeCacheLockHandle{set: stripeCacheLockSetFor(file), stripeID: stripeID}
}

func (handle *stripeCacheLockHandle) acquire(exclusive bool) {
	set := handle.set
	set.mu.Lock()
	entry := set.locks[handle.stripeID]
	if entry == nil {
		entry = &stripeCacheLockEntry{}
		set.locks[handle.stripeID] = entry
	}
	entry.refs++
	handle.entry = entry
	set.mu.Unlock()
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
	if entry.refs == 0 && set.locks[handle.stripeID] == entry {
		delete(set.locks, handle.stripeID)
	}
	set.mu.Unlock()
	handle.entry = nil
}

func (handle *stripeCacheLockHandle) Unlock() {
	handle.release(true)
}

func (handle *stripeCacheLockHandle) RUnlock() {
	handle.release(false)
}

func acquireStripeCacheLock(file *runtimeFile, stripeID uint64, exclusive bool) func() {
	lock := stripeCacheLock(file, stripeID)
	if exclusive {
		lock.Lock()
		return lock.Unlock
	}
	lock.RLock()
	return lock.RUnlock
}

func lockStripeCacheIDs(file *runtimeFile, stripeIDs []uint64, exclusive bool) []func() {
	ids := append([]uint64(nil), stripeIDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	unlocks := make([]func(), 0, len(ids))
	var previous uint64
	for index, id := range ids {
		if index > 0 && id == previous {
			continue
		}
		previous = id
		unlocks = append(unlocks, acquireStripeCacheLock(file, id, exclusive))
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
	for _, item := range file.zeroStripeRanges {
		for id := item.start; ; id++ {
			ids = append(ids, id)
			if id == item.end || id == ^uint64(0) {
				break
			}
		}
	}
	return ids
}
