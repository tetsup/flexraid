package orchestration

import (
	"sort"
	"sync"
)

type stripeCacheLockSet struct {
	mu    sync.Mutex
	locks map[uint64]*sync.RWMutex
}

func stripeCacheLock(file *runtimeFile, stripeID uint64) *sync.RWMutex {
	file.stripeLockSetMu.Lock()
	if file.stripeLockSet == nil {
		file.stripeLockSet = &stripeCacheLockSet{locks: make(map[uint64]*sync.RWMutex)}
	}
	set := file.stripeLockSet
	file.stripeLockSetMu.Unlock()

	set.mu.Lock()
	lock := set.locks[stripeID]
	if lock == nil {
		lock = &sync.RWMutex{}
		set.locks[stripeID] = lock
	}
	set.mu.Unlock()
	return lock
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
		lock := stripeCacheLock(file, id)
		if exclusive {
			lock.Lock()
			unlocks = append(unlocks, lock.Unlock)
		} else {
			lock.RLock()
			unlocks = append(unlocks, lock.RUnlock)
		}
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
