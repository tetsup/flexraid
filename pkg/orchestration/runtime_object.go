package orchestration

import (
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type runtimeObject struct {
	mu               sync.RWMutex
	header           header
	children         map[string]*runtimeObject
	file             *runtimeFile
	stripe0Cache     *stripeCacheEntry
	linkTarget       string
	linkTargetLoaded bool
}

// stripe0Entry returns this namespace Object's own Header cache entry. A HardLink
// has its own entry even though file points at the shared backing File runtime.
func (object *runtimeObject) stripe0Entry() *stripeCacheEntry {
	if object == nil {
		return nil
	}
	if object.header.Kind == objectKindFile && object.file != nil {
		return object.file.stripeCache[0]
	}
	return object.stripe0Cache
}

type runtimeFile struct {
	// mu is the Object-scoped lock. Data reads use RLock; mutations and Sync use Lock.
	// stripeCacheMu protects read-through cache insertion while concurrent readers hold RLock.
	mu                      sync.RWMutex
	stripeCacheMu           sync.Mutex
	stripeCacheEntries      uint64
	stripeCacheDataBytes    uint64
	stripeCacheRevision     uint64
	stripeLockSetMu         sync.Mutex
	stripeLockSet           *stripeCacheLockSet
	metricsLockCountChanged func(uint64)
	metricsDispatch         func()
	objectID                shared.ObjectID
	header                  header
	openCount               uint64
	lastDirtyAt             time.Time
	linkCount               uint32 // protected by runtimeFile.mu; counts reachable direct File and HardLink names
	stripeCache             map[uint64]*stripeCacheEntry
	zeroStripeRanges        []stripeRange
}

type stripeRange struct {
	start uint64
	end   uint64
}

type stripeCacheEntry struct {
	data    []byte
	version storage.StripeVersion
	state   stripeCacheState
}

type stripeCacheState uint8

const (
	stripeCacheClean stripeCacheState = iota
	stripeCacheDirty
)

type initializationWarning struct {
	objectID shared.ObjectID
	reason   string
}

// dispatchMetricsEvents drains captured lock-set facts only after the lock-set
// mutex has been released. An active Object lock group further defers Publish.
func (file *runtimeFile) dispatchMetricsEvents() {
	if file == nil || file.metricsDispatch == nil {
		return
	}
	file.metricsDispatch()
}
