package orchestration

import (
	"sync"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type runtimeObject struct {
	header           header
	children         map[string]*runtimeObject
	file             *runtimeFile
	linkTarget       string
	linkTargetLoaded bool
}

type runtimeFile struct {
	// mu is the Object-scoped lock. Data reads use RLock; mutations and Sync use Lock.
	// stripeCacheMu protects read-through cache insertion while concurrent readers hold RLock.
	mu               sync.RWMutex
	stripeCacheMu    sync.Mutex
	objectID         shared.ObjectID
	header           header
	openCount        uint64
	stripeCache      map[uint64]*stripeCacheEntry
	zeroStripeRanges []stripeRange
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
