package distribution

import (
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
