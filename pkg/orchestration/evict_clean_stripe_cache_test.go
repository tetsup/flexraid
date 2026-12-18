package orchestration

import (
	"context"
	"testing"
)

func TestEvictCleanStripeCachePreservesStripeZeroAndEvictsOtherStripes(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "cache-eviction", Mode: 0600})
	if err != nil {
		t.Fatal(err)
	}
	file := fixture.layer.objects[created.ObjectID].file
	file.stripeCache[1] = &stripeCacheEntry{data: make([]byte, 4096), state: stripeCacheClean}
	file.stripeCache[2] = &stripeCacheEntry{data: make([]byte, 2048), state: stripeCacheClean}

	got, err := fixture.layer.EvictCleanStripeCache(EvictCleanStripeCacheRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if got.EvictedEntries != 2 || got.EvictedBytes != 6144 {
		t.Fatalf("eviction result = %+v, want 2 entries / 6144 bytes", got)
	}
	if file.stripeCache[0] == nil {
		t.Fatal("eviction removed the mandatory Stripe 0 cache")
	}
	if len(file.stripeCache) != 1 {
		t.Fatalf("remaining Stripe cache entries = %d, want only Stripe 0", len(file.stripeCache))
	}
}

func TestEvictCleanStripeCacheRejectsDirtyEntriesWithoutPartialEviction(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "dirty-cache", Mode: 0600})
	if err != nil {
		t.Fatal(err)
	}
	file := fixture.layer.objects[created.ObjectID].file
	file.stripeCache[1] = &stripeCacheEntry{data: []byte("clean"), state: stripeCacheClean}
	file.stripeCache[2] = &stripeCacheEntry{data: []byte("dirty"), state: stripeCacheDirty}

	if _, err := fixture.layer.EvictCleanStripeCache(EvictCleanStripeCacheRequest{Context: context.Background()}); err == nil {
		t.Fatal("cache eviction succeeded with a Dirty Stripe")
	}
	if file.stripeCache[0] == nil || file.stripeCache[1] == nil || file.stripeCache[2] == nil {
		t.Fatal("failed cache eviction partially changed the cache")
	}
}
