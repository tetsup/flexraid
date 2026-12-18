package management

import (
	"context"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/orchestration"
)

func startReadyCacheTestManagement(t *testing.T, layer *Management) {
	t.Helper()
	layer.scheduler = NewSchedulerWithLifecycleHooks(
		InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
		BackgroundTaskFunc(layer.nextBackgroundUnit),
		layer.lifecycleHooks(),
	)
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := layer.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := layer.Stop(stopCtx); err != nil {
			t.Errorf("stop Management: %v", err)
		}
	})
}

func TestManagementEvictCleanStripeCacheUsesOrchestration(t *testing.T) {
	layer, rootID := newPublicAPIContractManagement(t)
	startReadyCacheTestManagement(t, layer)
	_, err := layer.Create(orchestration.CreateRequest{Context: context.Background(), ParentID: rootID, Name: "cache-control", Mode: 0600})
	if err != nil {
		t.Fatal(err)
	}
	response, err := layer.EvictCleanStripeCache(EvictCleanStripeCacheRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if response.EvictedEntries != 0 {
		t.Fatalf("evicted entries = %d, want 0 for a new file with only Stripe 0 cached", response.EvictedEntries)
	}
}
