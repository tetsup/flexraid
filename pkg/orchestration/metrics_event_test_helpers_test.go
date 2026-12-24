package orchestration

import (
	"context"
	"testing"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/storage"
)

func attachMetricsEventReducerForTest(t *testing.T, layer *Orchestration) {
	t.Helper()
	view, err := layer.distribution.GetMetrics(distribution.GetMetricsRequest{Context: context.Background(), IncludeDetails: true})
	if err != nil {
		t.Fatal(err)
	}
	fileKeys := make([]storage.FileKey, 0)
	for _, object := range view.Objects {
		for _, stripe := range object.Stripes {
			fileKeys = append(fileKeys, stripe.RegisteredFileKeys...)
		}
	}
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(fileKeys); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, func(err error) { t.Errorf("metrics reducer: %v", err) })
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	layer.distribution.SetMetricsPublisher(queue)
	if err := layer.SetMetricsPublisher(queue); err != nil {
		t.Fatal(err)
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		queue.Close()
		if err := queue.Wait(context.Background()); err != nil {
			t.Errorf("wait for metrics reducer: %v", err)
		}
	})
}

func waitForMetricsEvents(t *testing.T, layer *Orchestration) {
	t.Helper()
	queue, ok := layer.metricsPublisher.(*metrics.EventQueue)
	if !ok {
		return
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatalf("wait for metrics events: %v", err)
	}
}

func metricsInventorySnapshotForTest(t *testing.T, layer *Orchestration) metrics.MetricsSnapshot {
	t.Helper()
	waitForMetricsEvents(t, layer)
	queue, ok := layer.metricsPublisher.(*metrics.EventQueue)
	if !ok {
		t.Fatal("metrics event queue is not attached")
	}
	snapshot, err := queue.GetSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}
