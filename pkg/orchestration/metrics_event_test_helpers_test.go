package orchestration

import (
	"context"
	"fmt"
	"testing"

	"github.com/tetsup/flexraid/pkg/metrics"
)

func attachMetricsEventReducerForTest(t *testing.T, layer *Orchestration) {
	t.Helper()
	fileKeys, err := layer.distribution.GetMetricsBootstrapFileKeys(context.Background())
	if err != nil {
		t.Fatal(err)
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

func distributionOperationsForTest(t *testing.T, layer *Orchestration) map[string]metrics.DomainOperationMetrics {
	t.Helper()
	queue, ok := layer.metricsPublisher.(*metrics.EventQueue)
	if !ok {
		t.Fatal("metrics event queue is not attached")
	}
	values, err := queue.GetDomainOperations(metrics.DomainDistribution, "")
	if err != nil {
		t.Fatal(err)
	}
	return values
}

func ioOperationsForTest(t *testing.T, layer *Orchestration, driveIndex int) map[string]metrics.DomainOperationMetrics {
	t.Helper()
	queue, ok := layer.metricsPublisher.(*metrics.EventQueue)
	if !ok {
		t.Fatal("metrics event queue is not attached")
	}
	values, err := queue.GetDomainOperations(metrics.DomainIO, fmt.Sprintf("drive-%d", driveIndex))
	if err != nil {
		t.Fatal(err)
	}
	return values
}
