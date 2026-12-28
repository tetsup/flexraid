package management

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/storage"
)

// initializeMetricsQueue starts the shared reducer immediately and seeds physical
// inventory events when Distribution becomes available during initialization.
func (layer *Management) initializeMetricsQueue(distributed *distribution.Distribution) error {
	if layer.metricsQueue == nil {
		inventory := metrics.NewInventory()
		if err := inventory.Initialize(nil); err != nil {
			return fmt.Errorf("initialize empty Metrics inventory: %w", err)
		}
		queue, err := metrics.NewEventQueue(inventory, func(queueErr error) { slog.Default().Error("Metrics event reducer failed", "error", queueErr) })
		if err != nil {
			return err
		}
		layer.metricsInventory = inventory
		layer.metricsQueue = queue
		go queue.Run(context.Background())
	}
	if distributed != nil && !layer.metricsDistributionInitialized {
		initialFileKeys, err := distributed.GetMetricsBootstrapFileKeys(context.Background())
		if err != nil {
			return fmt.Errorf("read Distribution bootstrap FileKeys: %w", err)
		}
		fileKeys := make(map[storage.FileKey]struct{}, len(initialFileKeys))
		for _, key := range initialFileKeys {
			fileKeys[key] = struct{}{}
		}
		for key := range fileKeys {
			if err := layer.metricsQueue.Publish(context.Background(), metrics.PhysicalFileCreated{FileKey: key}); err != nil {
				return fmt.Errorf("seed physical FileKey: %w", err)
			}
		}
		distributed.SetMetricsPublisher(layer.metricsQueue)
		layer.metricsDistributionInitialized = true
	}
	for index, ioLayer := range layer.ios {
		if ioLayer == nil {
			continue
		}
		driveID := fmt.Sprintf("drive-%d", index)
		if index < len(layer.driveOrder) {
			driveID = layer.driveOrder[index]
		}
		ioLayer.SetMetricsPublisher(layer.metricsQueue, driveID)
	}
	if err := layer.metricsQueue.WaitIdle(context.Background()); err != nil {
		return fmt.Errorf("apply initial layer Metrics events: %w", err)
	}
	return nil
}
