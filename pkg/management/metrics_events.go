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
	if distributed == nil || layer.metricsDistributionInitialized {
		return nil
	}

	view, err := distributed.GetMetrics(distribution.GetMetricsRequest{Context: context.Background(), IncludeDetails: true})
	if err != nil {
		return fmt.Errorf("read Distribution detail inventory: %w", err)
	}
	fileKeys := make(map[storage.FileKey]struct{})
	for _, object := range view.Objects {
		for _, stripe := range object.Stripes {
			if uint64(len(stripe.RegisteredFileKeys)) != stripe.PresentChunkCount {
				return fmt.Errorf("Distribution detail inventory has incomplete FileKey list")
			}
			for _, key := range stripe.RegisteredFileKeys {
				fileKeys[key] = struct{}{}
			}
		}
	}
	for key := range fileKeys {
		if err := layer.metricsQueue.Publish(context.Background(), metrics.PhysicalFileCreated{FileKey: key}); err != nil {
			return fmt.Errorf("seed physical FileKey: %w", err)
		}
	}
	distributed.SetMetricsPublisher(layer.metricsQueue)
	for index, ioLayer := range layer.ios {
		driveID := fmt.Sprintf("drive-%d", index)
		if index < len(layer.driveOrder) {
			driveID = layer.driveOrder[index]
		}
		ioLayer.SetMetricsPublisher(layer.metricsQueue, driveID)
	}
	if err := layer.metricsQueue.WaitIdle(context.Background()); err != nil {
		return fmt.Errorf("apply initial layer Metrics events: %w", err)
	}
	layer.metricsDistributionInitialized = true
	return nil
}
