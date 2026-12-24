package management

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/storage"
)

// initializeMetricsQueue builds the reducer from one complete Distribution
// metadata view before publishing the queue to event producers.
func (layer *Management) initializeMetricsQueue(distributed *distribution.Distribution) error {
	if distributed == nil {
		return fmt.Errorf("Distribution layer is required")
	}
	if layer.metricsQueue != nil {
		return nil
	}
	view, err := distributed.GetMetrics(distribution.GetMetricsRequest{Context: context.Background(), IncludeDetails: true})
	if err != nil {
		return fmt.Errorf("read Distribution detail inventory: %w", err)
	}
	if uint64(len(view.Objects)) != view.Stripes.ObjectCount {
		return fmt.Errorf("Distribution detail inventory is incomplete")
	}
	fileKeys := make([]storage.FileKey, 0)
	for _, object := range view.Objects {
		for _, stripe := range object.Stripes {
			if uint64(len(stripe.RegisteredFileKeys)) != stripe.PresentChunkCount {
				return fmt.Errorf("Distribution detail inventory has incomplete FileKey list")
			}
			fileKeys = append(fileKeys, stripe.RegisteredFileKeys...)
		}
	}
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(fileKeys); err != nil {
		return fmt.Errorf("initialize inventory: %w", err)
	}
	queue, err := metrics.NewEventQueue(inventory, func(queueErr error) {
		slog.Default().Error("Metrics event reducer failed", "error", queueErr)
	})
	if err != nil {
		return err
	}
	layer.metricsInventory = inventory
	layer.metricsQueue = queue
	go queue.Run(context.Background())
	distributed.SetMetricsPublisher(queue)
	return nil
}
