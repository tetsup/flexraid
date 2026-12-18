package management

import (
	"context"
	"time"

	"github.com/tetsup/flexraid/pkg/orchestration"
)

type EvictCleanStripeCacheRequest struct {
	Context context.Context
}

type EvictCleanStripeCacheResponse = orchestration.EvictCleanStripeCacheResponse

// EvictCleanStripeCache is an explicit cache-state control for benchmark and
// diagnostic workloads; ordinary POSIX operations never invoke it.
func (layer *Management) EvictCleanStripeCache(request EvictCleanStripeCacheRequest) (response EvictCleanStripeCacheResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("EvictCleanStripeCache", started, err) }()
	orchestrationLayer, err := layer.orchestrationFor(operationNaturePOSIX)
	if err != nil {
		return response, err
	}
	err = layer.runForeground(request.Context, func(ctx context.Context) error {
		response, err = orchestrationLayer.EvictCleanStripeCache(orchestration.EvictCleanStripeCacheRequest{Context: ctx})
		return err
	})
	return response, err
}
