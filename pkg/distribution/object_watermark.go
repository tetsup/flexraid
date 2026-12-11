package distribution

import (
	"context"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type ObjectWatermarkRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

type ObjectWatermarkResponse struct {
	Version storage.StripeVersion
}

// ObjectWatermark returns the committed Stripe 0 Version for an Object.
func (d *Distribution) ObjectWatermark(request ObjectWatermarkRequest) (ObjectWatermarkResponse, error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ObjectWatermarkResponse{}, err
	}
	d.mapMu.RLock()
	_, objectFailed := d.failedObjects[request.ObjectID]
	d.mapMu.RUnlock()
	if objectFailed {
		return ObjectWatermarkResponse{}, ErrObjectFailed
	}
	unlockStripe, unlockMap := d.lockStripe(stripeIDKey{objectID: request.ObjectID, stripeID: 0}, false)
	if _, failed := d.failedObjects[request.ObjectID]; failed {
		unlockMap()
		unlockStripe()
		return ObjectWatermarkResponse{}, ErrObjectFailed
	}
	watermark, exists := d.watermarks[request.ObjectID]
	unlockMap()
	unlockStripe()
	if !exists {
		return ObjectWatermarkResponse{}, ErrStripeNotFound
	}
	return ObjectWatermarkResponse{Version: watermark}, nil
}
