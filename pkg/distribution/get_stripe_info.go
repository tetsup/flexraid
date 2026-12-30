package distribution

import (
	"context"
	"fmt"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type GetStripeInfoRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
	StripeID storage.StripeID
	// Version requests exact metadata when non-zero. Zero selects the current
	// committed Version as before.
	Version storage.StripeVersion
}

type GetStripeInfoResponse struct {
	Version   storage.StripeVersion
	Layout    Layout
	ChunkSize uint32
}

// GetStripeInfo returns committed Stripe metadata without loading payloads. A non-zero Version requests an exact committed Version and never falls back.
func (d *Distribution) GetStripeInfo(request GetStripeInfoRequest) (response GetStripeInfoResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "GetStripeInfo", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID)
	}()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}
	key := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
	d.mapMu.RLock()
	_, objectFailed := d.failedObjects[request.ObjectID]
	d.mapMu.RUnlock()
	if objectFailed {
		return response, ErrObjectFailed
	}
	unlockStripe, unlockMap := d.lockStripe(key, false)
	defer unlockStripe()
	if _, failed := d.failedObjects[request.ObjectID]; failed {
		unlockMap()
		return response, ErrObjectFailed
	}
	if request.Version != 0 {
		watermark, hasWatermark := d.watermarks[request.ObjectID]
		if !hasWatermark || request.Version > watermark {
			unlockMap()
			err = ErrStripeNotFound
			return GetStripeInfoResponse{}, err
		}
		versions := d.versions[key]
		version := versions[request.Version]
		if version == nil {
			unlockMap()
			err = ErrStripeNotFound
			return GetStripeInfoResponse{}, err
		}
		if !version.recoverable || version.invalid {
			unlockMap()
			err = fmt.Errorf("Stripe %d Version %d is not recoverable: %w", request.StripeID, request.Version, ErrDataCorrupted)
			return GetStripeInfoResponse{}, err
		}
		result := GetStripeInfoResponse{Version: request.Version, Layout: version.method.layout(), ChunkSize: version.chunkSize}
		unlockMap()
		return result, nil
	}
	stripes := d.objects[request.ObjectID]
	if stripes == nil || stripes[request.StripeID] == nil {
		unlockMap()
		err = ErrStripeNotFound
		return GetStripeInfoResponse{}, err
	}
	info := stripes[request.StripeID]
	if info == nil {
		unlockMap()
		err = fmt.Errorf("stripe %d has no selected version: %w", request.StripeID, ErrStripeNotFound)
		return GetStripeInfoResponse{}, err
	}
	result := GetStripeInfoResponse{
		Version:   info.version,
		Layout:    info.method.layout(),
		ChunkSize: info.chunkSize,
	}
	unlockMap()
	return result, nil
}
