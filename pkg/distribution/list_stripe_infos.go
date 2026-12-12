package distribution

import (
	"context"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type StripeInfo struct {
	StripeID  storage.StripeID
	Version   storage.StripeVersion
	Layout    Layout
	ChunkSize uint32
}

type ListStripeInfosRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

type ListStripeInfosResponse struct {
	Stripes []StripeInfo
}

// ListStripeInfos returns selected-version metadata without loading Stripe payloads.
func (d *Distribution) ListStripeInfos(request ListStripeInfosRequest) (response ListStripeInfosResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "ListStripeInfos", started, err, "object_id", request.ObjectID.String(), "stripes", len(response.Stripes))
	}()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}
	d.mapMu.RLock()
	if _, failed := d.failedObjects[request.ObjectID]; failed {
		d.mapMu.RUnlock()
		return response, ErrObjectFailed
	}
	for id, info := range d.objects[request.ObjectID] {
		if info != nil {
			response.Stripes = append(response.Stripes, StripeInfo{StripeID: id, Version: info.version, Layout: info.method.layout(), ChunkSize: info.chunkSize})
		}
	}
	d.mapMu.RUnlock()
	sort.Slice(response.Stripes, func(i, j int) bool { return response.Stripes[i].StripeID < response.Stripes[j].StripeID })
	return response, nil
}
