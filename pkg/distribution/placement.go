package distribution

import (
	"context"
	"fmt"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type StripeIOIndexesRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
	StripeID storage.StripeID
}
type StripeIOIndexesResponse struct{ IOIndexes []int }

// [DistributionStripePlacementRead]
// StripeIOIndexes returns persisted physical I/O indexes in logical chunk order,
// with parity last. The returned slice contains only the devices used by the stripe.
func (d *Distribution) StripeIOIndexes(request StripeIOIndexesRequest) (StripeIOIndexesResponse, error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return StripeIOIndexesResponse{}, err
	}
	key := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
	unlockStripe, unlockMap := d.lockStripe(key, false)
	defer unlockStripe()
	stripes := d.objects[request.ObjectID]
	if stripes == nil || stripes[request.StripeID] == nil {
		unlockMap()
		return StripeIOIndexesResponse{}, ErrStripeNotFound
	}
	info := stripes[request.StripeID]
	indexes := make([]int, 0, len(info.chunks))
	for _, no := range expectedChunkNos(info.method) {
		location, exists := info.chunks[no]
		if !exists {
			unlockMap()
			return StripeIOIndexesResponse{}, fmt.Errorf("stripe %d has no placement for chunk %d", request.StripeID, no)
		}
		indexes = append(indexes, location.ioIndex)
	}
	unlockMap()
	return StripeIOIndexesResponse{IOIndexes: indexes}, nil
}
