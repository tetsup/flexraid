package orchestration

import (
	"context"
	"sort"
	"testing"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func writeCommittedStripesForTest(t *testing.T, layer *distribution.Distribution, objectID shared.ObjectID, version storage.StripeVersion, requests ...distribution.WriteStripeRequest) {
	t.Helper()
	byID := make(map[storage.StripeID]distribution.WriteStripeRequest, len(requests))
	ids := make([]storage.StripeID, 0, len(requests))
	for _, request := range requests {
		if request.ObjectID != objectID {
			t.Fatalf("fixture Stripe %d belongs to Object %s, want %s", request.StripeID, request.ObjectID, objectID)
		}
		if _, exists := byID[request.StripeID]; exists {
			t.Fatalf("duplicate fixture Stripe %d", request.StripeID)
		}
		byID[request.StripeID] = request
		ids = append(ids, request.StripeID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	_, err := layer.WriteStripeSet(distribution.WriteStripeSetRequest{
		Context: context.Background(), ObjectID: objectID, Version: version, StripeIDs: ids,
		LoadStripe: func(_ context.Context, stripeID storage.StripeID) (distribution.WriteStripeRequest, error) {
			return byID[stripeID], nil
		},
	})
	if err != nil {
		t.Fatalf("write fixture Object %s Version %d: %v", objectID, version, err)
	}
}

func selectedStripeWriteRequestForTest(t *testing.T, layer *distribution.Distribution, objectID shared.ObjectID, stripeID storage.StripeID) distribution.WriteStripeRequest {
	t.Helper()
	ctx := context.Background()
	info, err := layer.GetStripeInfo(distribution.GetStripeInfoRequest{Context: ctx, ObjectID: objectID, StripeID: stripeID})
	if err != nil {
		t.Fatalf("get fixture Stripe %d info: %v", stripeID, err)
	}
	read, err := layer.ReadStripe(distribution.ReadStripeRequest{Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: info.ChunkSize})
	if err != nil {
		t.Fatalf("read fixture Stripe %d: %v", stripeID, err)
	}
	placement, err := layer.StripeIOIndexes(distribution.StripeIOIndexesRequest{Context: ctx, ObjectID: objectID, StripeID: stripeID})
	if err != nil {
		t.Fatalf("get fixture Stripe %d placement: %v", stripeID, err)
	}
	return distribution.WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: stripeID, ChunkSize: info.ChunkSize,
		Layout: info.Layout, IOIndexes: placement.IOIndexes, Data: read.Data,
	}
}
