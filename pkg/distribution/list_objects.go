package distribution

import (
	"context"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type ListObjectsRequest struct{ Context context.Context }
type ListObjectsResponse struct{ ObjectIDs []shared.ObjectID }

func (d *Distribution) ListObjects(request ListObjectsRequest) (response ListObjectsResponse, err error) {
	started := time.Now()
	defer func() { logOperation(d, "ListObjects", started, err, "objects", len(response.ObjectIDs)) }()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}
	d.mapMu.RLock()
	seen := make(map[shared.ObjectID]struct{})
	for id := range d.objects {
		seen[id] = struct{}{}
	}
	for key := range d.versions {
		seen[key.objectID] = struct{}{}
	}
	for id := range d.orphans {
		seen[id] = struct{}{}
	}
	for id := range seen {
		response.ObjectIDs = append(response.ObjectIDs, id)
	}
	d.mapMu.RUnlock()
	sort.Slice(response.ObjectIDs, func(i, j int) bool { return response.ObjectIDs[i].String() < response.ObjectIDs[j].String() })
	return response, nil
}
