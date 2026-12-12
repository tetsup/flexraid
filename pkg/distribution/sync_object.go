package distribution

import (
	"context"
	"fmt"
	"sort"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type SyncObjectRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

type SyncObjectResponse struct{ SyncedChunks uint32 }

// SyncObject synchronizes selected physical chunks without loading their payloads.
func (d *Distribution) SyncObject(request SyncObjectRequest) (response SyncObjectResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		logOperation(d, "SyncObject", started, err, "object_id", request.ObjectID.String(), "synced_chunks", response.SyncedChunks)
	}()
	if err = ctx.Err(); err != nil {
		return response, err
	}

	d.mapMu.RLock()
	ids := make([]int, 0, len(d.objects[request.ObjectID]))
	for id := range d.objects[request.ObjectID] {
		ids = append(ids, int(id))
	}
	d.mapMu.RUnlock()
	sort.Slice(ids, func(i, j int) bool {
		if ids[i] == 0 {
			return false
		}
		if ids[j] == 0 {
			return true
		}
		return ids[i] < ids[j]
	})

	for _, rawID := range ids {
		if err = ctx.Err(); err != nil {
			return response, err
		}
		key := stripeIDKey{objectID: request.ObjectID, stripeID: storage.StripeID(rawID)}
		unlockStripe, unlockMap := d.lockStripe(key, false)
		info := d.objects[request.ObjectID][key.stripeID]
		if info == nil {
			unlockMap()
			unlockStripe()
			continue
		}
		versionNo := info.version
		unlockMap()
		unlockVersion := d.lockVersion(key, versionNo, false)
		d.mapMu.RLock()
		current := d.objects[request.ObjectID][key.stripeID]
		if current == nil || current.version != versionNo {
			d.mapMu.RUnlock()
			unlockVersion()
			unlockStripe()
			continue
		}
		locations := make([]chunkLocation, 0, len(current.chunks))
		for _, location := range current.chunks {
			locations = append(locations, location)
		}
		d.mapMu.RUnlock()

		for _, location := range locations {
			if err = ctx.Err(); err != nil {
				unlockVersion()
				unlockStripe()
				return response, err
			}
			if location.ioIndex < 0 || location.ioIndex >= len(d.ios) {
				unlockVersion()
				unlockStripe()
				return response, fmt.Errorf("stripe %d has invalid I/O index %d", rawID, location.ioIndex)
			}
			_, syncErr := d.ios[location.ioIndex].Sync(physicalio.SyncRequest{Context: ctx, Key: location.key})
			d.recordChunkOperation("Sync", syncErr)
			if err = syncErr; err != nil {
				if d.logger != nil {
					d.logger.Error("stripe synchronization failed", "object_id", request.ObjectID.String(), "stripe_id", rawID, "io_index", location.ioIndex, "error", err)
				}
				unlockVersion()
				unlockStripe()
				return response, fmt.Errorf("sync stripe %d on I/O %d: %w", rawID, location.ioIndex, err)
			}
			response.SyncedChunks++
		}
		unlockVersion()
		unlockStripe()
	}
	return response, nil
}
