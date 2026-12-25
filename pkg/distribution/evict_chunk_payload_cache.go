package distribution

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type EvictChunkPayloadCacheRequest struct {
	Context context.Context
}

type EvictChunkPayloadCacheResponse struct {
	EvictedEntries uint64
	EvictedBytes   uint64
}

// EvictChunkPayloadCache drops decoded chunk payloads while preserving the
// Distribution's stripe/version metadata and physical chunk locations.
func (d *Distribution) EvictChunkPayloadCache(request EvictChunkPayloadCacheRequest) (response EvictChunkPayloadCacheResponse, err error) {
	started := time.Now()
	defer func() { logOperation(d, "EvictChunkPayloadCache", started, err) }()
	if request.Context == nil {
		return response, errors.New("chunk cache eviction context is required")
	}
	if err := request.Context.Err(); err != nil {
		return response, err
	}

	d.mapMu.RLock()
	keys := make(map[stripeIDKey]struct{}, len(d.objects)+len(d.versions))
	versionKeys := make([]versionIDKey, 0, len(d.versions))
	for objectID, stripes := range d.objects {
		for stripeID := range stripes {
			keys[stripeIDKey{objectID: objectID, stripeID: stripeID}] = struct{}{}
		}
	}
	for key, versions := range d.versions {
		keys[key] = struct{}{}
		for version := range versions {
			versionKeys = append(versionKeys, versionIDKey{stripeIDKey: key, version: version})
		}
	}
	d.mapMu.RUnlock()
	ordered := make([]stripeIDKey, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].objectID != ordered[j].objectID {
			return ordered[i].objectID.String() < ordered[j].objectID.String()
		}
		return ordered[i].stripeID < ordered[j].stripeID
	})

	unlocks := make([]func(), 0, len(ordered))
	defer func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}()
	for _, key := range ordered {
		if err := request.Context.Err(); err != nil {
			return response, err
		}
		unlockStripe, unlockMap := d.lockStripe(key, true)
		unlockMap()
		unlocks = append(unlocks, unlockStripe)
	}
	sort.Slice(versionKeys, func(i, j int) bool {
		left, right := versionKeys[i], versionKeys[j]
		if left.objectID != right.objectID {
			return left.objectID.String() < right.objectID.String()
		}
		if left.stripeID != right.stripeID {
			return left.stripeID < right.stripeID
		}
		return left.version < right.version
	})
	versionUnlocks := make([]func(), 0, len(versionKeys))
	defer func() {
		for i := len(versionUnlocks) - 1; i >= 0; i-- {
			versionUnlocks[i]()
		}
		d.publishObjectMetrics()
	}()
	for _, key := range versionKeys {
		if err := request.Context.Err(); err != nil {
			return response, err
		}
		versionUnlocks = append(versionUnlocks, d.lockVersion(key.stripeIDKey, key.version, true))
	}

	d.mapMu.Lock()
	for _, stripes := range d.objects {
		for _, stripe := range stripes {
			for no, location := range stripe.chunks {
				if location.data == nil {
					continue
				}
				response.EvictedEntries++
				response.EvictedBytes += uint64(len(location.data))
				location.data = nil
				stripe.chunks[no] = location
			}
		}
	}
	for _, versions := range d.versions {
		for _, version := range versions {
			for no, location := range version.chunks {
				if location.data == nil {
					continue
				}
				response.EvictedEntries++
				response.EvictedBytes += uint64(len(location.data))
				location.data = nil
				version.chunks[no] = location
			}
		}
	}
	objectIDs := make(map[shared.ObjectID]struct{})
	for objectID := range d.objects {
		objectIDs[objectID] = struct{}{}
	}
	for objectID := range d.versionKeysByObject {
		objectIDs[objectID] = struct{}{}
	}
	for objectID := range objectIDs {
		d.captureObjectMetricsLocked(objectID)
	}
	d.mapMu.Unlock()
	return response, nil
}
