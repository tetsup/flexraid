package distribution

import (
	"context"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type ListObjectPhysicalVersionsRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

type PhysicalVersionLocation struct {
	IOIndex   int
	Key       storage.FileKey
	SizeBytes uint64
	Orphan    bool
}

type PhysicalVersionInfo struct {
	StripeID    storage.StripeID
	Version     storage.StripeVersion
	Layout      Layout
	ChunkSize   uint32
	Invalid     bool
	Recoverable bool
	Locations   []PhysicalVersionLocation
}

type ListObjectPhysicalVersionsResponse struct {
	Versions []PhysicalVersionInfo
}

// ListObjectPhysicalVersions returns a physical metadata snapshot. It does
// not select a logical Version or decide whether any location is eligible for
// cleanup; the caller owns those decisions and must hold the Object lock.
func (d *Distribution) ListObjectPhysicalVersions(request ListObjectPhysicalVersionsRequest) (response ListObjectPhysicalVersionsResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "ListObjectPhysicalVersions", started, err, "object_id", request.ObjectID.String(), "versions", len(response.Versions))
	}()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}

	type identity struct {
		stripeID storage.StripeID
		version  storage.StripeVersion
	}
	versions := make(map[identity]*PhysicalVersionInfo)
	d.mapMu.RLock()
	for key, stripeVersions := range d.versions {
		if key.objectID != request.ObjectID {
			continue
		}
		for versionNo, version := range stripeVersions {
			item := &PhysicalVersionInfo{
				StripeID: key.stripeID, Version: versionNo, Layout: version.method.layout(),
				ChunkSize: version.chunkSize, Invalid: version.invalid, Recoverable: version.recoverable,
			}
			for _, location := range version.chunks {
				item.Locations = append(item.Locations, PhysicalVersionLocation{
					IOIndex: location.ioIndex, Key: location.key, SizeBytes: location.sizeBytes,
				})
			}
			versions[identity{stripeID: key.stripeID, version: versionNo}] = item
		}
	}
	for _, location := range d.orphans[request.ObjectID] {
		key := identity{stripeID: location.key.StripeID, version: location.key.StripeVersion}
		item := versions[key]
		if item == nil {
			item = &PhysicalVersionInfo{StripeID: key.stripeID, Version: key.version, Invalid: true}
			versions[key] = item
		}
		item.Locations = append(item.Locations, PhysicalVersionLocation{
			IOIndex: location.ioIndex, Key: location.key, SizeBytes: location.sizeBytes, Orphan: true,
		})
	}
	d.mapMu.RUnlock()

	for _, item := range versions {
		sort.Slice(item.Locations, func(i, j int) bool {
			if item.Locations[i].IOIndex != item.Locations[j].IOIndex {
				return item.Locations[i].IOIndex < item.Locations[j].IOIndex
			}
			if item.Locations[i].Key.LayoutID.Type != item.Locations[j].Key.LayoutID.Type {
				return item.Locations[i].Key.LayoutID.Type < item.Locations[j].Key.LayoutID.Type
			}
			if item.Locations[i].Key.LayoutID.Role != item.Locations[j].Key.LayoutID.Role {
				return item.Locations[i].Key.LayoutID.Role < item.Locations[j].Key.LayoutID.Role
			}
			return item.Locations[i].Key.LayoutID.Index < item.Locations[j].Key.LayoutID.Index
		})
		response.Versions = append(response.Versions, *item)
	}
	sort.Slice(response.Versions, func(i, j int) bool {
		if response.Versions[i].StripeID != response.Versions[j].StripeID {
			return response.Versions[i].StripeID < response.Versions[j].StripeID
		}
		return response.Versions[i].Version < response.Versions[j].Version
	})
	return response, nil
}
