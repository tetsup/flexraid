package distribution

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

var ErrLogicalObjectDeletionNotAllowed = errors.New("logical Object deletion is not allowed on every drive containing the object")

type DeleteObjectRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

type DeleteObjectResponse struct {
	DeletedFiles int
}

type objectDeleteFileKey struct {
	ioIndex int
	key     storage.FileKey
}

type objectDeleteLocation struct {
	location chunkLocation
	current  bool
}

// DeleteObject removes one logically deleted Object as a single work unit.
// It validates all required drives before starting, then deletes invalid data
// before valid chunks. Valid chunks are deleted from the highest StripeID and
// chunk index down to Stripe 0.
func (d *Distribution) DeleteObject(request DeleteObjectRequest) (response DeleteObjectResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		logOperation(d, "DeleteObject", started, err,
			"object_id", request.ObjectID.String(), "deleted_files", response.DeletedFiles)
	}()
	if err = ctx.Err(); err != nil {
		return response, err
	}

	permissions := d.cleanupPermissionStore.Snapshot()
	d.mapMu.Lock()
	locations := make(map[objectDeleteFileKey]objectDeleteLocation)
	currentKeys := make(map[objectDeleteFileKey]struct{})
	for _, stripe := range d.objects[request.ObjectID] {
		for _, location := range stripe.chunks {
			currentKeys[objectDeleteFileKey{ioIndex: location.ioIndex, key: location.key}] = struct{}{}
		}
	}
	for key, versions := range d.versions {
		if key.objectID != request.ObjectID {
			continue
		}
		for _, version := range versions {
			for _, location := range version.chunks {
				identity := objectDeleteFileKey{ioIndex: location.ioIndex, key: location.key}
				_, current := currentKeys[identity]
				locations[identity] = objectDeleteLocation{location: location, current: current}
			}
		}
	}
	for _, location := range d.orphans[request.ObjectID] {
		identity := objectDeleteFileKey{ioIndex: location.ioIndex, key: location.key}
		if _, exists := locations[identity]; !exists {
			locations[identity] = objectDeleteLocation{location: location}
		}
	}
	for _, stripe := range d.objects[request.ObjectID] {
		for _, location := range stripe.chunks {
			identity := objectDeleteFileKey{ioIndex: location.ioIndex, key: location.key}
			if _, exists := locations[identity]; !exists {
				locations[identity] = objectDeleteLocation{location: location, current: true}
			}
		}
	}
	d.mapMu.Unlock()

	work := make([]objectDeleteLocation, 0, len(locations))
	versionSet := make(map[versionIDKey]struct{}, len(locations))
	for _, item := range locations {
		if item.location.ioIndex < 0 || item.location.ioIndex >= len(permissions.Drives) ||
			item.location.ioIndex >= len(d.ios) {
			return response, fmt.Errorf("invalid I/O index %d for Object %s", item.location.ioIndex, request.ObjectID.String())
		}
		if !permissions.Drives[item.location.ioIndex].DeleteLogicalObjectsAllowed {
			return response, fmt.Errorf("%w: I/O index %d", ErrLogicalObjectDeletionNotAllowed, item.location.ioIndex)
		}
		work = append(work, item)
		key := stripeIDKey{objectID: request.ObjectID, stripeID: item.location.key.StripeID}
		versionSet[versionIDKey{stripeIDKey: key, version: item.location.key.StripeVersion}] = struct{}{}
	}

	// Snapshot permissions are intentionally held for this ObjectID work unit.
	// Changes published by Management apply when the next ObjectID is selected.
	sort.Slice(work, func(i, j int) bool {
		a, b := work[i], work[j]
		ka, kb := a.location.key, b.location.key
		phase := func(item objectDeleteLocation) int {
			if item.location.key.StripeID == 0 {
				return 2
			}
			if !item.current {
				return 0
			}
			return 1
		}
		phaseA, phaseB := phase(a), phase(b)
		if phaseA != phaseB {
			return phaseA < phaseB
		}
		if phaseA == 0 {
			if ka.StripeID != kb.StripeID {
				return ka.StripeID > kb.StripeID
			}
			if ka.StripeVersion != kb.StripeVersion {
				return ka.StripeVersion < kb.StripeVersion
			}
		} else if phaseA == 1 && ka.StripeID != kb.StripeID {
			return ka.StripeID > kb.StripeID
		} else if phaseA == 2 && a.current != b.current {
			return !a.current
		}
		if ka.LayoutID.Index != kb.LayoutID.Index {
			return ka.LayoutID.Index > kb.LayoutID.Index
		}
		if ka.LayoutID.Role != kb.LayoutID.Role {
			return ka.LayoutID.Role > kb.LayoutID.Role
		}
		return a.location.ioIndex < b.location.ioIndex
	})

	versionKeys := make([]versionIDKey, 0, len(versionSet))
	for key := range versionSet {
		versionKeys = append(versionKeys, key)
	}
	response.DeletedFiles, err = d.deleteObjectPhysicalData(ctx, request.ObjectID, work, versionKeys)
	if err != nil {
		return response, err
	}
	return response, nil
}
