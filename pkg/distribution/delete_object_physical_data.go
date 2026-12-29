package distribution

import (
	"context"
	"fmt"
	"sort"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

// deleteObjectPhysicalData deletes the supplied locations while holding only
// their single Stripe Version lock. The caller supplies one Version key.
func (d *Distribution) deleteObjectPhysicalData(ctx context.Context, objectID shared.ObjectID, work []objectDeleteLocation, versionKeys []versionIDKey) (int, error) {
	sort.Slice(versionKeys, func(i, j int) bool {
		left, right := versionKeys[i], versionKeys[j]
		if left.stripeID != right.stripeID {
			return left.stripeID < right.stripeID
		}
		return left.version < right.version
	})
	if len(versionKeys) > 1 {
		return 0, fmt.Errorf("Object cleanup unit contains %d Stripe Versions; want exactly one", len(versionKeys))
	}
	var unlock func()
	if len(versionKeys) == 1 {
		key := versionKeys[0]
		unlock = d.lockVersion(key.stripeIDKey, key.version, true)
	}
	defer func() {
		if unlock != nil {
			unlock()
		}
		d.publishObjectMetrics()
	}()

	deletedFiles := 0
	for _, item := range work {
		if err := ctx.Err(); err != nil {
			return deletedFiles, err
		}
		deleted, err := d.deletePhysicalLocation(ctx, objectID, item.location)
		if err != nil {
			return deletedFiles, fmt.Errorf("delete Object %s physical file on I/O %d: %w", objectID.String(), item.location.ioIndex, err)
		}
		if deleted {
			deletedFiles++
		}
	}
	return deletedFiles, nil
}

func (d *Distribution) hasObjectDeleteLocations(objectID shared.ObjectID) bool {
	d.mapMu.RLock()
	defer d.mapMu.RUnlock()
	return len(d.objects[objectID]) != 0 || len(d.versionKeysByObject[objectID]) != 0 || len(d.orphans[objectID]) != 0
}

// finalizeDeletedObject releases non-file metadata only after every physical
// location for the Object has been removed by version-scoped work units.
func (d *Distribution) finalizeDeletedObject(objectID shared.ObjectID) {
	d.mapMu.Lock()
	if _, exists := d.objects[objectID]; exists {
		d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: false})
	}
	for stripeID, stripe := range d.objects[objectID] {
		for chunk, location := range stripe.chunks {
			d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, false)
		}
		d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false})
		d.enqueueStripeState(objectID, stripeID, stripe, false)
	}
	delete(d.objects, objectID)
	delete(d.watermarks, objectID)
	delete(d.failedObjects, objectID)
	stripeKeys := make(map[stripeIDKey]struct{})
	for versionKey := range d.versionKeysByObject[objectID] {
		stripeKeys[versionKey.stripeIDKey] = struct{}{}
		if version := d.versions[versionKey.stripeIDKey][versionKey.version]; version != nil {
			for chunk, location := range version.chunks {
				d.enqueueChunkCacheResidency(objectID, versionKey.stripeID, versionKey.version, chunk, metrics.DistributionChunkCacheVersion, location, false)
			}
			d.enqueueVersionState(objectID, versionKey.stripeID, versionKey.version, version, false)
			d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: versionKey.stripeID, Version: versionKey.version, Present: false})
		}
	}
	for key := range stripeKeys {
		delete(d.versions, key)
	}
	delete(d.versionKeysByObject, objectID)
	for _, location := range d.orphans[objectID] {
		d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false})
	}
	delete(d.orphans, objectID)
	d.mapMu.Unlock()
}
