package distribution

import (
	"context"
	"fmt"
	"sort"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

// deleteObjectPhysicalData owns the Version locks for one Object deletion.
// It retains them across physical deletion, per-file index updates, and the
// final removal of all remaining Distribution metadata for the Object.
func (d *Distribution) deleteObjectPhysicalData(ctx context.Context, objectID shared.ObjectID, work []objectDeleteLocation, versionKeys []versionIDKey) (int, error) {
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
		for index := len(versionUnlocks) - 1; index >= 0; index-- {
			versionUnlocks[index]()
		}
		d.publishObjectMetrics()
	}()
	for _, key := range versionKeys {
		versionUnlocks = append(versionUnlocks, d.lockVersion(key.stripeIDKey, key.version, true))
	}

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

	d.mapMu.Lock()
	if _, exists := d.objects[objectID]; exists {
		d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: false})
	}
	for stripeID, stripe := range d.objects[objectID] {
		for chunk, location := range stripe.chunks {
			d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, false)
		}
		d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false})
		d.enqueueStripeClassification(objectID, stripeID, stripe, false)
	}
	delete(d.objects, objectID)
	delete(d.watermarks, objectID)
	delete(d.failedObjects, objectID)
	for key := range d.versionKeysByObject[objectID] {
		for versionID, version := range d.versions[key] {
			for chunk, location := range version.chunks {
				d.enqueueChunkCacheResidency(objectID, key.stripeID, versionID, chunk, metrics.DistributionChunkCacheVersion, location, false)
			}
			d.enqueueVersionState(objectID, key.stripeID, versionID, version, false)
			d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: key.stripeID, Version: versionID, Present: false})
		}
		delete(d.versions, key)
	}
	delete(d.versionKeysByObject, objectID)
	for _, location := range d.orphans[objectID] {
		d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false})
	}
	delete(d.orphans, objectID)
	d.mapMu.Unlock()
	return deletedFiles, nil
}
