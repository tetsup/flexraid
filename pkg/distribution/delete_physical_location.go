package distribution

import (
	"context"
	"errors"
	"fmt"
	"os"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

// deletePhysicalLocation removes one physical file and updates every
// Distribution index that refers to it. The caller must hold the matching
// Version lock for the complete operation.
func (d *Distribution) deletePhysicalLocation(ctx context.Context, objectID shared.ObjectID, location chunkLocation) (bool, error) {
	if location.ioIndex < 0 || location.ioIndex >= len(d.ios) {
		return false, fmt.Errorf("invalid I/O index %d for Object %s", location.ioIndex, objectID.String())
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	_, deleteErr := d.ios[location.ioIndex].Delete(physicalio.DeleteRequest{Context: ctx, Key: location.key})
	d.recordChunkOperation("Delete", deleteErr)
	if deleteErr != nil && !errors.Is(deleteErr, os.ErrNotExist) {
		return false, deleteErr
	}

	d.publishPhysicalFileRemoved(location)
	d.mapMu.Lock()
	removedOrphan := d.removeObjectFileLocked(objectID, location)
	if removedOrphan {
		d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false})
	}
	d.mapMu.Unlock()
	return deleteErr == nil, nil
}

func (d *Distribution) removeObjectFileLocked(objectID shared.ObjectID, removed chunkLocation) bool {
	for key := range d.versionKeysByObject[objectID] {
		versions := d.versions[key]
		for versionNo, version := range versions {
			for chunk, location := range version.chunks {
				if location.ioIndex == removed.ioIndex && location.key == removed.key {
					d.enqueueChunkCacheResidency(objectID, key.stripeID, versionNo, chunk, metrics.DistributionChunkCacheVersion, location, false)
					d.enqueueVersionChunk(objectID, key.stripeID, versionNo, chunk, location, false)
					delete(version.chunks, chunk)
					if _, missing := version.missing[chunk]; missing {
						delete(version.missing, chunk)
						d.enqueueVersionMissing(objectID, key.stripeID, versionNo, chunk, false)
					}
					version.recoverable = false
					d.enqueueVersionClassification(objectID, key.stripeID, versionNo, version)
					if current := d.objects[objectID][key.stripeID]; current != nil && current.version == versionNo {
						d.enqueueMetricsEvents(metrics.DistributionStripeClassificationChanged{ObjectID: objectID, StripeID: key.stripeID, Version: versionNo, Present: true, Recoverable: false, Corrupted: true})
					}
				}
			}
			if len(version.chunks) == 0 {
				d.enqueueVersionState(objectID, key.stripeID, versionNo, version, false)
				d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: key.stripeID, Version: versionNo, Present: false})
				delete(versions, versionNo)
			}
		}
		if len(versions) == 0 {
			delete(d.versions, key)
			d.removeVersionKeyLocked(key)
		}
	}
	for stripeID, stripe := range d.objects[objectID] {
		for chunk, location := range stripe.chunks {
			if location.ioIndex == removed.ioIndex && location.key == removed.key {
				d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, false)
				delete(stripe.chunks, chunk)
			}
		}
		if len(stripe.chunks) == 0 {
			d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false})
			d.enqueueStripeClassification(objectID, stripeID, stripe, false)
			delete(d.objects[objectID], stripeID)
		}
	}
	if stripes, exists := d.objects[objectID]; exists && len(stripes) == 0 {
		d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: false})
		delete(d.objects, objectID)
	}
	remaining := d.orphans[objectID][:0]
	removedOrphan := false
	for _, location := range d.orphans[objectID] {
		if location.ioIndex == removed.ioIndex && location.key == removed.key {
			removedOrphan = true
			continue
		}
		remaining = append(remaining, location)
	}
	if len(remaining) == 0 {
		delete(d.orphans, objectID)
	} else {
		d.orphans[objectID] = remaining
	}
	return removedOrphan
}
