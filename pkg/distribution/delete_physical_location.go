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
	versionKey := versionIDKey{
		stripeIDKey: stripeIDKey{objectID: objectID, stripeID: removed.key.StripeID},
		version:     removed.key.StripeVersion,
	}
	if versions := d.versions[versionKey.stripeIDKey]; versions != nil {
		if version := versions[versionKey.version]; version != nil {
			for chunk, location := range version.chunks {
				if location.ioIndex != removed.ioIndex || location.key != removed.key {
					continue
				}
				d.enqueueChunkCacheResidency(objectID, versionKey.stripeID, versionKey.version, chunk, metrics.DistributionChunkCacheVersion, location, false)
				d.enqueueVersionChunk(objectID, versionKey.stripeID, versionKey.version, chunk, location, false)
				delete(version.chunks, chunk)
				if _, missing := version.missing[chunk]; missing {
					delete(version.missing, chunk)
					d.enqueueVersionMissing(objectID, versionKey.stripeID, versionKey.version, chunk, false)
				}
				version.recoverable = false
				d.enqueueVersionClassification(objectID, versionKey.stripeID, versionKey.version, version)
			}
			if len(version.chunks) == 0 {
				if current := d.objects[objectID][versionKey.stripeID]; current != nil && current.version == versionKey.version {
					d.enqueueMetricsEvents(metrics.DistributionStripeStateChanged{ObjectID: objectID, StripeID: versionKey.stripeID, Version: versionKey.version, Present: true, Corrupted: current.corrupted})
				}
				d.enqueueVersionState(objectID, versionKey.stripeID, versionKey.version, version, false)
				d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: versionKey.stripeID, Version: versionKey.version, Present: false})
				delete(versions, versionKey.version)
				d.removeVersionKeyLocked(versionKey)
			}
		}
		if len(versions) == 0 {
			delete(d.versions, versionKey.stripeIDKey)
		}
	}
	if stripe := d.objects[objectID][versionKey.stripeID]; stripe != nil {
		for chunk, location := range stripe.chunks {
			if location.ioIndex == removed.ioIndex && location.key == removed.key {
				d.enqueueChunkCacheResidency(objectID, versionKey.stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, false)
				delete(stripe.chunks, chunk)
			}
		}
		if len(stripe.chunks) == 0 {
			d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: versionKey.stripeID, Present: false})
			d.enqueueStripeState(objectID, versionKey.stripeID, stripe, false)
			delete(d.objects[objectID], versionKey.stripeID)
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
