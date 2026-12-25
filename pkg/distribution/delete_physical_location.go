package distribution

import (
	"context"
	"errors"
	"fmt"
	"os"

	physicalio "github.com/tetsup/flexraid/pkg/io"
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

	d.publishPhysicalFileRemoved(ctx, location)
	d.mapMu.Lock()
	d.removeObjectFileLocked(objectID, location)
	d.captureObjectMetricsLocked(objectID)
	d.mapMu.Unlock()
	return deleteErr == nil, nil
}

func (d *Distribution) removeObjectFileLocked(objectID shared.ObjectID, removed chunkLocation) {
	for key := range d.versionKeysByObject[objectID] {
		versions := d.versions[key]
		for versionNo, version := range versions {
			for chunk, location := range version.chunks {
				if location.ioIndex == removed.ioIndex && location.key == removed.key {
					delete(version.chunks, chunk)
					delete(version.missing, chunk)
					version.recoverable = false
				}
			}
			if len(version.chunks) == 0 {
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
				delete(stripe.chunks, chunk)
			}
		}
		if len(stripe.chunks) == 0 {
			delete(d.objects[objectID], stripeID)
		}
	}
	remaining := d.orphans[objectID][:0]
	for _, location := range d.orphans[objectID] {
		if location.ioIndex != removed.ioIndex || location.key != removed.key {
			remaining = append(remaining, location)
		}
	}
	if len(remaining) == 0 {
		delete(d.orphans, objectID)
	} else {
		d.orphans[objectID] = remaining
	}
}
