package distribution

import (
	"context"
	"fmt"
	"sort"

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
	delete(d.objects, objectID)
	delete(d.watermarks, objectID)
	delete(d.failedObjects, objectID)
	for key := range d.versions {
		if key.objectID == objectID {
			delete(d.versions, key)
		}
	}
	delete(d.orphans, objectID)
	d.cleanupQueue.mu.Lock()
	for candidate := range d.cleanupQueue.pending {
		if candidate.objectID == objectID {
			delete(d.cleanupQueue.pending, candidate)
		}
	}
	for candidate := range d.cleanupQueue.inFlight {
		if candidate.objectID == objectID {
			delete(d.cleanupQueue.inFlight, candidate)
		}
	}
	d.cleanupQueue.mu.Unlock()
	d.mapMu.Unlock()
	return deletedFiles, nil
}
