package distribution

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type CleanupMethod uint8

const (
	CleanupMethodDeleteOldVersion CleanupMethod = iota + 1
	CleanupMethodPreserveAbnormal
)

type CleanupPhysicalVersionRequest struct {
	Context  context.Context
	IOIndex  int
	ObjectID shared.ObjectID
	StripeID storage.StripeID
	Version  storage.StripeVersion
	Method   CleanupMethod
}

type CleanupPhysicalVersionResponse struct {
	FilesProcessed int
}

// CleanupPhysicalVersion executes an explicit physical operation. It does not
// classify the Version or check drive policy; Orchestration owns both decisions.
func (d *Distribution) CleanupPhysicalVersion(request CleanupPhysicalVersionRequest) (response CleanupPhysicalVersionResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		logOperation(d, "CleanupPhysicalVersion", started, err,
			"io_index", request.IOIndex, "object_id", request.ObjectID.String(),
			"stripe_id", request.StripeID, "version", request.Version,
			"method", request.Method, "files_processed", response.FilesProcessed)
	}()
	if request.IOIndex < 0 || request.IOIndex >= len(d.ios) {
		return response, fmt.Errorf("I/O index %d out of range", request.IOIndex)
	}
	if request.Method != CleanupMethodDeleteOldVersion && request.Method != CleanupMethodPreserveAbnormal {
		return response, fmt.Errorf("unsupported cleanup method %d", request.Method)
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}

	stripeKey := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
	versionKey := versionIDKey{stripeIDKey: stripeKey, version: request.Version}
	unlockVersion := d.lockVersion(stripeKey, request.Version, true)
	defer func() {
		unlockVersion()
		d.publishObjectMetrics()
	}()

	d.mapMu.RLock()
	locations := d.cleanupLocationsLocked(versionKey, request.IOIndex)
	d.mapMu.RUnlock()
	if len(locations) == 0 {
		return response, nil
	}
	for _, location := range locations {
		if err = ctx.Err(); err != nil {
			return response, err
		}
		if request.Method == CleanupMethodDeleteOldVersion {
			_, err = d.ios[request.IOIndex].Delete(physicalio.DeleteRequest{Context: ctx, Key: location.key})
			d.recordChunkOperation("Delete", err)
			if errors.Is(err, os.ErrNotExist) {
				err = nil
			}
		} else {
			_, err = d.ios[request.IOIndex].Preserve(physicalio.PreserveRequest{Context: ctx, Key: location.key})
			d.recordChunkOperation("Preserve", err)
		}
		if err != nil {
			return response, err
		}
		response.FilesProcessed++
		if request.Method == CleanupMethodDeleteOldVersion {
			d.publishPhysicalFileRemoved(location)
		}
		d.mapMu.Lock()
		removedOrphan := d.removePhysicalCleanupLocationLocked(versionKey, location)
		if removedOrphan {
			d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false})
		}
		d.mapMu.Unlock()
	}
	return response, nil
}

// cleanupLocationsLocked returns exact locations for one Version and Drive.
// The caller must hold mapMu, and the Version lock must already be held.
func (d *Distribution) cleanupLocationsLocked(versionKey versionIDKey, ioIndex int) []chunkLocation {
	var result []chunkLocation
	if versions := d.versions[versionKey.stripeIDKey]; versions != nil {
		if version := versions[versionKey.version]; version != nil {
			for number, location := range version.chunks {
				if location.ioIndex == ioIndex {
					_, location.missing = version.missing[number]
					result = append(result, location)
				}
			}
		}
	}
	for _, location := range d.orphans[versionKey.objectID] {
		if location.ioIndex == ioIndex && location.key.StripeID == versionKey.stripeID && location.key.StripeVersion == versionKey.version {
			result = append(result, location)
		}
	}
	return result
}

func (d *Distribution) removePhysicalCleanupLocationLocked(versionKey versionIDKey, location chunkLocation) bool {
	if versions := d.versions[versionKey.stripeIDKey]; versions != nil {
		if version := versions[versionKey.version]; version != nil {
			for number, existing := range version.chunks {
				if existing.ioIndex == location.ioIndex && existing.key == location.key {
					d.enqueueChunkCacheResidency(versionKey.objectID, versionKey.stripeID, versionKey.version, number, metrics.DistributionChunkCacheVersion, existing, false)
					d.enqueueVersionChunk(versionKey.objectID, versionKey.stripeID, versionKey.version, number, existing, false)
					delete(version.chunks, number)
					if _, missing := version.missing[number]; missing {
						delete(version.missing, number)
						d.enqueueVersionMissing(versionKey.objectID, versionKey.stripeID, versionKey.version, number, false)
					}
				}
			}
			if len(version.chunks) == 0 {
				if current := d.objects[versionKey.objectID][versionKey.stripeID]; current != nil && current.version == versionKey.version {
					d.enqueueMetricsEvents(metrics.DistributionStripeClassificationChanged{ObjectID: versionKey.objectID, StripeID: versionKey.stripeID, Version: versionKey.version, Present: true, Recoverable: false, Corrupted: true})
				}
				d.enqueueVersionState(versionKey.objectID, versionKey.stripeID, versionKey.version, version, false)
				d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: versionKey.objectID, StripeID: versionKey.stripeID, Version: versionKey.version, Present: false})
				delete(versions, versionKey.version)
			}
		}
		if len(versions) == 0 {
			delete(d.versions, versionKey.stripeIDKey)
			d.removeVersionKeyLocked(versionKey.stripeIDKey)
		}
	}
	remaining := d.orphans[versionKey.objectID][:0]
	removedOrphan := false
	for _, existing := range d.orphans[versionKey.objectID] {
		if existing.ioIndex == location.ioIndex && existing.key == location.key {
			removedOrphan = true
			continue
		}
		remaining = append(remaining, existing)
	}
	if len(remaining) == 0 {
		delete(d.orphans, versionKey.objectID)
	} else {
		d.orphans[versionKey.objectID] = remaining
	}
	return removedOrphan
}
