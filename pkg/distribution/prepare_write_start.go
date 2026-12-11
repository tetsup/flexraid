package distribution

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type PrepareWriteStartRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

type writeStartVersion struct {
	key     stripeIDKey
	version storage.StripeVersion
}

// PrepareWriteStart removes every physical Version above the committed Stripe 0
// watermark. The caller must hold the Object lock for the entire operation.
func (d *Distribution) PrepareWriteStart(request PrepareWriteStartRequest) error {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mapMu.RLock()
	if _, failed := d.failedObjects[request.ObjectID]; failed {
		d.mapMu.RUnlock()
		return ErrObjectFailed
	}
	watermark, exists := d.watermarks[request.ObjectID]
	if !exists {
		for key := range d.versions {
			if key.objectID == request.ObjectID {
				d.mapMu.RUnlock()
				return fmt.Errorf("Object %s has physical Stripes but no committed Stripe 0: %w", request.ObjectID, ErrStripeNotFound)
			}
		}
		if len(d.orphans[request.ObjectID]) != 0 {
			d.mapMu.RUnlock()
			return fmt.Errorf("Object %s has orphaned physical chunks without a committed Stripe 0: %w", request.ObjectID, ErrAbandonedVersion)
		}
		d.mapMu.RUnlock()
		return nil
	}
	versions := make(map[writeStartVersion]struct{})
	for key, candidates := range d.versions {
		if key.objectID != request.ObjectID {
			continue
		}
		for version := range candidates {
			if version > watermark {
				versions[writeStartVersion{key: key, version: version}] = struct{}{}
			}
		}
	}
	for _, location := range d.orphans[request.ObjectID] {
		if location.key.StripeVersion > watermark {
			key := stripeIDKey{objectID: request.ObjectID, stripeID: location.key.StripeID}
			versions[writeStartVersion{key: key, version: location.key.StripeVersion}] = struct{}{}
		}
	}
	d.mapMu.RUnlock()

	ordered := make([]writeStartVersion, 0, len(versions))
	for candidate := range versions {
		ordered = append(ordered, candidate)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].key.stripeID != ordered[j].key.stripeID {
			return ordered[i].key.stripeID < ordered[j].key.stripeID
		}
		return ordered[i].version < ordered[j].version
	})
	for _, candidate := range ordered {
		if err := ctx.Err(); err != nil {
			return err
		}
		unlockVersion := d.lockVersion(candidate.key, candidate.version, true)
		if err := d.removeWriteStartVersion(ctx, request.ObjectID, candidate); err != nil {
			unlockVersion()
			return err
		}
		unlockVersion()
	}
	return nil
}

func (d *Distribution) removeWriteStartVersion(ctx context.Context, objectID shared.ObjectID, candidate writeStartVersion) error {
	d.mapMu.Lock()
	locations := make([]chunkLocation, 0)
	if versions := d.versions[candidate.key]; versions != nil {
		if version := versions[candidate.version]; version != nil {
			for _, location := range version.chunks {
				locations = append(locations, location)
			}
		}
	}
	for _, location := range d.orphans[objectID] {
		if location.key.StripeID == candidate.key.stripeID && location.key.StripeVersion == candidate.version {
			locations = append(locations, location)
		}
	}
	d.mapMu.Unlock()

	deleted := make(map[storage.FileKey]struct{}, len(locations))
	for _, location := range locations {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, deleteErr := d.ios[location.ioIndex].Delete(physicalio.DeleteRequest{Context: ctx, Key: location.key})
		d.recordChunkOperation("Delete", deleteErr)
		if deleteErr != nil && !errors.Is(deleteErr, os.ErrNotExist) {
			return fmt.Errorf("remove uncommitted Stripe %d Version %d: %w", candidate.key.stripeID, candidate.version, deleteErr)
		}
		deleted[location.key] = struct{}{}
	}

	d.mapMu.Lock()
	if versions := d.versions[candidate.key]; versions != nil {
		if version := versions[candidate.version]; version != nil {
			for no, location := range version.chunks {
				if _, ok := deleted[location.key]; ok {
					delete(version.chunks, no)
					delete(version.missing, no)
				}
			}
			if len(version.chunks) == 0 {
				delete(versions, candidate.version)
			} else {
				version.recoverable = false
			}
		}
		if len(versions) == 0 {
			delete(d.versions, candidate.key)
		}
	}
	remaining := d.orphans[objectID][:0]
	for _, location := range d.orphans[objectID] {
		if location.key.StripeID == candidate.key.stripeID && location.key.StripeVersion == candidate.version {
			if _, ok := deleted[location.key]; ok {
				continue
			}
		}
		remaining = append(remaining, location)
	}
	if len(remaining) == 0 {
		delete(d.orphans, objectID)
	} else {
		d.orphans[objectID] = remaining
	}
	d.refreshStripeCleanupQueueLocked(candidate.key)
	d.mapMu.Unlock()
	return nil
}
