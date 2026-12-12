package distribution

import (
	"context"
	"errors"
	"os"
	"sort"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type CleanupRequest struct {
	Context          context.Context
	OldVersions      bool
	InvalidStripes   bool
	IncompleteChunks bool
	ExcludeObjectIDs []shared.ObjectID
}
type CleanupResponse struct{ DeletedFiles int }

func (d *Distribution) Cleanup(request CleanupRequest) (response CleanupResponse, err error) {
	started := time.Now()
	defer func() { logOperation(d, "Cleanup", started, err, "deleted_files", response.DeletedFiles) }()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}
	if !request.OldVersions && !request.InvalidStripes && !request.IncompleteChunks {
		return response, nil
	}

	excluded := make(map[shared.ObjectID]struct{}, len(request.ExcludeObjectIDs))
	for _, id := range request.ExcludeObjectIDs {
		excluded[id] = struct{}{}
	}

	candidates := make(map[versionIDKey]struct{})
	d.mapMu.RLock()
	for key, versions := range d.versions {
		if _, skip := excluded[key.objectID]; skip {
			continue
		}
		for version := range versions {
			candidates[versionIDKey{stripeIDKey: key, version: version}] = struct{}{}
		}
	}
	for objectID, locations := range d.orphans {
		if _, skip := excluded[objectID]; skip {
			continue
		}
		for _, location := range locations {
			key := stripeIDKey{objectID: objectID, stripeID: location.key.StripeID}
			candidates[versionIDKey{stripeIDKey: key, version: location.key.StripeVersion}] = struct{}{}
		}
	}
	d.mapMu.RUnlock()

	ordered := make([]versionIDKey, 0, len(candidates))
	for candidate := range candidates {
		ordered = append(ordered, candidate)
	}
	sort.Slice(ordered, func(i, j int) bool {
		left, right := ordered[i], ordered[j]
		if left.objectID != right.objectID {
			return left.objectID.String() < right.objectID.String()
		}
		if left.stripeID != right.stripeID {
			return left.stripeID < right.stripeID
		}
		return left.version < right.version
	})

	for _, candidate := range ordered {
		if err = ctx.Err(); err != nil {
			return response, err
		}
		unlockVersion := d.lockVersion(candidate.stripeIDKey, candidate.version, true)
		err = d.cleanupVersion(ctx, request, candidate, &response)
		unlockVersion()
		if err != nil {
			return response, err
		}
	}
	return response, nil
}

// cleanupVersion protects one persisted Version for the complete physical
// cleanup operation. Map locks are held only while taking or updating snapshots.
func (d *Distribution) cleanupVersion(ctx context.Context, request CleanupRequest, candidate versionIDKey, response *CleanupResponse) error {
	key := candidate.stripeIDKey

	d.mapMu.RLock()
	current := d.objects[key.objectID][key.stripeID]
	version := d.versions[key][candidate.version]
	removeVersion := version != nil && (request.OldVersions && !currentVersion(current, candidate.version) || request.InvalidStripes && !version.recoverable)
	removeChunks := version != nil && (removeVersion || request.IncompleteChunks && !version.recoverable)
	var versionLocations []chunkLocation
	if removeChunks {
		versionLocations = make([]chunkLocation, 0, len(version.chunks))
		for _, location := range version.chunks {
			versionLocations = append(versionLocations, location)
		}
	}
	removeOrphans := request.InvalidStripes || request.IncompleteChunks ||
		(request.OldVersions && (current == nil || candidate.version < current.version))
	var orphanLocations []chunkLocation
	if removeOrphans {
		for _, location := range d.orphans[key.objectID] {
			if location.key.StripeID == key.stripeID && location.key.StripeVersion == candidate.version {
				orphanLocations = append(orphanLocations, location)
			}
		}
	}
	d.mapMu.RUnlock()

	for _, location := range versionLocations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if location.ioIndex < 0 || location.ioIndex >= len(d.ios) {
			return errors.New("cleanup encountered an invalid I/O index")
		}
		_, deleteErr := d.ios[location.ioIndex].Delete(physicalio.DeleteRequest{Context: ctx, Key: location.key})
		d.recordChunkOperation("Delete", deleteErr)
		if deleteErr != nil && !errors.Is(deleteErr, os.ErrNotExist) {
			return deleteErr
		}
		response.DeletedFiles++
		d.mapMu.Lock()
		if versions := d.versions[key]; versions != nil {
			if currentVersion := versions[candidate.version]; currentVersion != nil {
				for no, existing := range currentVersion.chunks {
					if existing.ioIndex == location.ioIndex && existing.key == location.key {
						delete(currentVersion.chunks, no)
						delete(currentVersion.missing, no)
					}
				}
			}
		}
		d.mapMu.Unlock()
	}

	for _, location := range orphanLocations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if location.ioIndex < 0 || location.ioIndex >= len(d.ios) {
			return errors.New("cleanup encountered an invalid orphan I/O index")
		}
		_, deleteErr := d.ios[location.ioIndex].Delete(physicalio.DeleteRequest{Context: ctx, Key: location.key})
		d.recordChunkOperation("Delete", deleteErr)
		if deleteErr != nil && !errors.Is(deleteErr, os.ErrNotExist) {
			return deleteErr
		}
		response.DeletedFiles++
		d.mapMu.Lock()
		remaining := d.orphans[key.objectID][:0]
		for _, existing := range d.orphans[key.objectID] {
			if existing.ioIndex == location.ioIndex && existing.key == location.key {
				continue
			}
			remaining = append(remaining, existing)
		}
		if len(remaining) == 0 {
			delete(d.orphans, key.objectID)
		} else {
			d.orphans[key.objectID] = remaining
		}
		d.mapMu.Unlock()
	}

	d.mapMu.Lock()
	if versions := d.versions[key]; versions != nil {
		if currentVersion := versions[candidate.version]; currentVersion != nil &&
			(removeVersion || len(currentVersion.chunks) == 0) {
			delete(versions, candidate.version)
		}
		if len(versions) == 0 {
			delete(d.versions, key)
		}
	}
	if current := d.objects[key.objectID][key.stripeID]; current != nil {
		selected := d.versions[key][current.version]
		if selected == nil || !selected.recoverable {
			var latest storage.StripeVersion
			var latestInfo *versionInfo
			for versionNo, candidateInfo := range d.versions[key] {
				if candidateInfo.recoverable && (latestInfo == nil || versionNo > latest) {
					latest, latestInfo = versionNo, candidateInfo
				}
			}
			if latestInfo == nil {
				delete(d.objects[key.objectID], key.stripeID)
			} else {
				d.objects[key.objectID][key.stripeID] = &stripeInfo{
					version: latest, method: latestInfo.method, chunks: cloneChunks(latestInfo.chunks),
				}
			}
		}
	}
	d.refreshStripeCleanupQueueLocked(key)
	d.mapMu.Unlock()
	return nil
}

func currentVersion(info *stripeInfo, version storage.StripeVersion) bool {
	return info != nil && info.version == version
}
