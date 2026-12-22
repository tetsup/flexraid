package orchestration

import (
	"context"
	"fmt"
	"runtime/debug"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

// MaxUnits bounds Object-scoped safe units; zero processes all available work.
type CleanupRequest struct {
	Context  context.Context
	MaxUnits int
}

type CleanupResponse struct {
	DeletedObjects int
	DeletedFiles   int
	SkippedObjects int
	ProcessedUnits int
	MoreWork       bool
}

func (layer *Orchestration) Cleanup(request CleanupRequest) (response CleanupResponse, err error) {
	return layer.cleanup(request, false)
}

// CleanupBackgroundUnit executes one Orchestration-owned Cleanup safe unit.
// Candidate continuation state stays in Orchestration; Management only dispatches it.
func (layer *Orchestration) CleanupBackgroundUnit(ctx context.Context) (response CleanupResponse, err error) {
	if layer == nil {
		return CleanupResponse{}, fmt.Errorf("Orchestration layer is required")
	}
	if ctx == nil {
		return CleanupResponse{}, fmt.Errorf("Cleanup background context is required")
	}
	layer.cleanupWorkerMu.Lock()
	defer layer.cleanupWorkerMu.Unlock()
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("Orchestration Cleanup background unit panicked: %v", recovered)
			if layer.logger != nil {
				layer.logger.Error("Orchestration Cleanup background unit panicked", "panic", recovered, "stack", string(debug.Stack()))
			}
		}
	}()
	if layer.cleanupSkipProbeOnce {
		layer.cleanupSkipProbeOnce = false
		return CleanupResponse{}, nil
	}
	response, err = layer.cleanup(CleanupRequest{Context: ctx, MaxUnits: 1}, layer.cleanupSkipCandidateRebuild)
	if err != nil {
		layer.cleanupSkipCandidateRebuild = false
		layer.cleanupSkipProbeOnce = false
		return response, err
	}
	layer.cleanupSkipCandidateRebuild = response.MoreWork
	layer.cleanupSkipProbeOnce = response.ProcessedUnits > 0 && !response.MoreWork
	return response, nil
}

func (layer *Orchestration) cleanup(request CleanupRequest, skipCandidateRebuild bool) (response CleanupResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Cleanup", started, err) }()
	response, err = layer.cleanupLocked(request, skipCandidateRebuild)
	if err != nil {
		return response, err
	}
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if rebuildErr := layer.rebuildCleanupCandidateQueue(ctx); rebuildErr != nil {
		if layer.logger != nil {
			layer.logger.Error("refresh Cleanup candidate Metrics snapshot failed", "error", rebuildErr)
		}
	}
	if refreshErr := layer.refreshMissingFileStates(ctx); refreshErr != nil {
		if layer.logger != nil {
			layer.logger.Error("refresh missing-file Metrics state failed", "error", refreshErr)
		}
	}
	return response, nil
}

func (layer *Orchestration) cleanupLocked(request CleanupRequest, skipCandidateRebuild bool) (response CleanupResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() { logCleanup(layer.logger, started, err, response) }()

	if request.MaxUnits < 0 {
		return response, fmt.Errorf("cleanup MaxUnits must not be negative")
	}
	processedUnits, more, cleanupErr := layer.cleanupPhysicalVersions(ctx, &response, request.MaxUnits, skipCandidateRebuild)
	response.ProcessedUnits = processedUnits
	if cleanupErr != nil {
		return response, cleanupErr
	}
	if more {
		response.MoreWork = true
		return response, nil
	}
	remainingUnits := request.MaxUnits
	if remainingUnits > 0 {
		remainingUnits -= processedUnits
		if remainingUnits <= 0 && layer.deletionCount() > 0 {
			response.MoreWork = true
			return response, nil
		}
	}

	ids := make([]shared.ObjectID, 0, layer.deletionCount())
	for _, objectID := range layer.snapshotDeletionQueue() {
		ids = append(ids, objectID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })

	for index, objectID := range ids {
		if remainingUnits == 0 && request.MaxUnits > 0 {
			response.MoreWork = true
			break
		}
		if err = ctx.Err(); err != nil {
			return response, err
		}
		result, skipped, deleteErr := layer.deleteObjectForCleanup(ctx, objectID)
		response.ProcessedUnits++
		if remainingUnits > 0 {
			remainingUnits--
		}
		if skipped {
			response.SkippedObjects++
			if request.MaxUnits > 0 && index+1 < len(ids) && remainingUnits == 0 {
				response.MoreWork = true
				break
			}
			continue
		}
		if deleteErr != nil {
			return response, deleteErr
		}
		response.DeletedFiles += result.DeletedFiles
		response.DeletedObjects++
		if request.MaxUnits > 0 && index+1 < len(ids) && remainingUnits == 0 {
			response.MoreWork = true
			break
		}
	}
	return response, nil
}

func (layer *Orchestration) deleteObjectForCleanup(ctx context.Context, objectID shared.ObjectID) (distribution.DeleteObjectResponse, bool, error) {
	group, lockErr := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockExclusive})
	if lockErr != nil {
		return distribution.DeleteObjectResponse{}, false, lockErr
	}
	defer group.Unlock()
	object := layer.getObject(objectID)
	if object == nil {
		return distribution.DeleteObjectResponse{}, true, nil
	}
	if object.file != nil {
		file := object.file
		file.mu.Lock()
		defer file.mu.Unlock()
		stripeIDs := make([]uint64, 0, len(file.stripeCache))
		for stripeID := range file.stripeCache {
			stripeIDs = append(stripeIDs, stripeID)
		}
		stripeUnlocks := lockStripeCacheIDs(file, stripeIDs, true)
		defer unlockStripeCacheIDs(stripeUnlocks)
		if file.openCount > 0 {
			return distribution.DeleteObjectResponse{}, true, nil
		}
	}

	locations, err := layer.distribution.ObjectDriveIndexes(distribution.ObjectDriveIndexesRequest{Context: ctx, ObjectID: objectID})
	if err != nil {
		return distribution.DeleteObjectResponse{}, false, err
	}
	var permissions []shared.DriveCleanupPermission
	if layer.cleanupPermissionStore != nil {
		permissions = layer.cleanupPermissionStore.Snapshot().Drives
	}
	if len(locations.IOIndexes) == 0 {
		return distribution.DeleteObjectResponse{}, true, nil
	}
	for _, drive := range locations.IOIndexes {
		if drive < 0 || drive >= len(permissions) || !permissions[drive].DeleteLogicalObjectsAllowed {
			return distribution.DeleteObjectResponse{}, true, nil
		}
	}

	result, err := layer.distribution.DeleteObject(distribution.DeleteObjectRequest{Context: ctx, ObjectID: objectID})
	if err != nil {
		return result, false, err
	}
	layer.removeDeletion(objectID)
	layer.deleteHeader(objectID)
	layer.deleteObject(objectID)
	return result, false, nil
}

func (layer *Orchestration) cleanupPhysicalVersions(ctx context.Context, response *CleanupResponse, maxUnits int, skipRebuild bool) (int, bool, error) {
	if !skipRebuild {
		if err := layer.rebuildCleanupCandidateQueue(ctx); err != nil {
			return 0, false, err
		}
	}

	layer.cleanupCandidateMu.Lock()
	queued := make([]cleanupCandidateKey, 0, len(layer.cleanupCandidates))
	for candidate := range layer.cleanupCandidates {
		queued = append(queued, candidate)
	}
	layer.cleanupCandidateMu.Unlock()
	sort.Slice(queued, func(i, j int) bool {
		left, right := queued[i], queued[j]
		if left.objectID != right.objectID {
			return left.objectID.String() < right.objectID.String()
		}
		if left.stripeID != right.stripeID {
			return left.stripeID < right.stripeID
		}
		if left.version != right.version {
			return left.version < right.version
		}
		if left.ioIndex != right.ioIndex {
			return left.ioIndex < right.ioIndex
		}
		return left.method < right.method
	})

	processedUnits := 0
	for start := 0; start < len(queued); {
		end := start + 1
		for end < len(queued) && queued[end].objectID == queued[start].objectID {
			end++
		}
		objectID := queued[start].objectID
		completed, deletedFiles, cleanupErr := layer.cleanupPhysicalVersionsForObject(ctx, objectID, queued[start:end])
		if cleanupErr != nil {
			return processedUnits, false, cleanupErr
		}
		response.DeletedFiles += deletedFiles
		layer.removeCleanupCandidates(completed)
		start = end
		processedUnits++
		if maxUnits > 0 && processedUnits >= maxUnits && start < len(queued) {
			return processedUnits, true, nil
		}
	}
	return processedUnits, false, nil
}

func (layer *Orchestration) cleanupPhysicalVersionsForObject(
	ctx context.Context,
	objectID shared.ObjectID,
	queued []cleanupCandidateKey,
) ([]cleanupCandidateKey, int, error) {
	group, err := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockExclusive})
	if err != nil {
		return nil, 0, err
	}
	defer group.Unlock()

	object := layer.getObject(objectID)
	if object == nil || object.header.Deleted {
		return append([]cleanupCandidateKey(nil), queued...), 0, nil
	}
	if object.file != nil {
		object.file.mu.Lock()
		defer object.file.mu.Unlock()
	}

	eligible, err := layer.cleanupCandidatesForObjectLocked(ctx, objectID, object)
	if err != nil {
		return nil, 0, err
	}
	completed := make([]cleanupCandidateKey, 0, len(queued))
	deletedFiles := 0
	for _, candidate := range queued {
		if err := ctx.Err(); err != nil {
			return nil, deletedFiles, err
		}
		if _, stillEligible := eligible[candidate]; !stillEligible {
			completed = append(completed, candidate)
			continue
		}
		if layer.cleanupPhysicalVersion == nil {
			return nil, deletedFiles, fmt.Errorf("physical Cleanup operation is not initialized")
		}
		result, err := layer.cleanupPhysicalVersion(distribution.CleanupPhysicalVersionRequest{
			Context: ctx, IOIndex: candidate.ioIndex, ObjectID: candidate.objectID,
			StripeID: candidate.stripeID, Version: candidate.version, Method: candidate.method,
		})
		if err != nil {
			return nil, deletedFiles, err
		}
		if candidate.method == distribution.CleanupMethodDeleteOldVersion {
			deletedFiles += result.FilesProcessed
		}
		completed = append(completed, candidate)
	}
	return completed, deletedFiles, nil
}

// rebuildCleanupCandidateQueue derives a fresh candidate index from current
// physical inventory. It never holds the queue mutex while waiting for Object locks.
// MetricsMutation: cleanup-candidate-changed
func (layer *Orchestration) rebuildCleanupCandidateQueue(ctx context.Context) error {
	objects := layer.snapshotObjects()
	objectIDs := make([]shared.ObjectID, 0, len(objects))
	for objectID := range objects {
		objectIDs = append(objectIDs, objectID)
	}
	sort.Slice(objectIDs, func(i, j int) bool { return objectIDs[i].String() < objectIDs[j].String() })
	rebuilt := make(map[cleanupCandidateKey]struct{})
	for _, objectID := range objectIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		group, lockErr := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockShared})
		if lockErr != nil {
			return lockErr
		}
		object := layer.getObject(objectID)
		if object == nil || object.header.Deleted {
			group.Unlock()
			continue
		}
		if object.file != nil {
			object.file.mu.RLock()
		}
		candidates, err := layer.cleanupCandidatesForObjectLocked(ctx, objectID, object)
		if object.file != nil {
			object.file.mu.RUnlock()
		}
		group.Unlock()
		if err != nil {
			return err
		}
		for candidate := range candidates {
			rebuilt[candidate] = struct{}{}
		}
	}
	layer.cleanupCandidateMu.Lock()
	layer.cleanupCandidates = rebuilt
	layer.cleanupCandidateMu.Unlock()
	if layer.metrics != nil {
		layer.metrics.updateRuntimeSource("cleanup-candidates", "cleanup-candidate-changed", func(memory *RuntimeMemoryMetrics) { memory.CleanupCandidateCount = uint64(len(rebuilt)) })
	}
	group, err := layer.lockAllObjects(objectLockShared)
	if err != nil {
		return err
	}
	candidateMetrics, err := layer.cleanupCandidateMetrics(ctx)
	group.Unlock()
	if err != nil {
		return err
	}
	if layer.metrics != nil {
		var fileCount, fileBytes, reclaimableBytes uint64
		for _, candidate := range candidateMetrics {
			fileCount += candidate.FileCount
			fileBytes += candidate.FileBytes
			reclaimableBytes += candidate.ReclaimableBytes
		}
		layer.metrics.updateRuntimeSource("cleanup-candidates", "cleanup-candidate-changed", func(memory *RuntimeMemoryMetrics) {
			memory.CleanupCandidateCount = uint64(len(rebuilt))
			memory.CleanupCandidateFileCount = fileCount
			memory.CleanupCandidateFileBytes = fileBytes
			memory.CleanupCandidateReclaimableBytes = reclaimableBytes
		})
		layer.metrics.mu.Lock()
		layer.metrics.cleanupCandidateSnapshot = append([]CleanupCandidateMetrics(nil), candidateMetrics...)
		layer.metrics.mu.Unlock()
	}
	return nil
}

// cleanupCandidateKey is the Orchestration-owned identity for one Drive's
// physical Version action. It intentionally excludes physical FileKey details.
type cleanupCandidateKey struct {
	ioIndex  int
	objectID shared.ObjectID
	stripeID storage.StripeID
	version  storage.StripeVersion
	method   distribution.CleanupMethod
}

func (layer *Orchestration) removeCleanupCandidates(candidates []cleanupCandidateKey) {
	layer.cleanupCandidateMu.Lock()
	removed := uint64(0)
	for _, candidate := range candidates {
		if _, exists := layer.cleanupCandidates[candidate]; exists {
			delete(layer.cleanupCandidates, candidate)
			removed++
		}
	}
	layer.cleanupCandidateMu.Unlock()
	if removed > 0 && layer.metrics != nil {
		layer.metrics.updateRuntimeSource("cleanup-candidates", "cleanup-candidate-changed", func(memory *RuntimeMemoryMetrics) {
			if removed >= memory.CleanupCandidateCount {
				memory.CleanupCandidateCount = 0
			} else {
				memory.CleanupCandidateCount -= removed
			}
		})
	}
}

// cleanupCandidatesForObjectLocked derives logical eligibility from the cached
// Stripe 0 Watermark and Header. The caller holds object.mu and, when present,
// object.file.mu. Non-File Objects keep their Stripe 0 entry on the Object.
func (layer *Orchestration) cleanupCandidatesForObjectLocked(ctx context.Context, objectID shared.ObjectID, object *runtimeObject) (map[cleanupCandidateKey]struct{}, error) {
	result := make(map[cleanupCandidateKey]struct{})
	if object == nil || object.header.Deleted {
		return result, nil
	}
	stripe0 := object.stripe0Cache
	if object.header.Kind == objectKindFile && object.file != nil {
		object.file.stripeCacheMu.Lock()
		stripe0 = object.file.stripeCache[0]
		object.file.stripeCacheMu.Unlock()
	}
	if stripe0 == nil || len(stripe0.data) < headerSize {
		return result, nil
	}
	var latestHeader header
	if err := latestHeader.UnmarshalBinary(stripe0.data[:headerSize]); err != nil || latestHeader.ObjectID != objectID || latestHeader.Deleted {
		return result, nil
	}
	watermark := stripe0.version
	logicalStripeCount, err := logicalStripeCount(latestHeader)
	if err != nil {
		return result, nil
	}
	inventory, err := layer.distribution.ListObjectPhysicalVersions(distribution.ListObjectPhysicalVersionsRequest{Context: ctx, ObjectID: objectID})
	if err != nil {
		return nil, err
	}
	var permissions []shared.DriveCleanupPermission
	if layer.cleanupPermissionStore != nil {
		permissions = layer.cleanupPermissionStore.Snapshot().Drives
	}
	byStripe := make(map[storage.StripeID][]distribution.PhysicalVersionInfo)
	for _, version := range inventory.Versions {
		byStripe[version.StripeID] = append(byStripe[version.StripeID], version)
	}
	stripeIDs := make([]storage.StripeID, 0, len(byStripe))
	for stripeID := range byStripe {
		stripeIDs = append(stripeIDs, stripeID)
	}
	sort.Slice(stripeIDs, func(i, j int) bool { return stripeIDs[i] < stripeIDs[j] })
	for _, stripeID := range stripeIDs {
		versions := byStripe[stripeID]
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		outsideLogicalRange := uint64(stripeID) >= logicalStripeCount
		var selected storage.StripeVersion
		selectedFound := false
		if !outsideLogicalRange {
			if stripeID == 0 {
				for _, candidate := range versions {
					if candidate.Version == watermark && candidate.Recoverable && !candidate.Invalid {
						selected, selectedFound = watermark, true
						break
					}
				}
			} else {
				for _, candidate := range versions {
					if candidate.Recoverable && !candidate.Invalid && candidate.Version <= watermark && (!selectedFound || candidate.Version > selected) {
						selected, selectedFound = candidate.Version, true
					}
				}
			}
			if !selectedFound {
				continue
			}
		}
		for _, candidate := range versions {
			classification := ""
			if outsideLogicalRange {
				if candidate.Version < watermark {
					classification = "OldVersion"
				} else {
					classification = "AbnormalVersion"
				}
			} else if candidate.Version < selected {
				classification = "OldVersion"
			} else if candidate.Version > selected {
				classification = "AbnormalVersion"
			}
			if classification == "" {
				continue
			}
			newerRecoverable := false
			for _, other := range versions {
				if other.Version > candidate.Version && other.Recoverable && !other.Invalid {
					newerRecoverable = true
					break
				}
			}
			stripeInvalid := !candidate.Recoverable || candidate.Invalid || newerRecoverable || (classification == "OldVersion" && outsideLogicalRange)
			if !stripeInvalid {
				continue
			}
			method := distribution.CleanupMethodDeleteOldVersion
			if classification == "AbnormalVersion" {
				method = distribution.CleanupMethodPreserveAbnormal
			}
			for _, location := range candidate.Locations {
				if location.IOIndex < 0 || location.IOIndex >= len(permissions) {
					continue
				}
				permission := permissions[location.IOIndex]
				if method == distribution.CleanupMethodDeleteOldVersion && !permission.DeleteDeprecatedVersionsAllowed {
					continue
				}
				if method == distribution.CleanupMethodPreserveAbnormal && !permission.PreserveAbnormalDataAllowed {
					continue
				}
				result[cleanupCandidateKey{ioIndex: location.IOIndex, objectID: objectID, stripeID: stripeID, version: candidate.Version, method: method}] = struct{}{}
			}
		}
	}
	return result, nil
}

func logicalStripeCount(value header) (uint64, error) {
	first, err := geometryFor(value, 0)
	if err != nil {
		return 0, err
	}
	if value.Size <= first.Capacity {
		return 1, nil
	}
	if first.Layout.Type == distribution.LayoutMirror || value.Layout.ChunkSize == 0 || first.Layout.NumChunks == 0 {
		return 0, errInvalidHeader
	}
	regularCapacity := uint64(value.Layout.ChunkSize) * uint64(first.Layout.NumChunks)
	remaining := value.Size - first.Capacity
	return 1 + (remaining-1)/regularCapacity + 1, nil
}

func logCleanup(logger interface{ Debug(string, ...any) }, started time.Time, err error, response CleanupResponse) {
	attrs := []any{"duration", time.Since(started), "deleted_objects", response.DeletedObjects,
		"deleted_files", response.DeletedFiles, "skipped_objects", response.SkippedObjects}
	if err != nil {
		attrs = append(attrs, "error", err)
	}
	logger.Debug("Orchestration cleanup completed", attrs...)
}
