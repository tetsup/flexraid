package orchestration

import (
	"context"
	"fmt"
	"github.com/tetsup/flexraid/pkg/metrics"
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
	return layer.cleanup(request)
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
	response, err = layer.cleanup(CleanupRequest{Context: ctx, MaxUnits: 1})
	if err != nil {
		layer.cleanupSkipProbeOnce = false
		return response, err
	}
	layer.cleanupSkipProbeOnce = response.ProcessedUnits > 0 && !response.MoreWork
	return response, nil
}

func (layer *Orchestration) cleanup(request CleanupRequest) (response CleanupResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Cleanup", started, err) }()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = layer.ensureCleanupPermissionGeneration(ctx); err != nil {
		return response, err
	}
	response, err = layer.cleanupLocked(request)
	if err != nil {
		return response, err
	}
	return response, nil
}

func (layer *Orchestration) cleanupLocked(request CleanupRequest) (response CleanupResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() { logCleanup(layer.logger, started, err, response) }()

	if request.MaxUnits < 0 {
		return response, fmt.Errorf("cleanup MaxUnits must not be negative")
	}
	processedUnits, more, cleanupErr := layer.cleanupPhysicalVersions(ctx, &response, request.MaxUnits)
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

	for _, objectID := range ids {
		for {
			if remainingUnits == 0 && request.MaxUnits > 0 {
				response.MoreWork = true
				return response, nil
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
				break
			}
			if deleteErr != nil {
				return response, deleteErr
			}
			response.DeletedFiles += result.DeletedFiles
			if result.MoreWork {
				if request.MaxUnits > 0 && remainingUnits == 0 {
					response.MoreWork = true
					return response, nil
				}
				continue
			}
			response.DeletedObjects++
			break
		}
	}

	return response, nil
}

func (layer *Orchestration) deleteObjectForCleanup(ctx context.Context, objectID shared.ObjectID) (distribution.DeleteObjectResponse, bool, error) {
	object := layer.getObject(objectID)
	if object != nil && object.file != nil {
		file := object.file
		file.mu.Lock()
		open := file.openCount > 0
		file.mu.Unlock()
		if open {
			return distribution.DeleteObjectResponse{}, true, nil
		}
	}

	plan, err := layer.distribution.NextObjectDeleteVersion(distribution.NextObjectDeleteVersionRequest{Context: ctx, ObjectID: objectID})
	if err != nil {
		return distribution.DeleteObjectResponse{}, false, err
	}
	if !plan.Exists {
		result, deleteErr := layer.distribution.DeleteObject(distribution.DeleteObjectRequest{Context: ctx, ObjectID: objectID})
		if deleteErr != nil {
			return result, false, deleteErr
		}
		layer.removeCleanupCandidates(layer.snapshotCleanupCandidatesForObject(objectID))
		layer.removeDeletion(objectID)
		layer.deleteHeader(objectID)
		layer.deleteObject(objectID)
		return result, false, nil
	}
	if len(plan.IOIndexes) != 0 {
		var permissions []shared.DriveCleanupPermission
		if layer.cleanupPermissionStore != nil {
			permissions = layer.cleanupPermissionStore.Snapshot().Drives
		}
		for _, drive := range plan.IOIndexes {
			if drive < 0 || drive >= len(permissions) || !permissions[drive].DeleteLogicalObjectsAllowed {
				return distribution.DeleteObjectResponse{}, true, nil
			}
		}
	}

	result, err := layer.distribution.DeleteObjectVersion(distribution.DeleteObjectVersionRequest{
		Context: ctx, ObjectID: objectID, StripeID: plan.StripeID, Version: plan.Version,
	})
	if err != nil {
		return result, false, err
	}
	if result.MoreWork {
		return result, false, nil
	}
	layer.removeCleanupCandidates(layer.snapshotCleanupCandidatesForObject(objectID))
	layer.removeDeletion(objectID)
	layer.deleteHeader(objectID)
	layer.deleteObject(objectID)
	return result, false, nil
}

func (layer *Orchestration) cleanupPhysicalVersions(ctx context.Context, response *CleanupResponse, maxUnits int) (int, bool, error) {
	// Select work through the Object reverse index. Copying and sorting every
	// FileKey on each one-Object background unit would cost O(C log C) even
	// when only one Object is processed.
	objectIDs := layer.snapshotCleanupCandidateObjectIDs()
	sort.Slice(objectIDs, func(i, j int) bool { return objectIDs[i].String() < objectIDs[j].String() })

	processedUnits := 0
	for _, objectID := range objectIDs {
		if err := ctx.Err(); err != nil {
			return processedUnits, false, err
		}
		queued := layer.snapshotCleanupCandidatesForObject(objectID)
		if len(queued) == 0 {
			continue
		}
		completed, deletedFiles, cleanupErr := layer.cleanupPhysicalVersionsForObject(ctx, objectID, queued)
		if cleanupErr != nil {
			return processedUnits, false, cleanupErr
		}
		response.DeletedFiles += deletedFiles
		layer.removeCleanupCandidates(completed)
		processedUnits++
		if maxUnits > 0 && processedUnits >= maxUnits {
			return processedUnits, layer.hasCleanupCandidates(), nil
		}
	}
	return processedUnits, layer.hasCleanupCandidates(), nil
}

func (layer *Orchestration) snapshotCleanupCandidateObjectIDs() []shared.ObjectID {
	layer.cleanupCandidateMu.Lock()
	defer layer.cleanupCandidateMu.Unlock()
	objectIDs := make([]shared.ObjectID, 0, len(layer.cleanupCandidateKeysByObject))
	for objectID := range layer.cleanupCandidateKeysByObject {
		objectIDs = append(objectIDs, objectID)
	}
	return objectIDs
}

func (layer *Orchestration) snapshotCleanupCandidatesForObject(objectID shared.ObjectID) []cleanupCandidateRevision {
	layer.cleanupCandidateMu.Lock()
	defer layer.cleanupCandidateMu.Unlock()
	keys := layer.cleanupCandidateKeysByObject[objectID]
	queued := make([]cleanupCandidateRevision, 0, len(keys))
	for candidate := range keys {
		queued = append(queued, cleanupCandidateRevision{key: candidate, revision: layer.cleanupCandidateRevisions[candidate]})
	}
	sort.Slice(queued, func(i, j int) bool {
		left, right := queued[i].key, queued[j].key
		if left.fileKey.StripeID != right.fileKey.StripeID {
			return left.fileKey.StripeID < right.fileKey.StripeID
		}
		if left.fileKey.StripeVersion != right.fileKey.StripeVersion {
			return left.fileKey.StripeVersion < right.fileKey.StripeVersion
		}
		if left.ioIndex != right.ioIndex {
			return left.ioIndex < right.ioIndex
		}
		return left.method < right.method
	})
	return queued
}

func (layer *Orchestration) hasCleanupCandidates() bool {
	layer.cleanupCandidateMu.Lock()
	hasCandidates := len(layer.cleanupCandidates) != 0
	layer.cleanupCandidateMu.Unlock()
	return hasCandidates
}

func (layer *Orchestration) cleanupPhysicalVersionsForObject(
	ctx context.Context,
	objectID shared.ObjectID,
	queued []cleanupCandidateRevision,
) ([]cleanupCandidateRevision, int, error) {
	group, err := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockExclusive})
	if err != nil {
		return nil, 0, err
	}
	defer group.Unlock()

	object := layer.getObject(objectID)
	if object == nil || object.header.Deleted {
		return append([]cleanupCandidateRevision(nil), queued...), 0, nil
	}
	if object.file != nil {
		object.file.mu.Lock()
		defer object.file.mu.Unlock()
	}

	eligible, err := layer.cleanupCandidatesForObjectLocked(ctx, objectID, object)
	if err != nil {
		return nil, 0, err
	}
	completed := make([]cleanupCandidateRevision, 0, len(queued))
	deletedFiles := 0
	for _, candidateRevision := range queued {
		candidate := candidateRevision.key
		if err := ctx.Err(); err != nil {
			return nil, deletedFiles, err
		}
		if _, stillEligible := eligible[candidate]; !stillEligible {
			completed = append(completed, candidateRevision)
			continue
		}
		if layer.cleanupPhysicalVersion == nil {
			return nil, deletedFiles, fmt.Errorf("physical Cleanup operation is not initialized")
		}
		result, err := layer.cleanupPhysicalVersion(distribution.CleanupPhysicalVersionRequest{
			Context: ctx, IOIndex: candidate.ioIndex, ObjectID: candidate.fileKey.ObjectID,
			StripeID: candidate.fileKey.StripeID, Version: candidate.fileKey.StripeVersion, Method: candidate.method,
		})
		if err != nil {
			return nil, deletedFiles, err
		}
		if candidate.method == distribution.CleanupMethodDeleteOldVersion {
			deletedFiles += result.FilesProcessed
		}
		completed = append(completed, candidateRevision)
	}
	return completed, deletedFiles, nil
}

// initializeCleanupCandidateQueue captures the one-time bootstrap snapshot.
// Runtime changes are reconciled per Object at their mutation boundaries.
func (layer *Orchestration) initializeCleanupCandidateQueue(ctx context.Context) ([]metrics.CleanupCandidateFileIdentity, error) {
	objects := layer.snapshotObjects()
	objectIDs := make([]shared.ObjectID, 0, len(objects))
	for objectID := range objects {
		objectIDs = append(objectIDs, objectID)
	}
	sort.Slice(objectIDs, func(i, j int) bool { return objectIDs[i].String() < objectIDs[j].String() })
	seed := make(map[cleanupCandidateKey]uint64)
	for _, objectID := range objectIDs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		group, err := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockShared})
		if err != nil {
			return nil, err
		}
		object := layer.getObject(objectID)
		if object == nil || object.header.Deleted {
			group.Unlock()
			continue
		}
		if object.file != nil {
			object.file.mu.RLock()
		}
		candidates, candidateErr := layer.cleanupCandidatesForObjectLocked(ctx, objectID, object)
		if object.file != nil {
			object.file.mu.RUnlock()
		}
		group.Unlock()
		if candidateErr != nil {
			return nil, candidateErr
		}
		for key, size := range candidates {
			seed[key] = size
		}
	}
	layer.cleanupCandidateMu.Lock()
	layer.cleanupCandidates = seed
	layer.cleanupCandidateKeysByObject = make(map[shared.ObjectID]map[cleanupCandidateKey]struct{})
	layer.cleanupCandidateRevisions = make(map[cleanupCandidateKey]uint64, len(seed))
	for key := range seed {
		// Revision 1 belongs to the initial candidate fact, even when Metrics
		// publisher attachment happens later than Orchestration initialization.
		layer.cleanupCandidateRevisions[key] = 1
		if layer.cleanupCandidateKeysByObject[key.fileKey.ObjectID] == nil {
			layer.cleanupCandidateKeysByObject[key.fileKey.ObjectID] = make(map[cleanupCandidateKey]struct{})
		}
		layer.cleanupCandidateKeysByObject[key.fileKey.ObjectID][key] = struct{}{}
	}
	layer.cleanupCandidateMu.Unlock()
	identities := make([]metrics.CleanupCandidateFileIdentity, 0, len(seed))
	for key, size := range seed {
		method, err := metricsCleanupMethod(key.method)
		if err != nil {
			return nil, err
		}
		identities = append(identities, metrics.CleanupCandidateFileIdentity{FileKey: key.fileKey, DriveIndex: key.ioIndex, Method: method, SizeBytes: size})
	}
	sort.Slice(identities, func(i, j int) bool {
		left, right := identities[i], identities[j]
		if left.FileKey.ObjectID != right.FileKey.ObjectID {
			return left.FileKey.ObjectID.String() < right.FileKey.ObjectID.String()
		}
		if left.FileKey.StripeID != right.FileKey.StripeID {
			return left.FileKey.StripeID < right.FileKey.StripeID
		}
		if left.FileKey.StripeVersion != right.FileKey.StripeVersion {
			return left.FileKey.StripeVersion < right.FileKey.StripeVersion
		}
		if left.DriveIndex != right.DriveIndex {
			return left.DriveIndex < right.DriveIndex
		}
		return left.Method < right.Method
	})
	return identities, nil
}

func (layer *Orchestration) refreshAllCleanupCandidates(ctx context.Context) error {
	objects := layer.snapshotObjects()
	objectIDs := make([]shared.ObjectID, 0, len(objects))
	for objectID := range objects {
		objectIDs = append(objectIDs, objectID)
	}
	sort.Slice(objectIDs, func(i, j int) bool { return objectIDs[i].String() < objectIDs[j].String() })
	for _, objectID := range objectIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		group, err := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockExclusive})
		if err != nil {
			return err
		}
		object := layer.getObject(objectID)
		if object != nil && object.file != nil {
			object.file.mu.Lock()
		}
		if object != nil {
			err = layer.refreshCleanupCandidatesForObjectLocked(ctx, object, group)
		}
		if object != nil && object.file != nil {
			object.file.mu.Unlock()
		}
		group.Unlock()
		if err != nil {
			return err
		}
	}
	layer.cleanupCandidateMu.Lock()
	identities := make([]metrics.CleanupCandidateFileIdentity, 0, len(layer.cleanupCandidates))
	for key, size := range layer.cleanupCandidates {
		identities = append(identities, metrics.CleanupCandidateFileIdentity{FileKey: key.fileKey, DriveIndex: key.ioIndex, Method: metricsCleanupMethodMust(key.method), SizeBytes: size})
	}
	layer.cleanupCandidateMu.Unlock()
	sort.Slice(identities, func(i, j int) bool {
		if identities[i].FileKey.ObjectID != identities[j].FileKey.ObjectID {
			return identities[i].FileKey.ObjectID.String() < identities[j].FileKey.ObjectID.String()
		}
		if identities[i].FileKey.StripeID != identities[j].FileKey.StripeID {
			return identities[i].FileKey.StripeID < identities[j].FileKey.StripeID
		}
		if identities[i].FileKey.StripeVersion != identities[j].FileKey.StripeVersion {
			return identities[i].FileKey.StripeVersion < identities[j].FileKey.StripeVersion
		}
		if identities[i].DriveIndex != identities[j].DriveIndex {
			return identities[i].DriveIndex < identities[j].DriveIndex
		}
		return identities[i].Method < identities[j].Method
	})
	if layer.metrics != nil {
		layer.metrics.mu.Lock()
		layer.metrics.bootstrap.cleanupCandidateFiles = identities
		layer.metrics.mu.Unlock()
	}
	return nil
}

func (layer *Orchestration) ensureCleanupPermissionGeneration(ctx context.Context) error {
	if layer.cleanupPermissionStore == nil {
		return nil
	}
	generation := layer.cleanupPermissionStore.Snapshot().Generation
	layer.cleanupCandidateMu.Lock()
	changed := generation != layer.cleanupPermissionGeneration
	layer.cleanupCandidateMu.Unlock()
	if !changed {
		return nil
	}
	if err := layer.refreshAllCleanupCandidates(ctx); err != nil {
		return err
	}
	layer.cleanupCandidateMu.Lock()
	layer.cleanupPermissionGeneration = generation
	layer.cleanupCandidateMu.Unlock()
	return nil
}

// MetricsMutation: cleanup-candidate-file-changed
// refreshCleanupCandidatesForObjectLocked reconciles only one Object's FileKey
// identities. The caller holds that Object's lock and its runtimeFile lock.
func (layer *Orchestration) refreshCleanupCandidatesForObjectLocked(ctx context.Context, object *runtimeObject, group *objectLockGroup) error {
	if object == nil {
		return nil
	}
	candidates, err := layer.cleanupCandidatesForObjectLocked(ctx, object.header.ObjectID, object)
	if err != nil {
		return err
	}
	objectID := object.header.ObjectID
	layer.cleanupCandidateMu.Lock()
	for key := range layer.cleanupCandidateKeysByObject[objectID] {
		oldSize := layer.cleanupCandidates[key]
		newSize, exists := candidates[key]
		if exists && newSize == oldSize {
			continue
		}
		delete(layer.cleanupCandidates, key)
		delete(layer.cleanupCandidateKeysByObject[objectID], key)
		revision := layer.nextCleanupCandidateRevisionLocked(key)
		group.addMetricsEvent(metrics.OrchestrationCleanupCandidateFileChanged{FileKey: key.fileKey, DriveIndex: key.ioIndex, Method: metricsCleanupMethodMust(key.method), Present: false, Revision: revision})
	}
	if len(layer.cleanupCandidateKeysByObject[objectID]) == 0 {
		delete(layer.cleanupCandidateKeysByObject, objectID)
	}
	for key, size := range candidates {
		oldSize, exists := layer.cleanupCandidates[key]
		if exists && oldSize == size {
			continue
		}
		layer.cleanupCandidates[key] = size
		if layer.cleanupCandidateKeysByObject[objectID] == nil {
			layer.cleanupCandidateKeysByObject[objectID] = make(map[cleanupCandidateKey]struct{})
		}
		layer.cleanupCandidateKeysByObject[objectID][key] = struct{}{}
		revision := layer.nextCleanupCandidateRevisionLocked(key)
		group.addMetricsEvent(metrics.OrchestrationCleanupCandidateFileChanged{FileKey: key.fileKey, DriveIndex: key.ioIndex, Method: metricsCleanupMethodMust(key.method), SizeBytes: size, Present: true, Revision: revision})
	}
	layer.cleanupCandidateMu.Unlock()
	return nil
}

type cleanupCandidateKey struct {
	fileKey storage.FileKey
	ioIndex int
	method  distribution.CleanupMethod
}

type cleanupCandidateRevision struct {
	key      cleanupCandidateKey
	revision uint64
}

func (layer *Orchestration) nextCleanupCandidateRevisionLocked(key cleanupCandidateKey) uint64 {
	layer.cleanupCandidateRevisions[key]++
	if layer.cleanupCandidateRevisions[key] == 0 {
		layer.cleanupCandidateRevisions[key] = 1
	}
	return layer.cleanupCandidateRevisions[key]
}

func metricsCleanupMethodMust(method distribution.CleanupMethod) metrics.CleanupMethod {
	value, _ := metricsCleanupMethod(method)
	return value
}

func (layer *Orchestration) removeCleanupCandidatesForObjectLocked(objectID shared.ObjectID, group *objectLockGroup) {
	layer.cleanupCandidateMu.Lock()
	for key := range layer.cleanupCandidateKeysByObject[objectID] {
		delete(layer.cleanupCandidates, key)
		revision := layer.nextCleanupCandidateRevisionLocked(key)
		group.addMetricsEvent(metrics.OrchestrationCleanupCandidateFileChanged{FileKey: key.fileKey, DriveIndex: key.ioIndex, Method: metricsCleanupMethodMust(key.method), Present: false, Revision: revision})
	}
	delete(layer.cleanupCandidateKeysByObject, objectID)
	layer.cleanupCandidateMu.Unlock()
}

// removeCleanupCandidates removes exact FileKey identities after their cleanup
// operation completed. It is called after the owning Object lock is released.
func (layer *Orchestration) removeCleanupCandidates(candidates []cleanupCandidateRevision) {
	type removal struct {
		event metrics.OrchestrationCleanupCandidateFileChanged
	}
	removed := make([]removal, 0, len(candidates))
	layer.cleanupCandidateMu.Lock()
	for _, candidateRevision := range candidates {
		candidate := candidateRevision.key
		if currentRevision, exists := layer.cleanupCandidateRevisions[candidate]; !exists || currentRevision != candidateRevision.revision {
			continue
		}
		if _, exists := layer.cleanupCandidates[candidate]; !exists {
			continue
		}
		delete(layer.cleanupCandidates, candidate)
		delete(layer.cleanupCandidateKeysByObject[candidate.fileKey.ObjectID], candidate)
		if len(layer.cleanupCandidateKeysByObject[candidate.fileKey.ObjectID]) == 0 {
			delete(layer.cleanupCandidateKeysByObject, candidate.fileKey.ObjectID)
		}
		revision := layer.nextCleanupCandidateRevisionLocked(candidate)
		removed = append(removed, removal{event: metrics.OrchestrationCleanupCandidateFileChanged{
			FileKey: candidate.fileKey, DriveIndex: candidate.ioIndex, Method: metricsCleanupMethodMust(candidate.method),
			Present: false, Revision: revision,
		}})
	}
	layer.cleanupCandidateMu.Unlock()
	for _, item := range removed {
		layer.enqueueRuntimeFactEventLocked(item.event)
	}
	layer.dispatchPendingRuntimeMetricsEvents()
}

// cleanupCandidatesForObjectLocked derives logical eligibility from the cached
// Stripe 0 Header and Distribution's committed watermark. The caller holds object.mu and, when present,
// object.file.mu. Non-File Objects keep their Stripe 0 entry on the Object.
func (layer *Orchestration) cleanupCandidatesForObjectLocked(ctx context.Context, objectID shared.ObjectID, object *runtimeObject) (map[cleanupCandidateKey]uint64, error) {
	result := make(map[cleanupCandidateKey]uint64)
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
	watermarkResponse, err := layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{Context: ctx, ObjectID: objectID})
	if err != nil {
		return nil, fmt.Errorf("read committed Stripe 0 watermark for Cleanup candidate Object %s: %w", objectID.String(), err)
	}
	watermark := watermarkResponse.Version
	logicalStripes := uint64(1)
	if object.header.Kind == objectKindFile {
		logicalStripes, err = logicalStripeCount(latestHeader)
		if err != nil {
			return result, nil
		}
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
	flagStripeID, maxStripeID, flagErr := zeroStripeFlagFileID(latestHeader)
	if flagErr != nil {
		return result, nil
	}
	hasCurrentFlagStripe := false
	if maxStripeID >= extendedZeroStripeFirstID {
		for _, candidate := range byStripe[flagStripeID] {
			if candidate.Version != watermark {
				continue
			}
			if !candidate.Recoverable || candidate.Invalid {
				return nil, fmt.Errorf("extended flag Stripe %d at committed Version %d is not recoverable: %w", flagStripeID, watermark, distribution.ErrDataCorrupted)
			}
			hasCurrentFlagStripe = true
			break
		}
	}
	stripeIDs := make([]storage.StripeID, 0, len(byStripe))
	for stripeID := range byStripe {
		stripeIDs = append(stripeIDs, stripeID)
	}
	sort.Slice(stripeIDs, func(i, j int) bool { return stripeIDs[i] < stripeIDs[j] })
	for _, stripeID := range stripeIDs {
		versions := byStripe[stripeID]
		// The previous implementation searched the full version slice for every
		// candidate to detect a newer recoverable version (O(V²) per Stripe).
		// The maximum recoverable version is sufficient for that predicate and
		// can be computed once, keeping classification linear in V.
		var newestRecoverable storage.StripeVersion
		newestRecoverableFound := false
		for _, candidate := range versions {
			if candidate.Recoverable && !candidate.Invalid && (!newestRecoverableFound || candidate.Version > newestRecoverable) {
				newestRecoverable = candidate.Version
				newestRecoverableFound = true
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		isFlagStripe := hasCurrentFlagStripe && stripeID == flagStripeID
		outsideLogicalRange := uint64(stripeID) >= logicalStripes && !isFlagStripe
		var selected storage.StripeVersion
		selectedFound := false
		if !outsideLogicalRange {
			if isFlagStripe {
				for _, candidate := range versions {
					if candidate.Version == watermark && candidate.Recoverable && !candidate.Invalid {
						selected, selectedFound = watermark, true
						break
					}
				}
			} else if stripeID == 0 {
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
			newerRecoverable := newestRecoverableFound && newestRecoverable > candidate.Version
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
				result[cleanupCandidateKey{fileKey: location.Key, ioIndex: location.IOIndex, method: method}] = location.SizeBytes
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
