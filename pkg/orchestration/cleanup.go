package orchestration

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
)

type CleanupRequest struct {
	Context context.Context
}

type CleanupResponse struct {
	DeletedObjects int
	DeletedFiles   int
	SkippedObjects int
}

func (layer *Orchestration) CleanupLocked(request CleanupRequest) (response CleanupResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Cleanup", started, err) }()
	return layer.cleanupLocked(request)
}

func (layer *Orchestration) cleanupLocked(request CleanupRequest) (response CleanupResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() { logCleanup(layer.logger, started, err, response) }()

	ids := make([]shared.ObjectID, 0, len(layer.deletionQueue))
	for objectID := range layer.deletionQueue {
		ids = append(ids, objectID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })

	for _, objectID := range ids {
		if err = ctx.Err(); err != nil {
			return response, err
		}
		result, skipped, deleteErr := layer.deleteObjectForCleanup(ctx, objectID)
		if skipped {
			response.SkippedObjects++
			continue
		}
		response.DeletedFiles += result.DeletedFiles
		if deleteErr != nil {
			return response, deleteErr
		}
		response.DeletedObjects++
	}
	return response, nil
}

func (layer *Orchestration) deleteObjectForCleanup(ctx context.Context, objectID shared.ObjectID) (distribution.DeleteObjectResponse, bool, error) {
	object := layer.objects[objectID]
	if object == nil || object.file == nil {
		result, err := layer.distribution.DeleteObject(distribution.DeleteObjectRequest{Context: ctx, ObjectID: objectID})
		if errors.Is(err, distribution.ErrLogicalObjectDeletionNotAllowed) {
			return result, true, nil
		}
		if err != nil {
			return result, false, err
		}
		delete(layer.deletionQueue, objectID)
		delete(layer.headers, objectID)
		delete(layer.objects, objectID)
		return result, false, nil
	}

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

	result, err := layer.distribution.DeleteObject(distribution.DeleteObjectRequest{Context: ctx, ObjectID: objectID})
	if errors.Is(err, distribution.ErrLogicalObjectDeletionNotAllowed) {
		return result, true, nil
	}
	if err != nil {
		return result, false, err
	}
	delete(layer.deletionQueue, objectID)
	delete(layer.headers, objectID)
	delete(layer.objects, objectID)
	return result, false, nil
}

func logCleanup(logger interface{ Debug(string, ...any) }, started time.Time, err error, response CleanupResponse) {
	attrs := []any{"duration", time.Since(started), "deleted_objects", response.DeletedObjects,
		"deleted_files", response.DeletedFiles, "skipped_objects", response.SkippedObjects}
	if err != nil {
		attrs = append(attrs, "error", err)
	}
	logger.Debug("Orchestration cleanup completed", attrs...)
}
