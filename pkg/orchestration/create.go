package orchestration

import (
	"context"
	"fmt"
	"github.com/tetsup/flexraid/pkg/metrics"
	"os"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type CreateRequest struct {
	Context  context.Context
	ParentID shared.ObjectID
	Name     string
	Mode     uint32
	UID      uint32
	GID      uint32
}

type CreateResponse struct {
	ObjectID shared.ObjectID
}

// Create creates an empty regular file and publishes it in the parent
// directory only after its initial data and Header have been persisted.
func (layer *Orchestration) Create(request CreateRequest) (response CreateResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Create", started, err) }()
	finishLockWait := layer.startTraceSpan("CreateParentLockWait")
	group, lockErr := layer.lockObjects(objectLockMemberRequest{id: request.ParentID, mode: objectLockExclusive})
	finishLockWait(lockErr)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	return layer.createLocked(request)
}

// MetricsMutation: directory-entry-added-removed
func (layer *Orchestration) createLocked(request CreateRequest) (response CreateResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if layer.logger == nil {
			return
		}
		if err != nil {
			layer.logger.Debug("orchestration Create completed",
				"parent_id", request.ParentID.String(), "name", request.Name,
				"duration", time.Since(started), "error", err)
			return
		}
		layer.logger.Debug("orchestration Create completed",
			"parent_id", request.ParentID.String(), "name", request.Name,
			"object_id", response.ObjectID.String(), "duration", time.Since(started))
	}()

	finishValidation := layer.startTraceSpan("CreateValidateRequest")
	if err = ctx.Err(); err != nil {
		finishValidation(err)
		return response, err
	}
	if err = validateName(request.Name, false); err != nil {
		finishValidation(err)
		return response, err
	}
	finishValidation(nil)
	parent := layer.getObject(request.ParentID)
	exists := parent != nil
	if !exists || parent.header.Deleted {
		return response, os.ErrNotExist
	}
	if parent.header.Kind != objectKindDirectory {
		return response, fmt.Errorf("parent %s: %w", request.ParentID.String(), errNotDirectory)
	}
	if layer.isProtected(request.ParentID) {
		return response, os.ErrNotExist
	}
	if _, exists := parent.children[request.Name]; exists {
		return response, os.ErrExist
	}

	objectID, err := shared.NewObjectID()
	if err != nil {
		return response, fmt.Errorf("generate file ObjectID: %w", err)
	}
	now := time.Now()
	parentID := request.ParentID
	objectHeader := header{
		FormatVersion: headerFormatVersion,
		ObjectID:      objectID,
		ParentID:      &parentID,
		Kind:          objectKindFile,
		Name:          request.Name,
		Mode:          request.Mode,
		UID:           request.UID,
		GID:           request.GID,
		Atime:         now,
		Mtime:         now,
		Ctime:         now,
	}
	var stripe0Cache *stripeCacheEntry
	finishPersist := layer.startTraceSpan("CreatePersistInitialObject")
	objectHeader, stripe0Cache, err = layer.persistNewObject(ctx, objectHeader, nil)
	finishPersist(err)
	if err != nil {
		return response, fmt.Errorf("persist file %q: %w", request.Name, err)
	}

	file := &runtimeFile{
		objectID:    objectID,
		header:      objectHeader,
		linkCount:   1,
		stripeCache: map[uint64]*stripeCacheEntry{0: stripe0Cache},
	}
	object := &runtimeObject{header: objectHeader, file: file}
	finishParentUpdate := layer.startTraceSpan("CreatePersistParentDirectoryHeader")
	err = layer.touchDirectoryLocked(ctx, parent, now)
	finishParentUpdate(err)
	if err != nil {
		return response, fmt.Errorf("update parent directory timestamps: %w", err)
	}
	parent.children[request.Name] = object
	if layer.metrics != nil {
		layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { memory.DirectoryEntryCount++ })
	}
	layer.putObject(objectID, object)
	layer.putHeader(objectID, objectHeader)
	return CreateResponse{ObjectID: objectID}, nil
}
