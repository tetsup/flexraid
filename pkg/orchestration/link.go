package orchestration

import (
	"context"
	"fmt"
	"github.com/tetsup/flexraid/pkg/metrics"
	"os"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type LinkRequest struct {
	Context  context.Context
	SourceID shared.ObjectID
	ParentID shared.ObjectID
	Name     string
}

type LinkResponse struct {
	ObjectID shared.ObjectID
}

// Link creates a namespace entry that directly references the source File data object.
func (layer *Orchestration) Link(request LinkRequest) (response LinkResponse, err error) {
	started := time.Now()
	requests := []objectLockMemberRequest{{id: request.ParentID, mode: objectLockExclusive}, {id: request.SourceID, mode: objectLockShared}}
	if source := layer.getObject(request.SourceID); source != nil {
		source.mu.RLock()
		if source.file != nil {
			requests = append(requests, objectLockMemberRequest{id: source.file.objectID, mode: objectLockExclusive})
		}
		source.mu.RUnlock()
	}
	group, lockErr := layer.lockObjects(requests...)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	defer func() {
		layer.recordOperation("Link", started, err)
		if err != nil {
			if layer.logger != nil {
				layer.logger.Error("namespace link creation failed", "source_id", request.SourceID.String(), "parent_id", request.ParentID.String(), "name", request.Name, "error", err)
			}
		}
	}()
	response, err = layer.linkLocked(request)
	if err != nil {
		return response, err
	}
	parent := layer.getObject(request.ParentID)
	if err = layer.touchDirectoryLocked(request.Context, parent, time.Now()); err != nil {
		return LinkResponse{}, fmt.Errorf("update parent directory timestamps: %w", err)
	}
	return response, nil
}

// MetricsMutation: directory-entry-added-removed
func (layer *Orchestration) linkLocked(request LinkRequest) (response LinkResponse, err error) {
	started := time.Now()
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if layer.logger != nil {
			layer.logger.Debug("orchestration Link completed",
				"source_id", request.SourceID.String(),
				"parent_id", request.ParentID.String(),
				"name", request.Name,
				"object_id", response.ObjectID.String(),
				"duration", time.Since(started),
				"error", err)
		}
	}()

	if err = ctx.Err(); err != nil {
		return response, err
	}
	if err = validateName(request.Name, false); err != nil {
		return response, err
	}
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

	source := layer.getObject(request.SourceID)
	sourceExists := source != nil
	if !sourceExists || source.header.Deleted {
		return response, os.ErrNotExist
	}
	if layer.isProtected(request.SourceID) {
		return response, os.ErrNotExist
	}
	if source.header.Kind != objectKindFile && source.header.Kind != objectKindHardLink {
		if source.header.Kind == objectKindDirectory {
			return response, syscall.EPERM
		}
		return response, syscall.EPERM
	}
	if source.file == nil {
		return response, fmt.Errorf("source file backing is unavailable: %w", os.ErrNotExist)
	}

	file := source.file
	file.mu.Lock()
	defer file.mu.Unlock()
	if err = ctx.Err(); err != nil {
		return response, err
	}

	backingID := file.objectID
	backingHeader := file.header
	linkID, err := shared.NewObjectID()
	if err != nil {
		return response, fmt.Errorf("generate HardLink ObjectID: %w", err)
	}
	now := time.Now()
	parentID := request.ParentID
	linkHeader := header{
		FormatVersion: headerFormatVersion,
		ObjectID:      linkID,
		ParentID:      &parentID,
		TargetID:      &backingID,
		Kind:          objectKindHardLink,
		Name:          request.Name,
		Mode:          backingHeader.Mode,
		UID:           backingHeader.UID,
		GID:           backingHeader.GID,
		Size:          0,
		Atime:         backingHeader.Atime,
		Mtime:         backingHeader.Mtime,
		Ctime:         now,
		Layout:        backingHeader.Layout,
	}
	linkHeader, stripe0Cache, err := layer.persistNewObject(ctx, linkHeader, nil)
	if err != nil {
		return response, fmt.Errorf("persist HardLink %q: %w", request.Name, err)
	}

	newLink := &runtimeObject{header: linkHeader, stripe0Cache: stripe0Cache, file: file}
	parent.children[request.Name] = newLink
	if layer.metrics != nil {
		layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { memory.DirectoryEntryCount++ })
	}
	layer.putObject(linkID, newLink)
	layer.putHeader(linkID, linkHeader)
	file.linkCount++
	return LinkResponse{ObjectID: linkID}, nil
}

// persistHeaderUpdateLocked writes the authoritative Header to Stripe 0.
// The caller holds file.mu. The new Header is staged in Stripe 0 Cache before persistence.
func (layer *Orchestration) stageHeaderUpdateLocked(ctx context.Context, file *runtimeFile, next header) error {
	if err := layer.prepareFileWriteLocked(ctx, file); err != nil {
		return err
	}
	if err := layer.updateHeaderStripeLocked(ctx, file, next); err != nil {
		return err
	}
	file.header = next
	return nil
}

func (layer *Orchestration) persistHeaderUpdateLocked(ctx context.Context, file *runtimeFile, next header) error {
	if err := layer.stageHeaderUpdateLocked(ctx, file, next); err != nil {
		return err
	}
	_, err := layer.persistDirtyStripesLocked(ctx, file)
	return err
}
