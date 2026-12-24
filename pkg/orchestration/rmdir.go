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

type RmdirRequest struct {
	Context  context.Context
	ParentID shared.ObjectID
	Name     string
}

type RmdirResponse struct{}

// Rmdir removes an empty directory from its parent Namespace. NLink is
// derived from the Namespace, so removing the child entry updates it without
// persisting a separate link-count field.
func (layer *Orchestration) Rmdir(request RmdirRequest) (response RmdirResponse, err error) {
	started := time.Now()
	group, lockErr := layer.lockNamespaceEntries(objectLockExclusive, false, namespaceLockEntry{parentID: request.ParentID, name: request.Name})
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	defer func() { layer.recordOperation("Rmdir", started, err) }()
	response, err = layer.rmdirLocked(request)
	if err != nil {
		return response, err
	}
	parent := layer.getObject(request.ParentID)
	if err = layer.touchDirectoryLocked(request.Context, parent, time.Now()); err != nil {
		return RmdirResponse{}, fmt.Errorf("update parent directory timestamps: %w", err)
	}
	return response, nil
}

// MetricsMutation: directory-entry-added-removed
func (layer *Orchestration) rmdirLocked(request RmdirRequest) (response RmdirResponse, err error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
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

	object, exists := parent.children[request.Name]
	if !exists || object.header.Deleted {
		return response, os.ErrNotExist
	}
	if object.header.Kind != objectKindDirectory {
		return response, fmt.Errorf("object %q is not a directory: %w", request.Name, errNotDirectory)
	}
	if layer.isProtected(object.header.ObjectID) {
		return response, os.ErrNotExist
	}
	if len(object.children) != 0 {
		return response, syscall.ENOTEMPTY
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}

	next := object.header
	next.Deleted = true
	next.Ctime = time.Now()
	if err = layer.persistObjectHeader(ctx, next); err != nil {
		return response, fmt.Errorf("persist removed directory %q: %w", request.Name, err)
	}

	object.header = next
	layer.putHeader(next.ObjectID, next)
	delete(parent.children, request.Name)
	if layer.metrics != nil {
		layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) {
			if memory.DirectoryEntryCount > 0 {
				memory.DirectoryEntryCount--
			}
		})
	}
	layer.enqueueDeletion(next.ObjectID)
	return response, nil
}
