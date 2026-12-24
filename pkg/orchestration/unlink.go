package orchestration

import (
	"context"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

type UnlinkRequest struct {
	Context  context.Context
	ParentID shared.ObjectID
	Name     string
}

type UnlinkResponse struct{}

// Unlink removes a name from a directory. Object-kind-specific state changes
// are kept in separate internal functions.
func (layer *Orchestration) Unlink(request UnlinkRequest) (response UnlinkResponse, err error) {
	started := time.Now()
	group, lockErr := layer.lockNamespaceEntries(objectLockExclusive, true, namespaceLockEntry{parentID: request.ParentID, name: request.Name})
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()
	defer func() {
		layer.recordOperation("Unlink", started, err)
		if err != nil {
			if layer.logger != nil {
				layer.logger.Error("namespace unlink failed", "parent_id", request.ParentID.String(), "name", request.Name, "error", err)
			}
		}
	}()
	parentBefore := layer.getObject(request.ParentID)
	var unlinkedObjectID shared.ObjectID
	if parentBefore != nil {
		if object := parentBefore.children[request.Name]; object != nil {
			unlinkedObjectID = object.header.ObjectID
		}
	}
	response, err = layer.unlinkLocked(request)
	if err != nil {
		return response, err
	}
	if unlinkedObjectID != (shared.ObjectID{}) {
		layer.publishMetricsEvent(request.Context, metrics.NamespaceUnlinked{ObjectID: unlinkedObjectID})
	}
	parent := layer.getObject(request.ParentID)
	if err = layer.touchDirectoryLocked(request.Context, parent, time.Now()); err != nil {
		return UnlinkResponse{}, fmt.Errorf("update parent directory timestamps: %w", err)
	}
	return response, nil
}

// MetricsMutation: symlink-target-changed
// MetricsMutation: directory-entry-added-removed
func (layer *Orchestration) unlinkLocked(request UnlinkRequest) (response UnlinkResponse, err error) {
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
	if !exists {
		return response, os.ErrNotExist
	}
	if object.file != nil {
		object.file.mu.Lock()
		defer object.file.mu.Unlock()
	}

	switch object.header.Kind {
	case objectKindFile:
		err = layer.unlinkFile(ctx, parent, object)
	case objectKindSymlink:
		err = layer.unlinkSymlink(ctx, parent, object)
	case objectKindHardLink:
		err = layer.unlinkHardLink(ctx, parent, object)
	case objectKindDirectory:
		err = syscall.EISDIR
	default:
		err = fmt.Errorf("unsupported object kind: %w", os.ErrInvalid)
	}
	return response, err
}

func (layer *Orchestration) unlinkFile(ctx context.Context, parent, object *runtimeObject) error {
	if layer.deriveHardLinkCount(object.header.ObjectID) <= 1 {
		return layer.unlinkNamedObject(ctx, parent, object)
	}
	next := object.header
	// Mutable file attributes are authoritative in runtimeFile.header. A prior
	// Write/SetAttr may have updated them without replacing the namespace copy.
	if object.file != nil {
		next = object.file.header
	}
	next.ParentID = nil
	next.Ctime = time.Now()
	if err := layer.persistObjectHeader(ctx, next); err != nil {
		return err
	}
	object.header = next
	layer.putHeader(next.ObjectID, next)
	if object.file != nil {
		object.file.header = next
		if object.file.linkCount > 0 {
			object.file.linkCount--
		}
	}
	delete(parent.children, next.Name)
	if layer.metrics != nil {
		layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) {
			if memory.DirectoryEntryCount > 0 {
				memory.DirectoryEntryCount--
			}
		})
	}
	return nil
}

func (layer *Orchestration) unlinkSymlink(ctx context.Context, parent, object *runtimeObject) error {
	return layer.unlinkNamedObject(ctx, parent, object)
}

// unlinkNamedObject logically deletes an ordinary single-name object. Physical
// deletion is deferred to Cleanup.
func (layer *Orchestration) unlinkNamedObject(ctx context.Context, parent, object *runtimeObject) error {
	next := object.header
	if object.file != nil {
		// The runtime file Header is authoritative for mutable data attributes.
		// Preserve its current size and timestamps when marking it deleted.
		next = object.file.header
	}
	next.Deleted = true
	next.Ctime = time.Now()
	if err := layer.persistObjectHeader(ctx, next); err != nil {
		return err
	}
	object.header = next
	layer.putHeader(next.ObjectID, next)
	if object.file != nil {
		object.file.linkCount = 0
	}
	delete(parent.children, next.Name)
	if layer.metrics != nil {
		layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) {
			if memory.DirectoryEntryCount > 0 {
				memory.DirectoryEntryCount--
			}
		})
		if object.header.Kind == objectKindSymlink {
			bytes := uint64(len(object.linkTarget))
			layer.updateRuntimeSource("namespace", metrics.MutationSymlinkTargetChanged, func(memory *RuntimeMemoryMetrics) {
				if bytes >= memory.SymlinkTargetBytes {
					memory.SymlinkTargetBytes = 0
				} else {
					memory.SymlinkTargetBytes -= bytes
				}
			})
		}
	}
	if object.file == nil || openHandleCount(object.file) == 0 {
		layer.enqueueDeletion(next.ObjectID)
	}
	return nil
}

// unlinkHardLink removes the named alias, then serially updates its backing
// object. The two Header writes are intentionally not crash-atomic.
func (layer *Orchestration) unlinkHardLink(ctx context.Context, parent, object *runtimeObject) error {
	if object.header.TargetID == nil {
		return fmt.Errorf("HardLink %s has no target: %w", object.header.ObjectID.String(), errInvalidHeader)
	}
	target := layer.getObject(*object.header.TargetID)
	exists := target != nil
	if !exists || target.header.Deleted || target.header.Kind != objectKindFile || target.file == nil {
		return fmt.Errorf("HardLink target is unavailable: %w", os.ErrNotExist)
	}

	nextLink := object.header
	nextLink.Deleted = true
	nextLink.Ctime = time.Now()
	if err := layer.persistObjectHeader(ctx, nextLink); err != nil {
		return err
	}
	object.header = nextLink
	layer.putHeader(nextLink.ObjectID, nextLink)
	delete(parent.children, nextLink.Name)
	if layer.metrics != nil {
		layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) {
			if memory.DirectoryEntryCount > 0 {
				memory.DirectoryEntryCount--
			}
		})
	}
	if layer.metrics != nil {
		layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) {
			if memory.DirectoryEntryCount > 0 {
				memory.DirectoryEntryCount--
			}
		})
	}
	layer.enqueueDeletion(nextLink.ObjectID)
	if target.file.linkCount > 0 {
		target.file.linkCount--
	}
	if target.file.linkCount > 0 || target.header.ParentID != nil {
		return nil
	}

	// If no direct name or HardLink name remains, the File is logically deleted.
	nextTarget := target.header
	if target.file != nil {
		// Preserve the authoritative data Header when removing the last alias.
		nextTarget = target.file.header
	}
	nextTarget.Ctime = time.Now()
	if nextTarget.ParentID == nil {
		nextTarget.Deleted = true
	}
	if err := layer.persistObjectHeader(ctx, nextTarget); err != nil {
		return err
	}
	target.header = nextTarget
	if target.file != nil {
		target.file.header = nextTarget
	}
	layer.putHeader(nextTarget.ObjectID, nextTarget)
	if nextTarget.Deleted && (target.file == nil || openHandleCount(target.file) == 0) {
		layer.enqueueDeletion(nextTarget.ObjectID)
	}
	return nil
}

// persistObjectHeader persists a Header for its own ObjectID, not necessarily
// the shared data-bearing runtimeFile used by HardLink names.
func (layer *Orchestration) persistObjectHeader(ctx context.Context, next header) error {
	object := layer.getObject(next.ObjectID)
	if next.Kind == objectKindFile && object != nil && object.file != nil {
		current := object.file
		staged := &runtimeFile{
			objectID: current.objectID, header: current.header, openCount: current.openCount,
			stripeCache:      cloneStripeCache(current.stripeCache),
			zeroStripeRanges: cloneStripeRanges(current.zeroStripeRanges),
		}
		if err := layer.persistHeaderUpdateLocked(ctx, staged, next); err != nil {
			return err
		}
		current.header = staged.header
		current.stripeCache = staged.stripeCache
		current.zeroStripeRanges = staged.zeroStripeRanges
		object.header = next
		layer.putHeader(next.ObjectID, next)
		return nil
	}

	var cache map[uint64]*stripeCacheEntry
	if object != nil && object.stripe0Cache != nil {
		cache = cloneStripeCache(map[uint64]*stripeCacheEntry{0: object.stripe0Cache})
	} else {
		cache = make(map[uint64]*stripeCacheEntry)
	}
	currentHeader := next
	if object != nil {
		currentHeader = object.header
	}
	staged := &runtimeFile{objectID: next.ObjectID, header: currentHeader, stripeCache: cache}
	if err := layer.persistHeaderUpdateLocked(ctx, staged, next); err != nil {
		return err
	}
	if object != nil {
		object.stripe0Cache = staged.stripeCache[0]
		object.header = next
		layer.putHeader(next.ObjectID, next)
	}
	return nil
}

func openHandleCount(file *runtimeFile) uint64 {
	return file.openCount
}
