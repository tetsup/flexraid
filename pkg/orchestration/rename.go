package orchestration

import (
	"context"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

// RenameRequest moves a namespace entry or changes its name. Source and
// destination are specified as parent ObjectIDs and entry names.
type RenameRequest struct {
	Context             context.Context
	SourceParentID      shared.ObjectID
	SourceName          string
	DestinationParentID shared.ObjectID
	DestinationName     string
}

type RenameResponse struct {
	Changed bool
}

// Rename applies POSIX-style namespace rename semantics. Replacement is
// supported only when source and destination have compatible kinds; replacing
// a directory requires it to be empty. Header updates are persisted in order
// and are not crash-atomic across multiple objects.
func (layer *Orchestration) Rename(request RenameRequest) (response RenameResponse, err error) {
	started := time.Now()
	defer func() {
		layer.recordOperation("Rename", started, err)
		if err != nil {
			if layer.logger != nil {
				layer.logger.Error("namespace rename failed", "source_parent_id", request.SourceParentID.String(), "source_name", request.SourceName, "destination_parent_id", request.DestinationParentID.String(), "destination_name", request.DestinationName, "error", err)
			}
		}
	}()
	group, lockErr := layer.lockRenameEntries(request.SourceParentID, request.SourceName, request.DestinationParentID, request.DestinationName)
	if lockErr != nil {
		return response, lockErr
	}
	defer group.Unlock()

	response, err = layer.renameLocked(request, group)
	if err != nil || !response.Changed {
		return response, err
	}
	now := time.Now()
	sourceParent := layer.getObject(request.SourceParentID)
	destinationParent := layer.getObject(request.DestinationParentID)
	if err = layer.touchDirectoryLocked(request.Context, sourceParent, now, group); err != nil {
		return RenameResponse{}, fmt.Errorf("update source parent directory timestamps: %w", err)
	}
	if destinationParent != sourceParent {
		if err = layer.touchDirectoryLocked(request.Context, destinationParent, now, group); err != nil {
			return RenameResponse{}, fmt.Errorf("update destination parent directory timestamps: %w", err)
		}
	}
	return response, nil
}

// MetricsEventKind: orchestration-directory-entry-changed
func (layer *Orchestration) renameLocked(request RenameRequest, group *objectLockGroup) (response RenameResponse, err error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}
	if err = validateName(request.SourceName, false); err != nil {
		return response, err
	}
	if err = validateName(request.DestinationName, false); err != nil {
		return response, err
	}

	sourceParent, err := layer.renameDirectory(request.SourceParentID)
	if err != nil {
		return response, err
	}
	destinationParent, err := layer.renameDirectory(request.DestinationParentID)
	if err != nil {
		return response, err
	}
	source, exists := sourceParent.children[request.SourceName]
	if !exists || source.header.Deleted {
		return response, os.ErrNotExist
	}
	if request.SourceParentID == request.DestinationParentID &&
		request.SourceName == request.DestinationName {
		return response, nil
	}
	if layer.isProtected(source.header.ObjectID) {
		return response, os.ErrNotExist
	}
	if source.header.Kind == objectKindDirectory && source == layer.rootObject() {
		return response, fmt.Errorf("cannot rename root directory: %w", os.ErrInvalid)
	}

	// A directory cannot be moved beneath itself or any descendant.
	if source.header.Kind == objectKindDirectory &&
		layer.renameDirectoryContains(source, destinationParent) {
		return response, syscall.EINVAL
	}

	destination, destinationExists := destinationParent.children[request.DestinationName]
	if destinationExists && (destination == source ||
		(source.file != nil && source.file == destination.file)) {
		// POSIX permits names for the same inode to be renamed onto one
		// another without removing either namespace entry.
		return response, nil
	}
	if destinationExists {
		if err = layer.validateRenameReplacement(source, destination); err != nil {
			return response, err
		}
	}

	if err = ctx.Err(); err != nil {
		return response, err
	}

	// Regular-file renames use the namespace-link lifecycle: publish a
	// HardLink at the destination first, then unlink the source name. This
	// ensures both names refer to the same data object before the source is
	// detached. The sequence is deliberately not crash-atomic; if source
	// unlink fails, both names remain available.
	if source.header.Kind == objectKindFile || source.header.Kind == objectKindHardLink {
		if destinationExists {
			if err = layer.removeRenameDestination(ctx, destinationParent, destination, group); err != nil {
				return response, fmt.Errorf("remove rename destination: %w", err)
			}
		}
		if _, err = layer.linkLocked(LinkRequest{
			Context: ctx, SourceID: source.header.ObjectID,
			ParentID: request.DestinationParentID, Name: request.DestinationName,
		}); err != nil {
			return response, fmt.Errorf("create destination HardLink: %w", err)
		}
		if _, err = layer.unlinkLocked(UnlinkRequest{
			Context: ctx, ParentID: request.SourceParentID, Name: request.SourceName,
		}, group); err != nil {
			return response, fmt.Errorf("unlink rename source after destination link: %w", err)
		}
		response.Changed = true
		return response, nil
	}

	// Directly move namespace-only objects (directories and symlinks).
	// Their metadata does not have a shareable file data object.
	if destinationExists {
		if err = layer.removeRenameDestination(ctx, destinationParent, destination, group); err != nil {
			return response, fmt.Errorf("remove rename destination: %w", err)
		}
	}

	next := source.header
	// File data and mutable attributes are authoritative in runtimeFile.header.
	// Write and SetAttr update that Header without changing the namespace node's
	// copy, so start a rename from the backing Header to avoid restoring stale
	// size, timestamps, or permissions while changing the namespace fields.
	if source.file != nil && source.header.Kind == objectKindFile {
		next = source.file.header
	}
	parentID := request.DestinationParentID
	next.ParentID = &parentID
	next.Name = request.DestinationName
	next.Ctime = time.Now()
	if err = layer.persistObjectHeader(ctx, next, group); err != nil {
		return response, fmt.Errorf("persist renamed object: %w", err)
	}

	delete(sourceParent.children, request.SourceName)
	layer.enqueueDirectoryEntryFact(sourceParent, request.SourceName, source, false)
	source.header = next
	layer.putHeader(next.ObjectID, next)
	if source.file != nil && next.Kind == objectKindFile {
		source.file.header = next
	}
	if destinationParent.children == nil {
		destinationParent.children = make(map[string]*runtimeObject)
	}
	destinationParent.children[request.DestinationName] = source
	layer.enqueueDirectoryEntryFact(destinationParent, request.DestinationName, source, true)
	response.Changed = true
	return response, nil
}

func (layer *Orchestration) renameDirectory(objectID shared.ObjectID) (*runtimeObject, error) {
	object := layer.getObject(objectID)
	exists := object != nil
	if !exists || object.header.Deleted {
		return nil, os.ErrNotExist
	}
	if object.header.Kind != objectKindDirectory {
		return nil, fmt.Errorf("parent %s: %w", objectID.String(), errNotDirectory)
	}
	if layer.isProtected(objectID) {
		return nil, os.ErrNotExist
	}
	return object, nil
}

func (layer *Orchestration) renameDirectoryContains(root, candidate *runtimeObject) bool {
	for current := candidate; current != nil; {
		if current == root {
			return true
		}
		if current.header.ParentID == nil {
			return false
		}
		current = layer.getObject(*current.header.ParentID)
	}
	return false
}

func (layer *Orchestration) validateRenameReplacement(source, destination *runtimeObject) error {
	sourceIsDirectory := source.header.Kind == objectKindDirectory
	destinationIsDirectory := destination.header.Kind == objectKindDirectory
	if sourceIsDirectory != destinationIsDirectory {
		if sourceIsDirectory {
			return syscall.ENOTDIR
		}
		return syscall.EISDIR
	}
	if destinationIsDirectory && len(destination.children) != 0 {
		return syscall.ENOTEMPTY
	}
	return nil
}

// removeRenameDestination unpublishes and logically removes the destination
// entry using the same kind-specific lifecycle rules as Unlink.
func (layer *Orchestration) removeRenameDestination(ctx context.Context, parent, object *runtimeObject, group *objectLockGroup) error {
	if object.file != nil {
		object.file.mu.Lock()
		defer object.file.mu.Unlock()
	}

	switch object.header.Kind {
	case objectKindFile:
		return layer.unlinkFile(ctx, parent, object, group)
	case objectKindSymlink:
		return layer.unlinkSymlink(ctx, parent, object, group)
	case objectKindHardLink:
		return layer.unlinkHardLink(ctx, parent, object, group)
	case objectKindDirectory:
		next := object.header
		next.Deleted = true
		next.Ctime = time.Now()
		if err := layer.persistObjectHeader(ctx, next, group); err != nil {
			return err
		}
		object.header = next
		layer.putHeader(next.ObjectID, next)
		delete(parent.children, next.Name)
		layer.enqueueDirectoryEntryFact(parent, object.header.Name, object, false)
		layer.enqueueDeletion(next.ObjectID)
		return nil
	default:
		return fmt.Errorf("unsupported destination object kind: %w", os.ErrInvalid)
	}
}
