package orchestration

import (
	"errors"
	"fmt"

	"github.com/tetsup/flexraid/pkg/shared"
)

func (layer *Orchestration) initialize(initialObjects []initialObject) error {
	state := &Orchestration{
		logger:           layer.logger,
		headers:          make(map[shared.ObjectID]header, len(initialObjects)),
		objects:          make(map[shared.ObjectID]*runtimeObject, len(initialObjects)),
		deletionQueue:    make(map[shared.ObjectID]struct{}),
		protectedObjects: make(map[shared.ObjectID]struct{}),
	}

	for _, initial := range initialObjects {
		objectHeader, decodeErr := decodeInitialHeader(initial.objectID, initial.data)
		if decodeErr != nil && !errors.Is(decodeErr, errInvalidName) {
			return decodeErr
		}
		if _, exists := state.headers[initial.objectID]; exists {
			return fmt.Errorf("%w: duplicate object ID %s", errInvalidHeader, initial.objectID.String())
		}
		state.headers[initial.objectID] = objectHeader
		object := &runtimeObject{header: objectHeader}
		state.objects[initial.objectID] = object
		if objectHeader.Deleted {
			state.deletionQueue[initial.objectID] = struct{}{}
			continue
		}

		isRoot := objectHeader.Kind == objectKindDirectory && objectHeader.ParentID == nil
		nameErr := validateName(objectHeader.Name, isRoot)
		if decodeErr != nil && nameErr == nil {
			nameErr = decodeErr
		}
		if nameErr != nil {
			if isRoot {
				return fmt.Errorf("%w: root %s has invalid Name: %w", errInvalidNamespace, initial.objectID.String(), nameErr)
			}
			state.protectedObjects[initial.objectID] = struct{}{}
			state.addInitializationWarning(initial.objectID, fmt.Sprintf("Object has invalid Name: %v", nameErr))
		}
		if objectHeader.Kind == objectKindSymlink {
			if _, protected := state.protectedObjects[initial.objectID]; !protected {
				target, targetErr := decodeSymlinkTarget(initial.data, objectHeader.Size)
				if targetErr != nil {
					state.protectedObjects[initial.objectID] = struct{}{}
					state.addInitializationWarning(initial.objectID, "Symlink target data is incomplete or invalid")
				} else {
					object.linkTarget = target
					object.linkTargetLoaded = true
				}
			}
		}
	}

	buildNamespace(state.objects, state.protectedObjects)
	for _, initial := range initialObjects {
		object := state.objects[initial.objectID]
		if object == nil || len(initial.stripe0Data) == 0 {
			continue
		}
		if object.file != nil {
			object.file.zeroStripeRanges = cloneStripeRanges(initial.zeroStripeRanges)
		}
		entry := &stripeCacheEntry{
			data: append([]byte(nil), initial.stripe0Data...), version: initial.stripe0Version, state: stripeCacheClean,
		}
		if object.header.Kind == objectKindFile && object.file != nil {
			object.file.stripeCache[0] = entry
		} else {
			object.stripe0Cache = entry
		}
	}
	if err := state.inspect(); err != nil {
		return err
	}
	state.rebuildHardLinkCounts()

	if layer.metrics == nil {
		layer.metrics = newRuntimeMetricsSources()
	}
	layer.headers = state.headers
	layer.objects = state.objects
	layer.root = state.root
	layer.deletionQueue = state.deletionQueue
	layer.protectedObjects = state.protectedObjects
	layer.warnings = state.warnings
	return nil
}

func decodeInitialHeader(objectID shared.ObjectID, data []byte) (header, error) {
	var objectHeader header
	if len(data) < headerSize {
		return objectHeader, fmt.Errorf("%w: incomplete header for %s", errInvalidHeader, objectID.String())
	}
	unmarshalErr := objectHeader.UnmarshalBinary(data[:headerSize])
	if unmarshalErr != nil && !errors.Is(unmarshalErr, errInvalidName) {
		return header{}, fmt.Errorf("decode object header %s: %w", objectID.String(), unmarshalErr)
	}
	if objectHeader.ObjectID != objectID {
		return header{}, fmt.Errorf("%w: object ID mismatch for %s", errInvalidHeader, objectID.String())
	}
	if unmarshalErr != nil {
		return objectHeader, fmt.Errorf("decode object header %s: %w", objectID.String(), unmarshalErr)
	}
	return objectHeader, nil
}
