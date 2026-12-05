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
		isRoot := !objectHeader.Deleted && objectHeader.Kind == objectKindDirectory && objectHeader.ParentID == nil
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
		state.headers[initial.objectID] = objectHeader
		object := &runtimeObject{header: objectHeader}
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
		state.objects[initial.objectID] = object
		if objectHeader.Deleted {
			state.deletionQueue[initial.objectID] = struct{}{}
		}
	}

	buildNamespace(state.objects, state.protectedObjects)
	if err := state.inspect(); err != nil {
		return err
	}

	if layer.metrics == nil {
		layer.metrics = newMetricsCollector()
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
