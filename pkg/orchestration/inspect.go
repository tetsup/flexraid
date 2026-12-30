package orchestration

import (
	"errors"
	"fmt"
	"github.com/tetsup/flexraid/pkg/metrics"

	"github.com/tetsup/flexraid/pkg/shared"
)

var errInvalidNamespace = errors.New("invalid namespace")

func (layer *Orchestration) inspect() error {
	roots := make([]*runtimeObject, 0, 1)
	for _, object := range layer.snapshotObjects() {
		h := object.header
		if !h.Deleted && h.Kind == objectKindDirectory && h.ParentID == nil {
			roots = append(roots, object)
		}
	}
	if len(roots) != 1 {
		return fmt.Errorf("%w: expected exactly one root directory, found %d", errInvalidNamespace, len(roots))
	}
	root := roots[0]

	reachable := make(map[shared.ObjectID]struct{}, layer.objectCount())
	reachableFiles := make(map[shared.ObjectID]struct{})
	queue := []*runtimeObject{root}
	for len(queue) > 0 {
		object := queue[0]
		queue = queue[1:]
		id := object.header.ObjectID
		if _, exists := reachable[id]; exists {
			continue
		}
		reachable[id] = struct{}{}
		if object.header.Kind == objectKindHardLink && object.file != nil {
			reachableFiles[object.file.objectID] = struct{}{}
		}
		for _, child := range object.children {
			queue = append(queue, child)
		}
	}

	for id, object := range layer.snapshotObjects() {
		if object.header.Deleted {
			continue
		}
		switch object.header.Kind {
		case objectKindFile:
			_, directlyReachable := reachable[id]
			_, referenced := reachableFiles[id]
			if !directlyReachable && !referenced {
				layer.addProtected(id)
				if !layer.hasInitializationWarning(id) {
					layer.addInitializationWarning(id, "File has neither a reachable parent entry nor a reachable HardLink")
				}
			}
		default:
			if _, exists := reachable[id]; !exists {
				layer.addProtected(id)
				if !layer.hasInitializationWarning(id) {
					layer.addInitializationWarning(id, "Object is not reachable from root or was excluded from Namespace")
				}
			}
		}
	}

	for id := range layer.snapshotProtected() {
		if object := layer.getObject(id); object != nil && !object.header.Deleted && !layer.hasInitializationWarning(id) {
			layer.addInitializationWarning(id, "Object was protected from Cleanup due to an integrity violation")
		}
		layer.removeDeletion(id)
	}
	layer.setRoot(root)
	return nil
}

// MetricsMutation: initialization-warning-changed
func (layer *Orchestration) addInitializationWarning(id shared.ObjectID, reason string) {
	layer.warningsMu.Lock()
	for _, warning := range layer.warnings {
		if warning.objectID == id && warning.reason == reason {
			layer.warningsMu.Unlock()
			return
		}
	}
	layer.warnings = append(layer.warnings, initializationWarning{objectID: id, reason: reason})
	layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationInitializationWarningChanged{ObjectID: id, Reason: reason, Present: true})
	layer.warningsMu.Unlock()
	layer.dispatchPendingRuntimeMetricsEvents()
	if layer.logger != nil {
		layer.logger.Warn("orchestration initialization skipped inconsistent object", "object_id", id.String(), "reason", reason)
	}
}

// initializationWarningCount is an Inspect / startup diagnostic projection, not a Metrics Producer.
func (layer *Orchestration) initializationWarningCount() int {
	layer.warningsMu.RLock()
	defer layer.warningsMu.RUnlock()
	return len(layer.warnings)
}

func (layer *Orchestration) hasInitializationWarning(id shared.ObjectID) bool {
	layer.warningsMu.RLock()
	defer layer.warningsMu.RUnlock()
	for _, warning := range layer.warnings {
		if warning.objectID == id {
			return true
		}
	}
	return false
}

func (layer *Orchestration) snapshotInitializationWarnings() []initializationWarning {
	layer.warningsMu.RLock()
	defer layer.warningsMu.RUnlock()
	return append([]initializationWarning(nil), layer.warnings...)
}

// [HardLinkCount]
// rebuildHardLinkCounts derives each backing File's reachable namespace link
// count once after initialization has resolved the complete namespace.
func (layer *Orchestration) rebuildHardLinkCounts() {
	for _, object := range layer.snapshotObjects() {
		if object.file != nil && object.header.Kind == objectKindFile {
			object.file.linkCount = 0
		}
	}
	if layer.rootObject() == nil {
		return
	}
	visited := make(map[*runtimeObject]struct{})
	queue := []*runtimeObject{layer.rootObject()}
	for len(queue) > 0 {
		object := queue[0]
		queue = queue[1:]
		if _, exists := visited[object]; exists {
			continue
		}
		visited[object] = struct{}{}
		switch object.header.Kind {
		case objectKindFile:
			if object.file != nil {
				object.file.linkCount++
			}
		case objectKindHardLink:
			if object.file != nil {
				object.file.linkCount++
			}
		case objectKindDirectory:
			for _, child := range object.children {
				queue = append(queue, child)
			}
		}
	}
}
