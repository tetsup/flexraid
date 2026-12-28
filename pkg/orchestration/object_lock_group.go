package orchestration

import (
	"bytes"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
)

type objectLockMode uint8

const (
	objectLockShared objectLockMode = iota
	objectLockExclusive
)

type objectLockMember struct {
	id     shared.ObjectID
	mode   objectLockMode
	object *runtimeObject
}

// [ObjectLockGroup]
// objectLockGroup acquires namespace Object locks in ObjectID byte order.
// It never holds the Object map lock while waiting for an Object lock.
type objectLockGroup struct {
	layer                 *Orchestration
	mu                    sync.Mutex
	members               map[shared.ObjectID]objectLockMode
	locked                []objectLockMember
	diagnosticID          uint64
	diagnosticOp          string
	acquiredAt            time.Time
	metricsLockRegistered bool
	metricsEvents         []metrics.Event
}

func newObjectLockGroup(layer *Orchestration) *objectLockGroup {
	return &objectLockGroup{layer: layer, members: make(map[shared.ObjectID]objectLockMode)}
}

func (group *objectLockGroup) Add(objectID shared.ObjectID, mode objectLockMode) error {
	if mode != objectLockShared && mode != objectLockExclusive {
		return fmt.Errorf("invalid Object lock mode %d", mode)
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if len(group.locked) != 0 {
		return fmt.Errorf("cannot add Object %s to a locked group", objectID.String())
	}
	if current, exists := group.members[objectID]; exists {
		if mode > current {
			group.members[objectID] = mode
		}
		return nil
	}
	group.members[objectID] = mode
	return nil
}

func (group *objectLockGroup) Lock() error {
	lockStarted := time.Now()
	group.mu.Lock()
	defer group.mu.Unlock()
	if len(group.locked) != 0 {
		return fmt.Errorf("Object lock group is already locked")
	}
	if group.layer.objectLockDiagnostics.enabled {
		group.diagnosticOp = objectLockCaller()
		group.diagnosticID = group.layer.objectLockDiagnostics.begin(group.diagnosticOp)
	}
	ids := make([]shared.ObjectID, 0, len(group.members))
	for id := range group.members {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })

	for {
		// Snapshot Object pointers and release the map lock before waiting.
		group.layer.objectMapMu.RLock()
		snapshot := make(map[shared.ObjectID]*runtimeObject, len(ids))
		for _, id := range ids {
			snapshot[id] = group.layer.objects[id]
		}
		group.layer.objectMapMu.RUnlock()

		for _, id := range ids {
			object := snapshot[id]
			if object == nil {
				continue
			}
			member := objectLockMember{id: id, mode: group.members[id], object: object}
			var timer *time.Timer
			if group.diagnosticID != 0 {
				group.layer.objectLockDiagnostics.waiting(group.diagnosticID, id, member.mode)
				waitStarted := time.Now()
				waiterGoroutineID := currentGoroutineID()
				operation := group.diagnosticOp
				timer = time.AfterFunc(objectLockWaitDiagnosticThreshold, func() {
					group.layer.reportObjectLockWait(operation, id, member.mode, waitStarted, waiterGoroutineID)
				})
			}
			if member.mode == objectLockExclusive {
				member.object.mu.Lock()
			} else {
				member.object.mu.RLock()
			}
			if timer != nil {
				timer.Stop()
			}
			group.layer.objectLockDiagnostics.acquired(group.diagnosticID, member)
			group.locked = append(group.locked, member)
		}

		// Do not return a group for stale pointers if the Object map changed
		// while locks were being acquired.
		group.layer.objectMapMu.RLock()
		stable := true
		for _, id := range ids {
			if group.layer.objects[id] != snapshot[id] {
				stable = false
				break
			}
		}
		group.layer.objectMapMu.RUnlock()
		if stable {
			if group.layer.metrics != nil {
				group.layer.metrics.mu.Lock()
				group.layer.metrics.activeObjectLockGroups++
				group.layer.metrics.mu.Unlock()
				group.metricsLockRegistered = true
			}
			group.acquiredAt = time.Now()
			if group.layer.trace != nil {
				metadata := shared.TraceMetadata{}
				if len(group.locked) == 1 {
					metadata.ObjectID = group.locked[0].id.String()
				}
				if recorder, ok := group.layer.trace.(shared.TraceRecorderWithMetadata); ok {
					recorder.RecordWithMetadata("Orchestration.ObjectLockWait", lockStarted, nil, metadata)
				} else {
					group.layer.trace.Record("Orchestration.ObjectLockWait", lockStarted, nil)
				}
			}
			return nil
		}

		for i := len(group.locked) - 1; i >= 0; i-- {
			member := group.locked[i]
			if member.mode == objectLockExclusive {
				member.object.mu.Unlock()
			} else {
				member.object.mu.RUnlock()
			}
			group.layer.objectLockDiagnostics.released(group.diagnosticID, member.id)
		}
		group.locked = nil
	}
}

func (group *objectLockGroup) addMetricsEvent(event metrics.Event) {
	if event != nil {
		group.metricsEvents = append(group.metricsEvents, event)
	}
}

func (group *objectLockGroup) Unlock() {
	group.mu.Lock()
	for i := len(group.locked) - 1; i >= 0; i-- {
		member := group.locked[i]
		if member.mode == objectLockExclusive {
			member.object.mu.Unlock()
		} else {
			member.object.mu.RUnlock()
		}
		group.layer.objectLockDiagnostics.released(group.diagnosticID, member.id)
	}
	group.locked = nil
	if !group.acquiredAt.IsZero() && group.layer.trace != nil {
		metadata := shared.TraceMetadata{}
		if len(group.members) == 1 {
			for id := range group.members {
				metadata.ObjectID = id.String()
			}
		}
		if recorder, ok := group.layer.trace.(shared.TraceRecorderWithMetadata); ok {
			recorder.RecordWithMetadata("Orchestration.ObjectLockHold", group.acquiredAt, nil, metadata)
		} else {
			group.layer.trace.Record("Orchestration.ObjectLockHold", group.acquiredAt, nil)
		}
		group.acquiredAt = time.Time{}
	}
	group.layer.objectLockDiagnostics.end(group.diagnosticID)
	group.diagnosticID = 0
	events := group.metricsEvents
	group.metricsEvents = nil
	registered := group.metricsLockRegistered
	group.metricsLockRegistered = false
	group.mu.Unlock()
	for _, event := range events {
		group.layer.enqueueRuntimeFactEventLocked(event)
	}
	if registered && group.layer.metrics != nil {
		group.layer.metrics.mu.Lock()
		if group.layer.metrics.activeObjectLockGroups > 0 {
			group.layer.metrics.activeObjectLockGroups--
		}
		group.layer.metrics.mu.Unlock()
	}
	group.layer.dispatchPendingRuntimeMetricsEvents()
}

func (layer *Orchestration) lockObjects(members ...objectLockMemberRequest) (*objectLockGroup, error) {
	group := newObjectLockGroup(layer)
	for _, member := range members {
		if err := group.Add(member.id, member.mode); err != nil {
			return nil, err
		}
	}
	if err := group.Lock(); err != nil {
		return nil, err
	}
	return group, nil
}

type objectLockMemberRequest struct {
	id   shared.ObjectID
	mode objectLockMode
}

// lockNamespaceEntries snapshots named children, then locks all parents and
// entries as one ObjectID-ordered group. It retries if a name changed between
// the snapshot and acquisition.
func (layer *Orchestration) lockNamespaceEntries(mode objectLockMode, includeHardLinkTarget bool, entries ...namespaceLockEntry) (*objectLockGroup, error) {
	for {
		parents := make(map[shared.ObjectID]*runtimeObject, len(entries))
		children := make([]*runtimeObject, len(entries))
		for i, entry := range entries {
			parent := layer.getObject(entry.parentID)
			parents[entry.parentID] = parent
			if parent == nil {
				continue
			}
			parent.mu.RLock()
			children[i] = parent.children[entry.name]
			parent.mu.RUnlock()
		}

		requests := make([]objectLockMemberRequest, 0, len(entries)*2)
		for id := range parents {
			requests = append(requests, objectLockMemberRequest{id: id, mode: mode})
		}
		for _, child := range children {
			requests = append(requests, layer.namespaceEntryLockRequests(child, mode, includeHardLinkTarget)...)
		}
		group, err := layer.lockObjects(requests...)
		if err != nil {
			return nil, err
		}
		valid := true
		for i, entry := range entries {
			parent := parents[entry.parentID]
			if parent != nil && layer.getObject(entry.parentID) != parent {
				valid = false
				break
			}
			if parent == nil {
				if layer.getObject(entry.parentID) != nil {
					valid = false
					break
				}
				continue
			}
			child := children[i]
			if parent.children[entry.name] != child || (child != nil && layer.getObject(child.header.ObjectID) != child) {
				valid = false
				break
			}
		}
		if valid {
			return group, nil
		}
		group.Unlock()
	}
}

func (layer *Orchestration) lockDirectoryContents(objectID shared.ObjectID, mode objectLockMode) (*objectLockGroup, error) {
	for {
		directory := layer.getObject(objectID)
		if directory == nil {
			return layer.lockObjects(objectLockMemberRequest{id: objectID, mode: mode})
		}
		directory.mu.RLock()
		children := make(map[string]*runtimeObject, len(directory.children))
		for name, child := range directory.children {
			children[name] = child
		}
		directory.mu.RUnlock()
		requests := []objectLockMemberRequest{{id: objectID, mode: mode}}
		for _, child := range children {
			requests = append(requests, layer.namespaceEntryLockRequests(child, mode, false)...)
		}
		group, err := layer.lockObjects(requests...)
		if err != nil {
			return nil, err
		}
		current := layer.getObject(objectID)
		stable := current == directory && current != nil && len(current.children) == len(children)
		if stable {
			for name, child := range children {
				if current.children[name] != child || (child != nil && layer.getObject(child.header.ObjectID) != child) {
					stable = false
					break
				}
			}
		}
		if stable {
			return group, nil
		}
		group.Unlock()
	}
}

// lockRenameEntries also locks the destination parent's ancestor chain so
// directory-cycle validation observes a stable path while the rename runs.
func (layer *Orchestration) lockRenameEntries(sourceParentID shared.ObjectID, sourceName string, destinationParentID shared.ObjectID, destinationName string) (*objectLockGroup, error) {
	for {
		sourceParent := layer.getObject(sourceParentID)
		destinationParent := layer.getObject(destinationParentID)
		var source, destination *runtimeObject
		if sourceParent != nil {
			sourceParent.mu.RLock()
			source = sourceParent.children[sourceName]
			sourceParent.mu.RUnlock()
		}
		if destinationParent != nil {
			destinationParent.mu.RLock()
			destination = destinationParent.children[destinationName]
			destinationParent.mu.RUnlock()
		}

		type ancestorSnapshot struct {
			id       shared.ObjectID
			object   *runtimeObject
			parentID *shared.ObjectID
		}
		ancestors := make([]ancestorSnapshot, 0)
		needsAncestorChain := false
		if source != nil {
			source.mu.RLock()
			needsAncestorChain = source.header.Kind == objectKindDirectory
			source.mu.RUnlock()
		}
		if needsAncestorChain {
			seen := make(map[shared.ObjectID]struct{})
			for current := destinationParent; current != nil; {
				id := current.header.ObjectID
				if _, exists := seen[id]; exists {
					break
				}
				seen[id] = struct{}{}
				current.mu.RLock()
				var parentID *shared.ObjectID
				if current.header.ParentID != nil {
					value := *current.header.ParentID
					parentID = &value
				}
				current.mu.RUnlock()
				ancestors = append(ancestors, ancestorSnapshot{id: id, object: current, parentID: parentID})
				if parentID == nil {
					break
				}
				current = layer.getObject(*parentID)
			}
		}

		requests := []objectLockMemberRequest{
			{id: sourceParentID, mode: objectLockExclusive},
			{id: destinationParentID, mode: objectLockExclusive},
		}
		requests = append(requests, layer.objectLockRequestsForObject(source, objectLockExclusive)...)
		requests = append(requests, layer.objectLockRequestsForObject(destination, objectLockExclusive)...)
		for _, ancestor := range ancestors {
			requests = append(requests, objectLockMemberRequest{id: ancestor.id, mode: objectLockShared})
		}
		group, err := layer.lockObjects(requests...)
		if err != nil {
			return nil, err
		}
		valid := layer.getObject(sourceParentID) == sourceParent && layer.getObject(destinationParentID) == destinationParent
		if valid && sourceParent != nil {
			valid = sourceParent.children[sourceName] == source
		}
		if valid && source != nil {
			valid = layer.getObject(source.header.ObjectID) == source
		}
		if valid && destinationParent != nil {
			valid = destinationParent.children[destinationName] == destination
		}
		if valid && destination != nil {
			valid = layer.getObject(destination.header.ObjectID) == destination
		}
		if valid {
			for _, ancestor := range ancestors {
				if layer.getObject(ancestor.id) != ancestor.object {
					valid = false
					break
				}
				var currentParent *shared.ObjectID
				if ancestor.object.header.ParentID != nil {
					value := *ancestor.object.header.ParentID
					currentParent = &value
				}
				if (currentParent == nil) != (ancestor.parentID == nil) || (currentParent != nil && *currentParent != *ancestor.parentID) {
					valid = false
					break
				}
			}
		}
		if valid {
			return group, nil
		}
		group.Unlock()
	}
}

type namespaceLockEntry struct {
	parentID shared.ObjectID
	name     string
}

func (layer *Orchestration) getObject(objectID shared.ObjectID) *runtimeObject {
	layer.objectMapMu.RLock()
	defer layer.objectMapMu.RUnlock()
	return layer.objects[objectID]
}

func (layer *Orchestration) lockGetAttrObjects(objectID shared.ObjectID) (*objectLockGroup, error) {
	object := layer.getObject(objectID)
	if object != nil {
		layer.lockObjectSharedForInspection(object, "lockGetAttrObjects")
		kind := object.header.Kind
		object.mu.RUnlock()
		if kind == objectKindDirectory {
			return layer.lockDirectoryContents(objectID, objectLockShared)
		}
	}
	return layer.lockFileObjects(objectID, objectLockShared)
}

func (layer *Orchestration) namespaceEntryLockRequests(object *runtimeObject, mode objectLockMode, includeHardLinkTarget bool) []objectLockMemberRequest {
	if object == nil {
		return nil
	}
	object.mu.RLock()
	requests := []objectLockMemberRequest{{id: object.header.ObjectID, mode: mode}}
	if includeHardLinkTarget && object.header.Kind == objectKindHardLink && object.header.TargetID != nil {
		requests = append(requests, objectLockMemberRequest{id: *object.header.TargetID, mode: mode})
	}
	object.mu.RUnlock()
	return requests
}

func (layer *Orchestration) objectLockRequestsForObject(object *runtimeObject, mode objectLockMode) []objectLockMemberRequest {
	if object == nil {
		return nil
	}
	object.mu.RLock()
	requests := []objectLockMemberRequest{{id: object.header.ObjectID, mode: mode}}
	if object.header.Kind == objectKindHardLink && object.header.TargetID != nil {
		requests = append(requests, objectLockMemberRequest{id: *object.header.TargetID, mode: mode})
	}
	if object.file != nil && object.file.objectID != object.header.ObjectID {
		requests = append(requests, objectLockMemberRequest{id: object.file.objectID, mode: mode})
	}
	object.mu.RUnlock()
	return requests
}

func (layer *Orchestration) lockFileObjects(objectID shared.ObjectID, mode objectLockMode) (*objectLockGroup, error) {
	return layer.lockFileObjectsWithModes(objectID, mode, mode)
}

func (layer *Orchestration) lockFileObjectsWithModes(objectID shared.ObjectID, objectMode, backingMode objectLockMode) (*objectLockGroup, error) {
	for {
		object := layer.getObject(objectID)
		requestMode := objectMode
		var backingID shared.ObjectID
		if object != nil {
			object.mu.RLock()
			if object.file == nil {
				requestMode = backingMode
			} else {
				backingID = object.file.objectID
			}
			object.mu.RUnlock()
		}
		requests := []objectLockMemberRequest{{id: objectID, mode: requestMode}}
		if object != nil && backingID != (shared.ObjectID{}) {
			requests = append(requests, objectLockMemberRequest{id: backingID, mode: backingMode})
		}
		group, err := layer.lockObjects(requests...)
		if err != nil {
			return nil, err
		}
		current := layer.getObject(objectID)
		if current == object && (current == nil || current.file == nil || current.file.objectID == backingID) {
			return group, nil
		}
		group.Unlock()
	}
}

func (layer *Orchestration) lockHandleObject(handle *FileHandle, mode objectLockMode) (*objectLockGroup, error) {
	if handle == nil {
		return layer.lockObjects()
	}
	handle.mu.RLock()
	file := handle.runtimeFile
	handle.mu.RUnlock()
	if file == nil {
		return layer.lockObjects()
	}
	return layer.lockFileObjects(file.objectID, mode)
}

// [OrchestrationMapSynchronization]
// MetricsMutation: namespace-object-created-removed
func (layer *Orchestration) putObject(id shared.ObjectID, object *runtimeObject) {
	if object != nil && object.header.Kind == objectKindFile && object.file != nil && layer.metrics != nil {
		file := object.file
		file.metricsLockIdentityChanged = func(stripeID uint64, present bool, revision uint64) {
			layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationStripeCacheLockChanged{ObjectID: file.objectID, StripeID: stripeID, Present: present, Revision: revision})
		}
		file.metricsDispatch = layer.dispatchPendingRuntimeMetricsEvents
	}
	layer.objectMapMu.Lock()
	_, existed := layer.objects[id]
	if layer.objects == nil {
		layer.objects = make(map[shared.ObjectID]*runtimeObject)
	}
	layer.objects[id] = object
	if !existed {
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationObjectMembershipChanged{ObjectID: id, Present: true})
		if object != nil && object.header.Kind == objectKindFile && object.file != nil {
			file := object.file
			file.stripeCacheMu.Lock()
			if file.stripeCacheRevision == 0 {
				file.stripeCacheRevision = 1
			}
			entries := make([]metrics.OrchestrationStripeCacheEntryChanged, 0, len(file.stripeCache))
			for stripeID, entry := range file.stripeCache {
				if entry == nil {
					continue
				}
				entries = append(entries, metrics.OrchestrationStripeCacheEntryChanged{ObjectID: file.objectID, StripeID: stripeID, SizeBytes: uint64(len(entry.data)), Present: true, Revision: file.stripeCacheRevision})
			}
			file.stripeCacheMu.Unlock()
			for _, event := range entries {
				layer.enqueueRuntimeFactEventLocked(event)
			}
		}
	}
	layer.objectMapMu.Unlock()
}

// MetricsMutation: namespace-object-created-removed
func (layer *Orchestration) deleteObject(id shared.ObjectID) {
	layer.objectMapMu.Lock()
	_, existed := layer.objects[id]
	delete(layer.objects, id)
	if existed {
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationObjectMembershipChanged{ObjectID: id, Present: false})
	}
	layer.objectMapMu.Unlock()
}

// snapshotDirectoryEntries copies parent/name bindings while the caller holds
// shared locks for every current Object.
func snapshotDirectoryEntries(objects map[shared.ObjectID]*runtimeObject) ([]metrics.DirectoryEntryIdentity, error) {
	entries := make([]metrics.DirectoryEntryIdentity, 0)
	for _, parent := range objects {
		if parent == nil || parent.header.Kind != objectKindDirectory {
			continue
		}
		for name, child := range parent.children {
			if child == nil {
				return nil, fmt.Errorf("Directory %s contains nil child %q", parent.header.ObjectID.String(), name)
			}
			entries = append(entries, metrics.DirectoryEntryIdentity{ParentID: parent.header.ObjectID, Name: name, ObjectID: child.header.ObjectID, ObjectKind: child.header.Kind})
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].ParentID != entries[j].ParentID {
			return bytes.Compare(entries[i].ParentID[:], entries[j].ParentID[:]) < 0
		}
		return entries[i].Name < entries[j].Name
	})
	return entries, nil
}

// [OrchestrationMapSynchronization]
func (layer *Orchestration) snapshotObjects() map[shared.ObjectID]*runtimeObject {
	layer.objectMapMu.RLock()
	defer layer.objectMapMu.RUnlock()
	result := make(map[shared.ObjectID]*runtimeObject, len(layer.objects))
	for id, object := range layer.objects {
		result[id] = object
	}
	return result
}
func (layer *Orchestration) objectCount() int {
	layer.objectMapMu.RLock()
	defer layer.objectMapMu.RUnlock()
	return len(layer.objects)
}
func (layer *Orchestration) rootObject() *runtimeObject {
	layer.objectMapMu.RLock()
	defer layer.objectMapMu.RUnlock()
	return layer.root
}
func (layer *Orchestration) setRoot(object *runtimeObject) {
	layer.objectMapMu.Lock()
	defer layer.objectMapMu.Unlock()
	layer.root = object
}

// [OrchestrationMapSynchronization]
// MetricsMutation: namespace-object-state-changed
func (layer *Orchestration) putHeader(id shared.ObjectID, value header) {
	layer.headerMapMu.Lock()
	_, existed := layer.headers[id]
	if layer.headers == nil {
		layer.headers = make(map[shared.ObjectID]header)
	}
	layer.headers[id] = value
	if !existed {
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationHeaderMembershipChanged{ObjectID: id, Present: true})
	}
	object := metrics.NamespaceObjectState{ObjectID: id, Kind: value.Kind, Name: value.Name, Mode: value.Mode, UID: value.UID, GID: value.GID, Size: value.Size, Deleted: value.Deleted, Atime: value.Atime, Mtime: value.Mtime, Ctime: value.Ctime, Present: true}
	if value.ParentID != nil {
		object.ParentID = *value.ParentID
		object.HasParent = true
	}
	if value.TargetID != nil {
		object.TargetID = *value.TargetID
		object.HasTarget = true
	}
	layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationNamespaceObjectChanged{Object: object})
	layer.headerMapMu.Unlock()
}
func (layer *Orchestration) headerCount() int {
	layer.headerMapMu.RLock()
	defer layer.headerMapMu.RUnlock()
	return len(layer.headers)
}
func (layer *Orchestration) deleteHeader(id shared.ObjectID) {
	layer.headerMapMu.Lock()
	_, existed := layer.headers[id]
	delete(layer.headers, id)
	if existed {
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationHeaderMembershipChanged{ObjectID: id, Present: false})
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationNamespaceObjectChanged{Object: metrics.NamespaceObjectState{ObjectID: id, Present: false}})
	}
	layer.headerMapMu.Unlock()
}
func (layer *Orchestration) isProtected(id shared.ObjectID) bool {
	layer.protectedObjectsMu.RLock()
	defer layer.protectedObjectsMu.RUnlock()
	_, ok := layer.protectedObjects[id]
	return ok
}

// MetricsMutation: protected-object-changed
func (layer *Orchestration) addProtected(id shared.ObjectID) {
	layer.protectedObjectsMu.Lock()
	_, existed := layer.protectedObjects[id]
	if layer.protectedObjects == nil {
		layer.protectedObjects = make(map[shared.ObjectID]struct{})
	}
	layer.protectedObjects[id] = struct{}{}
	if !existed {
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationProtectedObjectChanged{ObjectID: id, Present: true})
	}
	layer.protectedObjectsMu.Unlock()
	if !existed {
		layer.dispatchPendingRuntimeMetricsEvents()
	}
}

// protectedCount is an Inspect / startup diagnostic projection, not a Metrics Producer.
func (layer *Orchestration) protectedCount() int {
	layer.protectedObjectsMu.RLock()
	defer layer.protectedObjectsMu.RUnlock()
	return len(layer.protectedObjects)
}

func (layer *Orchestration) snapshotProtected() map[shared.ObjectID]struct{} {
	layer.protectedObjectsMu.RLock()
	defer layer.protectedObjectsMu.RUnlock()
	result := make(map[shared.ObjectID]struct{}, len(layer.protectedObjects))
	for id := range layer.protectedObjects {
		result[id] = struct{}{}
	}
	return result
}

// [OrchestrationMapSynchronization]
// MetricsMutation: deletion-queue-entry-changed
func (layer *Orchestration) enqueueDeletion(id shared.ObjectID) {
	layer.deletionQueueMu.Lock()
	_, existed := layer.deletionQueue[id]
	if layer.deletionQueue == nil {
		layer.deletionQueue = make(map[shared.ObjectID]struct{})
	}
	layer.deletionQueue[id] = struct{}{}
	if !existed {
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationDeletionQueueEntryChanged{ObjectID: id, Present: true})
	}
	layer.deletionQueueMu.Unlock()
	if !existed {
		layer.dispatchPendingRuntimeMetricsEvents()
	}
}

// MetricsMutation: deletion-queue-entry-changed
func (layer *Orchestration) removeDeletion(id shared.ObjectID) {
	layer.deletionQueueMu.Lock()
	_, existed := layer.deletionQueue[id]
	delete(layer.deletionQueue, id)
	if existed {
		layer.enqueueRuntimeFactEventLocked(metrics.OrchestrationDeletionQueueEntryChanged{ObjectID: id, Present: false})
	}
	layer.deletionQueueMu.Unlock()
	if existed {
		layer.dispatchPendingRuntimeMetricsEvents()
	}
}

func (layer *Orchestration) snapshotDeletionQueue() []shared.ObjectID {
	layer.deletionQueueMu.RLock()
	defer layer.deletionQueueMu.RUnlock()
	ids := make([]shared.ObjectID, 0, len(layer.deletionQueue))
	for id := range layer.deletionQueue {
		ids = append(ids, id)
	}
	return ids
}
func (layer *Orchestration) deletionCount() int {
	layer.deletionQueueMu.RLock()
	defer layer.deletionQueueMu.RUnlock()
	return len(layer.deletionQueue)
}

func (layer *Orchestration) lockAllObjects(mode objectLockMode) (*objectLockGroup, error) {
	for {
		objects := layer.snapshotObjects()
		requests := make([]objectLockMemberRequest, 0, len(objects))
		for id := range objects {
			requests = append(requests, objectLockMemberRequest{id: id, mode: mode})
		}
		group, err := layer.lockObjects(requests...)
		if err != nil {
			return nil, err
		}
		current := layer.snapshotObjects()
		stable := len(objects) == len(current)
		if stable {
			for id, object := range objects {
				if current[id] != object {
					stable = false
					break
				}
			}
		}
		if stable {
			return group, nil
		}
		group.Unlock()
	}
}
