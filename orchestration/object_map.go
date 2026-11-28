package orchestration

import "github.com/tetsup/flexraid/pkg/shared"

// Basic accessors for objects and headers, preserving the existing API used elsewhere.

func (layer *Orchestration) getObject(id shared.ObjectID) (*runtimeObject, bool) {
    layer.mapMu.RLock()
    obj, ok := layer.objects[id]
    layer.mapMu.RUnlock()
    return obj, ok
}

func (layer *Orchestration) object(id shared.ObjectID) *runtimeObject {
    obj, _ := layer.getObject(id)
    return obj
}

func (layer *Orchestration) putObject(id shared.ObjectID, obj *runtimeObject) {
    layer.mapMu.Lock()
    if layer.objects == nil {
        layer.objects = make(map[shared.ObjectID]*runtimeObject)
    }
    layer.objects[id] = obj
    layer.mapMu.Unlock()
}

func (layer *Orchestration) deleteObject(id shared.ObjectID) {
    layer.mapMu.Lock()
    delete(layer.objects, id)
    layer.mapMu.Unlock()
}

func (layer *Orchestration) getHeader(id shared.ObjectID) (header, bool) {
    layer.mapMu.RLock()
    h, ok := layer.headers[id]
    layer.mapMu.RUnlock()
    return h, ok
}

func (layer *Orchestration) headerValue(id shared.ObjectID) header {
    h, _ := layer.getHeader(id)
    return h
}

func (layer *Orchestration) putHeader(id shared.ObjectID, h header) {
    layer.mapMu.Lock()
    if layer.headers == nil {
        layer.headers = make(map[shared.ObjectID]header)
    }
    layer.headers[id] = h
    layer.mapMu.Unlock()
}

func (layer *Orchestration) deleteHeader(id shared.ObjectID) {
    layer.mapMu.Lock()
    delete(layer.headers, id)
    layer.mapMu.Unlock()
}

// objectHeaderSnapshot returns independent copies of the two maps. Object pointers remain
// protected by their own per‑Object locks.
func (layer *Orchestration) objectHeaderSnapshot() (map[shared.ObjectID]*runtimeObject, map[shared.ObjectID]header) {
    layer.mapMu.RLock()
    objs := make(map[shared.ObjectID]*runtimeObject, len(layer.objects))
    for k, v := range layer.objects {
        objs[k] = v
    }
    hdrs := make(map[shared.ObjectID]header, len(layer.headers))
    for k, v := range layer.headers {
        hdrs[k] = v
    }
    layer.mapMu.RUnlock()
    return objs, hdrs
}

func (layer *Orchestration) objectHeaderCounts() (int, int) {
    layer.mapMu.RLock()
    o, h := len(layer.objects), len(layer.headers)
    layer.mapMu.RUnlock()
    return o, h
}

// Additional helpers introduced by the current task.

func (layer *Orchestration) addObject(id shared.ObjectID, obj *runtimeObject) {
    layer.mapMu.Lock()
    layer.objects[id] = obj
    layer.mapMu.Unlock()
}

func (layer *Orchestration) replaceObject(id shared.ObjectID, obj *runtimeObject) {
    layer.mapMu.Lock()
    layer.objects[id] = obj
    layer.mapMu.Unlock()
}

func (layer *Orchestration) addHeader(id shared.ObjectID, h header) {
    layer.mapMu.Lock()
    layer.headers[id] = h
    layer.mapMu.Unlock()
}

func (layer *Orchestration) replaceHeader(id shared.ObjectID, h header) {
    layer.mapMu.Lock()
    layer.headers[id] = h
    layer.mapMu.Unlock()
}

func (layer *Orchestration) snapshotObjects() map[shared.ObjectID]*runtimeObject {
    layer.mapMu.RLock()
    copyMap := make(map[shared.ObjectID]*runtimeObject, len(layer.objects))
    for k, v := range layer.objects {
        copyMap[k] = v
    }
    layer.mapMu.RUnlock()
    return copyMap
}

func (layer *Orchestration) snapshotHeaders() map[shared.ObjectID]header {
    layer.mapMu.RLock()
    copyMap := make(map[shared.ObjectID]header, len(layer.headers))
    for k, v := range layer.headers {
        copyMap[k] = v
    }
    layer.mapMu.RUnlock()
    return copyMap
}
