package orchestration

import (
	"bytes"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

const (
	objectLockWaitDiagnosticThreshold = 5 * time.Second
	objectLockWaitLogInterval         = 30 * time.Second
)

type objectLockDiagnosticMember struct {
	ObjectID   string        `json:"object_id"`
	Mode       string        `json:"mode"`
	AcquiredAt time.Time     `json:"acquired_at"`
	HeldFor    time.Duration `json:"held_for"`
}

type objectLockDiagnosticGroup struct {
	ID              uint64                       `json:"id"`
	Operation       string                       `json:"operation"`
	GoroutineID     uint64                       `json:"goroutine_id"`
	StartedAt       time.Time                    `json:"started_at"`
	WaitObjectID    string                       `json:"wait_object_id,omitempty"`
	WaitMode        string                       `json:"wait_mode,omitempty"`
	WaitStartedAt   time.Time                    `json:"wait_started_at,omitempty"`
	Members         []objectLockDiagnosticMember `json:"members"`
	AcquisitionSite string                       `json:"acquisition_site"`
}

type objectLockDiagnostics struct {
	enabled      bool
	mu           sync.Mutex
	nextID       uint64
	groups       map[uint64]*objectLockDiagnosticGroup
	lastReported map[shared.ObjectID]time.Time
	suppressed   map[shared.ObjectID]uint64
}

func (diagnostics *objectLockDiagnostics) begin(operation string) uint64 {
	if !diagnostics.enabled {
		return 0
	}
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	if diagnostics.groups == nil {
		diagnostics.groups = make(map[uint64]*objectLockDiagnosticGroup)
	}
	diagnostics.nextID++
	id := diagnostics.nextID
	diagnostics.groups[id] = &objectLockDiagnosticGroup{
		ID: id, Operation: operation, GoroutineID: currentGoroutineID(),
		StartedAt: time.Now(), AcquisitionSite: operation,
	}
	return id
}

func (diagnostics *objectLockDiagnostics) waiting(id uint64, objectID shared.ObjectID, mode objectLockMode) {
	if id == 0 {
		return
	}
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	if group := diagnostics.groups[id]; group != nil {
		group.WaitObjectID = objectID.String()
		group.WaitMode = objectLockModeName(mode)
		group.WaitStartedAt = time.Now()
	}
}

func (diagnostics *objectLockDiagnostics) acquired(id uint64, member objectLockMember) {
	if id == 0 {
		return
	}
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	if group := diagnostics.groups[id]; group != nil {
		group.WaitObjectID = ""
		group.WaitMode = ""
		group.WaitStartedAt = time.Time{}
		group.Members = append(group.Members, objectLockDiagnosticMember{
			ObjectID: member.id.String(), Mode: objectLockModeName(member.mode), AcquiredAt: time.Now(),
		})
	}
}

func (diagnostics *objectLockDiagnostics) released(id uint64, objectID shared.ObjectID) {
	if id == 0 {
		return
	}
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	if group := diagnostics.groups[id]; group != nil {
		for i := len(group.Members) - 1; i >= 0; i-- {
			if group.Members[i].ObjectID == objectID.String() {
				group.Members = append(group.Members[:i], group.Members[i+1:]...)
				break
			}
		}
	}
}

func (diagnostics *objectLockDiagnostics) end(id uint64) {
	if id == 0 {
		return
	}
	diagnostics.mu.Lock()
	delete(diagnostics.groups, id)
	diagnostics.mu.Unlock()
}

func (diagnostics *objectLockDiagnostics) allowReport(objectID shared.ObjectID) (bool, uint64) {
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	if diagnostics.lastReported == nil {
		diagnostics.lastReported = make(map[shared.ObjectID]time.Time)
		diagnostics.suppressed = make(map[shared.ObjectID]uint64)
	}
	now := time.Now()
	if last := diagnostics.lastReported[objectID]; !last.IsZero() && now.Sub(last) < objectLockWaitLogInterval {
		diagnostics.suppressed[objectID]++
		return false, 0
	}
	diagnostics.lastReported[objectID] = now
	suppressed := diagnostics.suppressed[objectID]
	delete(diagnostics.suppressed, objectID)
	return true, suppressed
}

func (diagnostics *objectLockDiagnostics) waitingCount(objectID shared.ObjectID) int {
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	count := 0
	for _, group := range diagnostics.groups {
		if group.WaitObjectID == objectID.String() {
			count++
		}
	}
	return count
}

func (diagnostics *objectLockDiagnostics) holders(objectID shared.ObjectID) []objectLockDiagnosticGroup {
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	now := time.Now()
	var result []objectLockDiagnosticGroup
	for _, group := range diagnostics.groups {
		copy := *group
		copy.Members = append([]objectLockDiagnosticMember(nil), group.Members...)
		for i := range copy.Members {
			copy.Members[i].HeldFor = now.Sub(copy.Members[i].AcquiredAt)
		}
		for _, member := range copy.Members {
			if member.ObjectID == objectID.String() {
				result = append(result, copy)
				break
			}
		}
	}
	return result
}

func (layer *Orchestration) reportObjectLockWait(operation string, objectID shared.ObjectID, mode objectLockMode, started time.Time, goroutineID uint64) {
	if !layer.objectLockDiagnostics.enabled || layer.logger == nil {
		return
	}
	allowed, suppressed := layer.objectLockDiagnostics.allowReport(objectID)
	if !allowed {
		return
	}
	holders := layer.objectLockDiagnostics.holders(objectID)
	waiterCount := layer.objectLockDiagnostics.waitingCount(objectID)
	layer.logger.Error("Object lock wait exceeded diagnostic threshold",
		"waiter_operation", operation,
		"waiter_object_id", objectID.String(),
		"waiter_mode", objectLockModeName(mode),
		"wait_duration", time.Since(started),
		"waiter_goroutine_id", goroutineID,
		"waiting_group_count", waiterCount,
		"suppressed_wait_events", suppressed,
		"active_lock_holders", holders,
	)
}

func (layer *Orchestration) lockObjectSharedForInspection(object *runtimeObject, operation string) {
	if !layer.objectLockDiagnostics.enabled {
		object.mu.RLock()
		return
	}
	started := time.Now()
	goroutineID := currentGoroutineID()
	timer := time.AfterFunc(objectLockWaitDiagnosticThreshold, func() {
		layer.reportObjectLockWait(operation, object.header.ObjectID, objectLockShared, started, goroutineID)
	})
	object.mu.RLock()
	timer.Stop()
}

func currentGoroutineID() uint64 {
	var buffer [64]byte
	n := runtime.Stack(buffer[:], false)
	fields := bytes.Fields(buffer[:n])
	if len(fields) < 2 {
		return 0
	}
	id, _ := strconv.ParseUint(string(fields[1]), 10, 64)
	return id
}

func objectLockModeName(mode objectLockMode) string {
	if mode == objectLockExclusive {
		return "exclusive"
	}
	return "shared"
}

func objectLockCaller() string {
	var pcs [16]uintptr
	n := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		function := frame.Function
		if function != "" && !strings.Contains(function, "objectLockCaller") &&
			!strings.Contains(function, "objectLockGroup).Lock") &&
			!(strings.Contains(function, "Orchestration).lock")) {
			return fmt.Sprintf("%s (%s:%d)", function, strings.TrimPrefix(frame.File, "/workspace/flexraid/"), frame.Line)
		}
		if !more {
			break
		}
	}
	return "unknown"
}
