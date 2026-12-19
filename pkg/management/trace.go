package management

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

const traceSpanLimit = 500_000

// TraceSpan records one completed layer operation using monotonic offsets.
type TraceSpan struct {
	ID         uint64 `json:"id"`
	ParentID   uint64 `json:"parent_id,omitempty"`
	Operation  string `json:"operation"`
	StartNS    int64  `json:"start_ns"`
	DurationNS int64  `json:"duration_ns"`
	Error      string `json:"error,omitempty"`
	ObjectID   string `json:"object_id,omitempty"`
	StripeID   string `json:"stripe_id,omitempty"`
}

type TraceSnapshot struct {
	StartedAtUnixNS int64       `json:"started_at_unix_ns"`
	Enabled         bool        `json:"enabled"`
	Dropped         uint64      `json:"dropped"`
	Spans           []TraceSpan `json:"spans"`
}

type traceRecorder struct {
	mu           sync.Mutex
	enabled      atomic.Bool
	origin       time.Time
	originUnixNS int64
	nextID       uint64
	dropped      uint64
	spans        []TraceSpan
	cached       *TraceSnapshot
}

func newTraceRecorder() *traceRecorder { return &traceRecorder{} }

func (r *traceRecorder) start() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spans = nil
	r.cached = nil
	r.dropped = 0
	r.nextID = 0
	r.origin = time.Now()
	r.originUnixNS = r.origin.UnixNano()
	r.enabled.Store(true)
}

func (r *traceRecorder) stop() {
	r.mu.Lock()
	r.enabled.Store(false)
	r.mu.Unlock()
}

func (r *traceRecorder) IsEnabled() bool {
	return r.enabled.Load()
}

func (r *traceRecorder) Record(operation string, started time.Time, err error) {
	r.RecordWithMetadata(operation, started, err, shared.TraceMetadata{})
}

func (r *traceRecorder) RecordWithMetadata(operation string, started time.Time, err error, metadata shared.TraceMetadata) {
	if !r.enabled.Load() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.enabled.Load() {
		return
	}
	if len(r.spans) >= traceSpanLimit {
		r.dropped++
		return
	}
	r.nextID++
	span := TraceSpan{
		ID: r.nextID, Operation: operation,
		StartNS: started.Sub(r.origin).Nanoseconds(), DurationNS: time.Since(started).Nanoseconds(),
		ObjectID: metadata.ObjectID, StripeID: metadata.StripeID,
	}
	if err != nil {
		span.Error = err.Error()
	}
	r.spans = append(r.spans, span)
}

func (r *traceRecorder) snapshot() TraceSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.enabled.Load() && r.cached != nil {
		return *r.cached
	}

	spans := append([]TraceSpan(nil), r.spans...)
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].StartNS == spans[j].StartNS {
			return spans[i].DurationNS > spans[j].DurationNS
		}
		return spans[i].StartNS < spans[j].StartNS
	})
	stack := make([]int, 0, len(spans))
	for index := range spans {
		currentEnd := spans[index].StartNS + spans[index].DurationNS
		for len(stack) > 0 {
			parent := spans[stack[len(stack)-1]]
			parentEnd := parent.StartNS + parent.DurationNS
			if parentEnd < currentEnd || parentEnd <= spans[index].StartNS {
				stack = stack[:len(stack)-1]
				continue
			}
			break
		}
		if len(stack) > 0 {
			spans[index].ParentID = spans[stack[len(stack)-1]].ID
		}
		stack = append(stack, index)
	}
	snapshot := TraceSnapshot{StartedAtUnixNS: r.originUnixNS, Enabled: r.enabled.Load(), Dropped: r.dropped, Spans: spans}
	if !snapshot.Enabled {
		r.cached = &snapshot
	}
	return snapshot
}

type StartTraceRequest struct{ Context context.Context }
type StartTraceResponse struct{}
type StopTraceRequest struct{ Context context.Context }
type StopTraceResponse struct{}
type GetTraceRequest struct {
	Context context.Context
	Offset  int
	Limit   int
}
type GetTraceResponse struct {
	Trace      TraceSnapshot
	Offset     int
	TotalSpans int
	NextOffset int
}

func (layer *Management) StartTrace(request StartTraceRequest) (StartTraceResponse, error) {
	if err := layer.admit(operationNatureObservation); err != nil {
		return StartTraceResponse{}, err
	}
	if request.Context == nil {
		return StartTraceResponse{}, errors.New("trace context is required")
	}
	if err := request.Context.Err(); err != nil {
		return StartTraceResponse{}, err
	}
	layer.trace.start()
	return StartTraceResponse{}, nil
}
func (layer *Management) StopTrace(request StopTraceRequest) (StopTraceResponse, error) {
	if err := layer.admit(operationNatureObservation); err != nil {
		return StopTraceResponse{}, err
	}
	if request.Context == nil {
		return StopTraceResponse{}, errors.New("trace context is required")
	}
	if err := request.Context.Err(); err != nil {
		return StopTraceResponse{}, err
	}
	layer.trace.stop()
	return StopTraceResponse{}, nil
}
func (layer *Management) GetTrace(request GetTraceRequest) (GetTraceResponse, error) {
	if err := layer.admit(operationNatureObservation); err != nil {
		return GetTraceResponse{}, err
	}
	if request.Context == nil {
		return GetTraceResponse{}, errors.New("trace context is required")
	}
	if err := request.Context.Err(); err != nil {
		return GetTraceResponse{}, err
	}
	if request.Offset < 0 {
		return GetTraceResponse{}, errors.New("trace offset must not be negative")
	}
	limit := request.Limit
	if limit == 0 {
		limit = 10_000
	}
	if limit < 1 || limit > 10_000 {
		return GetTraceResponse{}, errors.New("trace page limit must be between 1 and 10000")
	}
	snapshot := layer.trace.snapshot()
	total := len(snapshot.Spans)
	if request.Offset > total {
		return GetTraceResponse{}, errors.New("trace offset exceeds span count")
	}
	end := request.Offset + limit
	if end > total {
		end = total
	}
	snapshot.Spans = snapshot.Spans[request.Offset:end]
	next := end
	if next == total {
		next = 0
	}
	return GetTraceResponse{Trace: snapshot, Offset: request.Offset, TotalSpans: total, NextOffset: next}, nil
}
