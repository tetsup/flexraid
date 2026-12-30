package management

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

func TestTraceRecorderIsDisabledByDefaultAndCanBeToggled(t *testing.T) {
	recorder := newTraceRecorder()
	started := time.Now()
	recorder.Record("ignored", started, nil)
	if recorder.IsEnabled() {
		t.Fatal("trace unexpectedly enabled by default")
	}
	if got := recorder.snapshot(); got.Enabled || len(got.Spans) != 0 {
		t.Fatalf("default trace snapshot = %+v, want disabled and empty", got)
	}

	recorder.start()
	if !recorder.IsEnabled() {
		t.Fatal("trace not enabled after start")
	}
	started = time.Now()
	time.Sleep(time.Millisecond)
	recorder.Record("Create", started, errors.New("test failure"))
	recorder.stop()
	if recorder.IsEnabled() {
		t.Fatal("trace still enabled after stop")
	}
	snapshot := recorder.snapshot()
	if snapshot.Enabled {
		t.Fatal("trace remained enabled after stop")
	}
	if len(snapshot.Spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(snapshot.Spans))
	}
	span := snapshot.Spans[0]
	if span.Operation != "Create" || span.StartNS < 0 || span.DurationNS <= 0 || span.Error != "test failure" {
		t.Fatalf("unexpected span: %+v", span)
	}
	recorder.Record("after-stop", time.Now(), nil)
	if got := len(recorder.snapshot().Spans); got != 1 {
		t.Fatalf("recorded after stop: %d spans", got)
	}
}

func TestManagementTraceControlValidatesContext(t *testing.T) {
	layer := &Management{trace: newTraceRecorder()}
	if _, err := layer.StartTrace(StartTraceRequest{}); err == nil {
		t.Fatal("StartTrace accepted nil context")
	}
	if _, err := layer.StartTrace(StartTraceRequest{Context: context.Background()}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := layer.StopTrace(StopTraceRequest{Context: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("StopTrace error = %v, want context canceled", err)
	}
	if got := layer.trace.snapshot(); !got.Enabled {
		t.Fatal("canceled StopTrace disabled tracing")
	}
}

func TestTraceRecorderPreservesLogicalFileAndStripeMetadata(t *testing.T) {
	recorder := newTraceRecorder()
	recorder.start()
	started := time.Now()
	recorder.RecordWithMetadata("Distribution.WriteStripeSetWriteStripe", started, nil, shared.TraceMetadata{
		ObjectID: "12345678-1234-4234-8234-123456789abc",
		StripeID: "7",
	})
	snapshot := recorder.snapshot()
	if len(snapshot.Spans) != 1 {
		t.Fatalf("recorded spans = %d, want 1", len(snapshot.Spans))
	}
	span := snapshot.Spans[0]
	if span.ObjectID != "12345678-1234-4234-8234-123456789abc" || span.StripeID != "7" {
		t.Fatalf("trace metadata = ObjectID %q, StripeID %q", span.ObjectID, span.StripeID)
	}
}

func TestTraceSnapshotInfersNestedParent(t *testing.T) {
	recorder := newTraceRecorder()
	recorder.start()
	parentStarted := time.Now()
	time.Sleep(time.Millisecond)
	childStarted := time.Now()
	time.Sleep(time.Millisecond)
	recorder.Record("IO.Write", childStarted, nil)
	time.Sleep(time.Millisecond)
	recorder.Record("Management.Write", parentStarted, nil)

	snapshot := recorder.snapshot()
	if snapshot.StartedAtUnixNS <= 0 {
		t.Fatalf("trace origin timestamp = %d, want a Unix timestamp", snapshot.StartedAtUnixNS)
	}
	if len(snapshot.Spans) != 2 {
		t.Fatalf("got %d spans, want 2", len(snapshot.Spans))
	}
	var parent, child TraceSpan
	for _, span := range snapshot.Spans {
		switch span.Operation {
		case "Management.Write":
			parent = span
		case "IO.Write":
			child = span
		}
	}
	if parent.ID == 0 || child.ID == 0 || child.ParentID != parent.ID {
		t.Fatalf("parent=%+v child=%+v; want child parent ID %d", parent, child, parent.ID)
	}
}

func TestTraceRecorderStopsRecordingAtLimit(t *testing.T) {
	recorder := newTraceRecorder()
	recorder.start()
	started := time.Now()
	for range traceSpanLimit {
		recorder.Record("Write", started, nil)
	}
	for range 1_000 {
		recorder.Record("Read", started, nil)
	}

	snapshot := recorder.snapshot()
	if len(snapshot.Spans) != traceSpanLimit {
		t.Fatalf("retained %d spans, want %d", len(snapshot.Spans), traceSpanLimit)
	}
	if snapshot.Dropped != 1_000 {
		t.Fatalf("dropped count = %d, want 1000", snapshot.Dropped)
	}
	for _, span := range snapshot.Spans {
		if span.Operation != "Write" {
			t.Fatalf("recorded operation %q after reaching trace limit", span.Operation)
		}
	}
}

func TestManagementGetTraceReturnsBoundedPages(t *testing.T) {
	recorder := newTraceRecorder()
	recorder.start()
	for range 5 {
		recorder.Record("Create", time.Now(), nil)
	}
	layer := &Management{trace: recorder}
	first, err := layer.GetTrace(GetTraceRequest{Context: context.Background(), Offset: 0, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Trace.Spans) != 2 || first.TotalSpans != 5 || first.NextOffset != 2 {
		t.Fatalf("first page = %+v", first)
	}
	second, err := layer.GetTrace(GetTraceRequest{Context: context.Background(), Offset: first.NextOffset, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Trace.Spans) != 2 || second.Offset != 2 || second.NextOffset != 4 {
		t.Fatalf("second page = %+v", second)
	}
	last, err := layer.GetTrace(GetTraceRequest{Context: context.Background(), Offset: second.NextOffset, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(last.Trace.Spans) != 1 || last.NextOffset != 0 {
		t.Fatalf("last page = %+v", last)
	}
	if _, err := layer.GetTrace(GetTraceRequest{Context: context.Background(), Offset: -1, Limit: 2}); err == nil {
		t.Fatal("negative offset accepted")
	}
	if _, err := layer.GetTrace(GetTraceRequest{Context: context.Background(), Offset: 0, Limit: 10_001}); err == nil {
		t.Fatal("oversized page accepted")
	}
}
