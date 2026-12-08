package management

import (
	"context"
	"errors"
	"testing"
	"time"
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

func TestTraceRecorderSamplesAcrossTheWholeRun(t *testing.T) {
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
	var writes, reads int
	for _, span := range snapshot.Spans {
		switch span.Operation {
		case "Write":
			writes++
		case "Read":
			reads++
		}
	}
	if writes == 0 || reads == 0 {
		t.Fatalf("sample does not represent the whole run: writes=%d reads=%d", writes, reads)
	}
}
