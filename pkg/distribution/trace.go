package distribution

import (
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type traceState interface {
	IsEnabled() bool
}

func (d *Distribution) startTraceSpan(operation string) func(error) {
	return d.startTraceSpanWithMetadata(operation, shared.TraceMetadata{})
}

func (d *Distribution) startTraceSpanWithMetadata(operation string, metadata shared.TraceMetadata) func(error) {
	if d.trace == nil {
		return func(error) {}
	}
	state, ok := d.trace.(traceState)
	if !ok || !state.IsEnabled() {
		return func(error) {}
	}
	started := time.Now()
	return func(err error) {
		if recorder, ok := d.trace.(shared.TraceRecorderWithMetadata); ok {
			recorder.RecordWithMetadata("Distribution."+operation, started, err, metadata)
		} else {
			d.trace.Record("Distribution."+operation, started, err)
		}
	}
}
