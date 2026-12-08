package distribution

import (
	"time"
)

type traceState interface {
	IsEnabled() bool
}

func (d *Distribution) startTraceSpan(operation string) func(error) {
	if d.trace == nil {
		return func(error) {}
	}
	state, ok := d.trace.(traceState)
	if !ok || !state.IsEnabled() {
		return func(error) {}
	}
	started := time.Now()
	return func(err error) {
		d.trace.Record("Distribution."+operation, started, err)
	}
}
