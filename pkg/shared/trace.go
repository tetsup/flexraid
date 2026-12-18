package shared

import "time"

// TraceRecorder accepts completed operation spans from the filesystem layers.
type TraceRecorder interface {
	Record(operation string, started time.Time, err error)
}

// TraceMetadata identifies the logical file and stripe associated with a span.
type TraceMetadata struct {
	ObjectID string
	StripeID string
}

// TraceRecorderWithMetadata is an optional extension for spans with data identity.
type TraceRecorderWithMetadata interface {
	RecordWithMetadata(operation string, started time.Time, err error, metadata TraceMetadata)
}
