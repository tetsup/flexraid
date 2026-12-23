package metrics

import (
	"context"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

// EventKind identifies a Control-to-Metrics fact.
type EventKind string

const (
	EventPhysicalFileCreated        EventKind = "physical-file-created"
	EventPhysicalFileRemovedPresent EventKind = "physical-file-removed-present"
	EventPhysicalFileRemovedMissing EventKind = "physical-file-removed-missing"
	EventPhysicalFileReadFailed     EventKind = "physical-file-read-failed"
	EventPhysicalFileRestored       EventKind = "physical-file-restored"
	EventNamespaceUnlinked          EventKind = "namespace-unlinked"
)

// Event is a closed set of facts that Control can publish to Metrics.
// Event identity and source revision are assigned by the Metrics queue when
// the event is accepted, not assembled by Control.
type Event interface {
	Kind() EventKind
	metricsEvent()
}

// Publisher accepts an event into the Metrics-owned queue. Publish returns
// after queue insertion; it must not wait for aggregation or snapshot updates.
// Context cancellation applies only before acceptance; accepted events remain queued.
// The queue owns stable event identity and monotonically increasing per-source revisions.
type Publisher interface {
	Publish(context.Context, Event) error
}

// MetricsInventoryMutation: physical-file-created
// PhysicalFileCreated reports a newly committed physical chunk file.
type PhysicalFileCreated struct {
	FileKey storage.FileKey
}

func (PhysicalFileCreated) Kind() EventKind { return EventPhysicalFileCreated }
func (PhysicalFileCreated) metricsEvent()   {}

// MetricsInventoryMutation: physical-file-removed-present
// PhysicalFileRemoved reports deletion of a registered file that was not
// previously classified as missing.
type PhysicalFileRemoved struct {
	FileKey storage.FileKey
}

func (PhysicalFileRemoved) Kind() EventKind { return EventPhysicalFileRemovedPresent }
func (PhysicalFileRemoved) metricsEvent()   {}

// MetricsInventoryMutation: physical-file-removed-missing
// PhysicalFileRemovedMissing reports deletion of a registered file that was
// already classified as missing.
type PhysicalFileRemovedMissing struct {
	FileKey storage.FileKey
}

func (PhysicalFileRemovedMissing) Kind() EventKind { return EventPhysicalFileRemovedMissing }
func (PhysicalFileRemovedMissing) metricsEvent()   {}

// MetricsInventoryMutation: physical-file-read-failed
// PhysicalFileMissingConfirmed reports confirmed physical absence discovered by a
// normal read. Transient I/O errors and decode failures alone are not this event.
type PhysicalFileMissingConfirmed struct {
	FileKey storage.FileKey
}

func (PhysicalFileMissingConfirmed) Kind() EventKind { return EventPhysicalFileReadFailed }
func (PhysicalFileMissingConfirmed) metricsEvent()   {}

// MetricsInventoryMutation: physical-file-restored
// PhysicalFileRestored reports a committed repair or replacement of a
// previously missing physical chunk file.
type PhysicalFileRestored struct {
	FileKey storage.FileKey
}

func (PhysicalFileRestored) Kind() EventKind { return EventPhysicalFileRestored }
func (PhysicalFileRestored) metricsEvent()   {}

// MetricsInventoryMutation: namespace-unlinked
// NamespaceUnlinked reports a namespace reachability change. It does not
// imply physical deletion and must not change physical-file inventory.
type NamespaceUnlinked struct {
	ObjectID shared.ObjectID
}

func (NamespaceUnlinked) Kind() EventKind { return EventNamespaceUnlinked }
func (NamespaceUnlinked) metricsEvent()   {}
