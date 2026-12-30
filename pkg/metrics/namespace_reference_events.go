package metrics

import (
	"errors"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

type NamespaceObjectState struct {
	ObjectID       shared.ObjectID
	ParentID       shared.ObjectID
	HasParent      bool
	TargetID       shared.ObjectID
	HasTarget      bool
	Kind           shared.ObjectKind
	Name           string
	Mode           uint32
	UID            uint32
	GID            uint32
	Size           uint64
	OpenCount      uint64
	OpenCountKnown bool
	Deleted        bool
	Atime          time.Time
	Mtime          time.Time
	Ctime          time.Time
	Present        bool
	Reachable      bool
	Protected      bool
}

type OrchestrationNamespaceObjectChanged struct{ Object NamespaceObjectState }

func (OrchestrationNamespaceObjectChanged) Kind() EventKind {
	return EventOrchestrationNamespaceObjectChanged
}
func (OrchestrationNamespaceObjectChanged) metricsEvent() {}
func (event OrchestrationNamespaceObjectChanged) Validate() error {
	if err := validateObjectID(event.Object.ObjectID); err != nil {
		return err
	}
	if event.Object.Present && event.Object.Kind == 0 {
		return errors.New("namespace object kind is required")
	}
	if event.Object.HasParent {
		if err := validateObjectID(event.Object.ParentID); err != nil {
			return err
		}
	}
	if event.Object.HasTarget {
		if err := validateObjectID(event.Object.TargetID); err != nil {
			return err
		}
	}
	return nil
}

type NamespaceWarningState struct {
	ObjectID shared.ObjectID
	Reason   string
}
type NamespaceSnapshot struct {
	RootID               shared.ObjectID
	Objects              []NamespaceObjectState
	Warnings             []NamespaceWarningState
	ProtectedObjectCount uint64
	DeletionQueueCount   uint64
}
