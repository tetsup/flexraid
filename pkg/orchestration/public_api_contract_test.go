package orchestration

import (
	"context"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
)

type orchestrationTraceRecorder struct {
	operations []string
}

func (recorder *orchestrationTraceRecorder) Record(operation string, _ time.Time, _ error) {
	recorder.operations = append(recorder.operations, operation)
}

func TestInspectNamespaceReturnsDetachedSortedSnapshot(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.MkdirLocked(MkdirRequest{
		Context: context.Background(), ParentID: fixture.rootID, Name: "directory", Mode: 0755,
	})
	if err != nil {
		t.Fatal(err)
	}

	response, err := fixture.layer.InspectNamespace(InspectNamespaceRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if response.RootID != fixture.rootID || len(response.Objects) != 2 {
		t.Fatalf("namespace snapshot = %+v", response)
	}
	for index := 1; index < len(response.Objects); index++ {
		if response.Objects[index-1].ObjectID.String() > response.Objects[index].ObjectID.String() {
			t.Fatalf("namespace objects are not sorted: %+v", response.Objects)
		}
	}
	for index := range response.Objects {
		if response.Objects[index].ObjectID == created.ObjectID {
			response.Objects[index].Name = "mutated"
			if response.Objects[index].ParentID != nil {
				*response.Objects[index].ParentID = testID("22345678-9abc-4def-8abc-1234567890ab")
			}
		}
	}

	next, err := fixture.layer.InspectNamespace(InspectNamespaceRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	for _, object := range next.Objects {
		if object.ObjectID == created.ObjectID && (object.Name != "directory" || object.ParentID == nil || *object.ParentID != fixture.rootID) {
			t.Fatalf("mutating inspection snapshot changed live namespace: %+v", object)
		}
	}
}

// [OrchestrationSetTraceRecorder]
func TestSetTraceRecorderRecordsOrchestrationAndDistributionOperations(t *testing.T) {
	fixture := newNamespaceFixture(t)
	recorder := &orchestrationTraceRecorder{}
	fixture.layer.SetTraceRecorder(recorder)
	if _, err := fixture.layer.GetAttrLocked(GetAttrRequest{Context: context.Background(), ObjectID: fixture.rootID}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.distribution.ListObjects(distribution.ListObjectsRequest{Context: context.Background()}); err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, operation := range recorder.operations {
		found[operation] = true
	}
	if !found["Orchestration.GetAttr"] || !found["Distribution.ListObjects"] {
		t.Fatalf("trace recorder did not receive both layer operations: %v", recorder.operations)
	}
}

func TestStatFsLockedReportsPhysicalAndLogicalCapacity(t *testing.T) {
	fixture := newNamespaceFixture(t)
	response, err := fixture.layer.StatFsLocked(StatFsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	if response.Bsize == 0 || response.Frsize == 0 || response.Blocks == 0 || response.NameLen == 0 {
		t.Fatalf("StatFs returned incomplete capacity: %+v", response)
	}
}
