package distribution

import (
	"context"
	"sync"
	"testing"
	"time"
)

type testTraceRecorder struct {
	mu         sync.Mutex
	enabled    bool
	operations []string
}

func (r *testTraceRecorder) IsEnabled() bool { return r.enabled }

func (r *testTraceRecorder) Record(operation string, _ time.Time, _ error) {
	r.mu.Lock()
	r.operations = append(r.operations, operation)
	r.mu.Unlock()
}

func TestLockStripeRecordsWaitAndHoldWhenTracingEnabled(t *testing.T) {
	recorder := &testTraceRecorder{enabled: true}
	layer := &Distribution{stripeLocks: make(map[stripeIDKey]*sync.RWMutex), versionLocks: make(map[versionIDKey]*versionLockEntry), trace: recorder}
	key := stripeIDKey{}

	unlockStripe, unlockMap := layer.lockStripe(key, false)
	unlockMap()
	unlockStripe()

	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if len(recorder.operations) != 2 {
		t.Fatalf("recorded operations = %v, want lock wait and hold", recorder.operations)
	}
	if recorder.operations[0] != "Distribution.StripeLockWait" || recorder.operations[1] != "Distribution.StripeLockHold" {
		t.Fatalf("recorded operations = %v, want [StripeLockWait StripeLockHold]", recorder.operations)
	}
}

func TestInternalTraceSpanIsNoopWhenTracingDisabled(t *testing.T) {
	recorder := &testTraceRecorder{}
	layer := &Distribution{trace: recorder}
	finish := layer.startTraceSpan("NotRecorded")
	finish(nil)

	if len(recorder.operations) != 0 {
		t.Fatalf("recorded operations = %v, want none", recorder.operations)
	}
}

func TestReadWriteRecordsInternalProcessingSpans(t *testing.T) {
	ctx := context.Background()
	ios := makeIOs(t, 4)
	created, err := New(NewRequest{IOs: ios})
	if err != nil {
		t.Fatal(err)
	}
	recorder := &testTraceRecorder{enabled: true}
	created.Layer.SetTraceRecorder(recorder)
	objectID := testObjectID()
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 0, ChunkSize: 8,
		Layout: Layout{Type: LayoutParity, NumChunks: 3}, IOIndexes: []int{0, 1, 2, 3}, Data: []byte("internal trace"),
	}); err != nil {
		t.Fatal(err)
	}

	created.Layer.mapMu.Lock()
	for no, location := range created.Layer.objects[objectID][0].chunks {
		location.data = nil
		created.Layer.objects[objectID][0].chunks[no] = location
		created.Layer.versions[stripeIDKey{objectID: objectID, stripeID: 0}][created.Layer.objects[objectID][0].version].chunks[no] = location
	}
	created.Layer.mapMu.Unlock()

	if _, err := created.Layer.ReadStripe(ReadStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 0, ChunkSize: 8,
	}); err != nil {
		t.Fatal(err)
	}

	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	found := make(map[string]bool)
	for _, operation := range recorder.operations {
		found[operation] = true
	}
	for _, operation := range []string{
		"Distribution.StripeLockWait",
		"Distribution.StripeLockHold",
		"Distribution.StripeVersionAllocate",
		"Distribution.StripeVersionPublish",
		"Distribution.StripeVersionSelect",
		"Distribution.StripeSplit",
		"Distribution.ParityGenerate",
		"Distribution.ChunkEncode",
		"Distribution.VersionLockWait",
		"Distribution.ChunkDecode",
		"Distribution.StripeRestore",
		"IO.Write",
		"IO.Read",
	} {
		if !found[operation] {
			t.Errorf("trace missing %q; recorded %v", operation, recorder.operations)
		}
	}
}
