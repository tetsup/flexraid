package metrics

import (
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func mustMetricsObjectID(t *testing.T) shared.ObjectID {
	t.Helper()
	id, err := shared.ParseObjectID("123e4567-e89b-42d3-a456-426614174000")
	if err != nil {
		t.Fatalf("parse ObjectID: %v", err)
	}
	return id
}

// MetricsEventContractTest: runtime-contribution-replaced
func TestRuntimeContributionEventContract(t *testing.T) {
	objectID := mustMetricsObjectID(t)
	tests := []struct {
		name       string
		event      RuntimeContributionEvent
		mutationID MutationID
		sourceID   string
	}{
		{
			name:       "namespace object",
			event:      NamespaceObjectContributionChanged{Contribution: NamespaceObjectContribution{NamespaceObjectCount: 2, HeaderIndexEntries: 2}},
			mutationID: MutationNamespaceObjectCreatedRemoved,
			sourceID:   "namespace",
		},
		{
			name:       "stripe cache",
			event:      StripeCacheContributionChanged{ObjectID: objectID, Revision: 1, Contribution: StripeCacheContribution{StripeCacheEntries: 1, StripeCacheDataBytes: 4096}},
			mutationID: MutationStripeCacheEntryChanged,
			sourceID:   "file-cache:" + objectID.String(),
		},
		{
			name:       "cache lock",
			event:      StripeCacheLockCountChanged{ObjectID: objectID, Count: 1},
			mutationID: MutationCacheLockChanged,
			sourceID:   "file-cache-locks:" + objectID.String(),
		},
		{
			name: "cleanup candidates",
			event: CleanupCandidateContributionChanged{
				Contribution: CleanupCandidateContribution{
					CleanupCandidateCount: 1, CleanupCandidateFileCount: 2,
					CleanupCandidateFileBytes: 8192, CleanupCandidateReclaimableBytes: 8192,
				},
				CleanupCandidates: []CleanupCandidate{{
					Method: CleanupMethodDeleteOldVersion, DriveIndex: 0,
					FileCount: 2, FileBytes: 8192, ReclaimableBytes: 8192,
				}},
			},
			mutationID: MutationCleanupCandidateChanged,
			sourceID:   "cleanup-candidates",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.event.Kind() != EventRuntimeContributionChanged {
				t.Fatalf("event kind = %q", test.event.Kind())
			}
			if test.event.MutationID() != test.mutationID {
				t.Fatalf("mutation ID = %q, want %q", test.event.MutationID(), test.mutationID)
			}
			if test.event.SourceID() != test.sourceID {
				t.Fatalf("source ID = %q, want %q", test.event.SourceID(), test.sourceID)
			}
			validatable, ok := test.event.(ValidatableEvent)
			if !ok {
				t.Fatal("runtime event does not expose payload validation")
			}
			if err := validatable.Validate(); err != nil {
				t.Fatalf("validate runtime event: %v", err)
			}
		})
	}
}

// MetricsEventContractTest: physical-file-created
// MetricsEventContractTest: physical-file-removed-present
// MetricsEventContractTest: physical-file-removed-missing
// MetricsEventContractTest: physical-file-read-failed
// MetricsEventContractTest: physical-file-restored
// MetricsEventContractTest: namespace-unlinked
func TestCleanupMethodValuesMatchContract(t *testing.T) {
	if CleanupMethodDeleteOldVersion != 1 || CleanupMethodPreserveAbnormal != 2 {
		t.Fatalf("cleanup method values = (%d, %d), want (1, 2)",
			CleanupMethodDeleteOldVersion, CleanupMethodPreserveAbnormal)
	}
}

func TestCleanupCandidateEventRejectsInconsistentSummary(t *testing.T) {
	event := CleanupCandidateContributionChanged{
		Contribution: CleanupCandidateContribution{
			CleanupCandidateCount: 1, CleanupCandidateFileCount: 3,
			CleanupCandidateFileBytes: 8192, CleanupCandidateReclaimableBytes: 8192,
		},
		CleanupCandidates: []CleanupCandidate{{
			Method: CleanupMethodDeleteOldVersion, DriveIndex: 0,
			FileCount: 2, FileBytes: 8192, ReclaimableBytes: 8192,
		}},
	}
	if err := event.Validate(); err == nil {
		t.Fatal("expected inconsistent cleanup candidate summary to fail validation")
	}
}

func TestInventoryMutationEventContract(t *testing.T) {
	objectID := mustMetricsObjectID(t)
	layoutID, err := storage.ParseLayoutID("M2D1")
	if err != nil {
		t.Fatalf("parse layout ID: %v", err)
	}
	fileKey := storage.FileKey{
		ObjectID: objectID, StripeVersion: 7, LayoutID: layoutID, StripeID: 1,
	}
	tests := []struct {
		name       string
		event      InventoryMutationEvent
		kind       EventKind
		mutationID MutationID
	}{
		{"created", PhysicalFileCreated{FileKey: fileKey}, EventPhysicalFileCreated, MutationPhysicalFileCreated},
		{"removed present", PhysicalFileRemoved{FileKey: fileKey}, EventPhysicalFileRemovedPresent, MutationPhysicalFileRemovedPresent},
		{"removed missing", PhysicalFileRemovedMissing{FileKey: fileKey}, EventPhysicalFileRemovedMissing, MutationPhysicalFileRemovedMissing},
		{"read missing", PhysicalFileMissingConfirmed{FileKey: fileKey}, EventPhysicalFileReadFailed, MutationPhysicalFileReadFailed},
		{"restored", PhysicalFileRestored{FileKey: fileKey}, EventPhysicalFileRestored, MutationPhysicalFileRestored},
		{"namespace unlinked", NamespaceUnlinked{ObjectID: objectID}, EventNamespaceUnlinked, MutationNamespaceUnlinked},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.event.Kind() != test.kind {
				t.Fatalf("event kind = %q, want %q", test.event.Kind(), test.kind)
			}
			if test.event.MutationID() != test.mutationID {
				t.Fatalf("mutation ID = %q, want %q", test.event.MutationID(), test.mutationID)
			}
			validatable, ok := test.event.(ValidatableEvent)
			if !ok {
				t.Fatal("inventory event does not expose validation")
			}
			if err := validatable.Validate(); err != nil {
				t.Fatalf("validate event: %v", err)
			}
		})
	}
}

// MetricsEventContractTest: operation-completed
func TestOperationEventContract(t *testing.T) {
	if got, want := len([]OperationName{
		OperationCreate, OperationMkdir, OperationSymlink, OperationLink, OperationUnlink,
		OperationRmdir, OperationRename, OperationLookup, OperationGetAttr, OperationReadDir,
		OperationOpen, OperationRelease, OperationRead, OperationWrite, OperationTruncate,
		OperationSetAttr, OperationReadLink, OperationFlush, OperationFsync, OperationStatFs,
		OperationCleanup, OperationInspectNamespace, OperationGetMetrics, OperationStartCleanupWorker,
		OperationStopCleanupWorker, OperationSetCleanupPermissionStore, OperationWritebackNext,
		OperationEvictCleanStripeCache,
	}), 28; got != want {
		t.Fatalf("operation name count = %d, want %d", got, want)
	}

	valid := OperationCompleted{Name: OperationRead, Duration: 2 * time.Millisecond, Success: true}
	if valid.Kind() != EventOperationCompleted {
		t.Fatalf("event kind = %q", valid.Kind())
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("validate successful operation: %v", err)
	}
	failed := OperationCompleted{Name: OperationRead, Duration: time.Millisecond, ErrorType: "not_found"}
	if err := failed.Validate(); err != nil {
		t.Fatalf("validate failed operation: %v", err)
	}
	for _, invalid := range []OperationCompleted{
		{Name: "UnlistedOperation", Success: true},
		{Name: OperationRead, Duration: -1, Success: true},
		{Name: OperationRead, Success: true, ErrorType: "not_found"},
		{Name: OperationRead, Success: false},
	} {
		if err := invalid.Validate(); err == nil {
			t.Fatalf("expected invalid operation event to fail: %+v", invalid)
		}
	}
}

// MetricsEventContractTest: read-error-observed
func TestReadErrorEventContract(t *testing.T) {
	objectID := mustMetricsObjectID(t)
	valid := ReadErrorObserved{ObjectID: objectID, ErrorType: "not_found"}
	if valid.Kind() != EventReadErrorObserved {
		t.Fatalf("event kind = %q", valid.Kind())
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("validate read error: %v", err)
	}
	for _, invalid := range []ReadErrorObserved{
		{ObjectID: objectID, ErrorType: "context_canceled"},
		{ObjectID: objectID, ErrorType: "deadline_exceeded"},
		{ObjectID: objectID},
		{ErrorType: "not_found"},
	} {
		if err := invalid.Validate(); err == nil {
			t.Fatalf("expected invalid read-error event to fail: %+v", invalid)
		}
	}
}

func TestOrchestrationSymlinkTargetEventValidatesCreateAndRemovalPayloads(t *testing.T) {
	objectID := mustMetricsObjectID(t)
	for _, event := range []OrchestrationSymlinkTargetChanged{
		{ObjectID: objectID, TargetBytes: 24, Present: true},
		{ObjectID: objectID, Present: false},
	} {
		if err := event.Validate(); err != nil {
			t.Fatalf("valid Symlink target event rejected: %+v: %v", event, err)
		}
	}
	for _, event := range []OrchestrationSymlinkTargetChanged{
		{ObjectID: objectID, Present: true},
		{ObjectID: objectID, TargetBytes: 24, Present: false},
		{Present: true, TargetBytes: 24},
	} {
		if err := event.Validate(); err == nil {
			t.Fatalf("invalid Symlink target event accepted: %+v", event)
		}
	}
}

// MetricsEventContractTest: orchestration-protected-object-changed
// MetricsEventContractTest: orchestration-initialization-warning-changed
// MetricsEventContractTest: orchestration-deletion-queue-entry-changed
// MetricsEventContractTest: orchestration-writeback-queue-entry-changed
func TestOrchestrationWritebackQueueEventValidatesOccurrenceIdentity(t *testing.T) {
	objectID := mustMetricsObjectID(t)
	for _, event := range []OrchestrationWritebackQueueEntryChanged{
		{QueueEntryID: 1, ObjectID: objectID, Present: true},
		{QueueEntryID: 1, ObjectID: objectID, Present: false},
	} {
		if err := event.Validate(); err != nil {
			t.Fatalf("valid Writeback event rejected: %+v: %v", event, err)
		}
	}
	for _, event := range []OrchestrationWritebackQueueEntryChanged{
		{ObjectID: objectID, Present: true},
		{QueueEntryID: 1, Present: true},
	} {
		if err := event.Validate(); err == nil {
			t.Fatalf("invalid Writeback event accepted: %+v", event)
		}
	}
}

func TestOrchestrationProtectionAndWarningEventsValidateIdentityFacts(t *testing.T) {
	objectID := mustMetricsObjectID(t)
	valid := []ValidatableEvent{
		OrchestrationProtectedObjectChanged{ObjectID: objectID, Present: true},
		OrchestrationProtectedObjectChanged{ObjectID: objectID, Present: false},
		OrchestrationInitializationWarningChanged{ObjectID: objectID, Reason: "invalid namespace entry", Present: true},
		OrchestrationInitializationWarningChanged{ObjectID: objectID, Reason: "invalid namespace entry", Present: false},
	}
	for _, event := range valid {
		if err := event.Validate(); err != nil {
			t.Fatalf("valid identity fact %T rejected: %v", event, err)
		}
	}
	invalid := []OrchestrationInitializationWarningChanged{
		{ObjectID: objectID},
		{ObjectID: objectID, Reason: ""},
		{ObjectID: objectID, Reason: strings.Repeat("x", 1025)},
		{ObjectID: objectID, Reason: "bad\x00reason"},
		{Reason: "missing ObjectID"},
	}
	for _, event := range invalid {
		if err := event.Validate(); err == nil {
			t.Fatalf("invalid warning fact accepted: %+v", event)
		}
	}
}

// MetricsEventContractTest: orchestration-zero-stripe-range-changed
func TestZeroStripeRangeEventValidation(t *testing.T) {
	objectID := mustMetricsObjectID(t)
	valid := OrchestrationZeroStripeRangeChanged{ObjectID: objectID, Range: ZeroStripeRangeIdentity{Start: 1, End: 4}, Present: true}
	if valid.Kind() != EventOrchestrationZeroStripeRangeChanged {
		t.Fatalf("range event kind = %q", valid.Kind())
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid range event rejected: %v", err)
	}
	for _, event := range []OrchestrationZeroStripeRangeChanged{
		{ObjectID: objectID, Range: ZeroStripeRangeIdentity{Start: 0, End: 1}, Present: true},
		{ObjectID: objectID, Range: ZeroStripeRangeIdentity{Start: 4, End: 3}, Present: false},
		{Range: ZeroStripeRangeIdentity{Start: 1, End: 1}, Present: true},
	} {
		if err := event.Validate(); err == nil {
			t.Fatalf("invalid range event accepted: %+v", event)
		}
	}
}

func TestTypedEventPayloadFieldCoverage(t *testing.T) {
	tests := []struct {
		name   string
		typeOf reflect.Type
		want   []string
	}{
		{"NamespaceObjectEvent", reflect.TypeOf(NamespaceObjectContributionChanged{}), []string{"contribution"}},
		{"DirectoryEntryEvent", reflect.TypeOf(OrchestrationDirectoryEntryChanged{}), []string{"directoryEntryIdentity", "present"}},
		{"SymlinkTargetEvent", reflect.TypeOf(OrchestrationSymlinkTargetChanged{}), []string{"objectID", "targetBytes", "present"}},
		{"StripeCacheEntryEvent", reflect.TypeOf(StripeCacheContributionChanged{}), []string{"objectID", "revision", "contribution"}},
		{"ZeroStripeRangeEvent", reflect.TypeOf(OrchestrationZeroStripeRangeChanged{}), []string{"objectID", "range", "present"}},
		{"CacheLockCountEvent", reflect.TypeOf(StripeCacheLockCountChanged{}), []string{"objectID", "count"}},
		{"DeletionQueueEntryEvent", reflect.TypeOf(OrchestrationDeletionQueueEntryChanged{}), []string{"objectID", "present"}},
		{"CleanupCandidateEvent", reflect.TypeOf(CleanupCandidateContributionChanged{}), []string{"contribution", "cleanupCandidates"}},
		{"WritebackQueueEntryEvent", reflect.TypeOf(OrchestrationWritebackQueueEntryChanged{}), []string{"queueEntryID", "objectID", "present"}},
		{"ProtectedObjectEvent", reflect.TypeOf(OrchestrationProtectedObjectChanged{}), []string{"objectID", "present"}},
		{"InitializationWarningEvent", reflect.TypeOf(OrchestrationInitializationWarningChanged{}), []string{"objectID", "reason", "present"}},
		{"PhysicalFileCreatedEvent", reflect.TypeOf(PhysicalFileCreated{}), []string{"fileKey"}},
		{"PhysicalFileRemovedPresentEvent", reflect.TypeOf(PhysicalFileRemoved{}), []string{"fileKey"}},
		{"PhysicalFileRemovedMissingEvent", reflect.TypeOf(PhysicalFileRemovedMissing{}), []string{"fileKey"}},
		{"PhysicalFileReadFailedEvent", reflect.TypeOf(PhysicalFileMissingConfirmed{}), []string{"fileKey"}},
		{"PhysicalFileRestoredEvent", reflect.TypeOf(PhysicalFileRestored{}), []string{"fileKey"}},
		{"NamespaceUnlinkedEvent", reflect.TypeOf(NamespaceUnlinked{}), []string{"objectID"}},
		{"OperationEvent", reflect.TypeOf(OperationCompleted{}), []string{"name", "duration", "success", "errorType"}},
		{"ReadErrorEvent", reflect.TypeOf(ReadErrorObserved{}), []string{"objectID", "errorType"}},
		{"QueuedEventEnvelope", reflect.TypeOf(EventEnvelope{}), []string{"id", "baseRevision", "targetRevision", "event"}},
		{"InventoryMetrics", reflect.TypeOf(InventoryMetrics{}), []string{"complete", "revision", "stripeCount", "objectCount", "registeredPhysicalFileCount", "confirmedMissingFileCount", "recoverableMissingFiles", "unrecoverableMissingFiles"}},
		{"StorageFileKey", reflect.TypeOf(storage.FileKey{}), []string{"objectID", "stripeVersion", "layoutID", "stripeID"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := make([]string, test.typeOf.NumField())
			for i := range got {
				field := test.typeOf.Field(i).Name
				if field == "ID" {
					got[i] = "id"
				} else {
					got[i] = strings.ToLower(field[:1]) + field[1:]
				}
			}
			sort.Strings(got)
			want := append([]string(nil), test.want...)
			sort.Strings(want)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Go payload fields = %v, CUE contract fields = %v", got, want)
			}
		})
	}
}

func TestRuntimeValueAndReducerRecordFieldCoverage(t *testing.T) {
	tests := []struct {
		name   string
		typeOf reflect.Type
		want   []string
	}{
		{
			name:   "RuntimeValues",
			typeOf: reflect.TypeOf(RuntimeValues{}),
			want: []string{
				"namespaceObjectCount", "headerIndexEntries", "directoryEntryCount", "symlinkTargetBytes",
				"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount", "stripeCacheLockEntries",
				"deletionQueueEntries", "cleanupCandidateCount", "cleanupCandidateFileCount",
				"cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes", "writebackQueueEntries",
				"protectedObjectEntries", "initializationWarnings",
			},
		},
		{
			name:   "RuntimeContribution",
			typeOf: reflect.TypeOf(RuntimeContribution{}),
			want:   []string{"sourceID", "values", "cleanupCandidates", "namespaceObjectIDs", "headerIndexObjectIDs", "directoryEntries", "symlinkTargets", "protectedObjectIDs", "initializationWarnings", "deletionQueueObjectIDs", "writebackQueueEntries", "zeroStripeRanges", "namespaceIdentitySnapshotComplete"},
		},
		{
			name:   "NamespaceObjectContribution",
			typeOf: reflect.TypeOf(NamespaceObjectContribution{}),
			want:   []string{"namespaceObjectCount", "headerIndexEntries"},
		},
		{
			name:   "DirectoryEntryIdentity",
			typeOf: reflect.TypeOf(DirectoryEntryIdentity{}),
			want:   []string{"parentID", "name", "objectID", "objectKind"},
		},

		{
			name:   "StripeCacheContribution",
			typeOf: reflect.TypeOf(StripeCacheContribution{}),
			want:   []string{"stripeCacheEntries", "stripeCacheDataBytes"},
		},
		{
			name:   "ZeroStripeRangeIdentity",
			typeOf: reflect.TypeOf(ZeroStripeRangeIdentity{}),
			want:   []string{"start", "end"},
		},
		{
			name:   "CleanupCandidateContribution",
			typeOf: reflect.TypeOf(CleanupCandidateContribution{}),
			want:   []string{"cleanupCandidateCount", "cleanupCandidateFileCount", "cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes"},
		},

		{
			name:   "RuntimeAggregate",
			typeOf: reflect.TypeOf(RuntimeAggregate{}),
			want: []string{
				"namespaceObjectCount", "headerIndexEntries", "directoryEntryCount", "symlinkTargetBytes",
				"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount", "stripeCacheLockEntries",
				"deletionQueueEntries", "cleanupCandidateCount", "cleanupCandidateFileCount",
				"cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes", "writebackQueueEntries",
				"protectedObjectEntries", "initializationWarnings", "recoverableMissingFiles", "unrecoverableMissingFiles",
			},
		},
		{
			name:   "RuntimeInitialState",
			typeOf: reflect.TypeOf(RuntimeInitialState{}),
			want:   []string{"sourceSnapshotComplete", "sourceRevision", "appliedRevision", "contributions", "inventoryAggregate", "aggregate"},
		},
		{
			name:   "ContributionDelta",
			typeOf: reflect.TypeOf(ContributionDelta{}),
			want:   []string{"eventID", "revision", "mutationID", "sourceID", "deliveryCount", "effectiveApplicationCount", "before", "after"},
		},
		{
			name:   "EventEnvelope",
			typeOf: reflect.TypeOf(EventEnvelope{}),
			want:   []string{"id", "baseRevision", "targetRevision", "event"},
		},
		{
			name:   "InventoryMetrics",
			typeOf: reflect.TypeOf(InventoryMetrics{}),
			want:   []string{"complete", "revision", "stripeCount", "objectCount", "registeredPhysicalFileCount", "confirmedMissingFileCount", "recoverableMissingFiles", "unrecoverableMissingFiles"},
		},
		{
			name:   "CleanupCandidate",
			typeOf: reflect.TypeOf(CleanupCandidate{}),
			want:   []string{"method", "driveIndex", "fileCount", "fileBytes", "reclaimableBytes"},
		},
		{
			name:   "StorageFileKey",
			typeOf: reflect.TypeOf(storage.FileKey{}),
			want:   []string{"objectID", "stripeVersion", "layoutID", "stripeID"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var fieldNames func(reflect.Type) []string
			fieldNames = func(typeOf reflect.Type) []string {
				var names []string
				for i := 0; i < typeOf.NumField(); i++ {
					field := typeOf.Field(i)
					if field.Anonymous {
						names = append(names, fieldNames(field.Type)...)
						continue
					}
					name := field.Name
					if name == "ID" {
						names = append(names, "id")
					} else {
						names = append(names, strings.ToLower(name[:1])+name[1:])
					}
				}
				return names
			}
			got := fieldNames(test.typeOf)
			sort.Strings(got)
			want := append([]string(nil), test.want...)
			sort.Strings(want)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Go fields = %v, CUE contract fields = %v", got, want)
			}
		})
	}
}

func TestCleanupCandidateCountCanExceedGroupedDetailCount(t *testing.T) {
	event := CleanupCandidateContributionChanged{
		Contribution: CleanupCandidateContribution{
			CleanupCandidateCount: 6, CleanupCandidateFileCount: 6,
			CleanupCandidateFileBytes: 12288, CleanupCandidateReclaimableBytes: 12288,
		},
		CleanupCandidates: []CleanupCandidate{{
			Method: CleanupMethodDeleteOldVersion, DriveIndex: 0,
			FileCount: 6, FileBytes: 12288, ReclaimableBytes: 12288,
		}},
	}
	if err := event.Validate(); err != nil {
		t.Fatalf("validate grouped cleanup candidate summary: %v", err)
	}
}
