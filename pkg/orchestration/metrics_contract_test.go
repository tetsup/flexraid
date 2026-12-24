package orchestration

import (
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestMetricsPublicTypeFieldsMatchCUEContract(t *testing.T) {
	tests := []struct {
		name   string
		typeOf reflect.Type
		want   []string
	}{
		{
			name:   "RuntimeMemoryMetrics",
			typeOf: reflect.TypeOf(RuntimeMemoryMetrics{}),
			want: []string{
				"namespaceObjectCount", "headerIndexEntries", "directoryEntryCount", "symlinkTargetBytes",
				"stripeCacheEntries", "stripeCacheDataBytes", "zeroStripeRangeCount", "stripeCacheLockEntries",
				"deletionQueueEntries", "cleanupCandidateCount", "cleanupCandidateFileCount",
				"cleanupCandidateFileBytes", "cleanupCandidateReclaimableBytes", "writebackQueueEntries",
				"protectedObjectEntries", "initializationWarnings", "recoverableMissingFiles", "unrecoverableMissingFiles",
			},
		},
		{
			name:   "GetMetricsResponse",
			typeOf: reflect.TypeOf(GetMetricsResponse{}),
			want: []string{
				"cleanupCandidates", "runtimeMemory", "operations", "readErrors",
				"recoverableMissingFileCount", "unrecoverableMissingFileCount",
			},
		},
		{
			name:   "OperationMetrics",
			typeOf: reflect.TypeOf(OperationMetrics{}),
			want:   []string{"successCount", "failureCount", "totalDuration", "recent"},
		},
		{
			name:   "RecentOperationMetrics",
			typeOf: reflect.TypeOf(RecentOperationMetrics{}),
			want:   []string{"processedCount", "successCount", "failureCount", "totalDuration", "maxDuration", "errorTypes"},
		},
		{
			name:   "ReadErrorMetrics",
			typeOf: reflect.TypeOf(ReadErrorMetrics{}),
			want:   []string{"occurrenceCount", "uniqueObjectCount", "byObject", "recent"},
		},
		{
			name:   "ObjectReadErrorMetrics",
			typeOf: reflect.TypeOf(ObjectReadErrorMetrics{}),
			want:   []string{"objectID", "occurrenceCount"},
		},
		{
			name:   "RecentReadErrorMetrics",
			typeOf: reflect.TypeOf(RecentReadErrorMetrics{}),
			want:   []string{"occurrenceCount", "uniqueObjectCount", "errorTypes"},
		},
		{
			name:   "CleanupCandidateMetrics",
			typeOf: reflect.TypeOf(CleanupCandidateMetrics{}),
			want:   []string{"method", "driveIndex", "fileCount", "fileBytes", "reclaimableBytes"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := make([]string, test.typeOf.NumField())
			for i := range got {
				name := test.typeOf.Field(i).Name
				got[i] = strings.ToLower(name[:1]) + name[1:]
			}
			sort.Strings(got)
			want := append([]string(nil), test.want...)
			sort.Strings(want)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Go fields = %v, CUE contract fields = %v", got, want)
			}
		})
	}
}
