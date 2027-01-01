package benchmark

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/management"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

func TestParseProcessMemoryStatus(t *testing.T) {
	status := []byte("Name:\tflexraid\nVmSize:\t204800 kB\nVmHWM:\t81920 kB\nVmRSS:\t65536 kB\nRssAnon:\t60000 kB\nRssFile:\t5000 kB\nRssShmem:\t536 kB\nVmSwap:\t1024 kB\n")
	got, err := parseProcessMemoryStatus(status)
	if err != nil {
		t.Fatalf("parseProcessMemoryStatus: %v", err)
	}
	if got["VmRSS"] != 65536 || got["VmHWM"] != 81920 || got["RssAnon"] != 60000 || got["VmSwap"] != 1024 {
		t.Fatalf("unexpected process memory values: %#v", got)
	}
}

func TestParseProcessMemoryStatusRequiresRSS(t *testing.T) {
	if _, err := parseProcessMemoryStatus([]byte("Name:\tflexraid\nVmSize:\t1024 kB\n")); err == nil {
		t.Fatal("expected missing VmRSS to fail")
	}
}

func TestEnduranceCachePayloadBytes(t *testing.T) {
	metrics := map[string]any{
		"flexraid_orchestration_cache": map[string]any{
			"stripe_cache_data_bytes": float64(100),
			"symlink_target_bytes":    float64(7),
		},
		"flexraid_distribution_cache": map[string]any{
			"cached_chunk_bytes": float64(23),
		},
	}
	if got := enduranceCachePayloadBytes(metrics); got != 100 {
		t.Fatalf("enduranceCachePayloadBytes() = %d, want Runtime Object Cache payload 100", got)
	}
}

func TestEnduranceCreateReadDeleteTracksWorkingSet(t *testing.T) {
	directory := t.TempDir()
	recorder, err := newEnduranceRecorder(filepath.Join(directory, "operations.jsonl"))
	if err != nil {
		t.Fatalf("newEnduranceRecorder: %v", err)
	}
	defer recorder.Close()
	counters := &enduranceCounters{}
	file, err := createEnduranceFile(directory, 7, 256<<10, recorder, counters, "test")
	if err != nil {
		t.Fatalf("createEnduranceFile: %v", err)
	}
	if counters.active.Load() != 1 || counters.bytes.Load() != file.size {
		t.Fatalf("working set after create: files=%d bytes=%d", counters.active.Load(), counters.bytes.Load())
	}
	info, err := os.Stat(file.path)
	if err != nil {
		t.Fatalf("stat sparse file: %v", err)
	}
	if info.Size() != file.size {
		t.Fatalf("sparse file size = %d, want %d", info.Size(), file.size)
	}
	if err := readEnduranceFile(file, recorder, counters, "test", 0, file.size); err != nil {
		t.Fatalf("readEnduranceFile: %v", err)
	}
	if err := writeRandomEnduranceRange(file, rand.New(rand.NewSource(1)), recorder, counters); err != nil {
		t.Fatalf("writeRandomEnduranceRange: %v", err)
	}
	if err := deleteEnduranceFile(file, recorder, counters, "test"); err != nil {
		t.Fatalf("deleteEnduranceFile: %v", err)
	}
	if counters.active.Load() != 0 || counters.bytes.Load() != 0 {
		t.Fatalf("working set after delete: files=%d bytes=%d", counters.active.Load(), counters.bytes.Load())
	}
	if _, err := os.Stat(file.path); !os.IsNotExist(err) {
		t.Fatalf("deleted file still exists or stat failed unexpectedly: %v", err)
	}
}

func TestCacheEvictionRequiredOnlyAbovePositiveLimit(t *testing.T) {
	for _, test := range []struct {
		cacheBytes int64
		limit      int64
		want       bool
	}{
		{cacheBytes: 2 << 30, limit: 2 << 30, want: false},
		{cacheBytes: (2 << 30) + 1, limit: 2 << 30, want: true},
		{cacheBytes: 1, limit: 0, want: false},
		{cacheBytes: 0, limit: -1, want: false},
	} {
		if got := cacheEvictionRequired(test.cacheBytes, test.limit); got != test.want {
			t.Errorf("cacheEvictionRequired(%d, %d) = %t, want %t", test.cacheBytes, test.limit, got, test.want)
		}
	}
}

func TestClampEnduranceRSSLimitUsesSeventyPercentOfCgroup(t *testing.T) {
	if got := clampEnduranceRSSLimit(10<<30, 8<<30); got != (int64(8<<30) * 7 / 10) {
		t.Fatalf("clampEnduranceRSSLimit() = %d, want 5.6 GiB", got)
	}
	if got := clampEnduranceRSSLimit(4<<30, 8<<30); got != 4<<30 {
		t.Fatalf("clampEnduranceRSSLimit() = %d, want requested 4 GiB", got)
	}
	if got := clampEnduranceRSSLimit(4<<30, 0); got != 4<<30 {
		t.Fatalf("clampEnduranceRSSLimit() without cgroup limit = %d, want requested 4 GiB", got)
	}
}

func TestWriteEnduranceDashboardEmbedsSamplesAndEvictions(t *testing.T) {
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "endurance-summary.json"), []byte(`{"cache_limit_bytes":2147483648,"peak_worker_rss_kib":1024}`), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "endurance-metrics.jsonl"), []byte(`{"elapsed_ns":1000000000,"cache_payload_bytes":1234,"worker_metrics":{"/gc/heap/live:bytes":5678},"process_memory":{"worker":{"status_kib":{"VmRSS":1024,"VmHWM":1024}}}}`+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "operations.jsonl"), []byte(`{"operation":"cache-eviction","cache_bytes_before":3000,"cache_bytes_after":1000,"evicted_bytes":2000}`+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := writeEnduranceDashboard(directory); err != nil {
		t.Fatalf("writeEnduranceDashboard: %v", err)
	}
	rendered, err := os.ReadFile(filepath.Join(directory, "endurance-dashboard.html"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"FlexRAID Endurance Memory Evaluation", "cache_payload_bytes", "cache_bytes_before", "2 GiB cache target"} {
		if !strings.Contains(string(rendered), want) {
			t.Errorf("dashboard does not contain %q", want)
		}
	}
}

func TestWriteEnduranceManifestRecordsDebugMode(t *testing.T) {
	directory := t.TempDir()
	opts := enduranceOptions{
		targetBytes:      12 << 30,
		maxPhysicalBytes: defaultEndurancePhysicalLimitBytes(4),
		fileSize:         64 << 20,
		duration:         30 * time.Minute,
		sampleInterval:   5 * time.Second,
		opsPerSecond:     5,
		debug:            true,
	}
	if err := writeEnduranceManifest(opts, directory, nil, 192); err != nil {
		t.Fatalf("writeEnduranceManifest: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(directory, "endurance-manifest.json"))
	if err != nil {
		t.Fatalf("read endurance manifest: %v", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatalf("decode endurance manifest: %v", err)
	}
	if got := manifest["debug_diagnostics_enabled"]; got != true {
		t.Fatalf("debug_diagnostics_enabled = %v, want true", got)
	}
	if got := manifest["max_physical_allocated_bytes"]; got != float64(defaultEndurancePhysicalLimitBytes(4)) {
		t.Fatalf("max_physical_allocated_bytes = %v, want %d", got, defaultEndurancePhysicalLimitBytes(4))
	}
}

func TestMeasurePhysicalFileBytesAcrossRoots(t *testing.T) {
	first := t.TempDir()
	second := t.TempDir()
	if err := os.WriteFile(filepath.Join(first, "chunk-a"), []byte("12345"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(second, "chunk-b"), []byte("1234567"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(first, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(first, "nested", "chunk-c"), []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := measurePhysicalFileBytes([]string{first, second})
	if err != nil {
		t.Fatalf("measurePhysicalFileBytes: %v", err)
	}
	if got != 15 {
		t.Fatalf("measurePhysicalFileBytes() = %d, want file lengths 15", got)
	}
}

func TestMeasurePhysicalAllocatedBytesForSparseFiles(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "sparse-chunk")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(64 << 20); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte("header"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := measurePhysicalAllocatedBytes([]string{root})
	if err != nil {
		t.Fatal(err)
	}
	if got >= 64<<20 {
		t.Fatalf("allocated bytes for sparse 64 MiB file = %d, want less than logical size", got)
	}
	fileBytes, err := measurePhysicalFileBytes([]string{root})
	if err != nil {
		t.Fatal(err)
	}
	if fileBytes != 64<<20 {
		t.Fatalf("physical file length = %d, want 64 MiB", fileBytes)
	}
}

func TestDefaultEndurancePhysicalLimitScalesWithDriveCount(t *testing.T) {
	for _, test := range []struct {
		drives int
		want   int64
	}{
		{drives: 4, want: 36_000_000_000},
		{drives: 5, want: 45_000_000_000},
		{drives: 0, want: 0},
	} {
		if got := defaultEndurancePhysicalLimitBytes(test.drives); got != test.want {
			t.Errorf("defaultEndurancePhysicalLimitBytes(%d) = %d, want %d", test.drives, got, test.want)
		}
	}
}

func TestUpdatePhysicalStorageUsageTracksPeakAndLimit(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "chunk")
	if err := os.WriteFile(path, []byte("123456"), 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	allocated := info.Sys().(*syscall.Stat_t).Blocks * 512
	if allocated <= 0 {
		t.Fatal("test file has no allocated blocks")
	}
	counters := &enduranceCounters{}
	reached, used, err := updatePhysicalStorageUsage([]string{root}, allocated-1, counters)
	if err != nil {
		t.Fatal(err)
	}
	if !reached || used != allocated || counters.allocatedBytes.Load() != allocated || counters.peakAllocatedBytes.Load() != allocated ||
		counters.physicalBytes.Load() != 6 || counters.peakPhysicalBytes.Load() != 6 {
		t.Fatalf("first allocated usage check = (reached=%t, used=%d, current=%d, peak=%d), want allocated=%d", reached, used, counters.allocatedBytes.Load(), counters.peakAllocatedBytes.Load(), allocated)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	reached, used, err = updatePhysicalStorageUsage([]string{root}, allocated-1, counters)
	if err != nil {
		t.Fatal(err)
	}
	if reached || used != 0 || counters.allocatedBytes.Load() != 0 || counters.peakAllocatedBytes.Load() != allocated ||
		counters.physicalBytes.Load() != 0 || counters.peakPhysicalBytes.Load() != 6 {
		t.Fatalf("second allocated usage check = (reached=%t, used=%d, current=%d, peak=%d), want peak=%d", reached, used, counters.allocatedBytes.Load(), counters.peakAllocatedBytes.Load(), allocated)
	}
}

func TestPhysicalStorageLimitReachedAtOrAboveLimit(t *testing.T) {
	for _, test := range []struct {
		used, limit int64
		want        bool
	}{
		{used: 99, limit: 100, want: false},
		{used: 100, limit: 100, want: true},
		{used: 101, limit: 100, want: true},
		{used: 100, limit: 0, want: false},
	} {
		if got := physicalStorageLimitReached(test.used, test.limit); got != test.want {
			t.Errorf("physicalStorageLimitReached(%d, %d) = %t, want %t", test.used, test.limit, got, test.want)
		}
	}
}

func TestEnduranceHostMemorySnapshotIncludesOOMDiagnostics(t *testing.T) {
	snapshot := enduranceHostMemorySnapshot()
	for _, key := range []string{
		"cgroup_memory_current_bytes",
		"cgroup_memory_max_bytes",
		"cgroup_memory_events",
		"cgroup_memory_pressure",
		"host_meminfo",
		"host_memory_pressure",
	} {
		if _, ok := snapshot[key]; !ok {
			t.Errorf("host memory snapshot is missing %q", key)
		}
	}
}

func TestEnduranceDebugMonitorEmitsStallAndMemoryDiagnostics(t *testing.T) {
	logFile, err := os.CreateTemp(t.TempDir(), "endurance-debug-*.log")
	if err != nil {
		t.Fatalf("create debug log: %v", err)
	}
	previousStderr := os.Stderr
	os.Stderr = logFile
	defer func() { os.Stderr = previousStderr }()

	phase := atomic.Value{}
	phase.Store("randomized-workload")
	operation := atomic.Value{}
	operation.Store("overwrite+sync file=17")
	stop := startEnduranceDebugMonitor(true, os.Getpid(), time.Now(), &phase, &operation, &enduranceCounters{}, 5*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	stop()
	if err := logFile.Close(); err != nil {
		t.Fatalf("close debug log: %v", err)
	}
	data, err := os.ReadFile(logFile.Name())
	if err != nil {
		t.Fatalf("read debug log: %v", err)
	}
	for _, want := range []string{"ENDURANCE_DEBUG_HEARTBEAT", `"phase":"randomized-workload"`, `"current_operation":"overwrite+sync file=17"`, "cgroup_memory_events"} {
		if !strings.Contains(string(data), want) {
			t.Errorf("debug output does not contain %q", want)
		}
	}
}

func TestReadCgroupMemoryLimitParsesV1AndV2Values(t *testing.T) {
	for _, test := range []struct {
		name  string
		value string
		want  int64
	}{
		{name: "v1 limit", value: "8589934592\n", want: 8 << 30},
		{name: "v2 unlimited", value: "max\n", want: 0},
		{name: "v1 unlimited sentinel", value: "9223372036854771712\n", want: 0},
		{name: "invalid", value: "invalid\n", want: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := parseCgroupMemoryLimit(test.value); got != test.want {
				t.Fatalf("parseCgroupMemoryLimit(%q) = %d, want %d", test.value, got, test.want)
			}
		})
	}
}

func TestWritePhysicalResidualReportInventoriesEveryDrive(t *testing.T) {
	root := t.TempDir()
	roots := []string{filepath.Join(root, "drive-1"), filepath.Join(root, "drive-2")}
	for _, drive := range roots {
		if err := os.MkdirAll(drive, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	objectID, err := shared.ParseObjectID("123e4567-e89b-42d3-a456-426614174000")
	if err != nil {
		t.Fatal(err)
	}
	key := storage.FileKey{
		ObjectID: objectID, StripeVersion: 7, StripeID: 3,
		LayoutID: storage.LayoutID{Type: 'M', DriveCount: 2, Role: storage.ChunkRoleData, Index: 1},
	}
	relative, err := key.Path()
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		filepath.Join(roots[0], filepath.FromSlash(relative)):           "chunk-data",
		filepath.Join(roots[0], "unexpected.tmp"):                       "unknown",
		filepath.Join(roots[0], ".flexraid-preserved", "damaged.chunk"): "preserved-data",
		filepath.Join(roots[1], "another-unrecognized-file"):            "other",
	}
	for path, content := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	output := filepath.Join(root, "results")
	if err := os.Mkdir(output, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writePhysicalResidualReport(roots, []string{"disk-a", "disk-b"}, output); err != nil {
		t.Fatalf("writePhysicalResidualReport: %v", err)
	}

	file, err := os.Open(filepath.Join(output, "physical-residual-files.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var records []physicalResidualFile
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var record physicalResidualFile
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(records) != 4 {
		t.Fatalf("residual records = %d, want 4: %+v", len(records), records)
	}
	var foundChunk, foundPreserved bool
	for _, record := range records {
		if record.ObjectID == objectID.String() && record.StripeID == 3 && record.Version == 7 && record.Layout == "M2D1" && record.Recognized {
			foundChunk = true
		}
		if record.Preserved && record.Path == ".flexraid-preserved/damaged.chunk" {
			foundPreserved = true
		}
	}
	if !foundChunk || !foundPreserved {
		t.Fatalf("recognized chunk=%t preserved file=%t; records=%+v", foundChunk, foundPreserved, records)
	}

	data, err := os.ReadFile(filepath.Join(output, "physical-residual-summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var summary struct {
		DriveCount int `json:"drive_count"`
		Drives     []struct {
			Drive             string `json:"drive"`
			Files             uint64 `json:"files"`
			ManagedChunkFiles uint64 `json:"managed_chunk_files"`
			UnrecognizedFiles uint64 `json:"unrecognized_files"`
			PreservedFiles    uint64 `json:"preserved_files"`
			NonPreservedBytes int64  `json:"non_preserved_bytes"`
		} `json:"drives"`
	}
	if err := json.Unmarshal(data, &summary); err != nil {
		t.Fatal(err)
	}
	if summary.DriveCount != 2 || len(summary.Drives) != 2 {
		t.Fatalf("drive summary = %+v", summary)
	}
	if got := summary.Drives[0]; got.Drive != "disk-a" || got.Files != 3 || got.ManagedChunkFiles != 1 || got.UnrecognizedFiles != 1 || got.PreservedFiles != 1 || got.NonPreservedBytes != int64(len("chunk-data")+len("unknown")) {
		t.Fatalf("first drive summary = %+v", got)
	}
	if got := summary.Drives[1]; got.Drive != "disk-b" || got.Files != 1 || got.UnrecognizedFiles != 1 {
		t.Fatalf("second drive summary = %+v", got)
	}
}

func TestValidateEnduranceFinalState(t *testing.T) {
	t.Run("clean logical state permits physical history for dedicated cleanup test", func(t *testing.T) {
		directory := t.TempDir()
		workerLog := filepath.Join(directory, "worker.log")
		if err := os.WriteFile(workerLog, []byte("Cleanup completed"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := validateEnduranceFinalState(false, 0, 0, workerLog); err != nil {
			t.Fatalf("validateEnduranceFinalState: %v", err)
		}
	})

	t.Run("physical limit fails", func(t *testing.T) {
		if err := validateEnduranceFinalState(true, 0, 0, ""); err == nil || !strings.Contains(err.Error(), "physical storage limit") {
			t.Fatalf("error = %v, want physical storage limit failure", err)
		}
	})
	t.Run("logical leftovers fail", func(t *testing.T) {
		if err := validateEnduranceFinalState(false, 1, 1, ""); err == nil || !strings.Contains(err.Error(), "logical data") {
			t.Fatalf("error = %v, want logical leftovers failure", err)
		}
	})
	t.Run("recovered Cleanup panic fails", func(t *testing.T) {
		directory := t.TempDir()
		workerLog := filepath.Join(directory, "worker.log")
		if err := os.WriteFile(workerLog, []byte("Orchestration Cleanup background unit panicked"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := validateEnduranceFinalState(false, 0, 0, workerLog); err == nil || !strings.Contains(err.Error(), "Cleanup panic") {
			t.Fatalf("error = %v, want Cleanup panic failure", err)
		}
	})

}

func TestMeasurePhysicalFileBytesToleratesConcurrentCleanup(t *testing.T) {
	root := t.TempDir()
	const directories = 64
	for index := 0; index < directories; index++ {
		directory := filepath.Join(root, fmt.Sprintf("object-%03d", index))
		if err := os.Mkdir(directory, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, "chunk"), []byte("physical-data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	removed := make(chan error, 1)
	go func() {
		<-start
		for index := 0; index < directories; index++ {
			if err := os.RemoveAll(filepath.Join(root, fmt.Sprintf("object-%03d", index))); err != nil {
				removed <- err
				return
			}
		}
		removed <- nil
	}()
	close(start)
	for index := 0; index < 20; index++ {
		if _, err := measurePhysicalFileBytes([]string{root}); err != nil {
			t.Fatalf("concurrent physical usage sample %d failed during Cleanup: %v", index, err)
		}
	}
	if err := <-removed; err != nil {
		t.Fatalf("remove physical files: %v", err)
	}
}

func TestFilesystemEnduranceTreeCreatesHardLinks(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	counters := &enduranceCounters{}
	if err := buildFilesystemEnduranceTree(root, rand.New(rand.NewSource(7)), counters); err != nil {
		t.Fatalf("buildFilesystemEnduranceTree: %v", err)
	}
	if got, want := counters.directories.Load(), uint64(341); got != want {
		t.Fatalf("directories created = %d, want %d", got, want)
	}
	if got, want := counters.hardLinks.Load(), uint64(1024); got != want {
		t.Fatalf("hard links created = %d, want %d", got, want)
	}
	original := filepath.Join(root, "dir-0", "dir-0", "dir-0", "dir-0", "file-00.bin")
	alias := filepath.Join(filepath.Dir(original), "file-00-link-00.bin")
	originalInfo, err := os.Stat(original)
	if err != nil {
		t.Fatal(err)
	}
	aliasInfo, err := os.Stat(alias)
	if err != nil {
		t.Fatal(err)
	}
	originalStat, ok := originalInfo.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("original file does not expose syscall.Stat_t")
	}
	aliasStat, ok := aliasInfo.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("hard-link alias does not expose syscall.Stat_t")
	}
	if originalStat.Ino != aliasStat.Ino {
		t.Fatalf("hard-link inode mismatch: original=%d alias=%d", originalStat.Ino, aliasStat.Ino)
	}
}

func TestFilesystemEnduranceCycleCopiesAndRemovesTrees(t *testing.T) {
	root := t.TempDir()
	recorder, err := newEnduranceRecorder(filepath.Join(root, "operations.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer recorder.Close()
	workRoot := filepath.Join(root, "work")
	if err := os.Mkdir(workRoot, 0755); err != nil {
		t.Fatal(err)
	}
	counters := &enduranceCounters{}
	if err := runFilesystemEnduranceWorkload(workRoot, time.Millisecond, 11, recorder, counters, nil, nil, nil); err != nil {
		t.Fatalf("runFilesystemEnduranceWorkload: %v", err)
	}
	if got := counters.filesystemCycles.Load(); got != 1 {
		t.Fatalf("completed cycles = %d, want 1", got)
	}
	if got := counters.hardLinks.Load(); got != 1024 {
		t.Fatalf("hard links = %d, want 1024", got)
	}
	if got := counters.copiedFiles.Load(); got != 3072 {
		t.Fatalf("copied files = %d, want 3072", got)
	}
	entries, err := os.ReadDir(workRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("cycle left %d entries behind: %v", len(entries), entries)
	}
}

func TestLargeFileEnduranceStopsAtDeadlineAndCleansSparseImage(t *testing.T) {
	root := t.TempDir()
	recorder, err := newEnduranceRecorder(filepath.Join(root, "operations.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer recorder.Close()
	counters := &enduranceCounters{}
	evictions := 0
	physicalChecks := 0
	observedLogicalSize := int64(0)
	observedAllocatedBytes := uint64(0)
	memoryChecks := 0
	logicalBytes := int64(1 << 30)
	writeBytes := int64(8 << 20)
	base := time.Now()
	clockCalls := 0
	now := func() time.Time {
		clockCalls++
		if clockCalls > 100 {
			return base.Add(2 * time.Second)
		}
		return base
	}
	err = runLargeFileEnduranceWorkloadWithClock(root, logicalBytes, writeBytes, time.Second, 19, recorder, counters, func() error {
		evictions++
		return nil
	}, func() (bool, error) {
		physicalChecks++
		info, err := os.Stat(filepath.Join(root, "large-file-image.raw"))
		if err != nil {
			return false, err
		}
		observedLogicalSize = info.Size()
		if stat, ok := info.Sys().(*syscall.Stat_t); ok {
			observedAllocatedBytes = uint64(stat.Blocks * 512)
		}
		return false, nil
	}, func() error {
		memoryChecks++
		return nil
	}, false, now)
	if !errors.Is(err, errLargeFileDurationReached) {
		t.Fatalf("runLargeFileEnduranceWorkloadWithClock error = %v, want duration deadline", err)
	}
	if _, err := os.Stat(filepath.Join(root, "large-file-image.raw")); !os.IsNotExist(err) {
		t.Fatalf("deadline stop left image behind: %v", err)
	}
	if got := counters.largeFileLogicalBytes.Load(); got != logicalBytes || observedLogicalSize != logicalBytes {
		t.Fatalf("logical image size recorded/observed = %d/%d, want %d", got, observedLogicalSize, logicalBytes)
	}
	if observedAllocatedBytes == 0 || observedAllocatedBytes >= uint64(logicalBytes) {
		t.Fatalf("expected sparse allocation below logical size, allocated=%d logical=%d", observedAllocatedBytes, logicalBytes)
	}
	if counters.active.Load() != 0 || counters.bytes.Load() != 0 {
		t.Fatalf("large-file working set not drained: active=%d bytes=%d", counters.active.Load(), counters.bytes.Load())
	}
	if got := counters.largeFileWrittenBytes.Load(); got == 0 {
		t.Fatal("deadline stopped before any write was completed")
	}
	if got := counters.largeFileReadBytes.Load(); got == 0 {
		t.Fatalf("expected sampled reads before deadline, got %d bytes", got)
	}
	if got := counters.largeFileUpdates.Load(); got == 0 {
		t.Fatal("expected at least one update before deadline")
	}
	if evictions == 0 || physicalChecks == 0 || memoryChecks == 0 {
		t.Fatalf("guard callbacks not exercised: evictions=%d physical=%d memory=%d", evictions, physicalChecks, memoryChecks)
	}
	operations, err := os.ReadFile(filepath.Join(root, "operations.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(operations), `"operation":"duration-deadline-stop"`) || !strings.Contains(string(operations), `"status":"stopped"`) {
		t.Fatalf("deadline stop was not recorded: %s", operations)
	}
}

func TestLargeFileEnduranceStopsInitialFillAtDeadline(t *testing.T) {
	root := t.TempDir()
	recorder, err := newEnduranceRecorder(filepath.Join(root, "operations.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer recorder.Close()
	writeBytes := int64(8 * largeFileEnduranceChunkBytes)
	counters := &enduranceCounters{}
	base := time.Now()
	clockCalls := 0
	now := func() time.Time {
		clockCalls++
		if clockCalls > 4 {
			return base.Add(2 * time.Second)
		}
		return base
	}
	err = runLargeFileEnduranceWorkloadWithClock(root, 1<<30, writeBytes, time.Second, 31, recorder, counters, nil, nil, nil, true, now)
	if !errors.Is(err, errLargeFileDurationReached) {
		t.Fatalf("runLargeFileEnduranceWorkloadWithClock error = %v, want duration deadline", err)
	}
	if got := counters.largeFileWrittenBytes.Load(); got != largeFileEnduranceChunkBytes {
		t.Fatalf("initial bytes written before deadline = %d, want one extent (%d)", got, largeFileEnduranceChunkBytes)
	}
	if counters.largeFileUpdates.Load() != 0 || counters.largeFileReadBytes.Load() != 0 {
		t.Fatalf("update/read phase started after initial-fill deadline: updates=%d read=%d", counters.largeFileUpdates.Load(), counters.largeFileReadBytes.Load())
	}
	if counters.active.Load() != 0 || counters.bytes.Load() != 0 {
		t.Fatalf("deadline cleanup left working set: active=%d bytes=%d", counters.active.Load(), counters.bytes.Load())
	}
	if _, err := os.Stat(filepath.Join(root, "large-file-image.raw")); !os.IsNotExist(err) {
		t.Fatalf("deadline stop left image behind: %v", err)
	}
	operations, err := os.ReadFile(filepath.Join(root, "operations.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(operations), `"operation":"initial-write-sync"`) || !strings.Contains(string(operations), `"operation":"duration-deadline-stop"`) {
		t.Fatalf("deadline should skip the next Sync and record its stop: %s", operations)
	}
}

func TestLargeFileEnduranceRejectsInvalidSizes(t *testing.T) {
	for _, writeBytes := range []int64{0, largeFileEnduranceChunkBytes - 1, 2 * largeFileEnduranceChunkBytes} {
		err := runLargeFileEnduranceWorkload(t.TempDir(), largeFileEnduranceChunkBytes, writeBytes, time.Second, 1, nil, &enduranceCounters{}, nil, nil, nil, false)
		if err == nil {
			t.Fatalf("write size %d unexpectedly accepted", writeBytes)
		}
	}
}

func TestLargeFileEnduranceDeadlineBeforeFirstWriteStillCleansUp(t *testing.T) {
	writeBytes := int64(largeFileEnduranceChunkBytes)
	root := t.TempDir()
	counters := &enduranceCounters{}
	err := runLargeFileEnduranceWorkload(root, writeBytes, writeBytes, time.Nanosecond, 23, nil, counters, nil, nil, nil, true)
	if !errors.Is(err, errLargeFileDurationReached) {
		t.Fatalf("runLargeFileEnduranceWorkload error = %v, want duration deadline", err)
	}
	if counters.largeFileWrittenBytes.Load() != 0 || counters.largeFileReadBytes.Load() != 0 || counters.largeFileUpdates.Load() != 0 {
		t.Fatalf("I/O occurred after deadline: written=%d read=%d updates=%d", counters.largeFileWrittenBytes.Load(), counters.largeFileReadBytes.Load(), counters.largeFileUpdates.Load())
	}
	if counters.active.Load() != 0 || counters.bytes.Load() != 0 {
		t.Fatalf("large-file workload not cleaned up: active=%d bytes=%d", counters.active.Load(), counters.bytes.Load())
	}
	if _, err := os.Stat(filepath.Join(root, "large-file-image.raw")); !os.IsNotExist(err) {
		t.Fatalf("deadline stop left image behind: %v", err)
	}
}

func TestEnduranceLifecyclePhase(t *testing.T) {
	for _, test := range []struct {
		value any
		want  string
	}{
		{value: float64(management.LifecycleReady), want: "Ready"},
		{value: float64(management.LifecycleCacheLimited), want: "CacheLimited"},
		{value: float64(3), want: "LifecyclePhase(3)"},
	} {
		got, err := enduranceLifecyclePhase(test.value)
		if err != nil || got != test.want {
			t.Errorf("enduranceLifecyclePhase(%v) = %q, %v; want %q", test.value, got, err, test.want)
		}
	}
	if _, err := enduranceLifecyclePhase("Ready"); err == nil {
		t.Fatal("expected a non-numeric Lifecycle value to fail")
	}
}

func TestBoolCount(t *testing.T) {
	if got := boolCount(false, true, false, true); got != 2 {
		t.Fatalf("boolCount() = %d, want 2", got)
	}
}

func TestCacheSafetyHysteresisBytes(t *testing.T) {
	if got := cacheSafetyHysteresisBytes(false, 64<<20); got != 0 {
		t.Fatalf("disabled hysteresis = %d, want 0", got)
	}
	if got := cacheSafetyHysteresisBytes(true, 64<<20); got != 16<<20 {
		t.Fatalf("64 MiB hysteresis = %d, want 16 MiB", got)
	}
	if got := cacheSafetyHysteresisBytes(true, 3); got != 1 {
		t.Fatalf("small hysteresis = %d, want 1", got)
	}
}

func TestCacheSafetyMaxFillWrites(t *testing.T) {
	for _, test := range []struct {
		limit     int64
		writeUnit int64
		want      int64
	}{
		{limit: 64 << 20, writeUnit: 4 << 20, want: 64},
		{limit: 65 << 20, writeUnit: 4 << 20, want: 68},
		{limit: 4 << 20, writeUnit: 4 << 20, want: 4},
		{limit: 0, writeUnit: 4 << 20, want: 0},
	} {
		if got := cacheSafetyMaxFillWrites(test.limit, test.writeUnit); got != test.want {
			t.Errorf("cacheSafetyMaxFillWrites(%d, %d) = %d, want %d", test.limit, test.writeUnit, got, test.want)
		}
	}
}
