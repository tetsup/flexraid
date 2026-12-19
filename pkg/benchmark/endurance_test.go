package benchmark

import (
	"encoding/json"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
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
	if got := enduranceCachePayloadBytes(metrics); got != 130 {
		t.Fatalf("enduranceCachePayloadBytes() = %d, want 130", got)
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
		targetBytes:    12 << 30,
		fileSize:       64 << 20,
		duration:       30 * time.Minute,
		idleDuration:   2 * time.Minute,
		sampleInterval: 5 * time.Second,
		opsPerSecond:   5,
		debug:          true,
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
