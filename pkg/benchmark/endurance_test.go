package benchmark

import (
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
