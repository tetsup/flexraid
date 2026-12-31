package benchmark

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tetsup/flexraid/pkg/management"
)

func TestRawBenchmarkRequiresOnlyDirectoryArgument(t *testing.T) {
	err := runRaw(nil)
	if err == nil || !strings.Contains(err.Error(), "--directory is required") {
		t.Fatalf("runRaw error = %v, want missing directory error", err)
	}
}

func TestCreateBenchmarkFilesCreatesDistinctRandomFiles(t *testing.T) {
	root := t.TempDir()
	files, bytesWritten, operations, elapsed, err := createBenchmarkFiles([]string{root}, 4096, 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 8 || bytesWritten != 8*4096 || operations != 8 || elapsed <= 0 {
		t.Fatalf("files=%d bytes=%d operations=%d elapsed=%s", len(files), bytesWritten, operations, elapsed)
	}
	seen := make(map[string]struct{})
	for _, path := range files {
		if _, ok := seen[path]; ok {
			t.Fatalf("duplicate generated path %q", path)
		}
		seen[path] = struct{}{}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() != 4096 {
			t.Fatalf("file %s size=%d, want 4096", path, info.Size())
		}
	}
}

func TestOverwriteAndReadProcessEachGeneratedFileOnce(t *testing.T) {
	root := t.TempDir()
	files, _, _, _, err := createBenchmarkFiles([]string{root}, 4096, 4)
	if err != nil {
		t.Fatal(err)
	}
	bytesWritten, writes, elapsed, err := measureOverwrite(files, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if writes != int64(len(files)) || bytesWritten != writes*4096 || elapsed <= 0 {
		t.Fatalf("overwrite bytes=%d operations=%d elapsed=%s", bytesWritten, writes, elapsed)
	}
	bytesRead, reads, readElapsed, err := measureRead(files, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if reads != int64(len(files)) || bytesRead != int64(len(files))*4096 || readElapsed <= 0 {
		t.Fatalf("read bytes=%d operations=%d elapsed=%s; want one pass over %d files", bytesRead, reads, readElapsed, len(files))
	}
}

func TestRemoveBenchmarkFiles(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "random-name")
	if err := os.WriteFile(path, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := removeBenchmarkFiles([]string{path}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("file still exists: %v", err)
	}
}

func TestDriveCapacityPathFallsBackToPhysicalMountpoint(t *testing.T) {
	mountpoint := t.TempDir()
	disk := management.DriveConfig{Root: filepath.Join(mountpoint, "not-created-yet"), Mountpoint: mountpoint}
	path, err := driveCapacityPath(disk)
	if err != nil {
		t.Fatal(err)
	}
	if path != mountpoint {
		t.Fatalf("capacity path = %q, want %q", path, mountpoint)
	}
}

func TestSelectBenchmarkDisksPreservesConfiguredOrderForEqualCapacity(t *testing.T) {
	parent := t.TempDir()
	disks := make([]management.DriveConfig, 5)
	for index := range disks {
		root := filepath.Join(parent, fmt.Sprintf("disk-%d", index))
		if err := os.Mkdir(root, 0700); err != nil {
			t.Fatal(err)
		}
		disks[index] = management.DriveConfig{Root: root, Mountpoint: parent, WWN: fmt.Sprintf("drive-%d", index)}
	}
	selected, err := selectBenchmarkDisks(disks)
	if err != nil {
		t.Fatal(err)
	}
	if len(selected) != 4 {
		t.Fatalf("selected %d drives, want 4", len(selected))
	}
}

func TestSelectTopBenchmarkDisksPreservesConfiguredOrderForEqualCapacity(t *testing.T) {
	candidates := make([]benchmarkDiskCandidate, 5)
	for index := range candidates {
		candidates[index] = benchmarkDiskCandidate{
			drive: management.DriveConfig{WWN: fmt.Sprintf("drive-%d", index)},
			free:  1024,
		}
	}
	selected := selectTopBenchmarkDisks(candidates)
	for index := range selected {
		if selected[index].WWN != fmt.Sprintf("drive-%d", index) {
			t.Fatalf("selected drive %d = %s, want drive-%d", index, selected[index].WWN, index)
		}
	}
}

func TestValidateBenchmarkCapacityRejectsOverflow(t *testing.T) {
	disks := []management.DriveConfig{{WWN: "drive-1", Mountpoint: "/unused"}}
	if err := validateBenchmarkCapacity(disks, int64(^uint64(0)>>1)); err == nil {
		t.Fatal("accepted overflowing size")
	}
}

func TestRenderWorkerConfigUsesIsolatedRootsAndEnablesGRPC(t *testing.T) {
	disks := []management.DriveConfig{
		{Root: "/original/disk1", Mountpoint: "/mnt/disk1", WWN: "drive-1", CleanupDeleteDeprecatedVersionsAllowed: true, CleanupPreserveAbnormalDataAllowed: true, CleanupDeleteLogicalObjectsAllowed: true},
		{Root: "/original/disk2", Mountpoint: "/mnt/disk2", WWN: "drive-2", CleanupDeleteDeprecatedVersionsAllowed: true, CleanupPreserveAbnormalDataAllowed: true, CleanupDeleteLogicalObjectsAllowed: true},
		{Root: "/original/disk3", Mountpoint: "/mnt/disk3", WWN: "drive-3", CleanupDeleteDeprecatedVersionsAllowed: true, CleanupPreserveAbnormalDataAllowed: true, CleanupDeleteLogicalObjectsAllowed: true},
		{Root: "/original/disk4", Mountpoint: "/mnt/disk4", WWN: "drive-4", CleanupDeleteDeprecatedVersionsAllowed: true, CleanupPreserveAbnormalDataAllowed: true, CleanupDeleteLogicalObjectsAllowed: true},
	}
	roots := []string{"/mnt/disk1/temp", "/mnt/disk2/temp", "/mnt/disk3/temp", "/mnt/disk4/temp"}
	config, err := renderWorkerConfig(disks, roots, "/tmp/fuse-mount", "/tmp/worker.sock", false)
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"root: /mnt/disk1/temp", "mountpoint: /mnt/disk4", "wwn: drive-4", "mountpoint: /tmp/fuse-mount", "grpc_socket_path: /tmp/worker.sock", "grpc_enabled: true", "cleanup_delete_deprecated_versions_allowed: true", "cleanup_preserve_abnormal_data_allowed: true", "cleanup_delete_logical_objects_allowed: true"} {
		if !strings.Contains(config, expected) {
			t.Fatalf("missing %q:\n%s", expected, config)
		}
	}
	if strings.Contains(config, "/original/") {
		t.Fatalf("retained original roots:\n%s", config)
	}
	disabledConfig, err := renderWorkerConfig(disks, roots, "/tmp/fuse-mount", "/tmp/worker.sock", true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(disabledConfig, "disable_cleanup_worker: true") {
		t.Fatalf("disabled config did not disable Cleanup worker:\n%s", disabledConfig)
	}
}

func TestValidateOutputPathRejectsOverlappingStoragePaths(t *testing.T) {
	root := t.TempDir()
	config := testConfig(filepath.Join(root, "disk"))
	for _, output := range []string{config.Disks[0].Root, filepath.Join(config.Disks[0].Root, "results"), root} {
		if err := validateOutputPath(output, config); err == nil {
			t.Fatalf("validateOutputPath(%q) succeeded", output)
		}
	}
}

func TestValidateOutputPathAllowsSibling(t *testing.T) {
	root := t.TempDir()
	config := testConfig(filepath.Join(root, "disk"))
	if err := validateOutputPath(filepath.Join(root, "results"), config); err != nil {
		t.Fatal(err)
	}
}

func TestValidateOutputPathResolvesSymlinks(t *testing.T) {
	root := t.TempDir()
	config := testConfig(filepath.Join(root, "disk"))
	link := filepath.Join(root, "output-link")
	if err := os.Symlink(config.Disks[0].Root, link); err != nil {
		t.Fatal(err)
	}
	if err := validateOutputPath(link, config); err == nil {
		t.Fatal("accepted symlink into storage root")
	}
}

func testConfig(root string) management.Config {
	parent := filepath.Dir(root)
	return management.Config{
		Disks:      []management.DriveConfig{{Root: root, Mountpoint: filepath.Join(parent, "physical")}},
		Mountpoint: filepath.Join(parent, "fuse"),
	}
}

func TestBenchmarkFileCountUsesReferenceAndMaximum(t *testing.T) {
	tests := []struct {
		label     string
		blockSize int64
		want      int
	}{
		{"4KiB capped", 4 << 10, 256},
		{"4KiB+1B capped", (4 << 10) + 1, 256},
		{"64KiB capped", 64 << 10, 256},
		{"6MiB+11KiB", (6 << 20) + (11 << 10), 85},
		{"stripe boundary +1B", (6 << 20) + (11 << 10) + 1, 85},
		{"64MiB reference", 64 << 20, 8},
	}
	for _, test := range tests {
		t.Run(test.label, func(t *testing.T) {
			got := benchmarkFileCount(test.blockSize, 512<<20, 256)
			if got != test.want {
				t.Fatalf("benchmarkFileCount() = %d, want %d", got, test.want)
			}
			if bytes := int64(got) * test.blockSize; bytes > 512<<20 {
				t.Fatalf("benchmark workload = %d bytes, exceeds 512 MiB", bytes)
			}
		})
	}
}

func TestCreateBenchmarkFilesCreatesExactlyRequestedCount(t *testing.T) {
	root := t.TempDir()
	files, bytesWritten, operations, elapsed, err := createBenchmarkFiles([]string{root}, 4096, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 3 || bytesWritten != 3*4096 || operations != 3 || elapsed <= 0 {
		t.Fatalf("files=%d bytes=%d operations=%d elapsed=%s", len(files), bytesWritten, operations, elapsed)
	}
}

func TestSelectIOSizes(t *testing.T) {
	all, err := selectIOSizes("")
	if err != nil || len(all) != len(ioSizes) {
		t.Fatalf("selectIOSizes(all) = %d, %v", len(all), err)
	}
	one, err := selectIOSizes("64MiB")
	if err != nil || len(one) != 1 || one[0].label != "64MiB" {
		t.Fatalf("selectIOSizes(single) = %#v, %v", one, err)
	}
	if _, err := selectIOSizes("invalid"); err == nil {
		t.Fatal("selectIOSizes accepted an unknown size")
	}
}

func TestAppendPhaseEventWritesTimestampedJSONL(t *testing.T) {
	output := t.TempDir()
	event := phaseEvent{Filesystem: "flexraid", IOSizeLabel: "4KiB", Direction: "write", StartedAtUnixNS: 100, FinishedAtUnixNS: 200, Status: "completed"}
	if err := appendPhaseEvent(output, event); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(output, "phase-timeline.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var got phaseEvent
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got != event {
		t.Fatalf("phase event = %+v, want %+v", got, event)
	}
}

func TestConfigureEnduranceWorkerCacheSafety(t *testing.T) {
	disks := []management.DriveConfig{
		{Root: "/original/disk1", Mountpoint: "/mnt/disk1", WWN: "drive-1"},
		{Root: "/original/disk2", Mountpoint: "/mnt/disk2", WWN: "drive-2"},
		{Root: "/original/disk3", Mountpoint: "/mnt/disk3", WWN: "drive-3"},
		{Root: "/original/disk4", Mountpoint: "/mnt/disk4", WWN: "drive-4"},
	}
	roots := []string{"/mnt/disk1/temp", "/mnt/disk2/temp", "/mnt/disk3/temp", "/mnt/disk4/temp"}
	base, err := renderWorkerConfig(disks, roots, "/tmp/fuse-mount", "/tmp/worker.sock", false)
	if err != nil {
		t.Fatal(err)
	}
	ordinary := configureEnduranceWorkerCacheSafety(base, false, 2<<30)
	for _, expected := range []string{
		"flexraid_cache_limit_bytes: 18446744073709551615",
		"cache_hysteresis_bytes: 0",
		"host_memory_minimum_bytes: 1",
		"host_memory_hysteresis_bytes: 0",
	} {
		if !strings.Contains(ordinary, expected) {
			t.Errorf("ordinary endurance policy missing %q: %s", expected, ordinary)
		}
	}
	ordinaryPath := filepath.Join(t.TempDir(), "worker.yaml")
	if err := os.WriteFile(ordinaryPath, []byte(ordinary), 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err := management.LoadConfig(ordinaryPath)
	if err != nil {
		t.Fatalf("LoadConfig for ordinary endurance policy: %v", err)
	}
	if loaded.CacheSafetyPolicy == nil || loaded.CacheSafetyPolicy.FlexRAIDCacheLimitBytes != ^uint64(0) {
		t.Fatalf("ordinary endurance cache safety policy = %+v, want disabled max limit", loaded.CacheSafetyPolicy)
	}
	safety := configureEnduranceWorkerCacheSafety(base, true, 64<<20)
	for _, expected := range []string{
		"flexraid_cache_limit_bytes: 67108864",
		"cache_hysteresis_bytes: 16777216",
		"host_memory_minimum_bytes: 1",
		"host_memory_hysteresis_bytes: 0",
	} {
		if !strings.Contains(safety, expected) {
			t.Errorf("cache safety policy missing %q: %s", expected, safety)
		}
	}
}
