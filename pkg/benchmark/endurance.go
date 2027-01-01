package benchmark

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tetsup/flexraid/pkg/management"
	"github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	defaultEnduranceTarget                = int64(12 << 30)
	defaultEnduranceFileSize              = int64(64 << 20)
	defaultEnduranceDuration              = 30 * time.Minute
	defaultEnduranceSample                = 5 * time.Second
	defaultEnduranceOpsPerSecond          = 5
	defaultEnduranceCacheLimit            = int64(2 << 30)
	defaultEnduranceRSSGuard              = int64(10 << 30)
	defaultEndurancePhysicalLimitPerDrive = int64(9_000_000_000)
	enduranceIOBufferSize                 = 1 << 20
	enduranceReadMax                      = 2 << 20
	enduranceReadMin                      = 64 << 10
	enduranceWriteMax                     = 1 << 20
	enduranceWriteMin                     = 64 << 10
)

var enduranceMetricsFileMu sync.Mutex

type enduranceOptions struct {
	configPath                string
	outputDir                 string
	targetBytes               int64
	cacheLimitBytes           int64
	maxWorkerRSSBytes         int64
	maxPhysicalBytes          int64
	fileSize                  int64
	duration                  time.Duration
	sampleInterval            time.Duration
	opsPerSecond              int
	seed                      int64
	readPercent               int
	writePercent              int
	replacePercent            int
	disableCacheCleanup       bool
	disableBackgroundCleanup  bool
	debug                     bool
	filesystemWorkload        bool
	largeFileWorkload         bool
	cacheSafetyWorkload       bool
	largeFileWriteBytes       int64
	skipLargeFileVerification bool
}

type enduranceFile struct {
	id   uint64
	path string
	size int64
}

type enduranceCounters struct {
	created               atomic.Uint64
	read                  atomic.Uint64
	written               atomic.Uint64
	deleted               atomic.Uint64
	failed                atomic.Uint64
	active                atomic.Int64
	bytes                 atomic.Int64
	cachePayloadBytes     atomic.Int64
	peakCacheBytes        atomic.Int64
	peakRSSKiB            atomic.Uint64
	sampleErrors          atomic.Uint64
	evictions             atomic.Uint64
	evictedBytes          atomic.Int64
	memoryGuardLimit      atomic.Int64
	memoryGuardHit        atomic.Bool
	physicalBytes         atomic.Int64
	allocatedBytes        atomic.Int64
	peakPhysicalBytes     atomic.Int64
	peakAllocatedBytes    atomic.Int64
	physicalLimitHit      atomic.Bool
	filesystemCycles      atomic.Uint64
	directories           atomic.Uint64
	hardLinks             atomic.Uint64
	copiedFiles           atomic.Uint64
	filesystemBytes       atomic.Int64
	largeFileLogicalBytes atomic.Int64
	largeFileWrittenBytes atomic.Int64
	largeFileReadBytes    atomic.Int64
	largeFileUpdates      atomic.Uint64
	largeFileExtents      atomic.Uint64
}

type enduranceRecorder struct {
	mu      sync.Mutex
	file    *os.File
	encoder *json.Encoder
}

type enduranceOperation struct {
	UnixTimeNS       int64  `json:"unix_time_ns"`
	StartedNS        int64  `json:"started_at_unix_ns"`
	EndedNS          int64  `json:"finished_at_unix_ns"`
	Phase            string `json:"phase"`
	Operation        string `json:"operation"`
	FileID           uint64 `json:"file_id,omitempty"`
	Bytes            int64  `json:"bytes,omitempty"`
	Offset           int64  `json:"offset,omitempty"`
	DurationNS       int64  `json:"duration_ns"`
	Status           string `json:"status"`
	Error            string `json:"error,omitempty"`
	CacheBytesBefore int64  `json:"cache_bytes_before,omitempty"`
	CacheBytesAfter  int64  `json:"cache_bytes_after,omitempty"`
	EvictedBytes     int64  `json:"evicted_bytes,omitempty"`
}

type enduranceSample struct {
	UnixTimeNS             int64             `json:"unix_time_ns"`
	ElapsedNS              int64             `json:"elapsed_ns"`
	Phase                  string            `json:"phase"`
	LifecyclePhase         string            `json:"lifecycle_phase"`
	ActiveFiles            int64             `json:"active_files"`
	LiveLogicalBytes       int64             `json:"live_logical_bytes"`
	Operations             map[string]uint64 `json:"operations"`
	CachePayloadBytes      int64             `json:"cache_payload_bytes"`
	PhysicalFileBytes      int64             `json:"physical_file_bytes"`
	PhysicalAllocatedBytes int64             `json:"physical_allocated_bytes"`
	WorkerMetrics          map[string]any    `json:"worker_metrics"`
	BenchmarkMetrics       map[string]any    `json:"benchmark_metrics"`
	ProcessMemory          map[string]any    `json:"process_memory"`
}

func runEndurance(args []string) (runErr error) {
	var opts enduranceOptions
	flags := flag.NewFlagSet("flexraid benchmark endurance", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.StringVar(&opts.configPath, "config", "", "Worker YAML configuration")
	flags.StringVar(&opts.outputDir, "output", "./flexraid-endurance-results", "result directory")
	flags.Int64Var(&opts.targetBytes, "target-logical-bytes", defaultEnduranceTarget, "logical working-set size; files are sparse until touched")
	flags.Int64Var(&opts.cacheLimitBytes, "cache-limit-bytes", defaultEnduranceCacheLimit, "cache payload threshold that triggers cache eviction")
	flags.Int64Var(&opts.maxWorkerRSSBytes, "max-worker-rss-bytes", defaultEnduranceRSSGuard, "stop workload before Worker RSS reaches this safety limit; automatically capped by the container memory limit")
	flags.Int64Var(&opts.maxPhysicalBytes, "max-physical-bytes", 0, "aggregate physical chunk file byte limit across all drives; default is 9 GB per configured drive")
	flags.Int64Var(&opts.fileSize, "file-size", defaultEnduranceFileSize, "size of each retained file")
	flags.DurationVar(&opts.duration, "duration", defaultEnduranceDuration, "duration of the randomized workload")
	flags.DurationVar(&opts.sampleInterval, "sample-interval", defaultEnduranceSample, "interval for memory and cache samples")
	flags.IntVar(&opts.opsPerSecond, "ops-per-second", defaultEnduranceOpsPerSecond, "target randomized operations per second; 0 means as fast as possible")
	flags.Int64Var(&opts.seed, "seed", 1, "deterministic random seed")
	flags.IntVar(&opts.readPercent, "read-percent", 60, "percentage of randomized operations that read")
	flags.IntVar(&opts.writePercent, "write-percent", 25, "percentage of randomized operations that overwrite")
	flags.IntVar(&opts.replacePercent, "replace-percent", 15, "percentage of randomized operations that delete and recreate a file")
	flags.BoolVar(&opts.disableCacheCleanup, "disable-cache-cleanup", false, "disable benchmark-triggered cache eviction")
	flags.BoolVar(&opts.disableBackgroundCleanup, "disable-background-cleanup", false, "disable the Worker background physical Cleanup loop")
	flags.BoolVar(&opts.debug, "debug", false, "emit per-operation and host-memory diagnostics for endurance failure investigation")
	flags.BoolVar(&opts.filesystemWorkload, "filesystem-workload", false, "run repeated directory-tree, hard-link, recursive-copy and recursive-delete endurance cycles")
	flags.BoolVar(&opts.largeFileWorkload, "large-file-workload", false, "run single large sparse-image and cache endurance workload")
	flags.BoolVar(&opts.cacheSafetyWorkload, "cache-safety-workload", false, "fill the runtime cache through FUSE, observe CacheLimited, then verify eviction-driven hysteresis recovery")
	flags.Int64Var(&opts.largeFileWriteBytes, "large-file-write-bytes", 8<<30, "dense data volume written across the large logical image")
	flags.BoolVar(&opts.skipLargeFileVerification, "skip-large-file-verification", false, "skip content checksums when the backing test filesystem intentionally discards data")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	if opts.configPath == "" {
		return errors.New("--config is required")
	}
	if opts.targetBytes <= 0 || opts.cacheLimitBytes <= 0 || opts.maxWorkerRSSBytes <= 0 || opts.maxPhysicalBytes < 0 || opts.fileSize <= 0 || opts.sampleInterval <= 0 || opts.opsPerSecond < 0 || opts.opsPerSecond > 1000 || (!opts.cacheSafetyWorkload && opts.duration <= 0) || (opts.cacheSafetyWorkload && opts.duration < 0) {
		return errors.New("target bytes, file size and sample interval must be positive; duration must be positive except for the cycle-based cache-safety workload; operation rate must not be negative")
	}
	if modes := boolCount(opts.filesystemWorkload, opts.largeFileWorkload, opts.cacheSafetyWorkload); modes > 1 {
		return errors.New("--filesystem-workload, --large-file-workload and --cache-safety-workload are mutually exclusive")
	}
	if opts.skipLargeFileVerification && !opts.largeFileWorkload {
		return errors.New("--skip-large-file-verification requires --large-file-workload")
	}
	if opts.cacheSafetyWorkload && opts.cacheLimitBytes < 4<<20 {
		return errors.New("--cache-safety-workload requires --cache-limit-bytes of at least 4 MiB")
	}
	if opts.largeFileWorkload && (opts.largeFileWriteBytes <= 0 || opts.largeFileWriteBytes%largeFileEnduranceChunkBytes != 0 || opts.largeFileWriteBytes > opts.targetBytes) {
		return fmt.Errorf("--large-file-write-bytes must be a positive multiple of %d and no larger than --target-logical-bytes", largeFileEnduranceChunkBytes)
	}
	if opts.readPercent < 0 || opts.writePercent < 0 || opts.replacePercent < 0 || opts.readPercent+opts.writePercent+opts.replacePercent != 100 {
		return errors.New("read, write and replace percentages must be non-negative and sum to 100")
	}

	config, err := management.LoadConfig(opts.configPath)
	if err != nil {
		return fmt.Errorf("load Worker configuration: %w", err)
	}
	if len(config.Disks) < 4 {
		return fmt.Errorf("configuration has %d disks; at least 4 are required", len(config.Disks))
	}
	if err := management.ValidateDriveMappings(config.Disks); err != nil {
		return fmt.Errorf("validate configured physical drives: %w", err)
	}
	config.Mountpoint, err = filepath.Abs(config.Mountpoint)
	if err != nil {
		return fmt.Errorf("resolve configured FUSE mountpoint: %w", err)
	}
	for index := range config.Disks {
		config.Disks[index].Root, err = filepath.Abs(config.Disks[index].Root)
		if err != nil {
			return fmt.Errorf("resolve disk %d storage root: %w", index+1, err)
		}
		config.Disks[index].Mountpoint, err = filepath.Abs(config.Disks[index].Mountpoint)
		if err != nil {
			return fmt.Errorf("resolve disk %d physical mountpoint: %w", index+1, err)
		}
	}
	if mounted, err := isFUSEMountpoint(config.Mountpoint); err != nil {
		return fmt.Errorf("inspect configured FUSE mountpoint: %w", err)
	} else if mounted {
		return fmt.Errorf("configured Worker is already mounted at %s; unmount it before running an isolated endurance test", config.Mountpoint)
	}
	if err := validatePhysicalMountpoints(config.Disks); err != nil {
		return err
	}
	if err := validateOutputPath(opts.outputDir, config); err != nil {
		return err
	}
	cgroupLimit := readCgroupMemoryLimit()
	effectiveRSSLimit := clampEnduranceRSSLimit(opts.maxWorkerRSSBytes, cgroupLimit)
	selected, err := selectBenchmarkDisks(config.Disks)
	if err != nil {
		return err
	}
	if opts.maxPhysicalBytes == 0 {
		opts.maxPhysicalBytes = defaultEndurancePhysicalLimitBytes(len(selected))
		if opts.maxPhysicalBytes <= 0 {
			return errors.New("cannot determine a safe default physical-file limit for the configured drive count")
		}
	}
	// Endurance verifies physical reclamation with every Cleanup policy enabled.
	// This is an explicit test condition; normal benchmark and Worker settings
	// continue to honor the user's configured per-drive permissions.
	for index := range selected {
		selected[index].CleanupDeleteDeprecatedVersionsAllowed = true
		selected[index].CleanupPreserveAbnormalDataAllowed = true
		selected[index].CleanupDeleteLogicalObjectsAllowed = true
	}
	capacityBytes := opts.targetBytes
	if opts.largeFileWorkload {
		capacityBytes = opts.largeFileWriteBytes
	}
	perDiskRequired := capacityBytes/3 + (256 << 20)
	if err := validateBenchmarkCapacity(selected, perDiskRequired); err != nil {
		return fmt.Errorf("logical working set does not fit configured drives: %w", err)
	}
	if err := os.MkdirAll(opts.outputDir, 0755); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}
	for _, name := range []string{"endurance-manifest.json", "endurance-metrics.jsonl", "operations.jsonl", "endurance-summary.json", "endurance-dashboard.html", "worker.log"} {
		if _, err := os.Stat(filepath.Join(opts.outputDir, name)); err == nil {
			return fmt.Errorf("output file %s already exists; choose a new --output directory", name)
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("inspect output file %s: %w", name, err)
		}
	}

	fileCount64 := 1 + (opts.targetBytes-1)/opts.fileSize
	if fileCount64 > int64(^uint(0)>>1) {
		return errors.New("target cache size requires too many files")
	}
	fileCount := int(fileCount64)
	if opts.filesystemWorkload || opts.largeFileWorkload || opts.cacheSafetyWorkload {
		fileCount = 0
	}
	if err := writeEnduranceManifest(opts, opts.outputDir, selected, fileCount); err != nil {
		return fmt.Errorf("write endurance manifest: %w", err)
	}
	fmt.Printf("Endurance workload: logical_bytes=%d (%.2f GiB), cache_limit=%d (%.2f GiB), physical_file_limit=%d (%.2f GB aggregate), file_size=%d, files=%d, duration=%s, rate=%d ops/s, cache_cleanup=%t, rss_guard=%.2f GiB, seed=%d\n",
		opts.targetBytes, float64(opts.targetBytes)/(1<<30), opts.cacheLimitBytes, float64(opts.cacheLimitBytes)/(1<<30), opts.maxPhysicalBytes, float64(opts.maxPhysicalBytes)/1e9, opts.fileSize, fileCount, opts.duration, opts.opsPerSecond, !opts.disableCacheCleanup, float64(effectiveRSSLimit)/(1<<30), opts.seed)
	for index, disk := range selected {
		fmt.Printf("Endurance drive %d: WWN=%s mountpoint=%s\n", index+1, disk.WWN, disk.Mountpoint)
	}

	workspace, err := os.MkdirTemp("", "flexraid-endurance-")
	if err != nil {
		return fmt.Errorf("create endurance workspace: %w", err)
	}
	var storageRoots, workDirs []string
	var worker *workerProcess
	// Keep the Worker log in the artifact directory while the workload is running,
	// so a benchmark-process failure does not discard the only copy of the log.
	workerLogPath := filepath.Join(opts.outputDir, "worker.log")
	defer func() {
		if cleanupErr := removeWorkDirs(workDirs); cleanupErr != nil {
			runErr = errors.Join(runErr, cleanupErr)
		}
		mountStillActive := false
		if worker != nil {
			if stopErr := worker.stop(); stopErr != nil {
				runErr = errors.Join(runErr, stopErr)
			}
			mounted, mountErr := isFUSEMountpoint(worker.mountpoint)
			if mountErr != nil || mounted {
				mountStillActive = true
				runErr = errors.Join(runErr, fmt.Errorf("temporary Worker mount may still be active; preserving storage roots %v and workspace %s (mount check error: %v)", storageRoots, workspace, mountErr))
			}
		}
		if !mountStillActive {
			if cleanupErr := removeWorkDirs(storageRoots); cleanupErr != nil {
				runErr = errors.Join(runErr, cleanupErr)
			}
			if cleanupErr := os.RemoveAll(workspace); cleanupErr != nil {
				runErr = errors.Join(runErr, fmt.Errorf("remove endurance workspace %s: %w", workspace, cleanupErr))
			}
		}
	}()

	storageRoots, err = createTemporaryStorageRoots(selected)
	if err != nil {
		return err
	}
	workerMountpoint := filepath.Join(workspace, "mount")
	socketPath := filepath.Join(workspace, "worker.sock")
	workerConfigPath := filepath.Join(workspace, "worker.yaml")
	if err := os.Mkdir(workerMountpoint, 0700); err != nil {
		return fmt.Errorf("create temporary Worker mountpoint: %w", err)
	}
	workerConfig, err := renderWorkerConfig(selected, storageRoots, workerMountpoint, socketPath, opts.disableBackgroundCleanup)
	if err != nil {
		return err
	}
	workerConfig = configureEnduranceWorkerCacheSafety(workerConfig, opts.cacheSafetyWorkload, opts.cacheLimitBytes)
	if err := os.WriteFile(workerConfigPath, []byte(workerConfig), 0600); err != nil {
		return fmt.Errorf("write temporary Worker configuration: %w", err)
	}
	worker, err = startWorker(workerMountpoint, workerConfigPath, workerLogPath, true)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(opts.outputDir, "worker.pid"), []byte(strconv.Itoa(worker.command.Process.Pid)+"\n"), 0644); err != nil {
		return fmt.Errorf("write Worker PID: %w", err)
	}
	defer os.Remove(filepath.Join(opts.outputDir, "worker.pid"))
	if err := worker.waitReady(workerStartupTimeout); err != nil {
		return err
	}
	config.Mountpoint = workerMountpoint
	workDirs, err = createWorkDirs(config)
	if err != nil {
		return err
	}

	recorder, err := newEnduranceRecorder(filepath.Join(opts.outputDir, "operations.jsonl"))
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := recorder.Close(); closeErr != nil {
			runErr = errors.Join(runErr, closeErr)
		}
	}()
	counters := &enduranceCounters{}
	counters.memoryGuardLimit.Store(effectiveRSSLimit)
	started := time.Now()
	phase := atomic.Value{}
	phase.Store("working-set-create")
	currentOperation := atomic.Value{}
	currentOperation.Store("initializing working set")
	stopSampler := startEnduranceSampler(socketPath, worker.command.Process.Pid, opts.outputDir, opts.sampleInterval, started, &phase, counters)
	defer stopSampler()
	stopDebugMonitor := startEnduranceDebugMonitor(opts.debug, worker.command.Process.Pid, started, &phase, &currentOperation, counters, 10*time.Second)
	defer stopDebugMonitor()
	debugEnduranceLog(opts.debug, "worker ready pid=%d mount=%s cgroup_memory_limit_bytes=%d rss_guard_bytes=%d", worker.command.Process.Pid, workerMountpoint, cgroupLimit, effectiveRSSLimit)
	rng := rand.New(rand.NewSource(opts.seed))
	files := make([]enduranceFile, 0, fileCount)
	var nextID uint64
	lastPhysicalCheck := time.Time{}
	for index := 0; index < fileCount && !opts.filesystemWorkload && !opts.largeFileWorkload && !opts.cacheSafetyWorkload; index++ {
		fileStarted := time.Now()
		currentOperation.Store(fmt.Sprintf("create working-set file %d/%d", index+1, fileCount))
		debugEnduranceLog(opts.debug, "operation start phase=working-set-create operation=create file=%d/%d", index+1, fileCount)
		size := opts.fileSize
		if remaining := opts.targetBytes - int64(index)*opts.fileSize; remaining < size {
			size = remaining
		}
		file, err := createEnduranceFile(workDirs[0], nextID, size, recorder, counters, "working-set-create")
		if err != nil {
			return fmt.Errorf("working-set file %d/%d: %w", index+1, fileCount, err)
		}
		nextID++
		files = append(files, file)
		debugEnduranceLog(opts.debug, "operation complete phase=working-set-create operation=create file=%d/%d elapsed=%s", index+1, fileCount, time.Since(fileStarted).Round(time.Millisecond))
		if lastPhysicalCheck.IsZero() || index == fileCount-1 || time.Since(lastPhysicalCheck) >= opts.sampleInterval {
			physicalLimitHit, physicalBytes, measureErr := updatePhysicalStorageUsage(storageRoots, opts.maxPhysicalBytes, counters)
			if measureErr != nil {
				return fmt.Errorf("measure physical storage during working-set creation: %w", measureErr)
			}
			lastPhysicalCheck = time.Now()
			if physicalLimitHit {
				counters.physicalLimitHit.Store(true)
				phase.Store("physical-storage-limit-stop")
				fmt.Printf("Stopping working-set creation at physical file usage %.2f GB (limit %.2f GB); randomized workload will be skipped\n",
					float64(physicalBytes)/1e9, float64(opts.maxPhysicalBytes)/1e9)
				break
			}
		}
	}
	if !counters.physicalLimitHit.Load() {
		phase.Store("working-set-ready")
	}
	if _, err := appendEnduranceSample(socketPath, worker.command.Process.Pid, opts.outputDir, started, phase.Load().(string), counters); err != nil {
		return fmt.Errorf("record initial working set: %w", err)
	}
	if err := invokeTraceRPC(socketPath, "StartTrace"); err != nil {
		return fmt.Errorf("enable Worker trace: %w", err)
	}
	traceActive := true
	defer func() {
		if !traceActive {
			return
		}
		traceActive = false
		if traceErr := saveWorkerTrace(socketPath, opts.outputDir); traceErr != nil {
			runErr = errors.Join(runErr, fmt.Errorf("save Worker trace after endurance benchmark: %w", traceErr))
		}
	}()
	if !opts.filesystemWorkload && !opts.largeFileWorkload && !opts.cacheSafetyWorkload {
		fmt.Printf("Logical working set prepared: files=%d logical_bytes=%d (%.2f GiB) target_bytes=%d; no bulk cache warm-up was performed\n", len(files), counters.bytes.Load(), float64(counters.bytes.Load())/(1<<30), opts.targetBytes)
	} else if opts.cacheSafetyWorkload {
		fmt.Println("Cache safety endurance: FUSE cache fill, CacheLimited plateau, eviction and hysteresis recovery")
	} else if opts.filesystemWorkload {
		fmt.Println("Filesystem endurance: repeated namespace lifecycle cycles; no sparse working set")
	} else {
		fmt.Printf("Large-file endurance: logical_size=%d bytes, dense_write_target=%d bytes, single sparse image\n", opts.targetBytes, opts.largeFileWriteBytes)
	}

	if opts.cacheSafetyWorkload && !counters.physicalLimitHit.Load() {
		phase.Store("cache-safety-fill")
		currentOperation.Store("fill runtime cache through FUSE until CacheLimited")
		if err := runCacheSafetyEnduranceWorkload(workerMountpoint, socketPath, worker.command.Process.Pid, opts.outputDir, opts.cacheLimitBytes, opts.sampleInterval, started, recorder, counters); err != nil {
			return fmt.Errorf("cache safety endurance workload: %w", err)
		}
		phase.Store("cache-safety-complete")
	} else if opts.filesystemWorkload && !counters.physicalLimitHit.Load() {
		phase.Store("filesystem-endurance")
		currentOperation.Store("repeated filesystem lifecycle cycle")
		if err := runFilesystemEnduranceWorkload(workDirs[0], opts.duration, opts.seed, recorder, counters, func() (bool, error) {
			reached, _, err := updatePhysicalStorageUsage(storageRoots, opts.maxPhysicalBytes, counters)
			return reached, err
		}, func() error {
			if !opts.disableCacheCleanup {
				return evictEnduranceCacheIfNeeded(socketPath, worker.command.Process.Pid, opts.outputDir, "filesystem-endurance", opts.cacheLimitBytes, started, counters, recorder)
			}
			return nil
		}, func() error {
			memory, err := readProcessMemory(worker.command.Process.Pid)
			if err != nil {
				return err
			}
			if memory["VmHWM"]*1024 >= uint64(effectiveRSSLimit) {
				counters.memoryGuardHit.Store(true)
				return errors.New("Worker RSS safety guard reached")
			}
			return nil
		}); err != nil {
			if strings.Contains(err.Error(), "physical storage limit reached") {
				counters.physicalLimitHit.Store(true)
				phase.Store("physical-storage-limit-stop")
			} else if strings.Contains(err.Error(), "Worker RSS safety guard reached") {
				phase.Store("memory-guard-stop")
			} else {
				return fmt.Errorf("filesystem endurance workload: %w", err)
			}
		}
	} else if opts.largeFileWorkload && !counters.physicalLimitHit.Load() {
		phase.Store("large-file-endurance")
		if opts.skipLargeFileVerification {
			currentOperation.Store("single large image write/update/read until duration deadline; sampled checks disabled")
		} else {
			currentOperation.Store("single large image write/update/read until duration deadline")
		}
		if err := runLargeFileEnduranceWorkload(workDirs[0], opts.targetBytes, opts.largeFileWriteBytes, opts.duration, opts.seed, recorder, counters, func() error {
			if !opts.disableCacheCleanup {
				return evictEnduranceCacheIfNeeded(socketPath, worker.command.Process.Pid, opts.outputDir, "large-file-endurance", opts.cacheLimitBytes, started, counters, recorder)
			}
			return nil
		}, func() (bool, error) {
			reached, _, err := updatePhysicalStorageUsage(storageRoots, opts.maxPhysicalBytes, counters)
			return reached, err
		}, func() error {
			memory, err := readProcessMemory(worker.command.Process.Pid)
			if err != nil {
				return err
			}
			if memory["VmHWM"]*1024 >= uint64(effectiveRSSLimit) {
				counters.memoryGuardHit.Store(true)
				return errors.New("Worker RSS safety guard reached")
			}
			return nil
		}, opts.skipLargeFileVerification); err != nil {
			if errors.Is(err, errLargeFileDurationReached) {
				phase.Store("duration-deadline-stop")
				currentOperation.Store("large-file workload stopped at duration deadline")
			} else if strings.Contains(err.Error(), "physical storage limit reached") {
				counters.physicalLimitHit.Store(true)
				phase.Store("physical-storage-limit-stop")
			} else if strings.Contains(err.Error(), "Worker RSS safety guard reached") {
				phase.Store("memory-guard-stop")
			} else {
				return fmt.Errorf("large-file endurance workload: %w", err)
			}
		}
	} else if !opts.filesystemWorkload && !opts.largeFileWorkload && !counters.physicalLimitHit.Load() {
		phase.Store("randomized-workload")
		currentOperation.Store("waiting for randomized workload tick")
		debugEnduranceLog(opts.debug, "phase start name=randomized-workload duration=%s target_rate_ops_per_second=%d", opts.duration, opts.opsPerSecond)
		deadline := time.Now().Add(opts.duration)
		lastCacheCheck := time.Time{}
		lastPhysicalCheck := time.Time{}
		var ticker *time.Ticker
		var tick <-chan time.Time
		if opts.opsPerSecond > 0 {
			ticker = time.NewTicker(time.Second / time.Duration(opts.opsPerSecond))
			tick = ticker.C
			defer ticker.Stop()
		}
		for time.Now().Before(deadline) {
			if tick != nil {
				select {
				case <-tick:
				case <-time.After(time.Until(deadline)):
					continue
				}
			}
			if len(files) == 0 {
				return errors.New("randomized workload has no active files")
			}
			index := rng.Intn(len(files))
			choice := rng.Intn(100)
			var opErr error
			operationFileID := files[index].id
			operationName := "delete+recreate"
			if choice < opts.readPercent {
				operationName = "read"
			} else if choice < opts.readPercent+opts.writePercent {
				operationName = "overwrite+sync"
			}
			currentOperation.Store(fmt.Sprintf("%s file=%d", operationName, files[index].id))
			operationStarted := time.Now()
			debugEnduranceLog(opts.debug, "operation start phase=randomized-workload operation=%s file=%d sequence=%d", operationName, files[index].id, counters.read.Load()+counters.written.Load()+counters.deleted.Load())
			switch {
			case choice < opts.readPercent:
				opErr = readRandomEnduranceRange(files[index], rng, recorder, counters)
			case choice < opts.readPercent+opts.writePercent:
				opErr = writeRandomEnduranceRange(files[index], rng, recorder, counters)
			default:
				old := files[index]
				if err := deleteEnduranceFile(old, recorder, counters, "randomized-workload"); err != nil {
					return err
				}
				newFile, err := createEnduranceFile(workDirs[0], nextID, old.size, recorder, counters, "randomized-workload")
				if err != nil {
					return fmt.Errorf("replace deleted file %d: %w", old.id, err)
				}
				nextID++
				files[index] = newFile
			}
			if opErr != nil {
				debugEnduranceLog(opts.debug, "operation failed phase=randomized-workload operation=%s file=%d elapsed=%s error=%v", operationName, operationFileID, time.Since(operationStarted).Round(time.Millisecond), opErr)
				counters.failed.Add(1)
				failedAt := time.Now()
				if recordErr := recorder.Record(enduranceOperation{UnixTimeNS: failedAt.UnixNano(), StartedNS: failedAt.UnixNano(), EndedNS: failedAt.UnixNano(), Phase: "randomized-workload", Operation: "failed", Status: "failed", Error: opErr.Error()}); recordErr != nil {
					opErr = errors.Join(opErr, recordErr)
				}
				return fmt.Errorf("randomized operation: %w", opErr)
			}
			debugEnduranceLog(opts.debug, "operation complete phase=randomized-workload operation=%s file=%d elapsed=%s reads=%d writes=%d deletes=%d", operationName, operationFileID, time.Since(operationStarted).Round(time.Millisecond), counters.read.Load(), counters.written.Load(), counters.deleted.Load())
			if !opts.disableCacheCleanup && (lastCacheCheck.IsZero() || time.Since(lastCacheCheck) >= opts.sampleInterval) {
				lastCacheCheck = time.Now()
				currentOperation.Store("cache threshold check / possible eviction")
				debugEnduranceLog(opts.debug, "operation start phase=randomized-workload operation=cache-threshold-check")
				if err := evictEnduranceCacheIfNeeded(socketPath, worker.command.Process.Pid, opts.outputDir, "randomized-workload", opts.cacheLimitBytes, started, counters, recorder); err != nil {
					debugEnduranceLog(opts.debug, "operation failed phase=randomized-workload operation=cache-threshold-check error=%v", err)
					return fmt.Errorf("cache cleanup threshold check: %w", err)
				}
				debugEnduranceLog(opts.debug, "operation complete phase=randomized-workload operation=cache-threshold-check evictions=%d evicted_bytes=%d", counters.evictions.Load(), counters.evictedBytes.Load())
			}
			currentOperation.Store("waiting for next randomized workload tick")
			if lastPhysicalCheck.IsZero() || time.Since(lastPhysicalCheck) >= opts.sampleInterval {
				physicalLimitHit, physicalBytes, err := updatePhysicalStorageUsage(storageRoots, opts.maxPhysicalBytes, counters)
				if err != nil {
					return fmt.Errorf("measure physical storage usage: %w", err)
				}
				lastPhysicalCheck = time.Now()
				if physicalLimitHit {
					counters.physicalLimitHit.Store(true)
					phase.Store("physical-storage-limit-stop")
					fmt.Printf("Stopping randomized workload at physical file usage %.2f GB (limit %.2f GB)\n", float64(physicalBytes)/1e9, float64(opts.maxPhysicalBytes)/1e9)
					if _, err := appendEnduranceSample(socketPath, worker.command.Process.Pid, opts.outputDir, started, "physical-storage-limit-stop", counters); err != nil {
						counters.sampleErrors.Add(1)
						fmt.Fprintf(os.Stderr, "record physical-storage-limit stop sample: %v\n", err)
					}
					break
				}
			}
			memory, err := readProcessMemory(worker.command.Process.Pid)
			if err != nil {
				return fmt.Errorf("check Worker RSS safety limit: %w", err)
			}
			if memory["VmHWM"]*1024 >= uint64(effectiveRSSLimit) {
				counters.memoryGuardHit.Store(true)
				phase.Store("memory-guard-stop")
				fmt.Printf("Stopping randomized workload at Worker RSS high-water %.2f GiB (guard %.2f GiB)\n", float64(memory["VmHWM"]*1024)/(1<<30), float64(effectiveRSSLimit)/(1<<30))
				if _, err := appendEnduranceSample(socketPath, worker.command.Process.Pid, opts.outputDir, started, "memory-guard-stop", counters); err != nil {
					counters.sampleErrors.Add(1)
					fmt.Fprintf(os.Stderr, "record memory-guard stop sample: %v\n", err)
				}
				break
			}
		}
	}

	phase.Store("delete-all")
	debugEnduranceLog(opts.debug, "phase start name=delete-all files=%d", len(files))
	for index, file := range files {
		currentOperation.Store(fmt.Sprintf("delete file=%d (%d/%d)", file.id, index+1, len(files)))
		debugEnduranceLog(opts.debug, "operation start phase=delete-all operation=delete file=%d sequence=%d/%d", file.id, index+1, len(files))
		if err := deleteEnduranceFile(file, recorder, counters, "delete-all"); err != nil {
			debugEnduranceLog(opts.debug, "operation failed phase=delete-all operation=delete file=%d error=%v", file.id, err)
			return err
		}
		debugEnduranceLog(opts.debug, "operation complete phase=delete-all operation=delete file=%d", file.id)
	}
	files = nil
	if _, err := appendEnduranceSample(socketPath, worker.command.Process.Pid, opts.outputDir, started, "delete-all-complete", counters); err != nil {
		return fmt.Errorf("record completed deletion: %w", err)
	}

	phase.Store("shutdown")
	currentOperation.Store("stop Worker after randomized workload")
	if _, err := appendEnduranceSample(socketPath, worker.command.Process.Pid, opts.outputDir, started, "delete-all-complete", counters); err != nil {
		return fmt.Errorf("record completed deletion: %w", err)
	}

	// Unmounting the Worker invokes Management.Stop, closing admission and
	// draining accepted safe units. Cleanup completeness is asserted separately
	// by the focused Management integration test.
	stopSampler()
	stopDebugMonitor()
	if traceActive {
		traceActive = false
		if err := saveWorkerTrace(socketPath, opts.outputDir); err != nil {
			return fmt.Errorf("save Worker trace before endurance shutdown: %w", err)
		}
	}
	if err := worker.stop(); err != nil {
		return fmt.Errorf("stop Worker and drain background cleanup: %w", err)
	}
	mounted, mountErr := isFUSEMountpoint(worker.mountpoint)
	if mountErr != nil || mounted {
		return fmt.Errorf("Worker mount remains active after shutdown (mounted=%t): %w", mounted, mountErr)
	}
	worker = nil

	// Cleanup completeness is verified by the dedicated fast integration test.
	// Endurance measures resource growth and long-running progress, not whether
	// every physical historical chunk has been reclaimed after shutdown.
	debugEnduranceLog(opts.debug, "phase complete name=shutdown elapsed=%s", time.Since(started).Round(time.Second))

	if err := writeEnduranceSummary(opts, opts.outputDir, started, counters); err != nil {
		return err
	}
	if err := writeEnduranceDashboard(opts.outputDir); err != nil {
		return err
	}
	if failures := counters.sampleErrors.Load(); failures > 0 {
		return fmt.Errorf("endurance benchmark completed with %d failed metric samples; inspect stderr and endurance-metrics.jsonl", failures)
	}
	if err := validateEnduranceFinalState(
		counters.physicalLimitHit.Load(), counters.active.Load(), counters.bytes.Load(), workerLogPath,
	); err != nil {
		return err
	}
	fmt.Printf("Endurance complete: created=%d read=%d written=%d deleted=%d failed=%d\nResults: %s\n",
		counters.created.Load(), counters.read.Load(), counters.written.Load(), counters.deleted.Load(), counters.failed.Load(), opts.outputDir)
	return nil
}

func runCacheSafetyEnduranceWorkload(mountpoint, socketPath string, workerPID int, outputDir string, limit int64, sampleInterval time.Duration, started time.Time, recorder *enduranceRecorder, counters *enduranceCounters) error {
	const writeUnit = int64(4 << 20)
	filePath := filepath.Join(mountpoint, "cache-safety-fill.bin")
	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("create FUSE cache-fill file: %w", err)
	}
	defer file.Close()
	if err := file.Truncate(limit * 4); err != nil {
		return fmt.Errorf("size FUSE cache-fill file: %w", err)
	}
	payload := make([]byte, writeUnit)
	for index := range payload {
		payload[index] = byte(index*31 + 17)
	}
	var offset int64
	maxFillWrites := cacheSafetyMaxFillWrites(limit, writeUnit)
fillLoop:
	for writeCount := int64(0); writeCount < maxFillWrites; writeCount++ {
		phase, err := getEnduranceLifecyclePhase(socketPath)
		if err != nil {
			return fmt.Errorf("observe lifecycle while filling cache: %w", err)
		}
		cacheBytes, err := getEnduranceCacheBytes(socketPath)
		if err != nil {
			return fmt.Errorf("observe cache while filling: %w", err)
		}
		if phase == "CacheLimited" {
			if err := recorder.Record(enduranceOperation{UnixTimeNS: time.Now().UnixNano(), Phase: "cache-safety-fill", Operation: "cache-limited-reached", Bytes: cacheBytes, CacheBytesBefore: cacheBytes, Status: "observed"}); err != nil {
				return err
			}
			break
		}
		if phase != "Ready" {
			return fmt.Errorf("unexpected lifecycle phase during cache fill: %s", phase)
		}
		if cacheBytes >= limit {
			thresholdBytes := cacheBytes
			if err := recorder.Record(enduranceOperation{UnixTimeNS: time.Now().UnixNano(), Phase: "cache-safety-fill", Operation: "cache-limit-reached", Bytes: thresholdBytes, CacheBytesBefore: thresholdBytes, Status: "observed"}); err != nil {
				return err
			}
			for observation := 0; observation < 100; observation++ {
				phase, err = getEnduranceLifecyclePhase(socketPath)
				if err != nil {
					return fmt.Errorf("wait for CacheLimited transition: %w", err)
				}
				currentBytes, metricErr := getEnduranceCacheBytes(socketPath)
				if metricErr != nil {
					return fmt.Errorf("observe cache while waiting for CacheLimited: %w", metricErr)
				}
				if currentBytes > thresholdBytes {
					return fmt.Errorf("cache grew after reaching its configured limit but before CacheLimited: threshold_sample=%d current=%d", thresholdBytes, currentBytes)
				}
				if phase == "CacheLimited" {
					if err := recorder.Record(enduranceOperation{UnixTimeNS: time.Now().UnixNano(), Phase: "cache-safety-fill", Operation: "cache-limited-reached", Bytes: currentBytes, CacheBytesBefore: thresholdBytes, CacheBytesAfter: currentBytes, Status: "observed"}); err != nil {
						return err
					}
					break fillLoop
				}
				if phase != "Ready" {
					return fmt.Errorf("unexpected lifecycle phase while waiting for CacheLimited: %s", phase)
				}
				time.Sleep(sampleInterval)
			}
			return fmt.Errorf("cache reached %d bytes but Lifecycle did not enter CacheLimited within 100 observations", thresholdBytes)
		}
		writeStarted := time.Now()
		n, writeErr := file.WriteAt(payload, offset)
		if writeErr == nil && n != len(payload) {
			writeErr = io.ErrShortWrite
		}
		if writeErr == nil {
			writeErr = file.Sync()
		}
		if writeErr != nil {
			currentPhase, phaseErr := getEnduranceLifecyclePhase(socketPath)
			if phaseErr == nil && currentPhase == "CacheLimited" {
				if syncErr := file.Sync(); syncErr != nil {
					return fmt.Errorf("sync partial FUSE cache-fill write after CacheLimited: %w", syncErr)
				}
				break fillLoop
			}
			return fmt.Errorf("FUSE cache-fill write at %d: %w (lifecycle=%s, phase observation error=%v)", offset, writeErr, currentPhase, phaseErr)
		}
		afterBytes, err := getEnduranceCacheBytes(socketPath)
		if err != nil {
			return fmt.Errorf("observe cache after FUSE write: %w", err)
		}
		if err := recorder.Record(enduranceOperation{UnixTimeNS: time.Now().UnixNano(), StartedNS: writeStarted.UnixNano(), EndedNS: time.Now().UnixNano(), Phase: "cache-safety-fill", Operation: "fuse-write+sync", Bytes: int64(n), Offset: offset, DurationNS: time.Since(writeStarted).Nanoseconds(), Status: "completed", CacheBytesBefore: cacheBytes, CacheBytesAfter: afterBytes}); err != nil {
			return err
		}
		counters.written.Add(1)
		offset += writeUnit
		if offset >= limit*4 {
			offset = 0
		}
		if _, err := appendEnduranceSample(socketPath, workerPID, outputDir, started, "cache-safety-fill", counters); err != nil {
			return fmt.Errorf("sample cache fill: %w", err)
		}
	}
	phase, err := getEnduranceLifecyclePhase(socketPath)
	if err != nil {
		return err
	}
	if phase != "CacheLimited" {
		return fmt.Errorf("cache did not reach CacheLimited after %d FUSE writes (phase=%s)", maxFillWrites, phase)
	}
	limitedBytes, err := getEnduranceCacheBytes(socketPath)
	if err != nil {
		return err
	}
	if limitedBytes < limit {
		return fmt.Errorf("CacheLimited observed below configured limit: cache=%d limit=%d", limitedBytes, limit)
	}
	if err := recorder.Record(enduranceOperation{UnixTimeNS: time.Now().UnixNano(), Phase: "cache-safety-limited", Operation: "cache-limited-baseline", Bytes: limitedBytes, CacheBytesBefore: limitedBytes, Status: "observed"}); err != nil {
		return err
	}
	if _, err := appendEnduranceSample(socketPath, workerPID, outputDir, started, "cache-safety-limited", counters); err != nil {
		return fmt.Errorf("sample CacheLimited baseline: %w", err)
	}
	// Cache cleanup is intentionally withheld until CacheLimited has been observed.
	if err := evictEnduranceCacheIfNeeded(socketPath, workerPID, outputDir, "cache-safety-recovery", limit-maxInt64(limit/4, 1), started, counters, recorder); err != nil {
		return fmt.Errorf("evict clean cache after CacheLimited: %w", err)
	}
	previousBytes := limitedBytes
	for observation := 0; observation < 100; observation++ {
		if _, err := appendEnduranceSample(socketPath, workerPID, outputDir, started, "cache-safety-recovery", counters); err != nil {
			return fmt.Errorf("sample CacheLimited recovery: %w", err)
		}
		currentBytes, err := getEnduranceCacheBytes(socketPath)
		if err != nil {
			return err
		}
		currentPhase, err := getEnduranceLifecyclePhase(socketPath)
		if err != nil {
			return err
		}
		if currentBytes > limitedBytes {
			return fmt.Errorf("cache grew after CacheLimited: baseline=%d current=%d", limitedBytes, currentBytes)
		}
		if currentBytes > previousBytes {
			return fmt.Errorf("cache increased during CacheLimited recovery: previous=%d current=%d", previousBytes, currentBytes)
		}
		previousBytes = currentBytes
		if currentPhase == "Ready" {
			if currentBytes > limit-maxInt64(limit/4, 1) {
				return fmt.Errorf("Lifecycle returned Ready before cache hysteresis was recovered: cache=%d recovery_threshold=%d", currentBytes, limit-maxInt64(limit/4, 1))
			}
			if err := recorder.Record(enduranceOperation{UnixTimeNS: time.Now().UnixNano(), Phase: "cache-safety-recovery", Operation: "ready-recovered", Bytes: currentBytes, CacheBytesBefore: limitedBytes, CacheBytesAfter: currentBytes, Status: "completed"}); err != nil {
				return err
			}
			break
		}
		if currentPhase != "CacheLimited" {
			return fmt.Errorf("unexpected lifecycle phase during recovery: %s", currentPhase)
		}
		time.Sleep(sampleInterval)
	}
	finalPhase, err := getEnduranceLifecyclePhase(socketPath)
	if err != nil {
		return err
	}
	finalBytes, err := getEnduranceCacheBytes(socketPath)
	if err != nil {
		return err
	}
	if finalPhase != "Ready" || finalBytes > limit-maxInt64(limit/4, 1) {
		return fmt.Errorf("CacheLimited did not recover within 100 observations: phase=%s cache=%d recovery_threshold=%d", finalPhase, finalBytes, limit-maxInt64(limit/4, 1))
	}
	// Confirm normal FUSE I/O resumes after the automatic transition.
	recoveryOffset := limit * 2
	if _, err := file.WriteAt(payload, recoveryOffset); err != nil {
		return fmt.Errorf("FUSE write after Ready recovery: %w", err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("FUSE sync after Ready recovery: %w", err)
	}
	if _, err := file.ReadAt(make([]byte, 4096), recoveryOffset); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("FUSE read after Ready recovery: %w", err)
	}
	if err := recorder.Record(enduranceOperation{UnixTimeNS: time.Now().UnixNano(), Phase: "cache-safety-recovery", Operation: "post-recovery-fuse-io", Status: "completed"}); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close cache-safety FUSE file: %w", err)
	}
	if err := os.Remove(filePath); err != nil {
		return fmt.Errorf("remove cache-safety FUSE file: %w", err)
	}
	return nil
}

func getEnduranceLifecyclePhase(socketPath string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := grpc.NewClient("passthrough:///worker", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}))
	if err != nil {
		return "", err
	}
	response := new(structpb.Struct)
	rpcErr := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetStatus", &emptypb.Empty{}, response)
	closeErr := connection.Close()
	if err := errors.Join(rpcErr, closeErr); err != nil {
		return "", err
	}
	return enduranceLifecyclePhase(response.AsMap()["Lifecycle"])
}

func enduranceLifecyclePhase(value any) (string, error) {
	phaseValue, ok := value.(float64)
	if !ok {
		return "", fmt.Errorf("GetStatus Lifecycle has unexpected value %T", value)
	}
	switch management.LifecyclePhase(int(phaseValue)) {
	case management.LifecycleReady:
		return "Ready", nil
	case management.LifecycleCacheLimited:
		return "CacheLimited", nil
	default:
		return fmt.Sprintf("LifecyclePhase(%d)", int(phaseValue)), nil
	}
}

func getEnduranceCacheBytes(socketPath string) (int64, error) {
	metrics, err := getEnduranceWorkerMetrics(socketPath)
	if err != nil {
		return 0, err
	}
	return enduranceCachePayloadBytes(metrics), nil
}

func configureEnduranceWorkerCacheSafety(workerConfig string, cacheSafetyWorkload bool, cacheLimitBytes int64) string {
	if cacheSafetyWorkload {
		hysteresis := cacheLimitBytes / 4
		if hysteresis == 0 {
			hysteresis = 1
		}
		return workerConfig + fmt.Sprintf("flexraid_cache_limit_bytes: %d\ncache_hysteresis_bytes: %d\nhost_memory_minimum_bytes: 1\nhost_memory_hysteresis_bytes: 0\n", cacheLimitBytes, hysteresis)
	}
	// Ordinary endurance profiles exercise the benchmark's explicit cache
	// eviction controller. Keep the production CacheLimited transition out of
	// these profiles; its FUSE behavior is covered by cache-safety-workload.
	return workerConfig + fmt.Sprintf("flexraid_cache_limit_bytes: %d\ncache_hysteresis_bytes: 0\nhost_memory_minimum_bytes: 1\nhost_memory_hysteresis_bytes: 0\n", ^uint64(0))
}

func cacheSafetyMaxFillWrites(limit, writeUnit int64) int64 {
	if limit <= 0 || writeUnit <= 0 {
		return 0
	}
	return 4 * ((limit + writeUnit - 1) / writeUnit)
}

func cacheSafetyHysteresisBytes(enabled bool, limit int64) int64 {
	if !enabled {
		return 0
	}
	return maxInt64(limit/4, 1)
}

func boolCount(values ...bool) int {
	count := 0
	for _, value := range values {
		if value {
			count++
		}
	}
	return count
}

func newEnduranceRecorder(path string) (*enduranceRecorder, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	return &enduranceRecorder{file: file, encoder: json.NewEncoder(file)}, nil
}

func (recorder *enduranceRecorder) Record(event enduranceOperation) error {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if err := recorder.encoder.Encode(event); err != nil {
		return fmt.Errorf("write operation event: %w", err)
	}
	return nil
}

func (recorder *enduranceRecorder) Close() error {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	return recorder.file.Close()
}

func createEnduranceFile(directory string, id uint64, size int64, recorder *enduranceRecorder, counters *enduranceCounters, phase string) (enduranceFile, error) {
	path := filepath.Join(directory, fmt.Sprintf("file-%012d", id))
	started := time.Now()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0644)
	if err != nil {
		return enduranceFile{}, err
	}
	if err := file.Truncate(size); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return enduranceFile{}, err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return enduranceFile{}, err
	}
	counters.created.Add(1)
	counters.active.Add(1)
	counters.bytes.Add(size)
	if err := recorder.Record(enduranceOperation{UnixTimeNS: started.UnixNano(), StartedNS: started.UnixNano(), EndedNS: time.Now().UnixNano(), Phase: phase, Operation: "create+sparse-truncate", FileID: id, Bytes: size, DurationNS: time.Since(started).Nanoseconds(), Status: "completed"}); err != nil {
		return enduranceFile{}, err
	}
	return enduranceFile{id: id, path: path, size: size}, nil
}

func readEnduranceFile(file enduranceFile, recorder *enduranceRecorder, counters *enduranceCounters, phase string, offset, length int64) error {
	started := time.Now()
	opened, err := os.Open(file.path)
	if err != nil {
		return err
	}
	buffer := make([]byte, enduranceIOBufferSize)
	remaining := length
	position := offset
	for remaining > 0 {
		chunk := int64(len(buffer))
		if remaining < chunk {
			chunk = remaining
		}
		n, readErr := opened.ReadAt(buffer[:chunk], position)
		if readErr != nil && !(errors.Is(readErr, io.EOF) && int64(n) == chunk) {
			_ = opened.Close()
			return readErr
		}
		if int64(n) != chunk {
			_ = opened.Close()
			return io.ErrUnexpectedEOF
		}
		remaining -= int64(n)
		position += int64(n)
	}
	if err := opened.Close(); err != nil {
		return err
	}
	counters.read.Add(1)
	return recorder.Record(enduranceOperation{UnixTimeNS: started.UnixNano(), StartedNS: started.UnixNano(), EndedNS: time.Now().UnixNano(), Phase: phase, Operation: "read", FileID: file.id, Bytes: length, Offset: offset, DurationNS: time.Since(started).Nanoseconds(), Status: "completed"})
}

func readRandomEnduranceRange(file enduranceFile, rng *rand.Rand, recorder *enduranceRecorder, counters *enduranceCounters) error {
	maxLength := file.size
	if maxLength > enduranceReadMax {
		maxLength = enduranceReadMax
	}
	length := maxLength
	if maxLength > enduranceReadMin {
		length = enduranceReadMin + int64(rng.Int63n(maxLength-enduranceReadMin+1))
	}
	offset := int64(0)
	if file.size > length {
		offset = rng.Int63n(file.size - length + 1)
	}
	return readEnduranceFile(file, recorder, counters, "randomized-workload", offset, length)
}

func writeRandomEnduranceRange(file enduranceFile, rng *rand.Rand, recorder *enduranceRecorder, counters *enduranceCounters) error {
	maxLength := file.size
	if maxLength > enduranceWriteMax {
		maxLength = enduranceWriteMax
	}
	length := maxLength
	if maxLength > enduranceWriteMin {
		length = enduranceWriteMin + int64(rng.Int63n(maxLength-enduranceWriteMin+1))
	}
	offset := int64(0)
	if file.size > length {
		offset = rng.Int63n(file.size - length + 1)
	}
	payload := make([]byte, length)
	if _, err := rng.Read(payload); err != nil {
		return err
	}
	started := time.Now()
	opened, err := os.OpenFile(file.path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	n, writeErr := opened.WriteAt(payload, offset)
	if writeErr == nil && int64(n) != length {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = opened.Sync()
	}
	closeErr := opened.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return err
	}
	counters.written.Add(1)
	return recorder.Record(enduranceOperation{UnixTimeNS: started.UnixNano(), StartedNS: started.UnixNano(), EndedNS: time.Now().UnixNano(), Phase: "randomized-workload", Operation: "overwrite+sync", FileID: file.id, Bytes: length, Offset: offset, DurationNS: time.Since(started).Nanoseconds(), Status: "completed"})
}

func deleteEnduranceFile(file enduranceFile, recorder *enduranceRecorder, counters *enduranceCounters, phase string) error {
	started := time.Now()
	if err := os.Remove(file.path); err != nil {
		return fmt.Errorf("delete file %d: %w", file.id, err)
	}
	counters.deleted.Add(1)
	counters.active.Add(-1)
	counters.bytes.Add(-file.size)
	return recorder.Record(enduranceOperation{UnixTimeNS: started.UnixNano(), StartedNS: started.UnixNano(), EndedNS: time.Now().UnixNano(), Phase: phase, Operation: "delete", FileID: file.id, Bytes: file.size, DurationNS: time.Since(started).Nanoseconds(), Status: "completed"})
}

func startEnduranceSampler(socketPath string, workerPID int, outputDir string, interval time.Duration, started time.Time, phase *atomic.Value, counters *enduranceCounters) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := appendEnduranceSample(socketPath, workerPID, outputDir, started, phase.Load().(string), counters); err != nil {
			counters.sampleErrors.Add(1)
			fmt.Fprintf(os.Stderr, "initial endurance metric sample failed: %v\n", err)
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := appendEnduranceSample(socketPath, workerPID, outputDir, started, phase.Load().(string), counters); err != nil {
					counters.sampleErrors.Add(1)
					fmt.Fprintf(os.Stderr, "endurance metric sample failed: %v\n", err)
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

func appendEnduranceSample(socketPath string, workerPID int, outputDir string, started time.Time, phase string, counters *enduranceCounters) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	connection, err := grpc.NewClient("passthrough:///worker", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}))
	if err != nil {
		return 0, err
	}
	response := new(structpb.Struct)
	err = connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetRuntimeMetrics", &emptypb.Empty{}, response)
	closeErr := connection.Close()
	if err := errors.Join(err, closeErr); err != nil {
		return 0, err
	}
	memory, err := readProcessMemory(workerPID)
	if err != nil {
		return 0, err
	}
	cacheBytes := enduranceCachePayloadBytes(response.AsMap())
	lifecyclePhase, err := getEnduranceLifecyclePhase(socketPath)
	if err != nil {
		return 0, fmt.Errorf("read lifecycle phase for endurance sample: %w", err)
	}
	counters.cachePayloadBytes.Store(cacheBytes)
	atomicMaxInt64(&counters.peakCacheBytes, cacheBytes)
	atomicMaxUint64(&counters.peakRSSKiB, memory["VmHWM"])
	now := time.Now()
	benchmarkMetrics := collectGoRuntimeMetrics()
	benchmarkMetrics["large_file_logical_bytes"] = counters.largeFileLogicalBytes.Load()
	benchmarkMetrics["large_file_extents"] = counters.largeFileExtents.Load()
	benchmarkMetrics["large_file_written_bytes"] = counters.largeFileWrittenBytes.Load()
	benchmarkMetrics["large_file_read_bytes"] = counters.largeFileReadBytes.Load()
	benchmarkMetrics["large_file_updates"] = counters.largeFileUpdates.Load()
	record := enduranceSample{
		UnixTimeNS: now.UnixNano(), ElapsedNS: now.Sub(started).Nanoseconds(), Phase: phase, LifecyclePhase: lifecyclePhase,
		ActiveFiles: counters.active.Load(), LiveLogicalBytes: counters.bytes.Load(),
		CachePayloadBytes: cacheBytes, PhysicalFileBytes: counters.physicalBytes.Load(),
		PhysicalAllocatedBytes: counters.allocatedBytes.Load(),
		Operations: map[string]uint64{
			"created": counters.created.Load(), "read": counters.read.Load(), "written": counters.written.Load(),
			"large_file_written_bytes": uint64(maxInt64(counters.largeFileWrittenBytes.Load(), 0)),
			"large_file_read_bytes":    uint64(maxInt64(counters.largeFileReadBytes.Load(), 0)),
			"large_file_updates":       counters.largeFileUpdates.Load(),
			"deleted":                  counters.deleted.Load(), "failed": counters.failed.Load(),
			"cache_evictions": counters.evictions.Load(), "evicted_cache_bytes": uint64(maxInt64(counters.evictedBytes.Load(), 0)),
		},
		WorkerMetrics: response.AsMap(), BenchmarkMetrics: benchmarkMetrics,
		ProcessMemory: map[string]any{
			"worker": map[string]any{"status_kib": memory},
			"host":   enduranceHostMemorySnapshot(),
		},
	}
	enduranceMetricsFileMu.Lock()
	defer enduranceMetricsFileMu.Unlock()
	file, err := os.OpenFile(filepath.Join(outputDir, "endurance-metrics.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return 0, err
	}
	encodeErr := json.NewEncoder(file).Encode(record)
	closeErr = file.Close()
	if err := errors.Join(encodeErr, closeErr); err != nil {
		return 0, err
	}
	return cacheBytes, nil
}

func evictEnduranceCacheIfNeeded(socketPath string, workerPID int, outputDir, phase string, limit int64, started time.Time, counters *enduranceCounters, recorder *enduranceRecorder) error {
	metrics, err := getEnduranceWorkerMetrics(socketPath)
	if err != nil {
		return err
	}
	cacheBytes := enduranceCachePayloadBytes(metrics)
	counters.cachePayloadBytes.Store(cacheBytes)
	atomicMaxInt64(&counters.peakCacheBytes, cacheBytes)
	if !cacheEvictionRequired(cacheBytes, limit) {
		return nil
	}

	evictionStarted := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	connection, err := grpc.NewClient("passthrough:///worker", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}))
	if err != nil {
		return err
	}
	response := new(structpb.Struct)
	rpcErr := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/EvictCleanStripeCache", &emptypb.Empty{}, response)
	closeErr := connection.Close()
	if err := errors.Join(rpcErr, closeErr); err != nil {
		return fmt.Errorf("evict clean cache at %.2f GiB (limit %.2f GiB): %w", float64(cacheBytes)/(1<<30), float64(limit)/(1<<30), err)
	}
	fields := response.AsMap()
	readInt := func(name string) int64 {
		value, _ := fields[name].(float64)
		return int64(value)
	}
	evictedBytes := readInt("EvictedBytes") + readInt("EvictedChunkPayloadBytes")
	afterMetrics, err := getEnduranceWorkerMetrics(socketPath)
	if err != nil {
		return fmt.Errorf("read cache metrics after eviction: %w", err)
	}
	afterBytes := enduranceCachePayloadBytes(afterMetrics)
	counters.cachePayloadBytes.Store(afterBytes)
	counters.evictions.Add(1)
	counters.evictedBytes.Add(evictedBytes)
	now := time.Now()
	if err := recorder.Record(enduranceOperation{
		UnixTimeNS: now.UnixNano(), StartedNS: evictionStarted.UnixNano(), EndedNS: now.UnixNano(),
		Phase: phase, Operation: "cache-eviction", Bytes: evictedBytes,
		DurationNS: now.Sub(evictionStarted).Nanoseconds(), Status: "completed", CacheBytesBefore: cacheBytes, CacheBytesAfter: afterBytes, EvictedBytes: evictedBytes,
	}); err != nil {
		return err
	}
	if _, err := appendEnduranceSample(socketPath, workerPID, outputDir, started, "post-cache-eviction", counters); err != nil {
		return fmt.Errorf("record post-eviction metrics: %w", err)
	}
	fmt.Printf("Cache eviction: before=%.2f GiB after=%.2f GiB evicted=%.2f GiB\n",
		float64(cacheBytes)/(1<<30), float64(afterBytes)/(1<<30), float64(evictedBytes)/(1<<30))
	return nil
}

func debugEnduranceLog(enabled bool, format string, args ...any) {
	if !enabled {
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logger.Debug("ENDURANCE_DEBUG " + fmt.Sprintf(format, args...))
}

func startEnduranceDebugMonitor(enabled bool, workerPID int, started time.Time, phase, currentOperation *atomic.Value, counters *enduranceCounters, interval time.Duration) func() {
	if !enabled {
		return func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
		writeSnapshot := func() {
			workerMemory, workerErr := readProcessMemory(workerPID)
			snapshot := map[string]any{
				"elapsed":             time.Since(started).Round(time.Second).String(),
				"phase":               phase.Load().(string),
				"current_operation":   currentOperation.Load().(string),
				"worker_pid":          workerPID,
				"worker_memory_kib":   workerMemory,
				"worker_memory_error": errorString(workerErr),
				"host_memory":         enduranceHostMemorySnapshot(),
				"operations": map[string]uint64{
					"created": counters.created.Load(), "read": counters.read.Load(), "written": counters.written.Load(),
					"deleted": counters.deleted.Load(), "failed": counters.failed.Load(),
					"cache_evictions": counters.evictions.Load(),
				},
			}
			logger.Debug("ENDURANCE_DEBUG_HEARTBEAT", "snapshot", snapshot)
		}
		writeSnapshot()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				writeSnapshot()
			}
		}
	}()
	return func() { cancel(); <-done }
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func enduranceHostMemorySnapshot() map[string]string {
	paths := map[string]string{
		"cgroup_memory_current_bytes":  "/sys/fs/cgroup/memory.current",
		"cgroup_memory_max_bytes":      "/sys/fs/cgroup/memory.max",
		"cgroup_memory_events":         "/sys/fs/cgroup/memory.events",
		"cgroup_memory_stat":           "/sys/fs/cgroup/memory.stat",
		"cgroup_memory_pressure":       "/sys/fs/cgroup/memory.pressure",
		"cgroup_v1_memory_usage_bytes": "/sys/fs/cgroup/memory/memory.usage_in_bytes",
		"cgroup_v1_memory_limit_bytes": "/sys/fs/cgroup/memory/memory.limit_in_bytes",
		"cgroup_v1_memory_fail_count":  "/sys/fs/cgroup/memory/memory.failcnt",
		"cgroup_v1_memory_oom_control": "/sys/fs/cgroup/memory/memory.oom_control",
		"process_cgroup_membership":    "/proc/self/cgroup",
		"host_meminfo":                 "/proc/meminfo",
		"host_memory_pressure":         "/proc/pressure/memory",
	}
	result := make(map[string]string, len(paths))
	for name, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			result[name] = "unavailable: " + err.Error()
			continue
		}
		value := strings.TrimSpace(string(data))
		if name == "host_meminfo" {
			var selected []string
			for _, line := range strings.Split(value, "\n") {
				if strings.HasPrefix(line, "MemTotal:") || strings.HasPrefix(line, "MemAvailable:") || strings.HasPrefix(line, "Cached:") || strings.HasPrefix(line, "SReclaimable:") || strings.HasPrefix(line, "SwapTotal:") || strings.HasPrefix(line, "SwapFree:") {
					selected = append(selected, line)
				}
			}
			value = strings.Join(selected, "; ")
		}
		result[name] = value
	}
	return result
}

func readCgroupMemoryLimit() int64 {
	for _, path := range []string{
		"/sys/fs/cgroup/memory.max",
		"/sys/fs/cgroup/memory/memory.limit_in_bytes",
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		value := strings.TrimSpace(string(data))
		if value == "" || value == "max" {
			continue
		}
		if limit := parseCgroupMemoryLimit(value); limit > 0 {
			return limit
		}
	}
	return 0
}

func parseCgroupMemoryLimit(value string) int64 {
	value = strings.TrimSpace(value)
	if value == "" || value == "max" {
		return 0
	}
	limit, err := strconv.ParseInt(value, 10, 64)
	if err != nil || limit <= 0 || limit > 1<<60 {
		return 0
	}
	return limit
}

func clampEnduranceRSSLimit(requested, cgroupLimit int64) int64 {
	if cgroupLimit <= 0 {
		return requested
	}
	safeLimit := cgroupLimit * 7 / 10
	if safeLimit > 0 && safeLimit < requested {
		return safeLimit
	}
	return requested
}

func cacheEvictionRequired(cacheBytes, limit int64) bool {
	return limit > 0 && cacheBytes > limit
}

func maxInt64(value, minimum int64) int64 {
	if value < minimum {
		return minimum
	}
	return value
}

func getEnduranceWorkerMetrics(socketPath string) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	connection, err := grpc.NewClient("passthrough:///worker", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}))
	if err != nil {
		return nil, err
	}
	response := new(structpb.Struct)
	rpcErr := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetRuntimeMetrics", &emptypb.Empty{}, response)
	closeErr := connection.Close()
	if err := errors.Join(rpcErr, closeErr); err != nil {
		return nil, err
	}
	return response.AsMap(), nil
}

func enduranceCachePayloadBytes(metrics map[string]any) int64 {
	layer, ok := metrics["flexraid_orchestration_cache"].(map[string]any)
	if !ok {
		return 0
	}
	value, _ := layer["stripe_cache_data_bytes"].(float64)
	return int64(value)
}

func atomicMaxInt64(target *atomic.Int64, value int64) {
	for current := target.Load(); value > current; current = target.Load() {
		if target.CompareAndSwap(current, value) {
			return
		}
	}
}

func atomicMaxUint64(target *atomic.Uint64, value uint64) {
	for current := target.Load(); value > current; current = target.Load() {
		if target.CompareAndSwap(current, value) {
			return
		}
	}
}

func readProcessMemory(pid int) (map[string]uint64, error) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "status"))
	if err != nil {
		return nil, fmt.Errorf("read Worker process status: %w", err)
	}
	return parseProcessMemoryStatus(data)
}

func parseProcessMemoryStatus(data []byte) (map[string]uint64, error) {
	values := make(map[string]uint64)
	for _, line := range strings.Split(string(data), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch key {
		case "VmRSS", "VmHWM", "VmSize", "RssAnon", "RssFile", "RssShmem", "VmSwap":
			fields := strings.Fields(value)
			if len(fields) == 0 {
				continue
			}
			parsed, parseErr := strconv.ParseUint(fields[0], 10, 64)
			if parseErr != nil {
				return nil, fmt.Errorf("parse Worker %s: %w", key, parseErr)
			}
			values[key] = parsed
		}
	}
	if _, ok := values["VmRSS"]; !ok {
		return nil, errors.New("Worker VmRSS is unavailable in /proc status")
	}
	return values, nil
}

func writeEnduranceManifest(opts enduranceOptions, outputDir string, disks []management.DriveConfig, fileCount int) error {
	manifest := map[string]any{
		"target_logical_bytes": opts.targetBytes, "file_size_bytes": opts.fileSize, "initial_file_count": fileCount,
		"duration": opts.duration.String(), "sample_interval": opts.sampleInterval.String(),
		"ops_per_second": opts.opsPerSecond, "seed": opts.seed,
		"operation_percentages":            map[string]int{"read": opts.readPercent, "write": opts.writePercent, "delete_and_recreate": opts.replacePercent},
		"cache_limit_bytes":                opts.cacheLimitBytes,
		"max_worker_rss_bytes":             opts.maxWorkerRSSBytes,
		"max_physical_allocated_bytes":     opts.maxPhysicalBytes,
		"effective_worker_rss_guard_bytes": clampEnduranceRSSLimit(opts.maxWorkerRSSBytes, readCgroupMemoryLimit()),
		"cache_cleanup_enabled":            !opts.disableCacheCleanup,
		"background_cleanup_enabled":       !opts.disableBackgroundCleanup,
		"debug_diagnostics_enabled":        opts.debug,
		"filesystem_workload_enabled":      opts.filesystemWorkload,
		"large_file_workload_enabled":      opts.largeFileWorkload,
		"cache_safety_workload_enabled":    opts.cacheSafetyWorkload,
		"cache_safety_hysteresis_bytes":    cacheSafetyHysteresisBytes(opts.cacheSafetyWorkload, opts.cacheLimitBytes),
		"large_file_write_bytes":           opts.largeFileWriteBytes,
		"large_file_verification_skipped":  opts.skipLargeFileVerification,
		"working_set_is_sparse":            !opts.filesystemWorkload,
		"large_file_logical_bytes":         opts.targetBytes,
		"physical_drives":                  len(disks),
	}
	file, err := os.Create(filepath.Join(outputDir, "endurance-manifest.json"))
	if err != nil {
		return err
	}
	encodeErr := json.NewEncoder(file).Encode(manifest)
	closeErr := file.Close()
	return errors.Join(encodeErr, closeErr)
}

func writeEnduranceSummary(opts enduranceOptions, outputDir string, started time.Time, counters *enduranceCounters) error {
	summary := map[string]any{
		"started_at": started.UTC().Format(time.RFC3339Nano), "finished_at": time.Now().UTC().Format(time.RFC3339Nano),
		"elapsed": time.Since(started).String(), "target_logical_bytes": opts.targetBytes,
		"cache_limit_bytes": opts.cacheLimitBytes, "cache_cleanup_enabled": !opts.disableCacheCleanup,
		"effective_worker_rss_guard_bytes": counters.memoryGuardLimit.Load(), "memory_guard_triggered": counters.memoryGuardHit.Load(),
		"max_physical_allocated_bytes": opts.maxPhysicalBytes,
		"last_physical_file_bytes":     counters.physicalBytes.Load(), "peak_physical_file_bytes": counters.peakPhysicalBytes.Load(),
		"last_physical_allocated_bytes": counters.allocatedBytes.Load(), "peak_physical_allocated_bytes": counters.peakAllocatedBytes.Load(),
		"physical_storage_limit_triggered": counters.physicalLimitHit.Load(),
		"created":                          counters.created.Load(), "read": counters.read.Load(), "written": counters.written.Load(),
		"deleted": counters.deleted.Load(), "failed": counters.failed.Load(),
		"filesystem_cycles": counters.filesystemCycles.Load(), "directories_created": counters.directories.Load(),
		"hard_links_created": counters.hardLinks.Load(), "copied_files": counters.copiedFiles.Load(),
		"filesystem_bytes_written":        counters.filesystemBytes.Load(),
		"large_file_logical_bytes":        counters.largeFileLogicalBytes.Load(),
		"large_file_verification_skipped": opts.skipLargeFileVerification,
		"large_file_extents":              counters.largeFileExtents.Load(),
		"large_file_written_bytes":        counters.largeFileWrittenBytes.Load(),
		"large_file_read_bytes":           counters.largeFileReadBytes.Load(),
		"large_file_updates":              counters.largeFileUpdates.Load(),
		"final_active_files":              counters.active.Load(), "final_live_logical_bytes": counters.bytes.Load(),
		"last_cache_payload_bytes": counters.cachePayloadBytes.Load(), "peak_cache_payload_bytes": counters.peakCacheBytes.Load(),
		"peak_worker_rss_kib": counters.peakRSSKiB.Load(), "failed_metric_samples": counters.sampleErrors.Load(),
		"final_host_memory": enduranceHostMemorySnapshot(),
		"cache_evictions":   counters.evictions.Load(), "evicted_cache_bytes": counters.evictedBytes.Load(),
	}
	file, err := os.Create(filepath.Join(outputDir, "endurance-summary.json"))
	if err != nil {
		return err
	}
	encodeErr := json.NewEncoder(file).Encode(summary)
	closeErr := file.Close()
	return errors.Join(encodeErr, closeErr)
}

type physicalResidualFile struct {
	Drive      string `json:"drive"`
	Path       string `json:"path"`
	SizeBytes  int64  `json:"size_bytes"`
	Preserved  bool   `json:"preserved"`
	Recognized bool   `json:"recognized_chunk"`
	ObjectID   string `json:"object_id,omitempty"`
	StripeID   uint64 `json:"stripe_id,omitempty"`
	Version    uint64 `json:"version,omitempty"`
	Layout     string `json:"layout,omitempty"`
}

// writePhysicalResidualReport inventories every file left on each physical
// drive. It is retained for focused inventory tests; Endurance no longer uses
// a post-delete residual scan as its completion criterion.

// defaultEndurancePhysicalLimitBytes keeps the aggregate file-length ceiling
// proportional to the number of independent physical drives.
func defaultEndurancePhysicalLimitBytes(driveCount int) int64 {
	if driveCount <= 0 || int64(driveCount) > int64(^uint64(0)>>1)/defaultEndurancePhysicalLimitPerDrive {
		return 0
	}
	return defaultEndurancePhysicalLimitPerDrive * int64(driveCount)
}

func updatePhysicalStorageUsage(roots []string, limitBytes int64, counters *enduranceCounters) (bool, int64, error) {
	fileBytes, err := measurePhysicalFileBytes(roots)
	if err != nil {
		return false, 0, err
	}
	allocatedBytes, err := measurePhysicalAllocatedBytes(roots)
	if err != nil {
		return false, 0, err
	}
	counters.physicalBytes.Store(fileBytes)
	atomicMaxInt64(&counters.peakPhysicalBytes, fileBytes)
	counters.allocatedBytes.Store(allocatedBytes)
	atomicMaxInt64(&counters.peakAllocatedBytes, allocatedBytes)
	return physicalStorageLimitReached(allocatedBytes, limitBytes), allocatedBytes, nil
}

func measurePhysicalFileBytes(roots []string) (int64, error) {
	var total int64
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				// Cleanup may remove a nested directory or chunk after WalkDir
				// has observed it. A disappearing entry is not a failed sample,
				// but a missing configured storage root remains an error.
				if path != root && errors.Is(walkErr, os.ErrNotExist) {
					return nil
				}
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			if info.Size() > int64(^uint64(0)>>1)-total {
				return errors.New("physical file byte total overflows int64")
			}
			total += info.Size()
			return nil
		})
		if err != nil {
			return 0, fmt.Errorf("scan physical storage root %s: %w", root, err)
		}
	}
	return total, nil
}

func measurePhysicalAllocatedBytes(roots []string) (int64, error) {
	var total int64
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				if path != root && errors.Is(walkErr, os.ErrNotExist) {
					return nil
				}
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			allocated := info.Size()
			if stat, ok := info.Sys().(*syscall.Stat_t); ok {
				if stat.Blocks < 0 || stat.Blocks > int64(^uint64(0)>>1)/512 {
					return errors.New("physical allocated byte count is out of range")
				}
				allocated = stat.Blocks * 512
			}
			if allocated > int64(^uint64(0)>>1)-total {
				return errors.New("physical allocated byte total overflows int64")
			}
			total += allocated
			return nil
		})
		if err != nil {
			return 0, fmt.Errorf("scan allocated physical storage root %s: %w", root, err)
		}
	}
	return total, nil
}

func physicalStorageLimitReached(usedBytes, limitBytes int64) bool {
	return limitBytes > 0 && usedBytes >= limitBytes
}

func writePhysicalResidualReport(roots, driveLabels []string, outputDir string) error {
	if len(roots) != len(driveLabels) {
		return fmt.Errorf("physical drive roots = %d, labels = %d", len(roots), len(driveLabels))
	}
	jsonl, err := os.Create(filepath.Join(outputDir, "physical-residual-files.jsonl"))
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(jsonl)
	type driveSummary struct {
		Drive             string `json:"drive"`
		Files             uint64 `json:"files"`
		Bytes             int64  `json:"bytes"`
		ManagedChunkFiles uint64 `json:"managed_chunk_files"`
		UnrecognizedFiles uint64 `json:"unrecognized_files"`
		PreservedFiles    uint64 `json:"preserved_files"`
		NonPreservedFiles uint64 `json:"non_preserved_files"`
		NonPreservedBytes int64  `json:"non_preserved_bytes"`
	}
	summaries := make([]driveSummary, len(roots))
	var reportErr error
	for index, root := range roots {
		summary := driveSummary{Drive: driveLabels[index]}
		err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			relative = filepath.ToSlash(relative)
			preserved := strings.HasPrefix(relative, config.PreservationDirectory+"/")
			file := physicalResidualFile{Drive: driveLabels[index], Path: relative, SizeBytes: info.Size(), Preserved: preserved}
			if !preserved {
				key, parseErr := storage.ParseFileKey(relative)
				if parseErr == nil {
					file.Recognized = true
					file.ObjectID = key.ObjectID.String()
					file.StripeID = uint64(key.StripeID)
					file.Version = uint64(key.StripeVersion)
					layout, layoutErr := key.LayoutID.String()
					if layoutErr == nil {
						file.Layout = layout
					}
				}
			}
			if err := encoder.Encode(file); err != nil {
				return err
			}
			summary.Files++
			summary.Bytes += info.Size()
			if preserved {
				summary.PreservedFiles++
			} else {
				summary.NonPreservedFiles++
				summary.NonPreservedBytes += info.Size()
				if file.Recognized {
					summary.ManagedChunkFiles++
				} else {
					summary.UnrecognizedFiles++
				}
			}
			return nil
		})
		if err != nil {
			reportErr = errors.Join(reportErr, fmt.Errorf("scan drive %s (%s): %w", driveLabels[index], root, err))
		}
		summaries[index] = summary
	}
	if err := jsonl.Close(); err != nil {
		reportErr = errors.Join(reportErr, err)
	}
	if reportErr != nil {
		return reportErr
	}
	output, err := os.Create(filepath.Join(outputDir, "physical-residual-summary.json"))
	if err != nil {
		return err
	}
	encodeErr := json.NewEncoder(output).Encode(map[string]any{
		"observed_at": time.Now().UTC().Format(time.RFC3339Nano),
		"drive_count": len(summaries),
		"drives":      summaries,
	})
	return errors.Join(encodeErr, output.Close())
}

type physicalResidualSummary struct {
	Drives []struct {
		Drive             string `json:"drive"`
		NonPreservedFiles uint64 `json:"non_preserved_files"`
		NonPreservedBytes int64  `json:"non_preserved_bytes"`
	} `json:"drives"`
}

// validateEnduranceFinalState rejects capacity stops, logical leftovers, and
// recovered Cleanup panics instead of allowing a green CI result.
func validateEnduranceFinalState(physicalLimitHit bool, activeFiles, liveLogicalBytes int64, workerLogPath string) error {
	if physicalLimitHit {
		return fmt.Errorf("endurance benchmark reached its physical storage limit")
	}
	if activeFiles != 0 || liveLogicalBytes != 0 {
		return fmt.Errorf("endurance benchmark left logical data: active_files=%d logical_bytes=%d", activeFiles, liveLogicalBytes)
	}
	workerLog, err := os.ReadFile(workerLogPath)
	if err != nil {
		return fmt.Errorf("read Worker log for recovered Cleanup panics: %w", err)
	}
	if strings.Contains(string(workerLog), "Orchestration Cleanup background unit panicked") {
		return fmt.Errorf("endurance benchmark observed a recovered Orchestration Cleanup panic; inspect worker.log")
	}
	return nil
}
