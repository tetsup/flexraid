# flexraid benchmark

Three benchmark modes are provided:

- `flexraid benchmark` measures I/O through an isolated temporary FlexRAID Worker and FUSE mount.
- `flexraid benchmark raw` measures a directory on an arbitrary mounted filesystem. It does not load FlexRAID configuration, resolve device IDs, start a Worker, or mount FUSE.
- `flexraid benchmark endurance` measures Worker memory, cache retention, and sustained filesystem lifecycle activity. The randomized mode applies reads / overwrites / delete-and-recreate operations; the filesystem mode repeatedly builds nested directory trees, creates hard links, performs recursive `cp -r`, updates copied files, and recursively removes partial and complete trees.

CI runs the throughput benchmark with the background Cleanup worker both enabled and disabled, producing 12 FlexRAID result sets. The raw ext4 baseline is measured once per request size and is included with the Cleanup-enabled result.

The raw directory benchmark reports Write, Overwrite, and Read. The FlexRAID benchmark reports five separate phases—Cold Write, Cached Overwrite, Cold Overwrite, Cached Read, and Cold Read—for the same I/O request sizes. Every phase processes a fixed number of files; elapsed time is measured, not used as a stopping condition.

## FlexRAID benchmark

```sh
go build -o ./bin/flexraid ./cmd/flexraid
sudo ./bin/flexraid benchmark --config /etc/flexraid/config.yaml --reference-bytes 536870912 --max-files 256

# Compare without the background Cleanup worker
sudo ./bin/flexraid benchmark --config /etc/flexraid/config.yaml --disable-cleanup --reference-bytes 536870912 --max-files 256
```

The configured physical filesystems must already be mounted, configured device identifiers must resolve, and the production FUSE mountpoint must be unmounted. The command creates temporary Storage Roots and starts a temporary Worker using those roots. `--disable-cleanup` disables only the Worker-owned background Cleanup loop for the measurement; drive monitoring and the other Worker background behavior remain enabled. It cleans up the temporary mount and storage after measurement. If unmounting fails, it preserves the storage roots and workspace for manual inspection.

The benchmark selects four configured drives with the most available capacity for the temporary FlexRAID Worker. This selection is only part of setting up the FlexRAID test; it does not create raw-disk comparison workloads.

## Raw directory benchmark

```sh
sudo ./bin/flexraid benchmark raw \
  --directory /mnt/disk/benchmark \
  --reference-bytes 536870912 \
  --max-files 256 \
  --output ./raw-bench-results
```

The directory must already exist and be writable. The command creates a uniquely named temporary subdirectory there, creates random-named test files, and removes the temporary subdirectory afterward. Existing files in the target directory are left untouched. It does not inspect or modify any FlexRAID configuration or storage roots. Run it separately for each directory you want to measure.

## Measurements

The I/O request sizes are 4 KiB, 4 KiB+1 B, 64 KiB, 6 MiB+11 KiB, 6 MiB+11 KiB+1 B, and 64 MiB. With four physical chunks (three data plus one parity), the logical stripe capacity is 6 MiB. Stripe 0 contributes 11 KiB of data after the 1 KiB header reservation, so the next boundary is 6 MiB+11 KiB; the paired +1 B case crosses it. `--reference-bytes` sets the logical-byte target used to derive each file count, and `--max-files` caps the count for every I/O size. The defaults are 512 MiB and 256 files. Thus 64 MiB uses 8 files, both stripe-boundary cases use 85 files, and small requests (4 KiB, 4 KiB+1 B, and 64 KiB) are capped at 256 files. The paired boundary cases use the same file count.

For each size, FlexRAID runs these phases in order:

- **Cold Write** creates exactly the derived number of new randomly named files, writes one request-sized payload to each, and calls `fsync()`. Files are never reused during this phase.
- **Cached Overwrite** visits every generated file once and overwrites its complete payload while retaining the Runtime Stripe cache populated by Cold Write.
- **Cold Overwrite** first evicts all Clean, nonzero Runtime Stripe cache entries, then overwrites every file once. This remains a full-file overwrite and must not read old contents; it isolates the cost of preparing and updating a cold cache. Dirty entries cause eviction to fail rather than risk losing uncommitted data.
- **Cached Read** reads every generated file once while retaining the Runtime Stripe cache populated by Cold Overwrite.
- **Cold Read** evicts Clean, nonzero Runtime Stripe cache entries before reading every generated file once. For files whose complete data fits in Stripe 0, the read remains a Stripe 0 cache hit by design; nonzero Stripe reads exercise Distribution and physical I/O.

Before every measurement, the benchmark runs `sync` and clears Linux page, dentry, and inode caches through `/proc/sys/vm/drop_caches`; it fails the measurement if either operation fails. For the Cold Overwrite and Cold Read phases, it also invokes the Worker cache-eviction control before clearing kernel caches. That control removes clean nonzero Stripe payloads from Orchestration's Runtime cache across all Objects and clears any decoded chunk payloads held by Distribution while retaining its stripe/version metadata and physical chunk locations. It never discards Dirty entries, and it deliberately retains Stripe 0 because the filesystem's cache-integrity contract requires the latest Stripe 0 (including the Header) to remain resident. The Worker reports the exact evicted entry and byte counts for both layers. Therefore small files whose data is entirely within Stripe 0 can still be served from cache during Cold Read; larger files exercise physical reads for their evicted nonzero Stripes. Distribution normally retains Stripe/chunk metadata rather than a second read-through payload cache; its chunk payload fields are empty for ordinary committed writes.

The raw benchmark continues to run its three Write / Overwrite / Read phases with kernel-cache clearing only. Each file operation includes open/create, data transfer, and close; writes and overwrites also include `fsync()`. Every phase reports actual elapsed time, file-operation count, total bytes, bandwidth, and IOPS. The five FlexRAID phases use identical operation counts and byte totals for each I/O size. CI runs the complete workload five times with the reduced 512 MiB reference and 256-file cap; this is sized to bring the raw ext4 portion close to two minutes across all five repetitions. CI backs each of its four ext4 filesystems with a separate nbdkit NBD device rather than a direct loop device. Each nbdkit instance serves a sparse image file and applies a fixed 10 ms delay to each read and write request plus an independent 800 Mbit/s (100 MB/s) read limit and write limit (the rate filter applies these separately). This makes the configured device model dominate more of the host backing-storage variation while retaining four independently limited devices. The raw ext4 baseline uses the first emulated device; FlexRAID uses all four. Each invocation creates a new isolated FlexRAID storage root (or a new raw temporary directory), removes it on completion, and runs `fstrim` before the next iteration to reclaim sparse backing-image blocks. CI stores all five runs and calculates arithmetic means for elapsed time, bytes, operations, bandwidth, and IOPS in `average.csv` / `average.md`. Both benchmark modes use buffered I/O (no `O_DIRECT`), keeping unaligned +1 B request sizes valid and comparable. Results therefore measure normal POSIX buffered-I/O behavior while ensuring writes are timed through durable flush completion. The nbdkit delay filter delays read/write requests; it does not claim to model rotational seek behavior or add a dedicated flush latency.

## Output

The throughput and raw benchmark commands write `summary.csv` and `summary.md` to their output directories. The endurance benchmark writes the time-series and operation artifacts described in its section. The throughput and raw summaries use the same columns, including a filesystem identifier, so CI or other external tooling can combine and compare independent runs. The commands do not launch each other or perform comparisons automatically.

CI aggregates all 12 I/O-size / Cleanup-mode matrix artifacts into a separate `benchmark-performance-dashboard` artifact containing one `index.html`. The dashboard labels each dataset with its Cleanup mode; raw ext4 baseline data appears with the Cleanup-enabled dataset for each size. The HTML embeds every size's JSON/JSONL-derived data and its dashboard view; no adjacent files, relative paths, fetch requests, web server, or network access are needed. Open that single HTML file directly, including from Android Chrome. The dataset buttons switch the embedded I/O-size / Cleanup-mode results without reloading the page. Its Overview, Memory, Cache, Operations, Timeline, and System views summarize the CSV and JSONL outputs for the selected size. The Timeline aligns Worker spans, benchmark phase boundaries, Go runtime samples, and Linux process/system samples using Unix timestamps; its Overall and five FlexRAID phase controls switch between the complete wall-clock view and phase-focused views expanded to the full chart width. The Timeline filters logical files by the selected phase, then filters Stripe IDs by the selected logical file. Selecting a Stripe displays its Distribution write and descendants alongside the enclosing `Orchestration.Write` span on the same time axis, making the logical write duration directly comparable with Stripe-level processing. Selecting a time shows the spans and benchmark phase active at that instant. `trace.json` includes the Unix timestamp of the trace origin so monotonic span offsets can be aligned with wall-clock samples. `phase-timeline.jsonl` records the measured start and end of each phase (excluding the preceding cache eviction and kernel page-cache drop).

For FlexRAID runs, `trace.json` contains nested Worker operation spans. Orchestration write spans break down Object/File lock waits, write preparation, Stripe selection and cache-lock waits, cache-index cloning (map entries only), cache hit/miss resolution and copy-on-write cloning of touched Stripe payloads, resize rebuild, cache mutation, Header marshaling, Commit, and cache publication. Distribution write spans expose Stripe/Version lock waits, Stripe loading, and per-Stripe write processing before the existing split/parity/physical-I/O spans. Trace spans carry ObjectID on logical writes and ObjectID / StripeID on committed Stripe writes, allowing the Timeline to group multiple FUSE Write calls into one logical file and filter Stripe processing within that file. Older trace artifacts without identity metadata fall back to per-Write-call selection. Distribution spans include `StripeLockWait` (time waiting to acquire the per-Stripe lock, including the map-lock acquisition path), `StripeLockHold`, `StripeVersionAllocate`, `StripeVersionPublish`, `StripeCacheLoad`, `StripeSplit`, `MirrorChunkCopy`, `ParityGenerate`, and `StripeRestore`. Physical `IO.Read` / `IO.Write` spans remain separate, so CPU-side work can be distinguished from physical file operations. Span durations are inclusive; nested spans overlap their parent and must not be summed as independent wall-clock time. The trace retains the first 500,000 spans and reports how many later events were dropped after reaching the cap. Internal spans are recorded only while tracing is enabled.

For FlexRAID runs, the output also includes `go-runtime-metrics.jsonl`, sampled every 10 seconds and after each phase. It records all supported Go `runtime/metrics` values separately for the Worker and benchmark client, including live heap, heap objects, heap idle/released, stacks, GC cycles and GC CPU time, plus explicit Distribution and Orchestration cache counters/retained payload bytes. Cache map/queue entry counts are exact; retained byte counts cover cached payloads and strings, not Go map bucket, pointer, allocator-span, or object-header overhead. Those overheads are included in the process RSS and Go heap totals rather than estimated or double-counted. The CI resource monitor writes `system.jsonl` with host memory/cache categories (`Cached`, `Buffers`, active/inactive anonymous/file pages, reclaimable/unreclaimable slab, dirty/writeback), cgroup memory categories when available, swap and PSI, and per-process `/proc` RSS/PSS/anonymous/file-backed/shared/swap details for the Worker and benchmark client. These values are intentionally reported as separate overlapping views: Go heap is part of Worker RSS, and Linux page cache is not additive to process RSS. `worker.pid` and `benchmark.pid` are transient files removed during normal benchmark cleanup.
## Endurance benchmark

`flexraid benchmark endurance` creates a large **logical working set** on an isolated temporary Worker, then repeatedly reads, overwrites, and deletes/recreates randomly selected files while recording memory and cache retention. The logical data set is sparse at startup: it is created with `truncate`, not bulk-written or bulk-read. Only ranges touched by the randomized workload can populate the runtime cache. This allows a 12 GiB logical workload to run without first allocating 12 GiB of cache memory.

```sh
sudo ./bin/flexraid benchmark endurance \
  --config /etc/flexraid/config.yaml \
  --target-logical-bytes 12884901888 \
  --cache-limit-bytes 2147483648 \
  --file-size 67108864 \
  --duration 30m \
  --sample-interval 5s \
  --ops-per-second 5 \
  --seed 1 \
  --output ./flexraid-endurance-cleanup
```

The defaults are a 12 GiB logical working set, a 2 GiB cache-payload threshold, 64 MiB sparse files, 30 minutes of randomized load, and 5 operations per second. CI runs this workload alongside a separate 3-minute smoke endurance job. The smoke job uses a 1 GiB logical working set, 256 MiB cache threshold, 16 MiB sparse files, 2 GiB per-drive backing images, and runs independently so resource-growth regressions can be inspected before the full run completes. The 30-minute CI run uses `--filesystem-workload`: each cycle creates a four-level, four-way directory tree with 512 data files and two hard-link aliases per file, recursively copies that tree twice, synchronously updates files in both copies, removes a subtree, and then removes all three trees. The next cycle starts without waiting for background Cleanup, so physical reclamation overlaps subsequent Namespace creation. The final Worker shutdown drains accepted background work. The 3-minute Smoke retains the randomized cache workload. A separate fast Management integration test verifies Cleanup completeness across logical Object kinds and physical histories. A separate Worker RSS safety guard defaults to 10 GiB and is automatically reduced to 70% of the detected cgroup memory limit when that is lower; `--max-worker-rss-bytes` can lower it further. If the guard is reached, randomized operations stop, the remaining files are deleted, and the summary records that the run was truncated. This prevents the no-cleanup comparison from intentionally running the Worker into an OOM condition. The randomized workload defaults to 60% range reads (64 KiB–2 MiB), 25% range overwrites (64 KiB–1 MiB, each followed by `Sync`), and 15% delete-and-recreate operations. The active logical working set remains approximately constant while replacement continually introduces new Object IDs. A fixed seed makes operation selection, offsets, and payloads reproducible. `--ops-per-second 0` removes the rate limit. The percentages must sum to 100.

Ordinary endurance profiles explicitly disable the Worker's production CacheLimited thresholds so their existing cache-eviction controller can complete each batch and the large-file workload can read back evicted extents. The dedicated `--cache-safety-workload` profile alone enables the production CacheLimited lifecycle and validates it separately from the benchmark's ordinary cache-eviction threshold controller. It overrides the isolated Worker policy to use `--cache-limit-bytes` as the actual Runtime Object Cache limit, sets cache hysteresis to 25% of that limit, and disables host-memory pressure as a competing transition trigger. It issues a bounded number of sequential 4 MiB writes and `fsync()` calls through the mounted FUSE filesystem (four passes over the configured cache-limit-sized working set), withholding cache eviction until `GetStatus` reports `CacheLimited`. This is one fill-to-recovery cycle; elapsed time is not a success criterion. It records the cache payload at that transition, then invokes clean-cache eviction and samples Lifecycle plus Runtime Object Cache payload at 100 ms intervals. The run fails if the bounded fill does not reach CacheLimited, cache payload grows after the observed transition, CacheLimited does not recover below the hysteresis threshold within 100 observations, or normal FUSE Write / Sync / Read does not work after Ready returns. The CI profile uses a 64 MiB limit and a 16 MiB hysteresis band while retaining the real FUSE-to-Worker path. This profile is specifically a cache safety lifecycle test; it does not validate physical Cleanup behavior.

When the sampled cache payload exceeds `--cache-limit-bytes`, the benchmark calls the existing `EvictCleanStripeCache` management API. It records the payload before and after eviction and the number of bytes evicted. Dirty entries are not discarded; all workload overwrites are synced before the next operation. This is a **benchmark-side threshold controller** using the explicit eviction API. Ordinary endurance profiles isolate this controller from production CacheLimited transitions; the dedicated cache-safety profile tests the production lifecycle independently. `--disable-cache-cleanup` disables these benchmark-triggered eviction calls, providing the unbounded-cache comparison. `--disable-background-cleanup` independently disables the existing physical Cleanup worker; it is off by default and should normally remain unchanged between comparison runs.

For a controlled comparison, run the same seed, duration, logical target, operation rate, and config twice, changing only the output directory and `--disable-cache-cleanup`:

```sh
# Cache eviction enabled (2 GiB target)
sudo ./bin/flexraid benchmark endurance --config /etc/flexraid/config.yaml --output ./endurance-cleanup-on

# Cache eviction disabled (observe retained growth; use a memory-capped test host)
sudo ./bin/flexraid benchmark endurance --config /etc/flexraid/config.yaml --disable-cache-cleanup --output ./endurance-cleanup-off
```

After the randomized phase, the benchmark deletes every remaining logical file and stops the Worker. It records memory, cache, and physical-storage growth during the randomized workload; it does not use post-delete physical residual count as an Endurance pass criterion. Physical Cleanup completeness is verified independently by the Management integration test, which waits for Cleanup candidate and deletion queues to empty, enters Scheduler Maintenance, and then inspects physical storage. Worker shutdown remains bounded by the workflow timeout so a stuck drain or deadlock still fails the run. If unmount fails, storage and workspace are preserved for diagnosis.

The output directory contains:

- `endurance-manifest.json`: workload parameters, cache threshold, cleanup modes, and seed.
- `operations.jsonl`: timestamped create/truncate, read, overwrite/sync, delete/recreate, and cache-eviction events.
- `endurance-metrics.jsonl`: time-series Worker Go runtime metrics, cache/index counters and retained payload bytes, Worker `/proc` RSS/HWM/anonymous/file-backed/swap values, operation totals, active file count, and live logical bytes.
- `endurance-summary.json`: elapsed time, final operation totals, cache-eviction count/bytes, and observed peak cache payload / Worker RSS high-water mark.
- `endurance-dashboard.html`: offline time-series charts for RSS, Go heap, cache payload, operation progression, and cache-eviction events.
- `worker.log`: Worker output, including failures.

RSS, Go heap, and cache payload bytes are overlapping views and must not be added. Cache payload bytes exclude map buckets, pointers, allocator overhead, and object headers. The 2 GiB threshold applies to reported cache payload, not RSS; RSS may temporarily exceed it due to runtime overhead, dirty/stripe-zero retention, allocator behavior, and sampling interval. The requested demonstration target is to keep Worker RSS peak below 4 GiB while the cache payload is repeatedly driven back below 2 GiB. The benchmark reports the observed result; it does not assume that target is met. The no-cleanup comparison may stop at the RSS safety guard before reaching the full 12 GiB logical-data footprint in cache; its observed peak and `memory_guard_triggered` field make that limitation explicit. The test requires four available configured drives and enough free space for the logical working set plus parity/overhead; it starts its own Worker and refuses to run when the configured production FUSE mountpoint is already mounted.

### Large-file and cache endurance

CI also runs a separate 30-minute single-image workload with `--large-file-workload`. It creates one 256 GiB logical RAW image using `truncate`, then writes up to 8 GiB of real data in 4 MiB extents distributed across the entire logical address range. This deliberately exercises high file offsets and Stripe IDs without requiring 256 GiB of physical backing space. It commits initial writes in batches, invokes the benchmark cache-eviction controller after commits, repeatedly overwrites the same extents four times before each Sync, and reads sampled extents between update batches. The 30-minute deadline applies to the entire large-file workload, including initial writes: it is checked between individual 4 MiB reads/writes and around Sync/cache-eviction boundaries. Once reached, no new workload reads or writes are started; the image is closed and removed, and a `duration-deadline-stop` operation is recorded. An individual in-flight filesystem call (including Sync) cannot be interrupted and may return after the deadline. Consequently, the 8 GiB initial-write target is a maximum, not a completion guarantee, and final full-image verification is not started after the deadline. The workload records logical image size, dense bytes written, bytes read, update count, extent count, cache eviction, physical file lengths, allocated storage blocks, and Worker RSS. All-zero data chunks are represented by sparse-file truncation, avoiding a full payload write for zero stripes. The physical-storage safety guard uses allocated blocks; `physical_file_bytes` remains the sum of regular-file lengths and `physical_allocated_bytes` reports allocated blocks separately. It is distinct from the Namespace lifecycle endurance workload; neither replaces the other. This CI profile validates sparse large logical files plus a bounded dense working set. It does not claim to validate a fully dense 256 GiB image; that requires a larger dedicated storage environment.

Example:

```sh
sudo ./bin/flexraid benchmark endurance \
  --config /etc/flexraid/config.yaml \
  --large-file-workload \
  --target-logical-bytes 274877906944 \
  --large-file-write-bytes 8589934592 \
  --cache-limit-bytes 2147483648 \
  --duration 30m \
  --sample-interval 5s \
  --output ./flexraid-large-file-endurance
```

### Bounded virtual storage for endurance tests

`pkg/benchmark/testfs` and `cmd/flexraid-testfs` provide a metadata-preserving FUSE storage target for tests that need a very large reported capacity without allocating the corresponding data. Each mount reports its configured logical capacity through `statfs`, stores directory entries and file attributes independently, and retains file contents in a bounded in-memory LRU of 64 KiB blocks. Blocks evicted from that LRU read back as zeroes; file names, sizes, directory listings, and other retained metadata remain available. A retained capacity of zero discards all file contents.

The endurance workflow mounts four independent instances with 16 TiB logical capacity and 512 MiB retained data each. Small sparse loop devices are registered only to satisfy FlexRAID's existing whole-block-device WWN identity contract; no storage data is written to those loop devices. All storage files are served by the FUSE mounts. The large-file profile disables content checksums because evicted backing blocks intentionally read as zeroes; it still exercises writes, Sync calls, post-eviction reads, cache eviction, and logical file lifecycle. This is deliberately a cache/eviction and large-logical-file workload, not a durability or data-integrity test: it must not be used to claim that evicted bytes remain recoverable. The ordinary filesystem-backed tests remain responsible for persistence and physical cleanup correctness.
