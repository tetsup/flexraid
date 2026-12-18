# flexraid benchmark

Two independent benchmarks are provided:

- `flexraid benchmark` measures I/O through an isolated temporary FlexRAID Worker and FUSE mount.
- `flexraid benchmark raw` measures a directory on an arbitrary mounted filesystem. It does not load FlexRAID configuration, resolve device IDs, start a Worker, or mount FUSE. CI runs each request size with the background Cleanup worker both enabled and disabled, producing 12 FlexRAID result sets. The raw ext4 baseline is measured once per request size and is included with the Cleanup-enabled result.

Both commands report write, overwrite, and read measurements for the same I/O request sizes. Every phase processes a fixed number of files; elapsed time is measured, not used as a stopping condition.

## FlexRAID benchmark

```sh
go build -o ./bin/flexraid ./cmd/flexraid
sudo ./bin/flexraid benchmark --config /etc/flexraid/config.yaml --reference-bytes 805306368 --max-files 256

# Compare without the background Cleanup worker
sudo ./bin/flexraid benchmark --config /etc/flexraid/config.yaml --disable-cleanup --reference-bytes 805306368 --max-files 256
```

The configured physical filesystems must already be mounted, configured device identifiers must resolve, and the production FUSE mountpoint must be unmounted. The command creates temporary Storage Roots and starts a temporary Worker using those roots. `--disable-cleanup` disables only the Worker-owned background Cleanup loop for the measurement; drive monitoring and the other Worker background behavior remain enabled. It cleans up the temporary mount and storage after measurement. If unmounting fails, it preserves the storage roots and workspace for manual inspection.

The benchmark selects four configured drives with the most available capacity for the temporary FlexRAID Worker. This selection is only part of setting up the FlexRAID test; it does not create raw-disk comparison workloads.

## Raw directory benchmark

```sh
sudo ./bin/flexraid benchmark raw \
  --directory /mnt/disk/benchmark \
  --reference-bytes 805306368 \
  --max-files 256 \
  --output ./raw-bench-results
```

The directory must already exist and be writable. The command creates a uniquely named temporary subdirectory there, creates random-named test files, and removes the temporary subdirectory afterward. Existing files in the target directory are left untouched. It does not inspect or modify any FlexRAID configuration or storage roots. Run it separately for each directory you want to measure.

## Measurements

The I/O request sizes are 4 KiB, 4 KiB+1 B, 64 KiB, 6 MiB+11 KiB, 6 MiB+11 KiB+1 B, and 64 MiB. With four physical chunks (three data plus one parity), the logical stripe capacity is 6 MiB. Stripe 0 contributes 11 KiB of data after the 1 KiB header reservation, so the next boundary is 6 MiB+11 KiB; the paired +1 B case crosses it. `--reference-bytes` sets the logical-byte target used to derive each file count, and `--max-files` caps the count for every I/O size. The defaults are 768 MiB and 256 files. Thus 64 MiB uses 12 files, both stripe-boundary cases use 128 files, and small requests (4 KiB, 4 KiB+1 B, and 64 KiB) are capped at 256 files. The paired boundary cases use the same file count.

For each size:

- **Write** creates exactly the derived number of new randomly named files, writes one request-sized payload to each, and calls `fsync()`. Files are never reused during this phase.
- **Overwrite** clears the filesystem cache, then visits every generated file exactly once in creation order and overwrites its complete payload, including `fsync()` and `close()` for every file.
- **Read** clears the filesystem cache, then reads every generated file exactly once in creation order. It never loops back to already-read files, so the result cannot turn into a page-cache benchmark.

Before every measurement (including immediately before the read phase), the benchmark runs `sync` and clears Linux page, dentry, and inode caches through `/proc/sys/vm/drop_caches`; it logs this action and fails the measurement if either operation fails. This only clears kernel caches: it does not invalidate FlexRAID's in-memory Orchestration Stripe cache or Distribution metadata/cache, which remain alive across benchmark phases. Consequently, an overwrite can legitimately hit the Runtime Stripe cache and issue no physical `IO.Read`; this workload is not a cold application-cache measurement. Each file operation includes open/create, data transfer, and close; writes and overwrites also include `fsync()`. Every phase reports actual elapsed time, file-operation count, total bytes, bandwidth, and IOPS. Write, overwrite, and read therefore have identical operation counts and byte totals for each I/O size. CI runs the complete workload five times with the reduced 768 MiB reference and 256-file cap; this is sized to bring the raw ext4 portion close to two minutes across all five repetitions. CI backs each of its four ext4 filesystems with a separate nbdkit NBD device rather than a direct loop device. Each nbdkit instance serves a sparse image file and applies a fixed 10 ms delay to each read and write request plus an independent 800 Mbit/s (100 MB/s) read limit and write limit (the rate filter applies these separately). This makes the configured device model dominate more of the host backing-storage variation while retaining four independently limited devices. The raw ext4 baseline uses the first emulated device; FlexRAID uses all four. Each invocation creates a new isolated FlexRAID storage root (or a new raw temporary directory), removes it on completion, and runs `fstrim` before the next iteration to reclaim sparse backing-image blocks. CI stores all five runs and calculates arithmetic means for elapsed time, bytes, operations, bandwidth, and IOPS in `average.csv` / `average.md`. Both benchmark modes use buffered I/O (no `O_DIRECT`), keeping unaligned +1 B request sizes valid and comparable. Results therefore measure normal POSIX buffered-I/O behavior while ensuring writes are timed through durable flush completion. The nbdkit delay filter delays read/write requests; it does not claim to model rotational seek behavior or add a dedicated flush latency.

## Output

Each command writes `summary.csv`, `summary.md` to its output directory. Both summaries use the same columns, including a filesystem identifier, so CI or other external tooling can combine and compare independent runs. The commands do not launch each other or perform comparisons automatically.

CI aggregates all 12 I/O-size / Cleanup-mode matrix artifacts into a separate `benchmark-performance-dashboard` artifact containing one `index.html`. The dashboard labels each dataset with its Cleanup mode; raw ext4 baseline data appears with the Cleanup-enabled dataset for each size. The HTML embeds every size's JSON/JSONL-derived data and its dashboard view; no adjacent files, relative paths, fetch requests, web server, or network access are needed. Open that single HTML file directly, including from Android Chrome. The dataset buttons switch the embedded I/O-size / Cleanup-mode results without reloading the page. Its Overview, Memory, Cache, Operations, Timeline, and System views summarize the CSV and JSONL outputs for the selected size. The Timeline aligns Worker spans, benchmark phase boundaries, Go runtime samples, and Linux process/system samples using Unix timestamps; its Overall / Write only / Overwrite only / Read only controls switch between the complete wall-clock view and phase-focused views expanded to the full chart width. Selecting a time shows the spans and benchmark phase active at that instant. `trace.json` includes the Unix timestamp of the trace origin so monotonic span offsets can be aligned with wall-clock samples. `phase-timeline.jsonl` records the measured start and end of each write / overwrite / read phase (excluding the preceding page-cache drop).

For FlexRAID runs, `trace.json` contains nested Worker operation spans. Orchestration write spans break down Object/File lock waits, write preparation, Stripe selection and cache-lock waits, whole-cache cloning, cache hit/miss resolution and per-Stripe cache cloning, resize rebuild, cache mutation, Header marshaling, Commit, and cache publication. Distribution write spans expose Stripe/Version lock waits, Stripe loading, and per-Stripe write processing before the existing split/parity/encode/physical-I/O spans. The Timeline can select an individual `Orchestration.Write` call to expand that logical write to the full chart width. Distribution spans include `StripeLockWait` (time waiting to acquire the per-Stripe lock, including the map-lock acquisition path), `StripeLockHold`, `StripeVersionAllocate`, `StripeVersionPublish`, `StripeCacheLoad`, `StripeSplit`, `MirrorChunkCopy`, `ParityGenerate`, `ChunkEncode`, `ChunkDecode`, and `StripeRestore`. Physical `IO.Read` / `IO.Write` spans remain separate, so CPU-side work can be distinguished from physical file operations. Span durations are inclusive; nested spans overlap their parent and must not be summed as independent wall-clock time. The trace retains the first 500,000 spans and reports how many later events were dropped after reaching the cap. Internal spans are recorded only while tracing is enabled.

For FlexRAID runs, the output also includes `go-runtime-metrics.jsonl`, sampled every 10 seconds and after each phase. It records all supported Go `runtime/metrics` values separately for the Worker and benchmark client, including live heap, heap objects, heap idle/released, stacks, GC cycles and GC CPU time, plus explicit Distribution and Orchestration cache counters/retained payload bytes. Cache map/queue entry counts are exact; retained byte counts cover cached payloads and strings, not Go map bucket, pointer, allocator-span, or object-header overhead. Those overheads are included in the process RSS and Go heap totals rather than estimated or double-counted. The CI resource monitor writes `system.jsonl` with host memory/cache categories (`Cached`, `Buffers`, active/inactive anonymous/file pages, reclaimable/unreclaimable slab, dirty/writeback), cgroup memory categories when available, swap and PSI, and per-process `/proc` RSS/PSS/anonymous/file-backed/shared/swap details for the Worker and benchmark client. These values are intentionally reported as separate overlapping views: Go heap is part of Worker RSS, and Linux page cache is not additive to process RSS. `worker.pid` and `benchmark.pid` are transient files removed during normal benchmark cleanup.