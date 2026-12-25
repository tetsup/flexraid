# Metrics Reducer implementation plan

この文書を実装工程のチェックリストとして維持する。各工程は完了条件をすべて満たした場合だけ完了にする。

## Progress

| Step | Scope | Status | Gate |
|---:|---|---|---|
| 1 | GetMetrics field inventory and contract audit | PASS | Every response field mapped to owner, event, reducer state, and read path |
| 2 | Distribution event creation O(1) | IN PROGRESS | No full Object/Stripe/Version/Chunk traversal or unbounded copy on runtime mutation |
| 3 | Reducer delta application O(1) | BLOCKED | Runtime event apply touches only affected keys and bounded aggregates |
| 4 | GetMetrics reducer-only reads | BLOCKED | All diagnostic response fields come from retained reducer state; no source-layer scans |
| 5 | CUE/type/event/test traceability | BLOCKED | Contract, Go types, publishers, reducers, and behavioral tests agree |
| 6 | Locking and concurrency | BLOCKED | Publish outside source locks; no long critical sections or ordering gaps |
| 7 | Full validation and endurance | BLOCKED | Workflow-equivalent checks and endurance results recorded |
| 8 | Existing PR update | BLOCKED | Existing PR only; Summary/Test coverage/Validation reflect verified results |

## Step 1 — response field inventory

| API / response fields | Current owner/read path | Current status |
|---|---|---|
| Distribution.CacheMemory: ObjectIndexEntries, StripeIndexEntries, VersionIndexEntries, OrphanChunkEntries, StripeLockEntries, CachedChunkCount, CachedChunkBytes | `DistributionCacheContributionChanged` → `distributionCacheContributions` / `distributionCacheAggregate` | Aggregate retained; publisher currently rebuilds one Object contribution by scanning its stripes, versions, chunks, and orphans |
| Distribution.Stripes: ObjectCount, StripeCount, RecoverableStripeCount, UnrecoverableStripeCount, CorruptedStripeCount, RecoverableVersionCount, UnrecoverableVersionCount, IncompleteVersionCount, MissingChunkCount, OrphanChunkCount | `DistributionStripeContributionChanged` → `distributionStripeContributions` / `distributionStripeAggregate` | Aggregate retained; publisher currently rebuilds one Object contribution by scanning stripes and versions |
| Distribution.Operations[13 names]: SuccessCount, FailureCount, TotalDuration, MinDuration, MaxDuration, Recent.{ProcessedCount, SuccessCount, FailureCount, TotalDuration, MinDuration, MaxDuration}; Chunks.{Read,Write,Delete,Preserve,Sync}.{SuccessCount,FailureCount,RecentProcessedCount,RecentSuccessCount,RecentFailureCount}; IntegrityErrorCount, RecoveryCount, RecoveryFailureCount | `DomainOperationCompleted`, `DistributionChunkOperationCompleted`, `DistributionIntegrityErrorObserved`, `DistributionRecoveryCompleted` → domain/chunk/counter state in Inventory | Reducer-backed |
| Distribution.Objects[].{ObjectID,StripeCount,OrphanChunkCount}; Objects[].Stripes[].{StripeID,Version,Layout,ChunkSize,ExpectedChunkCount,PresentChunkCount,RegisteredFileKeys,MissingChunkIndexes,Invalid,Recoverable,Current,Corrupted} | No matching detail event/state; `GetMetrics(IncludeDetails)` reads `objects` and `versions` | NOT reducer-backed; full map traversal |
| Distribution.OrphanChunks[].{DriveIndex,Key}; OrphanChunksByDrive[].{DriveIndex,OrphanChunkCount} | No matching orphan detail/by-drive event/state; `GetMetrics` reads `orphans` | NOT reducer-backed; full map traversal |
| IO.Operations[7 names]: SuccessCount, FailureCount, ReadErrorCount, UniqueReadErrorFileCount, TotalDuration, Recent.{ProcessedCount,SuccessCount,FailureCount,ReadErrorCount,TotalDuration,MaxDuration} | `DomainOperationCompleted` + `IOReadErrorFileObserved` → IO domain state keyed by DriveID/operation | Reducer-backed |
| Orchestration.RuntimeMemory: NamespaceObjectCount, HeaderIndexEntries, DirectoryEntryCount, StripeCacheEntries, StripeCacheLockEntries, StripeCacheDataBytes, ZeroStripeRangeCount, SymlinkTargetBytes, DeletionQueueEntries, CleanupCandidateCount, CleanupCandidateFileCount, CleanupCandidateFileBytes, CleanupCandidateReclaimableBytes, WritebackQueueEntries, ProtectedObjectEntries, InitializationWarnings, RecoverableMissingFiles, UnrecoverableMissingFiles; RecoverableMissingFileCount, UnrecoverableMissingFileCount | Runtime contribution event union + physical inventory event union → runtime/inventory aggregate | Reducer-backed; SummaryOnly reads aggregate |
| Orchestration.CleanupCandidates[].{Method,DriveIndex,FileCount,FileBytes,ReclaimableBytes} | `CleanupCandidateContributionChanged` → retained cleanup candidate snapshot | Reducer-backed; event currently replaces grouped snapshot |
| Orchestration.Operations[name].{SuccessCount,FailureCount,TotalDuration,Recent.{ProcessedCount,SuccessCount,FailureCount,TotalDuration,MaxDuration,ErrorTypes}}; ReadErrors.{OccurrenceCount,UniqueObjectCount,ByObject[].{ObjectID,OccurrenceCount},Recent.{OccurrenceCount,UniqueObjectCount,ErrorTypes}} | `OperationCompleted`, `ReadErrorObserved` → operation/read-error reducer state | Reducer-backed; output copies scale with returned diagnostics |
| Management.Operations[name].{SuccessCount,FailureCount,TotalDuration,Recent.{ProcessedCount,SuccessCount,FailureCount,TotalDuration,MaxDuration}} | `DomainOperationCompleted` → Management domain operation state | Reducer-backed |
| Management.BackgroundWorkers | Management BackgroundDispatcher.Metrics() | Authoritative live worker state; deliberately not a diagnostic reducer aggregate |

## Step 1 — contract and architectural findings

- `Distribution.GetMetrics(SummaryOnly)` reads retained aggregates. Default and detailed requests continue into `mapMu` and traverse `objects`, `versions`, and `orphans`.
- `Distribution.captureObjectMetricsLocked` traverses the selected Object's stripes, versions, chunks, and orphan locations to rebuild replacement contributions. It is called from runtime mutation paths, including lock release hooks; moving Publish outside the lock does not make event creation O(1).
- Distribution's CUE contract currently covers only summary gauges and explicitly permits detail materialization on request. This conflicts with the requested retained-GetMetrics-data boundary and must be revised with the new event/state model.
- Management startup seeds physical FileKey inventory from Distribution detailed GetMetrics before connecting the publisher. This is a startup bootstrap scan, distinct from runtime event creation; its consistency boundary still requires verification.
- Orchestration GetMetrics reads reducer snapshots. Its startup initialization traverses source state by design. Cleanup-candidate events carry grouped per-drive/method snapshots; candidate removal/update consistency requires a separate audit.
- IO GetMetrics reads reducer state. Management BackgroundWorkers is a live authoritative dispatcher snapshot, not a reducer-owned diagnostic counter, and remains an explicit ownership exception.

## Step 2 — Distribution runtime mutation audit

The current whole-Object replacement event is triggered from these mutation families; each must be converted to a bounded delta or a changed-entity event before this step can pass:

- [PASS] Stripe lock reference-count transitions: `lockStripe` first reference and final release (`locks.go`) now publish an absolute per-Object count event. The reducer replaces one map entry and adjusts the aggregate by old/new delta. `lockStripe` no longer calls `captureObjectMetricsLocked`.
- Version lifecycle: partial-version removal, partial-write publication, successful version publication, and Stripe 0 commit selection (`write_stripe.go`, `distribution.go`).
- Physical file lifecycle: cleanup removal, deletion from a Version/current Stripe, orphan removal, and whole-Object physical-data deletion (`cleanup_physical_version.go`, `delete_physical_location.go`, `delete_object_physical_data.go`).
- Read/recovery transitions: corruption, missing/present chunk, unrecoverable/recoverable Version, repair chunk insertion, and corruption clear (`read_stripe.go`).
- Write admission transition: marking a candidate Version unrecoverable (`prepare_write_start.go`).
- Cache eviction: current Stripe and Version chunk payload eviction (`evict_chunk_payload_cache.go`).
- Startup reconstruction and publisher attachment: `New` rebuilds source maps from I/O metadata; `SetMetricsPublisher` currently scans all Object IDs and builds whole-Object contributions. Startup may scan once, but must seed a complete retained reducer snapshot without overlapping runtime mutations.

No runtime mutation family is considered complete merely because its Publish call occurs after `mapMu.Unlock`. Payload construction and reducer application must also be bounded by the changed entity / configured chunk count, not the number of Objects or retained Versions.

### Step 2 sub-item verification — Stripe lock count

- Change: introduced `DistributionStripeLockCountChanged`; first reference and final release publish the Object's current count. Startup publisher attachment seeds pre-existing counts separately from the whole-Object contribution event.
- Reducer: `Inventory` stores one count per Object and updates `Cache.StripeLockEntries` using the old/new difference; it does not iterate other Objects.
- Behavioral checks: while a Stripe lock is held, `GetMetrics(SummaryOnly)` reports one; after release it reports zero. Inventory replacement 1 → 3 → 0 produces 3 → 0 without accumulation drift.
- Validation: `go test ./pkg/metrics ./pkg/distribution -count=1` PASS; `go vet ./pkg/metrics ./pkg/distribution` PASS; `go test -race ./pkg/metrics ./pkg/distribution -count=1` PASS; `gofmt` check PASS; `git diff --check` PASS; `bash spec/check-metrics-links.sh` PASS (17 mutations / 17 event kinds).
- Remaining: all other runtime callsites of `captureObjectMetricsLocked` still traverse source maps. Step 2 remains IN PROGRESS and Step 3 remains BLOCKED. CUE execution is not yet verified because the local `cue` executable is unavailable.


# Required per-function / per-reducer / per-field audit matrices

以下の3表を実装の進捗に合わせて更新する。計算量は平均計算量を基本とし、map は平均 O(1)、slice append は償却 O(1) と明記する。出力をコピーする GetMetrics は O(返却データ量) を別枠で評価する。各項目の PASS はコード確認だけでなく、その性質を守る回帰テストが存在することを条件とする。

## A. Event generation functions — per-function complexity gate

| Layer / function | Event(s) | Current work | Required bound | Status |
|---|---|---|---|---|
| Distribution.captureObjectMetricsLocked | CacheContributionChanged, StripeContributionChanged | Object 内の全 Stripe / Version / Chunk / Orphan を走査し、map を構築 | 通常変更から撤去。changed entity の差分のみ | FAIL |
| Distribution.lockStripe | StripeLockCountChanged | first acquire / final release で Object 単位 count を読む | O(1) | PASS: regression test |
| Distribution.enqueueMetricsEvents | pending event append | event 数に比例する append | per-event amortized O(1)。variadic batch は O(k) | PARTIAL: batch bound unproven |
| Distribution.publishObjectMetrics | pending FIFO drain + Publish | 呼出し時の pending 件数 k を drain | 1 event enqueue per dispatch step O(1); total O(k), never under source lock | PARTIAL: FIFO contention / backlog untested |
| Distribution.recordChunkOperation | DistributionChunkOperationCompleted | fixed event construction + Publish | O(1) | UNVERIFIED |
| Distribution.recordIntegrityError | DistributionIntegrityErrorObserved | fixed event construction + Publish | O(1) | UNVERIFIED |
| Distribution.recordRecovery | DistributionRecoveryCompleted | fixed event construction + Publish | O(1) | UNVERIFIED |
| Distribution.publishPhysicalFileRemoved / delete helpers | PhysicalFileRemoved* | one changed FileKey event | O(1) per FileKey | UNVERIFIED |
| Distribution WriteStripe / ReadStripe mutation sites | PhysicalFileCreated / MissingConfirmed / Restored | fixed event per changed FileKey; ensure no hidden contribution recapture | O(1) per changed FileKey | FAIL while capture remains |
| IO.recordOperation | DomainOperationCompleted | fixed event construction | O(1) | UNVERIFIED |
| IO.recordReadErrorFile | IOReadErrorFileObserved | fixed event construction | O(1) | UNVERIFIED |
| Management.recordOperation | DomainOperationCompleted | fixed event construction | O(1) | UNVERIFIED |
| Management.initializeMetricsQueue | PhysicalFileCreated seed events | scans registered FileKeys at startup | O(n) bootstrap only; no runtime invocation | BOOTSTRAP EXCEPTION; boundary test needed |
| Orchestration.updateRuntimeSource | RuntimeContributionEvent union | keyed source replacement; cleanup candidate copy only for candidate mutation | O(1) except candidate mutation O(g), where g is bounded grouped candidate summary size | PARTIAL |
| Orchestration.runtimeContributionEvent | Runtime contribution event variants | fixed payloads; cleanup candidates converted from grouped snapshot | O(1) for fixed variants; O(g) for cleanup variant | PARTIAL |
| Orchestration.drainRuntimeMetricsEvents | pending FIFO drain + Publish | drains pending events | O(k) total for k queued events; each event step O(1) | PARTIAL |
| Orchestration.recordOperationWithMetadata / recordOperation | OperationCompleted | fixed event construction | O(1) | UNVERIFIED |
| Orchestration.recordReadError | ReadErrorObserved | fixed event construction | O(1) | UNVERIFIED |
| Orchestration.initializeRuntimeMetricSources / captureInitialRuntimeMetricsLocked / captureFileRuntimeMetrics | initial RuntimeContribution seed | scans current namespace/files once | O(n) bootstrap only; must be isolated from runtime mutations | BOOTSTRAP EXCEPTION; consistency gate needed |

### A completion rule for event generation

For every function above, inspect its entire call graph and all callers. Record (1) loops/maps/slices traversed, (2) allocations/copies, (3) lock held during each operation, (4) event payload size, (5) whether cost depends on total Objects / Versions / Chunks / candidates, and (6) the test that bounds it. A fixed number of map lookups or fixed-size fields is O(1); iterating a source map is not O(1) merely because it is per Object.

## B. Reducers — per-handler complexity and retained-state gate

| Reducer / handler | State touched | Current complexity / risk | Required bound | Status |
|---|---|---|---|---|
| Inventory.Apply envelope dispatch | revision + one event handler | type switch, revision checks, one handler | O(1) dispatch + handler | PARTIAL |
| applyRuntimeContributionLocked | source contribution map + fixed RuntimeValues fields + aggregate | one source lookup and fixed-field delta; cleanup snapshot replacement also copies candidate slice | O(1) except cleanup candidate state O(g) | PARTIAL |
| applyOperationEventLocked | operation map + bounded recent ring/deques | keyed update; recent max uses monotonic deque | amortized O(1) | PASS for algorithm; test audit pending |
| applyReadErrorEventLocked | object counters + recent object/type maps + bounded recent window | keyed updates; check recent-window eviction work | amortized O(1) | PARTIAL |
| domainOperationState.apply | domain/name map + recent ring/deques | keyed update; recent extrema deques | amortized O(1) | PASS for algorithm; test audit pending |
| applyDomainOperationLocked | domain/name map | one lookup/update | average O(1) + bounded recent update | PARTIAL |
| applyDistributionChunkLocked | fixed enum-keyed map + bounded recent counters | one operation key | O(1) | UNVERIFIED |
| applyIOReadErrorFileLocked | identity set + drive/operation counters | one FileKey identity insert and keyed counters | average O(1) | UNVERIFIED |
| replaceDistributionCacheContributionLocked | source contribution map + fixed aggregate fields | one source replacement + fixed number of deltas | O(1) | PARTIAL; StripeLockEntries split delta just added |
| replaceDistributionStripeContributionLocked | source contribution map + fixed aggregate fields | one source replacement + fixed number of deltas | O(1) | PARTIAL |
| replaceDistributionStripeLockCountLocked | Object lock-count map + one aggregate field | one map lookup/update + old/new delta | average O(1) | PASS: replacement test |
| Inventory.GetRuntimeAggregate / GetDistributionAggregate | retained aggregate values | copies fixed structs | O(1) | PASS by shape; concurrency test pending |
| Inventory.GetSnapshot | retained operation/read-error/candidate maps and slices | copies all returned diagnostic data | O(output size), acceptable only as detail output | PARTIAL: complexity + independence tests needed |
| Inventory.GetDomainOperations | selected domain/drive operation map | copies selected operation entries | O(returned operations) | PARTIAL |
| EventQueue.Publish | validate event + queue append under q.mu | validation then append; no reducer work | O(event payload validation) + amortized O(1) queue; validation must be bounded | PARTIAL |
| EventQueue.Run | dequeue then Inventory.Apply outside queue lock | per event reducer cost; queue backlog drain total O(k) | O(reducer(event)) per event | PARTIAL |

Reducer verification must inspect helpers called by each handler, not only the handler body. In particular `refreshVersionSummary`, `refreshObjectSummary`, candidate-snapshot copying, and recent-window eviction must be included wherever reachable. Bootstrap `Initialize` / `InitializeRuntimeState` are classified separately from event application.

## C. GetMetrics response parameters — direct reducer connection gate

"Direct" means the field is read from retained reducer state or a bounded projection of it. Reading a source-layer map and recalculating a metric at GetMetrics time is NOT direct. Copying an already-retained detail list is allowed at O(output size), provided the list itself is maintained by events.

| API / response path | Parameter(s) | Current source | Required reducer state / event | Status |
|---|---|---|---|---|
| Distribution default + SummaryOnly | CacheMemory.ObjectIndexEntries, StripeIndexEntries, VersionIndexEntries, OrphanChunkEntries, StripeLockEntries, CachedChunkCount, CachedChunkBytes | Distribution aggregate provider | retained cache aggregate + per-Object contributions + lock-count deltas | PARTIAL: StripeLockEntries fixed; other fields rebuilt by whole-Object scan |
| Distribution default + SummaryOnly | Stripes.ObjectCount, StripeCount, RecoverableStripeCount, UnrecoverableStripeCount, CorruptedStripeCount, RecoverableVersionCount, UnrecoverableVersionCount, IncompleteVersionCount, MissingChunkCount, OrphanChunkCount | Distribution aggregate provider | retained per-Object/per-Stripe/per-Version state and deltas | FAIL: per-Object replacement payload scans source maps |
| Distribution default | OrphanChunksByDrive[].DriveIndex / OrphanChunkCount | `d.orphans` scan in GetMetrics | per-FileKey orphan add/remove reducer state + drive aggregate | FAIL: source map scan |
| Distribution IncludeDetails | Objects[].ObjectID / StripeCount / OrphanChunkCount | union of `d.objects`, `d.versions`, `d.orphans` | retained Object index/detail records | FAIL |
| Distribution IncludeDetails | Objects[].Stripes[].StripeID / Version / Layout / ChunkSize / ExpectedChunkCount / PresentChunkCount / Invalid / Recoverable / Current / Corrupted | `d.versions` + `d.objects` traversal | retained StripeVersion record updated by typed state transition events | FAIL |
| Distribution IncludeDetails | Objects[].Stripes[].RegisteredFileKeys / MissingChunkIndexes | version chunk/missing maps | per-Version FileKey add/remove + missing/restored events | FAIL |
| Distribution IncludeDetails | OrphanChunks[].DriveIndex / Key | `d.orphans` | retained orphan identity records updated by add/remove events | FAIL |
| Distribution | Operations[name].SuccessCount / FailureCount / TotalDuration / MinDuration / MaxDuration / Recent.* | Inventory domain operation snapshot | DomainOperationCompleted → domainOperationState | PASS: reducer-backed |
| Distribution | Chunks.{Read,Write,Delete,Preserve,Sync}.{SuccessCount,FailureCount,RecentProcessedCount,RecentSuccessCount,RecentFailureCount} | Inventory distribution chunk state | DistributionChunkOperationCompleted | PASS: reducer-backed |
| Distribution | IntegrityErrorCount / RecoveryCount / RecoveryFailureCount | Inventory counters | DistributionIntegrityErrorObserved / DistributionRecoveryCompleted | PASS: reducer-backed |
| IO | Operations[Read,Write,Delete,ListChunks,ScanHeaders,Preserve,Sync].{SuccessCount,FailureCount,ReadErrorCount,UniqueReadErrorFileCount,TotalDuration,Recent.*} | Inventory domain operations by drive | DomainOperationCompleted + IOReadErrorFileObserved | PASS: reducer-backed |
| Orchestration | RuntimeMemory.* (all 18 RuntimeMemoryMetrics fields) | RuntimeAggregate / MetricsSnapshot | RuntimeContributionEvent union + physical inventory events | PASS for direct connection; generation/reducer complexity audit pending |
| Orchestration | RecoverableMissingFileCount / UnrecoverableMissingFileCount | RuntimeAggregate | Runtime inventory retained aggregate | PASS: direct aggregate projection |
| Orchestration | CleanupCandidates[].Method / DriveIndex / FileCount / FileBytes / ReclaimableBytes | MetricsSnapshot.CleanupCandidates | CleanupCandidateContributionChanged retained candidate records | PASS: reducer-backed; candidate mutation cost pending |
| Orchestration | Operations[name].SuccessCount / FailureCount / TotalDuration / Recent.* / ErrorTypes | MetricsSnapshot.Operations | OperationCompleted → operation reducer | PASS: reducer-backed |
| Orchestration | ReadErrors.OccurrenceCount / UniqueObjectCount / ByObject[].{ObjectID,OccurrenceCount} / Recent.* | MetricsSnapshot.ReadErrors | ReadErrorObserved → read-error reducer | PASS: reducer-backed; returned detail copy O(output size) |
| Management | Operations[name].SuccessCount / FailureCount / TotalDuration / Recent.* | GetDomainOperations(DomainManagement) | DomainOperationCompleted | PASS: reducer-backed |
| Management | BackgroundWorkers[].* | BackgroundDispatcher.Metrics() | BackgroundDispatcher remains authoritative control/runtime owner | EXPLICIT EXCEPTION: not a diagnostic reducer field |

### C completion rule for response parameters

For every public response field, verify: source of truth, exact reducer field, event kind(s), mutation sites that update it, initialization seed, and GetMetrics read expression. The test must mutate the source, wait for the reducer, and assert the field; for fields that formerly scanned maps, hold the source map lock and prove GetMetrics does not wait on it. IncludeDetails must read retained detail records, not reconstruct them from Distribution maps. `SummaryOnly`, default, and `IncludeDetails` are separate read-path cases.


## D. Follow-up findings that refine the first pass

The initial table's physical-removal helper needs an explicit failure classification: `Distribution.publishPhysicalFileRemoved` currently iterates `version.chunks` to rediscover whether the removed FileKey was missing. Its cost is O(chunks in that Version), so it is NOT O(1). The mutation must carry the missing/present fact at the removal boundary, or the event model must make that fact derivable from the removed entry without scanning.

The reducer's physical inventory event family also needs its helper call graph audited individually:

| Reducer helper | Work | Required bound | Status |
|---|---|---|---|
| applyInventoryEvent | one FileKey transition, then updates version/stripe/object retained summaries | O(1) with respect to total inventory; bounded by configured drive/chunk slots only | PARTIAL: inspect all event branches |
| refreshVersionSummary | iterates a Version's registered and missing FileKeys | O(D) where D is configured drive count; document/verify D bound | PARTIAL |
| applyVersionSummaryDelta / addVersionSummary / removeVersionSummary | fixed summary-field arithmetic | O(1) | UNVERIFIED |
| replaceStripeSummary / removeStripeSummary | one Stripe identity in one Object summary map | average O(1) | UNVERIFIED |
| equalCleanupCandidates | compares complete candidate slices | O(g) | candidate replacement only; must establish bounded g |
| Inventory.GetSnapshot | copies/sorts diagnostic maps and slices | O(returned diagnostics), read-only projection only | PARTIAL; not an event reducer |
| Inventory.GetMetrics | returns precomputed InventoryMetrics struct | O(1) | PASS by implementation |

`updateRuntimeSource` and `runtimeContributionEvent` are not strictly O(1) for cleanup candidate changes: they copy/convert the entire grouped candidate snapshot. The intended bound is O(g), where g is the number of (drive, cleanup method) groups, not raw candidate files. This must be proven by the candidate grouping contract and a test that event size does not grow with candidate file count. If g is not statically/configurably bounded, convert this path to per-group deltas.

The `publishObjectMetrics` and `drainRuntimeMetricsEvents` functions drain the entire currently pending FIFO in one caller. Their total work is O(k) for k pending events; this is acceptable only as a dispatcher responsibility outside source locks. Tests must prove that producers do not wait for Publish and that no state lock is held while the FIFO is drained.

## Step 2 — event-first contract (authoritative design; replaces function-first inventory)

`captureObjectMetricsLocked` はイベント生成関数ではない。Object 全体を再走査して集計済みの置換値を作る旧方式であり、通常の実行経路から完全撤去する。これを含む関数名を「イベント生成関数一覧」に載せて合否判定する方式は採用しない。以下のイベント契約を先に確定し、その後で各状態遷移の実装箇所を発行元として列挙する。

### 2.1 Distribution — required event catalog

| Metric / retained record | Required event fact | Minimum payload (proposed) | Emit at state transition | Reducer effect |
|---|---|---|---|---|
| CacheMemory.ObjectIndexEntries | Object index membership added/removed | ObjectID, present | Object's first/last indexed state transition | one Object membership + aggregate delta |
| CacheMemory.StripeIndexEntries; Stripes.StripeCount | Stripe identity added/removed | ObjectID, StripeID, present | current Stripe creation/removal or first/last Version/orphan reference transition, according to actual ownership semantics | one Stripe identity + aggregate delta |
| CacheMemory.VersionIndexEntries | Version record added/removed | ObjectID, StripeID, Version, present | partial Version insertion/removal and committed Version insertion/replacement | one Version membership + aggregate delta |
| CacheMemory.OrphanChunkEntries; Stripes.OrphanChunkCount; OrphanChunksByDrive; IncludeDetails.OrphanChunks | orphan FileKey added/removed | FileKey, DriveIndex, and any identity fields needed by detail output | exact orphan map insertion/deletion | one orphan record + Object/drive aggregates |
| CacheMemory.CachedChunkCount / CachedChunkBytes | cached payload became resident/absent | FileKey or (ObjectID, StripeID, Version, ChunkIndex), present, byte length | every payload load, replacement, and eviction that changes `location.data` | one payload residency record + count/byte delta |
| CacheMemory.StripeLockEntries | active Stripe lock count changed | ObjectID, absolute count (or signed delta) | first lock acquire / final lock release | one Object lock count + aggregate delta |
| Stripes.ObjectCount | Object became represented/unrepresented in Distribution inventory | ObjectID, present | first/last Stripe, Version, or orphan reference according to defined membership semantics | one Object membership + aggregate delta |
| Stripes.RecoverableStripeCount / UnrecoverableStripeCount / CorruptedStripeCount | selected/current Stripe classification changed | ObjectID, StripeID, current Version, recoverable, corrupted | current Stripe selection, corruption set/clear, recoverability transition, current Stripe removal | replace one retained Stripe classification + aggregate delta |
| Stripes.RecoverableVersionCount / UnrecoverableVersionCount / IncompleteVersionCount / MissingChunkCount | Version classification or missing membership changed | ObjectID, StripeID, Version, method/layout, chunk size, expected count, recoverable/invalid flags, changed missing FileKey/index (or a complete bounded per-Version record for creation) | Version create/remove; missing/present transition; recoverability/invalid transition | update one Version record and its summary; work bounded by configured chunk slots |
| IncludeDetails.Objects[].ObjectID / StripeCount / OrphanChunkCount | Object detail membership/summary changed | ObjectID and relevant membership delta | Object membership and child Stripe/orphan transitions | retain Object detail record; no source-map reads |
| IncludeDetails.Objects[].Stripes[] fields | Stripe-Version detail created/removed/changed | ObjectID, StripeID, Version, Layout, ChunkSize, ExpectedChunkCount, present count, status flags, RegisteredFileKeys, MissingChunkIndexes; use per-FileKey deltas after initial creation | Version insertion/removal, chunk insertion/removal, missing/restored, classification/current-selection changes | retain detail record; per-FileKey updates O(1), initial fixed-layout record O(configured chunk slots) |

Payload policy: runtime events carry facts about one changed identity, never a whole-Object replacement reconstructed by walking source maps. A Version creation event may carry its fixed/configuration-bounded chunk description; subsequent chunk/missing/present changes are individual deltas. Every payload field must be sourced from the mutation boundary while its owning state is known, then published after releasing source locks. Do not infer removed/present/missing state by rescanning sibling chunks.

**Semantics to settle before implementation:** define exactly when Object and Stripe index membership begins/ends (current map membership versus retained Version/orphan references); define whether CachedChunk* counts current Stripe payloads, Version payloads, or both without double-counting; define whether a Stripe is corrupted if any Version is corrupted or only if its selected Version/current record is corrupted. The old `captureObjectMetricsLocked` logic currently encodes these semantics implicitly; preserve or deliberately revise them with tests, not by copying its traversal.

### 2.2 Existing event families — non-Distribution

| Metric | Event fact | Minimum payload | Emission boundary |
|---|---|---|---|
| Orchestration.RuntimeMemory.* | one source contribution field changed | stable source identity + absolute value or signed delta for only the changed field | the owner that mutates namespace/cache/queue/protection/warning state |
| RuntimeMemory missing-file counts | physical FileKey created/removed/missing/restored | FileKey + transition kind; DriveID where required | Distribution/IO physical inventory mutation boundary |
| CleanupCandidates[] | one (DriveIndex, Method) group changed | DriveIndex, Method, FileCount, FileBytes, ReclaimableBytes (or signed field deltas) | cleanup-candidate group membership/size transition; avoid copying all groups per event |
| Orchestration.Operations | one operation completed | operation name, duration, success, error type | operation completion boundary |
| Orchestration.ReadErrors | one read error observed | ObjectID, error type, occurrence delta | read-error observation boundary |
| IO.Operations | one physical IO operation completed | DriveID, operation, duration, success, error/read-error count | IO operation completion boundary |
| IO.UniqueReadErrorFileCount | one failed FileKey first observed for an operation/drive | DriveID, operation, FileKey, occurrence delta | classified read-failure boundary |
| Management.Operations | one management operation completed | operation name, duration, success, error type | management operation completion boundary |
| Distribution.Operations / Chunks / Integrity / Recovery | operation/chunk action/error/recovery outcome observed | operation identity + duration/result or count delta | corresponding Distribution operation completion / integrity / recovery boundary |

### 2.3 Derive the producer inventory from the catalog

For each row above, enumerate every state transition and its concrete mutation site (function + branch), then record the emitted event type and payload fields. A single function may emit multiple event facts; one event type may have multiple producer sites. Startup seeding is a separate producer class and must have an explicit quiescence/consistency boundary. Only after this mapping exists can the list be called the event-generation-function inventory.

The previous section `A. Event generation functions — per-function complexity gate` is a preliminary legacy inventory only. Its rows such as `captureObjectMetricsLocked` are not acceptable producer candidates; replace it with the derived transition-to-producer matrix. The complexity gate applies to each producer site after this derivation: event construction O(1) per changed identity, or O(C) only where C is a fixed configured chunk/layout bound; no iteration over all Objects, Versions, Orphans, or unrelated candidates.
