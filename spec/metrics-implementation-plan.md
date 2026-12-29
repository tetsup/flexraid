# Metrics Reducer implementation plan

この文書を実装工程のチェックリストとして維持する。各工程は完了条件をすべて満たした場合だけ完了にする。

> **Current status reconciliation (2026-12-28):** The Progress table and early Step 1/2 paragraphs below are historical checkpoints from before the latest migrations; do not treat their old `IN PROGRESS` / `BLOCKED` statements as current. Orchestration Runtime live producers now use identity/source facts (`RuntimeContribution` is bootstrap-only); Distribution Stripe classification is reducer-derived from selected-Version / Stripe-owned facts; ZeroStripeRange emits explicit remove/add facts at successful mutation boundaries; pre-publisher Integrity observations remain individual FIFO events; Management reads reducer-owned cross-drive I/O aggregates; and Inspect copies per-drive orphan summary counts once. Current detailed evidence is in `spec/metrics-dependency-graph.md` and `spec/metrics-event-producer-inventory.md`. The latest contract gates are 320 CUE cases and 20 mutation / 40 event-kind traceability links. Device / Capacity / LogicalCapacity / DriveControlState / BackgroundWorker / Namespace reference events and command projections have been added. Go / race / vet / Gizmo / Python / build / CUE gates pass; FUSE / POSIX integration and Endurance remain unrun because `/dev/fuse` is unavailable in this environment.

## Progress

| Step | Scope | Status | Gate |
|---:|---|---|---|
| 1 | Event producer callsite inventory and contract audit | PASS for catalogued producers | Distribution and Orchestration state-fact / operation / integrity producer families have mutation, payload, reducer, bootstrap, and test mappings; Management projection regressions are included. |
| 2 | Distribution event creation O(1) | IN PROGRESS | No full Object/Stripe/Version/Chunk traversal or unbounded copy on runtime mutation |
| 3 | Reducer delta application O(1) | BLOCKED | Runtime event apply touches only affected keys and bounded aggregates |
| 4 | GetMetrics reducer-only reads | PASS for diagnostic aggregates/details | Diagnostic summaries and details plus Status / Inspect reference state use retained reducer values. Worker, Device, Capacity, DriveControlState and Namespace facts are event-maintained; Management / Dispatcher retain control authority only. |
| 5 | CUE/type/event/test traceability | PASS | `bash spec/test.sh`: 320 passed / 0 failed; `bash spec/check-metrics-links.sh`: 20 mutations / 40 event kinds linked; Go regression coverage maps the latest reducer/projection changes. |
| 6 | Locking and concurrency | PARTIAL | New Device / Worker / DriveControl / Namespace producers publish after owner locks; IO and Dispatcher lock-release tests pass, selected package race tests and Scheduler race x10 pass. A complete all-producer ordering audit remains tracked. |
| 7 | Full validation and endurance | PARTIAL | `go test ./...`, `go vet ./...`, selected race suites, Scheduler race x10, Gizmo, Python benchmark tests, both builds, CUE 320 cases, and 20 / 40 traceability pass. FUSE / POSIX integration and Endurance were not run because `/dev/fuse` is unavailable in this environment. |
| 8 | Existing PR update | BLOCKED | Existing PR only; Summary/Test coverage/Validation reflect verified results |

## Step 1 — response field inventory and contract audit

### Checklist (each item is independently gated)

| Check | Result | Evidence / remaining gap |
|---|---|---|
| 1.1 Enumerate every public GetMetrics response field in Distribution, IO, Orchestration, and Management | [PASS] | Compared the response structs in `pkg/distribution/metrics.go`, `pkg/io/metrics.go`, `pkg/orchestration/metrics.go`, and `pkg/management/metrics.go` with their GetMetrics implementations. Field groups are inventoried below. |
| 1.2 Identify the authoritative owner and current read path for every field | [PASS] | Inventory below distinguishes reducer snapshot, source-map detail scan, and live Management dispatcher state. |
| 1.3 Enumerate every event-add helper caller and map it to the state mutation | [PASS for catalogued producer families] | Distribution Version / Stripe / Orphan / Cache / Integrity and Orchestration Runtime identity facts, plus all catalogued Operation / ReadError producers, are mapped in the producer inventory. The recent Integrity FIFO and ZeroStripeRange mutation-boundary tests are linked. |
| 1.4 Verify GetMetrics reads against the intended reducer-only boundary | [PASS for diagnostic fields] | Distribution and Orchestration read reducer-retained state. Management reads reducer-owned cross-drive I/O and physical Capacity aggregates plus reducer-retained Worker / Device / DriveControlState / LogicalCapacity projection / Namespace references; source layers retain control authority. |
| 1.5 Verify CUE contract matches the intended response/read ownership | [PASS for audited fields] | CUE models reducer-retained Distribution detail, Stripe classification source facts, individual Integrity FIFO handoff, cross-drive I/O aggregate invariants, and single-source Management orphan projection. |
| 1.6 Record intentional live-state exceptions and bootstrap-only scans | [PASS] | Dispatcher remains authoritative for execution control. BackgroundWorker / Device / Capacity / DriveControlState / Namespace monitoring references are event-maintained in Metrics; bootstrap snapshots are distinguished from runtime mutation paths. |
| 1.7 Reconcile every producer callsite with Go event types, reducer state, CUE definitions, and tests | [PASS for catalogued paths] | `spec/check-metrics-links.sh` enforces implementation/test links for all mutation IDs and event kinds; focused Go tests cover the latest source-fact and Management projection semantics. |

### Response field inventory

| API / response fields | Authoritative owner and current read path | Event / reducer-state status |
|---|---|---|
| Distribution.CacheMemory: ObjectIndexEntries, StripeIndexEntries, VersionIndexEntries, OrphanChunkEntries, StripeLockEntries, CachedChunkCount, CachedChunkBytes | Distribution source maps are authoritative; `GetMetrics` reads `GetDistributionMetrics` reducer snapshot | Object/current-Stripe/Version membership, orphan membership, Stripe-lock count, and cache residency use reducer identity facts. Cache payload insertion has no current runtime source mutation; bootstrap / eviction / removal are connected. |
| Distribution.Stripes: ObjectCount, StripeCount, RecoverableStripeCount, UnrecoverableStripeCount, CorruptedStripeCount, RecoverableVersionCount, UnrecoverableVersionCount, IncompleteVersionCount, MissingChunkCount, OrphanChunkCount | `GetDistributionMetrics` reducer snapshot | All fields are reducer-owned and updated from Object / Stripe / Version / Orphan identity and classification events. |
| Distribution.Operations, Chunks, IntegrityErrorCount, RecoveryCount, RecoveryFailureCount | `GetDistributionMetrics` reducer snapshot | `DomainOperationCompleted`, `DistributionChunkOperationCompleted`, `DistributionIntegrityErrorObserved`, `DistributionRecoveryCompleted`; reducer-backed. |
| Distribution.Objects[].{ObjectID,StripeCount,OrphanChunkCount}; Objects[].Stripes[].{StripeID,Version,Layout,ChunkSize,ExpectedChunkCount,PresentChunkCount,RegisteredFileKeys,MissingChunkIndexes,Invalid,Recoverable,Current,Corrupted} | `Metrics.GetMetrics(Inspect)` reads `Inventory.GetDistributionDetails` | Reducer retains per-Version metadata, chunk keys, missing indexes, current selection and classification. |
| Distribution.OrphanChunks[].{DriveIndex,Key}; OrphanChunksByDrive[].{DriveIndex,OrphanChunkCount} | `Metrics.GetMetrics(Inspect)` reads orphan records and counts from `DistributionOrphanChanged` reducer state | Reducer-backed; details and per-Drive counts retained. |
| IO.Operations[7 names] and all cumulative/recent fields | Metrics command snapshot reads reducer domain operations keyed by DriveID/operation | `DomainOperationCompleted` + `IOReadErrorFileObserved`; reducer-backed. |
| Orchestration.RuntimeMemory and RecoverableMissingFileCount / UnrecoverableMissingFileCount | Metrics command snapshot reads Runtime/physical Inventory reducer snapshots | Runtime contribution event union + physical inventory event union; reducer-backed. |
| Orchestration.CleanupCandidates[] | Metrics command snapshot reads retained cleanup-candidate reducer snapshot | `OrchestrationCleanupCandidateFileChanged{FileKey, DriveIndex, Method, SizeBytes, Present, Revision}`; reducer maintains identity, reverse, and group indexes with per-key revision. |
| Orchestration.Operations and ReadErrors, including ByObject and recent error types | Metrics command snapshot reads reducer operation/read-error snapshots | `OperationCompleted`, `ReadErrorObserved`; reducer-backed; returned detail copy is proportional to returned data. |
| Management.Operations | Management `GetMetrics` reads reducer domain operations | `DomainOperationCompleted`; reducer-backed. |
| Management.BackgroundWorkers | Metrics `BackgroundWorkerStateChanged` reducer state | Dispatcher remains authoritative for control; Management projects the reducer-retained reference snapshot. |

### Contract and architectural findings

- Distribution summary and Inspect detail projections both read retained reducer state. No Metrics read path traverses `d.objects` or `d.versions`.
- `captureObjectMetricsLocked` and its replacement event have been deleted. Runtime Distribution events now carry per-Version / per-Chunk / per-Stripe source facts.
- `spec/metrics_domains.cue` defines reducer-owned summary gauges and retained detail state. Management projection contracts explicitly prohibit recomputing I/O totals or adding orphan detail rows to the per-drive summary.
- Management startup seeds physical FileKey inventory from Distribution detailed metrics before connecting the publisher. This is a bootstrap scan, not a runtime event path; revision/locking consistency remains to be verified.
- Management command snapshots read reducer snapshots through Metrics.GetMetrics. Startup initialization scans source state by design. Cleanup-candidate events carry grouped per-drive/method snapshots; candidate update/removal consistency and copy bounds remain separate checks.
- IO publishes operation facts; Metrics command snapshots read reducer state. BackgroundDispatcher remains authoritative for control, while Status / Inspect reference fields are reducer-retained and event-maintained.

**Step 1 verdict: PASS for the catalogued response and producer contracts.** Distribution no longer uses `captureObjectMetricsLocked` or `DistributionStripeContributionChanged`. Version / Chunk / Missing / classification / selection / Orphan / Cache facts are emitted separately and reduced into retained per-identity state. Stripe classification is derived by joining selected-Version and Stripe-owned facts. Bootstrap seeds the same state; early IntegrityError observations remain individual FIFO facts until publisher attachment; ZeroStripeRange producers emit explicit identity removal/addition at mutation commit boundaries; Inspect detail projection reads reducer state. IO / Management / Orchestration Operation and ReadError wrappers are audited. RuntimeContribution is bootstrap-only.

## Step 2 — Distribution runtime mutation audit

Historical migration families below are now connected to per-identity fact events; this list records the mutation owners that were audited:

- [PASS] Stripe lock reference-count transitions: `lockStripe` first reference and final release (`locks.go`) now publish an absolute per-Object count event. The reducer replaces one map entry and adjusts the aggregate by old/new delta. `lockStripe` no longer calls `captureObjectMetricsLocked`.
- Version lifecycle: partial-version removal, partial-write publication, successful version publication, and Stripe 0 commit selection (`write_stripe.go`, `distribution.go`).
- Physical file lifecycle: cleanup removal, deletion from a Version/current Stripe, orphan removal, and whole-Object physical-data deletion (`cleanup_physical_version.go`, `delete_physical_location.go`, `delete_object_physical_data.go`).
- Read/recovery transitions: corruption, missing/present chunk, unrecoverable/recoverable Version, repair chunk insertion, and corruption clear (`read_stripe.go`).
- Write admission transition: marking a candidate Version unrecoverable (`prepare_write_start.go`).
- Cache eviction: current Stripe and Version chunk payload eviction (`evict_chunk_payload_cache.go`).
- Startup reconstruction and publisher attachment: `New` rebuilds source maps from I/O metadata; `SetMetricsPublisher` scans existing maps only for bootstrap and emits per-identity facts (Version / Chunk / Missing / Current Stripe / Object / Orphan / Cache / lock). It does not build whole-Object contributions. Runtime mutation remains separate.

No runtime mutation family is considered complete merely because its Publish call occurs after `mapMu.Unlock`. Payload construction and reducer application must also be bounded by the changed entity / configured chunk count, not the number of Objects or retained Versions.

### Step 2 sub-item verification — Stripe lock count

- Change: introduced `DistributionStripeLockCountChanged`; first reference and final release publish the Object's current count. Startup publisher attachment seeds pre-existing counts as identity facts; no whole-Object contribution event remains.
- Reducer: `Inventory` stores one count per Object and updates `Cache.StripeLockEntries` using the old/new difference; it does not iterate other Objects.
- Behavioral checks: while a Stripe lock is held, `GetMetrics(SummaryOnly)` reports one; after release it reports zero. Inventory replacement 1 → 3 → 0 produces 3 → 0 without accumulation drift.
- Validation: `go test ./pkg/metrics ./pkg/distribution -count=1` PASS; `go vet ./pkg/metrics ./pkg/distribution` PASS; `go test -race ./pkg/metrics ./pkg/distribution -count=1` PASS; `gofmt` check PASS; `git diff --check` PASS; `bash spec/check-metrics-links.sh` PASS (17 mutations / 17 event kinds).
- Distribution summary/detail producer path and Orchestration RuntimeMemory source-fact migration are complete for the catalogued fields. Stripe Cache, ZeroStripeRange and CleanupCandidate producers no longer calculate aggregate or old/new set-diff payloads. Remaining Step 2/3 work is the broader complexity/locking gate, not an outstanding RuntimeContribution migration.

### Step 2 sub-item implementation — orphan detail and Drive counts

- Event: `DistributionOrphanChanged(FileKey, DriveIndex, Present)` is emitted when `SetMetricsPublisher` seeds the startup orphan inventory and when physical deletion / cleanup / Object deletion removes an orphan entry.
- Reducer: retains `(DriveIndex, FileKey)` membership and per-Drive counts. Duplicate add/remove events are accepted as no-op transitions without count drift. Detail reads copy only the retained orphan records; summary reads copy only the per-Drive count list.
- GetMetrics: summary, orphan details, and Object/Stripe/Version detail all read reducer-retained state; source-map traversal has been removed.
- `CacheMemory.OrphanChunkEntries`, `Stripes.OrphanChunkCount`, `Stripes.ObjectCount`, and `StripeCount` update from Orphan / Object / Current Stripe / Version identity facts; per-Object detail counts are projected from retained identities.
- Validation: `go test ./pkg/metrics ./pkg/distribution -count=1` PASS; `go test -race ./pkg/metrics ./pkg/distribution -count=1` PASS; `go vet ./pkg/metrics ./pkg/distribution` PASS; `CUE_BIN=/workspace/.bin/cue bash spec/test.sh` PASS (281 passed, 0 failed); `git diff --check` PASS.
- Scope boundary: orphan details, Drive counts, `CacheMemory.OrphanChunkEntries`, and `Stripes.OrphanChunkCount` are now reducer-backed.

### Step 2 sub-item implementation — current Object / Stripe index membership

- Events: `DistributionObjectIndexChanged(ObjectID, Present)` tracks `d.objects` key membership; `DistributionCurrentStripeChanged(ObjectID, StripeID, Present)` tracks each current Stripe map entry. Empty `d.objects[ObjectID]` maps are removed when the last current Stripe is deleted; the Object index removal event is emitted at that mutation boundary.
- Reducer: retains Object membership and current Stripe identities; ObjectIndexEntries and StripeIndexEntries update by one membership transition. Duplicate transitions are no-ops.
- Producers: publisher bootstrap seeds both sets; selection rebuild, Stripe selection, commit selection, final-Stripe physical deletion, and Object deletion emit events at their actual map transitions. Empty Object maps are removed rather than retained.
- Result: Object / Stripe / Version index counts, cache residency, Version/Stripe classifications, and Object/Stripe/Version details are reducer-backed. Cache payload insertion has no runtime source mutation in the current Distribution implementation; bootstrap and eviction/removal transitions are covered.
- Validation: focused Go / race / vet, CUE, and metrics traceability checks PASS. Tests cover WriteStripeSet bootstrap seeding, Object deletion, final-current-Stripe deletion, runtime Stripe selection, and reducer event transitions.

### Step 2 sub-item — cache eviction emits per-slot deltas

- Change: remove the post-eviction union-of-Object scan and `captureObjectMetricsLocked` calls. The eviction loop already emits one removal event for each current-Stripe and Version payload slot it actually clears.
- Behavioral check: `TestEvictChunkPayloadCacheClearsStripeAndVersionPayloads` seeds both slot classes, checks the retained count/byte totals, runs the real eviction API, then verifies both the source maps and reducer aggregate reach zero.
- Complexity: event construction is O(1) per changed slot; the explicit eviction operation remains O(number of resident slots) because it must visit and clear those slots. It no longer performs a second Object-wide metrics reconstruction.
- Validation: focused `go test` PASS; `go test -race ./pkg/distribution -run '^TestEvictChunkPayloadCacheClearsStripeAndVersionPayloads$' -count=1` PASS; `go vet ./pkg/metrics ./pkg/distribution` PASS; `git diff --check` PASS. CUE and event-link checks were run immediately before this isolated Go change and remain applicable; the full suite will be rerun after the next event-family migration.

### Step 2 / 5 sub-item — restore event-kind test traceability

- Change: add explicit Go test links for the five newly introduced Distribution event kinds and remove the stale link for the retired whole-cache replacement event.
- Validation: `bash spec/check-metrics-links.sh` PASS (17 mutations / 21 event kinds); CUE suite PASS (283 passed, 0 failed); focused Go tests, race tests, vet, and `git diff --check` PASS.
- Scope boundary: this gate proves that declared mutation/event IDs have matching Go implementation and test annotations. It does not prove every runtime mutation path emits the event or that the reducer preserves every response field; those remain Step 2–4 acceptance criteria.


# Required per-function / per-reducer / per-field audit matrices

以下の3表を実装の進捗に合わせて更新する。計算量は平均計算量を基本とし、map は平均 O(1)、slice append は償却 O(1) と明記する。出力をコピーする GetMetrics は O(返却データ量) を別枠で評価する。各項目の PASS はコード確認だけでなく、その性質を守る回帰テストが存在することを条件とする。

## A. Event generation functions — per-function complexity gate

| Layer / function | Event(s) | Current work | Required bound | Status |
|---|---|---|---|---|
| Distribution.captureObjectMetricsLocked | 旧 Cache/Stripe contribution replacement | Object 全体を走査していた旧 producer | 関数・イベント・reducer handler を撤去し per-identity fact event に移行 | PASS |
| Distribution.lockStripe | StripeLockCountChanged | first acquire / final release で Object 単位 count を読む | O(1) | PASS: regression test |
| Distribution.enqueueMetricsEvents | pending event append | event 数に比例する append | per-event amortized O(1)。variadic batch は O(k) | PARTIAL: batch bound unproven |
| Distribution.publishObjectMetrics | pending FIFO drain + Publish | 呼出し時の pending 件数 k を drain | 1 event enqueue per dispatch step O(1); total O(k), never under source lock | PARTIAL: FIFO contention / backlog untested |
| Distribution.recordChunkOperation | DistributionChunkOperationCompleted | fixed event construction + Publish | O(1) | UNVERIFIED |
| Distribution.recordIntegrityError | payload-free DistributionIntegrityErrorObserved fact | append one fact to pending FIFO; dispatch when Publisher is connected | O(1) | PASS: pre-publisher observations remain individual facts and are dispatched after connection |
| Distribution.recordRecovery | DistributionRecoveryCompleted | fixed event construction + Publish | O(1) | UNVERIFIED |
| Distribution.publishPhysicalFileRemoved / delete helpers | PhysicalFileRemoved* | one changed FileKey event | O(1) per FileKey | UNVERIFIED |
| Distribution WriteStripe / ReadStripe mutation sites | PhysicalFileCreated / MissingConfirmed / Restored | fixed event per changed FileKey; ensure no hidden contribution recapture | O(1) per changed FileKey | FAIL while capture remains |
| IO.recordOperation | DomainOperationCompleted | fixed event construction | O(1) | UNVERIFIED |
| IO.recordReadErrorFile | IOReadErrorFileObserved | fixed event construction | O(1) | UNVERIFIED |
| Management.recordOperation | DomainOperationCompleted | fixed event construction | O(1) | UNVERIFIED |
| Management.initializeMetricsQueue | PhysicalFileCreated seed events | scans registered FileKeys at startup | O(n) bootstrap only; no runtime invocation | BOOTSTRAP EXCEPTION; boundary test needed |
| Orchestration.refreshCleanupCandidatesForObjectLocked | FileKey identity facts | one Object's physical Version inventory, stripe groups, and old/new candidate identities are reconciled; bootstrap / permission-generation changes are explicit all-Object snapshots | O(V_object + S_object log S_object + C_old + C_new); no global candidate queue rebuild | PASS |
| Orchestration.cleanupPhysicalVersions | bounded Cleanup candidate selection | snapshots Object IDs from the Object reverse index, then snapshots and sorts only the selected Object's FileKeys | O(N_candidateObjects log N_candidateObjects + C_selectedObject log C_selectedObject) per safe-unit selection; avoids sorting all C FileKeys per unit | PASS |
| Orchestration runtime source facts | typed Object / Stripe Cache / lock / queue / range / cleanup identities | fixed identity payload; aggregate counts and bytes derived by Reducer | O(1) per identity mutation | PASS |
| Orchestration.drainRuntimeMetricsEvents | pending FIFO drain + Publish | drains pending events | O(k) total for k queued events; each event step O(1) | PARTIAL |
| Orchestration.recordOperationWithMetadata / recordOperation | OperationCompleted | fixed event construction | O(1) | UNVERIFIED |
| Orchestration.recordReadError | ReadErrorObserved | fixed event construction | O(1) | UNVERIFIED |
| Orchestration.initializeRuntimeMetricSources / initializeCleanupCandidateQueue | initial RuntimeContribution seed | scans current Objects and each Object's physical Version inventory once; sorts Object IDs and final candidate identities for deterministic bootstrap. Policy-generation changes reconcile each Object explicitly | O(N log N + Σ(V_o + S_o log S_o) + C log C) bootstrap; explicit O(Σ(V_o + S_o log S_o + C_o)) policy refresh | BOOTSTRAP EXCEPTION |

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
| Distribution cache identity handlers | cache identity maps + fixed aggregate fields | one changed Object / Stripe / Version / Orphan / cache slot plus bounded parent deltas | average O(1) per identity | PASS for Distribution path; cross-domain test audit pending |
| applyDistributionVersionStateLocked / ChunkLocked / MissingLocked / ClassificationLocked / StripeStateLocked | per-Version / per-Stripe retained maps and summaries | one changed identity plus bounded configured-chunk work for metadata replacement | O(1) per fact; O(configured chunks) only for one Version metadata snapshot | PASS for Distribution path |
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
| Distribution default + SummaryOnly | CacheMemory.ObjectIndexEntries, StripeIndexEntries, VersionIndexEntries, OrphanChunkEntries, StripeLockEntries, CachedChunkCount, CachedChunkBytes | Inventory Distribution aggregate | retained identity/cache aggregates + Stripe lock count deltas | PASS: event-backed; cache count remains zero while no runtime payload insertion exists |
| Distribution default + SummaryOnly | Stripes.ObjectCount, StripeCount, RecoverableStripeCount, UnrecoverableStripeCount, CorruptedStripeCount, RecoverableVersionCount, UnrecoverableVersionCount, IncompleteVersionCount, MissingChunkCount, OrphanChunkCount | Inventory Distribution aggregate | retained per-Object/per-Stripe/per-Version state and deltas | PASS: identity facts and classification events |
| Distribution default | OrphanChunksByDrive[].DriveIndex / OrphanChunkCount | Inventory orphan drive aggregate | per-FileKey orphan add/remove reducer state + drive aggregate | PASS: New bootstrap + cleanup/delete removal events |
| Management Inspect Distribution details | Objects[].ObjectID / StripeCount / OrphanChunkCount | reducer retained version/current/orphan identity sets | retained Object index/detail records | PASS |
| Management Inspect Distribution details | Objects[].Stripes[].StripeID / Version / Layout / ChunkSize / ExpectedChunkCount / PresentChunkCount / Invalid / Recoverable / Current / Corrupted | `Inventory.GetDistributionDetails` retained per-Version / per-Stripe state | typed Version / Chunk / Missing / classification events | PASS |
| Management Inspect Distribution details | Objects[].Stripes[].RegisteredFileKeys / MissingChunkIndexes | Inventory retained Version chunk/missing identities | per-Version FileKey add/remove + missing/restored events | PASS |
| Management Inspect Distribution details | OrphanChunks[].DriveIndex / Key | Inventory retained orphan identity records | add/remove events + New bootstrap seed | PASS |
| Distribution | Operations[name].SuccessCount / FailureCount / TotalDuration / MinDuration / MaxDuration / Recent.* | Inventory domain operation snapshot | DomainOperationCompleted → domainOperationState | PASS: reducer-backed |
| Distribution | Chunks.{Read,Write,Delete,Preserve,Sync}.{SuccessCount,FailureCount,RecentProcessedCount,RecentSuccessCount,RecentFailureCount} | Inventory distribution chunk state | DistributionChunkOperationCompleted | PASS: reducer-backed |
| Distribution | IntegrityErrorCount / RecoveryCount / RecoveryFailureCount | Inventory counters | One payload-free DistributionIntegrityErrorObserved per integrity observation / DistributionRecoveryCompleted | PASS: reducer increments once per accepted integrity fact; startup pending FIFO retains each event separately |
| IO | Operations[Read,Write,Delete,ListChunks,ScanHeaders,Preserve,Sync].{SuccessCount,FailureCount,ReadErrorCount,UniqueReadErrorFileCount,TotalDuration,Recent.*} | Inventory domain operations by drive | DomainOperationCompleted + IOReadErrorFileObserved | PASS: reducer-backed |
| Orchestration | RuntimeMemory.* (all 18 RuntimeMemoryMetrics fields) | RuntimeAggregate / MetricsSnapshot | Orchestration source identity facts + physical inventory events | PASS: bootstrap-only RuntimeContribution; runtime mutations use identity facts; per-identity revision and cascade tests |
| Orchestration | RecoverableMissingFileCount / UnrecoverableMissingFileCount | RuntimeAggregate | Runtime inventory retained aggregate | PASS: direct aggregate projection |
| Orchestration | CleanupCandidates[].Method / DriveIndex / FileCount / FileBytes / ReclaimableBytes | MetricsSnapshot.CleanupCandidates | OrchestrationCleanupCandidateFileChanged FileKey identity facts | PASS: per-Object producer reconciliation, reducer group/index and per-key revision; no routine global rebuild |
| Orchestration | Operations[name].SuccessCount / FailureCount / TotalDuration / Recent.* / ErrorTypes | MetricsSnapshot.Operations | OperationCompleted → operation reducer | PASS: reducer-backed |
| Orchestration | ReadErrors.OccurrenceCount / UniqueObjectCount / ByObject[].{ObjectID,OccurrenceCount} / Recent.* | MetricsSnapshot.ReadErrors | ReadErrorObserved → read-error reducer | PASS: reducer-backed; returned detail copy O(output size) |
| Management | Operations[name].SuccessCount / FailureCount / TotalDuration / Recent.* | GetDomainOperations(DomainManagement) | DomainOperationCompleted | PASS: reducer-backed |
| Management | BackgroundWorkers[].* | Metrics `backgroundWorkerStates` | `BackgroundWorkerStateChanged` from Dispatcher Register / priority transition / RunUnit completion | Dispatcher remains control authority; Metrics owns monitoring reference state |

### C completion rule for response parameters

For every public response field, verify: source of truth, exact reducer field, event kind(s), mutation sites that update it, initialization seed, and Management command projection expression. The test must mutate the source, wait for the reducer, and assert the field; for fields that formerly scanned maps, hold the source map lock and prove GetMetrics does not wait on it. Inspect must read retained detail records, not reconstruct them from Distribution maps. `GetStatus`, `GetDetailedStatus`, and `Inspect` are separate read-path cases.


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

Orchestration runtime mutations no longer use `updateRuntimeSource` or `runtimeContributionEvent`. `RuntimeContribution` remains only as a one-time bootstrap container; live changes publish source identity facts. Stripe Cache entry / lock events carry `(ObjectID, StripeID)` membership and revision rather than producer-computed aggregate counts. Lock-set revision is assigned under the lock-set mutex; the immutable fact is appended to the Object lock group batch after that mutex unlocks, and FIFO enqueue occurs only after the Object lock group releases. Per-identity revisions reject callback batches that arrive out of order.

The `publishObjectMetrics` and `drainRuntimeMetricsEvents` functions drain the entire currently pending FIFO in one caller. Their total work is O(k) for k pending events; this is acceptable only as a dispatcher responsibility outside source locks. Tests must prove that producers do not wait for Publish and that no state lock is held while the FIFO is drained.

## Step 2 — event-first contract (authoritative design; replaces function-first inventory)

`captureObjectMetricsLocked` はイベント生成関数ではない。Object 全体を再走査して集計済みの置換値を作る旧方式であり、通常の実行経路から完全撤去する。これを含む関数名を「イベント生成関数一覧」に載せて合否判定する方式は採用しない。以下のイベント契約を先に確定し、その後で各状態遷移の実装箇所を発行元として列挙する。

### 2.1 Distribution — required event catalog

| Metric / retained record | Required event fact | Minimum payload (proposed) | Emit at state transition | Reducer effect |
|---|---|---|---|---|
| CacheMemory.ObjectIndexEntries | Object index membership added/removed | ObjectID, present | Object's first/last indexed state transition | one Object membership + aggregate delta |
| CacheMemory.StripeIndexEntries; Stripes.StripeCount | Stripe identity added/removed | ObjectID, StripeID, present | current Stripe creation/removal or first/last Version/orphan reference transition, according to actual ownership semantics | one Stripe identity + aggregate delta |
| CacheMemory.VersionIndexEntries | Version record added/removed | ObjectID, StripeID, Version, present | partial Version insertion/removal and committed Version insertion/replacement | one Version membership + aggregate delta |
| CacheMemory.OrphanChunkEntries; Stripes.OrphanChunkCount; OrphanChunksByDrive; Inspect.Distribution.OrphanChunks | orphan FileKey added/removed | FileKey, DriveIndex, and any identity fields needed by detail output | exact orphan map insertion/deletion | one orphan record + Object/drive aggregates |
| CacheMemory.CachedChunkCount / CachedChunkBytes | cached payload became resident/absent | FileKey or (ObjectID, StripeID, Version, ChunkIndex), present, byte length | every payload load, replacement, and eviction that changes `location.data` | one payload residency record + count/byte delta |
| CacheMemory.StripeLockEntries | active Stripe lock count changed | ObjectID, absolute count (or signed delta) | first lock acquire / final lock release | one Object lock count + aggregate delta |
| Stripes.ObjectCount | Object became represented/unrepresented in Distribution inventory | ObjectID, present | first/last Stripe, Version, or orphan reference according to defined membership semantics | one Object membership + aggregate delta |
| Stripes.RecoverableStripeCount / UnrecoverableStripeCount / CorruptedStripeCount | selected Stripe identity / Stripe-owned corruption fact, joined with Version source facts | ObjectID, StripeID, selected Version identity, Stripe-owned corrupted fact | current Stripe selection/removal and corruption set/clear; Version classification changes update the selected Stripe contribution inside the Reducer | replace one retained Stripe source fact + O(1) Version identity join + aggregate delta |
| Stripes.RecoverableVersionCount / UnrecoverableVersionCount / IncompleteVersionCount / MissingChunkCount | Version classification or missing membership changed | ObjectID, StripeID, Version, method/layout, chunk size, expected count, recoverable/invalid flags, changed missing FileKey/index (or a complete bounded per-Version record for creation) | Version create/remove; missing/present transition; recoverability/invalid transition | update one Version record and its summary; work bounded by configured chunk slots |
| Inspect.Distribution.Objects[].ObjectID / StripeCount / OrphanChunkCount | Object detail membership/summary changed | ObjectID and relevant membership delta | Object membership and child Stripe/orphan transitions | retain Object detail record; no source-map reads |
| Inspect.Distribution.Objects[].Stripes[] fields | Stripe-Version detail created/removed/changed | ObjectID, StripeID, Version, Layout, ChunkSize, ExpectedChunkCount, present count, status flags, RegisteredFileKeys, MissingChunkIndexes; use per-FileKey deltas after initial creation | Version insertion/removal, chunk insertion/removal, missing/restored, classification/current-selection changes | retain detail record; per-FileKey updates O(1), initial fixed-layout record O(configured chunk slots) |

Payload policy: runtime events carry facts about one changed identity, never a whole-Object replacement reconstructed by walking source maps. A Version creation event may carry its fixed/configuration-bounded chunk description; subsequent chunk/missing/present changes are individual deltas. Every payload field must be sourced from the mutation boundary while its owning state is known, then published after releasing source locks. Do not infer removed/present/missing state by rescanning sibling chunks.

**Semantics now encoded in reducer and tests:** Object / Stripe membership uses source-reference unions; CachedChunk* counts current-Stripe and Version-map slots independently; Stripe classification is derived in the Reducer by joining selected Version identity and Version Invalid/Recoverable facts with the Stripe-owned Corrupted fact. Version-only classification changes update a selected Stripe contribution without a second Stripe event. Only current Stripe identities contribute to the three Stripe classification counters. The old `captureObjectMetricsLocked` implementation has been removed.

### 2.2 Existing event families — non-Distribution

| Metric | Event fact | Minimum payload | Emission boundary |
|---|---|---|---|
| Orchestration.RuntimeMemory.* | one source contribution field changed | stable source identity + absolute value or signed delta for only the changed field | the owner that mutates namespace/cache/queue/protection/warning state |
| RuntimeMemory missing-file counts | physical FileKey created/removed/missing/restored | FileKey + transition kind; DriveID where required | Distribution/IO physical inventory mutation boundary |
| CleanupCandidates[] | one FileKey candidate identity added/removed/replaced | FileKey, DriveIndex, Method, SizeBytes, Present, Revision | candidate queue / physical Version reconciliation boundary; Reducer owns group totals and reverse indexes |
| Orchestration.Operations | one operation completed | operation name, duration, success, error type | operation completion boundary |
| Orchestration.ReadErrors | one read error observed | ObjectID, error type, occurrence delta | read-error observation boundary |
| IO.Operations | one physical IO operation completed | DriveID, operation, duration, success, error/read-error count | IO operation completion boundary |
| IO.UniqueReadErrorFileCount | one failed FileKey first observed for an operation/drive | DriveID, operation, FileKey, occurrence delta | classified read-failure boundary |
| Management.Operations | one management operation completed | operation name, duration, success, error type | management operation completion boundary |
| Distribution.Operations / Chunks / Integrity / Recovery | operation/chunk action/error/recovery outcome observed | operation identity + duration/result or count delta | corresponding Distribution operation completion / integrity / recovery boundary |

### 2.3 Derive the producer inventory from the catalog

For each row above, enumerate every state transition and its concrete mutation site (function + branch), then record the emitted event type and payload fields. A single function may emit multiple event facts; one event type may have multiple producer sites. Startup seeding is a separate producer class and must have an explicit quiescence/consistency boundary. Only after this mapping exists can the list be called the event-generation-function inventory.

The previous section `A. Event generation functions — per-function complexity gate` is a preliminary legacy inventory only. Its rows such as `captureObjectMetricsLocked` are not acceptable producer candidates; replace it with the derived transition-to-producer matrix. The complexity gate applies to each producer site after this derivation: event construction O(1) per changed identity, or O(C) only where C is a fixed configured chunk/layout bound; no iteration over all Objects, Versions, Orphans, or unrelated candidates.

### Step 2 sub-item implementation — Version index membership

- Event: `DistributionVersionMembershipChanged(ObjectID, StripeID, Version, Present)` tracks one `d.versions` Version record.
- Producers: startup seeding, partial-write creation/removal, successful Version publication, physical deletion, cleanup deletion, and Object deletion.
- Reducer: retains Version identities and updates `CacheMemory.VersionIndexEntries` by one membership transition. `captureObjectMetricsLocked` no longer calculates this field.
- Validation: `go test ./pkg/metrics ./pkg/distribution -count=1` PASS; `go test -race ./pkg/metrics ./pkg/distribution -count=1` PASS; `go vet ./pkg/metrics ./pkg/distribution` PASS; `CUE_BIN=/workspace/.bin/cue bash spec/test.sh` PASS (284 passed, 0 failed).

### Step 2 sub-item implementation — Chunk payload cache residency

- Event: `DistributionChunkCacheResidencyChanged(ObjectID, StripeID, Version, ChunkIndex, Source, ByteLength, Present)` distinguishes current-Stripe and Version-map slots; the same payload referenced by both maps counts as two resident slots, matching the existing metric.
- Producers: eviction, physical deletion, Version cleanup, partial Version replacement, and Object deletion emit removal events for non-nil payloads. The current production read path does not retain decoded payloads in the maps, so no runtime cache-insertion mutation exists there; the reducer accepts insertion/resize events for any future cache-owning mutation.
- Reducer: retains each slot's byte length and applies count/byte deltas on insert, resize, and removal. `captureObjectMetricsLocked` no longer traverses Chunk payloads to calculate these fields.
- All `CacheMemory` fields are now event-owned; the obsolete `DistributionCacheContributionChanged` whole-Object replacement event and its reducer map were removed.
- Validation: `go test ./pkg/metrics ./pkg/distribution -count=1` PASS; `go test -race ./pkg/metrics ./pkg/distribution -count=1` PASS; `go vet ./pkg/metrics ./pkg/distribution` PASS; CUE suite PASS after event-contract cleanup.

### Step 2 sub-item implementation — Object / Stripe reference unions

- Existing ObjectIndex, current Stripe, Version membership, and orphan events now maintain per-source reference counts. `Stripes.ObjectCount` and `Stripes.StripeCount` increment only on union 0→1 and decrement only on 1→0.
- `captureObjectMetricsLocked` no longer supplies ObjectCount, StripeCount, or OrphanChunkCount through per-Object replacement contributions.
- Validation: `go test ./...` PASS; `go test ./pkg/metrics ./pkg/distribution -count=1` PASS; `go test -race ./pkg/metrics ./pkg/distribution -count=1` PASS; `go vet ./pkg/metrics ./pkg/distribution` PASS; CUE reducer-state union fixture PASS (`283 passed, 0 failed`). Integration tests assert GetMetrics union counts on bootstrap, Object deletion, and orphan-only membership.

### Startup bootstrap separation

- Removed the bootstrap dependency on `Distribution.GetMetrics(IncludeDetails:true)`. `GetMetricsBootstrapFileKeys` is the explicit startup-only scan used to seed the physical inventory before the reducer is connected. Runtime metrics are now read through the Metrics command snapshot; no lower-layer GetMetrics fallback remains.
- Updated the orchestration read-cache test to wait for the asynchronous reducer before comparing operation counters.
- Validation: `go test ./...` PASS.


## Producer callsite inventory — current audit result

- The source-level inventory is in spec/metrics-event-producer-inventory.md. It enumerates direct Distribution event queue calls, cache-residency calls, retired legacy aggregate callsites, Orchestration runtime contribution calls, operation-event wrapper callers, ReadError callers, and explicit event publishes.
- The inventory now distinguishes raw callsite rows from the current audit verdict. Distribution state-fact rows are reconciled in Section 18.3; Operation / ReadError and Distribution Operation / Chunk / Recovery / Integrity are reconciled in Section 18.2. Orchestration Runtime fact producer families are complete; `RuntimeContribution` is bootstrap-only.
- Historical baseline: Distribution had 20 runtime/bootstrap callsites to `captureObjectMetricsLocked`. That whole-Object replacement path is now removed and replaced by per-Version / per-Stripe fact events. Orchestration RuntimeContribution live patching has also been removed; remaining work is the independent complexity / locking / endurance gate.
- Distribution state-fact mutation coverage is now connected. The final-current-Stripe ObjectIndex removal and cache-residency bootstrap gaps found by the latest mutation-site audit have been fixed and regression-tested. No runtime Orphan insertion or chunk-payload cache insertion mutation currently exists.
- The event contract names map to Go event types, Reducer handlers, CUE definitions, and semantic tests. The latest family-level verdict is recorded in producer inventory Section 18.


### Step 1 interim deliverable — producer inventory and CUE event contracts

- Producer callsites: added a callsite-level inventory in spec/metrics-event-producer-inventory.md, including the historical 20 `captureObjectMetricsLocked` callsites (now retired), current Distribution fact-event producers, Orchestration runtime contribution callsites, and operation/read-error wrapper callers across Distribution, Orchestration, IO, and Management.
- Contracts: the five CUE event schemas for Version state, Version chunk membership, Version missing state, Version classification, and Current Stripe source-state facts are implemented in Go types, Reducer handlers, mutation producers, bootstrap seed, and semantic tests. ObjectIndex / CurrentStripe / Orphan / Cache / StripeLock event contracts are also covered.
- Historical producer defects (now fixed): constructor-time IntegrityError observations are buffered until Publisher attachment; markChunkPresent emits Missing removal; final Object-index removal emits ObjectIndexChanged(false); publishPhysicalFileRemoved uses the missing fact captured by its caller and does not rescan Version chunks.
- Validation: CUE contract suite PASS (288 passed, 0 failed); git diff --check PASS.
- Remaining: Distribution's listed producer branches and bootstrap paths have been audited (producer inventory Section 18.3). The overall Metrics producer inventory remains IN PROGRESS because Orchestration Runtime facts still need mutation-site / payload / reducer / test reconciliation.
