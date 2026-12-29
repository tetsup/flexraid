# GetMetrics dependency graph

## 目的と読み方

この文書は、公開 Metrics の各パラメータから、Reducer が保持する状態、Reducer handler、入力イベント、イベント契約、状態変更の所有関数までを逆引きできるようにする依存グラフである。行・ノードは概念名ではなく、GetMetrics の実フィールドと実装上の関数に結び付ける。

- **API field**: GetMetrics が返す leaf field。map / slice は要素内の leaf まで展開する。
- **Reducer state**: Inventory が保持する値・identity map・bounded window。
- **Reducer handler**: EventQueue から呼ばれる Apply の分岐と、その下位 handler。
- **Event**: 状態遷移の事実。追加・削除・置換・復旧・欠損・完了観測を混同しない。
- **Producer**: 状態を実際に変更する所有関数・分岐。wrapper は発行経路として別記。
- **Seed**: 起動時に一度だけ構築する初期状態。runtime producer と混ぜない。

Mermaid の矢印は「値がこの経路で維持・更新される」ことを表す。複数の field が同じ reducer state / event / producer を共有する場合はノードを共有する。未接続・未実装は GAP と明記し、推測で線を引かない。

## 全体のデータフロー

~~~mermaid
flowchart LR
  MUT[Source state mutation] --> PROD[Producer captures source facts]
  PROD --> EVT[Immutable typed event]
  EVT --> Q[EventQueue]
  Q --> APPLY[Inventory.Apply / reducer]
  APPLY --> STATE[Memoized retained state]
  STATE --> PROJ[Management command projection]
  PROJ --> API[GetMetrics response fields]
  SEED[Bootstrap seed] --> STATE
  API -. reverse trace .-> STATE
  STATE -. reverse trace .-> APPLY
  APPLY -. reverse trace .-> EVT
  EVT -. reverse trace .-> PROD
  PROD -. reverse trace .-> MUT
~~~

実線は実行時のデータフロー、破線は API leaf から発行元を逆引きする依存トレースである。Producer は変更境界で既知の source facts を payload に写すだけで、Metrics の差分・分類・集計を計算しない。Reducer が prior state と event を照合し、集計を差分更新する。

## Reducer / event dispatch graph

~~~mermaid
flowchart TB
  Q[EventQueue.Run] --> A[Inventory.Apply]
  A --> R[applyRuntimeContributionLocked (bootstrap seed only)]
  A --> OMO[applyOrchestrationObjectMembershipLocked]
  A --> HMI[applyOrchestrationHeaderMembershipLocked]
  A --> O[applyOperationEventLocked]
  A --> RE[applyReadErrorEventLocked]
  A --> DO[applyDomainOperationLocked]
  A --> IOE[applyIOReadErrorFileLocked]
  A --> DC[applyDistributionChunkLocked]
  A --> DCC[applyDistributionChunkCacheResidencyLocked]
  A --> DVM[applyDistributionVersionMembershipLocked]
  A --> DOI[applyDistributionObjectIndexLocked]
  A --> DCS[applyDistributionCurrentStripeLocked]
  A --> DOR[applyDistributionOrphanLocked]
  A --> DSL[replaceDistributionStripeLockCountLocked]
  A --> DVS[applyDistributionVersionStateLocked / chunk / missing / classification handlers]
  A --> DSS[applyDistributionStripeStateLocked]
  A --> PH[applyInventoryEvent + version/stripe summary delta]
~~~

**現状の重要な境界:** Distribution の summary と IncludeDetails は Version / Chunk / Missing / Stripe / Orphan / Cache fact events から Reducer が保持する状態を参照する。Orchestration の Object map / Header map、Directory entry、Symlink target、ProtectedObject、InitializationWarning、DeletionQueue / WritebackQueue、Stripe Cache、ZeroStripeRange、CleanupCandidate は identity / source-fact event と Reducer retained set に移行済み。RuntimeContribution は bootstrap container に限定され、live producer の patch 経路は残っていない。

## Management command snapshot scopes

`pkg/metrics.EventQueue.GetMetrics(MetricsQuery)` is the sole command-oriented diagnostic read API. Lower layers publish facts; they do not construct command snapshots.

| Management command | Reducer fields copied | Excluded fields |
|---|---|---|
| `Management.GetMetrics` | Management operation counters; reducer-retained BackgroundWorker reference states | Runtime, Distribution, IO, Cleanup details, ReadErrors |
| `Management.GetStatus` | Management operation counters; Distribution integrity and recovery-failure counters | Distribution operation/chunk maps, runtime, IO, all detail identities |
| `Management.GetDetailedStatus` | Management operations; Distribution summary; Runtime CleanupCandidate count; configured Drive IO operations and cross-drive aggregate; reducer-retained Device observations / physical Capacity aggregate / LogicalCapacity projection / DriveControlState references | Cleanup candidate identities, Distribution details, Orchestration Operations / ReadErrors |
| `Management.Inspect` | DetailedStatus scope plus Cleanup candidate identities, Distribution Object/Stripe/Version/Orphan details, and reducer-retained Namespace Object facts | Unrelated Runtime/IO/Distribution diagnostic domains |
| Runtime metrics RPC | Runtime aggregate and Distribution cache aggregate | Operation histories, IO, Cleanup detail, Distribution detail |

The command query checks cancellation and copies only the selected retained reducer domains. Management performs response projection and joins configured Drive names, but does not query IO / Orchestration / Dispatcher for monitoring reference state or reaggregate diagnostic counters. Device / physical Capacity / DriveControlState / Worker / Namespace facts are event-maintained in Metrics. Logical free capacity is projected by Metrics from the command-selected retained per-drive capacity vector; Management does not call IO / Orchestration for monitoring snapshots.

## Orchestration retained source facts (Runtime metrics / Cleanup projections)

### Reducer source fact → event → producer (runtime diagnostics)

| API leaf fields | Reducer state / handler | Event fact | Producer / seed |
|---|---|---|---|
| RuntimeMemory.NamespaceObjectCount | `orchestrationObjectIDs`; `applyOrchestrationObjectMembershipLocked` | `OrchestrationObjectMembershipChanged{ObjectID, Present}` | `putObject` / `deleteObject`; seed: `SetMetricsPublisher` の Namespace identity snapshot |
| RuntimeMemory.HeaderIndexEntries | `orchestrationHeaderIDs`; `applyOrchestrationHeaderMembershipLocked` | `OrchestrationHeaderMembershipChanged{ObjectID, Present}` | `putHeader` / `deleteHeader`; seed: `SetMetricsPublisher` の独立 Header identity snapshot |
| RuntimeMemory.DirectoryEntryCount | `directoryEntriesByParent`; `applyOrchestrationDirectoryEntryLocked` | `OrchestrationDirectoryEntryChanged{ParentID, Name, ObjectID, ObjectKind, Present}` | all `parent.children` add/remove sites; bootstrap: all-Object shared-lock snapshot |
| RuntimeMemory.StripeCacheEntries / StripeCacheDataBytes | `orchestrationStripeCacheEntries[(ObjectID, StripeID)]`; reducer derives count / bytes | `OrchestrationStripeCacheEntryChanged{ObjectID, StripeID, SizeBytes, Present, Revision}` | Common cache map mutation publishes only the changed identity after Object unlock; per-Object revision rejects stale same-entry facts; bootstrap carries identity snapshot, no producer aggregate |
| RuntimeMemory.StripeCacheLockEntries | `orchestrationStripeCacheLocks[(ObjectID, StripeID)]`; reducer derives count | `OrchestrationStripeCacheLockChanged{ObjectID, StripeID, Present, Revision}` | Lock-set mutex allocates monotonically increasing revision at membership transition; fact is captured in the Object lock group batch after mutex unlock, then FIFO-enqueued after group unlock; stale callback order is rejected by reducer; bootstrap carries lock identities |
| RuntimeMemory.ZeroStripeRangeCount | `zeroStripeRangesByObject`; reducer derives count from range identity membership | `OrchestrationZeroStripeRangeChanged{ObjectID, Range{Start,End}, Present}` | Successful Write materialization split emits the containing-range removal and split-range additions; successful truncate/SetAttr/resize/persist-clear mutation boundaries explicitly emit old identity removals and new identity additions; Producer does not build old/new maps, sort or calculate a set diff; identical replacement is a no-op; seed: SetMetricsPublisher all-Object range identity snapshot |
| RuntimeMemory.SymlinkTargetBytes | `symlinkTargetBytesByObject` + `runtimeAggregate.SymlinkTargetBytes`; `applyOrchestrationSymlinkTargetLocked` | `OrchestrationSymlinkTargetChanged{ObjectID, TargetBytes, Present}` | `symlinkLocked` (create), `unlinkNamedObject` (remove); bootstrap: all-Object shared-lock snapshot of loaded Symlink targets |
| RuntimeMemory.DeletionQueueEntries | `orchestrationDeletionQueueIDs` + `runtimeAggregate.DeletionQueueEntries` | `OrchestrationDeletionQueueEntryChanged{ObjectID, Present}` | enqueueDeletion / removeDeletion; seed: SetMetricsPublisher DeletionQueueMap snapshot |
| RuntimeMemory.CleanupCandidateCount / CleanupCandidateFileCount / CleanupCandidateFileBytes / CleanupCandidateReclaimableBytes; CleanupCandidates[].* | cleanupCandidateFiles + cleanupCandidateFilesByObject + cleanupCandidateGroups + per-FileKey revision; applyCleanupCandidateFileChangedLocked | OrchestrationCleanupCandidateFileChanged{FileKey, DriveIndex, Method, SizeBytes, Present, Revision} | refreshCleanupCandidatesForObjectLocked / removeCleanupCandidates; Directory parent Header commit is also a reconcile boundary; bootstrap: initializeCleanupCandidateQueue; permission generation change: refreshAllCleanupCandidates |
| RuntimeMemory.WritebackQueueEntries | `orchestrationWritebackQueueEntries[QueueEntryID]` + `runtimeAggregate.WritebackQueueEntries` | `OrchestrationWritebackQueueEntryChanged{QueueEntryID, ObjectID, Present}` | enqueueDirtyWritebackLocked / dequeueWriteback / requeueWriteback; seed: FIFO snapshot under writebackQueueMu |
| RuntimeMemory.ProtectedObjectEntries | `orchestrationProtectedObjectIDs` + `runtimeAggregate.ProtectedObjectEntries`; `applyOrchestrationProtectedObjectLocked` | `OrchestrationProtectedObjectChanged{ObjectID, Present}` | `addProtected`; current runtime lifecycle has no removal producer. Bootstrap: ProtectedObjectsMap snapshot |
| RuntimeMemory.InitializationWarnings | `(ObjectID, reason)` identity set + `runtimeAggregate.InitializationWarnings`; `applyOrchestrationInitializationWarningLocked` | `OrchestrationInitializationWarningChanged{ObjectID, Reason, Present}` | `addInitializationWarning`; exact pair duplicate is no-op, different reason is distinct. Current runtime lifecycle has no resolution producer. Bootstrap: warnings slice snapshot |
| RuntimeMemory.RecoverableMissingFiles / RecoverableMissingFileCount | runtimeAggregate.RecoverableMissingFiles; applyInventoryEvent | PhysicalFileBecameMissing / PhysicalFileRestored / PhysicalFileRemoved + recoverability transition | Distribution ReadStripe/repair/removal paths; reducer coupling via applyInventoryEvent |
| RuntimeMemory.UnrecoverableMissingFiles / UnrecoverableMissingFileCount | runtimeAggregate.UnrecoverableMissingFiles; applyInventoryEvent | same physical inventory transition family, classified by reducer | same physical inventory producers |
| Operations[name].SuccessCount / FailureCount / TotalDuration / Recent.* | operations[name]; applyOperationEventLocked | OperationCompleted (success/failure is outcome payload, not separate mutation kind) | orchestration recordOperation; each public operation completion |
| ReadErrors.OccurrenceCount / UniqueObjectCount / ByObject[].* / Recent.* | readErrorOccurrences, readErrorObjects, recent read-error state; applyReadErrorEventLocked | ReadErrorObserved | read-error classification sites in orchestration read path |

## Distribution source facts (GetDetailedStatus / Inspect projection)

### Summary fields

| API leaf fields | Reducer state / handler | Event fact | Producer / seed |
|---|---|---|---|
| CacheMemory.ObjectIndexEntries | distribution cache object identity set; applyDistributionObjectIndexLocked | ObjectIndexAdded / ObjectIndexRemoved | selectObjectVersionsLocked, selectStripeVersionLocked, commitStripeSetSelectionLocked, removeObjectFileLocked (last current Stripe), deleteObjectPhysicalData; seed: SetMetricsPublisher |
| CacheMemory.StripeIndexEntries | current Stripe identity set; applyDistributionCurrentStripeLocked | CurrentStripeAdded / CurrentStripeRemoved | selectObjectVersionsLocked, selectStripeVersionLocked, commitStripeSetSelectionLocked, deleteObjectPhysicalData, removeObjectFileLocked; seed: SetMetricsPublisher |
| CacheMemory.VersionIndexEntries | Version identity set; applyDistributionVersionMembershipLocked | VersionAdded / VersionRemoved | writeStripeLocked, removePhysicalCleanupLocationLocked, removeObjectFileLocked, deleteObjectPhysicalData; seed: SetMetricsPublisher |
| CacheMemory.OrphanChunkEntries; Stripes.OrphanChunkCount; OrphanChunks[]; OrphanChunksByDrive[] | orphan identity map + drive/object aggregates; applyDistributionOrphanLocked | OrphanAdded / OrphanRemoved | CleanupPhysicalVersion, deletePhysicalLocation, deleteObjectPhysicalData; seed: SetMetricsPublisher |
| CacheMemory.StripeLockEntries | per-Object active lock count; replaceDistributionStripeLockCountLocked | StripeLockAcquired / StripeLockReleased | lockStripe acquire/release; seed: SetMetricsPublisher |
| CacheMemory.CachedChunkCount / CachedChunkBytes | cache residency identity map; applyDistributionChunkCacheResidencyLocked | CachedChunkEntered / CachedChunkReplaced / CachedChunkEvicted | SetMetricsPublisher seeds existing non-nil current/version payloads; removePhysicalCleanupLocationLocked, removeObjectFileLocked, deleteObjectPhysicalData, EvictChunkPayloadCache emit removal only for resident payloads. No production path currently inserts decoded payloads into shared chunk maps; ReadStripe keeps decoded bytes local. |
| Stripes.ObjectCount / StripeCount | Reducer: Object/Stripe source-reference sets with reference counts | Events: DistributionObjectIndexChanged, DistributionCurrentStripeChanged, DistributionVersionMembershipChanged, DistributionOrphanChanged | Producers: selectObjectVersionsLocked, selectStripeVersionLocked, writeStripeLocked, cleanup/delete mutation sites; reducer changes parent counts only on reference-count 0↔1 |
| Stripes.RecoverableStripeCount / UnrecoverableStripeCount / CorruptedStripeCount | Reducer: selected Version identity + Stripe-owned Corrupted fact joined with retained Version Invalid / Recoverable facts | Event: `DistributionStripeStateChanged{ObjectID, StripeID, Version, Present, Corrupted}` plus Version state/classification facts | Producers: SetMetricsPublisher seed, selectStripeVersionLocked, commitStripeSetSelectionLocked and Stripe corruption mutation sites. Producer does not read `d.versions` to calculate Recoverable / Corrupted; reducer replaces only the selected Stripe contribution when either source fact changes |
| Stripes.RecoverableVersionCount / UnrecoverableVersionCount / IncompleteVersionCount / MissingChunkCount | Reducer: per-Version metadata, registered chunk identity map, missing-index set and retained prior classification | Events: DistributionVersionStateChanged, DistributionVersionChunkChanged, DistributionVersionMissingChanged, DistributionVersionClassificationChanged | Producers: writeStripeLocked, markChunkMissing, markChunkPresent, repairStripe, cleanup/delete mutation sites; each event adjusts only the target Version contribution |
| Objects[].ObjectID / StripeCount / OrphanChunkCount | retained Object identity + Version / orphan child refs; `GetDistributionDetails` | DistributionObjectIndexChanged / VersionMembershipChanged / OrphanChanged | selectObjectVersionsLocked, selectStripeVersionLocked, writeStripeLocked, cleanup/delete; seed: SetMetricsPublisher |
| Objects[].Stripes[].{StripeID,Version,Layout,ChunkSize,ExpectedChunkCount,PresentChunkCount,Invalid,Recoverable,Current,Corrupted} | `distributionVersionStates` + `distributionStripeStates`; `GetDistributionDetails` | DistributionVersionStateChanged / VersionClassificationChanged / StripeStateChanged | writeStripeLocked, selectStripeVersionLocked, markStripeUnrecoverableLocked, repairStripe, cleanup/delete; seed: SetMetricsPublisher |
| Objects[].Stripes[].RegisteredFileKeys | `distributionVersionChunks`; `GetDistributionDetails` | DistributionVersionChunkChanged | writeStripeLocked, repairStripe, removePhysicalCleanupLocationLocked, removeObjectFileLocked, deleteObjectPhysicalData; seed: SetMetricsPublisher |
| Objects[].Stripes[].MissingChunkIndexes | `distributionVersionMissing`; `GetDistributionDetails` | DistributionVersionMissingChanged | markChunkMissing, markChunkPresent, repairStripe, physical removal; seed: SetMetricsPublisher |
| IntegrityErrorCount | `distributionIntegrityErrors`; Apply increments once per accepted fact | `DistributionIntegrityErrorObserved` (payload-free; one event = one observation) | `recordIntegrityError` appends each fact to the pending FIFO even before Publisher connection; SetMetricsPublisher drains individual facts in FIFO order after connection. No Distribution-side pending count or count seed |
| RecoveryCount / RecoveryFailureCount | distributionRecoveries / distributionRecoveryFailures; Apply counter branch | RecoverySucceeded / RecoveryFailed | recordRecovery from ReadStripe |
| Operations[name].{SuccessCount,FailureCount,TotalDuration,MinDuration,MaxDuration,Recent.*} | domainOperations[Distribution][name]; applyDomainOperationLocked → domainOperationState.apply | OperationCompleted(domain=Distribution, outcome=success/failure) | logOperation / metrics wrapper on public Distribution operations |
| Chunks.{Read,Write,Delete,Preserve,Sync}.{SuccessCount,FailureCount,Recent*} | distributionChunks[kind]; applyDistributionChunkLocked | ChunkOperationSucceeded / ChunkOperationFailed (operation kind in payload) | recordChunkOperation from ReadStripe, repairStripe, CleanupPhysicalVersion, deletePhysicalLocation, SyncObject, writeStripeLocked |

### Distribution detail path: connected

`Metrics.GetMetrics(Inspect)` reads `Inventory.GetDistributionDetails`. Object / Stripe / Version / registered FileKey / Missing index details are retained by the Reducer. There is no runtime fallback to `d.objects` / `d.versions` traversal.

## IO source facts (GetDetailedStatus / Inspect projection)

| API leaf fields | Reducer state / handler | Event fact | Producer |
|---|---|---|---|
| Operations[name].SuccessCount / FailureCount / TotalDuration / Recent.ProcessedCount / SuccessCount / FailureCount / ReadErrorCount / TotalDuration / MaxDuration | domainOperations[IO, DriveID, name]; applyDomainOperationLocked → domainOperationState.apply | PhysicalOperationCompleted(success/failure, duration, readErrorCount) | IO recordOperation called by Read, Write, Delete, ListChunks, ScanHeaders, Preserve, Sync |
| Operations[name].ReadErrorCount | same operation state | PhysicalOperationCompleted(readErrorCount) | IO recordOperation at operation completion after read-error classification |
| Operations[name].UniqueReadErrorFileCount | ioReadError identities + per-drive/operation unique counts; applyIOReadErrorFileLocked | ReadErrorFileObserved(FileKey) | IO recordReadErrorFile from classified read failure paths |

## Management source facts (Management command projections)

| API leaf fields | Reducer state / handler | Event fact | Producer |
|---|---|---|---|
| Operations[name].SuccessCount / FailureCount / TotalDuration / Recent.* | domainOperations[Management, name]; applyDomainOperationLocked → domainOperationState.apply | OperationCompleted(success/failure, duration) | Management recordOperation called by public management operation wrappers |
| BackgroundWorkers[].{ID,BasePriority,EffectivePriority,DeferredToTail,RunCount,CompletedUnits,NoWorkCount,FailureCount,ConsecutiveFailures,TotalDuration,LastDuration,LastRunAt,LastError} | Metrics reducer `backgroundWorkerStates` | `BackgroundWorkerStateChanged` | Dispatcher Register / priority transition / RunUnit completion; event emitted after dispatcher lock release |

## Shared reducer handler → source event → emitter wrapper

~~~mermaid
flowchart TB
  OP[OperationCompleted] --> AO[applyOperationEventLocked]
  DOM[DomainOperationCompleted] --> AD[applyDomainOperationLocked]
  AD --> DS[domainOperationState.apply]
  RE[ReadErrorObserved] --> AR[applyReadErrorEventLocked]
  IOR[IOReadErrorFileObserved] --> AIR[applyIOReadErrorFileLocked]
  SCE[OrchestrationStripeCacheEntryChanged] --> ASCE[applyOrchestrationStripeCacheEntryLocked]
  SCL[OrchestrationStripeCacheLockChanged] --> ASCL[applyOrchestrationStripeCacheLockLocked]
  CH[DistributionChunkOperationCompleted] --> ACH[applyDistributionChunkLocked]
  OR[DistributionOrphanChanged] --> AOR[applyDistributionOrphanLocked]
  VM[DistributionVersionMembershipChanged] --> AVM[applyDistributionVersionMembershipLocked]
  OB[DistributionObjectIndexChanged] --> AOB[applyDistributionObjectIndexLocked]
  CS[DistributionCurrentStripeChanged] --> ACS[applyDistributionCurrentStripeLocked]
  CR[DistributionChunkCacheResidencyChanged] --> ACR[applyDistributionChunkCacheResidencyLocked]
  SL[DistributionStripeLockCountChanged] --> ASL[replaceDistributionStripeLockCountLocked]
  VS[DistributionVersionStateChanged / ChunkChanged / MissingChanged / ClassificationChanged] --> VRED[Per-Version retained state + delta update]
  SS[DistributionStripeStateChanged] --> SRED[Per-Stripe selection/corruption facts joined with Version facts; Reducer derives classification + delta update]
~~~

## Event semantics (do not collapse to Changed)

A producer event represents one fact at one identity. The reducer applies that fact against its retained prior state and derives aggregate deltas. Names below are semantic distinctions, not a claim that all Go event types already exist.

| Transition class | Distinct facts | Reducer operation |
|---|---|---|
| Membership | Added / Removed | insert or delete one identity; aggregate changes only on set 0↔1 |
| Value | Created / Replaced / Removed | subtract prior value, then add new value; do not send a whole Object aggregate |
| Residency | Entered / Replaced / Evicted | update identity + byte length; count/bytes delta |
| Missing state | BecameMissing / Restored / PhysicallyRemoved | update missing set and physical inventory separately |
| Classification | BecameRecoverable / BecameUnrecoverable; BecameValid / BecameInvalid; BecameComplete / BecameIncomplete | replace one entity classification and adjust affected counters |
| Selection | Selected / Deselected / SelectionReplaced | change current Version identity and recompute only that Stripe's retained classification |
| Observation | Completed / Failed / ErrorObserved | increment occurrence/cumulative counters and bounded recent window; not a persistent membership set |

## Coverage rules and unresolved graph edges

For each API leaf, a complete path requires: source-of-truth field; exact reducer state; exact Apply dispatch case; handler; event kind and payload; all mutation branches; bootstrap seed; API projection; semantic test. Missing any edge is a gap, not a pass.

The source inventory metrics-event-producer-inventory.md is a callsite ledger, not a dependency graph. Its callsite total must not be interpreted as the number of logical operations or event kinds.

Current verified edges from the completed producer migrations:
1. Distribution Version / Chunk / Missing / Classification / Current Stripe detail path is connected and reducer-backed; Stripe producers send only selected Version identity and Stripe-owned Corrupted facts. Reducer joins retained Version classification facts.
2. Orchestration RuntimeMemory live producers use identity/source-fact events, including ZeroStripeRange events emitted at successful mutation boundaries without producer-side old/new set diff.
3. Distribution `captureObjectMetricsLocked` and `DistributionStripeContributionChanged` have been removed. Version and Stripe facts feed reducer-owned retained state; detail responses read that state instead of rescanning Distribution maps.
4. Distribution markChunkPresent / markChunkMissing / repairStripe emit explicit chunk and missing transitions, including restoration vs insertion.
5. Publisher-unattached Distribution integrity observations are retained as individual FIFO events and dispatched individually after attachment; no Distribution-side pending counter exists.
6. Management projects the reducer-maintained cross-drive I/O aggregate and Distribution's per-drive orphan summary; it does not sum per-drive I/O snapshots or add orphan detail records to summary counts.
5. Distribution current selection/classification and Object index transitions are emitted by selection/commit and deletion paths. The last-current-Stripe deletion in removeObjectFileLocked removes the empty d.objects key and emits ObjectIndexChanged(Present=false); this edge is closed and tested against reducer aggregates.
6. New-time integrity errors are retained before publisher connection and seeded on connection. This edge is closed.
7. Physical-file removal carries known present/missing prior state from the mutation boundary; it does not scan sibling chunks to infer it. This edge is closed.
8. Orchestration initialization warning resolution and protected-object removal have no runtime mutation sites in the current implementation; the repository-wide mutation search confirmed only bootstrap/add producers. No artificial removal producer is required.
9. Orchestration / IO / Management Operation and ReadError wrappers have branch-level exactly-once and lock-boundary tests. Orchestration Runtime live mutation mapping is complete; `RuntimeContribution` is bootstrap-only. Remaining graph work is the broader complexity / lock audit, not a live source-contribution migration.

## Validation state

This is a source-derived design artifact, not a claim that the graph's missing edges are implemented. Validation for this document consists of cross-checking public response structs, Management command projections, Inventory.Apply dispatch, reducer handlers, and the producer callsite inventory. Implementation/test status must be updated as each edge is closed.
## Producer / Reducer の責務境界

Producer は source state の変更を所有する関数・分岐であり、Metrics 計算器ではない。

1. Mutation owner が実状態を変更する。
2. 同じ owner の Producer 境界で、変更された identity と必要な source facts を immutable payload に capture する。
3. Producer は payload を Publish する。全件走査、集計、旧値との差分算出、分類の再計算をしない。
4. Reducer は event identity と retained prior state を照合し、冪等に state を更新する。
5. Reducer は更新対象の entity と親集計だけを更新する。GetMetrics は保持済み state を投影するだけである。

### Producer payload の必須条件

- identity: 対象を一意に特定するキー（ObjectID / StripeID / Version / ChunkIndex / FileKey / DriveIndex 等）。
- fact: Added / Removed / Replaced / BecameMissing / Restored / Selected / Deselected / Completed 等、発生した事実。
- source values: Reducer が必要とする変更後の値（SizeBytes、Layout、ExpectedChunkCount、Invalid、Recoverable、Corrupted 等）。Metrics の集計値・差分値ではない。
- consistency: owner lock 下で capture し、lock 解放後に Publish。pointer / map / slice は immutable copy にする。
- semantics: no-op と実遷移を区別し、復旧・新規作成・物理削除を混同しない。

### Reducer の保持構造と計算量方針

| Metrics の導出元 | Reducer が保持する構造 | event 適用時の更新 |
|---|---|---|
| Object / Stripe / Version の存在数 | identity set、親子参照数 | identity の追加・削除。親 count は参照数 0↔1 のみ更新 |
| Version の metadata / classification | Version identity map と prior classification | 対象 Version の旧寄与を外し、新値を登録 |
| Registered chunks / Missing indexes | Version ごとの chunk map / missing set | 対象 index の insert / replace / delete |
| Stripe current selection / classification | Stripe ごとの selected Version と classification | 対象 Stripe の選択・分類だけを置換 |
| Orphan / physical inventory | FileKey identity map、必要な逆引き index | 対象 FileKey のみ更新 |
| Chunk cache residency | cache identity map と byte length | 対象 chunk の count / bytes だけ更新 |
| Lock state | lock identity set または整合性のある count | acquire/release identity のみ更新 |
| Recent operation / error window | bounded ring / queue と累積 counter | O(1) append、容量超過分のみ evict |

原則として event 適用は O(1)、または変更対象 identity の子要素数に比例する。event ごとに全 Object / Stripe / Version を走査しない。GetMetrics のたびに全件を再集計しない。Seed 時の初期全走査は許容するが、runtime path に混入させない。

### Producer 網羅性の判定

各 source-state write / delete / selection transition を、次の全項目で追跡する。producer callsite の列挙だけでは網羅完了としない。

- mutation function と具体的な branch / guard
- 変更前後の source state と identity
- event kind と payload の全 field の取得元
- event を発行しない no-op / error / retry branch の理由
- owner lock の capture 範囲と Publish の位置
- Apply dispatch と reducer handler
- reducer retained structure と更新される API leaf
- seed 経路と runtime transition の重複排除
- reducer の最終値を確認する semantic test

現状の呼び出し箇所・不足しているイベント契約・必要 payload は spec/metrics-event-producer-inventory.md の Section 1–22 を参照する。表に記載した必要イベントは設計要求であり、Go 実装済みを意味しない。


## I/O.GetMetrics / Management cross-drive aggregate

| API field | Reducer state / handler | Event fact | Producer / projection |
|---|---|---|---|
| I/O per-drive operation metrics | `domainOperations[DomainIO][DriveID, Operation]`; `applyDomainOperationLocked` | `DomainOperationCompleted{DomainIO, DriveID, Name, ...}` | `pkg/io/metrics.go:recordOperation`; the Metrics command snapshot reads the drive-keyed state |
| Management `IOMetricsAggregate.Operations` | `domainOperations[DomainIO][Operation]` (empty DriveID aggregate key); updated in the same reducer apply as the per-drive state | same per-drive `DomainOperationCompleted` fact | Reducer updates all-drive cumulative / recent windows and read-error counts at event acceptance; Management `snapshotIOMetricsAggregate` only projects the retained aggregate into the response type |
| Cross-drive unique read-error files | `ioReadErrorUniqueByOperation`; `applyIOReadErrorFileLocked` | `IOReadErrorFileObserved{DriveID, Operation, FileKey}` | First observation of each `(DriveID, Operation, FileKey)` increments the corresponding all-drive operation unique count; Management does not sum per-drive unique counts |


## Management.Inspect orphan projection

| API field | Source of truth | Projection rule | Regression proof |
|---|---|---|---|
| `Drives[].OrphanChunkCount` | `Metrics.GetMetrics(GetDetailedStatus).Distribution.OrphanChunksByDrive[]` | Match by DriveIndex and copy `OrphanChunkCount` exactly once. `OrphanChunks[]` is the detailed representation of the same `(DriveIndex, FileKey)` identities and is never added to the summary. | Two-drive malformed-chunk test checks 2 detail identities, 2 per-drive summary rows, and exactly 1 orphan in each Management drive result. |
