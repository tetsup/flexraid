# Metrics イベント発行元・状態遷移インベントリ

この文書はイベント追加関数の呼び出し元単位で網羅性を確認する台帳。行の単位は Go ソース上の発行呼び出し箇所（関数＋呼び出し式）とする。行番号は生成時点の参考値であり、関数名と呼び出し式を主キーとする。Distribution Version / Stripe / Orphan / Cache の現行監査判定は Section 18.3 を正とする。

判定:
- 発行あり・意味確認待ち: 呼び出しは存在するが、状態変更との一対一対応、payload の正確性、Publish 時のロック状態、reducer 反映テストは未確認。
- 旧集計イベント `captureObjectMetricsLocked` / `DistributionStripeContributionChanged`: **撤去済み**。Version / Stripe fact events と reducer-owned state に置換済み。
- 初期 seed: 起動時の一貫した初期状態を reducer に投入する経路。runtime producer と分けて扱う。
- FAIL: 呼び出しはあるが publisher 未接続などにより event が実際には発行されない。


## 1. Distribution: enqueueMetricsEvents 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/cleanup_physical_version.go:98 | CleanupPhysicalVersion | d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/cleanup_physical_version.go:138 | removePhysicalCleanupLocationLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: versionKey.objectID, StripeID: versionKey.stripeID, Version: versionKey.version, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/delete_object_physical_data.go:53 | deleteObjectPhysicalData | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/delete_object_physical_data.go:59 | deleteObjectPhysicalData | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/delete_object_physical_data.go:69 | deleteObjectPhysicalData | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: key.stripeID, Version: versionID, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/delete_object_physical_data.go:75 | deleteObjectPhysicalData | d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/delete_physical_location.go:35 | deletePhysicalLocation | d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/delete_physical_location.go:55 | removeObjectFileLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: key.stripeID, Version: versionNo, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/delete_physical_location.go:72 | removeObjectFileLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:284 | selectObjectVersionsLocked | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:287 | selectObjectVersionsLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:321 | selectStripeVersionLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: key.objectID, StripeID: key.stripeID, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:331 | selectStripeVersionLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: key.objectID, StripeID: key.stripeID, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:334 | selectStripeVersionLocked | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: key.objectID, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:360 | commitStripeSetSelectionLocked | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:368 | commitStripeSetSelectionLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:503 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: key.objectID, StripeID: key.stripeID, Version: version, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:507 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:509 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:514 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:520 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: objectID, Count: d.stripeLockCountByObject[objectID]}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/distribution.go:558 | publishPhysicalFileRemoved | d.enqueueMetricsEvents(metrics.PhysicalFileRemovedMissing{FileKey: location.key}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:560 | publishPhysicalFileRemoved | d.enqueueMetricsEvents(metrics.PhysicalFileRemoved{FileKey: location.key}) | 発行あり・意味確認待ち |
| pkg/distribution/locks.go:58 | lockStripe | d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: key.objectID, Count: d.stripeLockCountByObject[key.objectID]}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/locks.go:78 | lockStripe | d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: key.objectID, Count: d.stripeLockCountByObject[key.objectID]}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/metrics.go | captureObjectMetricsLocked | 削除済み | 旧 whole-Object scan / aggregate replacement を撤去 |
| pkg/distribution/metrics.go:78 | enqueueChunkCacheResidency | d.enqueueMetricsEvents(metrics.DistributionChunkCacheResidencyChanged{ObjectID: objectID, StripeID: stripeID, Version: version, ChunkIndex: uint8(chunk), Source: source, ByteLength: uint64(len(location.data)), Present: present}) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:104 | ReadStripe | d.enqueueMetricsEvents(metrics.PhysicalFileMissingConfirmed{FileKey: location.key}) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:296 | repairStripe | d.enqueueMetricsEvents(metrics.PhysicalFileRestored{FileKey: fileKey}) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:154 | writeStripeLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: false}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/write_stripe.go:191 | writeStripeLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |
| pkg/distribution/write_stripe.go:243 | writeStripeLocked | d.enqueueMetricsEvents(metrics.PhysicalFileCreated{FileKey: writeRequest.request.Key}) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:266 | writeStripeLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: true}) | 監査 PASS: mutation boundary / reducer / seed / 回帰テストを突合 |


## 2. Distribution: enqueueChunkCacheResidency 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/cleanup_physical_version.go:132 | removePhysicalCleanupLocationLocked | d.enqueueChunkCacheResidency(versionKey.objectID, versionKey.stripeID, versionKey.version, number, metrics.DistributionChunkCacheVersion, existing, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/delete_object_physical_data.go:57 | deleteObjectPhysicalData | d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/delete_object_physical_data.go:67 | deleteObjectPhysicalData | d.enqueueChunkCacheResidency(objectID, key.stripeID, versionID, chunk, metrics.DistributionChunkCacheVersion, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/delete_physical_location.go:48 | removeObjectFileLocked | d.enqueueChunkCacheResidency(objectID, key.stripeID, versionNo, chunk, metrics.DistributionChunkCacheVersion, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/delete_physical_location.go:67 | removeObjectFileLocked | d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/evict_chunk_payload_cache.go:106 | EvictChunkPayloadCache | d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, no, metrics.DistributionChunkCacheCurrent, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/evict_chunk_payload_cache.go:120 | EvictChunkPayloadCache | d.enqueueChunkCacheResidency(key.objectID, key.stripeID, versionID, no, metrics.DistributionChunkCacheVersion, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/write_stripe.go:152 | writeStripeLocked | d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/write_stripe.go:188 | writeStripeLocked | d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |
| pkg/distribution/write_stripe.go:263 | writeStripeLocked | d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false) | 監査 PASS: non-nil payload の実在時だけ enqueue。bootstrap seed と eviction を回帰テストで確認 |## 3. Distribution: 旧集計イベントの呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/cleanup_physical_version.go:100 | CleanupPhysicalVersion | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/delete_object_physical_data.go:78 | deleteObjectPhysicalData | d.captureObjectMetricsLocked(objectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/delete_physical_location.go:37 | deletePhysicalLocation | d.captureObjectMetricsLocked(objectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/distribution.go:293 | selectObjectVersionsLocked | d.captureObjectMetricsLocked(objectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/distribution.go:519 | SetMetricsPublisher | d.captureObjectMetricsLocked(objectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/prepare_write_start.go:130 | removeWriteStartVersion | d.captureObjectMetricsLocked(objectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:127 | ReadStripe | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:137 | ReadStripe | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:149 | ReadStripe | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:163 | ReadStripe | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:176 | ReadStripe | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:192 | markChunkMissing | d.captureObjectMetricsLocked(key.objectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:203 | markChunkPresent | d.captureObjectMetricsLocked(key.objectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:221 | markStripeUnrecoverableLocked | d.captureObjectMetricsLocked(key.objectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:293 | repairStripe | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/read_stripe.go:310 | repairStripe | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/write_stripe.go:157 | writeStripeLocked | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/write_stripe.go:194 | writeStripeLocked | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/write_stripe.go:271 | writeStripeLocked | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |
| pkg/distribution/write_stripe.go:276 | writeStripeLocked | d.captureObjectMetricsLocked(request.ObjectID) | 旧集計イベント（撤去済み） |


## 4. Distribution: publishPhysicalFileRemoved 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/cleanup_physical_version.go:93 | CleanupPhysicalVersion | d.publishPhysicalFileRemoved(ctx, location) | 発行あり・意味確認待ち |
| pkg/distribution/delete_physical_location.go:31 | deletePhysicalLocation | d.publishPhysicalFileRemoved(ctx, location) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:146 | writeStripeLocked | d.publishPhysicalFileRemoved(request.Context, location) | 発行あり・意味確認待ち |


## 5. Distribution: Chunk operation event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/cleanup_physical_version.go:77 | CleanupPhysicalVersion | d.recordChunkOperation("Delete", err) | 監査 PASS: 物理 I/O の各実試行につき exactly-once。pending FIFO に enqueue し、全 Distribution Stripe / Version lock 解放後に Publish |
| pkg/distribution/cleanup_physical_version.go:83 | CleanupPhysicalVersion | d.recordChunkOperation("Preserve", err) | 監査 PASS: 物理 I/O の各実試行につき exactly-once。pending FIFO に enqueue し、全 Distribution Stripe / Version lock 解放後に Publish |
| pkg/distribution/delete_physical_location.go:26 | deletePhysicalLocation | d.recordChunkOperation("Delete", deleteErr) | 監査 PASS: 物理 I/O の各実試行につき exactly-once。pending FIFO に enqueue し、全 Distribution Stripe / Version lock 解放後に Publish |
| pkg/distribution/read_stripe.go:99 | ReadStripe | d.recordChunkOperation("Read", readErr) | 監査 PASS: 物理 I/O の各実試行につき exactly-once。pending FIFO に enqueue し、全 Distribution Stripe / Version lock 解放後に Publish |
| pkg/distribution/read_stripe.go:289 | repairStripe | d.recordChunkOperation("Delete", removeErr) | 監査 PASS: 物理 I/O の各実試行につき exactly-once。pending FIFO に enqueue し、全 Distribution Stripe / Version lock 解放後に Publish |
| pkg/distribution/read_stripe.go:302 | repairStripe | d.recordChunkOperation("Write", err) | 監査 PASS: 物理 I/O の各実試行につき exactly-once。pending FIFO に enqueue し、全 Distribution Stripe / Version lock 解放後に Publish |
| pkg/distribution/sync_object.go:92 | SyncObject | d.recordChunkOperation("Sync", syncErr) | 監査 PASS: 物理 I/O の各実試行につき exactly-once。pending FIFO に enqueue し、全 Distribution Stripe / Version lock 解放後に Publish |
| pkg/distribution/write_stripe.go:243 | writeStripeLocked | d.recordChunkOperation("Write", result.err) | 監査 PASS: 物理 I/O の各実試行につき exactly-once。pending FIFO に enqueue し、全 Distribution Stripe / Version lock 解放後に Publish |


## 6. Distribution: Integrity event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/distribution.go:109 | New | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/distribution.go:115 | New | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/distribution.go:120 | New | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/distribution.go:140 | New | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/distribution.go:146 | New | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/distribution.go:152 | New | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/distribution.go:160 | New | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/distribution.go:167 | New | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/read_stripe.go:113 | ReadStripe | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/read_stripe.go:124 | ReadStripe | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/read_stripe.go:134 | ReadStripe | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |
| pkg/distribution/read_stripe.go:152 | ReadStripe | d.recordIntegrityError() | 監査 PASS: integrity failure の各検出境界につき一度。各 callsite で独立 event を pending FIFO に保持し、Publisher接続後に dispatch |


## 7. Distribution: Recovery event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/read_stripe.go:125 | ReadStripe | d.recordRecovery(false) | 監査 PASS: mutually exclusive な recovery outcome branch ごとに exactly-once。pending FIFO 経由で全 Stripe / Version lock 解放後に Publish |
| pkg/distribution/read_stripe.go:135 | ReadStripe | d.recordRecovery(false) | 監査 PASS: mutually exclusive な recovery outcome branch ごとに exactly-once。pending FIFO 経由で全 Stripe / Version lock 解放後に Publish |
| pkg/distribution/read_stripe.go:153 | ReadStripe | d.recordRecovery(false) | 監査 PASS: mutually exclusive な recovery outcome branch ごとに exactly-once。pending FIFO 経由で全 Stripe / Version lock 解放後に Publish |
| pkg/distribution/read_stripe.go:161 | ReadStripe | d.recordRecovery(true) | 監査 PASS: mutually exclusive な recovery outcome branch ごとに exactly-once。pending FIFO 経由で全 Stripe / Version lock 解放後に Publish |


## 8. Orchestration: RuntimeContributionEvent 廃止と source identity facts 移行

Orchestration の runtime mutation は `RuntimeContributionEvent` / `updateRuntimeSource` を経由しない。`RuntimeContribution` は起動時の一括 bootstrap container としてのみ残し、稼働中の更新は型付き identity fact event に統一した。Runtime reducer は各 identity map/set から集計値を導出し、Producer は absolute aggregate や source contribution を送らない。

| State | Runtime event | Reducer identity / aggregate | Mutation owner / ordering |
|---|---|---|---|
| Namespace Object | `OrchestrationObjectMembershipChanged{ObjectID, Present}` | `orchestrationObjectIDs` | `putObject` / `deleteObject` の map commit。Object lock 解放後に FIFO dispatch |
| Stripe Cache entry | `OrchestrationStripeCacheEntryChanged{ObjectID, StripeID, SizeBytes, Present, Revision}` | `(ObjectID, StripeID) -> SizeBytes` と per-entry revision。entry count / bytes は map から導出 | 共通 cache map mutation 境界で revision と immutable fact を capture。Object lock group unlock 後に dispatch |
| Stripe Cache lock | `OrchestrationStripeCacheLockChanged{ObjectID, StripeID, Present, Revision}` | `(ObjectID, StripeID)` membership と per-entry revision。lock count は set size から導出 | lock-set mutex 内で identity transition と revision を確定。mutex 解放後に event enqueue / dispatch。逆順 callback 到着は revision で stale drop |
| Zero Stripe range | `OrchestrationZeroStripeRangeChanged{ObjectID, Range, Present}` | per-Object range identity set | Range mutation boundary。Object lock group unlock 後に dispatch |
| Deletion / Writeback Queue | `OrchestrationDeletionQueueEntryChanged` / `OrchestrationWritebackQueueEntryChanged` | ObjectID set / QueueEntryID map | enqueue/dequeue/retry commit boundary。Object lock group unlock 後に dispatch |
| Protected Object / Initialization Warning | `OrchestrationProtectedObjectChanged` / `OrchestrationInitializationWarningChanged` | ObjectID set / (ObjectID, Reason) set | identity insertion boundary |
| Cleanup Candidate | `OrchestrationCleanupCandidateFileChanged{FileKey, DriveIndex, Method, SizeBytes, Present, Revision}` | per-FileKey membership/revision, Object reverse index, group index | per-Object physical Version reconciliation / cleanup completion |

Bootstrap snapshot は `RuntimeContribution` に各 identity collection を含める。Stripe Cache entry / lock の numeric `RuntimeValues` は必ずゼロで、Reducer が identity count / byte total を構築する。Stripe Cache lock fact は lock-set mutex の外で Object lock group batch に capture し、FIFO enqueue は group unlock 後。callback order は per-lock-set revision により整合させる。`captureFileRuntimeMetrics` による cache aggregate seed と producer-side cache counters は撤去済み。

## 9. Distribution: logOperation 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/capacity.go:33 | GetCapacity | defer func() { logOperation(d, "GetCapacity", started, err, "drives", len(d.ios)) }() | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/cleanup_physical_version.go:45 | CleanupPhysicalVersion | logOperation(d, "CleanupPhysicalVersion", started, err, | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/delete_object.go:43 | DeleteObject | logOperation(d, "DeleteObject", started, err, | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/evict_chunk_payload_cache.go:25 | EvictChunkPayloadCache | defer func() { logOperation(d, "EvictChunkPayloadCache", started, err) }() | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/get_stripe_info.go:28 | GetStripeInfo | logOperation(d, "GetStripeInfo", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID) | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/list_object_physical_versions.go:44 | ListObjectPhysicalVersions | logOperation(d, "ListObjectPhysicalVersions", started, err, "object_id", request.ObjectID.String(), "versions", len(response.Versions)) | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/list_objects.go:16 | ListObjects | defer func() { logOperation(d, "ListObjects", started, err, "objects", len(response.ObjectIDs)) }() | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/list_stripe_infos.go:32 | ListStripeInfos | logOperation(d, "ListStripeInfos", started, err, "object_id", request.ObjectID.String(), "stripes", len(response.Stripes)) | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/object_drive_indexes.go:27 | ObjectDriveIndexes | logOperation(d, "ObjectDriveIndexes", started, err, "object_id", request.ObjectID.String(), "drives", len(response.IOIndexes)) | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/read_stripe.go:31 | ReadStripe | logOperation(d, "ReadStripe", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "bytes", len(response.Data)) | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/sync_object.go:29 | SyncObject | logOperation(d, "SyncObject", started, err, "object_id", request.ObjectID.String(), "synced_chunks", response.SyncedChunks) | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/write_stripe.go:38 | writeStripe | logOperation(d, "WriteStripe", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "bytes", len(request.Data)) | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |
| pkg/distribution/write_stripe_set.go:39 | WriteStripeSet | logOperation(d, "WriteStripeSet", started, err, | 監査 PASS: 開始時に completion defer を一度登録。success / error / early-return を exactly-once 記録 |


## 10. Operation event wrapper の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/orchestration/cleanup.go:68 | cleanup | defer func() { layer.recordOperation("Cleanup", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/create.go:29 | Create | defer func() { layer.recordOperation("Create", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/evict_clean_stripe_cache.go:30 | EvictCleanStripeCache | defer func() { layer.recordOperation("EvictCleanStripeCache", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/flush.go:20 | Flush | defer func() { o.recordOperation("Flush", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/getattr.go:39 | GetAttr | defer func() { layer.recordOperation("GetAttr", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/inspect_namespace.go:54 | InspectNamespace | defer func() { layer.recordOperation("InspectNamespace", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/link.go:28 | Link | layer.recordOperation("Link", started, err) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/lookup.go:30 | Lookup | defer func() { layer.recordOperation("Lookup", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/mkdir.go:28 | Mkdir | defer func() { layer.recordOperation("Mkdir", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/open.go:57 | Open | defer func() { layer.recordOperation("Open", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/open.go:149 | Release | defer func() { layer.recordOperation("Release", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/orchestration.go:35 | SetCleanupPermissionStore | defer func() { layer.recordOperation("SetCleanupPermissionStore", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/read.go:30 | Read | defer func() { layer.recordOperation("Read", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/readdir.go:30 | ReadDir | defer func() { layer.recordOperation("ReadDir", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/readlink.go:28 | ReadLink | defer func() { layer.recordOperation("ReadLink", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/rename.go:34 | Rename | layer.recordOperation("Rename", started, err) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/rmdir.go:26 | Rmdir | defer func() { layer.recordOperation("Rmdir", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/setattr.go:39 | SetAttr | defer func() { layer.recordOperation("SetAttr", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/statfs.go:33 | StatFs | defer func() { layer.recordOperation("StatFs", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/symlink.go:31 | Symlink | defer func() { layer.recordOperation("Symlink", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/truncate.go:23 | Truncate | defer func() { layer.recordOperation("Truncate", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/unlink.go:27 | Unlink | layer.recordOperation("Unlink", started, err) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/writeback.go:90 | WritebackNext | defer func() { layer.recordOperation("WritebackNext", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/delete.go:27 | Delete | layer.recordOperation(OperationDelete, started, err, 0) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/list_chunks.go:23 | ListChunks | layer.recordOperation(OperationListChunks, started, err, readErrors) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/preserve.go:32 | Preserve | layer.recordOperation(OperationPreserve, started, err, 0) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/read.go:28 | Read | layer.recordOperation(OperationRead, started, err, readErrors) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/scan_headers.go:22 | ScanHeaders | layer.recordOperation(OperationScanHeaders, started, err, readErrors) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/sync.go:26 | Sync | layer.recordOperation(OperationSync, started, err, 0) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/write.go:35 | Write | layer.recordOperation(OperationWrite, started, err, 0) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/evict_clean_stripe_cache.go:20 | EvictCleanStripeCache | defer func() { layer.recordOperation("EvictCleanStripeCache", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:203 | Cleanup | defer func() { layer.recordOperation("Cleanup", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:218 | Create | defer func() { layer.recordOperation("Create", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:233 | Flush | defer func() { layer.recordOperation("Flush", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:248 | Fsync | defer func() { layer.recordOperation("Fsync", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:263 | GetAttr | defer func() { layer.recordOperation("GetAttr", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:278 | Link | defer func() { layer.recordOperation("Link", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:293 | Lookup | defer func() { layer.recordOperation("Lookup", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:308 | Mkdir | defer func() { layer.recordOperation("Mkdir", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:323 | Open | defer func() { layer.recordOperation("Open", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:338 | Release | defer func() { layer.recordOperation("Release", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:353 | Read | defer func() { layer.recordOperation("Read", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:368 | ReadDir | defer func() { layer.recordOperation("ReadDir", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:383 | ReadLink | defer func() { layer.recordOperation("ReadLink", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:398 | Rename | defer func() { layer.recordOperation("Rename", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:413 | Rmdir | defer func() { layer.recordOperation("Rmdir", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:428 | SetAttr | defer func() { layer.recordOperation("SetAttr", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:443 | StatFs | defer func() { layer.recordOperation("StatFs", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:458 | Symlink | defer func() { layer.recordOperation("Symlink", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:473 | Truncate | defer func() { layer.recordOperation("Truncate", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:488 | Unlink | defer func() { layer.recordOperation("Unlink", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/management.go:503 | Write | defer func() { layer.recordOperation("Write", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/orchestration_cleanup_worker.go:38 | RunUnit | defer func() { layer.recordOperation("OrchestrationCleanup", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/orchestration_writeback_worker.go:46 | RunUnit | defer func() { layer.recordOperation("OrchestrationWriteback", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/startup.go:270 | nextBackgroundUnit | defer func() { layer.recordOperation("BackgroundDispatch", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/status.go:140 | GetStatus | defer func() { layer.recordOperation("GetStatus", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/status.go:184 | GetDetailedStatus | defer func() { layer.recordOperation("GetDetailedStatus", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |
| pkg/management/status.go:305 | Inspect | defer func() { layer.recordOperation("Inspect", started, err) }() | 監査 PASS: success / error / early-return で exactly-once |

## 11. Operation event wrapper (metadata) の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/orchestration/flush.go:153 | Fsync | o.recordOperationWithMetadata("Fsync", started, err, shared.TraceMetadata{ObjectID: objectID}) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/orchestration/write.go:31 | Write | layer.recordOperationWithMetadata("Write", started, err, shared.TraceMetadata{ObjectID: request.ObjectID.String()}) | 監査 PASS: success / error / early-return で exactly-once |

## 12. Orchestration: ReadError event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/orchestration/validate_stripe_layout.go:83 | readStripeValidatedWithVersion | defer func() { layer.recordReadError(objectID, err) }() | 監査 PASS: success / error / early-return で exactly-once |

## 13. IO: ReadError FileKey event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/io/list_chunks.go:44 | ListChunks | layer.recordReadErrorFile(OperationListChunks, key) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/read.go:51 | Read | layer.recordReadErrorFile(OperationRead, request.Key) | 監査 PASS: success / error / early-return で exactly-once |
| pkg/io/scan_headers.go:43 | ScanHeaders | layer.recordReadErrorFile(OperationScanHeaders, key) | 監査 PASS: success / error / early-return で exactly-once |

## 14. 明示的な publishMetricsEvent 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/metrics.go:112 | publishObjectMetrics | d.publishMetricsEvent(context.Background(), event) | 発行あり・意味確認待ち |
| pkg/orchestration/metrics.go:299 | recordOperationWithMetadata | layer.publishMetricsEvent(context.Background(), metrics.OperationCompleted{ | 監査 PASS: exactly-once / owner lock 解放後 |
| pkg/orchestration/metrics.go:319 | recordOperation | layer.publishMetricsEvent(context.Background(), metrics.OperationCompleted{ | 監査 PASS: exactly-once / owner lock 解放後 |
| pkg/orchestration/unlink.go:51 | Unlink | layer.publishMetricsEvent(request.Context, metrics.NamespaceUnlinked{ObjectID: unlinkedObjectID}) | 発行あり・意味確認待ち |


## 15. 初期 seed 経路

| 呼び出し元 | 内容 | 判定 |
|---|---|---|
| pkg/distribution/distribution.go:109,115,120,140,146,152,160,167 | New | 起動時 inventory scan の integrity failure（8 branch） | PASS: publisher 未接続中も各 DistributionIntegrityErrorObserved fact を pending FIFO に個別保持し、SetMetricsPublisher 後に FIFO dispatch。Distribution 側の pending counter / Count 集約なし |
| pkg/management/metrics_events.go:connectMetricsEvents | Distribution の初期 FileKey を PhysicalFileCreated として投入 | 初期 seed・整合性境界の検証待ち |
| pkg/distribution/distribution.go:SetMetricsPublisher | Version / Object / Current Stripe / Orphan / Stripe lock / Version detail を fact event で seed | 接続済み。旧 whole-Object aggregate seed は撤去済み |

## 16. 状態変更に対して追加が必要なイベント契約

5種類のイベント契約は spec/metrics_domains.cue の定義に加え、Go event type / producer / reducer / bootstrap seed / semantic test まで実装・検証済み。現行 mutation-site 対応の判定は Section 18.3 を正とする。

| 必要イベント | 発行すべき状態変更箇所 | 最小 payload | reducer が保持・更新するもの |
|---|---|---|---|
| DistributionVersionStateChanged | Version record の新規作成・置換・削除：writeStripeLocked、removePhysicalCleanupLocationLocked、removeWriteStartVersion、New seed | ObjectID, StripeID, Version, layoutType, numChunks, ChunkSize, TotalLength, ExpectedChunkCount, Invalid, Recoverable, Present | Version detail と Version summary |
| DistributionVersionChunkChanged | Version chunks map 追加・削除：writeStripeLocked、repairStripe、removeObjectFileLocked、removePhysicalCleanupLocationLocked、deleteObjectPhysicalData | ObjectID, StripeID, Version, ChunkIndex, FileKey, Present, SizeBytes | RegisteredFileKeys / PresentChunkCount |
| DistributionVersionMissingChanged | missing map 追加・削除：markChunkMissing、markChunkPresent、repairStripe、removeObjectFileLocked、removePhysicalCleanupLocationLocked | ObjectID, StripeID, Version, ChunkIndex, Missing | MissingChunkIndexes / MissingChunkCount |
| DistributionVersionClassificationChanged | invalid / recoverable 更新：New、markStripeUnrecoverableLocked、ReadStripe、repairStripe、removeObjectFileLocked、removeWriteStartVersion | ObjectID, StripeID, Version, Invalid, Recoverable | Recoverable / Unrecoverable / Incomplete Version counts |
| DistributionStripeStateChanged | Current Stripe 選択 Version と Stripe-owned Corrupted fact の変更：selectStripeVersionLocked、commitStripeSetSelectionLocked、ReadStripe、repairStripe | ObjectID, StripeID, present, Version, Corrupted | Reducer が選択 Version の Invalid / Recoverable fact と結合して Current Stripe detail / Stripe summary を導出 |
| DistributionObjectIndexChanged(Present=false) | selectObjectVersionsLocked の旧 Object map 撤去、selectStripeVersionLocked の最終 Stripe 撤去、removeObjectFileLocked の最終 Current Stripe 撤去、deleteObjectPhysicalData | ObjectID, Present=false | ObjectIndexEntries の減算。removeObjectFileLocked は空 map を残さず ObjectIndexChanged(false) を発行する。回帰テストで reducer aggregate と source map の双方を確認 |

既存の DistributionCurrentStripeChanged は current Stripe map membership 専用。既存 Stripe の選択 Version や分類値の更新を代替しない。DistributionVersionMembershipChanged も Version map membership 専用で、Version detail の内容変更を代替しない。

## 17. 旧 captureObjectMetricsLocked 呼び出し元と移行先

この節の callsite は Distribution 移行前の履歴台帳である。全行の旧呼び出しは撤去済み。現行 Distribution Producer は Section 21 / 23 を正とする。Orchestration の現行 Producer は Section 1 / 2 および AGENTS.md の進捗チェックポイントを参照。

| 呼び出し元 | 直前の状態変更 | 必要な差分イベント | 現状 |
|---|---|---|---|
| cleanup_physical_version.go:100 CleanupPhysicalVersion | 1 FileKey を Version.chunks / missing または orphans から削除。Version が空なら record も削除 | VersionChunkChanged、該当時 VersionMissingChanged、空になった場合 VersionStateChanged(present=false)、OrphanChanged | CacheResidency / VersionMembership / Orphan は一部あり。chunk/missing/detail event 不足 |
| delete_object_physical_data.go:78 deleteObjectPhysicalData | Object の current Stripe、全 Version、全 orphan、payload を削除 | ObjectIndexChanged、CurrentStripeChanged、VersionStateChanged、VersionChunkChanged、VersionMissingChanged、OrphanChanged、CacheResidencyChanged | membership / orphan / cache は一部あり。Version/Stripe detail state の削除 event 不足 |
| delete_physical_location.go:37 deletePhysicalLocation | FileKey に一致する Version/current Stripe chunk と orphan entry を削除。Version recoverable=false、空 Stripe は削除 | VersionChunkChanged、VersionMissingChanged、VersionClassificationChanged、VersionStateChanged(present=false)、CurrentStripeChanged(present=false)、OrphanChanged、CacheResidencyChanged | 完了。現行 mutation-site audit は Section 18 / 24.5 を参照 |
| distribution.go:293 selectObjectVersionsLocked | Object の current Stripe selection を全解除して Version candidates から再選択 | CurrentStripeChanged membership + StripeStateChanged + ObjectIndexChanged | membership event と旧 Object 集計のみ。既存 Stripe の selection replacement event 不足 |
| distribution.go:519 SetMetricsPublisher | publisher 接続時の既存 Object / Stripe / Version / Orphan / lock 状態を seed | VersionStateChanged + VersionChunkChanged + VersionMissingChanged + VersionClassificationChanged + StripeStateChanged + membership/orphan/lock seed | 完了。Version / Stripe / Orphan detail と source facts を seed。現行仕様は Section 18 / 24.5 を参照 |
| prepare_write_start.go:130 removeWriteStartVersion | 対象 Version の recoverable=false | VersionClassificationChanged | 完了。変更後 Invalid / Recoverable facts を発行し Reducer が分類を置換 |
| read_stripe.go:127 ReadStripe | parity chunk 長不一致で Current Stripe corrupted=true | StripeStateChanged(corrupted=true) | 完了。Stripe-owned Corrupted fact を発行 |
| read_stripe.go:137 ReadStripe | mirror chunk 長超過で Current Stripe corrupted=true | StripeStateChanged(corrupted=true) | 完了。Stripe-owned Corrupted fact を発行 |
| read_stripe.go:149 ReadStripe | restoreStripe failure で Current Stripe corrupted=true | StripeStateChanged(corrupted=true) | 完了。Stripe-owned Corrupted fact を発行 |
| read_stripe.go:163 ReadStripe | Missing chunk を検出した読み取り後、Current Stripe corrupted=true | StripeStateChanged(corrupted=true) | 完了。Stripe-owned Corrupted fact を発行 |
| read_stripe.go:176 ReadStripe | recovery 後に対象 Version recoverable=true | VersionClassificationChanged(recoverable=true) | 完了。Version source fact を発行し Reducer が selected Stripe 分類を更新 |
| read_stripe.go:192 markChunkMissing | Version.missing[chunk]=true | VersionMissingChanged(missing=true) | PhysicalFileMissingConfirmed は ReadStripe で発行。detail Missing event 不足 |
| read_stripe.go:203 markChunkPresent | Version.missing[chunk] を削除 | VersionMissingChanged(missing=false)。以前 missing なら PhysicalFileRestored | いずれも発行なし。外部復旧を Read で確認した場合の restored event も欠落 |
| read_stripe.go:221 markStripeUnrecoverableLocked | Version.recoverable=false | VersionClassificationChanged(recoverable=false) | 完了。Version source fact を発行し Reducer が selected Stripe 分類を更新 |
| read_stripe.go:293 repairStripe | 修復 Write 成功後、Current / Version chunks に location を登録し missing を削除 | VersionChunkChanged(present=true)、該当時 VersionMissingChanged(missing=false)、PhysicalFileRestored または PhysicalFileCreated | PhysicalFileRestored は wasMissing の場合のみ。chunk/missing event 不足 |
| read_stripe.go:310 repairStripe | repair 完了後 Current Stripe corrupted=false | StripeStateChanged(corrupted=false) | 旧集計置換のみ |
| write_stripe.go:157 writeStripeLocked | 不完全な既存 Version の全 chunk を削除し Version record を削除 | VersionChunkChanged(present=false)、VersionStateChanged(present=false)、membership/cache removal | CacheResidency / VersionMembership はあり。Version detail/chunk event 不足 |
| write_stripe.go:194 writeStripeLocked | 部分書き込みの Version record を作成・置換。recoverable=false、written chunks を登録 | VersionStateChanged(present=true)、VersionChunkChanged(present=true) per chunk | VersionMembership / CacheResidency は一部あり。Version state/chunk event 不足 |
| write_stripe.go:271 writeStripeLocked | Version record を recoverable=true で確定。Stripe 0 commit selection が失敗した分岐 | VersionStateChanged、VersionClassificationChanged、必要時 StripeStateChanged | 完了。Version / Stripe source facts を発行 |
| write_stripe.go:276 writeStripeLocked | Version record を recoverable=true で確定し commitStripeIDs の Current Stripe selection を更新 | VersionStateChanged、VersionChunkChanged per chunk、VersionClassificationChanged、StripeStateChanged per selected Stripe | 完了。Version / Stripe source facts と current selection を発行 |

ReadStripe の markChunkPresent は物理 read が成功し既存 Missing を解除した事実を検知できる境界。Missing が存在した場合は PhysicalFileRestored も同じ確定境界から発行する。repairStripe の FileKey inventory event は既存 Missing の復旧と新規登録を混同せず、実際の旧 inventory 状態に応じて選択する。

## 18. 監査記録と残件

- Distribution Version / Stripe / Orphan / Cache / Object index の全 source-map mutation site を関数・分岐単位で照合済み（Section 18.3）。各イベントの reducer effect、bootstrap seed、no-op 条件、実経路テストまで突合した。
- `d.objects` の最終 Current Stripe 削除時に空 Object map が残る欠落を修正し、ObjectIndexChanged(false) を追加。Source map と reducer の ObjectIndexEntries / StripeIndexEntries がともに0になる回帰テストを追加。
- SetMetricsPublisher は既存 non-nil chunk payload を Current / Version source 別に cache residency seed する。eviction / physical removal は実際に resident な payload の場合だけ removal event を enqueue する。
- Runtime の Orphan 追加 mutation は存在せず、New の metadata scan を bootstrap seed する。Cache payload の通常追加 mutation も現行コードには存在せず、ReadStripe の decode bytes はローカルでのみ保持される。従って現状の CachedChunkCount は0が正しい。将来 cache map insertion を追加する場合はその境界で Present=true を発行する。
- `VersionStateChanged(Present=false)` は Reducer 内でその Version の chunk / missing identity state も cascade delete する。Object 全削除で chunk ごとの削除 event を重複発行しない契約を確認。
- `publishPhysicalFileRemoved` は呼び出し元で捕捉済みの `chunkLocation.missing` を使い、Version chunks の再走査をしない。
- Orchestration / IO / Management の全61 Operation wrapper と Distribution の Operation / Chunk / Recovery / Integrity audit は完了。Orchestration Runtime fact producer の mutation-site / payload / reducer / bootstrap / test 突合も完了しており、RuntimeContribution は bootstrap container のみ。
- Distribution の catalogued Operation wrapper 13箇所（12 public operation + package-private `writeStripe` test helper）は、開始時 defer による success / error / early-return exactly-once を監査済み。Exported coordination helpers `PrepareWriteStart` / `ObjectWatermark` / `StripeIOIndexes` と `GetMetrics` は CUE operation catalog の対象外であり、operation 計測対象の契約を別途確定する。

### Operation / ReadError exactly-once audit (2026-12-27)

- Orchestration の operation wrapper 26箇所（通常24 + metadata付き2）、IO 7箇所、Management 28箇所、合計61箇所を監査。Orchestration は lock acquisition より前に completion defer を登録する形へ統一。lock acquisition error も一回だけ記録し、正常経路では Object lock group の Unlock 後に Publish する。
- `Fsync`, `GetAttr`, `Link`, `Rename`, `Unlink`, `InspectNamespace` など、従来 lock 取得後に defer を登録していた wrapper の early-return 欠落を解消。全 wrapper の completion defer を開始直後に登録し、lock 解放 defer はその後に登録することで LIFO により Publish が owner lock 解放後となる。
- Orchestration ReadError は直接 Publish せず、immutable `ReadErrorObserved` を pending event queue に積み、active Object lock group がなくなった後に FIFO dispatch する。成功・nil error・context canceled / deadline exceeded は発行しない。1 回の `readStripeValidatedWithVersion` の失敗につき 1 event。
- IO の Read / Write / Delete / ListChunks / ScanHeaders は nil Context を error として返す。以前は nil dereference panic のまま named `err == nil` で completion defer が動き、誤って成功計上する可能性があった。Preserve は既存の nil Context error、Sync は既存の nil Context を Background に置換する契約を維持。
- IO ReadError FileKey event は Read / ListChunks / ScanHeaders の各 read-failure callback から、失敗した FileKey ごとに一度発行。ListChunks / ScanHeaders の directory walk / metadata error や callback error は content read failure ではないため ReadError に数えず、operation failure のみ記録する。

### Distribution Operation / Chunk / Recovery / Integrity exactly-once audit (2026-12-27)

- `logOperation` の呼び出し元13箇所（catalogued public operation 12箇所 + package-private `writeStripe` test helper 1箇所）を監査。各 wrapper は named `err` を参照する completion defer を開始直後に一度だけ登録し、validation / context / lock / I/O / partial-write の全 return path を同じ defer で記録する。`WriteStripeSet` は `writeStripeLocked` を直接呼び、内側の重複 Operation event を発行しない。
- 回帰テストは catalogued operation 全13種類について canceled context / invalid argument の early-return が失敗 event を一度だけ発行することを確認。成功・物理書き込み部分失敗では Operation event と Chunk attempt event を別々に検証。
- `recordChunkOperation` 8 callsites は物理 `Read` / `Write` / `Delete` / `Preserve` / `Sync` の各実試行の直後に一度だけ呼ぶ。Write の並列実行は各 result を一度ずつ走査し、repair の retry は実際に試した drive ごとに一度、未試行の候補には発行しない。`os.ErrNotExist` の Delete も実 I/O attempt の failure として一度記録し、その後の idempotent cleanup 成否とは混同しない。
- Chunk event は直接 Publish せず pending FIFO に enqueue。Stripe / Version lock の holder と waiter の総数を `metricsEventsMu` 下で追跡し、すべての Distribution lock が解放された境界でだけ pending batch を detach / Publish する。Publish は Distribution map / Stripe / Version lock と queue lock の外で行う。複数 Stripe lock を持つ WriteStripeSet / Evict で最初の unlock が残りの lock をまたいで event を送らないことも回帰テストで確認。
- `recordRecovery` は ReadStripe の mutually exclusive な outcome branch で一度だけ発行。Stripe restore 成功時（欠損 chunk を復元できた場合）の Success と、chunk length validation / restoreStripe failure の Failure を区別する。repair の物理書き込み成否は Chunk Write event が別途表す。既に unrecoverable と判定済みの Version を読む前段 rejection は新たな Recovery attempt ではないため Recovery event を重複発行しない。
- `recordIntegrityError` は New inventory scan の8 failure branch と ReadStripe の decode / length / restore failure の各検出境界で一度発行。各観測は payload-free fact event として pending FIFO に append し、Publisher 未接続中も保持する。SetMetricsPublisher で接続した後に個々の event を dispatch し、Distribution 側で count に集約しない。Runtime は pending FIFO に enqueue し、Stripe / Version lock 解放後に Publish。
- Regression tests verify successful recovery (Integrity=1, Recovery success=1), failed reconstruction (Integrity=1, Recovery failure=1), physical Chunk attempt success/failure counts, all catalogued Operation early returns, Publish outside Distribution locks, and deferral until all concurrent Stripe / Version locks release.
- Contract boundary: `PrepareWriteStart`, `ObjectWatermark`, `StripeIOIndexes` are exported coordination helpers but are not present in `#MetricsDistributionOperationName`; `GetMetrics` is a snapshot API. They are intentionally not included in the 13 Operation completion wrappers pending an explicit API metrics contract decision.

- Management の public operation wrapper と status / inspection / background dispatch worker wrapper は、admission error・validation error・worker error を含むすべての exit path を開始時登録の completion defer で一度だけ記録する。GetMetrics 自身は全レイヤーで operation 計測対象外とする。Metrics.GetMetrics は観測 API 自身による feedback loop を避けるため、OperationCompleted を発行しない。
- Regression tests: IO 全7 operation の nil-context / error completion、Orchestration success + early error exactly-once、OperationCompleted Publish 時の Object lock 解放、ReadErrorObserved の Object lock 解放前保留と解除後 exactly-once、cancel / deadline 除外。
- Scope: Operation / ReadError、Distribution Operation / Chunk / Recovery / Integrity、および Distribution Version / Stripe / Orphan / Cache state-fact producer の mutation-site / reducer / bootstrap / test 対応を監査済み。Orchestration Runtime fact producer の網羅監査も完了（2026-12-28）。`RuntimeContribution` は bootstrap container のみ。

### Distribution Version / Stripe / Orphan / Cache mutation-site audit (2026-12-27)

| Source state / family | 全 mutation site と event 接続 | Bootstrap / no-op 契約 | 回帰検証 |
|---|---|---|---|
| `d.versions` / `versionKeysByObject` membership | `New` は metadata scan 中に構築し、Publisher 接続時に VersionMembershipChanged + VersionStateChanged を seed。`writeStripeLocked` の partial save / replacement / commit は membership add/remove と VersionStateChanged を発行。`removePhysicalCleanupLocationLocked` / `removeObjectFileLocked` / `deleteObjectPhysicalData` は Version record removal を発行。`removeVersionKeyLocked` は空 Version map の reverse index cleanup のみで、Metrics identity は Version membership event が所有。 | `VersionStateChanged(Present=false)` は Reducer 内で該当 Version の chunk / missing identity map も cascade delete するため、Object 全削除時に子ごとの重複 removal event は不要。duplicate membership は reducer no-op。 | write success / partial write / replacement、cleanup / physical delete、Object delete、bootstrap detail の既存 reducer tests。 |
| Version chunk identity (`version.chunks`) | `New` / `SetMetricsPublisher` bootstrap seed。`writeStripeLocked` partial / committed write で add、retry / replacement で旧 identity remove。`repairStripe` は復旧 chunk add。`removePhysicalCleanupLocationLocked` / `removeObjectFileLocked` は単一 chunk remove。`deleteObjectPhysicalData` は親 VersionState removal による cascade delete。 | identity は ObjectID + StripeID + Version + ChunkIndex。FileKey が同じ repair retry は duplicate no-op。SizeBytes / FileKey replacement は event payload で更新。 | Version detail / RegisteredFileKeys の reducer tests、Read repair、physical removal、bootstrap seed。 |
| Version missing identity (`version.missing`) | `markChunkMissing` / `markChunkPresent` は set membership が実際に変わる場合だけ発行。`repairStripe` / `removePhysicalCleanupLocationLocked` / `removeObjectFileLocked` は missing entry を削除する境界で発行。全 Version 削除は VersionState false の cascade。 | duplicate missing / absent clear は no-op。物理 read `os.ErrNotExist` の確定と decode failure（missing map を変更しない）を区別。 | recoverable missing / restoration / failed recovery tests、Version Missing detail tests。 |
| Version classification | `New` の invalid / recoverable finalization は bootstrap state に含める。`writeStripeLocked` の VersionState event は metadata + initial classification を含む。`markStripeUnrecoverableLocked`、`repairStripe` 成功後の recoverable=true、`removeObjectFileLocked`、`removeWriteStartVersion` が分類変更境界。 | `VersionClassificationChanged` は Invalid / Recoverable が変化した時の delta。VersionState false は Version aggregate を cascade remove。 | classification reducer tests、ReadStripe recovery / failure、write-start cleanup tests。 |
| Current Stripe membership / classification | `selectObjectVersionsLocked` は旧 Object / Stripe selection を clear し、`selectStripeVersionLocked` が再選択。`commitStripeSetSelectionLocked` は Stripe 0 commit 後の対象 Stripe selection を追加 / 置換。`ReadStripe` の corruption と `repairStripe` の corruption clear、`markStripeUnrecoverableLocked`、`removeObjectFileLocked` / `deleteObjectPhysicalData` の削除が分類・membership mutation。 | membership は CurrentStripeChanged、Version metadata / Invalid / Recoverable は Version facts、Stripe-owned Corrupted と selected Version identity は StripeStateChanged。Reducer が両者を identity join して分類する。 | selection / write commit / missing & repair / physical delete / Object delete の summary + detail tests。 |
| `d.objects` Object index | map 作成: `selectStripeVersionLocked`, `commitStripeSetSelectionLocked`; map 削除: `selectObjectVersionsLocked`, `selectStripeVersionLocked`, `removeObjectFileLocked`, `deleteObjectPhysicalData`。最終 Current Stripe 削除時に空 map を残していた `removeObjectFileLocked` を修正し、ObjectIndexChanged(false) と map delete を追加。 | ObjectIndexEntries は map key membership。Current Stripe 0件でも map key を残す状態は作らない。ObjectIndex / CurrentStripe event は各 map transition と一致。 | `TestDeletePhysicalLocationRemovesLastObjectAndStripeIndexes` が source map と reducer aggregate の双方を確認。Object delete / selection tests も維持。 |
| Orphan identity (`d.orphans`) | append mutation は `New` の ListChunks metadata scan（invalid metadata / duplicate / incompatible entry）だけ。Publisher attach は `(DriveIndex, FileKey)` を seed。remove mutation は `removePhysicalCleanupLocationLocked`, `removeObjectFileLocked`, `deleteObjectPhysicalData`。 | Runtime の orphan add producer は存在しない。削除は source list から identity が実際に見つかった場合だけ OrphanChanged(false)。identity は DriveIndex + FileKey。 | startup orphan seed / cleanup / physical delete / Object delete の reducer detail tests。 |
| Chunk cache residency (`chunkLocation.data`) | Shared-map payload の現行 runtime insertion site は存在しない。ReadStripe の decode payload はローカル `location` のみ、repair の metadata location は data=nil。`SetMetricsPublisher` は既存 non-nil Current / Version payload を source 別に seed。`EvictChunkPayloadCache`, `removePhysicalCleanupLocationLocked`, `removeObjectFileLocked`, `deleteObjectPhysicalData`, `writeStripeLocked` の removal helper は non-nil payload の場合だけ removal event を enqueue。 | Current / Version source identity は別々に保持。nil payload の removal は event を発行しない。現行 production path では cache count は0。将来の map insertion が導入された場合、その insertion boundary に Present=true を追加する。 | `TestSetMetricsPublisherSeedsExistingChunkCacheResidency` が pre-attach cache seed と eviction を確認。uncached physical delete が cache removal を発行しないことも確認。 |
| Stripe lock identity count | `lockStripe` の first reference と final release だけで per-Object absolute count を更新。Publisher attach は既存 count を seed。 | 同じ Stripe lock identity の holder / waiter 数ではなく、Object 内の distinct active Stripe lock identity 数を計上。duplicate holder は追加計上しない。 | lock count transition / multi-lock deferral / race tests。 |

**Audit verdict:** 対象 family の既存 mutation site は reducer-owned event / bootstrap seed に接続済み。実装欠落として確認した最終 Object index removal と cache bootstrap seed を修正・テスト済み。Cache の runtime insertion と Orphan の runtime insertion は source mutation 自体が存在しないため、存在しない producer を追加していない。

## 19. Metrics API 自身の operation event 扱い

`GetMetrics` は全レイヤーで operation 計測対象外とする。Metrics の読み取りが自身の Operation 集計を更新する feedback loop を作らないため、snapshot API は `OperationCompleted` を発行しない。Orchestration の Operation catalog / Go enum / CUE 契約にも `GetMetrics` を含めない。

## 20. Producer / Reducer 責務契約（必須）

Producer は状態変更を所有する関数・分岐であり、Metrics の計算担当ではない。Producer が行ってよいのは、変更境界で既に所有している事実を immutable な event payload に写し取って発行することだけ。

- Producer は全 Object / Stripe / Version の走査、集計、分類の再計算、差分量の算出、過去状態との比較を行わない。
- Producer は変更前後の状態を既に保持している場合でも、Metrics counter の増減値を計算して送らない。事実としての Added / Removed / Replaced / BecameMissing / Restored / Selected / Deselected 等と、対象 identity・変更後の生値を送る。
- Event payload は reducer が集計に必要とする最小限のソース事実を含める。Reducer が owner を再参照しなくても処理できるよう、ObjectID / StripeID / Version / ChunkIndex / FileKey / DriveIndex / SizeBytes / Layout / ExpectedChunkCount / Invalid / Recoverable / Current 等、イベントの意味に必要な値を発行時点で確定して渡す。
- payload に pointer / map / slice を含める場合は発行後に owner が変更できない immutable copy とする。共有可変参照を渡さない。
- Producer は owner lock の保護下で payload を capture し、owner lock を解放してから Publish する。Publish のために owner lock を保持しない。lock-free な値ならば、その値の一貫性を保証する既存同期境界を明示する。
- Reducer は受信 event の identity と保持済み prior state を照合し、冪等に適用する。重複 Added / Removed、同値 Replace、存在しない identity の Remove は二重計上しない。
- Reducer は O(1) または変更対象 identity に比例する差分更新を基本とする。毎 event の全 Object / Stripe / Version scan、GetMetrics 時の全件再集計は禁止。
- 必要なメモ化は reducer が所有する。identity set / map、per-Object・per-Stripe・per-Version の部分集計、参照数、逆引き index、bounded recent window 等を必要な API leaf に合わせて保持し、更新対象の親集計だけを更新する。
- 集合由来の集計は参照数の 0→1 / 1→0 で親の存在数を変える。子の追加・削除ごとに親を無条件に加減算しない。
- Classification / selection の変更は対象 entity の retained prior value を置換し、旧分類の寄与を外して新分類の寄与を加える。Producer に旧新差分の算出をさせない。
- Seed は runtime Producer と別経路だが、同じ event/state contract に従って reducer の retained state を構築する。seed 時に限る全走査は許容し、runtime event ごとの全走査に転用しない。
- Producer が payload に必要な事実を持たない場合、別 owner を問い合わせたり推測したりせず、変更境界を移すか、必要な事実をその境界で捕捉する。曖昧な event を発行してはならない。

この契約に反していた `captureObjectMetricsLocked` は削除済み。今後、同種の Object 全体走査・集計値置換を再導入してはならない。
## 21. Distribution Producer の状態事実・payload 対応

以下は Producer の責務境界を関数名だけでなく、送るべき事実と payload まで固定する。表の「必要」は現行 Go event / reducer の実装済みを意味しない。既存実装との差は未接続として扱う。

| Producer（所有関数・分岐） | 変更する source state | Producer が送る事実 / payload（計算値は禁止） | Reducer の保持構造・更新 |
|---|---|---|---|
| writeStripeLocked: 既存 Version の破棄 | Version record / chunks / missing を削除 | VersionRemoved(ObjectID, StripeID, Version); 各 ChunkRemoved(ChunkIndex, FileKey, SizeBytes); 各 MissingCleared(ChunkIndex) | Version identity map、chunk map、missing set、親集計 |
| writeStripeLocked: 部分書込 Version 作成・chunk 登録 | Version metadata と書込済み chunk を追加 | VersionAdded(identity, Layout, ChunkSize, TotalLength, ExpectedChunkCount, Invalid, Recoverable, Present); ChunkAdded(identity, ChunkIndex, FileKey, SizeBytes) を chunk ごと | Version record、chunk identity map、present/missing 集合 |
| writeStripeLocked: Version 確定・Stripe 選択 | Recoverable / Current / selection を変更 | VersionClassificationReplaced(identity, Invalid, Recoverable); CurrentVersionSelected(identity, Version); 選択解除も明示 | Version prior classification、Stripe current Version、Stripe classification |
| selectObjectVersionsLocked / selectStripeVersionLocked / commitStripeSetSelectionLocked | Current Stripe / Object index の選択集合を変更 | CurrentStripeAdded/Removed(identity); CurrentVersionSelected/Deselected(identity, Version); ObjectIndexAdded/Removed(ObjectID) は実際の map membership 変更時のみ | Object/Stripe identity sets、current Version map、参照数 |
| markChunkMissing | Version.missing に index を追加 | ChunkBecameMissing(identity, ChunkIndex, FileKey) | Version missing-index set、MissingChunkCount |
| markChunkPresent | Version.missing から index を削除 | ChunkRestored(identity, ChunkIndex, FileKey) は prior missing が存在した場合のみ。通常 read 成功を復旧扱いしない | missing-index set、MissingChunkCount |
| markStripeUnrecoverableLocked | Version.recoverable=false | VersionClassificationReplaced(identity, Invalid, Recoverable=false) | Version classification と recoverable/unrecoverable 集計 |
| repairStripe: repair write 成功・chunk 登録 | chunks map 追加/置換、missing 削除 | ChunkAdded/Replaced(identity, ChunkIndex, FileKey, SizeBytes); prior missing があれば ChunkRestored; 新規物理ファイルなら PhysicalFileCreated、既存欠損の復元なら PhysicalFileRestored | chunk map、missing set、physical inventory |
| repairStripe: repair 完了 | Current Stripe corrupted=false 等 | StripeStateChanged(identity, Version, Corrupted) | Stripe prior classification |
| removePhysicalCleanupLocationLocked / removeObjectFileLocked / deleteObjectPhysicalData | chunks / missing / Version / Stripe / orphan を削除 | 実際に消した各 ChunkRemoved / MissingCleared / VersionRemoved / CurrentStripeRemoved / OrphanRemoved。各 payload に削除対象 identity を含める | 対象 identity map / set と親集計 |
| CleanupPhysicalVersion / deletePhysicalLocation | orphan / physical inventory を変更 | OrphanAdded/Removed(FileKey, DriveIndex); PhysicalFileBecameMissing/Restored/Removed(FileKey, prior inventory fact) | orphan identity map、physical inventory identity map |
| EvictChunkPayloadCache | cache payload residency を削除 | CachedChunkEvicted(identity, source, ByteLength) | cache residency identity map、byte/count aggregate |
| lockStripe acquire/release | per-Object lock count を変更 | StripeLockAcquired/Released(ObjectID, lock identity)（絶対 Count を送る場合は lock identity の冪等性が別途必要） | lock identity set または count |
| recordChunkOperation / recordRecovery / recordIntegrityError | 観測カウンターを更新 | OperationCompleted(kind, outcome, duration), RecoverySucceeded/Failed, IntegrityErrorObserved | counter と bounded recent window |

### Distribution Producer payload の追加条件

- `VersionAdded` の metadata は Version record 作成・置換境界で record から直接 capture する。Reducer に `d.versions` を読ませない。
- `ChunkAdded` / `ChunkRemoved` は変更された chunk index と FileKey を個別に渡す。全 chunks map や Object aggregate を渡さない。
- Missing は Version chunk membership と別状態である。物理ファイルが消えたこと、read で欠損を確認したこと、修復で戻ったことを同一 event にまとめない。
- `PhysicalFileRemoved` は呼び出し元が知っている旧 inventory 状態を payload に含める。Producer helper 内で sibling chunk を走査して Missing / Present を推定しない。
- Stripe Producer は選択 Version identity と Stripe 自身の Corrupted fact のみを capture する。Reducer は同一 identity の Version Invalid / Recoverable facts と O(1) で join して分類・集計し、Producer は分類値を計算しない。
- Object / Stripe の summary count は子 identity の追加・削除 event から reducer が導出する。Producer は `ObjectCount++` 等の Metrics 用差分を送らない。
- `captureObjectMetricsLocked` は whole-Object scan + aggregate replacement だったため削除済み。Distribution summary と detail は identity event / reducer state 経路に移行した。

## 22. Orchestration / IO / Management Producer の payload 契約

Sections 8–14 の呼び出し元一覧を、Metrics event の意味と payload で分類する。Operation / ReadError の wrapper exit path と Publish lock 境界は 2026-12-27 に監査済み（Section 18）。その他の runtime fact producer の全 mutation branch / source identity / payload 照合は別ゲートとして残す。

| Domain / event family | Producer 境界（callsite ledger） | Producer が渡す source facts | Reducer 側の差分・メモ化 |
|---|---|---|---|
| Orchestration runtime contribution | Section 8: Namespace / Header / cache / queue / protection / warning / cleanup candidate の mutation owner | owner が変更した entity identity と、変更後の当該 entity の属性値。RuntimeMemory の集計値や delta は渡さない | entity identity map と各 runtimeAggregate。対象 entity の旧寄与を除き新寄与を加える |
| Orchestration namespace entry | createLocked / linkLocked / mkdirLocked / rename / unlink / rmdir / symlink の成功した entry mutation branch | ParentID, ObjectID, Name, entry kind。rename は旧親・旧名と新親・新名の双方 | parent directory ごとの entry identity set。影響を受けた親だけ更新 |
| Orchestration file runtime/cache | Stripe Cache common map mutation / Stripe lock-set membership / ZeroStripeRange range-set commit | ObjectID と変更対象 cache entry / payload size / lock identity / zero-range range identity | Object ごとの cache entry map、payload byte sum、lock set、zero-range identity set |
| Orchestration cleanup candidate | initializeCleanupCandidateQueue (bootstrap only), refreshCleanupCandidatesForObjectLocked, removeCleanupCandidates, touchDirectoryLocked | FileKey, DriveIndex, Method, SizeBytes, Present, per-FileKey Revision。group aggregate / count / bytes は送らない | Producer は FileKey set + Object reverse index。Object の physical Version inventory V_o / Stripe 数 S_o と候補差分 C_old+C_new を照合 (O(V_o + S_o log S_o + C_old + C_new))。Reducer は FileKey identity set + Object reverse index + (DriveIndex, Method) group index を保持し、group totals を平均 O(1) 差分更新。Cleanup worker は Object reverse index で対象 Object ID を選択し、その Object の候補だけを snapshot / sort (O(N_candidateObjects log N_candidateObjects + C_selectedObject log C_selectedObject))。stale revision と stale Cleanup completion は無視 |
| Orchestration operation completion | Section 10–11: public operation wrapper / recordOperation[WithMetadata] | operation name, start/end または duration source, outcome, trace metadata | operation ごとの cumulative counter と bounded recent window |
| Orchestration read error | validate/read error classification の確定境界、recordReadError | ObjectID と error category / operation context。UniqueObjectCount 等の集計値は渡さない | occurrence counter、ObjectID identity set、bounded recent window |
| IO operation completion | Section 10: Read / Write / Delete / ListChunks / ScanHeaders / Preserve / Sync の recordOperation | operation kind, DriveID, outcome, duration, read-error occurrence source count | domain+drive+operation key の cumulative state と bounded recent window |
| IO read-error file identity | Section 13: ListChunks / Read / ScanHeaders の recordReadErrorFile | operation kind, DriveID, FileKey | operation/drive ごとの FileKey identity set と unique count |
| Management operation completion | Section 10: public management wrapper と worker/status operation wrapper | operation name, outcome, duration, metadata | operation ごとの cumulative counter と bounded recent window |
| Management background worker state | BackgroundDispatcher の authoritative state。現状は reducer event ではなく Metrics() 直読 | event producer を置かない。制御状態そのものを dispatcher が所有 | diagnostic reducer へ複製しない。GetMetrics は dispatcher snapshot を読む |

### Domain producer の禁止事項

- RuntimeMemory の live producer は entity identity fact のみを発行する。Producer 側で counter を加減算したり absolute aggregate を送る経路は撤去済み。
- recordOperation は operation completion の事実を一度だけ発行する。Orchestration / IO / Management の61 wrapper、および Distribution の catalogued Operation 13 wrapper は成功・失敗・early return を含む exactly-once 監査を完了（Section 18）。
- read-error producer は error を観測した事実と ObjectID / FileKey を送る。Unique count や occurrence count を producer で重複計算しない。
- BackgroundDispatcher は制御上の正本であるため、診断 Metrics 用 event stream に複製しない。直接 snapshot と reducer-owned diagnostic state を混同しない。

### 網羅性の現状判定

- Distribution: Operation / Chunk / Recovery / Integrity event の全 callsite・outcome exactly-once と Publish lock boundary、および Version / Stripe / Orphan / Cache state-fact producer の mutation-site / payload / reducer / no-op 条件を Section 18 で監査済み。
- Orchestration / IO / Management: Operation / ReadError producer の全 public wrapper exit path、exactly-once、owner Object lock 解放後の Publish を監査済み（Section 18）。他の runtime fact producer は mutation site と event source の完全突合が残る。
- Distribution Operation / Chunk / Recovery / Integrity exactly-once、および Version / Stripe / Orphan / Cache state-fact mutation-site audit は上記監査記録の範囲で PASS。
- よって Distribution family の監査完了を全レイヤーの producer 網羅性 PASS と読み替えない。残件は Orchestration Runtime fact の source-state write / callsite ledger 突合。


## 23. Distribution 移行実績と残件

### 完了した接続

- `captureObjectMetricsLocked` と `DistributionStripeContributionChanged` をコード・CUE contract・reducer dispatch から撤去。
- Version metadata / membership、Chunk identity、Missing index、Version classification、current Stripe classification を別イベント化。
- `writeStripeLocked`、`markChunkMissing`、`markChunkPresent`、`markStripeUnrecoverableLocked`、`repairStripe`、cleanup / physical delete、selection、bootstrap seed を新イベントへ接続。
- Producer は source facts を渡し、Reducer が retained prior state と identity map / set から差分更新する。
- `Metrics.GetMetrics(Inspect)` は `Inventory.GetDistributionDetails` の retained state を読む。Distribution owner map の全件走査をしない。
- Physical file removal の Missing / Present 判定は、owner lock 下で capture した `chunkLocation.missing` を payload selection に使う。Publish helper 内の Version chunk scan を撤去。
- Publisher 接続前の初期 Integrity Error は個別 fact event として pending FIFO に保持し、接続後に一件ずつ dispatch する。

### 全体進捗と残る検証

- Orchestration runtime の稼働中 mutation は `RuntimeContributionEvent` を撤去し、source identity facts に移行済み。`RuntimeContribution` は bootstrap 専用。
- Stripe Cache entry / lock は `(ObjectID, StripeID)` identity と per-identity revision を保持し、count / bytes は Reducer が導出する。lock-set revision により owner mutex 解放後の callback 順逆転も抑止する。
- ZeroStripeRange、DeletionQueue / WritebackQueue、ProtectedObject / InitializationWarning、CleanupCandidate も source identity facts に移行済み。
- Cleanup candidate は FileKey identity facts に移行済み。Producer / Reducer の FileKey set、Object reverse index、per-key revision、(DriveIndex, Method) group index で差分更新する。
- IO / Management / Orchestration の Operation / ReadError wrapper exactly-once 監査と Distribution の全対象 state-fact mutation-site 監査は Section 18 のとおり完了。Orchestration Runtime fact の mutation-site / payload / reducer / test 網羅監査も完了。
- Distribution / Orchestration の対象 producer family は移行・監査済み。残る作業は全体の CI workflow / 実 FUSE / Endurance の実行結果を別途記録すること。

## 24. Orchestration mutation / Producer 突合チェックポイント (2026-12-26)

この節は各 Metrics leaf と mutation owner / event / Reducer identity state の対応を記録する。表中の完了判定は実装とテストの対応を確認した範囲を示す。

| Metrics leaf / state | 現行の Producer / mutation owner | 現行実装 | 判定 / 次の作業 |
|---|---|---|---|
| NamespaceObjectCount | `putObject` / `deleteObject` (`object_lock_group.go`) | `OrchestrationObjectMembershipChanged{ObjectID, Present}` | 完了。Reducer `orchestrationObjectIDs` が identity を保持し、重複・no-op を判定して件数を差分更新 |
| HeaderIndexEntries | `putHeader` / `deleteHeader` (`object_lock_group.go`) | `OrchestrationHeaderMembershipChanged{ObjectID, Present}` | 完了。Reducer `orchestrationHeaderIDs` が Object map と独立して identity を保持 |
| DirectoryEntryCount | `directoryEntriesByParent[ParentID][Name]`; `applyOrchestrationDirectoryEntryLocked` | `OrchestrationDirectoryEntryChanged{ParentID, Name, ObjectID, ObjectKind, Present}` | 完了: Create / Mkdir / Symlink / Link / Unlink / Rmdir / Rename / replacement の全 children mutation site。bootstrap: all-Object shared-lock snapshot |
| ProtectedObjectEntries | `orchestrationProtectedObjectIDs`; `applyOrchestrationProtectedObjectLocked` | `OrchestrationProtectedObjectChanged{ObjectID, Present}` | 完了。`addProtected` は新規 ObjectID のみ追加 fact。現行 lifecycle に稼働中の解除経路はなく、Present=false は reducer の no-op / 将来解除用。Bootstrap は ProtectedObjectsMap を seed |
| DeletionQueueEntries | `orchestrationDeletionQueueIDs`; `applyOrchestrationDeletionQueueEntryLocked` | `OrchestrationDeletionQueueEntryChanged{ObjectID, Present}` | 完了。DeletionQueue は ObjectID set。重複 enqueue / absent remove は no-op。Bootstrap は `deletion-queue` source の identity snapshot |
| WritebackQueueEntries | `writebackQueue` FIFO; `applyOrchestrationWritebackQueueEntryLocked` | `OrchestrationWritebackQueueEntryChanged{QueueEntryID, ObjectID, Present}` | 完了。各 enqueue occurrence に単調増加 QueueEntryID。dequeue は exact ID を除去、retry は新 ID で FIFO tail に追加。重複 ObjectID は独立 entry |
| InitializationWarnings | `orchestrationInitializationWarnings`; `applyOrchestrationInitializationWarningLocked` | `OrchestrationInitializationWarningChanged{ObjectID, Reason, Present}` | 完了。identity は ObjectID + reason。完全一致の重複は no-op、同一 Object の別 reason は別 warning。現行 lifecycle に稼働中の解消経路はなく、Present=false は reducer の no-op / 将来解消用。Bootstrap は Warnings slice を seed |
| SymlinkTargetBytes | `symlinkLocked`, `unlinkNamedObject` (`symlink.go`, `unlink.go`) | `OrchestrationSymlinkTargetChanged{ObjectID, TargetBytes, Present}` | 完了。Reducer `symlinkTargetBytesByObject` が prior target length を保持し、追加・置換・削除の合計差分を導出。Producer は削除時に旧 byte 数を渡さない |
| StripeCacheEntries / StripeCacheDataBytes | `runtimeFile` の共通 map mutation 関数（Read-through / Write / Truncate / SetAttr / Evict） | `OrchestrationStripeCacheEntryChanged{ObjectID, StripeID, SizeBytes, Present, Revision}`。map identity と per-Object revision のみを capture。件数 / byte 数は Reducer の `(ObjectID, StripeID) -> SizeBytes` map から導出 | 完了。Producer-side counters と `captureFileRuntimeMetrics` aggregate seed を撤去。stale per-entry revision を無視し、Object removal で identity を cascade delete |
| StripeCacheLockEntries | Stripe lock-set acquire / final release owner | `OrchestrationStripeCacheLockChanged{ObjectID, StripeID, Present, Revision}` | 完了。lock-set mutex 内で membership / revision を確定し、mutex 解放後に Object lock group batch へ capture。group unlock 後に FIFO enqueue。逆順 callback は per-identity revision で stale drop。bootstrap は identity snapshot |
| ZeroStripeRangeCount | `replaceZeroStripeRangesLocked` / `removeZeroStripeRangeLocked`; `applyOrchestrationZeroStripeRangeLocked` | `OrchestrationZeroStripeRangeChanged{ObjectID, Range{Start,End}, Present}` | 完了。Reducer は Object ごとの range identity set から件数を差分導出。Write stripe materialization split は対象 range の remove / split range add を mutation 成立時に発行。resize / truncate / SetAttr / persistence clear は replacement 成立時に旧 identity remove / 新 identity add を明示発行し、Producer の旧・新 set diff map / sort を撤去。同一 range 列の no-op replacement は無発行。bootstrap は all-Object snapshot。|
| CleanupCandidate* / CleanupCandidates[] | `refreshCleanupCandidatesForObjectLocked` / `removeCleanupCandidates` | `OrchestrationCleanupCandidateFileChanged{FileKey, DriveIndex, Method, SizeBytes, Present, Revision}` | 完了。Reducer は per-FileKey membership / revision と group index を保持。Producer は対象 Object の候補だけを reconcile し、全 Object queue rebuild は bootstrap / permission-generation change 以外で実行しない |

### 24.1 Object map / Header map / Directory entry の実装結果

| Mutation owner | 状態変更の実際の意味 | 現行 Metrics 発行条件 | Reducer 側の保証 |
|---|---|---|---|
| `putObject(id, object)` | ObjectID map entry の追加または置換 | `!existed` のときだけ ObjectID + Present=true | identity set による重複追加 no-op。置換は件数遷移なし |
| `deleteObject(id)` | ObjectID map entry の削除。未登録削除は no-op | `existed` のときだけ ObjectID + Present=false | identity set から削除。存在しない ID は no-op |
| `putHeader(id, value)` | Header index entry の追加または置換 | `!existed` のときだけ独立 Header ObjectID + Present=true | Object map と独立した Header identity set |
| `deleteHeader(id)` | Header index entry の削除。未登録削除は no-op | `existed` のときだけ独立 Header ObjectID + Present=false | Header identity set から削除。存在しない ID は no-op |
| `parent.children[name] = object` | ParentID + Name slot に ObjectID / ObjectKind を登録 | 全 Create / Mkdir / Symlink / Link / Rename add branch で追加 fact | slot 重複は no-op、別 identity による slot 上書きは conflict |
| `delete(parent.children, name)` | ParentID + Name slot の削除 | 全 Unlink / Rmdir / Rename remove / replacement branch で削除 fact | identity が一致する場合のみ削除。未登録削除は no-op、identity 不一致は conflict |

Directory entry の event payload は `ParentID + Name + ObjectID + ObjectKind + Present`。Rename は remove と add の2 fact とし、File / HardLink の Rename は既存 Link + Unlink lifecycle が両端を発行する。Directory / Symlink の直接移動は renameLocked が両端を発行し、destination replacement は removeRenameDestination の kind-specific unlink branch が先に削除 fact を発行する。

Bootstrap は全 Object の shared lock を取得して snapshot cut を確定し、Object map / Header map / Directory parent-name index を別々に seed する。snapshot 中の mutation は bootstrapping pending FIFO に残り、snapshot lock 解放後の mutation は Object lock group 解放後に Publish する。Reducer は初期 Directory entry identity の件数から DirectoryEntryCount を導出し、Producer は集計値を計算しない。`DirectoryEntryContributionChanged` とその Reducer patch は削除済み。

### 24.2 Symlink target の実装結果

- `symlinkLocked` は target データの永続化と Namespace entry 追加が成功した後、ObjectID + target byte length + Present=true を enqueue する。
- `unlinkNamedObject` は Symlink の論理 unlink 成功時に ObjectID + Present=false を enqueue する。削除イベントに旧 byte length は含めず、Reducer が retained prior length を引く。
- 現行 API に Symlink target の in-place replacement 操作はない。Reducer は同一 ObjectID の Present=true / 異なる target length を置換 fact として扱い、旧値との差分を計算する。
- Bootstrap は all-Object shared-lock snapshot から、target が正常にロード済みの Symlink identity と byte length を seed する。Object map / Header map に存在しない Symlink target identity は拒否する。
- Duplicate add / 同一長再通知 / absent remove / target length replacement / bootstrap seed / seed 後の unlink をテストし、CUE は create / remove payload と不正な payload 組合せを検証する。
- `SymlinkTargetContributionChanged` とその RuntimeContribution reducer patch、および `captureInitialRuntimeMetricsLocked` の target byte 合計走査を削除。SymlinkTargetBytes は identity facts からのみ導出する。

### 24.3 ProtectedObject / InitializationWarning の実装結果

| Mutation owner / path | 実際の状態遷移 | Metrics fact | 判定 |
|---|---|---|---|
| `initialize.go` の `state.protectedObjects` への追加 | 起動時 Header / Name / Symlink / Namespace 検証で保護対象 ObjectID を一時 state に追加 | runtime event は出さず、後続 bootstrap snapshot が identity を seed | 完了。初期化途中の一時 state から event queue へ漏らさない |
| `object_lock_group.go` の `addProtected`（`inspect.go` から呼び出し） | ProtectedObjectsMap に ObjectID を追加。既存 ID の再追加は no-op | `OrchestrationProtectedObjectChanged{ObjectID, Present=true}` | 完了。map lock 内で enqueue、lock 解放後に dispatch |
| `create_root.go` | 新規 Orchestration state に空 ProtectedObjectsMap を構築 | 新 layer の bootstrap snapshot は空集合 | 解除イベントではない。既存 layer の map を稼働中に clear する経路ではない |
| `initialize.go` / `inspect.go` の `addInitializationWarning` | (ObjectID, reason) を warnings slice に追加。完全一致のみ重複抑止 | `OrchestrationInitializationWarningChanged{ObjectID, Reason, Present=true}` | 完了。別 reason は別 identity。warningsMu 内で enqueue、lock 解放後に dispatch |
| `hasInitializationWarning` / `snapshotInitializationWarnings` | query / detached copy のみ | event なし | mutation owner ではない |
| `initialize.go` の `layer.warnings = state.warnings` | 初期化完了時に新 layer state へ一括移譲 | SetMetricsPublisher の bootstrap snapshot が identity を seed | 完了 |

全 repo の参照を突合した結果、稼働中に ProtectedObjectsMap から ObjectID を削除する producer、warnings slice から warning を解消する producer、warning を一括 clear する producer は存在しない。削除・解消 event を実際に発行するかのような説明はしない。新しい Orchestration layer の構築による状態初期化は、その layer の初期 snapshot で表現する。

- Reducer は ProtectedObject を ObjectID set、InitializationWarning を (ObjectID, reason) set として保持し、件数を identity 数から差分更新する。
- Bootstrap は Namespace all-Object lock cut の後、ProtectedObjectsMap と warnings slice をそれぞれの専用 lock 下で snapshot。namespace RuntimeContribution の identity arrays に載せ、Object map / Header index との所属整合性、重複 identity、Producer numeric count がゼロであることを検証する。
- Fallback publisher も bootstrap identity events を FIFO の先頭へ追加し、source snapshot と同じ初期状態を再現する。
- Duplicate add / duplicate warning / same Object different reason / reducer removal no-op / unknown Object conflict / bootstrap seed（InitializeRuntimeState / fallback publisher）/ Publish 時に owner lock が解放済みであることをテスト。旧 `ProtectedObjectContributionChanged` / `InitializationWarningContributionChanged` と numeric contribution patch を削除し、旧 MutationID による `updateRuntimeSource` 呼び出しも拒否。
- CUE は identity arrays から aggregate counts を導出し、duplicate ProtectedObject / duplicate warning、Header のない warning、numeric Producer count、空 warning reason を拒否する。

### 24.4 WritebackQueue の実装結果

| Mutation owner | 状態遷移 | Fact event | 判定 |
|---|---|---|---|
| `enqueueDirtyWritebackLocked` | Dirty RuntimeFile の通知 occurrence を FIFO tail に追加。ObjectID 重複は許可 | `OrchestrationWritebackQueueEntryChanged{QueueEntryID, ObjectID, Present=true}` | 完了。`nextWritebackQueueEntryID` を queue lock 下で採番 |
| `dequeueWriteback` | FIFO head の exact entry を除去 | 同じ QueueEntryID / ObjectID で `Present=false` | 完了。Queue lock 解放後に dispatch |
| `requeueWriteback` | 失敗・retry 対象を FIFO tail に再追加 | 新しい QueueEntryID で `Present=true` | 完了。過去の entry identity を再利用しない |
| `snapshotWritebackQueue` | FIFO entry identities の detached copy | event なし | Bootstrap seed 専用 |

- Reducer は QueueEntryID -> ObjectID map を保持。異なる QueueEntryID なら同じ ObjectID を複数保持できる。重複 add / absent remove は no-op、同じ QueueEntryID に異なる ObjectID を結びつける event は conflict。
- Queue entry は Namespace unlink 後も stale notification として残り得るため、ObjectID が現在 Namespace に存在することを reducer の追加条件にしない。Worker が後続 dequeue で stale entry を処理する。
- Bootstrap は writebackQueueMu 下の FIFO snapshot を `writeback-queue` source の `WritebackQueueEntries` として seed。fallback publisher は同じ順序で identity events を送る。Producer numeric count は常にゼロ。
- `enqueueDirtyWritebackLocked` は file lock と Object lock group の内側で immutable fact を enqueue。Publish は group unlock まで defer。dequeue / retry は queue lock を解放してから dispatch。
- FIFO duplicate ObjectID / monotonic ID / dequeue / retry / stale entry / bootstrap / duplicate ID / invalid ID / wrong source / numeric count / Publish outside locks を Go tests で検証し、CUE の event・aggregate 契約にも反映。

### 次回の実装順序

1. Cleanup candidate の FileKey identity reducer を作り、候補集合の全再構築・集計置換を撤去する。
2. IO / Management / Orchestration の Operation / ReadError producer を全 public wrapper・全 return path で監査し、exactly-once と source identity を確認する。
3. 各段階で bootstrap seed、Publish outside owner lock、no-op / retry / idempotency、GetMetrics projection、意味テストを同時に確認する。

Directory entry は fact event 経路へ移行済み。残る Orchestration producer は下記チェックリストと依存グラフで未接続扱いとし、Distribution / Directory entry の完了をもって全レイヤー完了とはしない。


### Distribution Stripe classification source-fact migration (2026-12-28)

- Replaced `DistributionStripeClassificationChanged` with `DistributionStripeStateChanged`. Its payload is limited to `(ObjectID, StripeID, selected Version, Present, Stripe-owned Corrupted)`. Producer-side lookup into `d.versions` and calculation of `Recoverable` / `Corrupted` from Version flags have been removed.
- `Inventory` retains only the selected Version identity and raw Stripe corruption fact. It joins that fact with the retained `DistributionVersionStateChanged` / `DistributionVersionClassificationChanged` state to derive Recoverable / Unrecoverable / Corrupted counters.
- A Version state/classification replacement updates the selected Stripe contribution inside the Reducer when the changed Version is currently selected. No additional Stripe classification event is needed for a Version-only classification change. This is O(1) by `(ObjectID, StripeID, Version)` identity; no sibling Version scan occurs.
- Bootstrap ordering remains Version facts first, followed by current Stripe facts, so each selected Stripe fact resolves against an already retained Version identity. Stripe removal removes only its own retained fact. Version removal removes its selected Stripe contribution if it still points to that Version.
- Regression coverage verifies that changing Version Invalid/Recoverable after the Stripe source fact has been applied updates the Stripe summary without a second Stripe event, and that removal leaves no stale aggregate.
- CUE contract, Go event kind, reducer handler, dependency graph, AGENTS metrics catalog, and producer inventory now use `distribution-stripe-state-changed`.


### Management I/O aggregate

- `GetDetailedStatus` / `Inspect` no longer add per-drive `GetMetrics` responses. The all-drive operation aggregate is maintained inside the Metrics reducer from each accepted `DomainOperationCompleted{DomainIO, DriveID, Name, ...}` fact, including an independent last-1,000 window across all drives.
- `IOReadErrorFileObserved` updates per-drive unique identities and a reducer-owned per-operation cross-drive unique count on first `(DriveID, Operation, FileKey)` observation.
- Management only projects `GetDomainOperations(DomainIO, "")` into the public I/O response; capacity aggregation remains separate and unchanged.


### Management / Reducer projection audit (2026-12-28)

| Projection | Source / reducer ownership | Management responsibility | Test evidence |
|---|---|---|---|
| All-drive I/O operations | `DomainOperationCompleted{DomainIO, DriveID, Name, ...}` updates per-drive and empty-DriveID aggregate states atomically inside `applyDomainOperationLocked`; `IOReadErrorFileObserved` updates per-drive and cross-drive unique FileKey counts in the reducer. | `snapshotIOMetricsAggregate` reads `GetDomainOperations(DomainIO, "")` and converts the retained result. It does not sum per-drive responses. Physical Capacity is reducer-maintained from `DriveObservationChanged`; totals and available-drive count are read from maintained aggregates, not re-summed by Management. | `TestAggregateIOMetricsReadsReducerOwnedCrossDriveState`; `TestInventoryReducesAllDiagnosticDomainEvents` checks cumulative/recent/read-error and cross-drive unique counts. |
| Inspect per-drive orphan count | Distribution reducer retains orphan identities, detail records, and `OrphanChunksByDrive` summary from the same `(DriveIndex, FileKey)` facts. | `Inspect` copies the matching summary row once. `OrphanChunks` details are output-only and are not added to `DriveMonitoringStatus.OrphanChunkCount`. | `TestInspectOrphanChunkCountUsesPerDriveAggregateOnce` creates one orphan per drive and checks details, summaries, and response counts all equal one. |
| Integrity bootstrap | `DistributionIntegrityErrorObserved` is one payload-free observation; `Inventory.Apply` increments the diagnostic count once per accepted event. | Before Publisher attachment Distribution retains individual event values in FIFO order, then dispatches them after attachment. No local numeric pending counter or Count seed. | `TestIntegrityErrorsBeforePublisherAreRetainedAsIndividualFacts`; reducer event test checks exactly one increment per event. |

### Orchestration ZeroStripeRange mutation-boundary audit (2026-12-28)

- `replaceZeroStripeRangesLocked` is called only after the owning mutation has determined the committed replacement. It emits one `Present=false` fact per removed range and one `Present=true` fact per added range; it does not build old/new identity maps, sort, or calculate a set difference. An identical range sequence is a no-op.
- Write materialization split emits the containing range removal and resulting range additions at the split commit boundary. Truncate / SetAttr / resize / persistence-clear paths emit the replacement facts at their successful mutation boundary.
- Facts are captured while the File / Object lock group protects the committed state and dispatched only after the group unlock. Bootstrap seeds the current identity set. Go coverage includes range add/remove, duplicate/no-op, bootstrap, Write split, and Publish outside File / Stripe Cache / Object locks; CUE binds the event to `zero-stripe-range-changed`.

### Distribution Stripe classification source-fact audit (2026-12-28)

- `DistributionStripeStateChanged` carries only `(ObjectID, StripeID, selected Version, Present, Stripe-owned Corrupted)`. Producer paths do not read Version classification flags to construct Stripe metrics.
- Reducer joins the retained selected-Version identity with `DistributionVersionStateChanged` / `DistributionVersionClassificationChanged` facts and replaces only that Stripe's Recoverable / Unrecoverable / Corrupted contribution. Version classification changes update a selected Stripe even when no new Stripe event arrives.
- `TestDistributionVersionAndStripeFactsUpdateSummaryByDelta` verifies the Version fact can change the selected Stripe aggregate independently; `TestStripeStateEventRejectsInvalidIdentityAndRevision` / event validation and CUE's closed Stripe event schema ensure derived classification fields are not producer payload.


## 20. Status / Inspect reference-state events

| Producer | Event | Source identity | Mutation / bootstrap boundary | Lock and reducer ownership |
|---|---|---|---|---|
| `BackgroundDispatcher.Register`, priority update in `Next`, `recordRun` | `BackgroundWorkerStateChanged` | BackgroundWorkerID | registration, effective-priority/deferred-state transition, and each completed RunUnit | dispatcher mutex and runMu are released before per-worker Publish; reducer retains latest state; Dispatcher remains control authority |
| `IO.InitializeDevice`, `IO.GetDeviceStatus`, `IO.monitorDevice` | `DriveObservationChanged` | configured DriveID / WWN | initialization seed and passive/active observation refresh completion | device mutex is released before Publish; reducer retains latest observation and updates the O(1) physical capacity aggregate; the command snapshot derives logical free capacity from the selected retained Drive observations |
| `Management.storeDriveControlState`, `updateDriveControlStateCleanupPolicy` | `DriveControlReferenceChanged` | WWN | control-state replacement and cleanup policy update | cleanupPermissionUpdateMu, placementReservationMu, and driveControlStateMu are released before Publish; Management remains control authority |
| `Orchestration.SetMetricsPublisher` bootstrap, `putHeader`, `deleteHeader`, `Open`, `Release` | `OrchestrationNamespaceObjectChanged` | ObjectID | consistent startup seed, Header replacement/removal, and open-count transition | source lock is released before queue dispatch; reducer retains Namespace source facts for Inspect |

Management `GetMetrics`, `GetDetailedStatus`, and `Inspect` consume these reducer-owned reference snapshots. They do not query Dispatcher control-state snapshots, `IO.GetDeviceStatus()`, or `Orchestration.InspectNamespace()` while assembling those responses.
