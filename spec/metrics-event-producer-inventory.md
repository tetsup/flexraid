# Metrics イベント発行元・状態遷移インベントリ

この文書はイベント追加関数の呼び出し元単位で網羅性を確認する台帳。行の単位は Go ソース上の発行呼び出し箇所（関数＋呼び出し式）とする。行番号は生成時点の参考値であり、関数名と呼び出し式を主キーとする。

判定:
- 発行あり・意味確認待ち: 呼び出しは存在するが、状態変更との一対一対応、payload の正確性、Publish 時のロック状態、reducer 反映テストは未確認。
- 旧集計イベント `captureObjectMetricsLocked` / `DistributionStripeContributionChanged`: **撤去済み**。Version / Stripe fact events と reducer-owned state に置換済み。
- 初期 seed: 起動時の一貫した初期状態を reducer に投入する経路。runtime producer と分けて扱う。
- FAIL: 呼び出しはあるが publisher 未接続などにより event が実際には発行されない。


## 1. Distribution: enqueueMetricsEvents 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/cleanup_physical_version.go:98 | CleanupPhysicalVersion | d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/cleanup_physical_version.go:138 | removePhysicalCleanupLocationLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: versionKey.objectID, StripeID: versionKey.stripeID, Version: versionKey.version, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/delete_object_physical_data.go:53 | deleteObjectPhysicalData | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/delete_object_physical_data.go:59 | deleteObjectPhysicalData | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/delete_object_physical_data.go:69 | deleteObjectPhysicalData | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: key.stripeID, Version: versionID, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/delete_object_physical_data.go:75 | deleteObjectPhysicalData | d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/delete_physical_location.go:35 | deletePhysicalLocation | d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/delete_physical_location.go:55 | removeObjectFileLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: objectID, StripeID: key.stripeID, Version: versionNo, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/delete_physical_location.go:72 | removeObjectFileLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:284 | selectObjectVersionsLocked | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:287 | selectObjectVersionsLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:321 | selectStripeVersionLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: key.objectID, StripeID: key.stripeID, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:331 | selectStripeVersionLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: key.objectID, StripeID: key.stripeID, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:334 | selectStripeVersionLocked | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: key.objectID, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:360 | commitStripeSetSelectionLocked | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:368 | commitStripeSetSelectionLocked | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:503 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: key.objectID, StripeID: key.stripeID, Version: version, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:507 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionObjectIndexChanged{ObjectID: objectID, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:509 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionCurrentStripeChanged{ObjectID: objectID, StripeID: stripeID, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:514 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionOrphanChanged{FileKey: location.key, DriveIndex: location.ioIndex, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:520 | SetMetricsPublisher | d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: objectID, Count: d.stripeLockCountByObject[objectID]}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:558 | publishPhysicalFileRemoved | d.enqueueMetricsEvents(metrics.PhysicalFileRemovedMissing{FileKey: location.key}) | 発行あり・意味確認待ち |
| pkg/distribution/distribution.go:560 | publishPhysicalFileRemoved | d.enqueueMetricsEvents(metrics.PhysicalFileRemoved{FileKey: location.key}) | 発行あり・意味確認待ち |
| pkg/distribution/locks.go:58 | lockStripe | d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: key.objectID, Count: d.stripeLockCountByObject[key.objectID]}) | 発行あり・意味確認待ち |
| pkg/distribution/locks.go:78 | lockStripe | d.enqueueMetricsEvents(metrics.DistributionStripeLockCountChanged{ObjectID: key.objectID, Count: d.stripeLockCountByObject[key.objectID]}) | 発行あり・意味確認待ち |
| pkg/distribution/metrics.go | captureObjectMetricsLocked | 削除済み | 旧 whole-Object scan / aggregate replacement を撤去 |
| pkg/distribution/metrics.go:78 | enqueueChunkCacheResidency | d.enqueueMetricsEvents(metrics.DistributionChunkCacheResidencyChanged{ObjectID: objectID, StripeID: stripeID, Version: version, ChunkIndex: uint8(chunk), Source: source, ByteLength: uint64(len(location.data)), Present: present}) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:104 | ReadStripe | d.enqueueMetricsEvents(metrics.PhysicalFileMissingConfirmed{FileKey: location.key}) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:296 | repairStripe | d.enqueueMetricsEvents(metrics.PhysicalFileRestored{FileKey: fileKey}) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:154 | writeStripeLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: false}) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:191 | writeStripeLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: true}) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:243 | writeStripeLocked | d.enqueueMetricsEvents(metrics.PhysicalFileCreated{FileKey: writeRequest.request.Key}) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:266 | writeStripeLocked | d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: true}) | 発行あり・意味確認待ち |


## 2. Distribution: enqueueChunkCacheResidency 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/cleanup_physical_version.go:132 | removePhysicalCleanupLocationLocked | d.enqueueChunkCacheResidency(versionKey.objectID, versionKey.stripeID, versionKey.version, number, metrics.DistributionChunkCacheVersion, existing, false) | 発行あり・意味確認待ち |
| pkg/distribution/delete_object_physical_data.go:57 | deleteObjectPhysicalData | d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, false) | 発行あり・意味確認待ち |
| pkg/distribution/delete_object_physical_data.go:67 | deleteObjectPhysicalData | d.enqueueChunkCacheResidency(objectID, key.stripeID, versionID, chunk, metrics.DistributionChunkCacheVersion, location, false) | 発行あり・意味確認待ち |
| pkg/distribution/delete_physical_location.go:48 | removeObjectFileLocked | d.enqueueChunkCacheResidency(objectID, key.stripeID, versionNo, chunk, metrics.DistributionChunkCacheVersion, location, false) | 発行あり・意味確認待ち |
| pkg/distribution/delete_physical_location.go:67 | removeObjectFileLocked | d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, chunk, metrics.DistributionChunkCacheCurrent, location, false) | 発行あり・意味確認待ち |
| pkg/distribution/evict_chunk_payload_cache.go:106 | EvictChunkPayloadCache | d.enqueueChunkCacheResidency(objectID, stripeID, stripe.version, no, metrics.DistributionChunkCacheCurrent, location, false) | 発行あり・意味確認待ち |
| pkg/distribution/evict_chunk_payload_cache.go:120 | EvictChunkPayloadCache | d.enqueueChunkCacheResidency(key.objectID, key.stripeID, versionID, no, metrics.DistributionChunkCacheVersion, location, false) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:152 | writeStripeLocked | d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:188 | writeStripeLocked | d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:263 | writeStripeLocked | d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false) | 発行あり・意味確認待ち |


## 3. Distribution: 旧集計イベントの呼び出し元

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
| pkg/distribution/cleanup_physical_version.go:80 | CleanupPhysicalVersion | d.recordChunkOperation("Delete", err) | 発行あり・意味確認待ち |
| pkg/distribution/cleanup_physical_version.go:86 | CleanupPhysicalVersion | d.recordChunkOperation("Preserve", err) | 発行あり・意味確認待ち |
| pkg/distribution/delete_physical_location.go:26 | deletePhysicalLocation | d.recordChunkOperation("Delete", deleteErr) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:98 | ReadStripe | d.recordChunkOperation("Read", readErr) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:260 | repairStripe | d.recordChunkOperation("Delete", removeErr) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:273 | repairStripe | d.recordChunkOperation("Write", err) | 発行あり・意味確認待ち |
| pkg/distribution/sync_object.go:92 | SyncObject | d.recordChunkOperation("Sync", syncErr) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:230 | writeStripeLocked | d.recordChunkOperation("Write", result.err) | 発行あり・意味確認待ち |


## 6. Distribution: Integrity event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/distribution.go:106 | New | d.recordIntegrityError() | FAIL: New 時点で publisher 未接続のため破棄 |
| pkg/distribution/distribution.go:112 | New | d.recordIntegrityError() | FAIL: New 時点で publisher 未接続のため破棄 |
| pkg/distribution/distribution.go:117 | New | d.recordIntegrityError() | FAIL: New 時点で publisher 未接続のため破棄 |
| pkg/distribution/distribution.go:137 | New | d.recordIntegrityError() | FAIL: New 時点で publisher 未接続のため破棄 |
| pkg/distribution/distribution.go:143 | New | d.recordIntegrityError() | FAIL: New 時点で publisher 未接続のため破棄 |
| pkg/distribution/distribution.go:149 | New | d.recordIntegrityError() | FAIL: New 時点で publisher 未接続のため破棄 |
| pkg/distribution/distribution.go:157 | New | d.recordIntegrityError() | FAIL: New 時点で publisher 未接続のため破棄 |
| pkg/distribution/distribution.go:164 | New | d.recordIntegrityError() | FAIL: New 時点で publisher 未接続のため破棄 |
| pkg/distribution/read_stripe.go:112 | ReadStripe | d.recordIntegrityError() | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:123 | ReadStripe | d.recordIntegrityError() | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:133 | ReadStripe | d.recordIntegrityError() | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:151 | ReadStripe | d.recordIntegrityError() | 発行あり・意味確認待ち |


## 7. Distribution: Recovery event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/read_stripe.go:124 | ReadStripe | d.recordRecovery(false) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:134 | ReadStripe | d.recordRecovery(false) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:152 | ReadStripe | d.recordRecovery(false) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:160 | ReadStripe | d.recordRecovery(true) | 発行あり・意味確認待ち |


## 8. Orchestration: updateRuntimeSource 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/orchestration/cleanup.go:373 | rebuildCleanupCandidateQueue | layer.updateRuntimeSource("cleanup-candidates", metrics.MutationCleanupCandidateChanged, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/create.go:130 | createLocked | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { memory.DirectoryEntryCount++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/inspect.go:91 | addInitializationWarning | layer.updateRuntimeSource("initialization-warnings", metrics.MutationInitializationWarningChanged, func(memory *RuntimeMemoryMetrics) { memory.InitializationWarnings++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/link.go:157 | linkLocked | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { memory.DirectoryEntryCount++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/metrics.go:246 | replaceFileRuntimeMetrics | layer.updateRuntimeSource("file-cache:"+key, metrics.MutationStripeCacheEntryChanged, func(value *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/metrics.go:250 | replaceFileRuntimeMetrics | layer.updateRuntimeSource("file-zero-ranges:"+key, metrics.MutationZeroRangeChanged, func(value *RuntimeMemoryMetrics) { value.ZeroStripeRangeCount = next.ZeroStripeRangeCount }) | 発行あり・意味確認待ち |
| pkg/orchestration/metrics.go:251 | replaceFileRuntimeMetrics | layer.updateRuntimeSource("file-cache-locks:"+key, metrics.MutationCacheLockChanged, func(value *RuntimeMemoryMetrics) { value.StripeCacheLockEntries = next.StripeCacheLockEntries }) | 発行あり・意味確認待ち |
| pkg/orchestration/mkdir.go:107 | mkdirLocked | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { memory.DirectoryEntryCount++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/object_lock_group.go:513 | putObject | layer.updateRuntimeSource("namespace", metrics.MutationNamespaceObjectCreatedRemoved, func(memory *RuntimeMemoryMetrics) { memory.NamespaceObjectCount++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/object_lock_group.go:530 | deleteObject | layer.updateRuntimeSource("namespace", metrics.MutationNamespaceObjectCreatedRemoved, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/object_lock_group.go:574 | putHeader | layer.updateRuntimeSource("namespace", metrics.MutationNamespaceObjectCreatedRemoved, func(memory *RuntimeMemoryMetrics) { memory.HeaderIndexEntries++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/object_lock_group.go:588 | deleteHeader | layer.updateRuntimeSource("namespace", metrics.MutationNamespaceObjectCreatedRemoved, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/object_lock_group.go:612 | addProtected | layer.updateRuntimeSource("protected-objects", metrics.MutationProtectedObjectChanged, func(memory *RuntimeMemoryMetrics) { memory.ProtectedObjectEntries++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/object_lock_group.go:641 | enqueueDeletion | layer.updateRuntimeSource("deletion-queue", metrics.MutationDeletionQueueChanged, func(memory *RuntimeMemoryMetrics) { memory.DeletionQueueEntries++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/object_lock_group.go:652 | removeDeletion | layer.updateRuntimeSource("deletion-queue", metrics.MutationDeletionQueueChanged, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/rename.go:260 | removeRenameDestination | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/rmdir.go:97 | rmdirLocked | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/symlink.go:118 | symlinkLocked | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { memory.DirectoryEntryCount++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/symlink.go:119 | symlinkLocked | layer.updateRuntimeSource("namespace", metrics.MutationSymlinkTargetChanged, func(memory *RuntimeMemoryMetrics) { memory.SymlinkTargetBytes += uint64(len(request.Target)) }) | 発行あり・意味確認待ち |
| pkg/orchestration/unlink.go:133 | unlinkFile | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/unlink.go:167 | unlinkNamedObject | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/unlink.go:174 | unlinkNamedObject | layer.updateRuntimeSource("namespace", metrics.MutationSymlinkTargetChanged, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/unlink.go:211 | unlinkHardLink | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/unlink.go:218 | unlinkHardLink | layer.updateRuntimeSource("namespace", metrics.MutationDirectoryEntryAddedRemoved, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/writeback.go:33 | enqueueDirtyWritebackLocked | layer.updateRuntimeSource("writeback-queue", metrics.MutationWritebackQueueChanged, func(memory *RuntimeMemoryMetrics) { memory.WritebackQueueEntries++ }) | 発行あり・意味確認待ち |
| pkg/orchestration/writeback.go:49 | dequeueWriteback | layer.updateRuntimeSource("writeback-queue", metrics.MutationWritebackQueueChanged, func(memory *RuntimeMemoryMetrics) { | 発行あり・意味確認待ち |
| pkg/orchestration/writeback.go:125 | requeueWriteback | layer.updateRuntimeSource("writeback-queue", metrics.MutationWritebackQueueChanged, func(memory *RuntimeMemoryMetrics) { memory.WritebackQueueEntries++ }) | 発行あり・意味確認待ち |


## 9. Distribution: logOperation 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/capacity.go:33 | GetCapacity | defer func() { logOperation(d, "GetCapacity", started, err, "drives", len(d.ios)) }() | 発行あり・意味確認待ち |
| pkg/distribution/cleanup_physical_version.go:45 | CleanupPhysicalVersion | logOperation(d, "CleanupPhysicalVersion", started, err, | 発行あり・意味確認待ち |
| pkg/distribution/delete_object.go:43 | DeleteObject | logOperation(d, "DeleteObject", started, err, | 発行あり・意味確認待ち |
| pkg/distribution/evict_chunk_payload_cache.go:25 | EvictChunkPayloadCache | defer func() { logOperation(d, "EvictChunkPayloadCache", started, err) }() | 発行あり・意味確認待ち |
| pkg/distribution/get_stripe_info.go:28 | GetStripeInfo | logOperation(d, "GetStripeInfo", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID) | 発行あり・意味確認待ち |
| pkg/distribution/list_object_physical_versions.go:44 | ListObjectPhysicalVersions | logOperation(d, "ListObjectPhysicalVersions", started, err, "object_id", request.ObjectID.String(), "versions", len(response.Versions)) | 発行あり・意味確認待ち |
| pkg/distribution/list_objects.go:16 | ListObjects | defer func() { logOperation(d, "ListObjects", started, err, "objects", len(response.ObjectIDs)) }() | 発行あり・意味確認待ち |
| pkg/distribution/list_stripe_infos.go:32 | ListStripeInfos | logOperation(d, "ListStripeInfos", started, err, "object_id", request.ObjectID.String(), "stripes", len(response.Stripes)) | 発行あり・意味確認待ち |
| pkg/distribution/object_drive_indexes.go:27 | ObjectDriveIndexes | logOperation(d, "ObjectDriveIndexes", started, err, "object_id", request.ObjectID.String(), "drives", len(response.IOIndexes)) | 発行あり・意味確認待ち |
| pkg/distribution/read_stripe.go:31 | ReadStripe | logOperation(d, "ReadStripe", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "bytes", len(response.Data)) | 発行あり・意味確認待ち |
| pkg/distribution/sync_object.go:29 | SyncObject | logOperation(d, "SyncObject", started, err, "object_id", request.ObjectID.String(), "synced_chunks", response.SyncedChunks) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe.go:38 | writeStripe | logOperation(d, "WriteStripe", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "bytes", len(request.Data)) | 発行あり・意味確認待ち |
| pkg/distribution/write_stripe_set.go:39 | WriteStripeSet | logOperation(d, "WriteStripeSet", started, err, | 発行あり・意味確認待ち |


## 10. Operation event wrapper の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/orchestration/cleanup.go:70 | cleanup | defer func() { layer.recordOperation("Cleanup", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/create.go:30 | Create | defer func() { layer.recordOperation("Create", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/evict_clean_stripe_cache.go:30 | EvictCleanStripeCache | defer func() { layer.recordOperation("EvictCleanStripeCache", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/flush.go:32 | Flush | defer func() { o.recordOperation("Flush", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/getattr.go:44 | GetAttr | defer func() { layer.recordOperation("GetAttr", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/inspect_namespace.go:59 | InspectNamespace | defer func() { layer.recordOperation("InspectNamespace", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/link.go:42 | Link | layer.recordOperation("Link", started, err) | 発行あり・意味確認待ち |
| pkg/orchestration/lookup.go:35 | Lookup | defer func() { layer.recordOperation("Lookup", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/metrics.go:362 | GetMetrics | defer func() { layer.recordOperation("GetMetrics", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/mkdir.go:34 | Mkdir | defer func() { layer.recordOperation("Mkdir", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/open.go:62 | Open | defer func() { layer.recordOperation("Open", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/open.go:149 | Release | defer func() { layer.recordOperation("Release", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/orchestration.go:35 | SetCleanupPermissionStore | defer func() { layer.recordOperation("SetCleanupPermissionStore", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/read.go:36 | Read | defer func() { layer.recordOperation("Read", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/readdir.go:35 | ReadDir | defer func() { layer.recordOperation("ReadDir", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/readlink.go:33 | ReadLink | defer func() { layer.recordOperation("ReadLink", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/rename.go:40 | Rename | layer.recordOperation("Rename", started, err) | 発行あり・意味確認待ち |
| pkg/orchestration/rmdir.go:32 | Rmdir | defer func() { layer.recordOperation("Rmdir", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/setattr.go:45 | SetAttr | defer func() { layer.recordOperation("SetAttr", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/statfs.go:38 | StatFs | defer func() { layer.recordOperation("StatFs", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/symlink.go:37 | Symlink | defer func() { layer.recordOperation("Symlink", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/truncate.go:29 | Truncate | defer func() { layer.recordOperation("Truncate", started, err) }() | 発行あり・意味確認待ち |
| pkg/orchestration/unlink.go:32 | Unlink | layer.recordOperation("Unlink", started, err) | 発行あり・意味確認待ち |
| pkg/orchestration/writeback.go:70 | WritebackNext | defer func() { layer.recordOperation("WritebackNext", started, err) }() | 発行あり・意味確認待ち |
| pkg/io/delete.go:26 | Delete | layer.recordOperation(OperationDelete, started, err, 0) | 発行あり・意味確認待ち |
| pkg/io/list_chunks.go:23 | ListChunks | layer.recordOperation(OperationListChunks, started, err, readErrors) | 発行あり・意味確認待ち |
| pkg/io/preserve.go:32 | Preserve | layer.recordOperation(OperationPreserve, started, err, 0) | 発行あり・意味確認待ち |
| pkg/io/read.go:27 | Read | layer.recordOperation(OperationRead, started, err, readErrors) | 発行あり・意味確認待ち |
| pkg/io/scan_headers.go:22 | ScanHeaders | layer.recordOperation(OperationScanHeaders, started, err, readErrors) | 発行あり・意味確認待ち |
| pkg/io/sync.go:26 | Sync | layer.recordOperation(OperationSync, started, err, 0) | 発行あり・意味確認待ち |
| pkg/io/write.go:34 | Write | layer.recordOperation(OperationWrite, started, err, 0) | 発行あり・意味確認待ち |
| pkg/management/evict_clean_stripe_cache.go:20 | EvictCleanStripeCache | defer func() { layer.recordOperation("EvictCleanStripeCache", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:203 | Cleanup | defer func() { layer.recordOperation("Cleanup", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:218 | Create | defer func() { layer.recordOperation("Create", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:233 | Flush | defer func() { layer.recordOperation("Flush", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:248 | Fsync | defer func() { layer.recordOperation("Fsync", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:263 | GetAttr | defer func() { layer.recordOperation("GetAttr", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:278 | Link | defer func() { layer.recordOperation("Link", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:293 | Lookup | defer func() { layer.recordOperation("Lookup", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:308 | Mkdir | defer func() { layer.recordOperation("Mkdir", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:323 | Open | defer func() { layer.recordOperation("Open", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:338 | Release | defer func() { layer.recordOperation("Release", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:353 | Read | defer func() { layer.recordOperation("Read", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:368 | ReadDir | defer func() { layer.recordOperation("ReadDir", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:383 | ReadLink | defer func() { layer.recordOperation("ReadLink", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:398 | Rename | defer func() { layer.recordOperation("Rename", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:413 | Rmdir | defer func() { layer.recordOperation("Rmdir", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:428 | SetAttr | defer func() { layer.recordOperation("SetAttr", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:443 | StatFs | defer func() { layer.recordOperation("StatFs", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:458 | Symlink | defer func() { layer.recordOperation("Symlink", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:473 | Truncate | defer func() { layer.recordOperation("Truncate", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:488 | Unlink | defer func() { layer.recordOperation("Unlink", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/management.go:503 | Write | defer func() { layer.recordOperation("Write", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/orchestration_cleanup_worker.go:38 | RunUnit | defer func() { layer.recordOperation("OrchestrationCleanup", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/orchestration_writeback_worker.go:46 | RunUnit | defer func() { layer.recordOperation("OrchestrationWriteback", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/startup.go:270 | nextBackgroundUnit | defer func() { layer.recordOperation("BackgroundDispatch", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/status.go:140 | GetStatus | defer func() { layer.recordOperation("GetStatus", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/status.go:184 | GetDetailedStatus | defer func() { layer.recordOperation("GetDetailedStatus", started, err) }() | 発行あり・意味確認待ち |
| pkg/management/status.go:305 | Inspect | defer func() { layer.recordOperation("Inspect", started, err) }() | 発行あり・意味確認待ち |


## 11. Operation event wrapper (metadata) の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/orchestration/flush.go:167 | Fsync | o.recordOperationWithMetadata("Fsync", started, err, shared.TraceMetadata{ObjectID: objectID}) | 発行あり・意味確認待ち |
| pkg/orchestration/write.go:32 | Write | layer.recordOperationWithMetadata("Write", started, err, shared.TraceMetadata{ObjectID: request.ObjectID.String()}) | 発行あり・意味確認待ち |


## 12. Orchestration: ReadError event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/orchestration/validate_stripe_layout.go:83 | readStripeValidatedWithVersion | defer func() { layer.recordReadError(objectID, err) }() | 発行あり・意味確認待ち |


## 13. IO: ReadError FileKey event の呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/io/list_chunks.go:40 | ListChunks | layer.recordReadErrorFile(OperationListChunks, key) | 発行あり・意味確認待ち |
| pkg/io/read.go:46 | Read | layer.recordReadErrorFile(OperationRead, request.Key) | 発行あり・意味確認待ち |
| pkg/io/scan_headers.go:39 | ScanHeaders | layer.recordReadErrorFile(OperationScanHeaders, key) | 発行あり・意味確認待ち |


## 14. 明示的な publishMetricsEvent 呼び出し元

| 呼び出し元 | 関数 | 呼び出し式 | 初期判定 |
|---|---|---|---|
| pkg/distribution/metrics.go:112 | publishObjectMetrics | d.publishMetricsEvent(context.Background(), event) | 発行あり・意味確認待ち |
| pkg/orchestration/metrics.go:275 | recordOperationWithMetadata | layer.publishMetricsEvent(context.Background(), metrics.OperationCompleted{ | 発行あり・意味確認待ち |
| pkg/orchestration/metrics.go:291 | recordOperation | layer.publishMetricsEvent(context.Background(), metrics.OperationCompleted{ | 発行あり・意味確認待ち |
| pkg/orchestration/metrics.go:307 | recordReadError | layer.publishMetricsEvent(context.Background(), metrics.ReadErrorObserved{ | 発行あり・意味確認待ち |
| pkg/orchestration/unlink.go:51 | Unlink | layer.publishMetricsEvent(request.Context, metrics.NamespaceUnlinked{ObjectID: unlinkedObjectID}) | 発行あり・意味確認待ち |


## 15. 初期 seed 経路

| 呼び出し元 | 内容 | 判定 |
|---|---|---|
| pkg/distribution/distribution.go:New | 起動時の物理 inventory scan 中に不正 metadata を検出して recordIntegrityError を呼ぶ（8 箇所） | FAIL: publisher 未接続で recordIntegrityError は no-op。初期 error count を保持し、publisher 接続時に DistributionIntegrityErrorObserved{Count:n} として seed する必要あり |
| pkg/management/metrics_events.go:connectMetricsEvents | Distribution の初期 FileKey を PhysicalFileCreated として投入 | 初期 seed・整合性境界の検証待ち |
| pkg/distribution/distribution.go:SetMetricsPublisher | Version / Object / Current Stripe / Orphan / Stripe lock / Version detail を fact event で seed | 接続済み。旧 whole-Object aggregate seed は撤去済み |

## 16. 状態変更に対して追加が必要なイベント契約

5種類のイベント契約は spec/metrics_domains.cue に定義済みで fixture も追加済み。Go event type / producer / reducer / semantic test は未実装。既存の membership event があることを理由に PASS にしない。

| 必要イベント | 発行すべき状態変更箇所 | 最小 payload | reducer が保持・更新するもの |
|---|---|---|---|
| DistributionVersionStateChanged | Version record の新規作成・置換・削除：writeStripeLocked、removePhysicalCleanupLocationLocked、removeWriteStartVersion、New seed | ObjectID, StripeID, Version, layoutType, numChunks, ChunkSize, TotalLength, ExpectedChunkCount, Invalid, Recoverable, Present | Version detail と Version summary |
| DistributionVersionChunkChanged | Version chunks map 追加・削除：writeStripeLocked、repairStripe、removeObjectFileLocked、removePhysicalCleanupLocationLocked、deleteObjectPhysicalData | ObjectID, StripeID, Version, ChunkIndex, FileKey, Present, SizeBytes | RegisteredFileKeys / PresentChunkCount |
| DistributionVersionMissingChanged | missing map 追加・削除：markChunkMissing、markChunkPresent、repairStripe、removeObjectFileLocked、removePhysicalCleanupLocationLocked | ObjectID, StripeID, Version, ChunkIndex, Missing | MissingChunkIndexes / MissingChunkCount |
| DistributionVersionClassificationChanged | invalid / recoverable 更新：New、markStripeUnrecoverableLocked、ReadStripe、repairStripe、removeObjectFileLocked、removeWriteStartVersion | ObjectID, StripeID, Version, Invalid, Recoverable | Recoverable / Unrecoverable / Incomplete Version counts |
| DistributionStripeClassificationChanged | Current Stripe 選択 Version・Corrupted・Recoverable 分類の変更：selectStripeVersionLocked、commitStripeSetSelectionLocked、ReadStripe、repairStripe | ObjectID, StripeID, present, Version, Recoverable, Corrupted | Current Stripe detail と Stripe classification counts |
| DistributionObjectIndexChanged(Present=false) | selectStripeVersionLocked が最後の Stripe を削除して d.objects の Object key も削除する分岐 | ObjectID, Present=false | ObjectIndexEntries の減算。現状イベントなし |

既存の DistributionCurrentStripeChanged は current Stripe map membership 専用。既存 Stripe の選択 Version や分類値の更新を代替しない。DistributionVersionMembershipChanged も Version map membership 専用で、Version detail の内容変更を代替しない。

## 17. 旧 captureObjectMetricsLocked 呼び出し元と移行先

この節の callsite は Distribution 移行前の履歴台帳である。全行の旧呼び出しは撤去済み。現行 Distribution Producer は Section 21 / 23 を正とする。Orchestration の現行 Producer は Section 1 / 2 および AGENTS.md の進捗チェックポイントを参照。

| 呼び出し元 | 直前の状態変更 | 必要な差分イベント | 現状 |
|---|---|---|---|
| cleanup_physical_version.go:100 CleanupPhysicalVersion | 1 FileKey を Version.chunks / missing または orphans から削除。Version が空なら record も削除 | VersionChunkChanged、該当時 VersionMissingChanged、空になった場合 VersionStateChanged(present=false)、OrphanChanged | CacheResidency / VersionMembership / Orphan は一部あり。chunk/missing/detail event 不足 |
| delete_object_physical_data.go:78 deleteObjectPhysicalData | Object の current Stripe、全 Version、全 orphan、payload を削除 | ObjectIndexChanged、CurrentStripeChanged、VersionStateChanged、VersionChunkChanged、VersionMissingChanged、OrphanChanged、CacheResidencyChanged | membership / orphan / cache は一部あり。Version/Stripe detail state の削除 event 不足 |
| delete_physical_location.go:37 deletePhysicalLocation | FileKey に一致する Version/current Stripe chunk と orphan entry を削除。Version recoverable=false、空 Stripe は削除 | VersionChunkChanged、VersionMissingChanged、VersionClassificationChanged、VersionStateChanged(present=false)、CurrentStripeChanged(present=false)、OrphanChanged、CacheResidencyChanged | membership/cache/orphan は一部あり。chunk/missing/classification detail event 不足 |
| distribution.go:293 selectObjectVersionsLocked | Object の current Stripe selection を全解除して Version candidates から再選択 | CurrentStripeChanged membership + StripeClassificationChanged + ObjectIndexChanged | membership event と旧 Object 集計のみ。既存 Stripe の selection replacement event 不足 |
| distribution.go:519 SetMetricsPublisher | publisher 接続時の既存 Object / Stripe / Version / Orphan / lock 状態を seed | VersionStateChanged + VersionChunkChanged + VersionMissingChanged + VersionClassificationChanged + StripeClassificationChanged + membership/orphan/lock seed | Version membership / index / orphan / lock + 旧集計のみ。detail seed 不足 |
| prepare_write_start.go:130 removeWriteStartVersion | 対象 Version の recoverable=false | VersionClassificationChanged | 旧集計置換のみ。分類 event 不足 |
| read_stripe.go:127 ReadStripe | parity chunk 長不一致で Current Stripe corrupted=true | StripeClassificationChanged(corrupted=true) | 旧集計置換のみ |
| read_stripe.go:137 ReadStripe | mirror chunk 長超過で Current Stripe corrupted=true | StripeClassificationChanged(corrupted=true) | 旧集計置換のみ |
| read_stripe.go:149 ReadStripe | restoreStripe failure で Current Stripe corrupted=true | StripeClassificationChanged(corrupted=true) | 旧集計置換のみ |
| read_stripe.go:163 ReadStripe | Missing chunk を検出した読み取り後、Current Stripe corrupted=true | StripeClassificationChanged(corrupted=true) | 旧集計置換のみ |
| read_stripe.go:176 ReadStripe | recovery 後に対象 Version recoverable=true | VersionClassificationChanged(recoverable=true) | 旧集計置換のみ |
| read_stripe.go:192 markChunkMissing | Version.missing[chunk]=true | VersionMissingChanged(missing=true) | PhysicalFileMissingConfirmed は ReadStripe で発行。detail Missing event 不足 |
| read_stripe.go:203 markChunkPresent | Version.missing[chunk] を削除 | VersionMissingChanged(missing=false)。以前 missing なら PhysicalFileRestored | いずれも発行なし。外部復旧を Read で確認した場合の restored event も欠落 |
| read_stripe.go:221 markStripeUnrecoverableLocked | Version.recoverable=false | VersionClassificationChanged(recoverable=false) | 旧集計置換のみ |
| read_stripe.go:293 repairStripe | 修復 Write 成功後、Current / Version chunks に location を登録し missing を削除 | VersionChunkChanged(present=true)、該当時 VersionMissingChanged(missing=false)、PhysicalFileRestored または PhysicalFileCreated | PhysicalFileRestored は wasMissing の場合のみ。chunk/missing event 不足 |
| read_stripe.go:310 repairStripe | repair 完了後 Current Stripe corrupted=false | StripeClassificationChanged(corrupted=false) | 旧集計置換のみ |
| write_stripe.go:157 writeStripeLocked | 不完全な既存 Version の全 chunk を削除し Version record を削除 | VersionChunkChanged(present=false)、VersionStateChanged(present=false)、membership/cache removal | CacheResidency / VersionMembership はあり。Version detail/chunk event 不足 |
| write_stripe.go:194 writeStripeLocked | 部分書き込みの Version record を作成・置換。recoverable=false、written chunks を登録 | VersionStateChanged(present=true)、VersionChunkChanged(present=true) per chunk | VersionMembership / CacheResidency は一部あり。Version state/chunk event 不足 |
| write_stripe.go:271 writeStripeLocked | Version record を recoverable=true で確定。Stripe 0 commit selection が失敗した分岐 | VersionStateChanged、VersionClassificationChanged、必要時 StripeClassificationChanged | 旧集計置換のみ |
| write_stripe.go:276 writeStripeLocked | Version record を recoverable=true で確定し commitStripeIDs の Current Stripe selection を更新 | VersionStateChanged、VersionChunkChanged per chunk、VersionClassificationChanged、StripeClassificationChanged per selected Stripe | VersionMembership / PhysicalFileCreated / CurrentStripe membership は一部あり |

ReadStripe の markChunkPresent は物理 read が成功し既存 Missing を解除した事実を検知できる境界。Missing が存在した場合は PhysicalFileRestored も同じ確定境界から発行する。repairStripe の FileKey inventory event は既存 Missing の復旧と新規登録を混同せず、実際の旧 inventory 状態に応じて選択する。

## 18. 未完了の監査項目

- 上記全呼び出し元について、状態変更箇所とイベント発行の順序・条件・payload 値を関数内の分岐単位で照合する。
- Distribution の全 state write を Version / Current Stripe / Orphan / Cache residency / lock のイベント契約に対応付け、未対応 write をゼロにする。
- captureObjectMetricsLocked の全呼び出しは差分イベントへ置換し、runtime 経路から撤去済み。
- startup seed は runtime mutation と分離し、同一の retained record を構築する。
- Orchestration / IO / Management の各 wrapper 呼び出し元について、全成功・失敗 exit path で一度だけ event が発行されることを確認する。
- producer ごとの event/reducer 対応テストを追加し、コメント照合だけでなく reducer の最終値を検証する。
- Distribution New の初期 Integrity error 8 箇所は現状 publish されない。初期 error count を bootstrap event として reducer に seed する。
- publishPhysicalFileRemoved は writeStripeLocked / CleanupPhysicalVersion / deletePhysicalLocation から呼ばれ、内部で Version chunks を走査して Missing/Present を再判定する。呼び出し元で確定した状態を payload として渡す契約に改める。
- Distribution operation event の early return / error path を含む exactly-once 性は未検証。
 
## 19. Metrics API 自身の operation event 扱い

| API | 現状 | 判定 |
|---|---|---|
| Distribution.GetMetrics | operation event wrapper なし | GetMetrics 自身を診断対象外とするか契約確認待ち |
| IO.GetMetrics | operation event なし。実装コメントで観測自体をカウンター対象外としている | 明示的な除外候補 |
| Orchestration.GetMetrics | recordOperation("GetMetrics") を発行 | IO / Management / Distribution と扱いが不一致 |
| Management.GetMetrics | operation event wrapper なし | GetMetrics 自身を診断対象外とするか契約確認待 |

GetMetrics の自己計測は reducer snapshot の値を変える可能性があるため、全レイヤーで一貫して除外するか別の外部観測経路に分離する。現状は Orchestration のみ自己計測されるため、仕様確定まで網羅済み扱いにしない。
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
| repairStripe: repair 完了 | Current Stripe corrupted=false 等 | StripeClassificationReplaced(identity, Version, Recoverable, Corrupted) | Stripe prior classification |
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
- Stripe classification は Stripe の選択 Version とその分類値を source owner が capture する。Reducer は保持済み値を置換して集計し、他 Version を走査しない。
- Object / Stripe の summary count は子 identity の追加・削除 event から reducer が導出する。Producer は `ObjectCount++` 等の Metrics 用差分を送らない。
- `captureObjectMetricsLocked` は whole-Object scan + aggregate replacement だったため削除済み。Distribution summary と detail は identity event / reducer state 経路に移行した。

## 22. Orchestration / IO / Management Producer の payload 契約

Sections 8–14 の呼び出し元一覧を、Metrics event の意味と payload で分類する。各行の関数群は発行境界の候補を示し、各関数内の全 branch / lock / exactly-once 照合は Section 18 の未完了監査として残す。

| Domain / event family | Producer 境界（callsite ledger） | Producer が渡す source facts | Reducer 側の差分・メモ化 |
|---|---|---|---|
| Orchestration runtime contribution | Section 8: Namespace / Header / cache / queue / protection / warning / cleanup candidate の mutation owner | owner が変更した entity identity と、変更後の当該 entity の属性値。RuntimeMemory の集計値や delta は渡さない | entity identity map と各 runtimeAggregate。対象 entity の旧寄与を除き新寄与を加える |
| Orchestration namespace entry | createLocked / linkLocked / mkdirLocked / rename / unlink / rmdir / symlink の成功した entry mutation branch | ParentID, ObjectID, Name, entry kind。rename は旧親・旧名と新親・新名の双方 | parent directory ごとの entry identity set。影響を受けた親だけ更新 |
| Orchestration file runtime/cache | replaceFileRuntimeMetrics とその呼び出し元 | ObjectID と変更後の cache entry / payload size / lock identity / zero-range identity | Object ごとの cache entry map、payload byte sum、lock set、zero-range set |
| Orchestration cleanup candidate | rebuildCleanupCandidateQueue | candidate group identity と group 内 file identity / source metadata。group aggregate の算出値を producer が作らない | candidate group map と file identity map。group replace は旧 group を reducer が置換 |
| Orchestration operation completion | Section 10–11: public operation wrapper / recordOperation[WithMetadata] | operation name, start/end または duration source, outcome, trace metadata | operation ごとの cumulative counter と bounded recent window |
| Orchestration read error | validate/read error classification の確定境界、recordReadError | ObjectID と error category / operation context。UniqueObjectCount 等の集計値は渡さない | occurrence counter、ObjectID identity set、bounded recent window |
| IO operation completion | Section 10: Read / Write / Delete / ListChunks / ScanHeaders / Preserve / Sync の recordOperation | operation kind, DriveID, outcome, duration, read-error occurrence source count | domain+drive+operation key の cumulative state と bounded recent window |
| IO read-error file identity | Section 13: ListChunks / Read / ScanHeaders の recordReadErrorFile | operation kind, DriveID, FileKey | operation/drive ごとの FileKey identity set と unique count |
| Management operation completion | Section 10: public management wrapper と worker/status operation wrapper | operation name, outcome, duration, metadata | operation ごとの cumulative counter と bounded recent window |
| Management background worker state | BackgroundDispatcher の authoritative state。現状は reducer event ではなく Metrics() 直読 | event producer を置かない。制御状態そのものを dispatcher が所有 | diagnostic reducer へ複製しない。GetMetrics は dispatcher snapshot を読む |

### Domain producer の禁止事項

- updateRuntimeSource の callback で RuntimeMemory の counter を直接加減算する設計は、Producer が集計責務を持つため移行対象。Producer は entity fact を発行し、reducer が identity と retained prior value から更新する。
- recordOperation は operation completion の事実を一度だけ発行する。wrapper は成功・失敗・early return を含む全 exit path で exactly-once になるよう監査する。
- read-error producer は error を観測した事実と ObjectID / FileKey を送る。Unique count や occurrence count を producer で重複計算しない。
- BackgroundDispatcher は制御上の正本であるため、診断 Metrics 用 event stream に複製しない。直接 snapshot と reducer-owned diagnostic state を混同しない。

### 網羅性の現状判定

- Distribution: Sections 1–7 / 15–17 に既存発行 callsite、seed、旧集計呼び出し、主要 state mutation と不足 event を列挙。Section 21 で必要 payload を定義したが、全 branch の payload source / lock boundary / no-op 条件の静的照合は未完了。
- Orchestration / IO / Management: Sections 8–14 の event emission callsite と本節の payload family を対応付けた。各 callsite 内の全 return path、source identity、immutable capture、Publish 時 lock 状態、exactly-once は未監査。
- よって、この文書は producer callsite の既知一覧と event 契約を明確化した段階であり、全 source-state write の網羅監査完了とはまだ判定しない。残件は source write の列挙と callsite ledger の突合でゼロにする。


## 23. Distribution 移行実績と残件

### 完了した接続

- `captureObjectMetricsLocked` と `DistributionStripeContributionChanged` をコード・CUE contract・reducer dispatch から撤去。
- Version metadata / membership、Chunk identity、Missing index、Version classification、current Stripe classification を別イベント化。
- `writeStripeLocked`、`markChunkMissing`、`markChunkPresent`、`markStripeUnrecoverableLocked`、`repairStripe`、cleanup / physical delete、selection、bootstrap seed を新イベントへ接続。
- Producer は source facts を渡し、Reducer が retained prior state と identity map / set から差分更新する。
- `GetMetrics(IncludeDetails)` は `Inventory.GetDistributionDetails` の retained state を読む。Distribution owner map の全件走査をしない。
- Physical file removal の Missing / Present 判定は、owner lock 下で capture した `chunkLocation.missing` を payload selection に使う。Publish helper 内の Version chunk scan を撤去。
- Publisher 接続前の初期 Integrity Error は pending counter に保持し、接続時に seed event として一度発行する。

### 未完了

- Orchestration runtime はまだ `updateRuntimeSource` / `RuntimeContributionEvent` を使い、producer が source contribution を計算している。source identity facts への移行が必要。
- Orchestration file cache metrics は `updateFileRuntimeMetrics` が Stripe Cache / ZeroRange / CacheLock を再走査している。個々の mutation branch から identity event を出す必要がある。
- Cleanup candidate は source 側で候補集合・合計値を再構築し、置換 contribution を発行している。file identity / bytes facts へ分解する必要がある。
- IO / Management の operation event と read-error event は個別発行だが、全 public wrapper の success / error / early-return exactly-once 監査が残る。
- したがって全レイヤーの producer 網羅性は未完了。Distribution のみ移行済みと判定する。

## 24. Orchestration mutation / Producer 突合チェックポイント (2026-12-26)

この節は `updateRuntimeSource` の呼び出しだけでなく、現時点で検索・確認した mutation owner と未解消の Producer 違反を分類する。下表の「発行あり」は fact event が完成した意味ではない。現行 `RuntimeContributionEvent` は移行前の経路として残っている。

| Metrics leaf / state | 現行の Producer / mutation owner | 現行実装 | 判定 / 次の作業 |
|---|---|---|---|
| NamespaceObjectCount | `putObject` / `deleteObject` (`object_lock_group.go`) | `OrchestrationObjectMembershipChanged{ObjectID, Present}` | 完了。Reducer `orchestrationObjectIDs` が identity を保持し、重複・no-op を判定して件数を差分更新 |
| HeaderIndexEntries | `putHeader` / `deleteHeader` (`object_lock_group.go`) | `OrchestrationHeaderMembershipChanged{ObjectID, Present}` | 完了。Reducer `orchestrationHeaderIDs` が Object map と独立して identity を保持 |
| DirectoryEntryCount | `createLocked`, `linkLocked`, `mkdirLocked`, `rmdirLocked`, `rename`、`unlink`、`symlinkLocked` | Namespace source の数値を increment/decrement する patch | 未移行。ParentID + Name + Entry ObjectID + kind を mutation branch で capture。Rename は old entry remove / new entry add の2 fact |
| ProtectedObjectEntries | `addProtected` と解除経路 (`object_lock_group.go`) | source contribution count patch | 未移行。ObjectID membership の追加・解除を全解除経路まで追跡 |
| DeletionQueueEntries | `enqueueDeletion` / `removeDeletion` (`object_lock_group.go`) | source contribution count patch | 未移行。ObjectID queue membership fact と no-op / duplicate semantics を定義 |
| WritebackQueueEntries | `enqueueDirtyWritebackLocked`, `dequeueWriteback`, `requeueWriteback` (`writeback.go`) | source contribution count patch | 未移行。Queue identity の enqueue / dequeue / retry を区別 |
| InitializationWarnings | `addInitializationWarning` (`inspect.go`) | warning count の追加 patch | 未移行。Warning identity / kind と resolution branch の両方が必要 |
| SymlinkTargetBytes | `symlinkLocked`, `unlinkNamedObject` (`symlink.go`, `unlink.go`) | target length の加算・削除 patch | 未移行。ObjectID + target byte length fact。Producer で合計値を保持しない |
| StripeCacheEntries / StripeCacheDataBytes | `replaceFileRuntimeMetrics` と呼び出し元 | `updateFileRuntimeMetrics` / `captureFileRuntimeMetrics` で File の cache state を再走査して置換 | 明確な違反。cache entry / payload mutation owner から identity + byte length event を直接発行 |
| StripeCacheLockEntries | `replaceFileRuntimeMetrics` と呼び出し元 | File ごとに lock count を再取得して置換 | 明確な違反。lock acquire/release の identity event に変更 |
| ZeroStripeRangeCount | `replaceFileRuntimeMetrics` と呼び出し元 | File ごとの zero range 数を再走査して置換 | 明確な違反。range identity add/remove event に変更 |
| CleanupCandidate* / CleanupCandidates[] | `rebuildCleanupCandidateQueue` (`cleanup.go`) | 候補集合を再構築し、group 集計 contribution を置換 | 明確な違反。候補 FileKey ごとの追加・削除・source facts を出し、Reducer が group index / totals を更新 |

### 24.1 Object map / Header map の実コード突合結果 (2026-12-26)

| Mutation owner | 状態変更の実際の意味 | 現行 Metrics 発行条件 | 未接続・矛盾点 |
|---|---|---|---|
| `putObject(id, object)` | ObjectID の map entry を追加または置換。既存 ID の pointer / runtime object 置換は map cardinality を変えない | `!existed` のときだけ NamespaceObjectCount を増加 | ObjectID と Present=true を渡す fact event がない。置換時に count event を出さない意味は正しいが、Reducer が identity を保持していない |
| `deleteObject(id)` | ObjectID の map entry を削除。未登録 ID の削除は no-op | `existed` のときだけ NamespaceObjectCount を減少 | ObjectID と Present=false を渡す fact event がない。`count > 0` のガードは不整合を隠すため、identity reducer 移行後は削除し、未登録削除を no-op として扱う |
| `putHeader(id, value)` | Header index の ObjectID entry を追加または置換 | `!existed` のときだけ HeaderIndexEntries を増加 | Header map は Object map と独立した index。Object の存在から Header entry の存在を推測してはならない |
| `deleteHeader(id)` | Header index の ObjectID entry を削除。未登録 ID の削除は no-op | `existed` のときだけ HeaderIndexEntries を減少 | `count > 0` のガードは不整合を隠す。Header identity set の membership から Reducer が件数を導出する |

この4関数は map lock を解放してから `updateRuntimeSource` を呼ぶため、Publish を map lock 外で行う点は現状維持できる。一方、source contribution lock の中で数値を更新する旧方式は Producer が集計値を保持する契約に反する。置換後は mutation owner が ObjectID + Present のみを capture し、Reducer が prior membership と照合して count を更新する。Bootstrap は初期 ObjectID 集合と初期 Header ObjectID 集合を別々に seed する必要がある。

判定: Object map / Header map は fact event・Reducer identity set・bootstrap seed・producer transition test まで接続済み。Bootstrap は別々の ObjectID 集合を seed し、snapshot complete flag が件数との一致を検証する。Producer は map lock 下で FIFO pending queue に event を enqueue し、map lock 解放後に Publisher を呼ぶ。旧 namespace aggregate producer と `count > 0` 減算ガードは撤去した。`NamespaceObjectContributionChanged` 型は既存契約・テストとの互換性のため残存するが、Orchestration の mutation producer / bootstrap fallback からは使用しない。Directory entry 以下の行は引き続き未移行。

### 次回の実装順序

1. Namespace Object / Header index / Directory entry の mutation branch を正確に特定し、source facts と event identity を確定する。Directory rename は2つの entry transition として扱う。
2. Reducer identity map / parent-child reference count と seed を先に実装・テストする。
3. `updateRuntimeSource` を使う Namespace / queue / protected / warning / symlink の producer を fact event に置換し、旧 RuntimeContribution の該当 source contribution を削除する。
4. Stripe cache / zero range / cache lock の actual mutation site を追い、`replaceFileRuntimeMetrics` / `captureFileRuntimeMetrics` の再走査経路を撤去する。
5. Cleanup candidate の FileKey identity reducer を作り、`rebuildCleanupCandidateQueue` の全候補再構築・集計置換を runtime event 経路から撤去する。
6. 各段階で bootstrap seed、Publish outside owner lock、no-op / retry / idempotency、GetMetrics projection、意味テストを同時に確認する。

このチェックポイント時点では Orchestration の上記 producer は未接続扱い。Distribution の完了をもって全レイヤー完了とはしない。
