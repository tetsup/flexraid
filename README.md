# Flexible RAID

Flexible RAID（FlexRAID）は、複数の通常ファイルシステム上にあるディレクトリをストレージとして利用し、FUSE 経由で単一の階層型ファイルシステムを提供する Linux 向けユーザー空間ファイルシステムです。メディアサーバーなど、複数ドライブにまたがるファイルストレージ用途を想定しています。


## 開発状況

FlexRAID は初期開発段階の実験的なソフトウェアです。基本的なファイル・ディレクトリ操作について pjdfstest による POSIX 互換性テストを実施していますが、すべての Linux / FUSE 機能、障害シナリオ、長時間稼働、性能特性を保証するものではありません。

- **本番環境の唯一のデータ保存先として使用しないでください。**
- RAID の冗長化はバックアップの代替ではありません。重要なデータは別媒体・別システムにもバックアップしてください。
- リリース前のため、永続化形式・API・設定は予告なく変更される可能性があります。既存データとの後方互換性は保証しません。
- 物理ディスクやその上のファイルシステムを直接操作・変更しないでください。FlexRAID が管理する保存領域を手作業で編集すると、データを失う可能性があります。

## 主な特徴

- 複数の独立したディスク上のディレクトリをまとめて一つのファイルシステムとして公開
- 通常のファイルシステム上のファイルを物理保存単位として使用（生ディスクへの直接アクセスは行わない）
- ファイルごとに冗長化・配置方式を持つ設計
- ミラーリングと XOR パリティ付きストライピング
- FUSE による Linux のファイルシステムインターフェース
- 物理ストレージの容量情報と、冗長化を考慮した配置可能容量の集計

## アーキテクチャ

FlexRAID は、外部インターフェースを担う FUSE / Management、論理・ストライプ処理を担う Orchestration / Distribution、物理ドライブ操作と OS 依存機能を一元化する I/O で構成します。raw な物理ファイル操作は I/O 内部に隠蔽します。依存関係は次の DAG です。矢印は呼び出し元から呼び出し先への依存を表します。

```mermaid
flowchart TD
    FUSE --> Management
    Management --> Orchestration
    Management --> Distribution
    Orchestration --> Distribution
    Management --> I/O
    Distribution --> I/O
```

- **FUSE** — go-fuse と Management のアダプターです。OS の callback を Management のファイルシステム API に変換し、結果・エラーを FUSE の形式へ写像します。
- **Management** — ファイルシステム操作、管理操作、監視、制御の公開窓口です。システム全体の実行状態と操作受付可否を所有し、起動・初期化・停止を統括します。各操作の admission、状態遷移、Background worker の優先順位と実行単位の dispatch、Recovery / Scrub 等の Foreground Task、操作メトリクスを担当します。Object / Stripe / Version のデータロックは所有しません。
- **Orchestration** — Header、論理 Object、Namespace、ファイル offset、ストライプ geometry、配置方針を管理します。Object ロックグループと Stripe Cache ロックを所有し、通常のファイル操作で必要な最小 Object / Stripe 範囲を保護してから Distribution を呼び出します。
- **Distribution** — 論理ストライプをチャンクへ分割し、ミラー / パリティを生成し、Version・物理配置・復旧を管理します。同一 ObjectID + StripeID の選択済み Stripe 状態を保護する内部 Stripe ロックと、永続化データを Version 単位で保護する Version ロックを所有します。
- **I/O** — 物理ドライブ操作の唯一の公開窓口です。物理ファイルの読み書き・同期・列挙・削除・保全退避に加え、OS 固有の容量・デバイス識別・能力プローブ・状態監視・電源制御を提供します。OS 差異は I/O パッケージ内の非公開実装で吸収し、独立した Platform パッケージは設けません。

### 操作経路と責務境界

通常の FUSE ファイル操作および Cleanup は `FUSE / Management -> Orchestration -> Distribution -> I/O` の責務経路を通ります。Management は Orchestration と Distribution を統括しますが、Cleanup の論理判断は Orchestration に集約し、Management から Distribution へ Cleanup を直接実行しません。Distribution と Orchestration は物理ドライブ操作を I/O に依頼します。監視情報の取得など論理判断を伴わない API に限り、Management から各所有レイヤーを直接利用できます。

Management が提供する外部 API は次の領域を想定します。

- **Filesystem API** — FUSE が必要とする Lookup / Getattr / Read / Write / Create / Rename 等の論理ファイルシステム操作。
- **Administration API** — Lifecycle の明示的な状態遷移要求、Cleanup cycle 要求、Recovery / Scrub 等の Foreground Task の開始・進捗確認・キャンセル。
- **Monitoring API** — 操作回数・所要時間・結果、ドライブ別 I/O エラー数などの状態・統計 snapshot の取得。
- **Control API** — Lifecycle 制御と Task の実行制御。pause / resume の具体的な公開操作は未定義とし、個々の物理 I/O の意味解釈は行わない。

### 実行モデル

業務の性質を `OperationNature` として定義し、その性質に対して実行条件と実行形態を並列に定めます。CUE の `#OperationCatalog` が業務と Nature の対応を持ち、Nature ごとの ExecutionProfile が `condition`（実行可能 Lifecycle Phase）と `mode`（Background / Foreground）を定義します。Admission Matrix は同じ `condition` から導出し、受付条件を別途重複定義しません。

- **Background** — Initialize 済みの Ready 中に、各 OperationProfile が許可する処理を継続・反復実行します。CacheLimited 中も Writeback / Cleanup は継続し、Ready 専用の Background work は停止します。要求ごとの Task としては管理しません。Orchestration が候補とキューを所有する Cleanup（旧 Version の削除、異常 Version の保全、論理削除 Object の物理削除）や、Writeback 等の独立した Background queue が該当します。実行単位の選択と優先順位は Management が所有します。
- **Foreground** — 明示要求で開始する一回の処理です。短時間の OneShot と長時間の Workflow は同じ Foreground に属します。
  - **Synchronous** — 一回の要求内で結果を返す方式です。Status、Inspect、設定変更、Cleanup cycle 要求などが該当します。
  - **Task** — Task ID を返し、進捗・完了・キャンセルを個別に管理する方式です。Recovery / Scrub は現時点で Maintenance 専用の Foreground Task とし、Ready からの要求で自動的に Maintenance へ移行しません。ここでいう Recovery は明示的な全体 Workflow であり、通常 Read 中の Stripe 再構築・repair とは区別します。Scrub は走査・修復と通常 I/O の排他要件が確定するまで保守的に Maintenance 専用とします。
  - Task の進捗照会は Observation、キャンセル要求は TaskControl として扱います。キャンセルは Worker Stop とは別で、安全な実行境界で反映します。

Scheduler は Foreground の実行中数・待機数と Background の安全単位を一つの admission gate で調停します。Foreground 同士は並行実行し、Foreground が実行中または待機中なら1秒後に再確認し、存在しなければ待機せず Background を開始します。Management Background dispatcher は各安全単位の実行前に Worker のメトリクスを渡して優先順位を再評価し、独立した Queue / Worker から次の単位を選択します。初期優先順位は Writeback、Cleanup の順です。Worker が失敗した場合は選択順の最後尾へ移し、他 Worker を先に試します。異常時のフォールバックは別の方針として扱います。Foreground が到着した場合は実行中の単位を完了してから譲り、Foreground が来ない間は単位間に待機を挟まず連続実行します。FUSE callback が一つの Management API を呼ぶ場合はその API entry で受付し、複数 API を呼ぶ場合は `Management.RunForeground` で callback 全体を一度だけ受付して Context を伝播します。入れ子の Management API は同じ受付を再利用します。

Exclusive / Stop は新規 Foreground の受付を閉じ、受付済み Foreground を drain した後も、既存 Background queue が空になるまで安全単位ごとの実行を継続します。全 Background queue が空で、実行中の安全単位もないことを確認してから Exclusive / Stop を開始します。受付登録済み Foreground はキュー投入が Exclusive 要求より後になっても Draining / Maintenance 中は drain 対象として受理します。Failed へ遷移した場合はこの例外を適用しません。Bookkeeping は既存 handle の解放に必要なため受付し、Exclusive の安全単位間で処理します。Stop は受付を再開しません。Exclusive 完了後に Ready へ戻り、後続要求がなければ通常受付を再開します。Orchestration Cleanup の安全単位は一つの ObjectID に属する物理 Version 候補群、または一つの論理削除 Object です。Management MaintenanceExecutor は Provider の最小安全単位を使用し、いずれも単位ごとに Background permit を取得・解放します。

Maintenance 専用 Task は、利用者が先に MaintenanceRequest を行い、Draining → Maintenance の遷移完了後に開始します。Task 完了後も Maintenance に留まり、Ready へ戻す場合は Reinitialize を明示的に要求します。Cleanup の候補管理・分類・処理は Orchestration が所有し、実行単位の選択と起動は Management の Background dispatcher が行います。Writeback と Cleanup は独立した Queue / Worker であり、初期優先順位は Writeback が上です。Foreground が実行中または待機中なら1秒後に再確認し、存在しなければ待機せず Background を開始し、Foreground が到着しない限り安全単位を連続実行します。`cleanup run` は Ready 中に Cleanup を Foreground として同期実行します。Ready 依存 dispatcher が停止する Maintenance 中は要求できません。Cleanup を Recovery / Scrub と同じ Task として二重管理しません。`MaintenancePolicy` / `MaintenanceExecutor` は Management が所有する Background work の仕組みであり、Lifecycle の Maintenance Phase を意味しません。

通常のファイル操作は結果・エラーを同期的に返します。Foreground Task は呼び出し元を長時間拘束せず、有限単位の処理と進捗を扱える API とします。

### 排他制御と Cleanup

システム全体の実行状態と操作受付可否は Management が所有します。各操作は下位レイヤーを呼び出す前に現在の状態で受付可能か判断し、受付済み操作の admission と状態遷移を同期します。状態遷移では新規受付を止め、遷移先の契約に応じて進行中操作の完了またはキャンセルを待ちます。データロックの取得・解放は Orchestration / Distribution の各所有レイヤーが担当します。

Namespace / Header / Runtime の論理状態と Object ロックグループは Orchestration が所有します。Object ロックは対象 Object の Header / Namespace 状態を保護し、Stripe Cache ロックは対象 Object の一つの Stripe Cache entry を保護します。Read は対象 Object と要求範囲の Stripe Cache のみを共有取得し、Write は対象 Object を排他取得して Stripe 0 と変更範囲の data Stripe Cache のみを排他取得します。異なる Object の操作を全体 mutex で一律に直列化しません。

Orchestration の Stripe Cache ロックと Distribution 内部の Stripe ロックは別のロックです。前者は Runtime Stripe Cache entry、後者は Distribution の選択済み Stripe 状態と物理アクセスを保護します。同じ Stripe について両方が必要な場合は Object → Orchestration Stripe Cache → Distribution Stripe → Distribution Version の順に取得し、逆順で解放します。I/O は物理ファイル操作を実行し、上位層の Object / Stripe / Version ロックを管理しません。

Sync および永続化を伴う同期書き込みモードの永続化トランザクションは、Orchestration の Object ロック取得から Distribution の Commit 成立または失敗確定までを一つの処理単位とします。永続化開始時点で全 Stripe の通常スキャン対象に残っている Stripe 0 watermark より新しい物理 Version は、Chunk の有効性や復元可能性にかかわらず破損 Version とみなし、永続化処理自身が削除または保全領域へ退避して通常スキャン対象から除外します。この処理は Cleanup の候補キューや Cleanup 許可設定に依存しません。Cleanup も Orchestration の Object ロックを取得し、キャッシュされた Stripe 0 の Watermark と Header から対象 Version の分類・削除可否を判断します。Object ロックは判断開始から Distribution の物理処理完了まで保持し、Watermark と論理 Stripe 範囲が途中で変化しないようにします。Distribution は指定された Version の物理処理を Version 排他ロックで Foreground と直列化し、Watermark に基づく Cleanup 判断は行いません。永続化処理は更新対象の各 Stripe で新規 Version の最初の物理書き込み前に同じロックを取得し、Stripe 0 の Commit 成立または失敗確定まで保持します。

Runtime Object Cache は Object 単位の論理状態と Stripe データを保持します。Object ロックは Header Cache を保護し、Stripe Cache ロックは各 Stripe Cache entry を保護します。Version ロックは永続化済みの対象 Version の物理データを保護します。すべての Object は自身の最新 Header を Stripe 0 Cache に保持し、Header を変更する操作は Object ロックと Stripe 0 Cache ロックを取得し、Cache を先に更新して Runtime Header と一致させてから永続化します。File は共有 RuntimeFile の Cache、Directory / Symlink / HardLink は各 Object 自身の Header Cache を使い、HardLink の Header Cache は参照先 File のデータ Cache と分離します。通常の Read / Write では各 Object の最新 Stripe 0 Version を常に Cache に保持し、それ以外の Stripe は操作に必要な最小限を Cache に保持します。Initialize は Object の論理状態と Stripe 0 を Cache に保持し、全データ Stripe の payload は読み込みません。Read は要求範囲に必要なデータ Stripe を Cache に解決します。Write は Cache を正として先に更新し、永続化要求がない間は dirty Cache を保持します。Cache Miss 時は既存データの保持が必要な範囲だけを読み込み、全上書きでは既存 Storage を読み込まず新しい内容から Cache を作成します。Write は Version ロックを取得せず、Dirty Cache を更新します。Write ごとに Sync が必要なわけではなく、Sync は対象 Object の排他ロックと全 Dirty Stripe Cache（Stripe 0 を含む）の排他ロックを保持し、複数 Write の Dirty Cache をまとめて新 Version として永続化できます。Distribution は永続化対象の各 Stripe と target Version の Stripe / Version ロックを Commit まで保持します。一つの Object の Sync は Stripe 0 を含む全 Dirty Stripe を同じ Version で永続化し、一部の Dirty Stripe を残したまま Watermark を進めません。Watermark は最後に Commit された Version を示し、Dirty Cache は watermark + 1 を永続化先とします。Write では Watermark を変更せず、Sync でデータ Stripe の書き込みと recoverability を確認した後、Stripe 0 の watermark を最後に更新します。この Stripe 0 の Commit 成功時に Watermark を一度だけ進め、対象 Stripe の DirtyState を解除します。Sync が失敗した場合は Watermark と DirtyState を維持します。O_SYNC / O_DSYNC は通常の非同期 Write とは異なり、それぞれの同期完了要件に従います。


CacheLimited は Runtime Object Cache とホスト RAM の安全上限を守るための Lifecycle 状態です。キャッシュ使用量が FlexRAID の設定上限以上、または OS が報告する利用可能 RAM が設定下限以下になった時点で即時に移行します。Ready への復帰には各条件の独立したヒステリシス幅を適用し、Cache 使用量が「上限−幅」以下、かつ利用可能 RAM が「下限＋幅」以上になった場合に限ります。既定値は GitHub-hosted Linux runner (16 GiB RAM) を想定し、Cache 上限 2 GiB / 幅 256 MiB、利用可能 RAM 下限 2 GiB / 幅 1 GiB です。Worker 設定では `flexraid_cache_limit_bytes`、`cache_hysteresis_bytes`、`host_memory_minimum_bytes`、`host_memory_hysteresis_bytes` で個別に変更できます。CacheLimited 中は新しい Cache entry の追加を止めますが、既存 entry の利用・通常の eviction・Dirty Cache の Writeback・Cleanup は継続します。Read は通常どおり Stripe 単位で Cache を参照し、Cache hit は利用できます。Cache miss が起きた Stripe は Distribution から読み込まず、その Distribution read 境界で拒否します。要求範囲全体の事前走査は行いません。Read 以外の通常 POSIX 操作も Ready と同様に受け付けます。ただし、新しい Cache entry の追加や保持 Cache payload を増加させる操作は Cache mutation 境界で拒否します。既存 Cache entry の範囲内で完結する更新やメタデータ操作は継続します。

通常 Read 中に選択済み Version が復元不能と判明しても、Distribution は古い Version へ自動的に再選択しません。データ Stripe の Read は失敗し、Stripe 0 が復元不能なら commit watermark を失った Object 全体を Failed とし、以後の通常 Distribution 操作を拒否します。別 Version の選択・復旧は明示的な Recovery の責務です。

削除は論理削除と物理削除を分離します。Orchestration は旧 Version・異常 Version・論理削除 Object の全 Cleanup 候補を判断し、削除待ちキューを所有します。物理 Version の Cleanup では、対象 Object の Object ロックを取得してキャッシュされた Stripe 0 の Watermark と最新 Header を安定させ、Stripe の有効性・論理範囲・ドライブ別許可から対象 Version と処理方法を決定します。Object ロックは Distribution の物理処理完了まで保持します。Distribution は Orchestration が指定した Object / Stripe / Version / 処理方法に従って Version ロックを取得し、Chunk / FileKey の削除または保全領域への退避と Distribution 内部 index の更新を行います。Distribution は Cleanup 候補の選定、Watermark に基づく分類、削除可否の判断を行いません。論理削除 Object の物理削除も同じ Orchestration Cleanup 処理が Object ごとに実行し、Stripe 0 / Header を最後に処理します。Management は Background dispatcher による Cleanup の実行単位選択とドライブ別許可情報の更新を担い、削除候補やキューを複製しません。

現行実装では FUSE callback は Management の公開 API を呼び出し、Management が Lifecycle admission と Foreground / Background / Exclusive の調停を行った後、通常のファイル操作を Orchestration へ委譲します。Management は通常ファイル操作をグローバル Mutex で直列化せず、Object ロックグループと Stripe Cache ロックは Orchestration、Stripe / Version ロックは Distribution がそれぞれ所有します。Cleanup の候補・削除待ちキュー・論理判断も Orchestration が所有し、Management は worker の起動停止と Drive ごとの許可情報を管理します。物理ファイル操作と OS 固有の環境情報取得は I/O に集約し、OS 差異は I/O パッケージ内の非公開実装で吸収します。

## 初期実装のデータ配置

- ストレージディレクトリは最低4つ必要です。5つ以上も指定でき、台数に上限はありません。新しいストライプの配置では、必要なチャンク数の I/O を `AvailableBytes` の多い順に選択し、余分なディレクトリは配置候補として待機します。
- Mirror は複数コピーを保存します（現在の容量計算・既定構成では 2 コピー）。
- XOR Parity は既定で 3 データチャンク + 1 パリティチャンクを使用します。データチャンク数・パリティ数は現行 CLI の YAML から変更できません。
- XOR パリティで復元できるのは、1 ストライプ内のデータチャンク 1 個の欠損までです。
- 配置済みデータの読み込みでは、現在の設定ではなく保存済みの配置情報を使用します。
- Stripe 0 の先頭 1 KiB は Header 用に予約されます。Stripe 0 の物理チャンクサイズは 4 KiB 固定で、後続ストライプのチャンクサイズは Header に記録されます。
- ファイルサイズ上限は 16 TiB、名前長の上限は 255 bytes です。

復旧はチャンクの欠落または物理読み取りエラーを対象とします。読み取れたデータ同士の比較やパリティ不一致から、正しい内容を推測・訂正する機能はありません。サイレントデータ破損や改ざんの検出を保証しません。

## FUSE / POSIX の対応状況

以下は FlexRAID の FUSE アダプターが実装している操作の範囲です。Linux カーネル、FUSE、マウント環境によって利用者から見える挙動が異なる場合があります。

### 対応している操作

- パス検索・属性取得・ディレクトリ一覧（Lookup / Getattr / Readdir）
- 通常ファイルの Open / Read / Write
- Create、Mknod（通常ファイルのみ）
- Mkdir、Rmdir
- Unlink、Rename、Hard Link、Symbolic Link、Readlink
- Setattr（mode、uid、gid、size、atime、mtime）
- Flush、Fsync、Release
- Statfs

権限判定は FUSE の `default_permissions` を有効にし、基本的にカーネル側へ委ねます。FUSE mount は `allow_other` を指定します。

### 非対応・制限事項

- **FIFO / named pipe** — 作成非対応。Mknod / mkfifo は `EOPNOTSUPP`。
- **キャラクタデバイス / ブロックデバイス** — 作成非対応。Mknod は `EOPNOTSUPP`。
- **UNIX domain socket** — 作成非対応。
- **Tmpfile（名前を持たない一時ファイル）** — 非対応。
- **拡張属性（xattr）** — get / set / list / remove の各操作は未実装。
- **Fallocate** — 事前領域確保 API は未実装。
- **Lseek の SEEK_DATA / SEEK_HOLE** — 専用 callback は未実装。
- **POSIX advisory locks** — FUSE の Getlk / Setlk / Setlkw は未実装で、マウント時にも有効化していません。

Mknod は通常ファイル（`S_IFREG`）だけを作成します。ファイル種別が指定されていない場合は `EINVAL`、特殊ファイル種別は `EOPNOTSUPP` を返します。特殊ファイルを通常ファイルとして代用することはありません。

上記以外の FUSE / Linux 機能についても、実装・テスト済みと明記されていないものはサポートを保証しません。

## 必要環境

- Linux
- Go 1.25 以上（ソースからビルドする場合）
- FUSE 3 のユーザー空間ツール（例: `fusermount3`）および利用可能な FUSE デバイス（通常は `/dev/fuse`）
- ストレージ用ディレクトリを作成・読み書きできる権限
- マウントポイントを作成・マウントできる権限

## ビルド

リポジトリのルートで実行します。

```sh
go build -o flexraid ./cmd/flexraid
```

## 設定

Management が起動時に YAML 設定を読み込みます。ストレージは **4つ以上** 指定してください。各 disk の `root`・物理ファイルシステムの `mountpoint`・`wwn` は必須の組で、各値は設定内で一意にしてください。FlexRAID 全体の `mountpoint` は各物理ディスクの mountpoint と別に指定します。データチャンク数・パリティ数・最大チャンクサイズを指定する YAML 項目はなく、現行 CLI は既定の 3 データチャンク + 1 パリティ構成を使用します。

```yaml
disks:
  - root: /srv/flexraid/disk1/data
    mountpoint: /srv/flexraid/disk1
    wwn: 0x5000000000000001
    cleanup_delete_deprecated_versions_allowed: false
    cleanup_preserve_abnormal_data_allowed: false
    cleanup_delete_logical_objects_allowed: false
  - root: /srv/flexraid/disk2/data
    mountpoint: /srv/flexraid/disk2
    wwn: 0x5000000000000002
  - root: /srv/flexraid/disk3/data
    mountpoint: /srv/flexraid/disk3
    wwn: 0x5000000000000003
  - root: /srv/flexraid/disk4/data
    mountpoint: /srv/flexraid/disk4
    wwn: 0x5000000000000004
mountpoint: /mnt/flexraid
```

各 `disks` エントリーでは FlexRAID の保存ディレクトリ `root`、物理ディスク上のファイルシステム `mountpoint`、物理ドライブの `wwn` を必ず一組で指定します。WWN は Linux の `/dev/disk/by-id/wwn-` に続く値です。起動時に全 WWN を物理ブロックデバイスとして解決できない場合は、ストレージディレクトリを作成する前に起動を失敗させます。

各ドライブでは旧 Version の物理削除、異常 Version の保全領域への退避、論理削除 Object の物理削除を独立して許可できます。設定キーは `cleanup_delete_deprecated_versions_allowed` / `cleanup_preserve_abnormal_data_allowed` / `cleanup_delete_logical_objects_allowed` で、省略時はすべて `false`（禁止）です。稼働中の変更は Management の `SetDriveDeprecatedVersionDeletionPermission` / `SetDriveAbnormalDataPreservationPermission` / `SetDriveLogicalObjectDeletionPermission` API で行います。これらの設定・API は許可状態だけを変更し、それ自体で Cleanup を開始しません。実際の対象選択・分類・実行判断は Orchestration が行い、Distribution は指定された物理処理を実行します。

起動時に Management が各 WWN を Linux の物理ブロックデバイスへ解決できることを確認します。解決に失敗した場合は、ストレージディレクトリを作成する前に起動を中断します。ストレージ `root` と FlexRAID 全体の mountpoint が存在しない場合は必要なディレクトリを作成します。既存のストレージ `root` に FlexRAID のデータがある場合は、その Namespace を読み込んで再マウントします。空の場合は root Directory を初期化します。新しいストライプの配置では、必要なチャンク数の I/O を `AvailableBytes` の多い順に選択します。既定の XOR Parity は4チャンクを必要とするため、5つ以上のディレクトリを指定しても1ストライプに使うのは4つで、残りは空き容量の変化などに応じた後続の配置候補になります。Mirror は2コピーを保存するため、配置時に空き容量の多い2ディレクトリを選択します。

## 起動・アンマウント

```sh
./flexraid -config /etc/flexraid.yaml
```

アンマウントは別のターミナルから行います。

```sh
fusermount3 -u /mnt/flexraid
```

マウント中は FlexRAID のプロセスを終了させず、先に正常にアンマウントしてください。

## データと整合性に関する注意

- 各ストレージディレクトリ内の物理ファイルは FlexRAID が管理します。名前変更・削除・編集をしないでください。
- ストライプ単位で新しいデータバージョンを書き込み、対象ストライプの必要なチャンク書き込みが完了してから成功を返します。書き込み途中で失敗した Version は実行中の最新有効 Version に切り替えませんが、書き込み済みチャンクは物理的に残る場合があります。
- 起動時は各ストライプの Version を個別に検証し、復元可能なもののうち最も新しい Version を選択します。したがって、以前に書き込み失敗した Version でも残存チャンクだけで復元可能なら、再起動後に選択される場合があります。新しい Version が復元不能なら、以前の復元可能 Version にフォールバックします。
- Mirror は複製が1つ以上あれば復元できます。XOR 1 パリティはデータチャンク1つの欠損まで復元できます。2つ以上のデータチャンクが欠損した場合は復元できません。
- これは複数ストライプ・複数 Namespace Object にまたがるトランザクションを意味しません。複数 Header を更新する操作のクラッシュ時原子性は保証されません。
- ディスク故障や読み取りエラーからの復旧能力は、選択された配置方式と残存チャンクに依存します。冗長性を超える障害ではデータを復旧できません。
- RAID は誤削除、ランサムウェア、ホスト故障、火災などからデータを保護するバックアップではありません。

## 開発者向けテスト

Go のテストと仕様 fixture は次のコマンドで実行します。

```sh
go test ./...
bash spec/test.sh
go test -race ./pkg/management -run '^TestScheduler' -count=10
GOFLAGS=-tags=gizmo go tool gizmo ./pkg/management
```

Gizmo runner は Scheduler の内部メソッド境界を receiver-scoped mock で同期する追加テストも実行します。通常の `go test ./...` は Gizmo 専用テストを含みません。

POSIX の基本操作は pjdfstest を用いて検証します。FlexRAID v1 でサポートしない特殊ファイルなどを前提とする一部ケースは、リポジトリ内の `tools/pjdfstest-flexraid-skiplist.tsv` に理由を記録したうえで SKIP とします。実装済み機能の不具合を SKIP で隠すことは認めません。

詳細な実装規約は `AGENTS.md` を参照してください。

## Worker 管理 gRPC API

Worker は Management が所有する通常の gRPC サーバーを提供します。通信には Unix Domain Socket と Protocol Buffers を使用します。サーバーはファイルシステムの初期化完了を待たずに Management の起動時に開始し、Management の停止時に終了します。Initializing 中に受け付けるのは Worker 停止要求と Lifecycle Phase のみを返す `GetStatus` です。`GetDetailedStatus` / `Inspect` およびその他の操作は初期化完了後に受け付けます。FUSE は Lifecycle が Ready に遷移した後に mount し、Ready になる前にファイルシステム操作を公開しません。監視情報の一部が取得できなくても RPC 全体をエラーにはせず、同じ Response の中で取得できた項目を返します。取得できない項目は値を未設定（Go の Response 型ではゼロ値）とし、対応する Available フラグを false、Error フィールドに取得失敗の理由を設定します。

Socket は `grpc_socket_path` で指定し、権限 `0600` で作成します。起動時に同じパスの Socket へ接続できる場合は二重起動を拒否し、接続できない stale Socket のみを削除して再作成します。通常ファイルやシンボリックリンクは stale Socket として扱いません。

### プロセスと通信の役割

- **Worker**（実行ファイル名 `flexraid`）は論理ドライブごとに一つ起動する独立プロセスです。各 Worker が担当ドライブの Management と下位レイヤーの状態を所有し、WorkerService を通常の gRPC サーバーとして提供します。
- **frcon** は WorkerService の gRPC クライアントです。CLI コマンドを受け付け、対象 Worker に接続して管理操作を実行します。複数 Worker がある場合は Worker 名で対象を選択します。
- Worker と frcon のローカル通信には Unix Domain Socket 上の gRPC、メッセージ形式には Protocol Buffers を使用します。
- Worker は frcon を介さず単独起動できます。Worker 自身が gRPC サーバーを持つため、frcon は Worker の起動・停止・生存期間を所有しません。frcon の終了・再起動は Worker の動作に影響しません。
- frcon は必要に応じて Worker の独立起動コマンドを実行できますが、Worker の親・監督プロセスにはなりません。Worker の停止は対象 Worker への明示的な停止要求で行います。
- frcon の単発 CLI モードと常駐モードは、同じ WorkerService 契約を使用します。常駐モードは CLI / Web UI からの接続を受け付けるゲートウェイとして動作します。
- Worker API と外部向け Web API の役割を混同しません。WorkerService は Worker が提供し、gRPC-Web の受付と Web 認証は frcon が提供します。

### CLI・Web UI・SNMP の接続経路

| クライアント | 接続先 | 通信・認証 |
|---|---|---|
| frcon CLI | Worker | Unix Domain Socket 上の gRPC |
| Web UI | frcon | HTTPS 上の gRPC-Web、パスワードログイン後のセッション Cookie |
| SNMP Manager | Worker の SNMP Agent | SNMPv3、読み取り専用 |

- **CLI**：frcon が対象 Worker の UDS に gRPC 接続し、状態照会・メンテナンス操作を行います。
- **Web UI**：frcon の Web ゲートウェイに HTTPS で接続します。ログイン後は gRPC-Web で管理 API を利用し、frcon が WorkerService へ通常の gRPC で中継します。ブラウザから Worker の UDS や WorkerService に直接接続させません。
- **Web 認証**：パスワードは統合 `config.yaml` の Controller / Web 設定に保持します。パスワードそのものではなく Argon2id 等でハッシュ化した値を設定します。ログイン成功後は有効期限付きセッションを発行し、HttpOnly / Secure / SameSite Cookie で管理します。HTTPS を必須とし、CSRF 対策とログイン試行制限を設けます。Web UI の認証・セッション処理は frcon に置きます。
- **SNMP**：Worker 側に読み取り専用の SNMP Agent を設け、状態監視情報を公開します。SNMPv3 を使用し、SET による操作は提供しません。状態取得は I/O が保持する観測 snapshot を利用し、SNMP の GET を理由に Standby デバイスを起こしません。通知は状態変化を基に送信し、詳細監査のような高コスト処理をポーリングごとに実行しません。
- 管理 API は状態監視とメンテナンスを対象とし、ファイルの作成・削除・内容変更などの通常のファイルシステム操作は公開しません。データ消失につながる操作を管理 API の対象にしません。SNMP は読み取り専用です。

### 統合設定ファイルと読み込み規則

frcon と全 Worker の設定は、単一の YAML 設定ファイルにまとめます。トップレベルに `controller` と `workers` を定義し、各 Worker は `name` で識別します。Worker 名は設定ファイル内で一意でなければなりません。

```yaml
version: 1

controller:
  socket_path: /run/flexraid/controller.sock
  log_level: info
  web:
    enabled: true
    listen: "0.0.0.0:8443"
    password_hash: "$argon2id$..."
    session_lifetime: 12h

workers:
  - name: main
    socket_path: /run/flexraid/workers/main.sock
    devices:
      - uuid: "..."
      - uuid: "..."
      - uuid: "..."
      - uuid: "..."
    management:
      cleanup:
        execution: when_spun_up
        policy:
          delete_deprecated_versions_allowed: true
          preserve_abnormal_data_allowed: false
          delete_logical_objects_allowed: false

  - name: backup
    socket_path: /run/flexraid/workers/backup.sock
    devices:
      - uuid: "..."
      - uuid: "..."
      - uuid: "..."
      - uuid: "..."
```

上記は設定構造の設計例です。TLS 証明書の配備方法、Web パスワードハッシュの生成・更新 CLI、SNMP のユーザー・通知先など、未確定の設定項目やコマンド詳細は実装時に定義します。Web を無効にする場合は `controller.web.enabled: false` とします。

設定ファイルの選択規則は frcon / Worker で共通とし、次の優先順位で決定します。

1. `--config <path>` が指定されている場合は、そのファイルを使用します。
2. `--config` が指定されていない場合は、まず `/etc/flexraid/config.yaml` を確認します。
3. そこにファイルが存在しない場合は、カレントディレクトリの `./config.yaml` を使用します。
4. どちらも存在しない場合は起動エラーにします。

`--config` で明示されたファイルが存在しない、または読み込めない場合はエラーとし、既定パスへフォールバックしません。相対パスはカレントディレクトリを基準に解決します。

frcon は統合設定ファイルから自身の設定と Worker 一覧を読み込みます。Worker を単独起動する場合は、起動引数で `--name <worker-name>` を必須指定し、同じ設定ファイル内から名前が一致する Worker の設定を一つだけ選択して起動します。一致する Worker がない場合や名前が重複している場合は起動エラーにします。

```sh
# 常駐 frcon / Web ゲートウェイを起動
frcon serve

# 設定ファイルを明示して frcon を起動
frcon serve --config ./production.yaml

# Worker を単独起動
flexraid --name main

# Worker を単独起動（設定ファイルを明示）
flexraid --config ./production.yaml --name main
```

### 管理コマンドの整備対象

以下は今後整備する `frcon` のコマンドの種類です。引数・出力形式は実装時に確定します。

```text
frcon
├── serve
├── system
│   ├── status
│   ├── start
│   └── stop
├── drive
│   ├── list
│   ├── status <drive_name> [--detail]
│   ├── inspect <drive_name>
│   ├── start <drive_name>
│   └── stop <drive_name>
├── cleanup
│   ├── status <drive_name>
│   ├── policy
│   │   ├── show <drive_name>
│   │   └── set <drive_name> ...
│   └── run <drive_name>
└── config
    ├── show
    ├── validate
    └── reload
```

- `drive status <drive_name>` は簡易ヘルスチェックです。論理ドライブ全体として問題がないかを短時間で確認します。
- `drive status <drive_name> --detail` は運用監視用の詳細状態です。全体集計に加えて、物理ドライブごとの生死・接続・電源状態、容量、I/O 統計、整合性情報を分けて返します。
- `drive inspect <drive_name>` は監査用の完全な情報取得です。構成、Namespace、Stripe / Version / Chunk、Cleanup 対象とサイズ、現在および Cleanup 後の論理空き容量、履歴・統計などを網羅します。必要に応じてストレージ走査を伴います。
- 起動後に変化しない物理デバイス情報は Initialization 中に取得し、Ready になる前に snapshot として確定します。取得にデバイスの起動が必要な情報は Initialization の SpinUp 処理と連携し、非侵襲的に取得できる情報のために不要な SpinUp は行いません。I/O 回数・転送量・レイテンシ・I/O エラー・最終アクセス時刻などは、実際の読み込み・書き込みのたびに物理ドライブ別と全体集計を更新します。OS から低コストかつ非侵襲的に取得できる接続・電源状態は status 照会ごとに再取得し、コストの高い情報は項目ごとに定めた更新間隔で再取得します。取得元・最終取得時刻・更新間隔・取得状態を保持します。status の照会だけを理由に Standby 中のデバイスを起こしません。
- Cleanup Schedule は `drive status --detail` の Cleanup 情報内に、状態・Policy などと同列の項目として表示し、`drive inspect` にも監査情報として含めます。独立した公開関数・RPC・CLI コマンドは設けません。

現行コマンドツリーにまだ名前がない操作契約:

- Maintenance への明示的な移行要求と Reinitialize 要求。
- Recovery / Scrub の Foreground Task 開始・進捗確認・キャンセル。
- Recovery / Scrub は Maintenance 中のみ受け付け、自動で Lifecycle を遷移させません。完了後も Maintenance に留まります。
- 共通 `task` コマンドを設けるか、各 Workflow 配下に status / cancel を置くか、CLI 名・引数・RPC method 名は未確定です。

- `system start/stop` は frcon の常駐 RPC / gRPC-Web ゲートウェイを対象とし、Worker 群を一括起動・停止する意味ではありません。
- `drive start/stop` は指定した論理ドライブの Worker だけを対象とします。
- Cleanup の policy / run は、指定した論理ドライブの Worker に対する管理操作です。`cleanup run` は Ready 中に Cleanup を Foreground として同期実行し、Background Queue や優先順位を変更しません。

実装規約・プロセス分離・RPC 契約の詳細は `AGENTS.md` を参照してください。


### 提供する RPC

Protocol Buffers の `WorkerService` は、単一 Worker（論理ドライブ）の監視・メンテナンス操作を提供します。

- `GetStatus`: Lifecycle Phase と簡易状態
- `GetDetailedStatus`: ドライブ別の詳細状態
- `Inspect`: 詳細な監査情報
- `SpinUp` / `SpinDown`: WWN を指定した物理ドライブの電源制御
- `GetDriveCleanupPermissions`: ドライブ単位の Cleanup 許可設定の取得
- `SetDriveDeprecatedVersionDeletionPermission`
- `SetDriveAbnormalDataPreservationPermission`
- `SetDriveLogicalObjectDeletionPermission`

ファイルや Namespace の作成・削除・内容変更など、ユーザーデータを直接操作する RPC は提供しません。Lifecycle MaintenanceRequest / Reinitialize と Recovery / Scrub の RPC method はまだ定義されていません。追加時も既存の WorkerService / UDS / frcon 経路を使用し、別の制御経路を設けません。gRPC の transport と handler は Management パッケージ内にあり、Management の公開 API を通じて処理します。

### Worker の設定

Worker の設定ファイルは YAML です。現在読み込まれる項目は次のとおりです。

```yaml
disks:
  - root: /data/disk1
    mountpoint: /mnt/disk1
    wwn: "0x5000000000000001"
    cleanup_delete_deprecated_versions_allowed: true
    cleanup_preserve_abnormal_data_allowed: false
    cleanup_delete_logical_objects_allowed: false
  - root: /data/disk2
    mountpoint: /mnt/disk2
    wwn: "0x5000000000000002"
  - root: /data/disk3
    mountpoint: /mnt/disk3
    wwn: "0x5000000000000003"
  - root: /data/disk4
    mountpoint: /mnt/disk4
    wwn: "0x5000000000000004"

mountpoint: /mnt/flexraid
grpc_socket_path: /run/flexraid/worker.sock
```

- `disks` には4台以上を指定し、各ディスクに `root`、物理 `mountpoint`、一意な `wwn` を設定します。
- Cleanup 許可設定は省略時に false です。
- `mountpoint` は FlexRAID の FUSE マウント先です。ディスクの root / 物理 mountpoint と同じパスにはできません。
- `grpc_socket_path` は必須です。

### Management の監視 API

Management は用途別に3つの公開 API を提供します。

- `GetStatus`: Lifecycle と Distribution の集約異常数だけを返す簡易確認。物理デバイスや容量の問い合わせは行いません。
- `GetDetailedStatus`: Distribution の集約統計と、I/O が保持する設定順の各物理ドライブの物理操作統計、WWN 解決結果、ファイルシステム容量を返します。個別取得に失敗した項目は、そのドライブの取得エラーとして返し、他ドライブの情報を隠しません。
- `Inspect`: 詳細監視に加え、Distribution の Object / Stripe / Version / Chunk の物理配置情報と、Orchestration が保持する論理 Namespace / Object / 初期化時警告、Management Background dispatcher による Orchestration Cleanup の稼働状態、ドライブ別 Cleanup 許可設定、Orchestration が算出する現在の論理空き容量を返す監査 API です。

物理ドライブ情報の取得に失敗した値は補完・推測しません。容量には取得元と取得時刻を付けます。これらの監視 API は standby デバイスを起こすための SpinUp を実行しません。物理操作統計は I/O が保持する Drive 順で返します。 `GetStatus` は Distribution の累積異常カウンターを使うため Stripe map を走査せず、Stripe 数などの inventory は含めません。`GetDetailedStatus` は全体 I/O / 容量集計とドライブ別 Cleanup 許可・現在の論理空き容量を含みます。`Inspect` は Distribution のメモリ上の物理配置 snapshot と Orchestration の Namespace snapshot を返します。Namespace の到達可能性は root からの探索と HardLink 参照を考慮します。Cleanup 候補件数・物理ファイルサイズ・削除による物理解放見込みは Orchestration の分類結果と Distribution の物理配置情報から種別別・ドライブ別に集計します。ファイル長に基づく概算であり、ファイルシステムの実割当ブロック数や論理容量の増加量を保証するものではありません。

簡易 Status は Distribution のメモリ上の異常カウンターと Lifecycle / Management Background dispatcher 状態のみを参照し、Stripe map の全走査を行いません。詳細 Status はドライブ別 Cleanup 許可設定、論理空き容量、物理容量と I/O の全体集計を返します。

公開 API ごとの Object / Stripe / Version ロック範囲は `spec/api_lock_contracts.json` に全件定義します。
