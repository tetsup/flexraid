# AGENTS.md

このファイルは、FlexRAID の実装・変更時に守る開発規約と、実装上の不変条件を定義する。利用者向けの概要・利用方法・サポート範囲は `README.md` を参照する。

仕様の変更や、README とこのファイルの記述に矛盾を見つけた場合は、どちらかを暗黙に優先して実装を進めない。コード・テスト・両ドキュメントを確認し、正しい契約を確定して両方を同じ変更で整合させる。未確定事項は推測で固定せず、未決であることを明示する。

## Constitution

FlexRAID の設計・実装は、以下の基本原則を満たさなければならない。これらは個別の実装方式を指定するものではなく、下位の要件・規約・実装が満たすべき性質を定める。

### Architecture Integrity

システムの各レイヤーは定義された責務を守り、依存方向を逸脱してはならない。レイヤー間の連携は公開された契約を通じて行い、責務の重複や逆向きの依存を作らない。

### Data Integrity

永続データおよび再構築される論理データは、構造・意味・回復可能性の観点で整合していなければならない。構造上の正しさだけでなく、各データが表す意味と、障害・中断後に正しい状態を選択または回復できることを保証する。

### Minimal Cache Integrity

特段の明示的な指示がない通常の Read / Write 操作では、各 Object の Stripe 0 は常に最新 Version を Cache に保持する。それ以外の Stripe は、当該操作に必要な最小限を Cache に保持して処理する。先読みやメンテナンスなど、通常の Read / Write と異なる明示的な指示がある場合の Cache 対象は、その指示に従う。

### Write Cache Consistency

通常の Write は Cache を正とし、永続化より先に Cache を更新する。Write ごとに永続化を要求するものではなく、永続化要求がない間は更新結果を Dirty Cache として保持する。Dirty Cache は同じ未確定 Version の内容として複数回の Write で更新できる。永続化要求があった場合は、更新済み Cache の内容を一つの Version として永続化する。

Object Lock の取得・解放は競合制御であり、Commit ではない。Lock を解放しても Dirty 状態と Watermark は変化しない。書き込み状態の遷移は「Cache 更新により Dirty になる」と「Dirty Cache を新 Version として永続化し、Commit 成功により Clean になって Watermark が進む」の二つだけとする。永続化前に Dirty を解除したり、Commit 前に Watermark を進めたりしてはならない。

### Concurrency Integrity

並行処理によってデータの整合性を損なわず、処理の進行を相互に阻害する状態を生じさせてはならない。ロックやその他の同期機構は、競合する変更を安全に制御するとともに、取得・解放の依存関係によって処理が相互に進行不能となる構造を作ってはならない。

### Lifecycle Integrity

システムおよび管理対象の状態は、明確に定義された状態と遷移によって表現する。状態の成立条件、遷移の可否、遷移に伴う処理を混同せず、状態と実際のリソースの不一致を隠さない。

### Specification Integrity

仕様・規約・実装・テストの対応関係を追跡可能に保つ。形式的に定義できる要件は機械検証可能な仕様として表現し、実装とテストがその要件を満たすことを別途検証する。仕様と実装の不一致や未定義事項を暗黙の推測で埋めない。

## Common Rules

- **Traceability:** CUE の各要件に一意な ID を付け、AGENTS.md の対応項目と Go の実装・テストに同じ ID を付ける。Go 側は一対多・多対一の対応を許容する。
- **Atomicity:** AGENTS.md の規範項目は原則一要件とし、複数要件を含めない。一要件に一つの CUE 定義を対応させる。
- **Source of Truth:** 形式化した要件の正本は CUE とする。同じ要件を CUE・AGENTS.md・Go に独立して重複定義しない。
- **Separation:** CUE は要件・状態条件、AGENTS.md は開発規範、Go は実装、テストは実装の検証を担う。各成果物の役割を混同しない。
- **Contracts:** コンポーネント間の責務、入力、出力、失敗条件を明示し、未定義の挙動を推測で補わない。
- **Minimality:** 要件にない制約や、将来の可能性だけを理由とする抽象化を追加しない。
- **Change Consistency:** 要件変更時は、対応する CUE・AGENTS.md・Go 実装・テストを確認し、必要なものを一貫して更新する。
- **Independent Verification:** CUE、単体・結合・システムテストはそれぞれ異なる観点を検証する。一つの成功を別の検証の代替としない。

## 1. 開発共通規約

- エラーを握りつぶさず、呼び出し元が操作結果を判断できる形で返す。
- 既存データを誤って破壊する可能性がある変更では、失敗時・中断時・再起動後の状態まで検討する。
- 実装変更には、外部から観測できる振る舞いを確認するテストを追加・更新する。
- コードとテストを変更する場合は、作業開始前に default branch のこのファイルを読む。

## 2. パッケージとファイル構成

主要なパッケージは次のとおり。

- `pkg/management/`: 外部 API、レイヤー横断の操作調整・排他制御、管理タスク、監視
- `pkg/orchestration/`: Header、論理 Object、Namespace、ファイル offset、配置方針
- `pkg/distribution/`: ストライプ、チャンク、冗長化、復旧、物理配置
- `pkg/io/`: 物理ファイル操作を一元提供する唯一の公開窓口
- `pkg/fuse/`: go-fuse と Management のアダプター
- `pkg/platform/`: OS・物理デバイスに関する基盤機能
- `pkg/storage/`: 物理保存形式の共通型
- `pkg/shared/`: レイヤー間で共有する型・定数
- `pkg/benchmark/`: Worker / FUSE の性能測定機能
- `cmd/flexraid/`: Worker の実行エントリーポイント、設定読み込みとマウント起動
- `cmd/flexraid-stress/`: ストレステスト用コマンド

- パッケージ境界は責務の境界とする。サブパッケージは明確な責務上の理由がある場合に追加する。
- ファイル名は小文字とし、必要に応じて単語をアンダースコアで区切る。
- ファイルは操作または明確な機能・責務ごとに分ける。責務が曖昧な `utils.go`、`helpers.go`、`common.go` を安易に作らない。
- 公開操作は操作ごとの関数として定義し、複数操作を単一の `Execute` などで振り分けない。
- 操作の実装ファイルには、原則としてその操作の Request 型、Response 型、公開関数を置く。操作固有の補助処理は同じファイルに置き、複数操作で共有する処理は責務が明確なファイルへ置く。
- 公開識別子は PascalCase、非公開識別子は camelCase とする。

## 3. 型と共通定義

- 複数レイヤーで共有する型は `pkg/shared` に定義し、各レイヤーから直接参照する。各レイヤーで型エイリアスとして再公開したり、同じ意味の型を重複定義したりしない。
- レイヤー固有の意味・責務を持つ型は、そのレイヤー内に定義する。
- 複数箇所で使用する上限値・既定値・単位定義は `pkg/shared/config` を唯一の正とし、利用箇所に数値を重複定義しない。
- 公開 API の Request / Response 型は、原則として操作ごと・レイヤーごとに定義する。名前が同じという理由だけで異なるレイヤー間の型を共有しない。
- 実行時の公開 API の Request には `context.Context` を含め、呼び出し元からキャンセル・期限・リクエストスコープの値を伝播できるようにする。初期化専用など、実行時要求ではない API は必要性に応じて判断する。
- 公開 API の Response は、その操作の結果として必要な値だけを返す。内部 map / slice / pointer をそのまま公開して呼び出し側から内部状態を変更できる形にしない。必要に応じてコピーまたは読み取り専用の値へ変換する。
- エラーは呼び出し元が判断できる形で返し、上位層で文脈を追加する場合は `%w` 等で元のエラーを保持する。エラー文字列だけを比較して分岐しない。

## 4. Object と Namespace の不変条件

### ObjectID / ParentID

- [ObjectIDPattern] `ObjectID` の文字列表現は UUIDv4 の形式とする。
- [ObjectID] `ObjectID` は有効な UUIDv4 とする。生成・文字列解析・バイナリ解析など、外部入力との境界で検証する。
- ObjectID のゼロ値を root、未設定、無効値などの特別な識別子として使用しない。
- nullable な識別子は、ゼロ UUID で代用せず、存在フラグなどで有無を明示する。
- File の `ParentID` は nullable とし、直接の Namespace 名を持たない場合がある。
- [Recoverability] HardLink から参照されない detached File は Namespace に含めず、Cleanup 対象から保護する。
- [StructuralIntegrity] root は `ParentID` が nil の唯一の Directory Object とする。ParentID が設定された Object の参照先は、存在する未削除の Directory でなければならない。親をたどったとき、すべての Namespace entry は root Directory に到達しなければならず、root 以外の Directory の自己参照・循環・root から分離した親子関係を認めない。

### Name

- [RootDirectory] root Directory だけは Name を空文字とする。
- [Name] root Directory 以外の Name は UTF-8 とし、空文字、`.`、`..`、`/`、NUL を禁止する。1〜255 バイトでなければならない。
- Name の規則は Orchestration の `validateName` を唯一の正とし、作成・検索・Rename / Link / Unlink 等の入力、Header の書き込み、起動時の Namespace 再構築から共通利用する。呼び出し元ごとに同じ条件を再実装しない。
- Header のバイナリ読み込みは個別 Object の不正 Name を Namespace 初期化まで保持できるようにする。Deleted Header は Name を含む Namespace 整合性検証より削除フラグを優先し、Name が不正でも保護せず削除待ちキューへ登録する。未削除 Object は起動時に `validateName` で検証し、不正な Object は Namespace から除外し、警告を記録して Cleanup 対象から保護する。不正な root Name は有効な root を復元できないため初期化エラーとする。

### ObjectKind / HardLink / Symlink

- [Object] 論理 Object の Kind は Orchestration が所有し、File、Directory、Symlink、HardLink を区別する。
- [NamespaceObject] Namespace 上の Object は Kind、Name、ParentID を持ち、HardLink の場合は TargetID を持つ。
- [SemanticIntegrity] HardLink の TargetID は File Object を参照しなければならない。
- HardLink の連鎖、Directory / Symlink への HardLink、Directory 自体の HardLink は認めない。
- 起動時に TargetID が File 以外を指す場合は HardLink だけを Namespace から除外・保護し、参照先 Object 自体は他の整合性条件を満たす限り保持する。Cleanup 保護された未削除 Object は、別の有効な HardLink 経由で到達可能な場合も含め、必ず初期化 warning を記録する。
- HardLink 名は参照先 File と同じ Runtime ファイル実体・属性・inode identity を共有する。名前の追加・削除・移動は、対象パスの Namespace entry に対して行い、別名を誤って削除しない。
- File の直接名が削除されても HardLink が残る場合は File 実体を保持する。最後の Namespace 参照がなくなった場合も、open handle が残っていれば handle の寿命が終わるまで実体を利用可能にする。
- Symlink のリンク先文字列は通常の論理データとして保持し、Header に格納しない。リンク自身の属性はリンク自身の属性として返し、ReadLink は保存されたリンク先文字列を返す。パス追跡・絶対/相対パス解決は POSIX / FUSE のパス解決に委ねる。
- NLink は永続化属性にしない。現在の Namespace と HardLink の参照関係から Orchestration が導出し、FUSE は返された値を使用する。

### Namespace 更新

- Directory entry の追加・削除・移動が成功したら、影響を受ける親 Directory の Mtime と Ctime を同じ操作時刻で更新・永続化する。
- 対象は Create / Mknod / Mkdir / Symlink / Link / Unlink / Rmdir / Rename。Rename が同一親なら一度、異なる親なら移動元・移動先の両方を更新する。
- 失敗した操作および変更のない Rename では親時刻を更新しない。
- ファイル内容や子 Object の属性変更では親 Directory の時刻を更新しない。
- 親時刻更新は Orchestration の Namespace 更新経路で行い、FUSE callback で独自に更新しない。
- Namespace の変更と NLink の導出元は同じ親子関係・参照関係とする。NLink の数値を個別に加減算して永続化しない。
- 複数 Header を更新する Namespace 操作について、クラッシュ時の完全な原子性を保証できない場合は、その制約を隠さず明示する。部分更新を成功状態として誤認させない。

### 永続化モデルと Namespace の対応

[Namespace] Namespace は独立したツリーやデータベースとして保存せず、各 Object の Header を正として起動時に再構築する。
Namespace を構成する各 Object は CUE の NamespaceObject 定義に従う。
[NamespaceObjects] Namespace の Object 集合は ObjectID をキーとする。
[NamespaceSpecification] Namespace の構造・意味・回復可能性の制約を合成した仕様を適用する。
[NamespaceIntegrity] Namespace 全体の整合性検証には NamespaceIntegrity を使用する。
- [HeaderFields] 永続 Header は formatVersion、削除状態、ObjectID、Name、所有者、サイズ、時刻、Layout などの共通フィールドを保持する。

| 論理要素 | 永続化単位 | 永続化する情報 | メモリ上だけに保持する情報 |
|---|---|---|---|
| root Directory | 通常の Directory Object | 有効な ObjectID、Kind、ParentID=nil、属性 | children |
| [Directory] Directory | Directory Object | ObjectID、Kind、ParentID、Name、属性 | children |
| [File] File | File Object | ObjectID、Kind、ParentID（直接の名前がなければ nil）、Name、属性、および Distribution が管理するデータストライプ | Runtime 状態、open handle、キャッシュ |
| [HardLink] HardLink | 独立した HardLink Object | ObjectID、Kind、ParentID、Name、TargetID | TargetID から解決した File Runtime への参照 |
| [Symlink] Symlink | Symlink Object | ObjectID、Kind、ParentID、Name、属性。リンク先文字列は Header ではなく通常の論理データ | Runtime 状態 |

- ObjectID は永続化された Object の識別子であり、Namespace の親子関係は Header の ParentID / Name で表す。
- Directory の children、HardLink の解決済み参照、NLink、Namespace の検索用構造など、永続 Header / データから再構築できる情報を独立した永続データとして重複保存しない。
- File の実データは File Object に一つだけ保持する。HardLink Object は名前と TargetID のみを保持し、データストライプを複製しない。
- 起動時は永続 Object を読み込み、Header を検証したうえで ParentID / Name から Directory children を構築し、HardLink の TargetID を File に解決する。
- 起動時に再構築した Namespace は上記の仕様を満たさなければならず、Namespace 全体の検証には `#NamespaceIntegrity` を使用する。
- Namespace の追加・削除・移動では、対象 Object の Header に保持する ParentID / Name 等を更新する。Directory children を永続化したり、親 Directory に子一覧を別途書き込んだりしない。
- File の属性変更は該当 Header を更新し、ファイル内容の変更は Distribution のストライプ API を通じてデータを更新する。サイズ変更で配置計画が変わる場合の移行規則は Orchestration の責務に従う。
- HardLink の追加・削除は HardLink Object 自身の永続化・削除と、参照先 File の ParentID / Deleted 状態の更新で表現する。参照先 File のデータを HardLink ごとに複製しない。
- Namespace 操作が複数 Header の更新を伴う場合、更新順序と失敗時の状態を考慮する。複数 Header をまたぐトランザクションやクラッシュ時の完全な原子性は保証されないため、途中状態を成功として扱ったり、未完了の更新を隠したりしない。
- 論理削除は Header の Deleted 状態で表し、物理削除は Cleanup に委ねる。Namespace から見えなくなったことだけを理由に、open handle が利用中の File 実体や不整合保護対象を削除してはならない。

## 5. レイヤーの責務

### Management

- FUSE および将来の管理 API に対する、ファイルシステム全体の公開窓口となる。FUSE からの通常操作は Management を経由し、FUSE から Orchestration / Distribution を直接呼び出さない。
- ファイルシステム操作 API、管理操作 API、監視 API、制御 API を提供する。Foreground の OneShot 操作は同期応答し、長時間の Foreground Workflow は Task として開始・進捗確認・キャンセルを扱う。Cleanup の候補・分類・実行状態は Orchestration が所有し、実行単位の選択と起動は Management の Background dispatcher が行う。Cleanup を Task として二重管理しない。
- **システム全体の実行状態を所有する唯一のレイヤー**となる。
- [LifecyclePhase] Lifecycle は Initializing / Ready / CacheLimited / Draining / Maintenance / Failed の6状態とする。CacheLimited はキャッシュ追加を制限する稼働状態であり、Exclusive drain や Maintenance と同義ではない。
- [CacheLimitedAdmission] CacheLimited では通常の POSIX 操作を Ready と同様に許可する。新しい Cache entry の追加または保持 Cache payload を増加させる操作だけを Cache mutation 境界で拒否する。Read は通常の Stripe 単位 Cache lookup を行い、Cache miss は Distribution I/O 前に拒否する。既存 Cache entry は利用可能とし、Writeback / Cleanup を継続する。
- [LifecycleDriveFailure] Management が観測する `DriveControlState.operationalState == Available` の Drive が0台になった場合に Failed とする。1台以上残っている限り、Drive 数の減少や冗長性の低下だけでは Failed としない。
- [MapIntegrityCounter] 各 Map の所有レイヤーは参照・更新時に対象エントリの整合性を検証し、結果を Management に報告する。Management は Map の整合性異常カウンタを Map 種別と Map 内エントリの識別子ごとに独立して保持する。同じ対象の整合性検証が異常なら連続カウントし、同じ対象の検証が正常に成功した場合だけ0へリセットする。他の対象の正常・異常や、通常の操作成功ではリセットしない。対象Mapは Orchestration の HeaderMap(ObjectID)、ObjectMap(ObjectID)、DirectoryChildrenMap(親ObjectID+Name)、StripeCacheMap(ObjectID+StripeID)、DeletionQueueMap(ObjectID)、ProtectedObjectsMap(ObjectID)、Distribution の ObjectMap(ObjectID)、StripeMap(ObjectID+StripeID)、StripeChunksMap(ObjectID+StripeID+ChunkNo)、VersionChunksMap(ObjectID+StripeID+Version+ChunkNo)、VersionMissingMap(ObjectID+StripeID+Version+ChunkNo)、OrphanMap(ObjectID)、Orchestration の CleanupCandidateQueue(ObjectID+StripeID+Version+IOIndex+Method) とする。ローカル一時Map、メトリクス集計Map、単なる計算用Mapは対象外。閾値は正の値とし、具体値は実装ポリシーとして未確定にする。
- [MapIntegrityFailure] 同一 Map 種別・同一エントリの異常カウントが規定閾値以上になった場合に Failed とする。1回の異常や閾値未満の断続的な異常は単独で Failed にせず、メトリクスで観測する。
- [SystemFailureCondition] Failed 判定は読み書き可能な Drive が0台、または MapIntegrityCounter のいずれかが閾値に到達した場合に成立する。個別 Object の読み出し不能、配置不能、Stripe の Degraded は、それだけではシステム全体の Failed 条件にしない。
- [CacheLimitObservation] CacheLimited への移行は、Runtime Object Cache 使用量が FlexRAID の設定上限以上、または OS が報告する利用可能 RAM が設定下限以下になった時点で即時に行う。復帰は各条件に独立したヒステリシス幅を適用し、Cache 使用量が「上限−Cache ヒステリシス幅」以下、かつ利用可能 RAM が「下限＋RAM ヒステリシス幅」以上になった場合に限る。停止側の判定に復帰用ヒステリシスや確認タイマーを適用してはならない。既定値は GitHub-hosted Linux runner (16 GiB RAM) を想定し、Cache 上限 2 GiB / ヒステリシス幅 256 MiB、利用可能 RAM 下限 2 GiB / ヒステリシス幅 1 GiB とする。各値は独立して設定可能とする。判定は Scheduler の既存定期 poll 経路から実行する。現行実装では background poll の tick を再利用するが、その tick 間隔は CacheSafety の契約値ではなく、将来も Background worker の実行間隔と一致させる要件はない。安全観測に失敗した場合は CacheLimited 側に倒し、観測不能のまま Cache growth を許可しない。
- [CacheGrowthAdmission] CacheLimited 中は新たな Runtime Object Cache entry の追加、および既存 entry の保持 payload 増加を認めない。既存 entry の読み出し・解放、payload を増加させない更新、通常の eviction、Dirty Cache の永続化は継続できる。
- [CacheLimitedReadAdmission] CacheLimited 中の Read は通常どおり Stripe 単位で Cache を参照する。Cache hit は許可し、Cache miss 後に Distribution から永続データを読み込む段階で拒否する。要求範囲全体の事前走査や、Orchestration での事前 Cache residency 判定は行わない。
- Stop は最優先の Exclusive 要求として安全単位の境界で実行し、Lifecycle に停止専用の状態を追加しない。
- [Transition] Lifecycle の遷移条件は定義された from / to / trigger の組み合わせに従う。Ready は CacheSafetyLimitReached で CacheLimited へ移行し、CacheLimited は CacheLimitsRecovered で Ready へ戻る。Ready / CacheLimited / Failed から Maintenance への同一の遷移要求は Draining を経由する。Ready / CacheLimited では受付済み処理の完了を待ち、Failed では既に処理停止済みとして Draining を直ちに完了させる。CacheLimited も Ready と同様にシステム Failed 条件を優先する。Maintenance から Ready へは必ず Initializing を経由し、初期化完了時だけ Ready とする。初期化失敗時は、システム Failed 条件に該当すれば Failed、該当しない回復可能な失敗なら Maintenance に留まる。
- [TransitionSet] 実際の遷移は StateMachine の状態判断と、副作用を実行する Transition Coordinator / Hook Executor を分離して扱う。
- Worker の通常 gRPC サーバーは Management が所有し、Management の `Start()` で起動、`Stop()` で停止する。Lifecycle Phase とは独立して常時接続可能とするが、各 RPC の受付可否は Admission Matrix に従う。Initializing 中に実行できる RPC は Lifecycle Phase のみを返す `GetStatus` と Worker 停止要求に限る。
- gRPC サーバーはファイルシステム初期化の完了を待たずに起動する。停止時は新規要求の受付を止め、受付済み要求を安全に終了させてから GracefulStop し、期限内に終了しない場合のみ強制停止へ移行する。
- WorkerService の gRPC transport / handler 実装は Management パッケージ内部に閉じる。外部に公開する契約は Protocol Buffers の service / message 定義と Management の公開 API とし、gRPC 用 handler を Management の別の公開操作層として露出させない。
- gRPC handler は RPC メッセージと Management Request / Response の変換・入力検証を担い、操作の受付可否・排他・Lifecycle 判定・実行優先順位は Management の既存 Scheduler / admission 経路に従う。handler から下位レイヤーを直接呼び出さない。Worker の UDS は OS のソケットファイル権限で接続元を制限し、Web 認証・セッション認証は frcon が担当する。

#### Lifecycle StateMachine / State Hooks

- Lifecycle の現在状態・遷移要求・遷移結果を StateMachine が管理する。
- [LifecycleSnapshotIntegrity] Lifecycle Snapshot は現在状態と実行単位を保持する。Initializing 中は初期化以外の実行単位を保持しない。Maintenance 中は通常の active operation と Background worker を保持しないが、Maintenance 専用 Foreground Task は `runningExclusive.kind == Maintenance` として実行できる。実行中の Exclusive は Maintenance または Failed の Phase に属する。
- 状態ごとに `OnEnter` と `OnExit` の Hook を登録できる。Hook は `context.Context` を受け取り、失敗を error として返す。状態に依存するバックグラウンドプロセスや監視処理などの開始・終了は、呼び出し元が個別に順序制御するのではなく、該当状態の Hook に登録する。
- StateMachine の状態判定ロジックを I/O、goroutine 起動停止、他レイヤー API 呼び出し等に依存させない。
- 遷移元の `OnExit` を実行し、成功した後に遷移先の `OnEnter` を実行する。両 Hook が成功した場合に限り、遷移先状態を確定・公開する。Hook の実行中に遷移先状態を先行して公開しない。
- `OnEnter` が失敗した場合は遷移を成立させず、同じ遷移で既に起動した処理があれば、その処理に対応する終了処理を逆順に実行してロールバックする。ロールバックの失敗も呼び出し元へ伝え、隠さない。
- `OnExit` が失敗した場合は遷移先へ進まず、遷移失敗として扱う。終了処理が一部だけ成功した可能性を考慮し、状態と実プロセスの不一致を黙って通常運用へ戻さない。必要な復旧または Failed への遷移は、明示的なエラー処理として行う。
- 同じ状態に留まる要求では Hook を実行しない。実際の状態変更一回につき各 Hook は一度だけ実行し、並行する遷移要求による二重実行を防ぐ。Hook 実行中に同じ StateMachine の別遷移を並行実行しない。
- Hook は StateMachine 内部の状態 Mutex を保持したまま実行しない。遷移の直列化は別の仕組みで保証し、Hook から Lifecycle / Management API を呼び出しても状態 Mutex の自己デッドロックを起こさないようにする。
- Lifecycle に依存する worker は `OperationProfile.condition` に含まれる Phase の間だけ稼働する。Ready と CacheLimited の両方を許可する Writeback / Cleanup worker は両状態間の遷移で停止せず、Ready 専用 worker は CacheLimited への遷移時に停止する。gRPC サーバーは Ready 依存 worker ではなく、Lifecycle Hook で起動・停止しない。初期化処理は Ready への遷移前に完了させる。main や FUSE mount 処理に worker の個別起動・停止順序を重複して持たせず、main は Management の Lifecycle 開始・停止 API を呼び出す。Initializing 中は Stop と Lifecycle Phase のみを返す Status だけを受け付け、FUSE は Ready への遷移後に mount する。

- [OperationNature] 操作の性質は、処理効果と安全境界に基づいて分類する。通常の POSIX 操作と、CacheLimited 中も Read 要求として受け付けて Stripe 単位の Cache lookup を行う Read は `POSIX` / `CacheRead` に分ける。Cache miss 後の Distribution read は別途拒否する。Nature の集合は `spec/lifecycle.cue` の `#OperationNature` を正とする。
- [OperationProfiles] 各 Nature に対応する実行 Profile は一つだけとし、`spec/lifecycle.cue` の `#OperationProfiles` を正とする。
- [OperationCatalog] 個々の業務と Nature の対応は `spec/lifecycle.cue` の `#OperationCatalog` を正とし、一つの業務に複数の Nature を割り当てない。FilesystemRead は CacheRead、その他の POSIX filesystem 操作は FilesystemOther とする。
- [ExecutionProfile] 各 OperationNature は `condition` と `mode` を並列に持つ。`condition` は実行可能 Lifecycle Phase、`mode` は Background / Foreground。Foreground の `response` は Synchronous / Task のいずれかであり、Background に要求単位の response / Task は持たせない。
- [OperationDefinition] 個々の業務は Nature のみを宣言し、実行条件・実行形態は Nature に対応する Profile から導出する。業務ごとに同じ条件・形態を重複記述しない。
- [AdmissionMatrix] Phase × OperationNature の受付可否は ExecutionProfile の `condition` から `spec/lifecycle.cue` 内で導出する。Admission と実行条件に別々の許可 Phase を定義しない。
- [ExecutionMode] Background は Initialize 済みの Ready / CacheLimited 中、各 OperationProfile が許可する範囲で継続・反復実行する処理。Foreground は明示要求による一回の処理であり、短い OneShot も長時間 Task も同じ Foreground に属する。
- [ExecutionResponse] Foreground / Synchronous は要求内で結果を返す。Foreground / Task は Task ID を返し、進捗・完了・キャンセルを別途管理する。Task は ExecutionMode ではなく応答・管理方式である。
- Status: Initializing 中に許可する Status は Lifecycle Phase のみを返し、初期化途中の下位レイヤー状態を照会しない。Status は Foreground / Synchronous で全 Phase から受け付ける。
- TaskControl: Recovery / Scrub の進捗照会は Observation、キャンセル要求は TaskControl として扱う。TaskControl は Foreground / Synchronous で初期化完了後に受け付け、安全な実行境界でキャンセルを反映する。Worker Stop とは別操作とする。
- Recovery: 明示的な全体 Recovery workflow は Foreground / Task かつ Maintenance 専用とする。Distribution Read 中の Stripe 再構築・同一 Version 内 repair は通常 Read の一部であり、この Recovery workflow とは区別する。Ready からの要求で自動的に Maintenance へ遷移させず、MaintenanceRequest と Reinitialize を明示的に別操作として扱う。
- Scrub: Scrub は現時点では保守的に Foreground / Task かつ Maintenance 専用とする。走査・修復の詳細と通常 I/O との排他要件が確定し、安全な共存を証明できた場合にのみ condition を Ready へ広げる。Ready からの要求で自動的に Maintenance へ遷移させない。
- CacheRead: Read は Ready / CacheLimited で受け付ける。CacheLimited では Stripe 単位の Cache hit を許可し、Cache miss 後の Distribution read を拒否する。
- OrchestrationWriteback / OrchestrationCleanup: Background として Ready / CacheLimited 中に実行する。CacheLimited でも Dirty Cache の永続化と不要 Cache / Version の Cleanup を止めない。
- OrchestrationCleanup: Orchestration の Cleanup は Background として Ready / CacheLimited 中に実行し、旧 Version の削除・異常 Version の保全・論理削除 Object の物理削除を含む全候補・queue・処理判断を Orchestration が所有する。Distribution は次に削除する物理 Version とその Drive を Snapshot として返し、指定された一 Version の処理だけを実行する。
- ManagementBackgroundWork: Management 所有の Background work は Ready 中に実行する。`MaintenancePolicy` / `MaintenanceExecutor` は Lifecycle の Maintenance Phase と同義ではない。
- CleanupExecution: `cleanup run` は Ready 中に Cleanup を要求する Foreground / Synchronous 操作であり、Background Cleanup worker のキューや候補選択を変更しない。Ready 依存 Background dispatcher が停止する Maintenance 中は受け付けない。進捗は Cleanup の状態として観測する。
- [Errno] Admission 拒否時に使用する errno の集合は `spec/lifecycle.cue` の `#Errno` を正とする。
- [AdmissionRule] 拒否時の errno は AdmissionRule に定義する。一般に遷移・実行中の拒否は EBUSY、Failed による通常操作・Cleanup 拒否は EIO とする。
- 操作受付と状態遷移の競合を防ぐため、admission 登録と Lifecycle 遷移を原子的に調停する。実行権の取得待ちを含め、受付済み操作の開始・完了を追跡し、drain 時には新規受付を止めて必要な実行単位の完了を待つ。
- Orchestration と Distribution の双方を統括する。通常のファイル操作では Orchestration を呼び出し、Orchestration が Distribution を呼び出す親子関係を維持する。
- Cleanup、Recovery、Scrub 等のレイヤー横断の管理ワークフローでは、必要な論理判断を Orchestration に依頼し、物理ストライプ処理を Distribution に依頼する。意味上 Orchestration を通すべき通常データ操作を、Management から Distribution へ迂回させない。
- Orchestration / Distribution の内部状態を直接変更しない。各レイヤーが公開する API を通じて操作し、状態の所有者と排他制御の所有者を分離する。
- Management は Lifecycle / Scheduler による受付可否・優先順位・drain を調停する。独立した Background queue は `Management.RegisterBackgroundWorker` で登録し、低い priority 値を先に選択する。Worker の `RunUnit` は一つの安全単位だけを実行し、Worker 自身は実行ループを持たない。通常のファイルシステム操作を一つのグローバル実行ロックで直列化しない。Management の `stateMu` は初期化済みレイヤー参照・状態フラグの公開と短時間の Snapshot に限り、下位レイヤー API の実行中は保持しない。論理状態の競合は Orchestration が所有する Object ロックグループで保護し、FUSE callback 自身は排他ロックを取得しない。Exclusive / Stop 等は新規操作の受付を止め、実行中の操作が Object ロックグループを解放して完了するのを待つ。
- Management を含む全レイヤーの診断メトリクスは pkg/metrics の単一 Reducer が一元的に所有・集計する。各レイヤーは事象の発生元として型付きイベントを Publish し、他レイヤーの診断集計値を所有・再集計しない。Management は監視応答の構成を担うが、診断集計値を独自に保持しない。Lifecycle、Admission、Scheduler、Worker の実行可否・優先順位など制御に使う状態は診断メトリクスに置き換えず、各制御責務を持つレイヤーが所有する。
- Cleanup の候補・分類・実行状態は Orchestration が所有し、Management の Background dispatcher が Cleanup の安全単位を実行する。Distribution に独立した Cleanup worker を設けず、Distribution は Orchestration に次の物理 Version / 必要 Drive を返す read-only API と、指定された一 Version の削除 API を提供する。Management は Cleanup worker の実行単位を選択・Admission し、Orchestration の Object ロックグループ規則を迂回しない。Cleanup の進捗は永続化せず、起動時・再開時に Orchestration が現在状態から候補を再構築する。
- Management は Background dispatcher を所有し、Writeback / Cleanup 等の独立した Queue / Worker の次の安全単位を選択する。各 Worker は自レイヤーの Queue と候補状態を所有し、Management は候補一覧を複製しない。Management は各単位の実行前に Worker が公開する制御用の候補・実行状態を使って優先順位を再評価する。診断メトリクスを制御状態の正本として使用しない。初期優先順位は Writeback を Cleanup より高くする。Worker 失敗時は選択順の最後尾へ移し、他 Worker を先に試す。各 Background 安全単位の開始前に Foreground の実行・待機を確認し、存在する場合は1秒待って再確認する。存在しない場合は待機せず優先順位を調停して一つの安全単位を実行する。安全単位の完了後は直ちに Foreground の確認へ戻り、Foreground が到着しない限り連続実行する。Queue が空の場合の再確認間隔は1秒とする。通常のファイルシステム操作をグローバルロックで直列化せず、論理 Object の競合は Orchestration の Object ロックグループで保護する。
- [ExecutionSchedulerState] Scheduler の共有状態は active / waiting Foreground 数、active Background safe unit 数、Exclusive admission closure、queued / active Exclusive、Stop 要求を保持する。Background safe unit は全 worker を通じて最大一つとする。Background と Foreground は同時実行でき、競合する論理データは Orchestration のロックで調停する。Exclusive 実行中に Bookkeeping が待機する状態は許容する。
- [ExecutionAdmission] 新規通常 Foreground は Exclusive / Stop による admission closure 後は拒否する。Bookkeeping は closure 後も受け付ける。CacheLimited 中も Ready と同様に通常 POSIX / CacheRead / Bookkeeping の Foreground admission を許可し、Cache growth の可否は cache mutation 境界で個別に判定する。closure 前に admission 登録済みの Foreground は、キュー投入が Exclusive 要求より後になっても Draining / Maintenance 中は `AcceptedBeforeClosure` として受理し、Exclusive safe unit の開始前または safe unit 間で完了させる。Failed への遷移後にこの例外で通常操作を再開しない。Background は各 safe unit の開始時に active / waiting Foreground がなく、Exclusive admission が開いている場合に限り待機なしで開始できる。Foreground が active / waiting の場合は1秒後に再確認する。実行中 Background safe unit は Foreground の開始を妨げず、Foreground は実際に競合する下位レイヤーのロックだけを待つ。
- [ExclusiveAdmission] Exclusive / Stop は新規 admission を閉じた後、受付済み Foreground と active Background safe unit がすべて drain され、Exclusive が実行中でない場合に限り次の Exclusive safe unit を開始する。Bookkeeping は Exclusive safe unit の間に処理し、完了後の次の Exclusive unit は Bookkeeping の完了を待つ。
- [ExecutionSchedulerContract] FUSE callback 全体を一つの Foreground 受付単位とする。callback が一つの Management API のみを呼ぶ場合はその API entry で受付し、複数 API を呼ぶ場合は `Management.RunForeground` で一度だけ受付して同じ Context を各 API に伝播する。入れ子の Management API は Foreground 数を重複計上しない。Foreground の受付登録と Background の実行許可取得は同じ admission gate 上で原子的に競合し、Foreground が実行中または待機中なら Background の新しい処理単位を開始させない。Foreground 同士は並行実行し、実行中の Background 処理単位とも並行実行する。Foreground は Background の完了を待たずに開始し、データ競合は下位レイヤーのロックで調停する。
- Exclusive / Stop の要求は新規 Foreground / Background の admission を閉じてから queue に登録する。閉鎖前に受付済みの Foreground は実行・完了まで drain し、実行中の Background は現在の安全単位を完了する。両方が drain されるまで Exclusive / Stop の処理単位を開始しない。閉鎖後の新規通常 Foreground は EBUSY とし、Bookkeeping のみは既存 handle の解放に必要なため受け付け、Exclusive の安全単位間で処理する。Stop は admission を再開しない。Exclusive 完了後に Ready へ戻り、後続 Exclusive が残っていない場合に限り通常 admission を再開する。
- Orchestration Cleanup の安全単位は、一つの ObjectID に属する物理 Version 候補群の一候補、または論理削除 Object の一つの (StripeID, StripeVersion) とする。論理削除 Object は全 Version を一括削除せず、各単位の完了後に次の Version を再選択する。Management の MaintenanceExecutor は Provider が定義する最小安全単位を使用する。Management dispatcher は単位ごとに実行許可を解放・再取得し、次の Worker を優先順位に従って選択する。Background worker 自身は Scheduler の実行ループを所有しない。Management の Scheduler mutex を下位レイヤー処理中に保持しない。

#### Maintenance Policy / Executor

- Management が Background として実行する最適化処理は、実行判断を行う `MaintenancePolicy` と、判断された作業を実行する `MaintenanceExecutor` に分離する。Maintenance は Background 全般の別名ではなく、Management が実行主体となる保守作業を対象とする。Orchestration が実行主体となる Cleanup はこの Policy / Executor の対象外とする。
- `MaintenancePolicy` は、各 `MaintenanceWorkProvider` が提示する作業候補、I/O から取得したドライブ状態、Foreground の受付・実行状況などの制御 Snapshot を入力とし、`MaintenancePlan` を決定する。診断メトリクスは pkg/metrics の Reducer が集計し、Policy の制御状態の正本にはしない。候補一覧は作業の出所であり、Policy は作業の具体的な実行方法を持たず、Executor は省電力・優先度などの判断ロジックを持たない。Cleanup の候補選定・実行判断は Management の Policy に持ち込まない。
- `MaintenanceWorkProvider` は自レイヤーが所有する状態から、作業候補と計画・実行に必要な情報を読み取り専用 Snapshot として提供する。Management は候補の所有者にならず、候補一覧やレイヤー内部状態を独立した正として複製しない。診断用の候補数・物理サイズ・解放見込み等は、変更イベントを受けた Metrics Reducer が保持・差分更新する。実行時には所有レイヤーの公開 API を使用する。
- `MaintenancePlan` は順序付きの `MaintenanceBatch` と `MaintenanceWorkItem` で構成する。Batch は Policy が決めた作業のグルーピングであり、ロック範囲ではない。WorkItem は Provider ID、Provider が識別する Work ID、および Policy が判断に使った Disk ID 情報を保持する。
- `MaintenanceExecutor` は Plan の Batch / WorkItem の順序を変更せず、各 WorkItem について Provider の最小安全単位を一度ずつ実行する。Provider はその WorkItem が完了したかを返し、未完了なら次回も同じ WorkItem を続ける。Executor は計画外の作業を追加せず、Disk ID に対応するドライブ状態を再取得・再判定せず、SpinUp / SpinDown もしない。
- MaintenanceExecutor は Plan の Batch / WorkItem の順序を維持し、Provider の最小安全単位を実行する。各単位の前後で Scheduler の Background admission permit を取得・解放する。Scheduler は Foreground / Exclusive / Stop との受付・優先順位を調停するが、通常ファイル操作の Object ロックを代替するグローバル排他ロックを設けない。Provider が Object の論理状態を参照・変更する場合は Orchestration の Object ロックグループ規則に従う。
- MaintenancePolicy / Executor が扱う Management 所有の保守作業では、停止中ドライブの扱いを Policy が判断する。Cleanup の対象 Drive 選択・許可判定は Orchestration が Drive 単位の Cleanup 許可レベルに従って行い、Distribution は指定された処理を実行する。
- ドライブ状態の観測と SpinUp / SpinDown の OS 固有操作は I/O が提供する。Management はドライブ単位の Cleanup 許可レベルを所有し、設定ファイルで初期値を受け取り、公開 API で実行中に変更する。許可情報は Orchestration に公開し、Orchestration が不要 Version 等の物理 Cleanup と論理削除 Object の物理削除の双方について対象 Drive・削除単位・処理方法を判断する。Management は許可情報を更新するだけで、削除対象や削除単位を選択しない。許可情報の変更自体は削除処理を開始しない。
- [DriveObservationState] 物理ドライブの個別観測値は unknown / supported / unsupported / unavailable を区別し、未観測・非対応・観測失敗を正常値や故障値として扱わない。
- [DriveRuntimeObservation] Drive Runtime Observation は WWN に対応する物理デバイス状態取得可否・識別、保存領域容量の取得可否・数値、モデル・媒体種別・回転有無・SMART・温度・回転状態・電源状態と各 probe capability、および3種類のCleanup許可ポリシーを独立して保持する。
- [DriveControlState] Drive の I/O 経路が観測上利用可能である条件は、物理デバイス状態取得・識別と保存領域の双方が利用可能なこととする。配置候補へ渡す AvailableBytes はこの状態が Available の場合のみ実測値を使用し、それ以外は0とする。SMART・回転・電源状態は単独でI/O経路を無効化しない。Cleanupの各実行許可は I/O 経路の観測可否と対応する個別ポリシーの論理積から導出する。これは実行前提の判定であり、個別I/Oの成功や必要容量を保証しない。
- [DrivePlacementProjection] DriveControlState は配置判定用に operationalState と placementAvailableBytes を公開し、配置計画はこの projection のみを利用する。
- [DrivePlacementCapacity] 配置可能容量は I/O が所有する最新の実 AvailableBytes から同じ I/O の予約総容量を差し引いて求める。DriveControlState が Available でない場合、または容量観測が利用不能な場合は配置可能容量を0とする。予約容量が実 AvailableBytes 以上の場合も配置可能容量は0とする。
- [IOPhysicalFileReservationLedger] 各 I/O インスタンスは物理ファイル予約IDをキーとする一元的な予約Map、予約総容量、最新の実 AvailableBytes を所有する。予約総容量はMapの値の合計とし、allocatable は最新実 AvailableBytes から予約総容量を差し引いて再計算する。capacityMu はMap・予約総容量・実容量・allocatable を保護し、capacityRefreshMu は実容量観測と Write 完了時の観測・予約解放を直列化する。ロック順は capacityRefreshMu → capacityMu とし、capacityMu を保持したまま capacityRefreshMu を待たない。Management は予約状態を複製・所有しない。
- [PlacementReservationAdmission] 一つの I/O に対する複数物理ファイルの予約は、予約ID重複・容量不足・容量観測不能のいずれかがあればMapを変更せず、一括して成立または不成立とする。予約解放は物理ファイルID単位で行う。物理ファイルの Write 成功・失敗後は実容量を再観測し、予約Mapから当該ファイルの予約を取り除く操作と実容量更新・allocatable 再計算を同じ台帳排他区間で確定する。Delete 等で実容量が変化した場合も最新実容量を更新して再計算する。Management は複数 I/O への予約バッチを順に委譲し、後続 I/O の拒否時は先行 I/O の予約を物理ファイル単位でロールバックする。Distribution の read-repair も書き込み先 I/O で単一物理ファイルの予約を成立させてから Write する。
- [PhysicalFileReservationRelease] I/O の予約解放は物理ファイルID一つだけを対象にし、他ファイルの予約値・予約総容量を変更しない。未登録IDの解放は状態を変更せず、繰り返し呼び出しても安全な no-op とする。
- [PhysicalChunkReservationSize] 物理ファイル予約量は物理 Chunk の割当単位を使う。予約量は `max(ChunkSize, payloadBytes)` とし、Mirror の短い Stripe 0 も最低1 Chunk 分を予約する。物理 Chunk ファイルに追加の長さヘッダーは付与しない。
- 初期実装に学習、適応的な効率推定、複雑な最適化アルゴリズムを持ち込まない。効率計算・アルゴリズム比較は外部シミュレータで行う。Policy は差し替え可能にし、判断入力・Plan・実行結果を観測できるようにする。

起動・初期化・停止のライフサイクルを統括する。下位レイヤーの初期化を適切な順序で実行し、Orchestration に Header の読み込み・検証、Namespace 構築・整合性検査を行わせる。Orchestration は Deleted Header と物理 Version の状態から Cleanup 候補を再構築する。Management は `CleanupPermissionStore` を所有して更新し、Orchestration に共有する。削除候補の選択・分類・削除ワークフローは Orchestration に集約し、Management は削除キューや ObjectID / StripeID の候補を複製しない。全レイヤーの初期化と整合性確認が成功するまで外部操作を Ready として受け付けず、Initializing 中に受け付ける API は Stop と Lifecycle Phase のみを返す Status に限定し、途中の下位レイヤー状態を公開しない。初期化完了後に Lifecycle が Ready へ遷移し、その後 Management の Background dispatcher が登録済み Worker の安全単位を実行する。停止時は dispatcher の新規 Admission を閉じ、実行中の安全単位を drain する。バックグラウンドプロセスの起動が完了するまでは FUSE mount を行わず、通常の外部操作を受け付けない。
- 起動時に Management が設定を読み込み、各ストレージのマウントポイントと物理ドライブ WWN を一組として保持する。マウントポイントごとに対応する WWN を明示し、自動推測で補完しない。設定内でマウントポイントまたは WWN が重複する場合、WWN を I/O 経由で一意に解決できない場合、対応デバイスを確認できない場合は Ready にせず初期化を失敗させる。Management はこの対応付けを WWN をキーとするドライブ状態管理・電源制御の基礎情報として所有する。
- 各ストレージ設定は FlexRAID の I/O root、物理ファイルシステムの mountpoint、WWN の3項目を必須とする。設定読み込み後、物理ストレージディレクトリの作成や Distribution の初期化など副作用を伴う処理より前に、重複・欠落を検証し I/O の公開 API で WWN を解決する。
- I/O の WWN 解決は Linux の `/dev/disk/by-id/wwn-*` を基準とし、パーティションではなく物理ブロックデバイスを対象とする。別識別子へのフォールバックは禁止する。
- Management は設定済み WWN のみを指定できる `SpinUp` / `SpinDown` API を提供し、実際の OS 固有デバイス操作は I/O の公開 API に委譲する。電源制御の判断・スケジューリングは Management に属し、今回の API 実装自体は自動制御を開始しない。
- Management は `pkg/shared` の `CleanupPermissionStore` を唯一の共有状態として所有し、各 Drive の旧 Version 削除・異常データ保全・論理削除 Object 削除の許可を独立して管理する。初期値は設定ファイルから受け取り、公開 API で実行中に変更する。Management だけが Store を更新し、Orchestration は同じ Store の Snapshot を読み取る。許可更新は Object ロックグループの取得を待たずに反映し、現在処理中の Stripe Version 単位には影響せず、次の Version 単位の開始時から適用する。
- [DriveCleanupPermission] 各 Drive の旧 Version 削除は deleteAllowed、異常データ保全は preserveAllowed、論理削除 Object の物理削除は deleteLogicalObjectsAllowed で制御し、それぞれ独立した許可情報とする。
- Management は共有 Store を更新する。Orchestration は論理削除 Object の各 Stripe Version 処理開始時に、Distribution から対象 Version の IOIndex だけを Snapshot し、その Drive の許可を確認する。Distribution は Orchestration から指定された物理操作を実行し、Drive ごとの許可状態や論理的な削除可否を再判断しない。論理削除 Object の Cleanup は open handle 数だけを runtimeFile.mu の短時間の保護下で確認し、物理 I/O 前に Mutex を解放する。Object ロックグループと Stripe Cache ロックは取得しない。Distribution は対象 (ObjectID, StripeID, StripeVersion) の Version ロックだけを物理削除中に保持する。
- 設定ファイルの各 disk は `cleanup_delete_deprecated_versions_allowed` / `cleanup_preserve_abnormal_data_allowed` / `cleanup_delete_logical_objects_allowed` を任意指定でき、省略時はすべて false とする。実行中の変更は Management API を通す。外部コマンドから API を呼ぶ IPC / control socket は Management の公開境界として実装し、CLI が下位レイヤーや内部 map を直接操作しない。
- Cleanup の候補・削除待ちキューは Orchestration が一元所有する。キューは Deleted Header と Distribution の物理 Version 情報から再構築可能なメモリ上の候補索引であり、永続化したり Management / Distribution に複製したりしない。Management はドライブ単位の許可情報を Orchestration に渡す。Orchestration は通常 Object の候補分類時に Object ロックを取得し、キャッシュ済み Stripe 0 Watermark と最新 Header を基準に物理 Version の削除可否・処理方法を判断する。論理削除 Object は一回の Cleanup 安全単位につき一つの (StripeID, StripeVersion) だけを削除し、未完了 Object は Deletion Queue に残して次回の単位で続行する。最後の Version の削除後に Distribution metadata、Header、Object、Deletion Queue を回収する。論理削除済み Object の物理削除中は Orchestration Object ロックや Stripe Cache ロックを保持せず、open handle がないことを確認した後、Distribution が対象 Version ロックだけを保持する。

### Orchestration

- [ObjectLockGroup] すべての公開 Object / Namespace 操作は、必要な Object を ObjectID の16バイト値の昇順で一括取得し、逆順で解放する Object ロックグループを使用する。同一 Object の複数要求は統合し、Exclusive を優先する。複数 Namespace entry を扱う場合は親 Directory、entry Object、および HardLink の参照先 File Object を含め、ロック取得後に対象 entry の同一性を再検証する。File データ・Cache の同期は既存の backing runtimeFile ロックと組み合わせ、Namespace Object ロックより後に取得する。
- [ReleaseObjectLockCondition] Release は通常の openCount 更新に Object ロックを取得しない。論理削除済み File の最後の open handle を閉じ、削除キューへ登録する場合だけ backing File Object の排他ロックを取得し、取得後に openCount と Deleted 状態を再確認する。
- [WriteObjectLockCondition] 空データの Write は Object / Stripe のロックを取得しない。非空 Write は backing File Object の排他ロックと必要な Stripe Cache ロックを取得する。
- [RenameAncestorLockCondition] Rename は source が Directory の場合に限り、Directory descendant 検証で実際にたどる destination ParentID の祖先を共有ロックする。File / HardLink / Symlink の Rename では strict ancestor をロックしない。
- [CleanupCandidateSnapshotLockScope] 初期 Bootstrap は Object / runtimeFile の共有ロック下で一度だけ候補を構築する。通常の候補更新は、変更した Object の所有ロック下でその Object の物理 Version inventory と既存候補 reverse index だけを照合し、Stripe Cache Map の参照は stripeCacheMu で保護する。全 Object / 全候補の再評価は通常更新で行わない。候補の変更成立後は FileKey identity event を Publish し、Metrics Reducer が診断用集計を差分更新する。実際の物理 Cleanup は別途排他ロックを取得する。候補キュー Mutex を保持したまま Object ロックを待たない。
- [HardLinkCount] 各 backing File の reachable な直接名と HardLink 名の合計は runtimeFile に保持し、backing File の排他 Object ロックおよび runtimeFile.mu の下で Link / Unlink / Rename の遷移時に増減させる。初期化時に Namespace から再構築し、GetAttr はこの値を参照する。通常 API で Namespace 全体を走査して HardLink 数を再計算しない。
- [OrchestrationMapSynchronization] ObjectMap / HeaderMap / DeletionQueueMap / ProtectedObjectsMap / CleanupCandidateQueue は、それぞれ独立した Map 専用 Mutex で保護する。DirectoryChildrenMap は親 runtimeObject の Object ロック、StripeCacheMap は backing runtimeFile と Stripe Cache の同期で保護する。Map Mutex は Map の Snapshot / Get / Put / Delete の短時間だけ保持し、Object ロック取得待ち・物理 I/O・下位レイヤー呼び出し中に保持しない。Object ロック取得前の Map Snapshot は Map 構造のコピーとして取得し、Object ロック取得後に参照・更新する対象の同一性を再検証する。
- [OrchestrationAuxiliaryStateSynchronization] InitializationWarnings は専用 RWMutex で保護し、読み取りはロック下での件数取得または detached copy の取得、更新はロック下で行う。内部 slice をロック外で直接走査・変更しない。

- Header の定義・生成・解析・シリアライズ・更新、論理 Object と Namespace、ファイル offset と StripeID / stripe 内 offset の変換、配置方針を担当する。
- 通常のファイルシステム操作における論理状態の所有者である。Namespace、Header、Object の論理削除状態、open handle、および全 Cleanup 対象を再構築する一時的な候補キューを管理する。Management はドライブ単位の許可情報を渡す。Orchestration は物理 Version Cleanup と論理削除 Object Cleanup の双方を一つの worker で処理し、対象 Object ごとに判断と実行を調整する。
- Management の Lifecycle admission を通じて呼び出される。論理 Object / Namespace の競合制御は Orchestration が Object ロックグループとして所有・実行する。Namespace の内部 map や Runtime 状態を外部へ直接公開しない。
- 初期化では Header の読み込み・解析・検証、Namespace 構築、HardLink 解決、整合性検査を行う。Deleted Header を持つ ObjectID は Namespace 整合性検証に優先して一時的な削除待ちキューへ登録し、Name 等の Namespace 不整合を理由に保護しない。未削除 Object の不整合保護対象は削除待ちキューから除外する。削除待ちキューは Orchestration 内部に保持し、削除実行時に対象 Object の Header / Namespace 状態を確認して一つずつ処理する。
- 論理削除操作では Header の Deleted 状態、Namespace の変更、および削除待ちキューへの登録を担当する。論理削除 Object の物理削除では、Orchestration が削除待ち Object から Distribution の read-only plan API で次の Stripe Version とその IOIndexes を取得し、該当 Drive の許可と open handle の有無を確認する。open handle は runtimeFile.mu で短時間確認し、Object ロック・Stripe Cache ロックは取得しない。Distribution に指定 Version の削除を依頼し、1 Version 完了ごとに Background safe unit を返す。未完了 Version があれば Object は削除待ちキューに残し、全 Version 完了後だけ Orchestration の Runtime / Header / queue を回収する。Distribution は対象 Version の Version ロックを物理 I/O と該当 index 更新の間だけ保持する。
- Distribution の API は論理ストライプ単位で利用する。チャンク番号、StripeVersion、物理配置の内部表現を持ち込まない。
- [ObjectHeaderCache] すべての Object は自身の最新 Header を Stripe 0 Cache に保持する。File は共有 RuntimeFile の Stripe 0 Cache、Directory / Symlink / HardLink は各 Namespace Object 自身の Stripe 0 Cache を使う。HardLink の Header Cache と参照先 File のデータ Cache は別物として保持する。Header を変更する操作は、永続 Storage を直接読み書きせず、まず Stripe 0 Cache の Header を更新し Runtime Header と一致させる。その後に永続化する。遅延永続化として公開された変更は Dirty で保持し、commit 成功後に Clean とする。即時永続化する操作は Cache 上で先に変更を組み立て、成功時に Runtime へ公開する。操作が失敗した場合は未公開の staged Cache を破棄し、従来の Runtime / Cache を維持する。新規 Object は公開時点でコミット済み Stripe 0 Cache を持つ。
- 通常の書き込みは変更対象ストライプだけを読み取り・変更・書き戻す。通常書き込みのためにファイル全体を RAM に読み込んで再構築しない。
- ファイルサイズが変わる操作では、変更後サイズから配置計画全体を再導出し、旧・新の論理範囲と物理 geometry を比較して必要な Stripe だけを再構築する。サイズを変えない上書きでは配置計画を再計算しない。
- [HeaderLayout] Header の `chunkSize` は最初のデータ Stripe（StripeID 1）の ChunkSize とし、`blockSize` の整数倍かつ `maxChunkSize` 以下とする。StripeID 2 が存在する場合は StripeID 1 も `maxChunkSize` とし、StripeID 2 以降はすべて `maxChunkSize` に固定する。Stripe 0 の ChunkSize は Header の `chunkSize` とは独立したフォーマット定数 `stripe0ChunkSize` に従う。
- [Layout] Header の Layout は mode、chunkSize、dataChunks、parityChunks で構成する。Mirror では dataChunks が複製数、Stripe では dataChunks と parityChunks がデータ・パリティの Chunk 数を表す。
- [ActiveStripe] 選択された recoverable Stripe は物理 Layout と chunkSize を持つ。Stripe 0 の chunkSize は `stripe0ChunkSize`、StripeID 1 は Header の `chunkSize`、StripeID 2 以降は `maxChunkSize` と一致する。StripeID 2 が存在する場合、Header の `chunkSize` も `maxChunkSize` と一致する。
- [RecoveredObjectLayout] 復元された Object の Stripe 0 はフォーマット定数の `stripe0ChunkSize` を使用し、StripeID 1 は Header の `chunkSize`、StripeID 2 以降は `maxChunkSize` を使用する。StripeID 2 が存在する場合は StripeID 1 も `maxChunkSize` とする。全 Stripe の冗長化 Layout は一致し、Stripe ID は 0 から連続しなければならない。実際の Stripe 数と容量境界に対して論理データサイズが収まらなければならない。
- [PhysicalChunkEncoding] 物理 Chunk ファイルの内容は Chunk payload そのものとし、長さプレフィックスなどの Chunk 単位の framing を付加しない。物理ファイルサイズは payload サイズと一致する。論理 Stripe 長は Stripe 0 の永続 Header を復元した Orchestration のキャッシュ値と Stripe geometry から導出し、Distribution の物理 Chunk や Metrics に重複保存しない。
- [LogicalObjectIntegrity] 復元された論理 Layout の各 Stripe は、Distribution Object に存在し、対応する選択済み Version に結び付かなければならない。物理 Stripe 集合は論理 Stripe 集合を包含してよく、論理 Layout に存在しない物理 Stripe の残存を許容する。範囲外の物理 Stripe は Version 選択および読み取りの対象にしない。選択済み Version の物理 Layout と ChunkSize は、復元された論理 Layout の同じ Stripe の値と一致しなければならない。Stripe 0 は単独 Stripe の場合は論理データサイズ、複数 Stripe の場合は Stripe 0 のデータ容量を満たす。中間データ Stripe は通常 Stripe 容量を満たし、最終 Stripe は論理データサイズから最終 Stripe 直前までの容量を差し引いた長さを持たなければならない。
- Namespace 初期化では Header を読み込み・検証し、ParentID / Name からツリーを構築し、HardLink を解決してから全体を検査する。Header 自体を安全に解析できない場合（形式・ObjectID・必須参照情報等の破損）や root を一意に復元できない場合は初期化エラーとする。解析可能な Header の Namespace 不整合は該当 Object を Namespace から除外して warning を記録し、関連データを誤って Cleanup しないよう保護する。Deleted Header はこの Namespace 整合性検査より優先して削除待ちキューへ登録する。
- [PlacementConfiguration] 新規配置計画の入力には diskCount、blockSize、stripe0ChunkSize、headerSize、minMirrorCopies、dataChunks、parityChunks、maxChunkSize を指定する。blockSize / stripe0ChunkSize / headerSize / maxChunkSize はフォーマット定数とし、FlexRAID の maxChunkSize は2MiBとする。ディスク数 / 冗長化数は配置ポリシーの入力とする。
- [PlacementGeometrySelection] 配置計画は許可されたデータ分散数 N、Stripe 0 ChunkSize、データ Stripe の最大 ChunkSize、論理サイズから、最小の N を選択して Stripe 0 容量・Stripe 1 ChunkSize・Stripe 数を導出する。N=2 は2分散 Mirror、N>=3 は1パリティのデータ分散とする。Stripe 1 の ChunkSize は `ceil((論理サイズ - Stripe 0 データ容量) / (blockSize × N)) × blockSize` とし、最大 ChunkSize を上限とする。Stripe 2 以降が必要な場合は Stripe 1 も最大 ChunkSize に固定する。
- [StripeCapacity] Mirror の Stripe 0 容量は stripe0ChunkSize - headerSize、通常 Stripe 容量は chunkSize とする。Parity の Stripe 0 容量は stripe0ChunkSize × dataChunks - headerSize、通常 Stripe 容量は chunkSize × dataChunks とする。物理 DriveCount は dataChunks + parityChunks とする。stripeCount は Stripe 0 を含み、minimumDataSize は最後の Stripe の直前までの容量、maximumDataSize は最後の Stripe までの容量とする。
- [NewPlacementCandidate] 新規配置候補は PlacementConfiguration に適合し、論理データサイズが stripeCount に対応する容量区間に収まらなければならない。stripeCount は Stripe 0 を含み、1 Stripe の場合は `0 <= dataSize <= maximumDataSize`、複数 Stripe の場合は `minimumDataSize < dataSize <= maximumDataSize` とする。StripeID 1 だけで収まる場合はその ChunkSize を可変とし、StripeID 2 が必要な場合は StripeID 1 と以降の全データ Stripe を `maxChunkSize` に固定する。
- [ObjectPlacementPolicy] Object の配置方針は Orchestration が所有し、Layout・冗長化数・ChunkSize 上限など Object 全体で維持する制約を定める。Drive の選択順位や負荷分散方式は実装可能な候補の中から選ぶ方針であり、容量充足判定の代替にはしない。
- [ObjectPlacementPlan] Object の配置計画は必須の Stripe 0 を含む連続した Stripe 集合を持つ。StripeID 1 は `maxChunkSize` 以下の可変サイズとし、StripeID 2 が必要な場合は StripeID 1 を含むデータ Stripe 全体を `maxChunkSize` に固定する。各 Stripe の物理 Layout は Object 全体で一致する。実際の Drive 集合は VersionPlacementPlan が Stripe ごとに決定する。
- [GeometryBackedObjectPlacementPlan] PlacementGeometrySelection が導出した N・冗長化 mode・Stripe 数・Stripe 0 / Stripe 1 の ChunkSize は ObjectPlacementPlan と一致しなければならない。ObjectPlacementPlan は計算結果から独立して別の配置を選び直すモデルではなく、Geometry の結果を論理 Stripe 集合へ展開する。
- [GeometryBackedVersionPlacementPlan] VersionPlacementPlan の Stripe 集合は GeometryBackedObjectPlacementPlan の論理 Stripe 集合と一致し、各 Stripe の物理 Layout / ChunkSize と必要容量・Drive 割当を対応させる。各 Drive の必要容量は当該 Stripe の ChunkSize と一致し、全 Drive が Available かつ必要容量を満たさなければならない。Drive の選択は Stripe ごと・Version ごとに行えるが、論理 geometry と異なる ChunkSize / Layout を割り当ててはならない。
- [PlacementResizeStripeChange] サイズ変更前後で同じ Stripe が存在する場合、論理開始位置・データ長・ChunkSize・物理 Layout がすべて同じときだけ Retain とする。いずれかが変われば Rewrite、新規 Stripe は Create、論理範囲から外れた Stripe は Remove とする。
- [PlacementResizeTransition] サイズ変更のたびに旧・新の Geometry と ObjectPlacementPlan を比較し、旧・新 Stripe ID の和集合すべてについて PlacementResizeStripeChange を定義する。新 Version の commit 前に Remove 対象の既存物理データを解放してはならない。物理 Drive の割当・容量予約・書き込みは、新しい ObjectPlacementPlan を基に VersionPlacementPlan へ展開して行う。

### Distribution

- 論理ストライプ単位で読み書きする。論理ファイル offset、ファイルサイズ、Namespace、Header の形式を扱わない。
- `WriteStripeSet` は一つの Object に対する更新対象 Stripe の集合を受け取り、各 Stripe の Layout / ChunkSize / I/O 配置方針に従ってチャンクへ分割し、必要な冗長データを生成して永続化する。ファイル内 offset の分割や既存ストライプとのマージは行わない。要求には Stripe 0 を必ず含め、単独 Stripe の永続化 API は公開しない。
- ストライプのバージョン・チャンク・物理配置情報を管理し、起動時に I/O の全件列挙結果からメモリ上へ再構築する。永続インデックスを別途持たない。
- [WriteStartEligibility] Orchestration は Sync または永続化を伴う同期書き込みの開始時に Object ロックグループを取得し、そのロックを保持したまま Distribution の PrepareWriteStart を呼び出して Stripe 0 の最後に Commit された recoverable Version を watermark として確定する。Object の全 Stripe の通常物理スキャン対象に存在する Version のうち watermark より大きいものは、Chunk の構造的有効性・recoverability にかかわらずすべて破損 Version とみなし、通常スキャン対象から物理削除する。対象 Version が残っている間は新しい永続化を開始しない。除外処理は Cleanup の候補キュー・分類・許可設定に依存しない。CUE の WriteStartEligibility はこの開始条件を表す。
- [WriteCommitOrder] Sync または永続化を伴う同期書き込みでは、Orchestration は PrepareWriteStart 後に watermark + 1 の Version を一度だけ採番し、WriteStripeSet へ渡す。WriteStripeSet は更新対象の全データ Stripe を同一 Version で先に永続化し、すべての書き込みが成功して recoverable であることを確認してから Stripe 0 を最後に永続化する。Stripe 0 の当該 Version が recoverable になった時点を commit とする。Stripe 0 の書き込み開始前に対象データ Stripe の成功を確認できない場合、commit してはならない。Object ロックは watermark 確定前に取得し、commit 成立または失敗確定まで保持する。ロック解放後の次の永続化は、Stripe 0 から改めて watermark を確定する。commit 後の選択状態更新は `#WriteCommitSelectionTransition` に従う。CUE の WriteCommitOrder は commit の順序・成立条件を表す。
- [WriteCommitSelectionTransition] Stripe 0 の commit 成功後、watermark と Stripe 0 の選択 Version を新 Version に更新し、今回書き込んだデータ Stripe の選択 Version だけを同じ新 Version にメモリ上で更新する。未更新 Stripe の選択 Version は維持する。Write 開始前に Object 全体の watermark 超過 Version を除外済みであるため、watermark の進行によって未更新 Stripe に新たな選択候補が生じることはない。通常 commit では Object 全体の Version 候補を再走査・再選択せず、物理ディスク走査も行わない。全 Stripe の候補列挙・選択再構築は初期化・復旧時に限る。CUE の WriteCommitSelectionTransition はこのメモリ状態遷移を表す。
- [RuntimeReadFailure] 通常 Read 中に選択済み Version が復元不能と判明しても、Distribution は別 Version への自動再選択・再試行を行わない。データ Stripe は選択済み Stripe の失敗として扱い、Stripe 0 が復元不能なら commit watermark を失った Object 全体を Failed として以後の通常操作を拒否する。別 Version の選択・復旧は明示的な Recovery の責務とする。CUE の RuntimeReadFailure を正とする。
- [StripePlacementCapacity] Stripe の物理配置は、選択した各 Drive が Available であり、その Drive の配置可能容量が当該 Stripe の物理割当要求量以上である場合にのみ成立する。Unavailable・0容量・要求量未満の Drive は、その配置計画の候補にできない。
- [VersionPlacementPlan] Version ごとに独立した物理配置計画を持てる。各 Stripe の物理配置は ObjectPlacementPlan の Layout / ChunkSize と整合し、Version 全体の Drive 別必要容量は各 Stripe の要求量の合計とする。Version 全体の Drive 別必要容量を予約し、Reserved / Writing の間は予約を保持する。Commit 後も各 Drive で書き込み完了時刻より新しい AvailableBytes 観測が得られるまでは予約を保持し、その観測で確定した実使用量へ移す。容量の純減を条件にしてはならない（同時 Cleanup 等で新規割当と解放が相殺されても、新しい観測が正味の物理状態を反映しているため）。Aborted でも部分書き込みが残り、その容量が物理空き容量へ反映されていない間は予約を保持する。新 Version の commit 前に旧 Version のデータを解放してはならず、旧 Version の配置は既存 Version の有効期間中変更しない。旧 Version の解放は新 Version の commit 後に限り、既存 Version の再配置は別のライフサイクルとする。
- [CommittedVersionPlacementImmutable] commit 済み Version の Object Layout と Stripe ごとの物理 Drive 配置は不変とする。同じ Version 番号の配置を更新してはならない。新しい Version 番号では新しい物理配置を選択できる。
- [PlacementWriteOutcome] 配置計画時の容量不足は書き込み開始前に拒否する。容量条件を満たした計画でも、その後の容量変化や物理 I/O 障害で書き込みが失敗することはあり、これは配置計画時の容量不足とは別の実行結果として扱う。中断時に物理データが残った場合、その実容量は削除・保全などで解消されるまで容量管理に反映する。
- 書き込み途中で失敗した場合、その Version の書き込み済みチャンクは物理的に残り得るが、実行中の Distribution では recoverable ではない候補として扱い、現在選択中の有効 Version を切り替えない。失敗した部分書き込みを成功として返したり、既存 Version を削除したりしない。
- [StripeDataStructure] Distribution は ObjectID → StripeID → Version の階層で Stripe の物理状態を保持する。各 Stripe は Version 候補の集合を持ち、各 Version は物理 Layout、ChunkSize、Chunk 集合から構成する。Version 番号は Stripe 内で識別し、Version 値に ObjectID / StripeID / Version を重複保持しない。
- [ChunkStructure] 各 Chunk は LayoutID の Role / Index で識別し、ChunkSize に対する payload の大きさを持つ。Chunk のバイト列への符号化方式はこのデータモデルでは規定しない。
- [VersionValidity] Version 候補は1つ以上の Chunk を持ち、Chunk の識別子（Role / Index）が重複せず、すべての Chunk が Version の物理 Layout に整合する場合に構造的に有効とする。Mirror の data Index は 1〜DriveCount、Parity の data Index は 1〜dataChunks、Parity Chunk の Index は 1 とし、Parity Chunk は最大1つとする。ChunkSize の具体的な下限・上限・ブロック整列はフォーマット／配置モデル側で検証し、Version 構造は正の ChunkSize として扱う。論理データ長は Mirror では ChunkSize 以下、XOR 1-parity では ChunkSize × dataChunks 以下とする。Mirror の payload は論理データ長以上・ChunkSize 以下かつ全複製で同じサイズ、XOR 1-parity のデータ / パリティ payload は ChunkSize と一致しなければならない。payload 内容同士の比較やサイレント破損検出は有効性に含めない。
- [VersionDataMatch] Stripe の Version map に格納された Version データは、Version 選択モデルが同じ Version 番号に対して保持する候補データと、物理 Layout、ChunkSize、論理データ長および Role / Index をキーとする Chunk 集合が一致しなければならない。Chunk 集合のリスト順序は同一性に影響しない。
- [StripeRecoverability] 構造的に有効な Mirror Version は、データ Chunk が1つ以上あれば復元可能とする。XOR 1-parity Version は全データ Chunk があればパリティ Chunk がなくても復元可能とし、データ Chunk がちょうど1つ欠落している場合はパリティ Chunk があれば復元可能とする。データ Chunk が2つ以上欠落している場合は復元不能とする。
- [LatestVersionSelection] Stripe 0 の最新 recoverable Version を Object の commit watermark とする。Stripe 0 自身は watermark を選択する。各データ Stripe は watermark 以下の recoverable Version のうち最大の Version を選択する。watermark を超える Version は復元可能であっても未コミットとして選択しない。
- [VersionConsistency] 一つの Object の全 Stripe は同じ watermark を共有する。データ Stripe 間で選択 Version 番号が一致する必要はなく、それぞれが watermark 以下の最大 recoverable Version を選択していれば整合している。watermark 以下に recoverable Version が存在しないデータ Stripe、または Stripe 0 に recoverable Version が存在しない Object は、この選択モデルを満たさない。
- [DistributionObjectIntegrity] 一つの Distribution Object は Stripe 0 を持ち、Stripe 0 の選択 Version は watermark と一致しなければならない。選択対象の各データ Stripe は物理的に存在し、その選択 Version は当該 Stripe が所有する Version 集合に実在し、recoverable であり、watermark 以下でなければならない。物理 Stripe のうち論理 Layout に含まれないものは、選択対象に含めない。論理 Stripe 集合との対応は LogicalObjectIntegrity で検証する。
- [DistributionState] Distribution の物理状態は ObjectID をキーとする Object 集合であり、各 Object の Stripe 集合と各 Stripe の Version 集合を値として所有する。ObjectID / StripeID / Version はそれぞれの階層の map key で識別し、下位値へ重複保持しない。
- [PhysicalLayout] 物理 Layout はチャンクファイル名に含まれる LayoutID から復元する。LayoutID は Mirror / XOR 1-parity の方式と DriveCount を識別する。Mirror の DriveCount は複製数で2以上、Parity の DriveCount はデータ Chunk 数とパリティ Chunk 数の合計で3以上とする。
- データ Stripe の起動時復旧では、watermark を超える Version は復元可能性にかかわらず無効とする。watermark 以下では最大の recoverable Version を選択し、より新しい候補が復元不能なら、その次に新しい recoverable Version へフォールバックする。Stripe 0 自身は最新の recoverable Version が watermark となる。Stripe 0 に recoverable Version が一つもなければ、その File の watermark を確定できず、データ Stripe を通常利用可能として公開しない。
- Cleanup の Version 分類は Orchestration が Object ごとに Object 排他ロックを取得し、キャッシュ済み Stripe 0 Watermark と最新 Header を読み取った時点の物理 Version inventory に対して行う。Stripe ごとに watermark 以下の最大 recoverable Version を選択し、最新 Header の論理 Stripe 範囲と組み合わせて分類する。Watermark または論理 Stripe の選択 Version を確定できない場合は、その Stripe の分類・Cleanup を保留する。
- [StripeCleanupClassification] 最新 Header の Stripe 数以内では、選択済み recoverable Version を ActiveVersion、その Version より小さい Version を OldVersion、その Version より大きい Version を AbnormalVersion とする。最新 Header の Stripe 数を超える物理 Stripe では、Watermark 未満の Version を OldVersion、Watermark 以上の Version を AbnormalVersion とする。Stripe 0 は Watermark 自身を ActiveVersion とする。
- Cleanup 候補は初期 Bootstrap と Cleanup permission generation の変更時に全 Object から構築し、通常時は File / Directory の Header・Version eligibility が変化した Object 単位で差分 reconcile する。Distribution の Write commit に Cleanup 候補分類や queue 登録を組み込まない。Write 開始時の Watermark 超過 Version の除外は独立した責務であり、Write は Cleanup queue を参照せずに対象を再確認・除外する。通常 Object の物理 Version Cleanup cycle は候補 identity snapshot を処理し、物理操作直前に Object ロック下で committed Watermark / Header / physical inventory / Drive 許可を再確認する。論理削除 Object の最終回収は別の一-Version safe unit とし、Object ロックを取得しない。
- 候補キューへの登録は冪等とし、同一候補の重複登録で処理が重複しないようにする。通常 Object の物理 Version Cleanup 候補を取得した後は Object ロック下で Watermark・Header・物理 inventory・Drive 許可を再確認し、実行時点の eligibility を満たす場合だけ Distribution に処理を依頼する。論理削除 Object の最終回収はこの候補分類経路を通らない。
- [CleanupCandidateIdentity] Cleanup 候補の識別単位は `(FileKey, DriveIndex, Method)` とする。FileKey は ObjectID / StripeID / StripeVersion / LayoutID を含む物理 File identity。Producer queue はこの identity と ObjectID reverse index、per-FileKey revision を保持し、Reducer は同じ identity set / Object reverse index / (DriveIndex, Method) group index から count・bytes・reclaimable bytes を差分導出する。Cleanup worker も Object reverse index から対象 Object IDs を選び、その Object の候補だけを snapshot する。候補選択は O(N_candidateObjects log N_candidateObjects + C_selectedObject log C_selectedObject) で、全 FileKey の O(C log C) sort を各 safe unit で繰り返さない。キュー項目は物理ファイル一覧を固定的に保持せず、実行時に Object ロック下で committed Stripe 0 Watermark と最新 Header を再確認して対象 Version を確定する。
- [CleanupMethod] Orchestration が DeleteOldVersion と判断した Version は許可された Drive 上で物理削除し、PreserveAbnormal と判断した Version は通常の削除対象にせず、同じ Drive 内の保全領域へ元の物理ファイル名を維持して Rename する。保全領域は通常の Distribution スキャン対象から除外する。
- Distribution は Orchestration が指定した IOIndex + ObjectID + StripeID + Version + Method を処理する API を提供する。DeleteOldVersion は Delete、PreserveAbnormal は Preserve（同一物理ファイルシステム内の Rename）で処理し、対象チャンクのヘッダーや内容を Cleanup のために再解析しない。Distribution は対象候補の分類・選定を行わず、指定された物理 FileKey と Version ロックに基づいて実行する。
- 保全領域名は `pkg/shared/config.PreservationDirectory` を唯一の正とし、初期値は `.flexraid-preserved` とする。各 Drive の物理 mountpoint 直下に固定し、元の物理ファイル名を維持する。16進数だけの名前にはしない。通常の `ListChunks` / `ScanHeaders` は保全領域を再帰探索しない。
- 旧 Version / 異常 Version など、既に無効と確定した Stripe 内の Version 単位 Cleanup では Stripe 0 を最後にする順序制約を設けない。Stripe 0 を最後にする制約は、Header を含む論理削除 Object 全体の物理削除に限る。
- Distribution は物理 Version / FileKey の一覧と実行に必要な物理情報を提供する。Cleanup の分類・候補生成は Orchestration が Object ロック下で行う。Distribution の共有 map は参照・更新時だけ map RWMutex を短時間取得し、物理 I/O 中は保持しない。Distribution に Cleanup worker や Cleanup 候補 queue を設けない。
- [StripeRecoveryState] 読み込み時は選択済み Version の Chunk を再読込し、欠落・物理読み取りエラー・不正な Chunk を unavailable として扱う。Mirror は少なくとも一つの data Chunk があれば読み出せる。XOR 1-parity は全 data Chunk があれば parity Chunk がなくても読み出せ、data Chunk が一つ欠落している場合は parity Chunk で再構築できる。data Chunk が二つ以上欠落していれば復元不能とする。復元可能な欠落 Chunk は、呼び出し元から修復配置が与えられた場合に限り同じ Version 内で修復し、新しい Version の commit は行わない。
- 復旧はチャンクの欠落または物理読み取りエラーにより取得できない場合を対象とする。読み取れたデータ同士の内容比較や、全データチャンクが読めた場合のパリティ不一致だけを理由にデータを訂正しない。チェックサム等によるサイレント破損・改ざん検出は保証しない。
- Distribution は ObjectID + StripeID ごとの最新有効 Version、Version ごとの Chunk / FileKey、配置・復旧状態を所有する。Foreground の Read / Write / Recovery は同一 ObjectID + StripeID の Distribution Stripe ロックで保護する。Read 同士は並行可能とし、Write / Recovery など状態を変更する操作は排他的に実行する。
- Distribution の共有 map（objects / versions / stripe lock registry）へのアクセスは map RWMutex で保護する。map の参照だけなら RLock、追加・更新・削除なら Lock を使う。map ロックは map の参照・更新中だけ保持し、物理 I/O、Stripe ロックの取得待ち、Chunk の復元・分割などの処理中は保持しない。Stripe ロックの参照を map から取得したら map ロックを解放してから Stripe ロックを待つ。Stripe lock registry の entry は、参照中のロックが別インスタンスへ置き換わらない寿命管理を行う。
- [DistributionReadOnlyMapSnapshot] `ListObjects` / `ListStripeInfos` / `ObjectDriveIndexes` は Distribution map の読み取り専用 Snapshot を返す。map の参照中は共有ロックを使い、他の Snapshot 読み取りを排他しない。メトリクス取得は Distribution map を走査せず、Metrics Reducer が保持する集計 Snapshot を読む。
- Distribution の map は物理状態の索引であり、論理ファイルの Stripe payload cache ではない。通常の索引には FileKey / Version / Chunk / 配置 / 長さ等のメタデータを保持し、全 Chunk payload を常時保持しない。物理読み込み時の payload は Stripe 単位のローカルバッファで復元し、呼び出し元へ返した後に Distribution が不要な payload を保持し続けない。
- Distribution の Stripe ロックは、選択中 Version の確定、Stripe の状態変更・commit、および複数 Version にまたがる判断など、同一 Stripe の状態整合性を保護する。個別 Version の物理 Chunk へのアクセスは Version ロックでも保護する。異なる ObjectID + StripeID の処理は、共有 map ロックやデバイス側の制約がない限り並行可能とする。
- [ConcurrentMutationSafety] 同時実行可能な処理ペアが同じ物理状態範囲を変更する場合、両処理が取得するロックは同時保持できない関係でなければならない。変更対象の重複は Object → Stripe → Version の包含関係で判定し、異なるロック識別子は同じデータを保護しているとはみなさない。
- Write が既存の watermark 超過 Version を除外するときは対象 Version の排他ロックを取得してから通常スキャン対象への残存を再確認し、削除または退避する。Foreground Write は Object ロックを保持した状態で Stripe 0 を含む更新対象 Stripe のロックを取得し、さらに書き換える全 Version の排他ロックを同時に取得してから物理更新を開始する。Stripe ロックは (ObjectID, StripeID)、Version ロックは (ObjectID, StripeID, Version) の昇順で取得し、共通の LockAcquisitionOrder / LockReleaseOrder に従う。これらのロックは Stripe 0 の commit 成立または失敗確定まで保持する。Cleanup は同じ Object ロックを保持して Watermark と論理 Stripe 範囲を安定させたうえで対象 Version を判断し、Distribution の Version 排他ロックで物理処理を直列化する。
- Foreground の Read / Write / Recovery は Stripe 0 watermark を基準にする。ReadStripe は Distribution が選択済みの Version を返し、Distribution 自身がその Version を watermark 以下に制限する。WriteStripeSet は全更新 Stripe を同一 Version で保存し、Stripe 0 の commit 完了前に選択済み Version 索引を変更しない。Read 中に選択済み Version が復元不能と判明しても、通常 Read 経路で別 Version への再選択を行わない。Stripe 0 が読み出せない場合は Stripe 0 と Object を Fail として扱い、その Object の処理を終了する。データ Stripe の障害からの復旧・再選択は、別途定義された Recovery 処理の責務とする。途中失敗時は従来の watermark と有効 Version 選択を維持する。通常 commit 後の選択状態更新は WriteCommitSelectionTransition に従う。

- Cleanup は Orchestration が所有する worker 系統で実行し、旧 Version 等の物理 Version Cleanup と論理削除 Object の物理 Cleanup を一元的に扱う。候補の所有・Watermark に基づく分類・実行可否・Drive 許可判断は Orchestration が担う。Distribution は Orchestration が明示した ObjectID / StripeID / Version / Method の物理処理だけを行い、独立した候補選定や worker を持たない。Management は Drive 単位の許可情報を Orchestration に渡すだけで、ObjectID / StripeID / Chunk の選択や個別削除の dispatch を行わない。
- [DeletedObjectCleanupEligibility] 論理削除 Object は Header を正常に読み取れて Deleted が設定され、open handle が残っておらず、対象 Stripe Version の物理データが存在するすべての Drive で DeleteLogicalObjectsAllowed の場合に、その一 Version を削除可能とする。物理 Version が残っていない場合は Drive 許可なしで管理情報を最終回収できる。Deleted Header は Namespace 整合性検証より優先し、Name 等の Namespace 不整合を理由に保護しない。未削除で Namespace 整合性保護された Object は削除対象にしない。
- 論理削除 Object の Cleanup では、Orchestration は runtimeFile.mu の短時間の保護下で open handle がないことを確認し、Mutex を解放してから Distribution に一つの (StripeID, StripeVersion) の削除を依頼する。Object ロックや Stripe Cache ロックは物理 I/O 中に保持しない。Distribution は選択した Version の全物理ファイルを削除し、その Version の排他ロックを解放してから MoreWork を返す。未削除 Version がある間は Object を Deletion Queue に残し、Stripe 0 を含む全 Version の削除後にのみ Distribution metadata、Header、Object、Deletion Queue を最終回収する。中断・失敗時は既に削除された FileKey を Distribution inventory から除き、残存 Version を次回再選択する。
- **物理 Version Cleanup** は Orchestration が実行主体となる。Management は Background dispatcher から Orchestration Cleanup の安全単位を選択・実行し、各 Drive に対する Cleanup 許可情報を更新する。Orchestration は対象 Object の排他ロックを取得し、キャッシュ済み Stripe 0 Watermark と最新 Header から Stripe の有効性・論理範囲を分類し、Drive 許可に基づいて Version / Method を選択する。Delete は `DeleteDeprecatedVersionsAllowed`、保全領域への Rename は `PreserveAbnormalDataAllowed` を使用する。Distribution は指定された物理処理だけを実行し、Watermark に基づく分類や許可判断を行わない。
- [VersionCleanupEligibility] Version Cleanup は Orchestration が Object 排他ロックを保持し、キャッシュ済み Stripe 0 Watermark と最新 Header が安定している間に、対象 Version 自身が復元不能、同一 Stripe に対象 Version より新しい recoverable Version が存在する、または OldVersion が最新 Header の Stripe 数を超えた物理 Stripe に属する場合に限り実行対象とする。DeleteOldVersion には対象 Drive の DeleteDeprecatedVersionsAllowed、PreserveAbnormal には PreserveAbnormalDataAllowed を要求する。Distribution の Version 排他ロックは物理処理の競合を防ぐものであり、この論理 eligibility 判断を代替しない。
- Cleanup の候補選定・分類・実行順序・Object 単位の並列度は Orchestration が所有する。Management は候補一覧や Version / Chunk の内部状態を複製しない。通常 Object の候補分類・物理 Version Cleanup は Object 排他ロックで判断を保護する。論理削除 Object の物理 Cleanup は一つの Stripe Version ごとに実行し、Orchestration Object ロックを保持しない。異なる Object の Cleanup は並行可能とする。Distribution は指定された Version の物理 I/O 中に共有 map ロックを保持せず、処理完了後の管理情報更新だけ短時間 map ロックで行う。Write 開始前の watermark 超過 Version 除外と Cleanup が同じ Version を物理操作する場合は、同一の Version 排他ロックで直列化する。
- Cleanup 候補キューは Orchestration が所有し、候補の追加・削除・取得・更新を Orchestration 内部の同期で保護する。候補キューのロックを保持したまま Object ロック取得待ちや物理 I/O を行わない。候補を取得した後に Object ロックを取得し、Watermark と最新 Header から実行時点の対象を再確定する。
- 候補キュー Mutex は候補の登録・取得・更新だけを保護し、Object / Stripe / Version のデータ状態を保護しない。候補キューの内容だけで通常 Object の物理 Version 削除対象を確定せず、取得後に Object ロック下で Watermark と最新 Header を再確認する。論理削除 Object の最終回収は Version ごとの専用計画 API を使う。
- 候補キュー Mutex は Object ロック取得前に解放し、Object / Stripe / Version ロックの取得待ちや物理 I/O と同時に保持しない。処理結果の再登録も物理処理とロック解放の後に行い、候補キューとデータロックの入れ子を作らない。
- Orchestration の Cleanup は旧 Version、異常・復元不能 Version、論理範囲外の物理 Stripe、および論理削除 Object の物理データを対象とする。通常 Object の物理 Version Cleanup では最新の復元可能 Version を削除対象にしない。論理削除 Object の最終回収ではこの制約を適用せず、最新 Stripe 0 を含む全 Version を回収する。最新 Version の欠損がある Stripe は保全・削除の分類規則に従って扱い、Watermark と Header による判断を省略しない。Stripe 0 を最後にする制約は、Header を含む論理削除 Object 全体の物理削除にのみ適用する。
- 配置ポリシーは決定せず、Orchestration から渡された配置方針を実際のチャンク配置に反映する。
- Distribution は Stripe / Chunk の読み書き、Version 選択、復旧、欠損・破損判定、Cleanup など、自身の公開操作と内部処理で発生した事象を型付きイベントとして Metrics Reducer に Publish する。物理ファイル単位の I/O 成否・エラー回数・物理ドライブ別 I/O 統計は I/O がイベントを Publish し、Distribution 側で重複集計しない。診断値の取得 API は Metrics 層に集約し、下位レイヤーに GetMetrics を配置しない。
- Cleanup 候補件数・物理ファイル長・処理方法別の見込みは、Orchestration が候補変更の成立境界で Publish するイベントを Metrics Reducer が保持・差分更新する。Metrics 層の `GetMetrics` は Cleanup の論理候補や削除可否を独自に算出しない。削除による物理解放見込みは DeleteOldVersion の物理ファイル長だけを加算し、PreserveAbnormal は解放見込みに含めない。ファイル長はファイルシステムの実割当ブロック数を保証しない。

### I/O

- `pkg/io/` は物理ファイル操作の唯一の公開窓口であり、物理ドライブ単位のファイル操作を所有する。WWN・物理ファイルシステムの mountpoint・FlexRAID の storage root を対応付ける。物理ドライブへのアクセスは、読み書き・列挙・同期・削除・保全退避を含め、必ず I/O の公開 API を通す。
- I/O は raw な物理ファイル操作を提供し、OS・物理デバイスに依存する識別・容量取得・電源制御は `pkg/platform/` に委譲する。OS 差異は Platform 内の非公開実装・OS 別ファイルで吸収し、上位層には共通 API と共通の結果型を提供する。
- 物理ファイル操作 API は `Read` / `Write` / `Delete` / `ScanHeaders` / `ListChunks` / `Preserve` / `Sync` などをドライブ単位で公開し、物理ファイルの内容を Header / Chunk / Stripe として解釈しない。Header 解析、配置方針、パリティ計算、復旧判断は Distribution / Orchestration の責務とする。
- Platform はファイルシステム容量、物理ドライブ識別・対応付け、デバイス能力・状態の取得、SpinUp / SpinDown などの OS 固有 API を提供する。I/O は物理ファイル操作を Platform のデバイス情報と対応付ける。
- デバイス能力・監視項目の対応可否は Initialization 時に一度プローブして確定する。SSD / 回転媒体の種別、スピンドルの有無、SMART 対応、SMART 全体ヘルス判定、温度取得可否、スピン状態・電源状態など、実際に判別できる情報だけを保持する。取得できない情報を推測で補完しない。SMART はデバイス自身の全体ヘルス判定と温度だけを対象とし、SMART 属性一覧・閾値・エラーログは収集しない。
- 監視値は取得特性に応じて扱う。低コストかつ非侵襲的に取得できる値も IO の observation refresh で取得し、変更後の値を Metrics へ通知する。Status / Inspect は保持済みの参照値を読む。ドライブが稼働中でなければ取得できない値は、通常の物理 I/O によりドライブが稼働した機会に取得する。I/O は物理 I/O 活動を把握し、前回取得から 1 分以上経過した対象値を稼働中に更新する監視ループを管理する。監視のために電源状態を先に問い合わせて稼働可否を判定したり、監視だけを目的にスリープ中のドライブへアクセスして起動させたりしない。
- 監視値には取得元・最終取得時刻・取得状態を付け、未対応・取得不能・未取得を区別する。スピン状態や電源状態を取得できない場合も推測しない。
- 物理ファイル操作の成功・失敗・所要時間、読み取りエラー発生回数、FileKey のエラーユニーク数、直近 1,000 処理は、I/O がドライブ別・操作別の型付きイベントとして Publish し、Metrics Reducer が集計する。I/O は診断値の取得 API を持たず、Metrics 層の `GetMetrics` が Reducer の保持値を返す。Metrics の取得は物理操作カウンターに含めない。
- I/O は物理操作・デバイス状態取得・デバイス制御の機構を提供する。Cleanup の候補選定・分類・許可判断は Orchestration の責務とし、I/O はそれらのポリシーを持たない。SpinDown など Cleanup 以外の電源運用ポリシーは Management が担当する。

### FUSE

- go-fuse v2.12.0 の callback 契約に従い、OS からの操作を Management API へ変換する。Namespace や論理属性の独自キャッシュを持たない。
- FUSE は物理ファイル・チャンク・パリティ・配置方針を直接扱わない。
- regular file の Read / Write は有効な Management 経由の FileHandle を必須とする。独立した Open ごとに handle を作り、dup は同じ open-file description / handle を共有する。
- Read / Write の offset は kernel から渡された値を正とし、handle 内の cursor を位置の正として扱わない。
- Dirty stripe cache は FileHandle ごとではなく Runtime file 実体ごとに共有し、HardLink 間でも同じ cache を参照する。キャッシュの所有者は論理ファイル状態を管理する Orchestration とし、Management / FUSE が独自の複製を持たない。
- Flush は複数回呼ばれ得るため反復可能とし、handle を解放しない。Write ごとに Flush / Fsync が必ず続くとは限らないため、Write は永続化要求の有無にかかわらず Cache を更新し、未永続化の変更を dirty Cache として保持する。
- Fsync は明示的な永続化要求であり、成功後は Orchestration のキャッシュがすべて失われても、特別な復旧操作を介さず通常の Read だけで Fsync 完了時点と同じ論理ファイル状態を復元できなければならない。その復元に必要なデータをすべて永続化し、復元に不要なデータまで永続化することは要件としない。
- [OperationFlowIntegrity] Read / Write / Flush / Fsync / Open / Release は FUSE → Management → Orchestration の対応 API を一度ずつ通る。Read は Cache miss の Stripe だけを Distribution から取得し、通常 Write は Cache 更新だけを行う。Flush / Fsync / O_SYNC / O_DSYNC Write は Dirty Stripe がある場合だけ一度 Commit し、IO.Write(Sync=true) で書き込んだ Chunk と親 Directory の同期までを完了する。これらの経路で Commit 後に SyncObject / IO.Sync による再同期を行わず、Clean Stripe を Commit 目的で同期しない。Commit・Sync・永続化は同じ処理を指し、成功した Dirty Cache は Clean となる。Clean Cache は既に永続化済みであり、Flush / Fsync で追加の物理同期を行わない。
- O_SYNC / O_DSYNC で開かれた handle の Write は、それぞれの同期書き込み契約に従い、Write の完了前に必要な永続化を行う。通常の非同期 Write にこの条件を拡張しない。
- Release は最終的な handle cleanup とし、失敗し得る永続化を Release だけに依存させない。
- FUSE の `default_permissions` に OS の権限判定を委ねる。FlexRAID 独自の permission 判定を重複実装しない。
- Advisory lock forwarding、Direct I/O、KEEP_CACHE、ExplicitDataCacheControl、parallel direct writes は、対応する整合性契約とテストが揃うまで有効化しない。

### レイヤー間の依存関係

レイヤーの呼び出し・依存方向は次の DAG とする。矢印は呼び出し元から呼び出し先への依存を表す。

```text
FUSE -> Management
Management -> Orchestration
Management -> Distribution
Management -> I/O
Orchestration -> Distribution
Distribution -> I/O
Management -> Platform
Distribution -> Platform
I/O -> Platform
 
```

- Management は Orchestration と Distribution の双方を統括するが、Orchestration と Distribution の親子関係は維持する。通常のファイルシステム操作は Management -> Orchestration -> Distribution -> I/O の経路を通る。
- I/O は物理ファイル操作の唯一の公開窓口であり、Distribution と Management は I/O に依存する。Platform は OS・物理デバイス機能の共通窓口であり、I/O・Distribution・Management から利用する。
- Distribution と Management は Platform から OS 固有のファイルシステム容量・デバイス情報を取得できる。Management は Platform を通じてドライブ状態の観測・制御を行う。Platform はそれらの判断ポリシーを持たない。
- OS 固有のデバイス・容量処理は Platform に集約し、物理ファイル操作は I/O の公開 API に統一する。各実装は `pkg/platform/` と `pkg/io/` にそれぞれ隔離する。
- Management から Distribution への直接呼び出しは、管理タスク・監視など、論理ファイル操作を必要としない責務に限る。通常のファイルデータ操作を Orchestration 経由から迂回させない。
- 下位層は上位層の型・状態・実装を参照しない。下位層から上位層への callback で依存グラフに逆向きの辺を作らない。操作結果は下位層の公開 API を通じて上位層が取得する。診断メトリクスは各レイヤーが Metrics Publisher にイベントを Publish し、上位層を経由せず Metrics Reducer が一元集計する。
- 依存関係は DAG とし、循環依存を作らない。

### 現行実装からの移行

- FUSE callback は Management の公開 API を呼び出すアダプターであり、Object ロックを取得しない。Management のファイルシステム API は Lifecycle admission とレイヤー参照を調停した後、対応する Orchestration の公開 API へ委譲する。Object ロックグループの取得・対象列挙・再検証は Orchestration が各 API の操作範囲に応じて行う。一つの Management API を呼ぶ FUSE callback はその API entry で Foreground admission を一度取得する。複数の Management API を呼ぶ FUSE callback は `Management.RunForeground` で callback 全体を一つの Foreground 要求として登録し、渡された Context を各 API へ伝播する。入れ子の Management API は同じ Foreground admission を再利用するが、Object ロックグループは API 間で共有せず、各 API は独立した Orchestration 操作として実行する。
- Orchestration の論理状態保護は Object ロックグループへ統一する。旧来の Orchestration グローバル mutex や FUSE 単位ロックを残したまま重ねて使用せず、Object ロックグループへ移行する際は保護対象・操作境界を確認してから置き換える。
- Distribution の Stripe ロックは Distribution 自身が所有する。Management / Orchestration が Distribution の内部ロックを直接操作しない。

## 6. 制約値とファイルシステム属性

- 共有制約値は `pkg/shared/config` を唯一の正とする。現在の主要な制約には、最大ファイルサイズ 16 TiB、最大名前長 255 bytes、BlockSize 4 KiB、Header 予約領域 1 KiB がある。
- 単位を混同しない。I/O 容量は bytes、StatFs のブロック数は BlockSize 単位とする。
- StatFs は Orchestration が組み立て、FUSE は Linux statfs response へ写像する。物理総容量・空き容量と、冗長化を考慮した論理配置可能容量を区別する。
- FUSE の NLink / inode identity / mode / ownership / timestamps / size は Orchestration の論理属性と一貫させる。

## 7. 排他制御

- [LockPathIntegrity] ロック依存関係は木または森とし、各ロックの親は高々一つとする。依存関係は明示し、データの所有・包含関係だけから推定しない。FlexRAID の論理データ保護では Object ロックを Stripe ロックの親、Stripe ロックを Version ロックの親とする。
- [LockAcquisitionOrder] 同じ依存関係内では親から子へ取得し、同一階層では一意なキーの昇順で取得する。親を保持せず子だけを取得してよい。部分解放後の再取得も、保持中のロックと新規取得分を合わせた順序を守る。
- [LockReleaseOrder] 同じ依存関係内では子から親へ解放し、同一階層では一意なキーの降順で解放する。親ロックは配下の保持中ロックをすべて解放した後に解放する。子ロックは個別に解放してよい。
- [DataConsistencyConcurrency] データの整合性を判断・変更する処理は、その整合性に必要な状態を保護するロックをすべて取得してから変更を開始し、整合性が確定するまで必要なロックを同時に保持する。必要な保護範囲は処理ごとに定め、無関係なロックの取得は要求しない。ロックの取得・解放順序は本節の共通規則に従う。
- Object ロックは対象 Object の Header Cache と Namespace / Runtime Object 状態を保護する。Stripe Cache ロックは対象 Object の一つの Stripe Cache entry を保護する。Version ロックは Distribution に永続化された一つの `(ObjectID, StripeID, Version)` の物理データを保護する。親ロックを取得しても子ロックを取得したことにはならず、各ロックは自身の保護対象だけを排他する。
- Orchestration の Stripe Cache ロックと Distribution 内部の Stripe ロックは所有者・保護対象が異なる。前者は Runtime Stripe Cache entry、後者は Distribution の選択済み Stripe 状態と物理アクセスを保護する。同じ ObjectID + StripeID について両方が必要な場合は、Object → Orchestration Stripe Cache → Distribution Stripe → Distribution Version の順に取得し、逆順で解放する。
- Object / Stripe / Version ロックの API 単位の範囲は `spec/api_lock_contracts.json` を正とする。同ファイルは `spec/public_api_inventory.json` の全 exported API を一件ずつ収録し、ロック不要な API も空の `locks` として明示する。Management の Filesystem API は Orchestration API への委譲を記載し、同じロックを二重取得しない。
- Read は対象 Object の共有ロックで Header を保護し、要求範囲に交差する data Stripe Cache を取得する。Cache Hit は共有、Cache Miss からの Cache 登録は排他とする。Header を読むだけの理由で Stripe 0 Cache ロックを追加しない。Write は対象 Object の排他ロックと、Header 更新用 Stripe 0 および in-place write 範囲または resize/rebuild plan で変更する data Stripe Cache の排他ロックを取得する。通常 Write 自体は Version ロックを取得しない。Write 前の PrepareWriteStart が必要とする候補 Version ロックは Distribution が個別に取得・解放する。
- Flush / Fsync は対象 Object の Object Lock を取得し、Commit 完了まで保持する。永続化対象の Stripe Cache に対する排他 Stripe Lock も取得し、Dirty State の確認から物理 I/O・Commit 完了まで保持する。これら既存の Object / Stripe Lock が同一 Object の Write / Fsync / Background Writeback を直列化する。独立した Commit gate や、物理 I/O 中に通常 Write を許可する generation handoff は設けない。Distribution は対象 Stripe / Version の物理ロックを必要な範囲で取得し、データ Stripe の永続化後に Stripe 0 を Commit する。
- Distribution の通常 Read は対象 Stripe と選択 Version の共有ロックを取得する。修復を伴う Read は同じ対象の Stripe / Version を排他取得する。Cleanup の物理処理は Orchestration が Object ロックを保持した状態で呼び出し、Distribution は指定された対象 Version の排他ロックを取得する。Cleanup のために Distribution の Foreground Stripe ロックは取得しない。
- [DistributionStripePlacementRead] `Distribution.StripeIOIndexes` は対象 ObjectID + StripeID の選択済み配置情報を読むため、対象 Stripe の共有ロックだけを取得する。Version ロックは取得しない。

### Object ロックグループ

- 論理 Object / Namespace の競合を保護するロックは Orchestration が所有する。FUSE callback 単位のロック、および通常ファイルシステム操作を一律に直列化するグローバル実行ロックは設けない。
- 一つの論理操作は、その操作に必要な ObjectID をまとめた一つの Object ロックグループを保持する。プロセス全体で保持できるグループ数を一つに制限しない。異なるグループは、含まれる ObjectID が重複しない限り並行して保持・実行でき、ObjectID が重複する場合は該当 Object のロックで競合を直列化する。
- ロックグループは空の状態で作成し、ロックを保持していない間に `Add(ObjectID, mode)` で対象 Object と個別の Read / Write モードを登録する。Lock 中の Add は拒否する。重複 ObjectID は一つに統合し、Write（exclusive）を優先する。`Lock()` は登録済みの全 Object を UUID の16バイト値による辞書順で昇順に取得し、`Unlock()` は逆順で解放する。Unlock は対象 ObjectID と各モードを保持したまま未ロック状態に戻し、複数回呼び出しても安全とする。その後、同じ対象集合を同じモードで再取得できる。Unlock 後の Add で対象集合を拡張できるが、既存メンバーのモードは exclusive 優先で統合し、shared へ降格しない。モードを変更する場合は新しいグループを作成する。
- 操作に必要な ObjectID をすべて列挙してからロックグループへ登録し、全 Object ロックを取得し終えるまで Namespace / Object の状態を変更しない。全ロック取得後、列挙時に観測した親子関係、Directory entry、HardLink の参照先、対象の存在・Kind・状態など、操作成立の前提をまとめて再検証する。
- Object Map の Snapshot とロック取得の間に Object の追加・削除・置換が発生し、取得した Object pointer が Snapshot と一致しなくなった場合は、取得済みロックをすべて逆順で解放し、最新の Map Snapshot からロック取得をやり直す。Namespace entry や Directory contents の再検証に失敗した場合も、グループ全体を解放し、対象の再列挙からやり直す。再取得後は前回の検証結果を引き継がず、関係する前提を再検証する。
- Lock 中に新たな Object が必要と判明した場合、取得済みグループへ追加取得せず、状態変更前であればグループ全体を解放して対象の列挙からやり直す。最初の状態変更を開始した後に新たな Object が必要と判明した操作は、その場でロックを追加せず、操作固有の失敗処理・ロールバックが可能な場合を除き、設計上の不備として扱う。操作に必要な Object の列挙と検証を完了してから書き込みを開始する。
- Object ロックグループを Unlock または再取得する場合は、その Object ロック配下で保持している Stripe / Version ロックをすべて先に解放する。再取得後は Object → Stripe → Version の順で下位ロックを取得する。
- Orchestration 内で一つの論理操作を構成する処理は、その操作の Object ロックグループを共有し、下位処理が独立して同じ Object ロックを再取得しない。Object ロックを保持したまま別経路から Object ロックを直接取得したり、逆順で取得したりしない。Management API の呼び出し境界を越えてロックグループを共有しない。
- Management は Lifecycle admission、Foreground / Background の優先順位、Exclusive / Stop の drain を担当するが、通常操作の Object ロックを所有・代替しない。Exclusive / Stop は新規 Foreground / Background admission を閉じ、受付済み Foreground と実行中 Background 安全単位の完了を待つ。Bookkeeping は既存 handle の解放のため Exclusive の安全単位間で受け付ける。Stop は admission を再開せず、通常 Exclusive は queue が空になり Ready に戻った場合だけ admission を再開する。受付済み操作は Object ロックグループを解放して終了する。
- Release / Releasedir / Forget / Interrupt 等の kernel bookkeeping と handle teardown は、FUSE mount 後の停止・Draining・Maintenance・Failed 状態でも実行可能にする。Initializing 中は FUSE を mount しないため、Bookkeeping は受け付けない。FUSE Flush は close(2) に結果が返る dirty cache の commit 経路であり、Foreground admission 後は要求 Context の cancellation で中断せず完了させる。Release も要求 Context の cancellation で中断せず、Context value を保ったまま完了させる。Release は通常、handle / runtime-file mutex で handle と openCount を更新する。最後の open handle を閉じた結果、論理削除済み Object を deletion queue に登録する場合だけ、その Object の排他ロックを取得して queue への反映を保護する。Flush は通常操作として扱い、Release の代替にしない。
- FUSE callback は Management の公開 API を呼び出すだけであり、Object ロック機構・順序制御・再検証を実装しない。Management は各ファイルシステム API を対応する Orchestration の公開 API へ委譲し、ObjectID の列挙、ロック取得、ロック取得後の再検証、および Snapshot が不整合だった場合のグループ再取得は Orchestration が行う。複数の Management API を連続して呼ぶ callback でも、API ごとに Orchestration が独立してロックを管理する。

### Orchestration の Runtime Object Cache

- Runtime Object Cache は ObjectID をキーとする共有 Map とし、Map 構造の同期と各 Object の論理的な排他を分離する。Map 構造は専用の RWMutex で保護し、Map 要素の内容・更新競合・削除との競合は対象 ObjectID を含む Object ロックグループで保護する。
- [ObjectStripeRead] Stripe の取得元は Cache または PersistentStorage とし、解決した Stripe を Cache に保持する。
- [ObjectInitializeCache] Initialize は各 Object の論理状態と Stripe 0 を Runtime Object Cache に保持する。Stripe 0 の Version はその Header の watermark と一致させる。
- [ObjectReadStripeCache] Read は読み出しに必要なデータ Stripe を Cache に解決し、Stripe 0 は最新 Version を保持する。データ Stripe の Version は Stripe 0 watermark に基づく Distribution の選択結果と一致させる。
- [ObjectWriteStripeCache] Write は更新に必要な最小範囲のデータ Stripe を Cache に解決し、Cache 上のデータを更新する。Cache に対象 Stripe が存在する場合はその内容を正とし、Storage から読み直さない。Cache に存在せず既存データが必要な場合は必要な既存データを読み込んで Cache を構築する。全量上書きなど既存データが不要な場合は Storage から読み込まず、新しい内容から Cache を構築する。更新結果は Stripe 単位の Dirty Cache として保持し、Header Cache も同時に更新して Stripe 0 を Dirty にする。Stripe 0 Header Cache の Watermark は最後に Commit された Version を示す値のまま維持する。Write は Watermark を進めず、Dirty な Stripe Cache は watermark + 1 の Version を対象とする。Write ごとに Sync が続くことを前提とせず、永続化要求がない Write の結果も Cache に保持する。対象データ Stripe の Version は編集開始時点の Distribution 選択結果と一致させる。
- [ObjectCacheSync] Sync は対象 Object の Object Lock と必要な Stripe Cache Lock を保持し、Stripe 0 を含む全 Dirty Stripe を同じ Version として個別に永続化する。Dirty Stripe が存在しない場合は既存 Commit 済み Version が永続化済みであるため、物理 I/O を行わず成功する。既存 Commit 済み Stripe を再 Sync・再検査してはならない。Sync は Write と一対一に対応する必要はなく、複数 Write の結果をまとめて永続化できる。Object Lock は Commit 完了まで保持し、同一 Object の Write / Sync / Background Writeback を直列化する。Watermark は最後に Commit された Version を示し、永続化先は watermark + 1 とする。データ Stripe の書き込みと recoverability を確認した後に Stripe 0 を最後に書き込み、Stripe 0 の当該 Version が recoverable になった時点で Commit とする。Dirty Stripe の永続化または Commit が失敗した場合は Watermark と Dirty State を維持する。Commit 成功時に限り Watermark を targetVersion へ一度だけ進め、永続化した Dirty State を解除する。
- [ObjectCacheWatermarkDirtyState] Watermark は Object 全体で共有する最後に Commit された Version を示す。DirtyState は Stripe Cache 単位で管理し、同一 Object の Object Lock を保持した一回の Commit で Stripe 0 と全 Dirty data Stripe を同じ target Version として永続化する。Watermark は Stripe 0 の Commit 成功時に一度だけ進み、失敗時は維持する。Object Lock により Commit 中の同一 Object の Write は待機し、Commit 成功後に新たな Dirty 更新として行う。Watermark の更新と Version の有効化を混同しない。
- [ZeroStripeFlagLayout] Stripe 1〜4096 のゼロ領域フラグは Header Reserved Area の末尾512バイトに格納し、bit 0 を Stripe 1、bit 4095 を Stripe 4096 に対応させる。Stripe 4097 以降は拡張フラグファイルで管理し、bit 0 を Stripe 4097、以降を Stripe ID 順に対応させる。拡張フラグファイルは同じDistribution Objectの追加Stripeとして格納し、そのStripe IDは論理Stripe IDと衝突しない予約済みID（MaxInt64）とする。拡張フラグファイルの長さは既存の論理Stripe最大IDに合わせ、必要ビット数を8で割ってバイト未満を切り上げる。ファイルサイズからStripe数を独自に再計算しない。
- [ZeroStripeFlagSemantics] フラグ1は対象Stripeの論理内容が全ゼロで物理Stripeを必要としないことを示し、フラグ0は従来どおりCacheまたは永続化Stripeから読み込むことを示す。拡張フラグファイルがHeaderのCommit Versionに存在しない場合、Stripe 4097以降のフラグはすべて0と解釈する。拡張フラグファイルの有無はDistributionに対象Versionを指定した完全一致照会で判定し、選択済みの古いVersionを代用しない。
- [ZeroStripeFlagCommit] 拡張フラグファイルを保存する場合はHeaderと同じtarget Version・Headerと同じ冗長化方式でHeaderより先に永続化する。拡張フラグファイルは通常のWriteStripeSet対象Stripeとして書き、Stripe 0を最後にCommitする。Header / Stripe 0 のCommit成功だけをVersion公開の条件とする。フラグファイルの書き込み失敗時はHeaderを書かず、HeaderのCommit失敗時は従来WatermarkとDirty状態を維持する。拡張領域の全フラグが0になったVersionでは拡張フラグファイルを保存しない。
- [ZeroStripeFlagLock] Headerと拡張フラグファイルは同じロックグループで一体としてロックし、片方だけのロック取得を禁止する。ロックの取得順序は既存のObject Lock Group規約に従う。
- [ZeroStripeFlagRead] フラグ1のReadはゼロデータを直接返し、ゼロ埋めStripeのCache Entryを作らず、Distributionから物理Stripeを読まない。フラグ0は既存のCache-first Readを使い、Cacheおよび永続化Stripeの双方から復元できない場合は従来どおりエラーとする。
- [ZeroStripeFlagWrite] フラグ1のStripeへの部分Writeはゼロ初期化したStripe payloadを作り、書き込みデータを上書きして通常のDirty Stripeとして扱う。フラグを0にする変更は、そのpayloadが同じtarget Versionで永続化されHeader Commitが成立するVersionに含める。
- [ZeroStripeFlagTruncate] Truncate拡張で新たに論理範囲へ入る、以前の論理データを含まない完全なStripeはフラグ1とする。既存の最終Stripeをまたがず同じStripe内で拡張する場合、そのStripeには既存データがあるためフラグ1にせず、既存内容を保持したゼロ拡張payloadを永続化する。縮小・拡張後の拡張フラグファイル長は既存の配置geometry / placement planが導出した最大論理Stripe IDから求め、独自のStripe数再計算を追加しない。
- [BackgroundWritebackQueue] Dirty にした Stripe Cache の ObjectID を Writeback 専用 FIFO Queue の末尾へ追加する。同一 ObjectID の重複登録を許容し、Queue は処理候補の通知だけを保持する。Dirty State を Queue / Registry に複製せず、Queue に Queued / Running 等の実行状態を持たせない。
- [BackgroundWritebackDequeue] Writeback の安全単位は FIFO 順に ObjectID を取り出し、既存の Object Lock → Orchestration Stripe Cache Lock を取得して Dirty State を再確認し、永続化時は既存の Distribution Stripe / Version Lock へ進む。Clean なら何も永続化せず、その Queue item の処理を終了する。Dirty なら既存の Sync / Commit 経路で永続化する。同一 Object の Writeback と Fsync / Write は既存ロックで直列化し、別の Commit gate を追加しない。
- [BackgroundWritebackCoalescing] Background Writeback は最後の Dirty 更新から1秒間変更がない Object だけを永続化する。期間内に再び Dirty 更新された場合は待機期間を最初から数え直し、候補を Queue 末尾へ戻して Dirty State を保持する。Fsync はこの待機期間を適用せず、要求された Commit を直接実行する。
- [BackgroundWritebackCommit] Background Writeback は Dirty Stripe を個別に Sync しながら新 Version を書き込む。変更されていない既存 Commit 済み Stripe を事前 Sync してはならない。Dirty Stripe のデータを recoverable にした後、Stripe 0 を最後に書き込む。Stripe 0 の Commit 成功時だけ Watermark を target Version へ進めて Dirty State を解除する。Dirty Stripe の永続化または Commit が失敗した場合は Watermark と Dirty State を維持する。
- [BackgroundWritebackFailure] Writeback の Commit が失敗した場合は Watermark を進めず、対象 Object の Dirty State を解除しない。Management は失敗した Worker を次の選択順の最後尾へ移し、他の実行可能 Worker を先に選択する。異常時のフォールバック動作は別途定義し、この再試行順序に含めない。
- [BackgroundWritebackFsync] Fsync は Writeback Queue を参照・変更せず、Dirty State と既存の Object / Stripe Lock によって永続化する。Fsync が Dirty State を解除した後に Worker が古い Queue item を取得した場合、Worker はロック取得後の Dirty State 再確認で Clean を検出して何もせず終了する。
- [BackgroundWorkIndependence] Writeback と Cleanup はそれぞれ独立した Queue / Worker とし、互いの処理を呼び出さず、同一の処理単位として連結しない。一方の Worker が保持する Object / Stripe Lock を他方の処理まで保持しない。Management が共通 Scheduler を通じて実行機会を調停する。
- [BackgroundWorkArbitration] Writeback と Cleanup の実行優先順位は Management Background dispatcher が各安全単位の実行前に Worker が公開する最新の制御用候補・実行状態を用いて決定する。診断メトリクスは制御判断の正本にしない。初期方針は Writeback を Cleanup より優先する。制御用の候補・実行状態に基づく優先順位変更の判断ロジックおよび閾値は別途定義し、この仕様では固定しない。
- [CacheEvictionEligibility] キャッシュは dirty ではなく、かつ対象 Object がロックされていない場合に限り、解放可能とする。解放可否の判定と解放は、Object の利用・ロック取得との競合で使用中のキャッシュを解放しないよう同期する。
- [CacheMemoryBound] Runtime Object Cache のメモリ使用量は実装で定める上限を超えてはならず、上限を超えないよう解放可能なキャッシュを適宜解放する。解放方式・順序・タイミングの具体的なアルゴリズムは規定しない。
- Cache の Get / Put / Delete を含む各操作は、対象 ObjectID の Object ロックグループを先に取得してから Map ロックを取得する。ロック順序は常に Object ロックグループ → Map RWMutex とし、Map ロックを保持したまま Object ロックグループの取得を待たない。
- Get は Map の読み取りロックを取得し、存在確認と Object 全体の独立した複製を行ってから Map ロックを解放する。呼び出し元は複製した Object を読み書きし、Map 内に登録された Object を直接変更しない。
- Put は Map の排他ロックを短時間取得し、Map 内の Object pointer を新しい Object インスタンスの pointer で丸ごと置き換える。取得時の Object と書き戻す Object の pointer 同一性を前提にしない。Object の内部フィールド単位の部分更新ではなく、Object 全体の置き換えを更新単位とする。
- Object の追加・削除も、対象 ObjectID の Object ロックグループを保持した状態で Map の排他ロックを短時間取得して行う。追加・削除・置き換えのいずれも Map 構造の変更中だけ Map ロックを保持する。
- Map ロックは Object の複製・参照・登録・削除に必要な短時間だけ保持し、Object の複製後の処理、論理状態の変更、物理 I/O、Object ロック取得待ちの間は保持しない。Object ロックグループを保持している間は対象 Object の Map 登録状態が他の準拠操作によって削除・置き換えられないため、Get で得た複製を安全に処理して Put できる。
- Map から Object pointer を外部へ返して共有しない。Get が返す Object は独立したインスタンスとし、Put 後の Object は Cache 内部の所有物として扱い、以後呼び出し元から変更しない。Object の全フィールドを含む独立した複製を作成できることを型の契約とする。

### Distribution の内部 Stripe ロック

- Distribution は Management / Orchestration とは独立して、Distribution 内部の同時実行制約を管理する。Management / Orchestration の実行単位・共通ロックとは概念も粒度も異なり、相互に統合・共有しない。Cleanup の対象選定・分類・許可判断は Orchestration が行い、Distribution は指定された物理 Version の処理を担当する。
- Distribution は同一 ObjectID + StripeID を Foreground Read / Write / Recovery の状態同期単位とする Stripe ロックを所有する。Stripe ロックは Orchestration の同一 ObjectID の Object ロックに従属し、Object ロックを保持する処理は Stripe ロックをその後に取得する。複数の Stripe ロックは ObjectID、StripeID の組をキーとして昇順に取得する。Distribution は Object 全体を保護する別の Object ロックを設けない。
- Cleanup の物理処理対象は Orchestration が Object / Stripe / Version / 処理方法を指定する。Distribution は指定内容を Watermark や最新 Header から再分類せず、対象 Version の排他ロックを取得して Foreground の物理アクセスと排他する。
- Distribution は Version ロック取得後に、対象 Version と物理 Chunk / FileKey の存在・内部 index の整合性など、物理処理を安全に実行するための Distribution 内部条件を確認する。Watermark、論理 Stripe 範囲、Version の論理的な新旧、有効性に基づく Cleanup 可否は判定しない。
- Version ロックを取得できない場合は対象の物理処理を実行しない。ロック取得後は物理 I/O と対応する Distribution 内部 index / queue 更新が完了するまで保持する。
- 論理削除 Object の削除は一つの (ObjectID, StripeID, StripeVersion) を一 safe unit とする。Orchestration は Object / Stripe Cache ロックを取得せず、open handle 数だけを runtimeFile.mu で短時間確認する。Distribution は対象 Stripe Version の Version 排他ロックを物理ファイル削除と該当 index 更新の間だけ保持し、解放してから次の safe unit を要求可能にする。Stripe 0 の古い Version を先に削除し、最新 Stripe 0 は他のすべての Version の完了後に削除する。Object 全体の最終メタデータ整理は最後の Version の完了後に一度だけ行う。
- Distribution は Version 単位の RWMutex を所有し、ロックキーは ObjectID + StripeID + Version とする。この Version ロックは Distribution の内部だけで管理し、Management / Orchestration へ公開しない。同じ ObjectID + StripeID の Stripe ロックに従属する。
- Object ロック、Stripe ロック、Version ロックはそれぞれ異なる範囲を保護し、依存関係は Object → Stripe → Version の順とする。通常 Object の物理 Version Cleanup は Orchestration が対象 Object の Object 排他ロックを取得して Watermark と論理範囲を安定させ、対象判断から物理処理完了まで保持する。物理 Version の処理では Distribution がその後に Version 排他ロックを取得する。論理削除 Object の最終回収は Object / Stripe Cache ロックを取得せず、対象 Version の Version 排他ロックだけで物理処理を保護する。Version ロックは論理 Object 全体の同時実行制御を担わない。
- [VersionOwnership] Distribution の Version は ObjectID → StripeID → Version の階層で識別し、各 Version はその一つの Object / Stripe の配下にのみ属する。各階層の識別子は Map key で表し、値に重複して保持しない。この所属関係とロック依存関係は別の概念であり、ロック依存関係は Object → Stripe → Version として別途定義する。
- Foreground Read / Recovery は対象 Version の共有ロックを物理 Chunk の読み込み・復元など必要な物理アクセスが完了するまで保持する。
- [WriteCommitLockScope] Foreground Write は新しい Version の作成・物理 Chunk の書き込み、および同じ Version を再利用する場合の物理更新について、対象 Version の排他ロックを保持する。書き込み対象が複数ある場合は必要な Stripe / Version ロックをそれぞれ昇順で同時に取得し、Stripe 0 の commit が成立または失敗確定するまで保持する。解放は Version、Stripe の順にそれぞれ降順とする。選択済み Version の公開は commit 成立後に行う。
- Cleanup の論理的な有効性・削除可否は、Object ロックを保持する Orchestration がキャッシュ済み Stripe 0 Watermark と最新 Header から判断する。Distribution はその判断結果として指定された Version に対し、Version 排他ロックを取得して物理 Chunk を Delete または Preserve 領域へ Rename する。
- Version ロックの registry は、ロックを保持している処理だけでなく、取得待ちの処理も含めて entry の参照寿命を管理する。参照中の entry を削除・置換して同じキーに別の Mutex を生成してはならない。entry の解放・削除は保持者と待機者がいなくなった後に行う。
- Version ロック取得待ちの間、Distribution の map RWMutex を保持しない。物理 I/O 中も保持せず、物理処理完了後の内部 index 更新時だけ短時間取得する。Cleanup 候補 queue は Orchestration が所有する。
- I/O は物理ファイル操作を実行する。上位層の Object / Stripe の意味に基づくロックを持たず、必要性が実証された物理ファイル単位の排他だけを内部実装として持つ。

## 8. ログ

- Go 標準ライブラリ `log/slog` を使用する。
- 公開操作の開始・完了、処理件数、所要時間、結果要約など通常処理の記録は DEBUG とする。
- WARNING は処理を継続できるが運用者が把握すべき例外的状況、ERROR はデータ整合性や可用性に実害を及ぼす重大な問題に限る。
- error を返すことだけを理由に WARNING / ERROR を出さない。呼び出し側で通常処理として扱えるエラーは原則 DEBUG とする。
- 同じ問題を下位層・上位層で重複記録しない。ログレベルは実行時に選択可能とする。
- データ本体、秘密情報、不要に大きな値をログへ出さない。

## 9. テストと品質ゲート

### CUE 仕様IDと追跡可能性

`[DefinitionName]` は `spec/` に定義された CUE 仕様IDを示す。タグの名前は対応する CUE 定義名（先頭の `#` を除く）と完全に一致させる。
AGENTS.md の各規範項目にはタグを一つだけ付け、対応する CUE 定義のコメントにも同じタグを付ける。各仕様IDは AGENTS.md 内で一度だけ使用し、AGENTS.md の一項目と CUE の一定義を一対一で対応させる。複数の仕様を含む項目は分割する。
CUE タグの付いていない項目は、現時点で CUE による仕様定義の対象ではない。憲法の原則自体は上位の設計原則であり、タグ付けの対象ではない。原則を具体化した個別の規範要件のうち、形式化できるものに CUE 仕様IDを付ける。
CUE で定義された条件は Go 実装も満たさなければならず、CUE による検証は Go の実装・テストを代替しない。CUE は要件・状態の成立条件を定義し、ロック取得手順、処理手順、物理 I/O などの実行機構を定義するものではない。

- 実装した操作・機能には対応する単体 / 統合テストを用意し、内部実装だけでなく公開 API と外部から観測できる振る舞いを検証する。
- [PublicAPISymbolInventory] `pkg/` 配下の公開 runtime 操作は `spec/public_api_inventory.json` にすべて登録する。対象は package-level の公開関数、公開型の公開メソッド、公開 interface のメソッドとし、コンストラクタ・初期化 API・ロックに関与しない API も除外しない。Go AST scanner と CUE inventory の一致を `spec/test.sh` で検証する。公開データ型・フィールドは操作 inventory の対象外とする。
- [PublicAPILockContract] inventory に登録された各 API のロック・依存・並行性・失敗条件を監査し、詳細が確定した API を `#PublicAPIOperation` として CUE に登録する。ロックが不要な API は `locks: []` と明示する。必要な Object / Stripe / Version ロック、shared / exclusive、取得責務（API 自身 / 呼び出し元）、保持境界を明示し、呼び出し元所有のロックは API の事前条件として扱う。inventory 登録だけで詳細監査済みとはみなさない。
- [PublicAPITestCoverage] すべての公開 API に公開契約テストを用意する。下位層依存がある API はモックで呼び出し順序・引数・戻り値・失敗伝播を独立して検証し、ロック要件がある API は取得責務と保持境界を検証する。呼び出し元所有ロックがある場合は、その事前条件を呼び出し側も含めて検証する。並行実行可能な API の排他性・整合性は実ロックを使う並行テストで検証し、モックだけで代替しない。宣言した失敗モードは依存先の失敗注入で検証する。
- モックは下位層の振る舞いを制御し、API の責務・順序・エラー処理を独立検証するために使う。モックによるロック要求の観測はロックプロトコルの検証に使えるが、実ロックの排他性・待機・競合解消を証明するものではない。
- Go テストは `go test ./...` で実行できる状態を維持する。Scheduler の調停タイミングを検証する Gizmo 専用テストは `//go:build gizmo` で分離し、`GOFLAGS=-tags=gizmo go tool gizmo ./pkg/management` で実行する。通常の Go テストから Gizmo 生成コードへの依存を漏らさない。
- Scheduler の並行性テストは、Foreground の active / waiting、Background の safe unit、Exclusive / Stop の admission closure、Bookkeeping の境界実行を組み合わせて検証する。タイミング依存のテストでは sleep で順序を推測せず、チャネルと Gizmo の receiver-scoped method mock を使って実際の内部境界を同期する。モックは対象メソッドの Original を呼び出して観測・同期する用途に限定し、実際の排他性を代替しない。並行性・競合の保証は実 Scheduler と race detector でも検証する。
- Go ソースを変更・生成したら `gofmt -w` を実行し、続けて `gofmt -l` の出力が空であることを確認する。フォーマット確認はコミット前の必須条件とする。
- POSIX 互換性の回帰確認には、リポジトリで固定した pjdfstest revision と FlexRAID 専用 skiplist を使用する。
- pjdfstest の SKIP は v1 でサポートしない機能に限る。実装済み機能の不具合や単に未実装なだけの機能を隠す目的で追加しない。
- skiplist は `tools/pjdfstest-flexraid-skiplist.tsv` を唯一の正とし、ケース単位で理由を明記する。pjdfstest 更新時は SKIP 対象のテスト内容を再確認する。
- テスト失敗を修正するときは、最初の失敗原因をログと assertion から特定し、関連する回帰テストを追加する。

### ファイル I/O 性能試験と gRPC 比較

- ファイルシステムの性能評価では、FUSE 経由のファイル読み書きを主対象とする。Sequential Read / Write、Random Read / Write、Mixed I/O などのワークロードを用意し、スループット・IOPS・操作レイテンシ（p50 / p95 / p99）を測定する。必要に応じて CPU 使用率・メモリ使用量も併記する。
- 性能試験は、実際の Worker プロセスを起動し、その Worker が提供する FUSE マウントと gRPC サーバーを対象に行う。gRPC と FUSE の並行動作を評価するときも、両者が同一 Worker を対象にする。frcon / gRPC-Web は Worker の gRPC オーバーヘッド測定に介在させない。
- 個別ワークロードは gRPC 有効時の通常構成を前提に一度だけ定義し、ワークロード自身に gRPC の有効・無効を判定する分岐や比較ロジックを持たせない。テスト実行基盤が同一ワークロードを複数の gRPC 条件で自動実行し、結果を比較する。
- gRPC 比較条件は次の3段階を標準とする。
  - `off`: Worker の gRPC サーバーを起動しない。RPC を呼ばないだけの状態を gRPC 無効として扱わない。
  - `on-idle`: gRPC サーバーを起動・待受状態にするが、試験中に RPC を発行しない。サーバー常駐によるオーバーヘッドを測定する。
  - `on-active`: gRPC サーバーを起動し、GetStatus / GetDetailedStatus 等の監視 RPC を設定した頻度で継続実行する。監視 RPC の処理負荷を含む実運用時の影響を測定する。
- 標準の比較実行では、同じワークロード定義・Worker 構成・デバイス構成・I/O パラメーターを各条件で使用する。各条件の間で Worker を停止・再起動し、前の条件の状態やキャッシュ・統計が次の条件へ持ち越されないようにする。各条件のデータセットは同等の初期状態にリセットする。
- A/B 条件を同時並行には実行しない。実行順序による偏りを抑えるため、複数反復では条件の順序を交互またはランダム化し、ウォームアップと計測区間を分離する。比較値は複数回の測定結果とばらつきを示し、単一測定の差だけで性能回帰と断定しない。
- gRPC 条件以外のバックグラウンド処理、Worker 設定、デバイスの電源状態、キャッシュ状態など、測定結果に影響する条件を可能な範囲で統一・記録する。条件を統一できない場合は比較結果に明示する。
- 性能試験専用の設定では `grpc_enabled: false` により Worker gRPC サーバーを起動しない条件を指定できる。省略時は有効とし、通常運用で gRPC を無効にしない。
- レポートには各条件の生値に加え、`off` を基準とした `on-idle` / `on-active` の差分と変化率を出力する。読み書き性能とレイテンシを主指標とし、CPU / メモリ等は補助指標として扱う。
- 性能試験用のデバイス領域・設定・マウントポイントは専用の一時領域に隔離し、通常利用中のデータや実デバイスを意図せず変更しない。異常終了時にも Worker、マウント、ソケット、一時領域を可能な範囲で後始末する。
- PR ごとの CI では短時間・少反復の代表ワークロードを実行し、長時間・高負荷の反復試験は手動実行または専用環境で行う。CI の実行時間・CPU・メモリ・一時ストレージ消費を制御し、長時間 soak test を通常の PR 必須ゲートにしない。
- Scheduler の Foreground / Background admission、複数 Foreground の並行実行、Background safe unit の引き渡し、Exclusive / Stop の admission closure と drain は、物理ドライブや FUSE マウントを必要としない統合テストで検証する。GitHub Actions では `go test -race ./pkg/management -run '^TestScheduler' -count=10` を実行し、Gizmo runner では receiver-scoped method mock を使った境界同期テストを含む Management テストを実行する。
- 上記の Management 単体の並行テストは補助検証であり、FUSE と gRPC の共存性・ファイル I/O 性能を検証したことにはならない。PR CI では実 Worker プロセスを起動し、4 台の loopback block device 上の実ストレージ層、実 FUSE mount、Worker gRPC server を通る A/B/C 統合ワークロードを実行する。4 台の loopback device は一時ファイルから作成し、WWN の `/dev/disk/by-id/wwn-*` 解決も実経路を使う。
- Scheduler 単体のキャンセル試験は FUSE カーネルからの Interrupt / FORGET / Release の動作を検証したことにはならない。FUSE callback と kernel interrupt の実動作は、別途 FUSE が利用可能な Linux 環境で統合テストする。物理デバイスの電源制御・実ディスク性能試験とも区別する。
- 比較モードに加え、単独調査用に gRPC `off` / `on-idle` / `on-active` の各条件だけを指定して実行できるようにする。比較機能は試験基盤の共通機能とし、個別ワークロードごとに独立実装しない。

## 10. Pull Request 運用

- 作業開始時と新規 PR 作成前に Open PR を確認する。
- 今回の変更に関連する Open PR があれば、そのブランチへ追加コミットする。無関係な PR がある場合のみ独立 PR を作成する。
- PR は変更範囲・設計判断・テスト結果を明記する。実装コードを変更した場合は、関連テストと CI 結果を確認する。
- 変更対象外のファイルを整形・更新したり、無関係な変更を同じ PR に混ぜたりしない。

## 11. 物理ドライブ識別

物理ドライブの識別・対応付けに関する規約を定める。管理コマンドとプロセス構成は次節を正とする。

- FlexRAID のストレージデバイスは WWN によって識別する。
- Management が起動時に読み込む設定に、各ストレージのマウントポイントと物理ドライブ WWN を一組として記述する。WWN はマウントポイントに対応する物理ドライブを明示するものであり、設定から省略したり実行時の自動推測で補完したりしない。
- デバイス交換時には、交換先デバイスの識別子をコマンド引数として明示的に指定し、対象 I/O ルートとの対応付けを更新できるようにする。交換時に新しい識別子を指定できることを必須要件とする。
- 管理ユーティリティでは、ホストから認識できる対象デバイスと WWN を列挙し、利用者が交換先デバイスを選択できるようにする。モデル名・容量などは候補を区別する補助情報として表示する。
- 一覧からの選択と同等に、コマンドから識別子を直接指定する操作も可能にする。対話 UI の利用を必須にしない。
- 指定された識別子が見つからない場合や、一意に解決できない場合は、誤ったデバイスを対象にせず明確に失敗させる。既存の対応付けを暗黙に別デバイスへ切り替えない。
- この用途で必要なのは物理デバイスの識別子であり、Filesystem UUID などファイルシステムの識別情報を代用しない。
- 物理ドライブの識別子には WWN（World Wide Name）を使用する。Linux では `/dev/disk/by-id/wwn-*` 等で公開される WWN を基準にする。取得できないドライブは識別不能として扱い、シリアル番号など別形式への暗黙のフォールバックは行わない。WWN が重複するなど一意に解決できない場合も操作を拒否する。
- マウントポイントから物理デバイスまでの自動トポロジー解決は、このユーティリティの必須要件に含めない。必要なデバイス識別情報は列挙結果から利用者が選択し、設定へ明示的に反映する方針とする。
- 設定ファイルの具体的なフォーマット、設定更新の原子性、実行中プロセスへの反映タイミング、交換前後の安全確認、デバイスが未接続の場合の扱いは、該当機能の実装時に定義する。

## 12. Controller / Worker と外部管理 API

この節は、外部管理インターフェースとプロセス構成の確定した設計契約を定める。Worker が通常の gRPC サーバーを提供し、`frcon` は Worker に接続する CLI クライアント兼 gRPC-Web ゲートウェイとする。

### プロセス構成

- Worker（実行ファイル名 `flexraid`）は論理ドライブごとに独立した OS プロセスとして起動する。各 Worker は一つの論理ドライブを担当し、そのドライブに対応する Management と下位レイヤーの実行状態を所有する。
- 各 Worker は通常の gRPC サーバーを持ち、Protocol Buffers で定義された WorkerService を提供する。Worker の gRPC リスナーは Unix Domain Socket とし、ローカルのプロセス間通信に使用する。
- Worker は `frcon` を介さず単独起動できる。Worker は自身の生存期間と論理ドライブの実行状態を所有し、`frcon` の停止・異常終了によって停止してはならない。
- Controller（実行ファイル名 `frcon`）は Worker の gRPC サーバーへ接続するクライアントであり、Worker の親・監督プロセスではない。Worker の起動・停止を要求できるが、Worker の生存期間を所有しない。
- `frcon` は CLI コマンドを実行する単発モードと、Web UI 向けの gRPC-Web ゲートウェイを提供する常駐モード（`frcon serve`）を持つ。常駐モードは Worker の代わりにファイルシステムや Management の実行状態を所有せず、要求を対象 Worker へ中継する。
- 複数の論理ドライブは、それぞれ独立した Worker プロセスとして並行稼働できる。一つの Worker の異常終了が、他の Worker や `frcon` のプロセス終了を引き起こしてはならない。
- `frcon` が終了・強制終了しても Worker は動作を継続する。`frcon` 再起動後は、設定された Worker の UDS へ再接続できる構成とする。Controller のメモリ上の登録状態だけを Worker の存在根拠にしない。
- Worker の停止は対象 Worker への明示的な停止要求で行う。`frcon` 自身の停止と Worker の停止を同一視しない。
- プロセス分離はアプリケーションプロセス間の障害伝播を防ぐものであり、OS・カーネル・物理デバイスなど共有基盤の障害まで分離するものではない。

### Worker gRPC

- Worker は Unix Domain Socket 上で通常の gRPC サーバーを提供する。CLI の `frcon` と常駐 `frcon serve` は gRPC クライアントとして WorkerService を呼び出す。
- RPC のメッセージ形式には Protocol Buffers を使用する。RPC 契約は Protocol Buffers の service / message 定義を正とし、Go の RPC コードは定義から生成する。生成コードを手編集しない。
- WorkerService は `GetStatus` / `GetDetailedStatus` / `Inspect` による状態監視・診断（Initializing 中は `GetStatus` の Lifecycle Phase のみ受付）、`SpinUp` / `SpinDown` によるドライブ電源制御、Drive ごとの Cleanup 許可情報の取得・更新を提供する。Lifecycle MaintenanceRequest / Reinitialize と Recovery / Scrub の RPC はまだ定義されていない。追加時も同じ WorkerService / UDS / frcon 経路を使用し、別の制御経路を設けない。ファイルの作成・削除・内容変更など、ユーザーデータを直接操作する API は公開しない。
- Status と Inspect は用途を分けた RPC とする。簡易状態、詳細状態、完全監査の情報を一つの RPC のフラグで切り替えない。
- `frcon` は Worker 名から接続先 UDS を解決し、対象 Worker の WorkerService を呼び出す。Worker の UDS は内部 RPC 用であり、Web ブラウザから直接接続させない。
- Worker の UDS パスは必須設定 `grpc_socket_path` から Management の `GRPCSocketPath` に渡す。親ディレクトリは必要に応じて作成し、Socket は `0600` で作成する。起動時に同じパスの Socket が存在する場合は接続を試み、接続可能なら既存 Worker として起動を拒否する。接続拒否を確認できた stale Socket だけを削除して再作成する。通常ファイルやシンボリックリンクは削除しない。PID ファイルの存在だけで Worker の稼働を断定しない。

### frcon gRPC-Web / Web 認証

- `frcon serve` は Web UI 向け HTTPS エンドポイントを提供し、ブラウザからの gRPC-Web 要求を受け付けて、通常の gRPC クライアントとして WorkerService へ中継する。gRPC-Web の実装は `flexraid-worker` ではなく `frcon` に置く。
- Worker は gRPC-Web、ブラウザセッション、Web パスワード認証を実装しない。Worker が提供する通常の gRPC / WorkerService は CLI と `frcon` の双方から利用する。
- Web UI は `frcon` に接続し、Worker の UDS や gRPC サーバーへ直接接続しない。`frcon` は Worker 名を使って要求先を選択する。
- Web UI の認証はパスワードログインとサーバー側セッションで行う。パスワード設定は統合 `config.yaml` の Controller 設定に置き、平文ではなく Argon2id のパスワードハッシュを保存する。
- ログイン成功時に十分な乱数のセッション ID を発行し、HttpOnly / Secure / SameSite 属性を付けた Cookie で管理する。ログアウトと有効期限切れでセッションを無効化し、状態変更要求には CSRF 対策を行う。
- Web エンドポイントは HTTPS とする。サーバー証明書による TLS を使用するが、クライアント証明書による mTLS は必須にしない。
- 認証済み Web セッションには CLI と同じ管理操作範囲を許可する。管理 API は状態監視・診断・メンテナンスに限定し、ユーザーデータを直接操作する API は設けない。
- gRPC-Web で利用する RPC はブラウザ実装の制約を考慮する。双方向ストリーミングを前提にせず、必要な監視更新は Unary RPC の反復呼び出しを基本とする。

### 統合設定ファイルと読み込み規則

Controller と全 Worker の設定は、単一の YAML 設定ファイルにまとめる。トップレベルに `controller` と `workers` を定義し、各 Worker は `name` で識別する。Worker 名は設定ファイル内で一意でなければならない。

```yaml
version: 1

controller:
  web:
    enabled: true
    listen: "0.0.0.0:8443"
    password_hash: "$argon2id$..."
    session_lifetime: 12h

workers:
  - name: main
    socket_path: /run/flexraid/workers/main.sock
    devices:
      - wwn: "..."
      - wwn: "..."
      - wwn: "..."
      - wwn: "..."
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
      - wwn: "..."
      - wwn: "..."
      - wwn: "..."
      - wwn: "..."
```

設定ファイルの選択規則は Controller / Worker で共通とし、次の優先順位で決定する。

1. `--config <path>` が指定されている場合は、そのファイルを使用する。
2. `--config` が指定されていない場合は、まず `/etc/flexraid/config.yaml` を確認する。
3. そこにファイルが存在しない場合は、カレントディレクトリの `./config.yaml` を使用する。
4. どちらも存在しない場合は起動エラーにする。

`--config` で明示されたファイルが存在しない、または読み込めない場合はエラーとし、既定パスへフォールバックしない。相対パスはカレントディレクトリを基準に解決する。

`frcon` は統合設定ファイルから Controller 自身の Web 設定と Worker 一覧を読み込む。Worker を単独起動する場合は、起動引数で `--name <worker-name>` を必須指定し、同じ設定ファイル内から名前が一致する Worker の設定を一つだけ選択して起動する。一致する Worker がない場合や名前が重複している場合は起動エラーにする。

```sh
# Web UI 向け gRPC-Web ゲートウェイを起動
frcon serve

# 設定ファイルを明示してゲートウェイを起動
frcon serve --config ./production.yaml

# Worker を単独起動（自動選択された設定ファイルから main を選択）
flexraid --name main

# Worker を単独起動（設定ファイルを明示）
flexraid --config ./production.yaml --name main
```

### 管理コマンド体系

以下は整備するコマンド領域の一覧であり、個別引数・出力形式・終了コードは各コマンドの API 設計時に定義する。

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

- `system status`: Controller と接続可能な Worker 群の状態を確認する。
- `system start`: `frcon serve` の常駐 gRPC-Web ゲートウェイを起動する。
- `system stop`: 常駐 `frcon` だけを停止する。Worker は停止しない。
- `drive list`: 管理対象の論理ドライブを列挙する。
- `drive status <drive_name>`: 簡易ヘルスチェックを行う。
- `drive status <drive_name> --detail`: 運用監視用の詳細状態を取得する。
- `drive inspect <drive_name>`: 監査用の完全な情報を取得する。必要なストレージ走査を行う場合がある。
- `drive start <drive_name>` / `drive stop <drive_name>`: 指定論理ドライブの Worker を起動・停止する。
- `cleanup status <drive_name>`: Cleanup の実行状態・進捗を取得する。Cleanup Schedule は Status / Inspect に含め、独立した CLI コマンドは設けない。
- `cleanup policy show <drive_name>` / `cleanup policy set <drive_name> ...`: Cleanup の実行ポリシーを取得・変更する。
- `cleanup run <drive_name>`: 指定論理ドライブに対する Orchestration Cleanup を Foreground として一回実行する。Background Cleanup の候補 Queue や実行順序は変更しない。Task ID を発行せず、進捗は `cleanup status` で観測する。
- 未命名の管理操作: Lifecycle MaintenanceRequest / Reinitialize、および Recovery / Scrub の start / status / cancel は操作契約として定義するが、CLI サブコマンド名・引数・RPC method 名は未確定とする。Recovery / Scrub は事前に Maintenance へ明示遷移してから開始し、完了後も自動で Ready へ戻さない。
- 共通 `task` CLI 名前空間を設けるか、Recovery / Scrub ごとのコマンドにするかは未決定。現時点でコマンド名を先行して固定しない。
- `config show` / `config validate` / `config reload`: Controller が扱う統合設定を表示・検証・再読み込みする。

コマンド名と実行ファイル名は次のとおりとする。

- Controller の実行ファイル名は `frcon` とする。常駐ゲートウェイの起動は `frcon serve`、それ以外の管理操作は単発コマンドとして提供する。
- Worker の実行ファイル名は `flexraid` とする。論理ドライブごとに一つの `flexraid` プロセスを起動し、`frcon` を介さない独立起動も可能にする。
- `frcon` と `flexraid` はそれぞれ正式な実行ファイル名とし、長い別名やシンボリックリンクによるエイリアスを前提にしない。
- Go のコマンド配置は `cmd/frcon` と `cmd/flexraid` を基本とし、生成される実行ファイル名も各ディレクトリ名に合わせる。

### Metrics Reducer とイベント契約

イベント発行元の網羅性は API 単位ではなく、各イベント追加関数の呼び出し元（Go の関数＋呼び出し箇所）単位で管理する。全レイヤーの呼び出し箇所、旧集計経路、初期 seed、未対応の状態遷移イベントは spec/metrics-event-producer-inventory.md を正本として追跡する。同ファイルで「発行あり」となっていても、状態変更との対応・payload の正確性・Publish 時のロック状態・reducer の反映テストが確認されるまでは PASS としない。状態変更箇所に必要なイベントがない場合は、イベント契約と発行元を同ファイルへ追加してから実装する。

- Management / Orchestration / Distribution / I/O の全レイヤーの診断メトリクスは、pkg/metrics の単一 Metrics Reducer が所有・集計する。各レイヤーは事象の発生元として型付きイベントを Publish し、レイヤー内に診断用の集計状態や履歴を別途保持しない。イベント発行元は集計結果を直接変更せず、Reducer 以外が集計状態を更新しない。
- Metrics はレイヤー横断の診断集計と、Management の Status / Inspect / GetMetrics が参照する読み取り専用の最新状態ミラーの唯一の所有者とする。Device observation / Capacity / DriveControlState / BackgroundWorker / Namespace Object の詳細は、状態所有レイヤーの変更確定境界からイベント通知し、Metrics Reducer が最新値を保持する。制御判断の正本は元の状態所有レイヤーに残し、Metrics の参照値を制御判断へ逆流させない。内部では Runtime / Management / Orchestration / Distribution / I/O / Inventory など責務ごとの構造体・Map を保持してよいが、公開する集計状態・参照 snapshot・イベントキュー・Reducer は一元化する。Map は動的な識別子別保持値に、構造体は固定項目の保持値に使用する。制御状態・業務状態・永続データの正本や制御判断は Metrics に移管しない。
- 各イベントは一意なイベント ID、イベント種別、発生元、安定した source identity、および変更対象の型付き payload を持つ。操作統計はレイヤーと操作名を識別し、I/O 統計は物理ドライブと操作名を識別する。異なるレイヤー・操作・ドライブの結果を同じ集計キーに混在させない。
- 各レイヤーの操作完了、I/O 完了・失敗、読み取りエラー、Distribution の Chunk / Stripe / Version 変更、Integrity / Recovery の観測、Runtime gauge の変更、Cleanup candidate の変更は、事象の確定境界で対応するイベントを Publish する。上位操作と下位操作は別々の事象として記録し、それぞれの操作結果として集計する。
- Management 自身の公開操作の診断統計もイベントとして Publish し、Metrics Reducer が集計する。Lifecycle、Admission、Scheduler、Background dispatcher、Worker、Drive placement の制御判断に使用する状態は各制御責務を持つレイヤーが正本として保持する。一方、Status / Inspect 用の Worker 実行結果・優先度、Drive 観測・Capacity・DriveControlState は確定境界から Metrics にイベント通知し、Metrics が読み取り専用の参照状態を保持する。Metrics の参照状態を制御判断へ逆流させない。
- 診断統計の取得 API `Metrics.GetMetrics` は Metrics 層だけに配置し、Management のコマンド名を指定して必要な Reducer 領域を取得する。Orchestration / Distribution / IO はイベントを Publish するだけで、GetMetrics や診断 Snapshot API を公開しない。Management は Metrics の command snapshot を応答へ射影し、診断統計を再集計しない。物理 I/O 統計と設定上の drive_name の対応付けなど、表示用の関連付けは Management が行ってよい。
- 各レイヤー・各操作について、累積の成功数・失敗数・エラー発生回数、累積所要時間、および直近 1,000 処理の成功数・失敗数・エラー発生回数・所要時間を Reducer が保持する。直近 1,000 処理はレイヤー・操作単位で独立した固定長履歴とし、I/O は物理ドライブ別の履歴に加えて、全 Drive を一つの event 順序で扱う独立した cross-drive 履歴も保持する。Management は Drive 別 snapshot を合算しない。処理が 1,000 件未満の場合は存在する全件を対象とし、分母となる実処理数も返す。
- 読み取りエラーは発生回数とユニーク対象数を分離する。物理層では FileKey 単位で、ドライブ別・I/O 操作別にユニーク数と発生回数を記録する。同じ物理ファイルへの再試行はユニーク数を増やさず、発生回数だけを増やす。論理層では ObjectID 単位で同様に集計する。Context cancellation / deadline exceeded はデータ読み取りエラーに含めない。
- 物理ファイルの欠損状態は FileKey を識別子とする Reducer 管理の Inventory として保持し、ドライブごとに復旧可能・復旧不可能な欠損ファイルのユニーク数を集計する。読み取りエラーだけで欠損と断定せず、確認された欠損状態・復旧判定を別のイベントとして扱う。
- 論理層の Recoverable / Unrecoverable Missing は Stripe / Chunk の物理状態から論理ファイル単位で判定し、物理ファイル件数を単純合算しない。登録物理ファイル件数は Stripe 単位で保持し、Object 単位の件数と論理 Missing 分類は所属 Stripe の寄与から Reducer が差分更新する。Object の論理 Missing 分類は一つでも Unrecoverable な Stripe があれば Unrecoverable、そうでなく Recoverable な Stripe があれば Recoverable とする。
- 欠損対象リスト、ユニークエラー対象リスト、累積カウンター、直近 1,000 処理の履歴はメモリ上だけに保持する。再起動後の復元・永続化は行わず、確認済み Missing 状態は起動時のストレージ走査から推測・復元しない。起動後の通常 Read 経路で欠損が確認された時点から追跡する。
- 監視カウンターは外部の監視側が Status / Inspect 等の取得 API を定期的に呼び出して保存する。FlexRAID 自身は診断カウンターを永続化しない。詳細な個別事象の履歴が必要な場合はログを使用し、集計カウンターの代わりに無制限のイベント履歴をメモリ保持しない。
- ログには調査に必要な操作名、レイヤー、対象識別子（物理ファイル・ドライブ・Object 等、該当する範囲）、結果、エラー、および所要時間を記録する。ログは詳細履歴の参照手段であり、監視用カウンターはログを再解析して生成しない。
- Reducer の状態は同時 Publish / Apply / GetMetrics から安全にアクセスできるよう同期する。公開 API は内部 Map / slice を共有せず、整合した detached copy を返す。Reducer の排他区間はイベント適用と保持値の取得に限定し、物理 I/O・レイヤー間 API 呼び出し・ログ出力などを含めない。
- [MetricsInitialState] 起動時の各レイヤーの初期集計寄与は、一貫した初期 Snapshot から構築し、イベント適用と競合しない単一の初期化境界で Reducer に bootstrap する。初期構築完了前に GetMetrics を公開しない。Inventory の初期状態は Distribution の詳細 Stripe / Version メタデータから構築するが、実ファイルの欠損確認は行わない。Cleanup candidate の初期詳細も初期寄与に含める。
- [MetricsMutationCoverage] Metrics 対象状態の各変更は、変更種別・イベント種別・発生元・安定した source identity・payload 型・Reducer の更新責務・影響項目を定義し、変更確定境界から差分適用までを追跡可能にする。正本は spec/metrics.cue の #MetricsMutationCoverage とする。
- [MetricsIdempotency] 同一の状態変更イベントが再配送・再試行されても、そのイベントの Metrics 寄与は一度だけ反映する。イベント識別子と適用済み状態を用い、重複適用による二重計上を防ぐ。
- [MetricsAggregateIntegrity] 公開する集計値は各レイヤーから Publish された寄与を Reducer が合成した値とし、各事象の確定済み状態と一致させる。診断メトリクスは制御状態の正本にせず、制御状態から診断値を逆算して制御判断に使用しない。
- [MetricsDeltaApplication] 差分イベントは対象 source の旧寄与を新寄与で置換し、宣言された変更種別の影響項目だけを変更する。イベントの適用を一度だけ行い、削除・変更後に旧状態の寄与を残さない。初期構築と差分更新は同じ寄与・集計モデルを使用する。
- [MetricsFileInventory] Distribution の物理ファイル件数は Stripe 単位の寄与として保持し、Object 単位の件数と論理 Missing 分類は所属 Stripe の寄与から Reducer が算出・保持する。
- [MetricsInventoryMutationCoverage] 物理ファイル作成・Present / Missing に応じた削除・Read で確認した欠損・修復・Namespace Unlink の各イベントについて、型付き payload、発生元、Stripe inventory / FileKey 単位の変更項目を定義する。物理イベントは FileKey を、Unlink は ObjectID を運ぶ。物理イベントは Object 単位の Recoverable / Unrecoverable Missing 件数も更新対象とし、その唯一の所有者は Metrics Reducer とする。発生元は CUE の eventSource を正とし、変更確定境界で Metrics Publisher に登録する。イベント発生元は Inventory を直接変更せず、Inventory.Apply を呼ぶのは Metrics の単一 Reducer だけとする。Unlink は Namespace 到達可能性だけを変更し、登録物理ファイル件数・Missing 状態を変更しない。
- [MetricsStripeDelta] Stripe inventory の差分は同一 Stripe の旧寄与を新寄与へ一度だけ置換し、該当 Object の集計だけを更新する。他 Object の Stripe / Object inventory を走査しない。
- [MetricsIndependentProcessing] Metrics EventQueue は unbounded FIFO とし、Publish はイベントのキュー登録までで戻る。単一 Reducer が登録順に revision を割り当てて適用し、Reducer ロックと Queue ロックを独立させる。Close は受理済みイベントを drain して終了し、適用エラーは記録・通知する。
- [MetricsInvalidEventHandling] EventQueue が受理したイベントは共通 Reducer 境界で payload validation と状態遷移を検証する。Conflict / invalid payload / invalid transition は当該イベントだけ適用拒否し、invalid event log と単調増加カウンターへ記録する。Producer へ Reducer エラーを返さず、FIFO の後続イベント処理を継続する。Publish は nil event・context cancellation・queue closed など受付自体が成立しない場合だけ同期エラーを返す。
- [MetricsPublishOutsideSourceLock] 各発行元は状態変更の確定境界で immutable な差分 payload を確定し、状態所有ロックを解放してから Publish する。Publish 中に状態所有ロックや発行順序制御ロックを保持しない。発行順序が必要な source は、変更順と同じ順序でローカル FIFO に payload を積み、FIFO の drain と EventQueue への Publish は source lock の外で行う。Publisher の同期区間は EventQueue への enqueue に限定し、Reducer の処理完了を待たない。
- [MetricsEagerAggregateRead] `Metrics.GetMetrics` は Management command を指定し、command ごとに必要な Reducer 領域だけを取得する。GetStatus は Management Operations と Distribution の Integrity / Recovery failure counters、GetDetailedStatus は Management Operations・Distribution summary・CleanupCandidate count・Drive 別 / 全体 IO Operations・Metrics が保持する Device observation / Capacity aggregate / Logical Capacity projection / DriveControlState 参照状態、Inspect は DetailedStatus の領域に加えて CleanupCandidates・Distribution details・Metrics が保持する Namespace Object 詳細、Management.GetMetrics は Management Operations と BackgroundWorker 参照状態を取得する。Runtime metrics endpoint は Runtime aggregate と Distribution cache aggregate のみを取得する。保持済みの物理 Capacity aggregate は O(1) 取得し、Logical Capacity projection は command が指定した Drive observation のみから計算する。詳細 Map / list は応答対象の保持値だけを detached copy する。未使用領域の走査・コピー、source map の再走査、遅延評価、全 Object Lock の取得を行わない。
- [MetricsRuntimeEventContract] Namespace / queue / protected-object / warning / file-cache の Runtime state 変更は、変更成立境界で identity と変更された source facts を持つ型付き event として Publish する。Producer は Metrics contribution / aggregate / old-new delta を計算しない。Reducer が source identity ごとの prior facts を保持し、event payload を適用して集計値を差分更新する。Cleanup candidate も候補単位の source facts を event 化し、集計値や全候補一覧を Producer に作らせない。Orchestration の現行 live producer はこの契約に移行済みであり、`RuntimeContribution` は bootstrap snapshot container に限る。
- [MetricsOperationEvent] 全レイヤーの各操作完了はレイヤー・operation 名・成否・所要時間・失敗種別を持つ event として Publish する。I/O は物理 drive identity も含める。全期間の成功 / 失敗件数・所要時間と直近 1,000 件の窓は Reducer が同時に更新する。成功時は成功数のみ、失敗時は失敗数と該当 error type のみを増やし、処理時間は必ず一度だけ加算する。ただし、`Metrics.GetMetrics` は観測 API 自身による feedback loop を避けるため operation 計測対象外とし、`OperationCompleted` を Publish しない。
- [MetricsReadErrorEvent] Read の診断対象エラーは対象 ObjectID または FileKey・エラー種別・発生元を持つ event として Publish する。context cancellation / deadline exceeded は Read error 集計へ登録しない。全期間の対象別件数・ユニーク対象数と直近 1,000 件の窓は Reducer が更新する。同一対象の再発は occurrence のみを増やし、新規対象の初回発生時だけ unique 数を増やす。
- Distribution 由来の Missing は、通常 Read 経路で物理ファイルの欠損が確認された場合にだけ記録し、修復・置換のコミット時に解除する。起動時の物理ファイル列挙から Missing を推測しない。物理ファイルイベントは登録件数・Missing 件数・recoverability・Object 単位の論理欠損分類を同じ Reducer 内で更新する。Unlink は Namespace の到達可能性と Cleanup 候補だけを変更し、登録物理ファイル件数・Missing 状態・論理欠損分類を変更しない。Cleanup candidate の件数・物理サイズ・解放見込み・候補詳細は同一イベントで置換する。
- spec/check-metrics-links.sh は CUE の mutation ID と event kind が Go 実装コメント・Go テストコメントの両方に存在することを CI で照合する。このコメント照合は ID / kind の付け忘れを検出するが、AST による未注釈の state write 検出や、コメントが示す実装経路の意味的な正しさまでは保証しない。

### Status / Inspect の情報契約

- Management の公開監視 API は `GetStatus` / `GetDetailedStatus` / `Inspect` の3種類に分ける。これらはそれぞれ簡易ヘルスチェック、運用監視 snapshot、完全監査 snapshot であり、一つの API のフラグで用途を切り替えない。
- `GetStatus` は Lifecycle Phase を常に返す。Initializing 中はこの Phase のみを返し、下位レイヤーの状態・メトリクス・初期化途中の情報を取得しない。その他の Phase では、下位レイヤーの情報を取得できない場合も RPC 自体は成功させ、取得できた情報だけを返す。各情報の取得可否と理由を明示し、未取得値をゼロや正常値として偽装しない。Lifecycle とメモリ上の累積異常カウンターを用いる低コストな要約とし、物理デバイス照会・容量照会・ストレージ全走査を行わない。
- `GetDetailedStatus` は Lifecycle Phase を必ず返し、Metrics Reducer から取得した Distribution / I/O の command snapshot と、Metrics がイベントで保持する I/O デバイス識別・物理容量・DriveControlState 参照情報と、保持済み Drive Capacity から算出した論理空き容量を取得できた範囲で drive_name / WWN ごとに返す。レイヤー未初期化・取得失敗は項目単位の unavailable / error とし、他項目の情報を捨てない。I/O の Drive 順序は設定ドライブ順と一致させ、Distribution が設定されている場合は件数不一致を初期化時に拒否する。 I/O の全 Drive 集計は Metrics Reducer が各 Drive の operation fact 受理時に保持値を更新し、Management はその aggregate snapshot を応答へ射影する。Management で Drive 別 I/O snapshot を加算してはならない。
- `Inspect` は Lifecycle Phase を必ず返し、詳細監視に加えて取得可能な Distribution の物理 Object / Stripe / Version / Chunk 情報と Metrics Reducer が保持する論理 Namespace / Object / 初期化警告を含める。未初期化・取得失敗の項目は理由を明示し、取得可能な情報は返す。詳細状態 API の単なる別名にしない。
- 物理情報の取得失敗は項目ごとに取得不能として返し、他ドライブの情報を捨てない。値を推測で埋めず、取得元・最終取得時刻を明示する。監視・監査のためだけに standby デバイスを SpinUp しない。 詳細状態は取得できた I/O の物理操作統計・物理容量のドライブ別内訳と全体集計、Management Background dispatcher による Orchestration Cleanup 稼働状態、Drive ごとの Cleanup 許可設定、Metrics がイベント保持した Drive Capacity から算出する現在の論理空き容量も含める。Cleanup 候補件数・物理ファイルサイズ・DeleteOldVersion の物理解放見込みは Orchestration の分類結果と Distribution の物理配置 Snapshot から算出する。PreserveAbnormal は解放見込みに含めない。サイズは I/O の走査結果または書き込み時に取得した物理ファイル長であり、ファイルシステムの実割当ブロック数や論理容量の増加量とは区別する。物理デバイス属性など未実装・未取得の情報はゼロや推測値で代用しない。

- `status` の通常表示は、Lifecycle、Worker の生存、Controller との接続、物理ドライブの基本的な到達可能性などから、論理ドライブ全体の正常性を簡潔に判定する。高コストな全ストレージ走査を実行しない。
- `status --detail` は運用監視用 snapshot とする。論理ドライブ全体の集計値に加え、各物理ドライブを識別できる独立した要素として返す。I/O・整合性・容量について、ドライブ別に観測可能な値は全体値とドライブ別値の両方を返す。
- `status --detail` の物理ドライブ情報には、WWN、デバイスパス、モデル、シリアル、接続方式、物理容量、ファイルシステム、mountpoint、Storage Root、生存・接続状態、電源状態、I/O エラー、最終アクセス時刻などを含める。起動時から変化しない情報は Ready 前に取得した snapshot を使用し、稼働中に変化する情報は次の更新規則に従う。I/O 回数・転送量・レイテンシ・I/O エラー・最終アクセス時刻などの実績値は、読み込み・書き込みなど実際の I/O のたびに、対象物理ドライブと全体集計の両方を Reducer が更新する。Management は Drive 別値を合算しない。Device / Capacity / DriveControlState の参照 snapshot は IO / Management の確定境界から Metrics へイベント通知し、Status / Inspect は Metrics の保持値だけを参照する。物理デバイスの接続・電源状態など OS が提供する低コストな状態値は、IO の observation refresh で更新し、変更後の値をイベント通知する。Status / Inspect の read path からデバイス照会を発生させない。照会コストが高い値は個別の更新間隔を定め、その間はキャッシュを返す。更新間隔・最終取得時刻・取得元を明示し、古い値を最新値として扱わない。取得できない値は不明として表現し、推測で補完しない。
- 物理デバイス情報の取得は I/O が担当し、取得・更新後の参照値を Metrics へイベント通知する。起動後に変化しない識別・構成情報（WWN、デバイスパス、モデル、シリアル、接続方式、物理容量など）は、Initialization 中、Lifecycle が Ready へ遷移する前に取得して snapshot として保持する。取得にデバイスの起動が必要な項目は、Initialization 中の通常の SpinUp 処理と連携して取得する。監視値の定期更新では別途 SpinUp せず、通常 I/O による稼働機会を利用する。OS の非侵襲的な情報源から取得できる項目は、不要な SpinUp を行わず取得する。起動時に取得できなかった値は推測で補完せず、取得不能または未取得として理由を保持する。稼働中の更新規則は情報の性質と取得コストに応じて分ける。I/O 回数・転送量・レイテンシ・I/O エラー・最終アクセス時刻など実際の操作で得られる実績値は、読み込み・書き込みなど I/O 経由の各物理操作の完了時に対象物理ドライブ別および全体集計を更新する。OS の sysfs 等から低コストかつ非侵襲的に取得できる値は IO の observation refresh で取得し、変更後の値を Metrics へイベント通知する。Status / Inspect の read path から再取得しない。ドライブが稼働中でなければ取得できない値は、通常の物理 I/O でドライブが稼働した機会に、前回取得から 1 分以上経過していれば I/O の監視ループが更新する。電源状態を先に問い合わせて稼働可否を判定する方式にはせず、監視だけを目的に Standby 中のデバイスへアクセスして SpinUp させない。取得元・最終取得時刻・更新間隔・取得状態を保持し、古い値を最新値として扱わない。
- 物理ドライブの生存状態は、Worker の生存状態や論理ドライブの Lifecycle と別に表現する。少なくとも OS からのデバイス認識状態と、最後に確認できた I/O 成否を区別し、単なるデバイスノードの存在だけで物理媒体の正常動作を断定しない。Standby 中など現在の応答性を確認できない場合は、最終確認時刻とともに Unknown / LastKnown として返す。物理デバイス単位の状態を全体の単一状態に潰さない。
- Cleanup 対象は Deprecated Versions / Abnormal Data / Deleted Logical Objects など対象種別ごとに件数とサイズを返す。物理ドライブ別に算出できる対象サイズもドライブごとに返す。
- 容量は物理容量・物理使用量・物理空き容量と、冗長化・配置制約を反映した論理使用量・現在の残論理空き容量を区別する。Cleanup による物理解放見込みと、Cleanup 後に見込まれる残論理空き容量も別項目とする。
- 整合性・I/O 統計は、全体集計に加えて物理ドライブ別の内訳を返す。Stripe の復旧可能性など複数ドライブにまたがる判定は論理ドライブ全体の値として扱い、ドライブ別の欠損・エラー状況と混同しない。
- `inspect` は監査用の完全な snapshot とする。構成・デバイス識別情報・Namespace / Object / Stripe / Version / Chunk の監査情報、Cleanup 候補の詳細とサイズ、容量見積もり、統計および取得時刻を含める。全走査が必要な情報は走査結果であることと実施時刻を明示し、未実施の値をゼロとして扱わない。
- Cleanup Schedule は `status --detail` の Cleanup 情報内に、Cleanup の状態・Policy などと同列の情報項目として含める。`inspect` にも監査情報として含める。独立した公開関数・RPC・CLI コマンドは設けず、Status / Inspect の各応答に含める。スケジュールの設定・変更・無効化機能は別途要件が確定するまで追加しない。
- Controller API / Worker API の RPC 名や Response 型は、上記の用途を混同しないよう Status と Inspect を別操作として定義する。

## Metrics GetMetrics command contract

- 診断 Reducer の command snapshot API `EventQueue.GetMetrics(MetricsQuery)` は `pkg/metrics` にだけ配置する。Management の公開監視 API はこれを呼び出し、Orchestration / Distribution / IO の GetMetrics を呼ばない。下位レイヤーは変更成立時の型付きイベント Publish のみを担う。
- Snapshot 範囲は Management command ごとに固定する。`GetMetrics`: Management Operations のみ。`GetStatus`: Management Operations と Distribution Integrity / RecoveryFailure counters。`GetDetailedStatus`: Management Operations、Distribution summary、Runtime CleanupCandidateCount、設定済み Drive の IO Operations、全 Drive IO aggregate。`Inspect`: DetailedStatus の範囲に加えて CleanupCandidates と Distribution details。Runtime metrics endpoint: Runtime aggregate と Distribution cache aggregate のみ。
- `GetStatus` は Distribution summary map / chunk / operation map を取得しない。`GetDetailedStatus` は CleanupCandidates の一覧・Distribution details・ReadErrors を取得しない。`Inspect` 以外のコマンドは詳細 identity list を取得しない。
- Metrics command snapshot は必要領域の detached copy を返し、source map や他領域を走査しない。Context cancellation は取得前・取得完了後に確認する。

## Metrics Event Catalog (required design contract)

### 実装進捗チェックポイント（2026-12-28）

- [x] Producer / Reducer の責務境界を明文化。Producer は mutation owner が保持する identity と source facts のみを immutable event にして渡し、集計・差分・分類計算は Reducer が行う。
- [x] Distribution の旧 `captureObjectMetricsLocked` / `DistributionStripeContributionChanged` whole-Object 再集計経路を削除。
- [x] Distribution の Version metadata / membership、Chunk membership、Missing / Restored、Version classification、current Stripe selection / corruption source fact を型付き event と Reducer retained state に接続。Recoverable / Unrecoverable / Corrupted の Stripe 集計は Reducer が Version fact との結合から導出。
- [x] Distribution の Object / Stripe reference union、detail projection、bootstrap seed、publisher 接続前 IntegrityError 保留を Reducer 経路へ接続。
- [x] Physical file removal の状態を mutation boundary で capture。Publish helper 内の sibling Version chunk scan を削除。
- [x] Distribution の集計・detail テスト、全 Go test、CUE suite、metrics traceability check を実行。
- [x] Distribution の catalogued Operation / Chunk / Recovery / Integrity event を exactly-once 監査。Operation 13 wrapper・Chunk 8 callsite・Recovery 4 outcome・Integrity 12 observation。Chunk / Recovery / Runtime Integrity は pending FIFO に enqueue し、Stripe / Version lock 全解放後に Publish。New 初期 Integrity 8 branch は publisher 接続まで個別 fact event として pending FIFO に保持。
- [x] Orchestration WritebackQueue を QueueEntryID identity event へ移行。各 enqueue occurrence は ObjectID が重複しても独立 ID を持ち、dequeue はその ID を除去、retry は新しい ID で FIFO tail に追加。
- [x] Orchestration `putObject` / `deleteObject` / `putHeader` / `deleteHeader` を ObjectID membership fact event に移行。Object map と Header map は独立した Reducer identity set を持ち、追加・削除・置換・重複・未登録削除を区別する。
- [x] Orchestration bootstrap で Object map / Header map の ObjectID 集合を別々に seed し、snapshot 完全性と identity uniqueness を検証し、件数は Reducer が identity から導出。mutation owner map lock 下で event を FIFO queue に enqueue し、Publish / reducer 処理は map lock 解放後に実行。
- [x] Object / Header の重複追加・置換・重複削除・相互独立性、および Producer が membership transition のみ発行することをテスト。旧 namespace aggregate producer を撤去。
- [x] Namespace / Header の fact event 契約を CUE の domain event catalog に追加。
- [x] Directory entry を `ParentID + Name + ObjectID + ObjectKind + Present` fact event に移行。Reducer は ParentID ごとの Name index を保持し、同一 slot の重複追加・未登録削除は no-op、異なる identity の slot 上書きは conflict とする。
- [x] Create / Mkdir / Symlink / Link / Unlink(File / Symlink / HardLink) / Rmdir / Rename(Directory / Symlink direct move, File / HardLink link+unlink) / Rename destination replacement の全 `children` mutation site を突合し、各 remove/add branch から fact event を enqueue。
- [x] Bootstrap は全 Object の shared lock を取得して Namespace snapshot cut を確定し、Directory entry identity を seed。snapshot 中の mutation は pending FIFO に残し、Object lock group 解放後にのみ Publish する。Reducer が bootstrap identity 件数から DirectoryEntryCount を導出し、Producer は件数を計算しない。
- [x] Directory entry の duplicate / conflicting slot / absent remove / bootstrap seed / concurrent parent mutation / Publish outside parent lock / Rename replacement のテストと CUE event fixture を追加。旧 `DirectoryEntryContributionChanged` と `MutationDirectoryEntryAddedRemoved` の Go 実装・Reducer patch を削除。 Traceability: 16 mutations / 28 event kinds.
- [x] Orchestration Object / Header / Directory entry 移行の検証: `go test ./...`、focused race / concurrency tests、CUE 289 fixtures、Metrics traceability、gofmt / diff check を実行。FUSE/gRPC 実マウント統合は `/dev/fuse` がないため未実施。
- [x] SymlinkTargetBytes を `OrchestrationSymlinkTargetChanged{ObjectID, TargetBytes, Present}` に移行。Reducer は ObjectID ごとの target length を保持し、追加・置換・削除の集計を差分更新。削除 Producer は旧 length を計算・送信しない。
- [x] Bootstrap は all-Object shared-lock snapshot から loaded Symlink targets を seed し、Namespace Object map / Header index にない target identity を拒否。NamespaceObjectCount / HeaderIndexEntries / DirectoryEntryCount / SymlinkTargetBytes も初期 identity facts から導出し、Producer numeric source values を使わない。
- [x] Symlink duplicate / same-length replay / target-length replacement / absent remove / bootstrap seed / seeded unlink、Publish after owner lock release、および CUE create/remove payload validation を追加。旧 `SymlinkTargetContributionChanged` と `captureInitialRuntimeMetricsLocked` の target length 合計走査を削除。Traceability: 16 mutations / 29 event kinds; CUE 292 fixtures。
- [x] ProtectedObject を `OrchestrationProtectedObjectChanged{ObjectID, Present}` に移行。Reducer は ObjectID identity set を保持し、追加・重複・解除・未登録解除を差分更新。現行 Orchestration には稼働中の解除 producer がないことを確認し、Present=false は将来用として reducer の membership removal / absent no-op を検証。
- [x] InitializationWarning を `OrchestrationInitializationWarningChanged{ObjectID, Reason, Present}` に移行。identity は ObjectID + reason。完全一致の重複のみ no-op、同一 Object の別 reason は別 warning。現行 Orchestration には稼働中の解消 producer がないことを確認。
- [x] Bootstrap は ProtectedObjectsMap と warnings slice を各 owner lock 下で snapshot し、Namespace identity facts として seed。Reducer は Object map / Header index 所属、duplicate identity、warning reason、Producer numeric count のゼロを検証し、件数を identity から導出。
- [x] ProtectedObject / InitializationWarning の duplicate / distinct reason / reducer removal / unknown Object conflict / bootstrap seed / Publish outside owner lock テスト、CUE の duplicate ProtectedObject / duplicate warning / missing Header / numeric contribution / empty reason rejection を追加。旧 numeric contribution event / reducer patch を削除。Traceability: 16 mutations / 31 event kinds; CUE 297 fixtures。
- [x] DeletionQueue を `OrchestrationDeletionQueueEntryChanged{ObjectID, Present}` に移行。DeletionQueue は ObjectID set であり、重複 enqueue / 未登録 remove は no-op。Reducer が ObjectID membership から件数を差分導出し、Namespace に存在しない Object の enqueue は conflict。
- [x] Bootstrap は DeletionQueueMap を専用 lock 下で snapshot し、`deletion-queue` source の `DeletionQueueObjectIDs` として seed。Fallback publisher も同じ identity facts を seed。Producer numeric count と旧 `DeletionQueueContributionChanged` / MutationID patch は削除。
- [x] DeletionQueue duplicate add / absent remove / bootstrap seed / unknown Object / duplicate or wrong-source bootstrap identity / numeric contribution rejection / Publish outside owner lock を検証。CUE は identity event payload と空 ObjectID rejection、aggregate source ownership / membership を定義。Traceability: 16 mutations / 32 event kinds; CUE 298 fixtures。
- [x] WritebackQueue を `OrchestrationWritebackQueueEntryChanged{QueueEntryID, ObjectID, Present}` に移行。QueueEntryID は Orchestration layer 内の単調増加 ID。重複 ObjectID は別 occurrence として保持し、dequeue は exact ID を削除、retry は新 ID で FIFO tail に enqueue。
- [x] Reducer は QueueEntryID -> ObjectID を保持。duplicate add / absent remove は no-op、同一 QueueEntryID の異なる ObjectID は conflict。stale Object の通知は Queue の実際の lifecycle に合わせて許容し、Namespace membership へ誤って結合しない。
- [x] Bootstrap は writebackQueueMu 下で FIFO entry identities を snapshot し、`writeback-queue` source と fallback publisher の両方から seed。Producer numeric count / 旧 WritebackQueueContributionChanged を削除。
- [x] FIFO duplicate ObjectID / monotonic QueueEntryID / dequeue / retry new ID / stale notification / duplicate bootstrap ID / zero ID / wrong source / numeric contribution / Publish outside queue・file・Object locks を検証。CUE で QueueEntryID > 0、identity-derived aggregate、duplicate bootstrap ID rejection を追加。Traceability: 16 mutations / 33 event kinds; CUE 300 fixtures。
- [x] EventQueue 共通 invalid-event handling を実装。payload validation / reducer conflict は Publish で Producer に返さず、Reducer worker で log・InvalidEventCount 加算・当該イベント拒否を行い、後続 FIFO event を継続する。invalid payload と状態 Conflict の後に正常イベントが適用されることをテスト。
- [x] `StripeCacheEntries` / `StripeCacheDataBytes` を `(ObjectID, StripeID)` の `OrchestrationStripeCacheEntryChanged` identity fact に移行。Producer-side aggregate counters と aggregate bootstrap seed を撤去し、Reducer が identity map から件数 / byte 数を導出。Read-through / Write / Truncate / SetAttr / Evict の共通 map mutation 境界、Object removal cascade、per-Object revision の逆順適用をテスト。Publish は Object lock group 解放後。
- [x] `ZeroStripeRangeCount` を `OrchestrationZeroStripeRangeChanged{ObjectID, Range{Start,End}, Present}` の range identity add/remove event に移行。Reducer は Object ごとの range identity set を保持して件数を差分更新し、重複追加・未登録削除は no-op、Object membership removal 時は所属 range を同時に解放する。Write の stripe materialization は commit 後に対象 range の remove と split 後の add facts を発行する。resize / truncate / SetAttr / persistence clear の range-set replacement は、変更成立境界で旧 range identity の remove と新 range identity の add を明示的に発行し、Producer で旧・新 set の差分 map / sort を計算しない。同一 range 列への no-op replacement は event を発行しない。owner lock 解放後に Publish。bootstrap は all-Object shared-lock snapshot から range identities を seed し、reconnect 時も最新 file state を再取得。通常の Read / Write / GetMetrics で range 全体を再走査して件数置換する経路を撤去。検証: reducer bootstrap / add / remove / duplicate / split / Object removal / unknown-Object bootstrap rejection、実 Write の stripe materialization、producer Publish 時の File / Stripe Cache / Object lock 解放、CUE payload / boundary validation。Traceability: 16 mutations / 36 event kinds; CUE fixtures は検証結果に合わせて更新。
- [x] `StripeCacheLockEntries` を `(ObjectID, StripeID)` の `OrchestrationStripeCacheLockChanged` identity fact に移行。lock-set mutex 内で revision を採番し、fact は Object lock group batch に capture、FIFO enqueue / dispatch は group unlock 後。callback 到着順が逆転しても Reducer は stale revision を無視し、Object removal 後の遅延 fact は no-op。複数 holder / waiter の同一 lock identity は最初の acquire / 最後の release のみを発行。bootstrap は identity / revision snapshot。
- [x] CleanupCandidate を `OrchestrationCleanupCandidateFileChanged{FileKey, DriveIndex, Method, SizeBytes, Present, Revision}` の FileKey identity facts に移行。Producer queue は FileKey / DriveIndex / Method identity と ObjectID reverse index を保持し、変更 Object のみを照合する。Reducer は FileKey identity set、Object reverse index、(DriveIndex, Method) group index、per-FileKey revision を保持し、件数・bytes・reclaimable bytes を差分導出。duplicate / absent / stale revision は no-op、Object removal は所属 candidate identity を解放。Cleanup 完了は snapshot revision が現行 revision と一致する場合だけ削除し、並行更新後の stale completion を無視する。Directory parent Header timestamp 更新も候補再照合境界に接続。通常更新の計算量は対象 Object の physical Version 数 V、Stripe 数 S、旧・新候補数 C_old/C_new に対して O(V + S log S + C_old + C_new)、一候補の reducer 更新は平均 O(1)、Object removal は O(C_object)。Bootstrap は全 Object / Version を一度走査し候補 identity を整列する明示的例外。通常 Cleanup の全 Object rebuild は撤去。検証: FileKey add/remove/size replacement/duplicate/absent/stale revision/group projection/Object removal/unknown Object/bootstrap duplicate、Directory Header 更新、SetAttr 実経路、Read repair flag、stale Cleanup completion、CUE identity/revision/boundary。
- [x] ProtectedObject / InitializationWarning の全 mutation site を repo 全体で突合。ProtectedObject は初期 state 構築時の追加と `addProtected`、InitializationWarning は `addInitializationWarning` の append のみ。稼働中の解除・解消 producer は存在しないことを確認し、架空の解除 branch は追加しない。
- [x] IO / Management / Orchestration の全 public operation wrapper と ReadError producer の success/error/early-return exactly-once 監査。Orchestration は completion defer を lock acquisition より前に登録し、owner Object lock 解放後に Publish。ReadError は pending FIFO queue に enqueue し、active Object lock group 解放後に dispatch。IO の nil Context panic による誤成功計上を error return に修正。検証: IO 全7 operation の nil-context / error completion、Orchestration success / early error exactly-once、Operation / ReadError Publish 時の Object lock 解放、ReadError cancellation / deadline 除外。
- [x] Orchestration RuntimeMemory の全 live mutation を source identity facts に移行。`RuntimeContributionEvent` / `updateRuntimeSource` は撤去し、`RuntimeContribution` は bootstrap container のみとした。Stripe Cache entry は `(ObjectID, StripeID)` / size / Present / revision、Stripe Cache lock は `(ObjectID, StripeID)` / Present / lock-set revision を発行し、件数・byte 数は Reducer の identity map から導出する。lock-set revision は owner mutex 内で採番し、fact は Object lock group batch に capture して group unlock 後に FIFO enqueue。standalone callback の順逆転と Object 削除後の遅延 lock fact をテスト。bootstrap seed / Object removal cascade / stale revision / CUE 316 fixtures / Go focused tests / traceability 16 mutations・36 event kinds を検証。
- [x] Distribution の Version / Stripe / Orphan / Cache state-fact producer mutation-site 網羅監査。`New` / `SetMetricsPublisher` seed、`writeStripeLocked`、read / repair、cleanup / physical delete、selection / commit、Object delete、Stripe lock first/final reference の source mutation を全件突合。最終 Stripe 削除時の空 `d.objects` 残存と ObjectIndexChanged(false) 欠落を修正。Publisher attach 時の non-nil Current / Version cache residency seed を追加し、nil payload の cache removal event を抑止。Orphan の runtime add と Cache payload の runtime insert は現行 source mutation がないことを確認し、未存在 producer を追加しない。検証: last-Stripe deletion reducer/source-map regression、pre-attach cache seed + eviction、orphan seed/removal、Version/Chunk/Missing/classification/selection、CUE / traceability。
- [x] Metrics 残存構造を最終監査。Orchestration / Distribution の pending FIFO は owner lock 解放後の Publish と FIFO 順序維持に必要なため保持。`stripeCacheLockEntryCount` はテスト専用ファイルへ移動し、Management のテスト専用 `metricsInventory` 保持を削除して EventQueue snapshot 経由へ統一。Orchestration の source ID / CleanupCandidate identity / snapshot-complete flag は bootstrap 専用 `runtimeMetricsBootstrap` に分離し、通常イベント FIFO と区別。


このチェックポイントは Distribution と Orchestration の完了範囲および残件を分離する。Distribution の catalogued state-fact producer と Operation / Chunk / Recovery / Integrity、および Orchestration Runtime fact producer の mutation-site / payload / reducer / test 突合は完了。全体の最終検証（CI workflow、FUSE 実マウント、Endurance 等）は別途実行結果を記録し、未実施項目を完了扱いしない。


この一覧は `GetMetrics` が公開する全診断メトリクスを、Reducer が保持・更新するために必要なイベントへ完全対応付けるための開発ゲートである。依存関係の正本グラフは `spec/metrics-dependency-graph.md` とし、各 API leaf field から Reducer state / Apply handler / Event kind・payload / 全 mutation producer / bootstrap seed / API projection / semantic test までを辿れる状態にする。イベント発行実装・Reducer実装・GetMetrics接続の各工程は、このグラフの未接続 edge を順に閉じる。

グラフ上の `GAP` は未実装・未特定を意味し、既存の似たイベントや全体置換イベントで接続済みとみなしてはならない。追加・削除・置換・欠損・復旧・分類遷移・選択遷移は異なる事実として表現する。各 leaf field の経路が閉じるまで、その Metrics をイベント駆動へ移行済みと扱わない。

- メトリクスのために Object / Stripe / Version / Chunk / Orphan 等の現在状態を走査して集計済み置換値を作る関数を、イベント生成方式として設けてはならない。`captureObjectMetricsLocked` 型の全体再集計は通常経路から完全撤去する。
- イベントは状態遷移の事実を表す。イベントのペイロードは、変更した識別対象と変更内容だけを含める。Reducer は対象の直前状態を保持し、イベントを適用して保持状態と集計値を更新する。
- Producer は状態変更の所有関数・分岐であり、変更境界で既に保持している source facts を immutable payload に capture して Publish する。Producer に全件走査、Metrics 集計、旧値との差分計算、分類再計算をさせない。Reducer が retained prior state と event payload からそれらを導出する。
- Producer payload は Reducer が owner を再参照せず更新できる identity と必要な変更後 source values を含める。pointer / map / slice は immutable copy とし、owner lock 下で capture した後、owner lock を解放してから Publish する。
- Reducer は identity map / set、親子参照数、per-Object / per-Stripe / per-Version の部分集計、逆引き index、bounded window 等を必要に応じてメモ化し、変更対象と影響を受ける親集計だけを差分更新する。runtime event ごとの全 Object / Stripe / Version scan と GetMetrics ごとの全件再集計を禁止する。
- イベントの発行境界は、実際の状態を変更する所有レイヤーの mutation site とする。ペイロードに必要な値はその境界で取得し、所有レイヤーのロックを解放してから Publish する。
- 以下のイベント名は要求する論理イベント名である。既存イベント型が全ての要件を満たすことを意味しない。既存の `distribution-cache-contribution-replaced` / `distribution-stripe-summary-contribution-replaced` のような Object 全体置換イベントは、以下の粒度のイベントへ置き換える。
- 1イベントが複数メトリクスを更新してよい。ただし、一覧の各メトリクスが少なくとも一つのイベントに対応し、イベントから更新される全メトリクスが明示されていなければならない。

### A. Orchestration が Publish する Runtime / missing-file / detail / operation facts

| GetMetrics field | Required event | Required payload | Emit when |
|---|---|---|---|
| `RuntimeMemory.NamespaceObjectCount` | `NamespaceObjectMembershipChanged` | `ObjectID`, `present` | Namespace Object が追加・除去されたとき |
| `RuntimeMemory.HeaderIndexEntries` | `HeaderIndexEntryChanged` | `ObjectID`, `present` | Header index entry が追加・除去されたとき |
| `RuntimeMemory.DirectoryEntryCount` | `DirectoryEntryChanged` | `ParentObjectID`, `EntryObjectID`, `present` | Directory entry が追加・除去されたとき。Rename は移動元削除と移動先追加を表す |
| `RuntimeMemory.StripeCacheEntries` / `StripeCacheDataBytes` | `OrchestrationStripeCacheEntryChanged` | `(ObjectID, StripeID)`, `SizeBytes`, `Present`, Object 内で単調増加する `Revision` | Stripe Cache map の追加・置換・削除が成立した時点。Producer は map の identity fact だけを発行し、件数・byte 数は Reducer が保持する map から導出。Publish は Object lock 解放後 |
| `RuntimeMemory.StripeCacheLockEntries` | `OrchestrationStripeCacheLockChanged` | `(ObjectID, StripeID)`, `Present`, lock-set 内で単調増加する `Revision` | Stripe lock identity の最初の acquire / 最後の release。revision は lock-set mutex 内で確定し、event enqueue は mutex 解放後。Reducer は revision が古い逆順到着を無視 |
| `RuntimeMemory.ZeroStripeRangeCount` | `OrchestrationZeroStripeRangeChanged` | `ObjectID`, `Range{Start,End}`, `Present` | range identity が追加・除去されたとき。Reducer は Object ごとの identity set から件数を導出。Object removal は所属 range identity も解放 |
| `RuntimeMemory.SymlinkTargetBytes` | `OrchestrationSymlinkTargetChanged` | `ObjectID`, `TargetBytes` (Present=true のとき), `Present` | Symlink target の作成・削除時。Reducer が prior length から差分を導出し、Producer は削除時に旧 byte 数を送らない |
| `RuntimeMemory.DeletionQueueEntries` | `OrchestrationDeletionQueueEntryChanged` | `ObjectID`, `Present` | `enqueueDeletion` / `removeDeletion` の membership transition 時。重複 enqueue / absent remove は no-op |
| `RuntimeMemory.CleanupCandidateCount` / FileCount / FileBytes / ReclaimableBytes; `CleanupCandidates[]` | `OrchestrationCleanupCandidateFileChanged` | `FileKey`, `DriveIndex`, `Method`, Present のときの `SizeBytes`, `Revision`, `Present` | 物理 candidate FileKey の追加・削除・size replacement 時。Reducer が group index を更新し、Producer は group 集計値を送らない |
| `RuntimeMemory.WritebackQueueEntries` | `OrchestrationWritebackQueueEntryChanged` | `QueueEntryID`, `ObjectID`, `Present` | enqueue occurrence ごとに追加、dequeue で exact ID を除去、retry は新 ID で追加 |
| `RuntimeMemory.ProtectedObjectEntries` | `OrchestrationProtectedObjectChanged` | `ObjectID`, `Present` | `addProtected` の新規追加時。現行 runtime lifecycle に解除 producer はない |
| `RuntimeMemory.InitializationWarnings` | `OrchestrationInitializationWarningChanged` | `ObjectID`, `Reason`, `Present` | `addInitializationWarning` の新規 identity 追加時。現行 runtime lifecycle に解消 producer はない |
| `RuntimeMemory.RecoverableMissingFiles` | `PhysicalFileMissingClassificationChanged` | `FileKey`, `DriveID`/`DriveIndex`, old/new classification (`unknown`, `recoverable`, `unrecoverable`, `present`, `removed`) | 物理 FileKey の欠損・復旧・削除、または recoverability の変化時 |
| `RuntimeMemory.UnrecoverableMissingFiles` | `PhysicalFileMissingClassificationChanged` | 同上 | 同上 |
| `RecoverableMissingFileCount` | `PhysicalFileMissingClassificationChanged` | 同上 | 同上 |
| `UnrecoverableMissingFileCount` | `PhysicalFileMissingClassificationChanged` | 同上 | 同上 |
| `Operations[name].SuccessCount` / `FailureCount` / `TotalDuration` / `Recent.{ProcessedCount,SuccessCount,FailureCount,TotalDuration,MaxDuration,ErrorTypes}` | `OperationCompleted` | `OperationName`, `Duration`, `Success`, `ErrorType` | Orchestration operation 完了時。直近窓の extrema と ErrorTypes は Reducer が更新 |
| `ReadErrors.OccurrenceCount` / `UniqueObjectCount` / `ByObject[].{ObjectID,OccurrenceCount}` / `Recent.{OccurrenceCount,UniqueObjectCount,ErrorTypes}` | `ReadErrorObserved` | `ObjectID`, `ErrorType`, `OccurrenceDelta` (通常 1) | 読み込み失敗をエラー種別まで分類した時。cancel/deadline は除外 |

### B. Distribution が Publish する CacheMemory / Stripes / detail / chunk / operation facts

| GetMetrics field | Required event | Required payload | Emit when |
|---|---|---|---|
| `CacheMemory.ObjectIndexEntries` | `DistributionObjectIndexChanged` | `ObjectID`, `Present` | `d.objects` の Object key が作成・削除されたとき。最終 Current Stripe 削除時は空 map を残さず key も削除する |
| `CacheMemory.StripeIndexEntries` | `DistributionCurrentStripeChanged` | `ObjectID`, `StripeID`, `Present` | `d.objects[ObjectID]` の current Stripe entry が作成・削除されたとき |
| `CacheMemory.VersionIndexEntries` | `DistributionVersionMembershipChanged` | `ObjectID`, `StripeID`, `Version`, `Present` | `d.versions` の Version record が作成・削除されたとき。起動時は全 Version record を seed |
| `CacheMemory.OrphanChunkEntries`, `Stripes.OrphanChunkCount`, `OrphanChunks[]`, `OrphanChunksByDrive[]` | `DistributionOrphanChanged` | `FileKey`, `DriveIndex`, `Present` | 起動時の orphan inventory seed、および orphan map entry の追加・除去時。Reducer は FileKey/Drive の組を保持し、Drive 別 count と両 aggregate を差分更新。Object detail は保持 orphan record から返す |
| `CacheMemory.StripeLockEntries` | `DistributionStripeLockCountChanged` | `ObjectID`, absolute active lock `count` | Object の最初の Stripe lock acquire と最後の release 時 |
| `CacheMemory.CachedChunkCount` / `CachedChunkBytes` | `DistributionChunkCacheResidencyChanged` | `ObjectID`, `StripeID`, `Version`, `ChunkIndex`, `Source` (`current` / `version`), `ByteLength`, `Present` | Publisher bootstrap は既存 non-nil payload を seed。Evict / physical removal は resident payload のみ removal event。現行 production path に shared map payload insertion はない |
| `Stripes.ObjectCount` | `DistributionObjectIndexChanged` / `DistributionVersionMembershipChanged` / `DistributionOrphanChanged` | 各 event の ObjectID を含む source membership fact | current Object key、最初/最後の Version record、最初/最後の orphan location の transition。Reducer は source reference count を持ち union の 0↔1 のみ集計 |
| `Stripes.StripeCount` | `DistributionCurrentStripeChanged` / `DistributionVersionMembershipChanged` / `DistributionOrphanChanged` | 各 event の ObjectID/StripeID を含む source membership fact | current Stripe entry、最初/最後の Version record、最初/最後の orphan location の transition。Reducer は source reference count を持ち union の 0↔1 のみ集計 |
| `Stripes.RecoverableStripeCount` | `DistributionStripeStateChanged` | `ObjectID`, `StripeID`, `Version`, `Present`, Stripe-owned `Corrupted` fact | current Stripe の選択・解除、Stripe 自身の corruption set/clear 時。Recoverable は Reducer が Version identity fact と結合して導出 |
| `Stripes.UnrecoverableStripeCount` | `DistributionStripeStateChanged` | 同上 | 同上 |
| `Stripes.CorruptedStripeCount` | `DistributionStripeStateChanged` | 同上 | 同上 |
| `Stripes.RecoverableVersionCount` | `DistributionVersionStateChanged` / `DistributionVersionClassificationChanged` | VersionState: Layout, ChunkSize, ExpectedChunkCount, Invalid, Recoverable, Present。Classification: Invalid, Recoverable | Version 作成・削除・分類変更時。Incomplete は retained chunk/missing identity から Reducer が導出 |
| `Stripes.UnrecoverableVersionCount` | `DistributionVersionStateChanged` / `DistributionVersionClassificationChanged` | 同上 | 同上 |
| `Stripes.IncompleteVersionCount` | `DistributionVersionStateChanged` / `DistributionVersionChunkChanged` / `DistributionVersionMissingChanged` | Version identity と chunk/missing identity facts | expected/present/missing の retained state が変わった時。Reducer が Incomplete を導出 |
| `Stripes.MissingChunkCount` | `DistributionVersionMissingChanged` | `ObjectID`, `StripeID`, `Version`, `ChunkIndex`, `Missing` | Version の missing map 追加・除去時 |
| `Stripes.OrphanChunkCount` | `DistributionOrphanChanged` | `FileKey`, `DriveIndex`, `Present` | orphan entry 追加・除去時。New の metadata scan を SetMetricsPublisher で seed |
| `OrphanChunks[].DriveIndex` / `OrphanChunks[].Key` | `DistributionOrphanChanged` | `FileKey`, `DriveIndex`, `Present` | orphan entry 追加・除去時。Reducer は詳細 record を保持 |
| `OrphanChunksByDrive[].DriveIndex` / `OrphanChunksByDrive[].OrphanChunkCount` | `DistributionOrphanChanged` | 同上 | 同上。Reducer は DriveIndex ごとの集計を更新 |
| `Objects[].ObjectID` | `DistributionObjectIndexChanged`, `DistributionVersionMembershipChanged`, `DistributionOrphanChanged` | ObjectID / Version identity / FileKey identity と `Present` | ObjectID の current map / Version / orphan source reference が変わったとき。Reducer は source union から detail record を保持 |
| `Objects[].StripeCount` | `DistributionCurrentStripeChanged` / `DistributionVersionMembershipChanged` / `DistributionOrphanChanged` | 各 event の ObjectID / StripeID / FileKey identity と `Present` | Object 内の Stripe identity が current / Version / orphan source の union に初めて現れた／最後に消えたとき |
| `Objects[].OrphanChunkCount` | `DistributionOrphanChanged` | `FileKey`, `DriveIndex`, `Present` | 当該 Object の orphan location 追加・除去時 |
| `Objects[].Stripes[].StripeID` / `Version` / `Layout` / `ChunkSize` / `ExpectedChunkCount` / `PresentChunkCount` / `Invalid` / `Recoverable` / `Current` / `Corrupted` | `DistributionVersionStateChanged`, `DistributionVersionChunkChanged`, `DistributionVersionClassificationChanged`, `DistributionStripeStateChanged` | VersionState: ObjectID, StripeID, Version, Layout, ChunkSize, ExpectedChunkCount, Invalid, Recoverable, Present。Chunk: ChunkIndex, FileKey, SizeBytes, Present。Classification: Invalid, Recoverable。Stripe: Version, Present, Corrupted (Recoverable は Reducer が Version fact から導出) | Version create/remove、chunk membership、current selection、classification 変更時 |
| `Objects[].Stripes[].RegisteredFileKeys` | `DistributionVersionChunkChanged` | `ObjectID`, `StripeID`, `Version`, `ChunkIndex`, `FileKey`, `SizeBytes`, `Present` | FileKey 登録・削除時。VersionState false は当該 Version の child identity を cascade remove |
| `Objects[].Stripes[].MissingChunkIndexes` | `DistributionVersionMissingChanged` | `ObjectID`, `StripeID`, `Version`, `ChunkIndex`, `Missing` | FileKey の missing/restored 遷移時。VersionState false は当該 Version の child identity を cascade remove |
| `Operations[name].SuccessCount` / `FailureCount` / `TotalDuration` / `MinDuration` / `MaxDuration` / `Recent.{ProcessedCount,SuccessCount,FailureCount,TotalDuration,MinDuration,MaxDuration}` | `DomainOperationCompleted` (domain=`Distribution`) | `OperationName`, `Duration`, `Success`, `ErrorType` | Distribution public operation 完了時 |
| `Chunks.{Read,Write,Delete,Preserve,Sync}.{SuccessCount,FailureCount,RecentProcessedCount,RecentSuccessCount,RecentFailureCount}` | `DistributionChunkOperationCompleted` | `Operation`, `Success` | 各 Chunk の read/write/delete/preserve/sync 完了時 |
| `IntegrityErrorCount` | `DistributionIntegrityErrorObserved` | payload なし（1 event = 1 observation） | データ整合性・decode・復旧検証で integrity failure を確定した時。New 中の初期 inventory errors も個々の event fact として pending FIFO に保持し、publisher 接続後に FIFO から発行。Distribution 側で件数に集約しない |
| `RecoveryCount` / `RecoveryFailureCount` | `DistributionRecoveryCompleted` | `Success` | recovery attempt が成功／失敗で確定した時 |

Distribution の detail fields は Metrics.GetMetrics(Inspect) 時に source map から再構築してはならない。Reducer が Object / Stripe / Version / Orphan の detail record をイベントで保持し、Inspect はその保持値を detached copy して返す。

Version / Stripe の詳細状態遷移は専用 Go event type / producer / reducer / semantic test に接続済み。各 producer mutation site と bootstrap seed の網羅判定は `spec/metrics-event-producer-inventory.md` Section 18.3 を正とする。

| 追加イベント契約 | 発行境界 | 必須 payload | 更新する reducer state |
|---|---|---|---|
| DistributionVersionStateChanged | Version record の作成・置換・削除、および起動 seed | ObjectID, StripeID, Version, layoutType, numChunks, ChunkSize, ExpectedChunkCount, Invalid, Recoverable, Present | Version detail と Version summary |
| DistributionVersionChunkChanged | Version chunks map の追加・削除 | ObjectID, StripeID, Version, ChunkIndex, FileKey, Present, SizeBytes | RegisteredFileKeys / PresentChunkCount |
| DistributionVersionMissingChanged | Version missing map の追加・削除 | ObjectID, StripeID, Version, ChunkIndex, Missing | MissingChunkIndexes / MissingChunkCount |
| DistributionVersionClassificationChanged | Version の Invalid / Recoverable 変更 | ObjectID, StripeID, Version, Invalid, Recoverable | Recoverable / Unrecoverable / Incomplete Version counts |
| DistributionStripeStateChanged | Current Stripe の選択 Version と Stripe-owned Corrupted fact の変更 | ObjectID, StripeID, present, Version, Corrupted | Reducer が選択 Version の Invalid / Recoverable fact と結合し、Stripe summary を導出 |
| DistributionObjectIndexChanged (Present=false) | selectObjectVersionsLocked、selectStripeVersionLocked、removeObjectFileLocked（最終 Current Stripe）、deleteObjectPhysicalData | ObjectID, Present=false | ObjectIndexEntries の減算 |

既存の DistributionCurrentStripeChanged は current Stripe map の membership 専用とし、既存 Stripe の選択 Version や分類値の更新を代替しない。DistributionVersionMembershipChanged も Version map membership 専用とし、Version detail の内容変更を代替しない。全 producer callsite と未対応箇所は spec/metrics-event-producer-inventory.md で管理する。


#### Distribution metric counting semantics (derived from the Management Inspect projection)

イベント設計で集計対象を曖昧にしないため、現行 API の意味を次のように固定して扱う。仕様変更を行う場合は別途明示的に変更する。

- `CacheMemory.ObjectIndexEntries`: `d.objects` に存在する Object key の数。最終 Current Stripe 削除時は空 map を残さず Object key も削除する。
- `CacheMemory.StripeIndexEntries`: `d.objects[ObjectID]` に現在登録されている Stripe entry 数の総和。
- `CacheMemory.VersionIndexEntries`: `d.versions` の全 Version record 数の総和。Stripe key 数ではない。
- `CacheMemory.OrphanChunkEntries`: `d.orphans` の全 orphan location 数。
- `CacheMemory.CachedChunkCount` / `CachedChunkBytes`: 現在 Stripe (`d.objects`) と Version (`d.versions`) の non-nil chunk payload slot の合計。両方の所有領域を別々の residency identity として扱う。現行 production path は shared map に decoded payload を挿入しないため通常は0。Publisher bootstrap は既存 non-nil payload を seed し、eviction / removal は resident slot のみ削除 event を発行する。
- `CacheMemory.StripeLockEntries`: Object ごとの active Stripe lock count の総和。
- `Stripes.ObjectCount`: `d.objects`、`d.versions`、`d.orphans` のいずれかに Object が現れる ObjectID のユニーク数。
- `Stripes.StripeCount`: current Stripe (`d.objects`)、Version key (`d.versions`)、Orphan の StripeID を union したユニークな (ObjectID, StripeID) 数。
- `Stripes.RecoverableVersionCount` / `UnrecoverableVersionCount`: `d.versions` の各 Version record の `recoverable` による分類数。
- `Stripes.IncompleteVersionCount` / `MissingChunkCount`: 各 Version について `missing = expectedChunkCount - len(version.chunks) + len(version.missing)` とし、missing が正なら Incomplete を 1 増やし MissingChunkCount に missing を加算する。
- `Stripes.RecoverableStripeCount` / `UnrecoverableStripeCount` / `CorruptedStripeCount`: `d.objects` の current Stripe identity のみを分類対象とする。Producer は選択 Version identity と `current.corrupted` の source fact を発行し、Reducer が同じ Version identity の Invalid / Recoverable fact と O(1) で結合する。Recoverable / Unrecoverable は選択 Version の Invalid / Recoverable から、Corrupted は Stripe-owned `corrupted` または選択 Version の Invalid / Unrecoverable から導出する。current Stripe がない identity はこの3カウンターに含めない。
- `Stripes.OrphanChunkCount`: orphan location の総数。
- `Objects` detail の Object 集合: `d.objects` / `d.versions` / `d.orphans` に現れる ObjectID の union。`ObjectMetrics.StripeCount` はその ObjectID に属する `d.versions` の Stripe key 数 (Version 数ではなく key 数)。`ObjectMetrics.OrphanChunkCount` はその ObjectID の orphan location 数。
- `Objects[].Stripes`: `d.versions` の各 (ObjectID, StripeID, Version) record。`ExpectedChunkCount` は distribution method が要求する chunk 数、`PresentChunkCount` は `len(version.chunks)`、`RegisteredFileKeys` は各 `version.chunks` location の FileKey、`MissingChunkIndexes` は `version.missing` の index。
- `StripeVersionMetrics.Invalid` / `Recoverable` は Version record の各 flag。`Current` は `d.objects[ObjectID][StripeID].version == Version`。`Corrupted` は `version.invalid || !version.recoverable || (current Version && current.corrupted)`。
- `OrphanChunks` は全 orphan location の `(DriveIndex, FileKey)`。`OrphanChunksByDrive` は DriveIndex ごとの orphan location 数を昇順 DriveIndex で返す。 Management の Drive 別 `OrphanChunkCount` は `OrphanChunksByDrive` を唯一の集計元とし、`OrphanChunks` の詳細レコードを加算してはならない。詳細配列は監査表示用であり、Drive 別 summary と同じ orphan identity を表す。

これらは旧 source map を GetMetrics 時に再走査することを許可するものではない。各定義をイベントで維持する Reducer の状態モデルとテストの期待値を明確にするための意味定義である。

### C. IO が Publish する Operation facts

| GetMetrics field | Required event | Required payload | Emit when |
|---|---|---|---|
| `Operations[Operation].SuccessCount` / `FailureCount` / `ReadErrorCount` / `UniqueReadErrorFileCount` / `TotalDuration` / `Recent.{ProcessedCount,SuccessCount,FailureCount,ReadErrorCount,TotalDuration,MaxDuration}` | `DomainOperationCompleted` (domain=`IO`) | `DriveID`, `OperationName`, `Duration`, `Success`, `ErrorType`, `ReadErrorCount` | 各物理 IO operation 完了時 |
| `Operations[Operation].ReadErrorCount` | `DomainOperationCompleted` (domain=`IO`) | 上記 payload の `ReadErrorCount` | 1 operation 内で分類した read error 数が確定した時 |
| `Operations[Operation].UniqueReadErrorFileCount` | `IOReadErrorFileObserved` | `DriveID`, `OperationName`, `FileKey`, `OccurrenceCount` | 対象 Drive/Operation で FileKey の read failure を観測した時。Reducer は unique FileKey の初回だけ unique count を増やす |

### D. Management が Publish する Operation facts / Control state

| GetMetrics field | Required event / source | Required payload | Emit/read boundary |
|---|---|---|---|
| `Operations[name].SuccessCount` / `FailureCount` / `TotalDuration` / `Recent.{ProcessedCount,SuccessCount,FailureCount,TotalDuration,MaxDuration}` | `DomainOperationCompleted` (domain=`Management`) | `OperationName`, `Duration`, `Success`, `ErrorType` | Management operation 完了時 |
| `BackgroundWorkers[].ID` / `BasePriority` / `EffectivePriority` / `DeferredToTail` / `RunCount` / `CompletedUnits` / `NoWorkCount` / `FailureCount` / `ConsecutiveFailures` / `TotalDuration` / `LastDuration` / `LastRunAt` / `LastError` | `BackgroundWorkerStateChanged` | WorkerID と最新の detached state 全項目 | Register / 優先度変更 / RunUnit 完了後。Dispatcher mutex 解放後に worker 単位で Publish。Dispatcher は制御の正本、Metrics は Status 用参照値 |

### E. 共通イベントの適用範囲と初期状態

- `DomainOperationCompleted` は Distribution / IO / Management の Operation metrics を更新する。Orchestration は別型 `OperationCompleted` を使用するが、同じ payload fact (name, duration, success, error type) を記録する。
- `PhysicalFileMissingClassificationChanged` は Orchestration の recoverable/unrecoverable missing-file counts と Distribution の Version missing state を同じ FileKey transition から更新できる共通 inventory event とする。物理ファイル作成・削除・missing確認・復旧の既存イベントは、この状態遷移を表現できる場合に限り対応付け、必要情報が不足する場合は型を拡張する。
- 起動時の初期状態は runtime event と区別した bootstrap snapshot として構築する。snapshot の対象、取得元、quiescence/consistent revision の条件を明示し、初期化完了後は通常経路で全体走査を行わない。
- 上記イベントの CUE contract、Go event type、全 producer mutation site、Reducer handler、GetMetrics field projection、回帰テストの対応が揃うまで当該メトリクスを実装済みと扱わない。
