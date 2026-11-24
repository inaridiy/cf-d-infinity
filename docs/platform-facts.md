# プラットフォーム事実シート

2026-11-06 時点で Cloudflare 公式ドキュメント・changelog から確認した値。
設計判断の前提はここに集約する。
後から確かめ直した項目には、その日付を添える。
「未確認」と書いた項目は公式情報が見つからず、実測が必要なものである。

## Durable Objects (SQLite backend)

| 項目 | 値 |
|---|---|
| ストレージ / object | 10 GB (Paid)。超過時は `SQLITE_FULL`、read と delete は可能 |
| ストレージ / account | 無制限 |
| object 数 | 無制限 |
| スループット / object | soft limit 約 1,000 req/s。単純操作 500-1,000、JSON 処理あり 500-750、変換 + storage write で 200-500 |
| 実行モデル | シングルスレッド。過負荷時は `.overloaded` エラー |
| CPU / request | 既定 30 秒、最大 5 分 |
| メモリ | 128 MB / isolate |
| 同時 outgoing 接続 | 6 / request (response header 待ちのみ計上。DO RPC に適用されるかは未確認) |
| Alarm | 1 object に 1 個、handler は最大 15 分 |
| SQL 制限 | 100 列 / table、行・文字列・BLOB 8 MB (2026-11-09 の公式の表。以前は 2 MB)、文 100 KB、bound parameter 100、SQL 関数の引数 32、`LIKE` と `GLOB` のパターン 50 バイト |
| SQL 制限 (実測、公式の表にない) | UNION、INTERSECT、EXCEPT の複合 SELECT は 5 項まで。6 項以上は `too many terms in compound SELECT`。本物の SQLite の既定は 500 (2026-11-09 に本番で確認) |
| API | `sql.exec` は同期。`transactionSync` はコールバック同期のみ。cursor を `await` 越しに持つと snapshot 分離の保証なし。`sync()` は保留中の write の永続化を待つ |
| PITR | 30 日。`getBookmarkForTime` / `onNextSessionRestoreBookmark`。bookmark は「おおよその時刻」で、前後どちらにずれるかの記載はない。復元は `ctx.abort()` で再起動して完了する。ローカルの開発環境では使えない |
| 配置 | `locationHint` は初回のみ・best effort。作成後の object は移動しない。jurisdiction は `eu` / `us` / `fedramp` |
| read replica | changelog / docs に記載なし (D1 には Sessions API 付きの read replication あり) |

### 永続性の仕組み (公式ブログ)

- SQLite WAL を VFS で捕捉し、commit ごとに 5 台の follower へ送る。
- 3 台の ack で確定する。follower は 5 つの別データセンターにある。
- 応答は output gate で確定まで保持される。コードは待たずに先へ進める。
- 16 MB または 10 秒ごとにオブジェクトストレージへバッチ保存し、snapshot も置く。
- ホスト到達不能時は follower 3 台以上に確定停止を伝えてから代替 instance を起動する。

### 並行性

- Input gate は storage 操作中のイベント配送を止める。
- `await` on 非 storage I/O (fetch, RPC, R2) の間は他のリクエストが割り込む。
- `await` を挟まない write は 1 つの atomic な単位に coalesce される。

### 直近の変更

| 日付 | 内容 |
|---|---|
| 2026-11-05 | DO への `fetch` / RPC を runtime が自動 retry (既定 4 回、開始 10 秒以内)。到達不明でも再送するが、初回が届いていれば object 側が拒否する。`retryable()` を付けない限りメソッドは 2 回実行されない。`maxRetries: 0` で無効化 |
| 2026-10-30 | Deferred code update が既定。active な object は最大 300 秒旧コードで動く。best effort |
| 2026-10-01 | 保留中の RPC / fetch / waitUntil が eviction を防ぐ (操作ごとに最大 15 分) |
| 2026-07-09 | 新規 namespace は SQLite 必須 |
| 2026-07-04 | クラスを wrangler の設定の `exports` で宣言できる (`migrations` は旧来の書き方として残る)。`exports` の Durable Object の項目と `migrations` は同じ Worker の設定に書けず、検証で拒まれる。Workflow の項目は `migrations` と両立する。`exports` でデプロイした Worker は `migrations` へ戻れない (2026-11-14 に確認) |

### 料金 (Paid)

| 項目 | 単価 |
|---|---|
| リクエスト | 100 万件で $0.15 |
| Duration | 100 万 GB-s で $12.50 |
| 行 read | 100 万行で $0.001 |
| 行 write | 100 万行で $1.00 (index 更新も 1 行ずつ計上) |
| ストレージ | $0.20 / GB-月 |

## Workers

| 項目 | 値 |
|---|---|
| メモリ | 128 MB / isolate |
| CPU | 既定 30 秒、最大 5 分 |
| subrequest | 10,000 / invocation (Paid の既定)。wrangler の設定の `limits.subrequests` で Worker ごとに最大 1,000 万まで上げられる。申請ではなく設定で変える。Free は 50 (Cloudflare の内部サービス宛ては 1,000) (2026-11-14 に確認) |
| `waitUntil` | 応答後 30 秒まで |
| script size | 64 MiB |
| 時刻 | `Date.now()` は最後の I/O の時刻に固定され、実行中は進まない |
| inbound | HTTP / WebSocket。公開インターネットからの生 TCP は受けられない。`connect()` ハンドラはあるが、受けるのは別の Worker が Service Binding で転送した TCP 接続だけ。Spectrum 経由で受ける機能は非公開ベータで、公式ブログにしかない (2026-11-14 に確認) |
| 料金 | 100 万リクエストで $0.30、100 万 CPU ms で $0.02。月 1,000 万リクエストと 3,000 万 CPU ms を含む |

## Containers

| 項目 | 値 |
|---|---|
| 最大 instance | 4 vCPU / 12 GiB / 20 GB disk |
| account 上限 | 1,500 vCPU / 6 TiB memory / 30 TB disk (申請で増加可) |
| 到達経路 | DO 経由のみ。inbound TCP / UDP は不可 |
| disk | 既定で ephemeral。sleep 後は image から新品 |
| snapshot | public beta (2026-09-30)、最大 20 GB、30 日保持 |
| cold start | 多くは 1-3 秒 |
| 停止 | SIGTERM から最大 15 分で SIGKILL。再起動時の場所は変わり得る |
| スケール | 手動 (`getRandom` / 固有 ID)。autoscaling の記載なし |
| 外部アクセス | R2 の FUSE mount 可。outbound handler 経由で Workers / KV / R2 binding を HTTP で呼べる |
| 料金 | vCPU $0.000020/s (active 課金)、memory $0.0000025/GiB-s、disk $0.00000007/GB-s |

## R2 / 周辺

| 項目 | 値 |
|---|---|
| Workers KV | 結果整合。他拠点への反映は「60 秒以上かかることもある」。上限の記載なし |
| R2 同一 key への同時書き込み | 1 / 秒 |
| R2 object サイズ | 約 5 TiB |
| R2 レイテンシ | 公式ブログの一般論で「数十〜数百 ms」 |
| Pipelines | 1 GB/s / stream、5 MB / request、20 stream / account。配信保証は未確認 |
| DuckDB Iceberg | REST catalog で読み書き可、R2 Data Catalog へ attach 可。ただし R2 backend の公式サポート範囲と `MERGE INTO` はドキュメント間で不一致 |

## 確かめ直した項目 (2026-11-14)

公式ブログの記事と上の表が食い違う、という指摘があった 3 項目を、公式ドキュメントで確かめ直した。
公式ドキュメントとブログが食い違うときは、公式ドキュメントの値を採る。

| 項目 | 公式ドキュメント | 公式ブログだけにある記載 | 上の表 |
|---|---|---|---|
| Worker への inbound の生 TCP | `connect()` ハンドラで TCP 接続を受けられる。ただし受けるのは、別の Worker が Service Binding の `connect()` で転送した接続だけ。公開インターネットからの直接の inbound TCP は「現時点では対応していない」(Connect Handler、最終更新 2026-10-13)。Containers も、利用者は HTTP 以外の TCP / UDP を Container へ送れないまま (Lifecycle of a Container、最終更新 2026-11-09) | Spectrum が受けた TCP 接続を Worker の `connect(socket)` へ渡す。Worker から DO へ、DO から Container へ回せる。非公開ベータ (2026-08-03 の記事) | Workers の inbound を直した。Containers の到達経路は変えていない |
| subrequest | Paid は既定 10,000 / invocation で、`limits.subrequests` により Worker ごとに最大 1,000 万。Free は 50 が最大。内部サービス宛ては Free が 1,000、Paid は設定した値と同じ (Workers の Limits、最終更新 2026-11-13) | 「1 回の要求あたり 100 万まで (以前は 1,000)」(2026-10-02 の記事)。公式ドキュメントの既定 (10,000) とも最大 (1,000 万) とも合わない | 10,000 は正しい。「申請で」を「設定で」に直した |
| Vectorize の 1 index のベクトル数 | 2,000 万 (Vectorize の Limits、最終更新 2026-10-30)。changelog では 2026-01-23 に 500 万から 1,000 万、2026-08-04 に 1,000 万から 2,000 万 | 2,000 万 (2026-10-02 の記事)。公式ドキュメントと一致する。記事が「以前は 500 万」と書くのは、過去 1 年の引き上げをまとめた記事だからである | 記載がなかった。変更なし。1,000 万は 2026-08-04 より前の値 |

出典 (いずれも 2026-11-14 に取得した):

- inbound の生 TCP: <https://developers.cloudflare.com/workers/runtime-apis/handlers/connect/>、<https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/> (Considerations)、<https://developers.cloudflare.com/containers/concepts/architecture/>、ブログ <https://blog.cloudflare.com/grpc-workers/>
- subrequest: <https://developers.cloudflare.com/workers/platform/limits/#subrequests>、<https://developers.cloudflare.com/workers/wrangler/configuration/#limits>、ブログ <https://blog.cloudflare.com/enterprise-for-all-update/>
- Vectorize: <https://developers.cloudflare.com/vectorize/platform/limits/>、<https://developers.cloudflare.com/changelog/product/vectorize/>、ブログ <https://blog.cloudflare.com/enterprise-for-all-update/>
- Durable Object の `exports` (「直近の変更」の 2026-07-04 の行): <https://developers.cloudflare.com/changelog/product/durable-objects/>、<https://developers.cloudflare.com/durable-objects/reference/durable-objects-migrations/> (Constraints and limitations、最終更新 2026-09-28)、<https://developers.cloudflare.com/workers/wrangler/configuration/#exports>

## ローカルの workerd で確かめたもの

- PITR はローカルでは動かない。`getBookmarkForTime` と `onNextSessionRestoreBookmark` は「This Durable Object's storage back-end does not implement point-in-time recovery.」で失敗する (miniflare 4.20260730.0、2026-11-10)。`getCurrentBookmark` は 0 だけの値を返す。全シャード復元は本番でしか開発と検証ができない。

### DO の SQLite と値の受け渡し (2026-11-14)

workerd 1.20260730.1 (miniflare 4.20260730.0) の DO の SQLite で確かめた。
`packages/cf-d-infinity/test/workerd-limits.test.ts` が、見たとおりの値を持っている。workerd を上げて値が変わると、その試験が落ちる。
本番の Cloudflare では確かめていない。上の「SQL 制限」の行の公式の値と違うものは、本番でどちらになるかが分からない。

| 項目 | 手元の workerd | 公式の表 |
|---|---|---|
| SQLite の版 | `sqlite_version()`、`sqlite_source_id()`、`PRAGMA compile_options` は使えない (許可されていない)。挙動は 3.47 のもの (`->>` の負の添字は使え、引数 2 つの `iif` は使えない)。workerd の実行ファイルは `3.47.0` と 2024-10-21 の source id の文字列を持つ | 記載なし |
| 使える関数 | 許可の一覧で絞っている。`json_pretty` も `not authorized` で断られる | 記載なし |
| 結果の列 | 100 まで。101 列は `too many columns in result set`。サブクエリと CTE の列の数にも掛かる | 100 列 / table |
| SQL 関数の引数 | 127 個まで通る (SQLite の既定)。128 個は `too many arguments on function` | 32 |
| 1 つの値、1 行の長さ | 2,200,000 バイト。超えると `string or blob too big`。行は見出しを含めて数える。`hex()` のように結果を作る関数は、上限ちょうどの長さの結果を作れないことがある | 8 MB (以前は 2 MB) |
| 文の長さ | 100,000 バイト | 100 KB |
| 束縛の変数 | 100 個 | 100 |
| 式の木の深さ | 100。超えると `Expression tree is too large (maximum depth 100)`。SQLite の既定は 1,000。2 項の演算子で n 個の項をつなぐと深さは n になる | 記載なし |
| JS の数の束縛 | すべて REAL。NaN は NULL、無限大はそのまま、-0.0 は符号を保つ | — |
| BigInt の束縛 | できない (TypeError) | — |
| INTEGER の読み | JS の数。2^53 を超える値は丸まる。INTEGER の 5 と REAL の 5.0 は区別できない | — |
| TEXT の読み | NUL (U+0000) を含めて全部を返す。node:sqlite (Node 24.15) と sql.js 1.13.0 のドライバは、最初の NUL で切って返す | — |
| 課金の行数 (`rowsRead`) | 文を CTE で包み、`FROM (SELECT * FROM cte LIMIT -1 OFFSET 0)` から読む形にしても、素の文と同じ | — |
| `JSON.parse` の reviver | 3 つ目の引数の `context.source` で、数の元の文面を受け取れる | — |
| BigInt の受け渡し | DO の RPC も、Service Binding の RPC (WorkerEntrypoint) も、BigInt を運ぶ。object や配列の中でも運ぶ | — |

### エンジン間の関数・構文・結果の差 (2026-11-24)

ローカルの 3 エンジンを直接突き合わせて確かめた。本番の Cloudflare 上の DO SQLite では未測定である。

- 対象と版:
  - DO SQLite: workerd 1.20260730.1 (miniflare 4.20260730.0) — SQLite 3.47.0 相当 (`SQLITE_ENABLE_MATH_FUNCTIONS` あり、許可リストあり)
  - Worker の SQLite: `packages/cf-d-infinity/src/sql-wasm.wasm` (sql.js 1.13.0) — SQLite 3.49.1 (`2025-02-18 13:38:58 873d4e27...`、`extension-functions.c` 組み込み、`ENABLE_MATH_FUNCTIONS` なし、`ENABLE_FTS3` のみ、許可リストなし)
  - シミュレータの SQLite: Node v24.15.0 の `node:sqlite` — SQLite 3.51.3 (`2026-03-13 10:38:09 737ae4a3...`、`ENABLE_MATH_FUNCTIONS`、`ENABLE_FTS3`/`FTS5`、`ENABLE_RTREE`、`ENABLE_GEOPOLY`、`ENABLE_DBSTAT_VTAB`、`DQS_DML=0`)
- 確認コマンド:
  - 関数の列挙・3 エンジン比較 (210 候補、4,200 + 86 ケース): `node --input-type=module` で `node:sqlite` と `sql.js` の `PRAGMA function_list` / `module_list` / `pragma_list` / `compile_options` を取り、同一の和集合を Miniflare DO の試行呼び出しと付き合わせた。
  - 実 D∞ の経路間差の再現: `cd packages/cf-d-infinity && OPEN=1 nice -n 10 npx vitest run --maxWorkers=2 test/open/engine-skew-workerd.test.ts`

| 分類 | 実測した差 |
|---|---|
| 存在・引数の数 (DO 不可 / sql.js 可) | 2・4・5 引数の `iif` (`wrong number of arguments`)、`if()` (`no such function`)。SQLite 3.48 以降の新機能 |
| 許可リスト (DO `not authorized` / sql.js 可) | 9 関数 (`json_pretty`, `json_error_position`, `log10`, `power`, `subtype`, `sqlite_version`, `sqlite_source_id`, `sqlite_compileoption_used`, `sqlite_compileoption_get`) と `sqlite_log`。DO で許可された PRAGMA は 12 個 (`case_sensitive_like`, `data_version`, `defer_foreign_keys`, `foreign_key_check`, `foreign_keys`, `ignore_check_constraints`, `legacy_alter_table`, `optimize`, `quick_check`, `recursive_triggers`, `reverse_unordered_selects`, `table_list`)。`pragma_function_list` 等のメタ PRAGMA 関数も DO では `not authorized` |
| `extension-functions.c` (DO `no such function` / sql.js 可) | 21 関数: 文字列 11 (`reverse`, `leftstr`, `rightstr`, `padl`, `padr`, `padc`, `proper`, `replicate`, `strfilter`, `charindex`, `difference`)、数学 4 (`atn2`, `cot`, `coth`, `square`)、集約 6 (`median`, `stdev`, `variance`, `mode`, `lower_quartile`, `upper_quartile`) |
| 存在 (DO 可 / sql.js 不可) | 6 数学関数 (`ln`, `log2`, `mod`, `pow`, `trunc`, 2 引数 `log(b, x)`) と FTS5 (`CREATE VIRTUAL TABLE ... USING fts5`, `bm25`, `highlight`, `snippet`)。ただし実 D∞ では `Db.compiled` が先に sql.js でコンパイルするため、6 数学関数は全経路で `no such function` / `wrong number of arguments` になる |
| 値・記憶クラスの不一致 (DO・sql.js とも成功して答えが違う、23 関数) | `log(100)` は DO が `2.0` (常用対数)・sql.js が `4.605170185988092` (自然対数)、`log(0)` は DO が `NULL`・sql.js が `-Infinity`。`ceil(1.5)`/`floor(1.5)` は DO が `REAL`・sql.js が `INTEGER` (`ceil(1e308)` は DO が `1e308`・sql.js が `9223372036854775807`)。`sign(0.5)` は DO が `INTEGER`・sql.js が `REAL`。残り 17 数学関数 (`acos`, `acosh`, `asin`, `asinh`, `atan`, `atan2`, `atanh`, `cos`, `cosh`, `degrees`, `exp`, `radians`, `sin`, `sinh`, `sqrt`, `tan`, `tanh`) は非数値文字列・BLOB で DO が `NULL`・sql.js が `0.0` または先頭数値 (`sqrt('2025-01-31') = 45.0`)、`radians(1e308)` は DO が `1.7453292519943295e+306`・sql.js が `+Infinity`、`sin`/`radians`/`atan2` で 1 ULP 差。`substr(9223372036854775807, -9223372036854775808)` / `substring` は DO (3.47) が `'9223372036854775807'`・sql.js (3.49) が `''` |
| 上限の差 (`SHARD_LIMITS` 対象外) | `LIKE` / `GLOB` の 51 バイトパターンは DO が `LIKE or GLOB pattern too complex` (50 バイトまで可)、sql.js は 50,000 バイトまで可。`zeroblob(2200001)` は DO が `string or blob too big`、sql.js は可 |
| エラー文面の差 | DO は SQLite の文面の末尾に ` at offset <N>: SQLITE_ERROR` / `: SQLITE_ERROR` / `: SQLITE_TOOBIG` を付けるが、sql.js は付けない |
| シミュレータ (`node:sqlite` 3.51.3) だけが違う点 | `concat_ws(',', '', 'a')` が DO (3.47) と sql.js (3.49.1) は `'a'` だが `node:sqlite` (3.51.3) は `',a'` (3.50/3.51 の挙動変更)。`unistr`, `unistr_quote`, `jsonb_each`, `jsonb_tree`, `ceiling`, `dbstat`, `rtree*`, `geopoly_*` は `node:sqlite` のみ。DML 内の二重引用符リテラル (`SELECT "not_a_col" FROM t`) は DO・sql.js では通り、`node:sqlite` では `no such column` になる |

## 本番で確かめたもの (2026-11-10)

検証用の Worker と DO を一時的にデプロイして確かめた。確認後に削除した。

- `getCurrentBookmark()` は、直前の書き込みを含む bookmark を返す。書き込みがなければ同じ値を返し続ける。
- `onNextSessionRestoreBookmark(bookmark)` の後に `ctx.abort()` すると、呼び出しは abort の誤りで終わり、次の起動でその bookmark の状態になる。それより後の行だけが消える。
- 復元で捨てた側の bookmark へも戻れる。復元した後に、捨てられた時点の bookmark を指定して復元すると、その時点の状態になる。復元は取り消せる。
- alarm の予約は bookmark の時点のものに戻る。その時点で予約がなければ、復元後は予約なしになる。復元の後で alarm を仕掛け直す必要がある。
- `getBookmarkForTime()` は現在の bookmark と異なる値を返す。どちらへずれるかは確かめていない。
- Service Binding の remote binding (`"remote": true`) は、名前付きの入口 (WorkerEntrypoint) への RPC を通す。手元の `wrangler dev` から、デプロイ済みの Worker の RPC メソッドを呼べる (wrangler 4.158.0)。

## 公式情報が見つからず実測が必要なもの

- Worker から DO への RPC の往復時間 (同一リージョン・別リージョン)
- DO から DO への RPC の往復時間
- SQLite write の quorum 確定レイテンシと、1 object の持続 write 上限
- 同時 6 接続の制限が DO RPC に適用されるか
- DO 間のバルクコピー速度
- `locationHint` の実際の遵守率
- DO を跨いだ時計のずれ (上限の公表なし)
- failover 中に旧 instance が read だけ返す窓があるか
