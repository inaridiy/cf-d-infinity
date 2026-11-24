# 実装メモ

npm パッケージ `cf-d-infinity` の実装と、その開発手順の覚え書きである。
利用者向けの説明は [README.md](./README.md) とリポジトリの [README.md](../../README.md) にある。

Cloudflare Workers と Durable Objects の上で動く、SQLite 互換の分散 DB である。
Worker からは Service Binding (`DinfDatabase`) と `connect()` で使い、外からは既存の `@libsql/client` の接続先を変えるだけで使える。

```ts
import { createClient } from "@libsql/client";

const db = createClient({ url: "https://<worker>.workers.dev", authToken: "<DINF_API_TOKEN>" });
await db.execute("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT)");
await db.execute({ sql: "INSERT INTO users(name) VALUES (?)", args: ["alice"] });
```

シャードの本体 (`src/shard/kernel.ts` と `src/shard/core.ts`) は DO に依存しないので、同じコードが node:sqlite (`test/sim.ts`) と workerd (`src/worker.ts`) の両方で動く。
SQLite との差分は [docs/sql-language.md](../../docs/sql-language.md) にある。

## 動かす

```sh
npm install
npm test                      # 全テスト。workerd の結合テストと @libsql/client の確認を含む
npm run typecheck
test/slt/fetch.sh             # sqllogictest の select1〜5 を取得する
SLT_LIMIT=1000000 npx vitest run test/slt.test.ts     # 全件を流す
FUZZ_SEEDS=200 FUZZ_LENGTH=150 npx vitest run test/fuzz.test.ts
```

デプロイの前に、2 つのトークンを secret として登録する。

```sh
npx wrangler secret put DINF_API_TOKEN     # データの読み書き
npx wrangler secret put DINF_ADMIN_TOKEN   # 運用の操作 (/admin)
npx wrangler deploy
```

トークンが未設定の経路は全要求を拒否する。
`DINF_BATON_SECRET` を設定すると Hrana の baton の署名鍵になる。未設定なら、Meta が乱数で作って保存した鍵を使う (データ用のトークンからは導かない)。

| パス | トークン | 本文 | 内容 |
|---|---|---|---|
| `POST /v3/pipeline` | API | Hrana over HTTP | `@libsql/client` の `https://` の入口 |
| WebSocket の upgrade | API (hello の jwt) | Hrana over WebSocket (hrana2) | `@libsql/client` の `wss://` の入口 |
| `POST /ddl` | API | `{ sql }` | DDL を実行する |
| `POST /sql` | API | `{ sql, params, token, intMode? }` | 1 文を autocommit で実行する。`intMode` は `"number"` (既定。2^53 を超える INTEGER は誤り) か `"string"` |
| `POST /batch` | API | `{ statements, token, intMode? }` | 全文を 1 取引で実行する。`intMode` は `/sql` と同じ |
| `POST /admin/split` | ADMIN | `{ cluster, parent, child }` | 手動で増設する |
| `POST /admin/status` | ADMIN | `{ cluster }` | 範囲表と Autoscaler の履歴を返す |
| `POST /admin/slow` | ADMIN | `{ cluster, limit }` | 遅い文の記録を新しい順に返す |
| `POST /admin/rowstats` | ADMIN | `{ cluster }` | 文の種類ごとの課金行数を返し、0 に戻す |

### 自動増設

自動増設は `wrangler.jsonc` の Cron Trigger で動く。
起動と停止のための HTTP の入口はない。

```jsonc
"vars": { "DINF_SHARD_COUNT": "8" },
"triggers": { "crons": ["* * * * *"] }
```

Cron が毎分 Autoscaler DO を起こし、Autoscaler は全シャードの metrics を 1 回集めて判断する。
閾値を超えたシャード、移動中のシャード、未完了の増設のどれかがある間だけ、`DINF_AUTOSCALE_TICK_MS` (既定 5000) の alarm で判断を続ける。
どれもなくなれば alarm をやめ、次の Cron まで待つ。
負荷が始まってから最初の検出までは最大で約 1 分かかり、その後は 5 秒ごとに追う。

| 変数 | 既定 | 内容 |
|---|---|---|
| `DINF_SHARD_COUNT` | 8 | 最初のシャード数 |
| `DINF_AUTOSCALE` | なし | `split` なら閾値を超えたシャードを実際に割る。未指定なら `would-split` を記録するだけ。増設は取り消せないので既定は記録だけにしている |
| `DINF_AUTOSCALE_TICK_MS` | 5000 | 負荷が続いている間の判断の周期 (ms) |
| `DINF_AUTOSCALE_THRESHOLDS` | なし | 閾値の上書き (JSON)。項目は `src/autoscaler.ts` の `Thresholds` |
| `DINF_SLOW_QUERY_MS` | 500 | これより遅い文を DinfMeta に記録する。`0` は全部、`off` は記録しない |

`triggers` の行を消してデプロイすると止まる。
ローカルの `wrangler dev` は Cron を自動では発火しない。
確かめるときは `wrangler dev --test-scheduled` で起動し、`curl "http://localhost:8787/__scheduled?cron=*+*+*+*+*"` を呼ぶ。

全シャードへの問い合わせは DO を起こすので、Duration の課金がかかる。
常に 5 秒周期で回すと待機中のシャードも起きたままになるため、平常時は毎分 1 回に抑えている。

### コマンドと遅い文の記録

`bin/cli.js` (`npx cf-d-infinity`) は `sql`、`slow`、`status` を持つ。
HTTP の入口とトークンは使わない。
使い捨ての Worker を miniflare で立て、動いている dev サーバの `DinfDatabase` へ Service Binding を張って呼ぶ。

dev サーバの探し方は、Wrangler と cf で違う。
Wrangler は `~/.config/.wrangler/registry` に、cf (Cloudflare Vite plugin 2.0) は `~/.config/cloudflare/dev-registry/v5` に、Worker の名前のファイルを置く。
コマンドは両方を探し、見つかった側のツールが使っている miniflare を利用者のプロジェクトから読み込む。
cf の miniflare は 5 系で設定の形が違うので、`convertV4MiniflareOptions` があればそれを通す。
この仕組みは `unsafeDevRegistryPath` という非公開の設定と registry の配置に依存しており、ツールの更新で壊れ得る。

`--remote` はデプロイ済みの Worker を相手にする。
使い捨ての Worker を利用者のプロジェクトの `wrangler dev` で手元に立て、Service Binding に `"remote": true` を付ける。
何もデプロイせず、公開の URL も作らない。認証は Wrangler のログインに任せる。
名前付きの入口 (`DinfDatabase`) への RPC が remote binding を通ることは、本番で確かめた (2026-11-10、wrangler 4.158.0)。
1 回の実行に約 8 秒かかる。cf だけのプロジェクトでは Wrangler も入れる必要がある。

遅い文は `Db` の `onStatement` で測り、`DINF_SLOW_QUERY_MS` を超えたものを DinfMeta の `__slow` に書く。
記録は応答を待たせない (`waitUntil`)。bound parameter は記録しない。
直近 1,000 件だけ残し、isolate ごとに 10 秒あたり 20 件で打ち切る。

sql.js は `process.versions.node` があると Node で動いているとみなし、`__dirname` と `fs` を使おうとする。
`nodejs_compat` を有効にした Worker には `process` があるので、束ねる時点でこの判定を偽にしている (`scripts/esbuild-options.mjs` の `define`)。
これがないと、`nodejs_compat` を使う利用者と cf のプロジェクトで `__dirname is not defined` になる。

### 上限、健全性、保存形式の版

結果の大きさはシャードが送り返す前に断つ (`SHARD_MAX_ROWS`、`SHARD_MAX_BYTES`、要求の `maxRows` と `maxBytes`)。
1 つの取引が 1 シャードに書ける変更は 1 MB までで、確定の前にクライアントとシャードの両方が検査する (`MAX_WRITE_SET_BYTES`)。
変更ログは 1 commit を 1 行に入れるので、これを超えると確定後の適用が DO の行の上限に当たり、取引が永久に適用できない。
移動できる 1 グループは 16 MB までである (`GROUP_MAX_BYTES`)。

`status` は各シャードの `health` を集め、`healthProblems` (`src/autoscaler.ts`) が運用者の見るべき問題を言葉にする。
確定したのに適用できない取引、30 秒を超えて決着を待つ intent、失敗を繰り返す再駆動、シャードごとに違う保存形式が対象である。

保存形式の版は `STORAGE_FORMAT` (`src/types.ts`) で、シャードと Meta の `__meta` の `format` に書く。
固める形式と作り直せる形式の一覧は [docs/storage-format.md](../../docs/storage-format.md) にある。
内部の表の形や意味を互換でない形で変えるときは、版を上げ、1 つ前の版から進める移行を `STORAGE_MIGRATIONS` に足し、古い版の材料を `test/fixtures/storage/` に残す。
材料は、決まった作業負荷を流した Meta と全シャードの SQLite を `quote()` で SQL に写したもので、`test/upgrade.test.ts` が今のコードでそこから起動して確かめる。公開した版の材料は書き換えない。最初の公開 (npm への本物のリリース) の前は、版 1 の形式も自由に変えてよく、変えたら `REWRITE_STORAGE_FIXTURE=1 WRITE_STORAGE_FIXTURE=1 npx vitest run test/upgrade.test.ts --project sim` で材料を作り直す。
DO は起動するときに、古い版のデータへ移行を順に流す。移行のない古い版と、新しすぎる版 (`storage format too new`) は、起動を拒否する。

`export` は利用者が実行した DDL (`schemaSql`) と、各表の行 (`exportRows`) を SQL にする。
行はシャードごとに主キーの順で読み、時点はそろえない。移動の途中のシャードがあれば断る。

シミュレータの試験は、終わりに `test/invariants.ts` の検査を通す。
intent が残っていないこと、確定した取引が全部適用済みであること、再駆動が失敗を繰り返していないこと、グローバル index が本体と一致することを見る。

### 公開する形

`npm run build` (`scripts/build.mjs`) が `lib/` を作る。`npm pack` と `npm publish` は `prepack` でこれを実行する。

| 入口 | ファイル | 内容 |
|---|---|---|
| `cf-d-infinity/cloudflare` | `lib/cloudflare.js` | DO のクラス、`DinfDatabase`、`autoscale`、HTTP と Cron の入口 |
| `cf-d-infinity/client` | `lib/client.js` | `connect()` だけ。DB のコードを含まない |

sql.js は `lib/cloudflare.js` に束ねる。
sql.js の Node 向けの分岐が `fs`、`path`、`crypto` を参照するので、束ねずに出すと利用者の `wrangler.jsonc` に `alias` が要るからである。
`src/sql-wasm.wasm` は sql.js 1.13.0 の `dist/sql-wasm.wasm` の写しで、ビルドが一致を検査する。
実行時の依存はない。
SQL のパーサは自前である (`src/sql/lexer.ts`、`parser.ts`、`printer.ts`)。
2026-11-14 までは `sql-parser-cst` (GPL-2.0-or-later) を依存として参照していて、D∞ を組み込んだ Worker は GPL の結合著作物になっていた。

利用者の Worker に入る名前には、衝突を避けるために接頭辞を付けている。
binding と変数は `DINF_`、クラスは `Dinf` で始まる。
DO のクラス名はデプロイ後に変えると利用者の側で `renamed_classes` の移行が要るので、変えない。

公開は `alpha` の dist-tag で行う。
npm 11.12 の `npm publish --dry-run` は `publishConfig.tag` を無視して `latest` と表示したので、tag は必ず明示する。

```sh
npm publish --tag alpha          # packages/cf-d-infinity と packages/create-cf-d-infinity の両方で実行する
```

2 つのパッケージの版は揃える。CLI は自分と同じ版の `cf-d-infinity` を利用者の `package.json` に書くからである。
セットアップ用の CLI は [packages/create-cf-d-infinity](../create-cf-d-infinity/README.md) にある。

### 計測用の構成

ベンチマークと障害注入の経路は、本番の Worker に含めない。
`wrangler.bench.jsonc` (`src/bench.ts`) が本番の入口に `/bench` と DO のプローブを足した別の Worker である。

```sh
npx wrangler deploy -c wrangler.bench.jsonc --var DINF_API_TOKEN:<t> --var DINF_ADMIN_TOKEN:<a> --durable-objects-code-update-mode immediate
URL=https://... TOKEN=<t> ADMIN_TOKEN=<a> node bench/run.mjs <suite>
URL=https://... TOKEN=<t> ADMIN_TOKEN=<a> node bench/jepsen.mjs        # 本番での黒箱検査 (約 11 分)
```

計測用の構成は Cron Trigger を持たない。
`POST /admin/autoscale/start` (`{ cluster, shards, tickMs, thresholds }`) で負荷によらず一定の周期で判断させ、`POST /admin/autoscale/stop` で止める。
どちらも ADMIN のトークンが要る。

結果は [docs/benchmarks.md](../../docs/benchmarks.md) にある。

### 版を上げるデプロイ

Cloudflare は、デプロイ後も active な DO で旧コードを最大 300 秒動かす。
要求の形式を互換でない形に変えるときは、`src/types.ts` の `PROTOCOL_VERSION` を 2 段階で上げる。
1 段目で受け付ける版の上限を上げたコードを出し、全 DO が入れ替わってから、2 段目で送る版を上げる。
訓練には `DINF_PROTOCOL_ACCEPT` と `DINF_PROTOCOL_SEND` の変数を使う (`bench/jepsen.mjs` が実行中に行う)。

## 構成

| パス | 内容 |
|---|---|
| `src/shard/kernel.ts` | シャードの核。状態を読み書きするのは、ここだけである (rollback-read、検証、anchor 2PC、回復、ライブ移動)。同期で、async の関数を持たない (`test/determinism.test.ts` が確かめる)。要求は、同期の 1 歩 (`xxxStep`) で処理する。1 歩は、frame (待ちをまたいで残るデータ) を見て、終えるか、待ちたいこと (Effect) を返す。待ちの後の確かめ直し (表定義の版、範囲の持ち主) は `enter` にだけあり、文の実行と検証は `enter` が返す印を受け取る。印は frame に入れられないので、待ちの後へ持ち越せない |
| `src/shard/core.ts` | シャードの殻 (`ShardCore`)。核の 1 歩を呼び、返った待ち (相手のシャード、Meta、保存先の確定、行ロック、タイマー) を実行して、同じ 1 歩を先頭から呼び直す。状態は持たない (待ちの合流のための Promise だけを持つ) |
| `src/shard/step.ts` | 核と殻の間の型 (Effect、Step、Fork) |
| `src/shard/rows.ts` | 行イメージ (表定義の列の順のタプル) の読み書き、行の適用と set-based undo、変更の捕捉 (共有の `__cap` に書く trigger) |
| `src/client/db.ts` | Worker 側の入口。OCC の取引、経路決定、scatter |
| `src/entry.ts` | 入口の不変条件、上限 (`ENTRY_LIMITS`)、断り (`BadRequest`)、形を読む部品 |
| `src/decode/hrana.ts`、`http.ts`、`js.ts`、`bookmark.ts` | 入口の解読。外から来たものを、プロトコルごとに 1 度だけ、型のある値か断りにする (pipeline と WebSocket と baton、HTTP の JSON と `/admin`、Service Binding と D1 互換 API の JS の値) |
| `src/client/d1.ts` | D1 互換 API |
| `src/client/hrana.ts` | 解いた Hrana の要求の実行 (HTTP と WebSocket)、WebSocket の接続の終わり、baton の署名 |
| `src/sql/plan.ts` | 文の実行場所の決定、条件の押し下げ |
| `src/sql/ddl.ts` | DDL の解釈、index の配置 |
| `src/sql/scratch.ts` | Worker の中の SQLite (sql.js) |
| `src/sql/lexer.ts`、`parser.ts`、`printer.ts` | SQLite の方言の字句解析、構文解析、文面への出し直し |
| `src/sql/cst.ts` | 構文木の入口。解析の前の書き換え、引数の束縛、定数の読み取り |
| `src/meta.ts` | 表定義と範囲表を記録する epoch の列 (表定義の遷移の prepare、commit、abort と、その期限。範囲の移動の move-start と move-end) |
| `src/catalog.ts` | epoch の列の記録の型と畳み込み (`fold`)、記録を足せる条件 (`refusal`、M21 の Meta の手) |
| `src/value.ts` | 値の格納の型 (INTEGER と REAL)。束縛の関数 `bindTyped` (DO、シミュレータ、Worker の SQLite の 3 つの Backend が通す)。行イメージの要素とタプル (`tupleSql`、`decodeElem`) と、要素を今の値に戻す橋 `fromTypedValue` |
| `src/keys.ts` | キー文字列を作る関数 (`keyString`) と読み戻す関数 (`keyValues`、`keyParams`)。SQLite の型の親和性を写す `storedAs` |
| `src/sql/depth.ts` | 式の木の深さの見積もり (DO の SQLite の上限は 100)。表を作るときに、D∞ が作る文を確かめる |
| `src/routing.ts` | 範囲表と、行の置き場所の計算。置き場所は token (region、65,536 個の slot、その中の 65,536 個の subslot を並べた 40 ビットの整数) で、範囲表は token の区間をシャードに対応させる。いまの区間は、どれも両端が slot の境目にある ([docs/design-subslots.md](../../docs/design-subslots.md) の段 1) |
| `src/autoscaler.ts` | 増設の判断と手順 |
| `src/analytics.ts` | 変更ログの収集と watermark |
| `src/worker.ts` | 本番の入口。DO への配線、認証、HTTP と WebSocket、Cron |
| `src/entrypoint.ts` | Service Binding の入口 `DinfDatabase`。文、batch、対話的な取引を RPC で受ける |
| `src/binding.ts` | アプリ側のクライアント `connect()`。D1 互換 API と取引 |
| `src/cloudflare.ts` | 公開する入口。Worker に組み込むものをまとめて export する |
| `bin/cli.js` | `cf-d-infinity` コマンド (`sql`、`slow`、`status`) |
| `src/bench.ts` | 計測用の入口。ベンチマーク、DO のプローブ、障害注入 |
| `src/listappend.ts` | 黒箱検査の負荷 (リストへの追記) |
| `bench/elle.mjs` | 黒箱の直列化可能性の検査器 (Elle の list-append 方式) |

## テスト

| ファイル | 検査すること |
|---|---|
| `test/basic.test.ts` | SQL の機能、経路決定、取引、グローバル index |
| `test/compat.test.ts` | 本物の SQLite との差分テスト (手書き) |
| `test/fuzz.test.ts` | 本物の SQLite との差分テスト (乱数) |
| `test/slt.test.ts`、`test/slt-more.test.ts` | SQLite の sqllogictest |
| `test/parser.test.ts` | パーサ。受け付けるかどうかを本物の SQLite の構文の判定と比べる。計画の組み立てが読む木の形の見本、文面への出し直し |
| `test/contextual-words.test.ts` | 場所で読み方の変わる語 (結合の語、関数の引数の `ALL`、空の `IN ()`、CR)。結果と列名を本物の SQLite と比べる。基準経路だけの実行でも流す |
| `test/parser-oracle.test.ts` | 入れ替える前のパーサ (`sql-parser-cst`、GPL) との突き合わせ。依存には入れていないので、`npm install --no-save sql-parser-cst@0.33.1` で入れたときだけ動く。`PARSER_CORPUS=<dir>` で試験の全部が解析した文を書き出し、`PARSER_ORACLE_CORPUS=<dir>` で読む |
| `test/entry-fuzz.test.ts` | 入口の乱択の検査。本番の入口 (`worker.ts`、`entrypoint.ts`) をシミュレータの上で動かし、壊れたメッセージを混ぜる。生成器と判定は `test/entry-fuzz.ts`、舞台は `test/entry-world.ts`。入口の規則を 1 つずつ外すと見つかることも確かめる |
| `test/hrana-security.test.ts`、`test/workerd-entry-security.test.ts` | 入口の決まった場面 (シミュレータと、本物の workerd) |
| `test/prod.test.ts` | 本番の Worker への確認。`PROD_URL` があるときだけ動く |
| `test/counterexamples.test.ts` | 設計レビューと形式モデルの反例。欠陥スイッチを入れると壊れ、外すと直ることを確かめる |
| `test/history.test.ts` | ランダムな並行実行が commit 時刻順の直列実行と一致すること (時計のずれ、遅延、再起動あり)。チェッカが欠陥を検出できることも確かめる |
| `test/rollback-read.test.ts` | どの過去時点も正確に再構成できること |
| `test/migration.test.ts` | ライブ移動、`m5b` の反例、Autoscaler の判断 |
| `test/routing.test.ts` | 範囲表。前の 4,096 個の slot の境目で動かすかぎり、token にする前の範囲表と同じ持ち主になること。区間の移動を乱択で重ねても、どの token にも持ち主がちょうど 1 つあること。行の置き場所の値 |
| `test/placement-formats.test.ts` | token の区間にした後の形式。Meta の範囲表と移動の記録、シャードの移動の記録、piece を運ぶ要求の形と、まだ扱えない形 (ブロックを途中で切る移動、グループの一部の piece) を断ること |
| `test/workerd.test.ts` | 本物の workerd と DO の SQLite での結合テスト |
| `test/ddl-concurrent.test.ts`、`test/ddl-harness.ts` | 取引と並行する DDL。index の作成、UNIQUE、DROP、列の追加、分割との競合を乱数の作業負荷で回し、index と表の一致、確定した書き込みの残存、表定義の収束を見る。見つかった欠陥の再現も含む |
| `test/limits.test.ts` | シャード側の上限。結果の行数とバイト数、取引の大きさ、グループの列挙と大きさ |
| `test/health.test.ts` | 保存形式の版と、健全性の判定 |
| `test/review-regressions.test.ts` | 設計レビューで見つかった欠陥の再現。欠陥スイッチで壊れ、外すと直る |
| `test/ops.test.ts` | 遅い文の記録と、`cf-d-infinity` コマンド。miniflare を dev サーバに見立て、dev registry 経由で呼ぶ |
| `test/binding.test.ts` | `DinfDatabase` と `connect()` を workerd の RPC で通す。同じ Worker の中の binding と、別の Worker からの binding の両方 |
| `test/autoscale-cron.test.ts` | Cron から起こした Autoscaler が、負荷のある間だけ alarm で追い、増設し、負荷が止まると静まること |
| `test/d1.test.ts` | D1 互換 API と Drizzle |
| `test/contention.test.ts` | 競合時の取引の失敗率。`CONTENTION=1` のときだけ動く |
| `test/gc.test.ts` | 変更ログと取引記録の GC。窓の外を必要とする読みが黙って間違えないこと、古い COMMIT の拒否 |
| `test/rowcost.test.ts` | 1 操作あたりの課金行数を workerd で数え、上限を検査する。`ROWCOST=1` のときだけ動く |
| `test/protocol.test.ts` | 新旧コードが混在するときの版の検査。値の表現と、範囲の移動が運ぶ形の見本の指紋を、版ごとに持つ |
| `test/elle.test.ts` | 黒箱の検査器が既知の異常 (G0、G1a、G1c、G2、消失、順序の矛盾) を検出すること |
| `test/elle-sim.test.ts` | 黒箱検査をシミュレータで回す。欠陥スイッチを入れた実装で異常を検出すること |
| `test/bench-build.test.ts` | 計測用の構成。障害注入を挟んだ負荷と黒箱検査 |
| `test/analytics.test.ts` | 変更ログから DuckDB まで |
| `test/replay.test.ts` | 並行に流した文を、確定の時刻の順に 1 つの SQLite で再生し、1 文ずつ結果が同じこと (取引の中の DDL を含む) |
| `test/typed-diff.test.ts` | 型のある引数を @libsql/client から流し、値と `typeof` を node:sqlite と比べる。`test/storage-class.test.ts`、`test/key-affinity.test.ts` も値の型とキー |
| `test/upgrade.test.ts` | 保存形式の版ごとの材料 (`test/fixtures/storage/`) から起動して、答え、書き込み、分割、表定義の変更が通ること |
| `test/unique-index-build.test.ts`、`test/rebuild-guard.test.ts`、`test/m21-two-phase.test.ts`、`test/ddl-driver-stops.test.ts`、`test/txn-across-schema-change.test.ts`、`test/migration-tools.test.ts` | 表定義の変更の安全 (モデル M21、M13) と、本物の Drizzle の移行 |
| `test/split-slot.test.ts`、`test/m21-moves.test.ts`、`test/fenced-before-switch.test.ts`、`test/range-returns.test.ts` | 範囲の移動 (モデル M21)。分割を進める側がどの手の前で止まっても子が移動を終えること、表定義の遷移と移動の排他、前の持ち主へ戻る範囲 |
| `test/drizzle-kit.test.ts` | 本物の drizzle-kit が作った移行を、Drizzle の移行で流す |
| `test/closed-stream-locks.test.ts`、`test/unique-pending-cost.test.ts`、`test/add-column-mixed-scan.test.ts` | 2026-11-12 に直した欠陥の再現 |
| `test/determinism.test.ts` | ソースが時計、タイマー、乱数を直に呼ばないこと。同じ seed が同じ実行になること |
| `test/open/` | 見つかっているが直していない欠陥の再現。正しい挙動を期待して書く。既定の実行から外してある (`OPEN=1`) |

モデルの反例ごとの、欠陥のスイッチと、反例をシミュレータで決定的に流す試験の対応は、[docs/model-coverage.md](../../docs/model-coverage.md) にある。
乱択の検査は `scripts/sweep.mjs` で seed を大量に流し、`scripts/fault-table.mjs` で欠陥のスイッチごとにどの検査が見つけるかを表にする。リポジトリの直下の `scripts/nightly.sh` が毎晩新しい seed で流す。`scripts/cloudflare-check.sh` は、一時的な Worker を本物の Cloudflare に置いて workerd の試験を流し、消す (持ち主に頼まれたときだけ流す)。`npm run demo` は、シャードを割りながら取引を続けて答えが変わらないことを見せる。

`Faults` 型のスイッチは検証済みの欠陥を再導入する。
本番の DO は `faults` を渡さないので、すべて無効のまま動く。
反例の再現テストと検査器の検出力の確認に使うので、本体から外していない。

## 未実装

merge、R2 と Container への接続、全シャード復元、follower DO、8 シャードを超える scatter の階層化、semijoin、複数 DB は未実装である。
増設の手順は Autoscaler DO が直接動かしており、Workflows は使っていない。
1 グループは 1 回の RPC で運ぶので、巨大なグループの分割転送も未実装である。
要求の形式を変えるデプロイは、上記の 2 段階の手順に従う。
