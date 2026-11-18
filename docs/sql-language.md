# SQL 言語仕様

状態：試作に実装済み。互換性は本物の SQLite との比較で確かめた
作成日：2026-11-06

## 結論

この DB は SQLite 互換である。
既存の `@libsql/client` は接続先の URL を変えるだけで動き、Drizzle の libSQL と D1 のドライバも動く。
シャードの実行器が SQLite そのものであり、シャードを跨ぐ文も Worker の中の SQLite (WASM) で元の SQL を実行するので、式の意味を再実装していない。

Postgres 互換にしなかったのは、Postgres の構文、型、関数の意味を SQLite の上に再現することになるからである。
互換性の水準がその再現の精度で決まってしまう。

分析の層だけは方言が異なる。
分析クエリは DuckDB が実行するので DuckDB 方言で書き、別の API から発行する。
自動で振り分けない理由は、方言だけでなく鮮度 (2〜5 分) も変わるからである。

## 文の実行場所

利用者は実行場所を意識しなくてよい。
プランナが次の順に選ぶ。

| 文の形 | 実行場所 | 代表的なレイテンシ |
|---|---|---|
| 全表の shard key が同じ値に固定される | そのシャードの SQLite | 31 ms |
| 単純な集約、`ORDER BY LIMIT` | 各シャードで部分実行し Worker で合成 | 63〜68 ms |
| それ以外 | 条件を押し下げて行を集め、Worker の SQLite で元の SQL を実行 | 77〜95 ms |
| シャードを跨ぐ書き込み | 同じく Worker の SQLite で実行し、行の変更を取引で確定 | 105 ms から |

レイテンシは本番の実測で、クライアントと Worker の往復 (17 ms) を含む ([benchmarks.md](./benchmarks.md))。

Worker へ集める行数には上限 (既定 20 万行) があり、超えるとエラーになる。
大きな集計は分析の層へ回す。

## 互換性の確認

SQLite 自身の適合試験 sqllogictest と、本物の SQLite との差分テストを使った。
結果は実装の変更後に毎回取り直す。

| 試験 | 内容 | 結果 |
|---|---|---|
| sqllogictest `select1`〜`select5` | 複雑なサブクエリ | 8,884 クエリが 4 シャードで一致 |
| sqllogictest `random`、`index` | 式、集約、group by、index | 約 17 万クエリが一致 |
| sqllogictest `evidence` | SQLite の文書の各文 | 本物の SQLite と同じ結果 |
| 差分テスト (手書き) | 書き込み、制約、取引、スキーマ変更 | 全スクリプトが一致 |
| 差分テスト (乱数) | 200 シード、3 万文 | 全文が一致 |
| 本番 | `@libsql/client` を通した `select1` | 1,000 クエリが一致 |

`evidence` の `aggfunc` の 4 件は、本物の SQLite でも試験の期待値と一致しない。
試験が書かれた版との差である。

差分テストの検出力は、既知のバグを再導入して確かめた。
「黙って間違う」バグの多くはこの過程で見つかったので、実行経路を変えるときは必ず全部を流す。

## SQLite との差分

### 使えないもの

| 項目 | 理由 |
|---|---|
| TEMP 表と TEMP の view、`ATTACH`、仮想表 (`CREATE VIRTUAL TABLE`。FTS5 など) | DO の SQLite が許可しない、または Worker の SQLite に含まれない。TEMP 表 (`CREATE TEMP TABLE`、`CREATE TABLE temp.x`)、TEMP の view (2026-11-18 から。前は普通の view として記録した) と仮想表は `unsupported:` で断る。DDL の名前に付ける schema は、`main` (書かないのと同じ) を受け付け、`temp` のものはないものとして扱い、ほかの名前は SQLite と同じく `unknown database` で断る |
| trigger、生成列、`CREATE TABLE ... AS SELECT` | 検査が足りないので断る。エラーは `unsupported:` で始まる |
| `ALTER TABLE` の `RENAME COLUMN` と `DROP COLUMN` | 同上 |
| 主キー、shard key、shard key を含まない UNIQUE の列の、BINARY 以外の照合順序 | 同上。行と行き先のシャードを値で決めるので、照合順序で等しい値を同じ行として扱えない。列の定義に書いても (`a TEXT COLLATE NOCASE PRIMARY KEY`)、表の制約に書いても (`PRIMARY KEY (a COLLATE NOCASE)`) 同じである。`COLLATE BINARY` と書いたものは通る |
| 主キーの列に NULL のある行 | 断る。SQLite は INTEGER でない主キーに NULL をいくつでも入れられるが、行を主キーの値で名指しするので区別できない。`INTEGER PRIMARY KEY` に NULL を渡すと rowid が入るのは SQLite と同じである |
| 書き込みの文の中の `sqlite_master` と PRAGMA の関数 (`pragma_table_info(...)` など) | 断る。読みの文の中なら、利用者の表定義について答える (シャードの内部の表は見えない) |
| shard key を含まない、UNIQUE の部分 index と式の index | 断る (`unsupported:`)。シャードをまたぐ UNIQUE の index の表は、列の値だけで項目を作るからである |
| 表の制約の UNIQUE の列の並びに書いた `COLLATE` (`UNIQUE (tenant COLLATE NOCASE, code)`。`COLLATE BINARY` も) | 断る (`unsupported:`)。表定義の UNIQUE は照合順序を持たず、衝突し得る行を集める問いは列の定義の照合順序で比べるからである。列の定義に書いた照合順序は、上の行のとおりである。並びに書いた `ASC`、`DESC`、文字列の literal (`UNIQUE ('code')`) は使える (2026-11-18 まで構文の誤りだった) |
| 文の `OR FAIL` と `OR ROLLBACK` (INSERT と UPDATE)、制約に書いた `ON CONFLICT` (ABORT 以外) | 断る (`unsupported:`)。OR FAIL は衝突した行より前の行の変更を残し、OR ROLLBACK は取引を終え、制約の ON CONFLICT は文の既定の衝突の処理を変える。どれも、D∞ はまだ SQLite と同じに運べない (2026-11-15 に差分の検査が見つけた)。断るのは文の形と表定義で決まる。文に書く `OR IGNORE`、`OR REPLACE`、`REPLACE`、`ON CONFLICT DO` は使える |
| もうある表、view、index の名前と、ASCII でない文字の大文字と小文字だけが違う新しい名前 (`tÉ` があるときの `Té`) | 断る (`unsupported:`。2026-11-18 から。前は `there is already a table named Té` で断った)。SQLite では別の名前だが、D∞ のプランナとカタログは名前の大文字と小文字を Unicode で畳むので、1 つの名前として扱う。断るのは表定義で決まる |
| 名前が `__dinf_` で始まる表 | 断る。D∞ が文に足す CTE の名前 (型つきの読みの `__dinf_r`) と取り違えないためである。列の名前は予約しない。`$` で始まる列名は、行イメージが列名を持たなくなったので使え、`__dinf_` で始まる列名は、文に列の別名を足さなくなったので使える (2026-11-14) |

### DO の SQLite の制限

DO の SQLite には、文の長さ (100 KB)、束縛の変数 (100 個)、複合 SELECT の項 (5 つ、実測) の上限がある。シャードは、実行する文を
束縛のための書き換えの後の形で測り、超える文を実行せずに断る。Worker はそれを受けて、文を基準経路 (Worker の SQLite) で実行し直す。
上限に当たるかは、行がシャードにどう分かれているかで変わるので、断ると成否が置き場所で決まるからである (`src/shard-limits.ts`)。
多行の INSERT は、変数の数と文の長さが収まるように Worker が分けて送る。

| 制限 | 扱い |
|---|---|
| 文の長さ 100 KB、束縛の変数 100 個、複合 SELECT の 5 項 | 基準経路で実行し直す。基準経路では、上限を超える条件は押し下げずに表を丸ごと集めるので、集める量の予算 (16 MB) を超える表では失敗する |
| 文字列と BLOB は 1 つ 2 MB まで | 引数で超える文は基準経路で実行し直す。2 MB を超える値は、シャードに保存できないのでエラーになる |
| `LIKE` と `GLOB` のパターンは 50 バイトまで | エラーになる |
| SQL 関数の引数は 32 個まで | エラーになる |

### 値

| 項目 | 差分 |
|---|---|
| 64 ビットの整数 | 差分はない (2026-11-14 から。`test/int64.test.ts`)。±2^63 の端まで、保存し、引数で渡し、SQL の中で計算し、結果で返し、分割で運び、エクスポートして取り込める (`test/export-import.test.ts`)。Hrana は 10 進の文字列 (`integer`) で運ぶ。D1 互換の API、Service Binding、HTTP の `/sql` と `/batch` の結果の INTEGER は、`intMode` で形を選ぶ (@libsql/client と同じ。2026-11-15 から)。既定の `"number"` は D1 と同じく JS の数で返し、±(2^53 - 1) を超える INTEGER を含む結果は、隣の値に丸めずに誤りにする。`last_row_id` は、`"number"` で JS の数にできなければ (2^53 を超える rowid を明示して入れたとき)、丸めずに「返す rowid がない」として扱う (Service Binding と HTTP の `lastInsertRowid` は `null`、D1 の `meta.last_row_id` は行を入れなかった文と同じ 0)。RETURNING のない INSERT は、SQLite と同じく成功する。`"bigint"` は INTEGER をすべて `bigint` で、`"string"` はすべて 10 進の文字列で返す。指定は `connect(env.DINF_DB, { intMode: "bigint" })`、HTTP の本文の `"intMode": "string"` である。HTTP は JSON なので `"bigint"` を断る。CLI (`npx cf-d-infinity sql`) は、`--param` の数字と、表と `--json` の INTEGER を、桁を落とさずに運ぶ |
| 引数の型 | 差分はない。Hrana は要求に書いた型のまま束縛する (`integer` は INTEGER、`float` は REAL。sqld と同じ。@libsql/client は JS の数を `float`、BigInt と真偽値を `integer` で送る)。型の印と値の JS の型が合わない引数 (`float` の文字列、`integer` の JS の数、base64 でない `blob`、知らない型など) は、文を実行する前に、引数の番号か名前を書いた `ARGS_INVALID` の誤りにする (2026-11-16 から。sqld が引数の誤りに使う code である)。誤りはその要求だけのもので、同じ pipeline のほかの要求と取引は続く。sqld は、そういう本文を JSON として読めず、pipeline の全体を HTTP 400 で断る。D1 互換の API と Service Binding は、安全な整数の JS の数を INTEGER、ほかの数を REAL、`bigint` を INTEGER として束縛する。安全な範囲の外の整数の値の JS の数 (2^60 など) は、渡された double のまま REAL である (INTEGER の列では、型の親和性が整数にする)。JS の数では `5.0` と `5` を見分けられないので、どちらも INTEGER である。型を正確に渡すには、Service Binding の `queryElements(sql, params)` に、引数を要素 (`i5`、`r5.0`、`tabc`、`b00FF`、`null`。エクスポートと同じ形、`docs/storage-format.md`) で渡す (2026-11-16 から。CLI の `--param 5.0` もこれで REAL のまま届く)。`Uint8Array`、`ArrayBuffer`、型つき配列は、そのバイトの BLOB である (D1 は型つき配列を要素ごとに 1 バイトへ切る)。数の配列 (`[65, 66]`) は、D1 互換の API だけが、D1 と同じく、そのバイトの BLOB として受け付ける (2026-11-16 から。D1 の結果は BLOB を数の配列で返すので、それを引数に戻すコードが動く)。受け付けるのは、どの要素も 0 以上 256 未満の JS の数である配列で、空の配列は空の BLOB、整数でない要素は 0 へ向けて切り捨てる (`1.5` は 1)。範囲の外の数 (`256`、`-1`)、NaN、数でない要素は、D1 と同じく `bind` が断る。穴のある配列 (`[, 1]`) は、D1 は `bind` で通して実行のときに落ちるが、D∞ は `bind` が断る (Miniflare 4.20260730.0 のローカルの D1 で測った)。Service Binding (`connect(env.DINF_DB)` の `bind` を含む) と HTTP は、数の配列を断る。HTTP の `/sql` と `/batch` の本文の JSON では、数の literal の型を文面で決める (2026-11-16 から)。数字だけで書いた literal は INTEGER で、64 ビットに収まれば元の数字のまま正確に読む (`9223372036854775807` は丸めない。JS のクライアントが `JSON.stringify` で書いた 2^60 も、数字だけなので INTEGER である)。小数点か指数のある literal (`5.0`、`1e5`、`1e20`) は REAL である。64 ビットに収まらない数字だけの literal は、SQLite がその literal を読むのと同じく REAL である。JS のクライアントの `JSON.stringify` は `5.0` を `5` と書くので、REAL の 5.0 を HTTP で渡すには、本文を文面で書くか、Hrana の `float` を使う。数の literal の元の文面を読めない実行環境 (JSON.parse の source text access のない V8) では、D1 互換の API と同じ規則 (安全な整数は INTEGER、ほかは REAL) で読む。D1 互換の API、Service Binding、HTTP は、値でない引数 (object など。Service Binding と HTTP では配列も。JSON には BLOB を書く形がない) と 64 ビットに収まらない `bigint` を、文を実行する前に誤りにする (`parameter 2 is an array; ...`)。DO の SQLite は JS の数を REAL として束縛し、BigInt を束縛できないので、D∞ が文の中の引数を `(CAST(? AS INTEGER)+0)` に包んで、型を保つ (2^53 を超える INTEGER は 10 進の文字列を包む)。値は、どの経路で答えても、分割で運んでも、型を変えない |
| 結果の数の型 | 差分はない (2026-11-14 から)。整数の値の REAL (5.0 など) は、Hrana の `float` で返る (sqld と同じ)。シャードは結果を型つきで読む (INTEGER と TEXT に印を付けて運ぶ)。REAL の無限大は、Hrana が JSON で運べないので、クライアントの誤りになる (sqld も同じ) |
| NUL (U+0000) を含む TEXT | 差分はない (2026-11-14 から)。どの経路で答えても、全部を返す。Worker の SQLite のドライバは TEXT を最初の NUL で切るので、D∞ は TEXT を BLOB にして読む |
| HTTP の `/sql` と `/batch` の JSON の BLOB と無限大 | 値を JSON の値のまま書くので、BLOB はバイトの番号を鍵にした object (`{"0":0,"1":255}`)、REAL の ±無限大は `null` になる。`hex()` か `quote()` で読むか、Hrana を使う。D1 互換の API と Service Binding は、structured clone で BLOB を `Uint8Array` のまま返す |
| 暗黙の rowid と `INTEGER PRIMARY KEY` の採番 | 一意で増えるが連続しない。削除された番号は再利用しない。接続を跨ぐと順序も保証しない |
| 文の結果の `lastInsertRowid` (D1 の `meta.last_row_id`) | 文が最後に入れた行の rowid で、行を入れなかった文は `null` (D1 の `meta` は 0) である。SQLite の `last_insert_rowid()` と同じく、`REPLACE` が消してから入れた行は入れたことになり、UPSERT の `DO UPDATE` で更新した行と、`OR IGNORE` や `DO NOTHING` が入れなかった行は、ならない。文をどの経路で実行しても同じ値になる (2026-11-16 から。`test/last-insert-rowid.test.ts`、差分の検査が比べる)。違いは 2 つある。SQLite の接続の値は文をまたいで残るが、D∞ は文ごとに返し、`UPDATE` と `DELETE` は `null` である。rowid が行のキーでない表 (`INTEGER PRIMARY KEY` でない主キーの表) の行は、rowid を返さない。D∞ の行は、シャードをまたいで意味のある、そういう rowid を持たないからである |

### 制約

| 項目 | 差分 |
|---|---|
| 外部キー | 強制しない。SQLite の既定と同じである。`PRAGMA foreign_keys = ON` は効かない |
| `INSERT OR IGNORE`、`OR REPLACE`、`ON CONFLICT`、`UPDATE OR IGNORE`、`UPDATE OR REPLACE` | 衝突する行がどのシャードにあっても、SQLite と同じ結果になる。1 シャードで解決できないときは、文を Worker の SQLite で実行し、変更後の行と主キーか UNIQUE の値が同じ行を集め足して、SQLite に解決させる |
| 部分 index、式 index | シャード内の index になる。UNIQUE なら shard key を含む必要がある |
| 予約された名前 | `sqlite_` で始まる名前と、内部の表が使う名前 (`__txn`、`__meta`、`__gidx_` で始まる名前など) は作れない |
| 表、view、index の名前の大文字と小文字 | DDL は、SQLite と同じく、ASCII の大文字と小文字だけを畳んで比べる (2026-11-18 から。`docs/design-unique-keys.md` の「段 1 の続き」)。`DROP TABLE T`、`DROP INDEX IX`、`ALTER TABLE T ...`、`CREATE INDEX i ON T (EMAIL)` は定義が `t` と `email` でも通り、表か view があるときの `CREATE TABLE IF NOT EXISTS T` と `CREATE INDEX IF NOT EXISTS IX` は何もしない。前は、これらを `no such table` などで断っていた。`main.` を付けた名前 (`CREATE TABLE main.x`、`DROP TABLE "main"."x"`) も、SQLite と同じに通る (前は内部の誤りで落ちた。行を読み書きする文では、前から通る)。行を読み書きする文は、まだ ASCII でない文字の大文字と小文字も畳む。`tÉ` しかない表定義で `INSERT INTO "Té"` は、SQLite では `no such table` だが、D∞ は `tÉ` に入れる (`test/open/dml-name-unicode-case.test.ts`) |
| 1 取引の大きさ | 1 シャードに書く変更は、変更前と変更後の行を合わせて UTF-8 で 1 MB まで。超える取引は commit の前に断る |

### 取引

既定は Serializable である。
本物の SQLite は書き込みを 1 本に直列化するが、ここでは行ロックと楽観的な検証を組み合わせている。

| 開始の文 | 読み取り | 書き込み | `COMMIT` の失敗 |
|---|---|---|---|
| `BEGIN IMMEDIATE`、`transaction("write")` | 主キーの読みは行ロックを取り最新を読む | 文の時点で行ロックを取る | 下に挙げた場合に `SQLITE_BUSY` |
| `BEGIN`、`transaction("deferred")` | 開始時点のスナップショット | 文の時点で行ロックを取る | 読んだ行が変わると `SQLITE_BUSY` |

これは本物の SQLite の意味と同じ形である。
`BEGIN IMMEDIATE` は最初に書き込みの権利を取り、素の `BEGIN` は読みから書きへ移るときに `SQLITE_BUSY` になり得る。
読んでから書く取引は `BEGIN IMMEDIATE` を使うのがよい。

`BEGIN IMMEDIATE` の取引の `COMMIT` が `SQLITE_BUSY` になるのは、次の場合である。

- 主キーで読まなかった行 (範囲や条件の読み。ロックを取らず、取引の読み取り時刻のスナップショットで読む) を、別の接続が、取引が読んだ後に書いた。
- 取引が行ロックを失い (取引を 7.5 秒放っておいた、シャードが再起動した、wound-wait で古い取引に奪われた)、その行を、別の接続が書いた。
- 取引が行ロックを全部失っていた間に (シャードの再起動。行が 1 つのシャードにあれば、1 回の再起動で全部を失うので、成否が置き場所で変わり得る)、その表の DDL が確定した。
- 取引が読み書きする範囲が、5 秒のあいだ動き続けた (分割が続いたとき。下の、文の期限。資源の限り)。
- 取引がロックを取って読んだ範囲が、分割で動いた (`rows this transaction read under a lock moved ...`。既知の未解決の欠陥で、行ロックを取って読んだ範囲を新しい持ち主へ分け直す規則が、まだ Worker にない)。

行ロックを 1 つでも持ち続けた取引は、ほかの接続の DDL では失敗しない (DDL のほうが待つ)。シャードの再起動でロックの消えた行の `COMMIT` が、DDL の
書き込みの禁止に当たっても、そのシャードがロックを与え直し、Worker が DDL を取り消させてやり直すので、取引は確定し、DDL はその後で確定する
(2026-11-18 から。`docs/design-refresh-across-move.md` の「Worker 側の残り (2026-11-17)」の 4、モデル M24d)。主キーで読んで取ったロックは、
2PC の確定の間も、確定するまで放さない (同じ日から。前は、確定の前に放し、待っていた書き手が先に確定して、行が 2 つのシャードにあるときだけ
`COMMIT` が失敗した)。

ロックは行ごとで、待ちは SQLite の busy_timeout に相当する 5 秒が上限である。
行ロックは、取引が最後の文を実行してから 5 秒の間は切れない。7.5 秒文を実行しなければ切れる (Worker が落ちたときのため)。
取引のどの文も、取引の全部の行ロックを延ばすので、切れるかどうかは、取引を放っておいた時間だけで決まり、取引の行がどのシャードにあるかには依らない。
行の範囲が分割で動いても、行ロックは行と一緒に新しい持ち主へ動き、取引の lease (延ばした時刻と切れる時刻) をそのまま持つ (2026-11-18 から。`docs/design-refresh-across-move.md` の「不変条件 F の実装」)。ほかの接続の書き込みと DDL は、分割がないときと同じに、取引が終わるまで (lease が切れるまで) 待つ。取引の延長と `ROLLBACK` の unlock は、ロックを取ったシャードから、ロックの動いた先へ届けられる。そのシャードが再起動しても届く。
切れた後は、ほかの接続の書き込みと DDL が待たずに進み、その行が書かれていれば、取引の `COMMIT` が `SQLITE_BUSY` になる。
SQLite の書き込みのロックは、`COMMIT` まで切れない。
待ちの上限 (5 秒) は、ロックが切れるまでの時間 (最大 7.5 秒) より短い。放っておかれた取引の行を、取引の最後の文から 2.5 秒のうちに書こうとした接続と、その表の DDL は、5 秒待って `SQLITE_BUSY` になり得る。やり直せば、ロックが切れた後で通る。
書き込みのロックは、文の経路によらず、文が書いた行のすべてに取る。
主キーで 1 行に絞る文はシャードが文を実行するときに、範囲や条件で書く文 (行を集めて Worker の SQLite で実行する文) は、文を実行した後に書いた行ごとに取る。
後者の文は、取引の読み取り時刻のスナップショットで行を読んで計算するので、読み取り時刻とロックの間に別の接続が同じ行を確定していれば、`COMMIT` が `SQLITE_BUSY` になる。
`BEGIN IMMEDIATE` でも同じである (最新を読むのは主キーの読みだけである)。
`BEGIN IMMEDIATE` の主キーの読みのロックも、文の経路によらず取る。
シャードが実行できない文 (行を集めて Worker の SQLite で実行する文) では、行を集める前にロックを取り、行は取引の読み取り時刻で読む。取引の最初の文なら、読み取り時刻はロックを取った時刻である。
行ロックの待ちは wound-wait で、古いものが先に行を取る。
古さは、取引なら最初にロックを取った時刻、autocommit の書き込みならシャードが受けた時刻で比べ、同じミリ秒なら取引を古いものとする (autocommit はロックを持たず、取引の行を奪わずに待つ)。
autocommit の文は内部でリトライし、`batch` も文が全部分かっているので内部でやり直す (DDL を含む `batch` は、次の「取引の中の DDL」を参照)。
`BEGIN` で始めた対話的な取引のリトライはアプリの責任である。

1 つの取引の文は、受け取った順に 1 つずつ実行する。
Service Binding の取引 (`begin()` が返す取引) と、Worker の中の `Db.begin()` と `transaction(fn)` の取引は、文を並べて受け付ける (ORM の `Promise.all`)。
並べて送った文も、送った順に 1 つずつ実行したのと同じ答えになる (SQLite の 1 つの接続と同じ)。
`COMMIT` と `ROLLBACK` も、前に送った文の後に実行する。
前の文の終わりを待つ時間は、下の文の期限に数えない。

条件で読んだ範囲は、条件に関わる行の変更だけを競合にする。
ただし条件をシャードへ押し下げられない読みは表単位で検証するので、関係のない行の書き込みでも衝突する。

autocommit の読み取りと取引の最初の読み取りでは、開始前に確定した書き込みが別の接続のものでも必ず見える。
複数シャードの読み取りは対象シャードの時計の最大値を読み取り時刻にし、1 シャードの読み取りは未解決の取引を決着させた後の時刻で読むからである。

例外は取引の 2 文目以降である。
読み取り時刻を進められなかった取引は最初のスナップショットのまま読み続けるので、別のシャードに後から確定した書き込みが見えないことがある。
Serializable は保たれ、書き込みがあれば `COMMIT` の検証で競合になる。

取引の途中で範囲の移動 (分割) があっても、取引は続けられる。
動いた行への文は、新しい持ち主へ送る。
動いた範囲を移動の時刻より前の読み取り時刻で読む文も、その読み取り時刻のまま読む (新しい持ち主が、前の持ち主の記録に尋ねて答える)。
だから、読むだけの取引は、移動では失敗しない。
書く取引の `COMMIT` は、移動がないときと同じく、読んだ行が別の接続に変えられていれば `SQLITE_BUSY` になる。
答えも失敗も、行の置き場所では変わらない。
`not owner` でも `migrating` でも失敗することはない。
取引は、分割の前に書いた行も、分割の後の文で見る (`SAVEPOINT` に戻した後も、Hrana の baton で続く取引も)。
読み取り時刻が、変更ログを残す時間 (`LOG_RETAIN_MS`、今は 10 分) より古くなった取引は、移動がなくても、読みが `read too old` で、`COMMIT` が競合で失敗することがある (資源の限り。Hrana ではどちらも `SQLITE_BUSY`)。
文が読み書きする範囲が 5 秒のあいだ動き続けると、文は `SQLITE_BUSY` で失敗し得る (資源の限り。誤りの文は `conflict: busy: ... kept moving for 5 seconds`)。
範囲の移動で断られた文は、範囲表を取り直して、新しい持ち主へ送り直す (新しい範囲表のない断りなら、少し待ってから)。断られてやり直すのは、文の番が来てから 5 秒 (busy_timeout と同じ) までで、その後の断りで `SQLITE_BUSY` になる。前の文の終わりを待つ時間と、表定義の変更が表への書き込みを止めている間に待つ時間は、この 5 秒に数えない。
文の要求は、この期限までの残りを運び、シャードは、期限が来たら、範囲の移動の待ち (受け取り中のシャードの受け取り、行のグループの到着、前の持ち主への尋ね) を終えて断る (2026-11-18。`docs/design-refresh-across-move.md` の「期限と入口の尋ね直し (2026-11-18)」、`specs/m23p_wait_deadline.qnt`)。だから、文は、期限と網の遅れの合計より長くは掛からない (2026-11-18 までは、受け取り中のシャードに待たされる間を期限で切らず、受け取りが長いと、期限より長く待って答えた)。行ロックの待ち (上の、5 秒の busy_timeout) は、この期限とは別に数える。複数のシャードに書く autocommit の文は、中の文と中の確定が、文の 1 つの期限を分け合う。
移動には時間が掛かり (同じ範囲の次の移動は、前の移動を受け取り終えるまで始まらない)、受け取りが長いか、網が要求を同じだけ遅らせ、そのうえ範囲が動き続けたときにだけ、期限に届く。
5 秒より前には失敗せず、移動も網の遅れもなければ失敗しない。
1 つのシャードでは起きないので、置き場所による失敗であり、AGENTS.md の規則 4 の資源の限りとしてここに書く (`docs/design-refresh-across-move.md` の「Worker 側の残り (2026-11-17)」の 3、`specs/m23m_retry_deadline.qnt`)。
`COMMIT` も、同じ期限で、確定をやり直す。
(2026-11-15 に決めた約束を、2026-11-16 に改めた。前の約束では、移動の時刻より前の読み取り時刻で読む文は、読み取り時刻を進め、それまでに読んだ行が別の接続に書かれていれば競合になった。読むだけの取引が移動のために失敗するので改めた (`specs/m23c_old_reads_across_move.qnt`、`docs/design-refresh-across-move.md` の「古い読み」)。2026-11-18 から、今のコードは、この約束を、次に挙げる場合を除いて守る (`docs/design-refresh-across-move.md` の「不変条件 B、C、D の実装」と「不変条件 E の実装」)。動いた行への文は、範囲表を取り直して新しい持ち主へ送る。動いた範囲を移動の時刻より前の読み取り時刻で読む文は、その時刻のまま答える。新しい持ち主が、受け取りの記録をたどって前の持ち主たちに尋ね、自分が受け持ってから適用した、その時刻より前の確定を重ねる。全表の読みは、移動の途中なら、子が受け取り終えるのを待ってから答える。`COMMIT`、読み取り時刻を進める確かめ、取引が読んだ表の `DROP TABLE` の前の確かめは、読んだ範囲を、いまの持ち主へ送り、いまの持ち主は、確かめの窓のうち、受け持ち始める前の部分を、前の持ち主たちに尋ねる。確かめの細かさは、移動がないときと同じで、通らなければ、移動がないときと同じ競合になる。取引の 1 つの文は、計画に使った範囲表が途中で取り替わると、送る前に計画し直し、2 つの範囲表の答えを 1 つの答えに混ぜない (2026-11-17)。守らない場合は、次のとおりである ((1)、(2)、(3)、(4)、(6)、(7) は閉じた)。(5) は、やり直せる誤り (競合、`read too old`。Hrana では `SQLITE_BUSY`) で断る。(1) (2026-11-18 に閉じた) 分割の前に、動く行を書いた SQL の `BEGIN` の取引 (Hrana の baton で続く取引も) は、次の文か `COMMIT` が競合で失敗した。書き込みが行ロックを取り、ロックを取った範囲を新しい持ち主へ移して続ける規則が、Worker になかったからである (下の (2) と同じ)。表を作り直す 1 つの取引で、写した後に、写した範囲が動くと、`DROP TABLE` が同じ競合で失敗したのも、この場合である。いまは、溜めた書き込みは行ごとに持ち、文と `COMMIT` を送るたびに、いまの持ち主へ送り (`docs/design-refresh-across-move.md` の「Worker 側の残り (2026-11-17)」の 1)、書き込みが行ロックを取った範囲も、(2) と同じく、いまの持ち主へ移す。どちらの取引も、誰も書いていなければ確定する (`test/transaction-own-write-moved-before-split.test.ts`、`test/rebuild-across-split.test.ts`)。`Db.begin()` の取引は、同じ日の前の切れから、分割の前に書いた行が動いても、確定まで通る。その前は、書いた行が動いた、という競合で失敗し、Hrana の baton で続く取引は、動いた行の自分の書き込みを見ないか、溜めた書き込みが動いた行を含む全表の読みを断られた (`test/baton-own-write-across-split.test.ts`、`test/baton-write-before-split-wide-read.test.ts`)。(2) (2026-11-18 に閉じた) 分割の前に、動く行を行ロックを取って読んだ取引 (`BEGIN IMMEDIATE` の主キーの読み) は、分割の後の文と `COMMIT` が競合で失敗した。行ロックは、同じ日から行と一緒に新しい持ち主へ動き、ほかの接続の書き込みは、取引が終わるまで待つ。いまは、Worker も断らない。ロックを取って読んだ範囲を、確かめと `COMMIT` に送るたびに、ロックを取った時刻からの窓のまま、いまの持ち主へ送り、いまの持ち主は、窓のうち受け持ち始める前の部分を、前の持ち主たちに尋ねる。取引が lease の切れるまで放っておかれ、その間に別の接続がその行を書いていれば、分割がないときと同じく、`COMMIT` が競合になる。運ばれたロックは、求めも信じもしない (`docs/design-refresh-across-move.md` の「不変条件 F の残り」の「Worker の側の規則 (M23o)」、`test/locked-read-commit-across-split.test.ts`、`test/rehome-locked-reads.test.ts`)。(3) 1 つの文が、範囲の移動で 4 回続けて断られると、文は `not owner` で失敗した。同じ日から、回数を数えず、上の 5 秒の期限のうちはやり直す (`test/whole-table-read-refused-by-four-moves.test.ts`)。(4) (2026-11-18 に閉じた。`docs/design-refresh-across-move.md` の不変条件 E) 移動の後に、動いた表の表定義が変わっても (`ALTER TABLE ... ADD COLUMN`、`ALTER TABLE ... RENAME TO`、`DROP TABLE` と、同じ名前の `CREATE TABLE`)、その変更より前の読み取り時刻で、変更の後の表定義でその表を読む文は、その読み取り時刻のまま答える。前の持ち主の残した行と、受け持つ前の版も、本体の表と同じ書き込みで表定義の変更を受け (名前を変えた表の行は後の名前で、消した表の行は消え、足した列は既定の値を持つ)、表定義の変更を適用していない前の持ち主は、尋ねられたときに適用してから答えるからである。断るのは、移動がないときと同じ場合だけである。その読み取り時刻から表定義の変更までの間に、その表の確定が、読む行を受け持ったシャード (いまの持ち主か、尋ねられた前の持ち主) の変更ログにあれば、`read too old` で断る (変更ログの行は、変更の前の形で、行をその時刻まで戻せない)。取引は、読み取り時刻を進められれば、進めて読み直す。2026-11-18 の 2 つ目の切れから 4 つ目の切れ (不変条件 E) までは、渡した行か受け持つ前の版を残しているシャードが、その表の、変更より前の読み取り時刻の読みを全部断り、取引がまだ何も読んでいなくても、読み取り時刻を進められなかった。(5) 資源の限りとして、前の持ち主が答える移動の前の行は、1 回の尋ねで 16 MB (`GROUP_MAX_BYTES`) までで、超えると `read too old` で断る。移動の途中の全表の読みは、移動を 8 回まで、文の期限まで待ち、それでも受け取り中なら、シャードが `migrating` で断る。Worker は、それを、上の 5 秒の期限のうちは、少し待ってからやり直し、期限の後の断りで `SQLITE_BUSY` にする (利用者に `migrating` は返らない)。移動の前の時刻の読みと確かめも、変更ログを残す時間 (`LOG_RETAIN_MS`) より古ければ、移動がないときと同じく断る。(6) 前の持ち主に尋ねている間に、そのシャードが再起動すると、尋ねたシャードは、`a former owner could not answer the rows before a move` で始まる誤りで断る。同じ日から、Worker は、それを新しい範囲表のない断りと同じく扱い、少し待ってから、文の期限のうちにやり直す。尋ねは、前の持ち主の保存した記録の読みで、断られた要求は何も適用していないからである。(7) (2026-11-18 に閉じた) 前の持ち主に尋ねている間に、範囲が別のシャードへ出て行き、また戻り始めると、戻る移動を受け取り中の持ち主が、文と `COMMIT` を `conflict: group not arrived` で断ることがあった。尋ねの答えが返った後の入口が、戻る移動でまだ届いていない行のグループを断り、届くのを待って尋ね直さなかったからである (生成器 11 が seed 1 から 200 のうち 2 つで、生成器 14 が `COMMIT` の anchor で見つけた)。いまは、入口が尋ね直させ、届くのを待ってから尋ね直す (`test/ask-across-move-and-back-while-receiving.test.ts`)。範囲が出て行って戻ることが続き、1 つの要求の尋ね直しが 8 回を超えると、シャードは `migrating` で断り、Worker は、上の 5 秒の期限のうちはやり直す (前は、競合で失敗した)。)

### 取引の中の DDL

取引の中で DDL を実行すると、先にその取引を確定し、DDL の後の文は新しい取引になる。
MySQL と同じ扱いで、SQLite とは違う。
DDL は全シャードへの適用を伴い、確定した後は取り消せないからである。
先に確定しないと、手元に溜めた書き込みより先に DDL が効く。表を作り直す移行 (新しい表を作る、行を写す、古い表を消す、名前を変える) では、行が失われる。

このため、次の点が SQLite と違う。

- `ROLLBACK` と `ROLLBACK TO` が戻すのは、最後の DDL より後の文だけである。SAVEPOINT も DDL で消える。
- 先に確定できなければ (競合など)、DDL は実行せず、取引は終わる。エラーは DDL の文に返る。
- `batch` (D1 互換 API と Service Binding) は、DDL の位置で区切り、区切りごとに 1 つの取引で実行する。DDL を含む `batch` は「全部か無か」にならない。途中で失敗するとそこで止まり、それより前の区切りと DDL は効いたまま残る。
- 取引が読んだ表を `DROP TABLE` すると (表を作り直す移行の最後)、その表への書き込みを止め、取引が読んだ後に別の接続が書いていないかを全シャードで確かめてから消す。書かれていれば、消さずに競合 (`SQLITE_BUSY`) で失敗する。行は失われないが、移行は失敗し、作りかけの新しい表が残る。アプリの書き込みが多い表を作り直すときは、書き込みの少ない時間に流す。 取引がその表を読んだ後に、読んだ範囲が分割で動いても、確かめは、いまの持ち主が前の持ち主に尋ねて通す (2026-11-18)。同じ取引が写した行 (新しい表への書き込み) も動いても、通る (同じ日から。上の「取引」の (1)。`test/rebuild-across-split.test.ts`)。

Worker の中から使う `Db` の `transaction(fn)` と `begin()` が返す取引オブジェクトの中では、DDL を断る (`unsupported:`)。
`transaction(fn)` は競合すると関数を丸ごと実行し直すので、DDL の前に確定した分を 2 度実行してしまうからである。
SQL の `BEGIN`、Hrana の取引と batch、D1 互換の `batch`、Service Binding の `begin()` と `batch` では、上の規則で実行する。

取引が最初に読むか書くかした後で、別の接続が表定義を変えても、取引は最初の表定義のまま続く。
後から作られた表は見えない (`no such table`)。SQLite で、読み始めた取引から、後で作られた表が見えないのと同じである。
別の接続の DDL が取引を古くするのは、その DDL が、取引の文が頼る表 (読む表、書く表、view の元の表) を変えて確定したときだけである。
別の表の DDL、新しい表を作る DDL、失敗した DDL は、取引を古くしない。
DDL が書き込みを止めている間 (下の「DDL」)、その表への書き込みは待つ。DDL が失敗すれば、待った書き込みはそのまま通る。
頼る表を変えた DDL が確定した後では、その表を読む文と書く文、その表を読んだか書いた後で何かを書いた取引の `COMMIT` が、`SQLITE_BUSY` で断られる。取引をやり直す。
(読むだけの取引の `COMMIT` は、何も確かめないので、いつも通る。)
ただし、index を作るか消すだけの DDL (一意でない列の `CREATE INDEX`、shard key を含まない列への `CREATE UNIQUE INDEX`、`DROP INDEX`) の後は、その表を読む文と、その表を読んだだけの取引の `COMMIT` は通る。書く文 (と `INDEXED BY` でその表の index を名指す文) と、書いた取引の `COMMIT` は断られる。
取引が表の行を書いて行ロックを持っている間は、その表の DDL のほうが待つ。`BEGIN IMMEDIATE` の主キーの読みで取った行ロックも同じである。
表定義を変える DDL だけでなく、index を作るか消すだけの DDL (一意でない `CREATE INDEX`、`DROP INDEX`) も待つ (2026-11-17 までは、待たずに確定し、行を書いた取引の次の書き込みと `COMMIT` が `SQLITE_BUSY` になった)。
DDL が待つのは、DDL を始めてから 5 秒までである。取引がそのうちに確定するか取り消せば、DDL は通る。5 秒を過ぎても取引がロックを持っていれば、DDL が `SQLITE_BUSY` で失敗する。
取引の、その後の文と `COMMIT` は、DDL を待たない。取引の行がどのシャードにあっても、結果は同じである。
SQLite で、書いた取引が書き込みのロックを持つ間、ほかの接続の DDL が busy_timeout (5 秒) まで待つのと同じである。

DDL が行ロックを持つ取引を待っている間に、その表の行ロックを持たない取引が、その表を書こうとするか、`BEGIN IMMEDIATE` でその表の行を主キーで読もうとすると、その文は、DDL が終わるまで待つ。
SQLite で、DDL が書き込みのロックを待つ間に来た書き手が、DDL の後ろで待つのと同じである。
まだ何も読み書きしていない取引 (`BEGIN IMMEDIATE` の最初の読み、書き込みから始める取引) は、待った後、DDL の後の表定義で、そのまま続く。
DDL の前にその表を読んでいた取引は、DDL が確定していれば、その書き込みが `SQLITE_BUSY` になり、DDL が失敗していれば通る。
SQLite では、ロックを持つ取引が確定した時、待っていた DDL と、待っていた書き手の、どちらが先に進むかは決まっていない。この DB では、いつも DDL が先である。
だから、DDL の成否は、DDL を始める前に行ロックを取った取引だけで決まり、後から来た取引にも、取引の行がどのシャードにあるかにも依らない。

SQLite と違うのは、次の 3 つである。

- 読むだけの取引は、SQLite では、ほかの接続の DDL の後も、古い表定義と古い行のまま読み続けられる。この DB では、列を足す、名前を変える、表を消す、シャード内の UNIQUE index か、式か WHERE のある index を作る DDL が確定した後で、その表を読む文が `SQLITE_BUSY` になる。その取引で初めて読む表でも同じである。
- 行ロックは、取引が 7.5 秒文を実行しなければ切れる (上の「取引」)。その後は DDL が待たずに進み、取引のその表への次の文か `COMMIT` が `SQLITE_BUSY` になる。
- Worker の中から使う `Db` の `begin()` と `transaction(fn)` の取引は、`COMMIT` まで行ロックを持たないので、DDL を待たせない。`COMMIT` が `SQLITE_BUSY` になる (`transaction(fn)` と、それを使う D1 互換の `batch` は、自分でやり直す)。DDL が、行ロックを持つほかの取引を待っている間の `COMMIT` も、同じく `SQLITE_BUSY` になる。

### DDL

DDL は 2 相で進む (`docs/design-catalog-epoch.md` の段 3)。
Meta が DDL を「準備中」として記録し、全シャードがそれを適用して確かめに通った後でだけ、確定を記録する。
どこかで通らなければ取り消しを記録し、文を出した側には理由 (行で失敗した文なら SQLite のメッセージ) が返る。
確定するまで、DDL はどの文からも見えない (表定義にも、`sqlite_master` にも、PRAGMA にも現れない)。
確定は、全シャードが準備中の記録を適用した後でだけ記録される。準備中の記録を適用したシャードは、その表への書き込みを止め、確定を適用したシャードは、その表の、それより前の表定義で計画した要求を断るので、完了の後に古い表定義の書き込みが通ることはない。
確定の後でも全シャードへ適用させてから完了を返すが、これは書き込みの禁止を早く解くためである。
シャード数に比例して時間がかかるが、頻度の低い操作なので許容する。

DDL が取引を古くするのは、確定したときだけで、古くなるのは、その DDL が変えた表に頼る取引だけである (`docs/design-catalog-epoch.md` の「表ごとの epoch」)。
失敗した DDL と、ほかの表の DDL は、取引を古くしない。
表の行を書いた取引が行ロックを持っている間は、DDL のほうが、始めてから 5 秒まで待つ (上の「取引の中の DDL」)。

準備中から確定か取り消しまでは、対象の表への書き込みが止まる。止まる DDL は次のとおりである。

| DDL | 書き込みが止まるか |
|---|---|
| `CREATE TABLE`、`CREATE VIEW`、`DROP VIEW` | 止まらない |
| `DROP TABLE`、`ALTER TABLE ... RENAME TO`、`ALTER TABLE ... ADD COLUMN`、`DROP INDEX`、一意でない列だけの `CREATE INDEX` | 止まる。全シャードへの往復の間 |
| `CREATE UNIQUE INDEX`、式か `WHERE` のある `CREATE INDEX` | 止まる。各シャードが既存の行で文を試す間 (行の多い表では、index を 1 度作る時間) |
| shard key を含まない列への `CREATE UNIQUE INDEX` | 止まる。既存の行から index の表を埋める間 (下) |

止まるのは、その表の行を書く文と、その表の行ロックを取る文 (`BEGIN IMMEDIATE` の主キーの読み) である。止まるものは、DDL の種類ごとに決めず、DDL が書き込みの計画を古くする表 (index を作るか消す表を含む) から決まる。
止まっている間の書き込みは待つ (最大 30 秒。待ち切れなければ `SQLITE_BUSY` で、やり直してよい)。
読むか書くかした取引の書き込みも待ち、DDL が失敗すればそのまま通り、確定すれば `SQLITE_BUSY` になる。
その表の行ロックを持つ取引の書き込みだけは待たない (DDL のほうが、その取引を待つ)。
DDL が、行ロックを持つ取引を待っている間も、その表の行ロックを持たない取引の書き込みは、同じに止まる (上の「取引の中の DDL」)。
ロックを取らない読みは止まらない。
2026-11-17 までは、`DROP INDEX` と、一意でない列だけの `CREATE INDEX` は、書き込みを止めなかった。
2026-11-16 までは、止まるのは index を埋める間と、取引が読んだ表の `DROP TABLE` の前だけだった。
`ADD COLUMN` とシャード内の index は止めずに記録し、行があるシャードで失敗したら、記録した後で取り消していた。
取り消すまでの間、ほかの接続は、どこでも効かない表定義で計画した (`test/ddl-driver-stops.test.ts`)。

SQLite が空の表で拒否する文は、記録する前に断る。
Meta が自分の SQLite の空の表で実行して確かめるので、重複した列名や、`STRICT` の表の型の誤りはここで止まる。
行があるシャードでだけ失敗する文 (重複のある列への UNIQUE index、既存の行が反する `CHECK` か `NOT NULL` 付きの `ADD COLUMN`) は、
各シャードが、書き込みを止めた表で文を試して巻き戻し、通らなければ取り消す。表は元のままで、文を出した側には SQLite のメッセージが返る
(重複のある列への `CREATE UNIQUE INDEX` は `UNIQUE constraint failed: <表>.<列>, ...`)。
試して通った文は、確定のときにもう一度実行する。行の多い表へのシャード内の UNIQUE index は、そのため 2 度作られる (書き込みが止まる時間も、その分だけ長い)。

文を出した側が途中で止まっても (Worker の呼び出しの打ち切り)、書き込みの禁止は 5 秒のうちに解け、DDL は取り消される
(文を出した側が、作業の間、期限を延ばし続ける)。延ばし続けても、5 分で打ち切る。書き込みが止まる時間の上限である。

DDL は 1 つずつ進む。別の DDL が準備中の間は、次の DDL は待つ (最大 60 秒。終わらなければ、出し直すよう求める)。
シャードの増設の途中も、DDL を記録しない。最大 60 秒待ち、終わらなければ、出し直すよう求める。
逆に、DDL が準備中の間は、増設が始まらない (Autoscaler は次の判断のときに始める)。
運べない大きさのグループ (16 MB を超える) で止まった増設は、終わるまで表定義の変更を止め続ける (`docs/scaling.md`)。

shard key を含まない列への `CREATE UNIQUE INDEX` は、既存の行から index の表を埋める。
行が止まっているので、埋める作業と並行する書き込みが、index を壊すことはない。index は、出来上がって確定するまで、どの文からも見えない。
1 回の要求で埋めきれない大きさの表では、エラーで止まり、index は作られず、表は元のままである。CREATE TABLE で宣言した UNIQUE は、埋める作業が要らない。

## 分散のための DDL

SQLite の構文に、分散のための宣言は足していない。行は PRIMARY KEY の先頭の列のハッシュで分散し、PRIMARY KEY のない表は
rowid で分散する。先頭の列が同じ行は、表をまたいで同じシャードに載る。

```sql
CREATE TABLE orders (
  tenant_id INTEGER NOT NULL,
  id        INTEGER NOT NULL,
  status    TEXT,
  PRIMARY KEY (tenant_id, id)   -- テナントの行が 1 つのシャードに集まる
);
```

既存のスキーマはそのまま流せる。関連する行を同じシャードに置きたいときは、それを決める列を PRIMARY KEY の先頭に置く。
先頭の列の値の種類が少ない PK (`(type, id)` など) は、同じ値の行が 16 MB を超えると、そのシャードを分割できなくなる。

index の配置は宣言しない。
index は、shard key を含むかどうかにかかわらず、各シャードの中の SQLite index になる。
shard key でない列で引く読みは全シャードへ送り、各シャードが自分の index で引く。
例外は一意性である。
shard key を含まない UNIQUE は 1 つのシャードでは確かめられないので、グローバル index (index のキーで配置する表) を作り、行と同じ取引で保守する。
グローバル index を持つ表の書き込みは 2PC になる。
グローバル index は一意性の保証と、INSERT が衝突し得る行の場所を知るために使い、読みの経路には使わない。

## クライアント

| 種類 | 使い方 |
|---|---|
| `@libsql/client` | `createClient({ url, authToken })`。`https://` なら Hrana over HTTP、`wss://` なら Hrana over WebSocket (hrana2) で話す |
| Drizzle | libSQL または D1 のドライバ。移行 (`migrate`) の前に、記録の表を `drizzleMigrationsTable()` (`cf-d-infinity/client`) の文で作る |
| D1 互換 API | `prepare`、`bind`、`batch`、`withSession` |
| Worker の中から直接 | `Db` クラスの `query`、`transaction` |

Drizzle は、移行の記録の表を `id SERIAL PRIMARY KEY` で作り、記録の INSERT で id を省く。
SERIAL は INTEGER ではないので、SQLite では id に NULL が入る。
この DB は主キーに NULL のある行を断るので、Drizzle が作る前に、id を `INTEGER PRIMARY KEY` にした同じ表を作っておく。

```ts
import { drizzleMigrationsTable } from "cf-d-infinity/client";
await client.execute(drizzleMigrationsTable());          // libSQL。D1 互換なら db.prepare(...).run()
await migrate(drizzle(client), { migrationsFolder: "./drizzle" });
```

better-sqlite3 のような同期 API は提供できない。
ネットワークを跨ぐ DB なので、呼び出しは必ず非同期になる。

Hrana の対話的な取引は、HTTP では取引の状態を baton に載せて持ち回る。
Worker が状態を持たないので、どの Worker が受けても続きを実行できる。
WebSocket では接続を受けた Worker が取引の状態をメモリに持つ。

WebSocket の接続中のメッセージは Worker のリクエストとして課金されない。
シャードへの呼び出しも接続ごとに RPC の session にまとめ、2 秒使わなければ閉じる。
文を多く発行するサーバーからは `wss://` を使うと、1 文あたりのリクエスト課金がほぼなくなる。
session にまとめた呼び出しが本番で別に課金されないことは、まだ計測していない。

## パーサの役割

文の意味は SQLite が解釈するので、Worker のパーサは経路の決定にしか使わない。
パーサは自前で (`src/sql/parser.ts`)、SQLite の文法 (parse.y) に合わせてある。
受け付けるかどうかは、文の一覧を本物の SQLite の構文の判定と比べて確かめている (`test/parser.test.ts`)。
構文の誤りは、SQLite と同じ形の文言 (`near "x": syntax error`、`incomplete input`、`unrecognized token: "x"`) で断る。
文面は、解析の前に書き換えない。
結合の語 (`left`、`right`、`full`、`inner`、`outer`、`cross`、`natural`) は、SQLite と同じ場所で名前として読む: 表、列、index、CTE、`AS` の後ろの別名では名前になり、AS のない別名、型の名前、照合順序の名前、DEFAULT の後ろでは名前にならない (`FROM a LEFT JOIN b` の LEFT は結合の語である)。
関数の引数の `ALL` (`count(ALL x)`) と、空の並びの `x IN ()` も、そのまま読む。
別名のない結果の列名は、SQLite と同じく、式の文面である (`left + 1`、`count(ALL x)`、`x IN ()`)。
2026-11-14 までは、この 3 つと CR を、解析の前に文面を書き換えて読んでいた。語の間に注釈があると見誤り (`a LEFT /* c */ JOIN b` が内部結合になった)、列名も SQLite と違っていた。
結果と列名を SQLite と比べる試験は `test/contextual-words.test.ts` にある。

手書きの解析が表の参照を見落とすと、空の表として黙って誤った結果を返す。
そこで Worker の SQLite では、実行の前に `EXPLAIN` で本物のプランナが開く表を確かめ、足りない表を読み足している。
