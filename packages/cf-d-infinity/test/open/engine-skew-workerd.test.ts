// 未解決 (問題 70): 同じ SQL 構文・関数が、シャードの DO SQLite (手元の workerd 1.20260730.1 = SQLite 3.47.0 相当 +
// 許可リスト + SQLITE_ENABLE_MATH_FUNCTIONS + LIKE/GLOB 50 バイト上限) で実行されるか、Worker の sql.js (1.13.0 =
// SQLite 3.49.1 + extension-functions.c、許可リストなし) で実行されるかによって、成否・値・記憶クラスが変わる。
//
// 計画書の規則 4: 行の置き場所や実行経路 (shard/write vs gather/wasmWrite/view/NeedsReference) で成否や答えが変わっては
// ならない。断るなら文の形か表定義だけで静的に断り、通すならどの経路でも同じ値と同じ記憶クラスを返す。
//
// 持ち主: プランナ / Worker の SQL エンジン境界 (src/sql/plan.ts, src/sql/scratch.ts, src/client/db.ts, src/shard-limits.ts)。
// 2026-11-24 に workerd (Miniflare) 上の実 D∞ で再現を確認。直したら test/ へ移す。
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

// ほかの workerd 試験とバンドルの出力先がぶつからないように分ける。
const BUNDLE = "dist/worker.engine-skew.js";

interface HranaValue {
  type: "null" | "integer" | "float" | "text" | "blob";
  value?: string | number | null;
  base64?: string;
}
type HranaOutcome =
  | { ok: true; rows: HranaValue[][] }
  | { ok: false; error: string };

let mf: Miniflare | undefined;

async function post(path: string, body: unknown, token = "test") {
  const r = await mf!.dispatchFetch(`http://x${path}`, {
    method: "POST",
    body: JSON.stringify(body),
    headers: { authorization: `Bearer ${token}` },
  });
  return { status: r.status, json: (await r.json().catch(() => null)) as any };
}

/** Hrana /v3/pipeline は記憶クラス (integer / float / text / blob / null) を落とさずに返す。 */
async function hrana(sql: string, args: HranaValue[] = []): Promise<HranaOutcome> {
  const r = await post("/v3/pipeline", {
    baton: null,
    requests: [{ type: "execute", stmt: { sql, args } }, { type: "close" }],
  });
  const res = r.json?.results?.[0];
  if (!res) return { ok: false, error: `HTTP ${r.status}: ${JSON.stringify(r.json)}` };
  if (res.type === "error") return { ok: false, error: String(res.error?.message ?? JSON.stringify(res.error)) };
  return { ok: true, rows: res.response.result.rows as HranaValue[][] };
}

/**
 * 2 つの経路の結果を比べる。「どちらも同じ値と記憶クラスで成功」か「どちらも拒否」なら null、
 * 片方だけ成功する・両方成功して値や記憶クラスが違うなら差の説明を返す。
 */
function mismatch(label: string, a: HranaOutcome, b: HranaOutcome): string | null {
  if (a.ok !== b.ok) {
    return `${label}: shard=${a.ok ? JSON.stringify(a.rows) : `ERR(${a.error})`} vs reference=${b.ok ? JSON.stringify(b.rows) : `ERR(${b.error})`}`;
  }
  if (a.ok && b.ok && JSON.stringify(a.rows) !== JSON.stringify(b.rows)) {
    return `${label}: shard=${JSON.stringify(a.rows)} vs reference=${JSON.stringify(b.rows)}`;
  }
  return null;
}

beforeAll(async () => {
  const script = (JSON.parse(readFileSync("package.json", "utf8")) as { scripts: { bundle: string } }).scripts.bundle;
  const args = script.split(" ").slice(1).map((a) => (a.startsWith("--outfile=") ? `--outfile=${BUNDLE}` : a));
  execFileSync("npx", ["esbuild", ...args], { stdio: "inherit" });
  mf = new Miniflare({
    modules: [
      { type: "ESModule", path: "dist/worker.js", contents: readFileSync(BUNDLE, "utf8") },
      { type: "CompiledWasm", path: "dist/sql-wasm.wasm", contents: readFileSync("src/sql-wasm.wasm") },
    ],
    compatibilityDate: "2026-07-01",
    bindings: { DINF_SHARD_COUNT: "4", DINF_API_TOKEN: "test", DINF_ADMIN_TOKEN: "admin-test" },
    durableObjects: {
      DINF_SHARD: { className: "DinfShard", useSQLite: true },
      DINF_META: { className: "DinfMeta", useSQLite: true },
      DINF_AUTOSCALER: { className: "DinfAutoscaler", useSQLite: true },
    },
  });
  await post("/ddl", {
    sql: "CREATE TABLE items(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, email TEXT UNIQUE, n REAL, s TEXT, j TEXT, v, PRIMARY KEY (tenant_id, id))",
  });
  await post("/ddl", { sql: "CREATE VIEW items_v AS SELECT * FROM items" });
  await post("/ddl", { sql: "CREATE TABLE tk(k TEXT PRIMARY KEY, v TEXT)" });
  await post("/ddl", {
    sql: "CREATE TABLE defg(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, email TEXT UNIQUE, v REAL DEFAULT (log(100)), PRIMARY KEY (tenant_id, id))",
  });
  await post("/ddl", {
    sql: "CREATE TABLE rkg(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, email TEXT UNIQUE, PRIMARY KEY (tenant_id, id))",
  });
  await post("/ddl", {
    sql: "CREATE TABLE items_upd(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, email TEXT UNIQUE, v, PRIMARY KEY (tenant_id, id))",
  });
  // 4 シャードで tenant 1 (shard-3) と tenant 2 (shard-2) は別シャードに載る。
  await hrana("INSERT INTO items VALUES (1, 1, 'a@x', 100, 'abc', '[1,2]', 'rowA'), (2, 1, 'b@x', 1.5, 'aBc', '{\"a\":1}', 'rowB')");
  await hrana("INSERT INTO items_upd VALUES (1, 1, 'dup@x', 'rowA'), (2, 1, 'b@x', 'rowB')");
  await hrana("INSERT INTO tk VALUES ('1.5', 'hit')");
}, 60000);

afterAll(async () => {
  await mf?.dispose();
});

describe("problem 70: engine skew between DO SQLite (workerd 3.47) and Worker sql.js (3.49.1)", () => {
  // 1 シャード鍵に固定した読み (kind: "shard" -> DO) と、view / 複数鍵の読み (kind: "gather" -> Worker sql.js) を比べる。
  const checkAll = async (exprs: string[]) => {
    const diffs: string[] = [];
    for (const expr of exprs) {
      const shard = await hrana(`SELECT ${expr} AS r, typeof(${expr}) AS t FROM items WHERE tenant_id = 1`);
      const viaView = await hrana(`SELECT ${expr} AS r, typeof(${expr}) AS t FROM items_v WHERE tenant_id = 1`);
      const multi = await hrana(`SELECT ${expr} AS r, typeof(${expr}) AS t FROM items WHERE tenant_id IN (1, 2) ORDER BY tenant_id LIMIT 1`);
      const d1 = mismatch(`${expr} (shard vs view)`, shard, viaView);
      const d2 = mismatch(`${expr} (shard vs gather)`, shard, multi);
      if (d1) diffs.push(d1);
      else if (d2) diffs.push(d2);
    }
    expect(diffs).toEqual([]);
  };

  it("gives the same outcome on SQLite 3.48+ functions (2/4/5-arg iif and if()) on shard and gather paths", async () => {
    // DO SQLite (3.47) は 2/4/5 引数 iif を wrong number of arguments、if() を no such function で断るが、
    // Worker sql.js (3.49.1) は通す。
    await checkAll(["iif(1, v)", "iif(0, 'x', 1, v)", "iif(0, 'x', 0, 'y', v)", "if(1, v)", "if(1, v, 'no')"]);
  });

  it("gives the same outcome on functions blocked by the DO SQLite authorizer", async () => {
    // DO SQLite は許可リストで not authorized to use function を返すが、Worker sql.js は通す。
    await checkAll([
      "json_pretty(j)",
      "json_error_position(j)",
      "log10(n)",
      "power(n, 2)",
      "subtype(j)",
      "sqlite_version()",
      "sqlite_source_id()",
      "sqlite_compileoption_used('ENABLE_JSON1')",
      "sqlite_compileoption_get(0)",
    ]);
  });

  it("gives the same outcome on sql.js extension-functions.c functions absent from DO SQLite", async () => {
    // sql.js 1.13.0 の wasm は extension-functions.c を組み込んでおり、DO SQLite には存在しない 21 関数を持つ。
    await checkAll([
      "reverse(s)",
      "leftstr(s, 2)",
      "rightstr(s, 2)",
      "padl(s, 5)",
      "padr(s, 5)",
      "padc(s, 5)",
      "proper(s)",
      "replicate(s, 2)",
      "strfilter(s, 'ab')",
      "charindex('b', s)",
      "difference(s, 'abc')",
      "cot(1)",
      "coth(1)",
      "square(3)",
      "atn2(1, 1)",
      "median(n)",
      "stdev(n)",
      "variance(n)",
      "mode(n)",
      "lower_quartile(n)",
      "upper_quartile(n)",
    ]);
  });

  it("returns the same value and storage class for functions whose semantics differ between DO and sql.js", async () => {
    // DO は SQLITE_ENABLE_MATH_FUNCTIONS (log は常用対数、ceil/floor は REAL、sign は INTEGER、非数値文字列は NULL)。
    // sql.js は extension-functions.c (log は自然対数、ceil/floor は INTEGER、sign は REAL、非数値文字列は 0 や先頭数値へ変換)。
    // substr(INT64_MAX, INT64_MIN) は SQLite 3.47 と 3.49 で答えが違う。
    await checkAll([
      "log(100)",
      "log(0)",
      "ceil(1.5)",
      "floor(1.5)",
      "ceil(1e308)",
      "sign(0.5)",
      "cos('abc')",
      "sin('abc')",
      "exp('')",
      "sqrt('2025-01-31')",
      "radians(1e308)",
      "substr(9223372036854775807, -9223372036854775808)",
    ]);
  });

  it("gives the same outcome for the exact same parameterized statement regardless of data or fallback path", async () => {
    const diffs: string[] = [];
    const check = (label: string, a: HranaOutcome, b: HranaOutcome) => {
      const d = mismatch(label, a, b);
      if (d) diffs.push(d);
    };

    // 1. パラメータの大きさによる ShardLimit -> NeedsReference 切り替え (同じ SQL で小引数は DO、2MB 超は sql.js)。
    const qIif = "SELECT iif(1, v) AS r FROM items WHERE tenant_id = ? AND v <> ?";
    check(
      "parameterized iif(1, v) small vs >2MB param",
      await hrana(qIif, [{ type: "integer", value: "1" }, { type: "text", value: "small" }]),
      await hrana(qIif, [{ type: "integer", value: "1" }, { type: "text", value: "a".repeat(2_000_001) }]),
    );

    const qLog = "SELECT log(100) AS r FROM items WHERE tenant_id = ? AND v <> ?";
    check(
      "parameterized log(100) small vs >2MB param",
      await hrana(qLog, [{ type: "integer", value: "1" }, { type: "text", value: "small" }]),
      await hrana(qLog, [{ type: "integer", value: "1" }, { type: "text", value: "a".repeat(2_000_001) }]),
    );

    // 2. TEXT 主キー表への TEXT 引数 (DO) vs REAL 引数 (storedValue undefined -> gather sql.js)。同じ行 '1.5' に当たる。
    check(
      "TEXT sk iif(1, v): TEXT vs REAL param",
      await hrana("SELECT iif(1, v) FROM tk WHERE k = ?", [{ type: "text", value: "1.5" }]),
      await hrana("SELECT iif(1, v) FROM tk WHERE k = ?", [{ type: "float", value: 1.5 }]),
    );
    check(
      "TEXT sk log(100): TEXT vs REAL param",
      await hrana("SELECT log(100) FROM tk WHERE k = ?", [{ type: "text", value: "1.5" }]),
      await hrana("SELECT log(100) FROM tk WHERE k = ?", [{ type: "float", value: 1.5 }]),
    );

    // 3. グローバル UNIQUE を持つ表での UPDATE OR REPLACE: 衝突なしは DO (2.0 / real)、他行と衝突すると NeedsReference -> wasmWrite (4.605... / real)。
    const updSql = "UPDATE OR REPLACE items_upd SET email = ?, v = log(100) WHERE tenant_id = 2 AND id = 1 RETURNING v, typeof(v)";
    check(
      "UPDATE OR REPLACE log(100): no conflict vs global-UNIQUE conflict",
      await hrana(updSql, [{ type: "text", value: "fresh@x" }]),
      await hrana(updSql, [{ type: "text", value: "dup@x" }]),
    );

    // 4. DEFAULT (log(100)) の評価: 通常の INSERT (DO -> 2.0) vs グローバル UNIQUE 表の INSERT OR IGNORE (wasmWrite -> 4.605...)。
    check(
      "DEFAULT (log(100)): INSERT vs INSERT OR IGNORE",
      await hrana("INSERT INTO defg(tenant_id, id, email) VALUES (1, 1, 'u1') RETURNING v"),
      await hrana("INSERT OR IGNORE INTO defg(tenant_id, id, email) VALUES (2, 1, 'u2') RETURNING v"),
    );

    // 5. shard key の式を Worker (sql.js -> 4) と DO (3.47 -> 2) が別々に評価して衝突する INSERT。
    check(
      "computed shard key CAST(log(100) AS INTEGER): INSERT vs INSERT OR IGNORE",
      await hrana("INSERT INTO rkg(tenant_id, id, email) VALUES (CAST(log(100) AS INTEGER), 1, 'e1') RETURNING tenant_id"),
      await hrana("INSERT OR IGNORE INTO rkg(tenant_id, id, email) VALUES (CAST(log(100) AS INTEGER), 2, 'e2') RETURNING tenant_id"),
    );

    expect(diffs).toEqual([]);
  });

  it("gives the same outcome on DO SQLite limits not covered by SHARD_LIMITS (LIKE/GLOB >50B, zeroblob >2.2MB)", async () => {
    // DO SQLite は 51 バイトの LIKE/GLOB を LIKE or GLOB pattern too complex、zeroblob(2200001) を string or blob too big で断るが、
    // SHARD_LIMITS の対象外なので gather 経路の sql.js だけが通す。
    await checkAll([`s LIKE '${"a".repeat(51)}'`, `s GLOB '${"a".repeat(51)}'`, "length(zeroblob(2200001))"]);
  });
});
