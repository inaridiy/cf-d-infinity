// 論理ダンプ (dump・load) の往復。種から表と行を作り、3 つの道で同じ中身に戻ることを確かめる。
//
//   (a) D∞ → バックアップ → ダンプ → node:sqlite。どの表も、行・rowid・記憶クラス・値が D∞ の答えと同じで、sqlite_master が同じ定義を持つ。
//   (b) ダンプ → 読み込み → 別の D∞ (Region の分け方が違う)。同じ中身で、次に自動で採番される rowid が、配った番号より後になる。
//       読み込んだ D∞ をもう 1 度ダンプすると、同じ文面になる。
//   (c) node:sqlite → `sqlite3 .dump` の形の文面 → 読み込み → D∞ → ダンプ → node:sqlite。最初の SQLite と同じ中身になる。
//
// 落ちた種は、同じ種で同じように落ちる:
//   DUMP_SEEDS=7 npx vitest run test/logical-dump.test.ts -t "seed 7"
//   node scripts/sweep.mjs test/logical-dump.test.ts 1 300 --procs 6
import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { decodeManifest } from "../src/backup/format";
import { encodeDataRowKey, nextKeyAfter } from "../src/codec/key";
import { decodeRawRow, isToastPointer } from "../src/codec/row";
import { writeDump, type DumpOptions } from "../src/dump/dump";
import { Loader, LoadError, type LoadOptions, type LoadTarget } from "../src/dump/load";
import { realLiteral } from "../src/dump/sql-text";
import { insertOf, StatementSplitter } from "../src/dump/statements";
import { decodeSstPage, encodeSstPage } from "../src/r2/wal-sst";
import { SqlEngine } from "../src/exec/engine";
import { sqlInt, type SqlValue } from "../src/value";
import { compareStrictResults, SqliteOracle, type OracleResult } from "./oracle/sqlite-oracle";
import { cluster, emptyCluster, type Cluster } from "./sim/backup-fixtures";
import { show } from "./sim/diff-world";
import { dumpOf, int, loadInto, manifestOf, sqliteDump } from "./sim/dump-fixtures";
import { generateWorld, q, type World } from "./sim/dump-world";
import { buildRandomRegionSpans } from "./sim/inmem-txn";
import { spansFromCuts } from "./sim/region-cuts";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.DUMP_SEEDS?.split(",").map(Number) ?? Array.from({ length: 10 }, (_, i) => i + 1);

interface Db {
  run(sql: string, params?: readonly SqlValue[]): Promise<OracleResult> | OracleResult;
}
const lit = (s: string) => `'${s.replaceAll("'", "''")}'`;

/** FTS5 の表が SQLite に作る影の表か。D∞ は持たない。 */
const shadowOf = (virtual: readonly string[], name: string) => virtual.some((v) => ["data", "idx", "content", "docsize", "config"].some((s) => name === `${v}_${s}`));

/** sqlite_master の行 (影の表と、SQLite が自分で持つ表を除く)。 */
async function objectsOf(db: Db): Promise<OracleResult> {
  const all = await db.run("SELECT type, name, tbl_name, sql FROM sqlite_master");
  const text = (v: SqlValue | undefined) => (v as { value: string } | null)?.value ?? "";
  const virtual = all.rows.filter((r) => /^CREATE VIRTUAL TABLE/i.test(text(r[3]))).map((r) => text(r[1]));
  return { columns: all.columns, rows: all.rows.filter((r) => !shadowOf(virtual, text(r[1])) && !/^sqlite_(sequence|stat\d)$/.test(text(r[1]))) };
}

interface SameOptions {
  /** rowid を比べない表 (`sqlite3 .dump` は、隠し rowid を運ばない)。 */
  readonly withoutRowid?: ReadonlySet<string>;
  readonly searches?: World["searches"];
  /** user_version と application_id を比べない (`sqlite3 .dump` は書かない)。 */
  readonly withoutPragmas?: boolean;
  /** 行を比べない表 (ダンプに入らないと分かっているもの)。 */
  readonly notKept?: readonly string[];
}

/** want と got が、同じ定義・同じ行・同じ版の番号を持つことを確かめる。違えば、どこが違うかを投げる。 */
async function sameState(want: Db, got: Db, label: string, options: SameOptions = {}): Promise<void> {
  const check = (what: string, a: OracleResult, b: OracleResult) => {
    const cmp = compareStrictResults(a, b, { sortMode: "rowsort", checkColumnNames: true, distinguishNegZero: true });
    if (!cmp.ok) throw new Error(`${label}: ${what}\n${cmp.diff?.slice(0, 600)}\nwant: ${show(a.rows).slice(0, 300)}\ngot:  ${show(b.rows).slice(0, 300)}`);
  };
  const objects = await objectsOf(want);
  check("sqlite_master", objects, await objectsOf(got));
  for (const [type, nameValue, , sqlValue] of objects.rows) {
    const kind = (type as { value: string }).value;
    if (kind !== "table" && kind !== "view") continue;
    const name = (nameValue as { value: string }).value;
    if (options.notKept?.includes(name)) continue;
    const sql = (sqlValue as { value: string }).value;
    let select = `SELECT * FROM ${q(name)}`;
    if (kind === "table" && !options.withoutRowid?.has(name) && !/\bWITHOUT\s+ROWID\b/i.test(sql)) {
      const columns = (await want.run(`SELECT name FROM pragma_table_info(${lit(name)})`)).rows.map((r) => (r[0] as { value: string }).value.toLowerCase());
      const rowid = ["rowid", "_rowid_", "oid"].find((n) => !columns.includes(n));
      if (rowid) select = `SELECT ${rowid} AS "row id", * FROM ${q(name)}`;
    }
    check(select, await want.run(select), await got.run(select));
  }
  for (const pragma of options.withoutPragmas ? [] : ["PRAGMA user_version", "PRAGMA application_id"]) check(pragma, await want.run(pragma), await got.run(pragma));
  for (const { table, term } of options.searches ?? []) {
    const select = `SELECT rowid FROM ${q(table)} WHERE ${q(table)} MATCH ${lit(`"${term}"`)}`;
    check(select, await want.run(select), await got.run(select));
  }
}

/** 種から決める Region の分け方。表の slot の頭の境と、slot の途中 (行のキー) の境を混ぜる。 */
function regionSpans(rng: SeededRng) {
  const spans = buildRandomRegionSpans(rng.int(1, 1 << 30), rng.pick([1, 2, 5, 12]));
  if (rng.bool(0.3)) return spans;
  const cuts = spans.slice(1).map((s) => s.startKey);
  // 表の、ある slot の途中。rowid の小さい行と大きい行が、別の Region に分かれる。
  const inside = encodeDataRowKey(rng.int(1, 5), rng.int(0, 64), [sqlInt(BigInt(rng.int(1, 3000)))]);
  return cuts.some((c) => Buffer.compare(c, inside) === 0) ? spans : spansFromCuts([...cuts, inside]);
}

/** ダンプの文面のうち、取るたびに変わる行 (見出しと、採番の位置) を除いたもの。 */
const stable = (sql: string) => sql.split("\n").filter((l) => !l.startsWith("-- ") && !l.startsWith("INSERT INTO sqlite_sequence")).join("\n");

async function fromDinf(seed: number) {
  const rng = new SeededRng(seed);
  const world = generateWorld(rng, { nul: true, fts: true, large: seed % 2 === 0, rows: rng.pick([6, 30, 80]) });
  const source = cluster({ seed, regionSpans: regionSpans(rng), prefix: "src" });
  const lite = new SqliteOracle();
  let target: Cluster | undefined;
  try {
    const engine = new SqlEngine(source.client);
    /** AUTOINCREMENT の表が配った番号の最大。 */
    const given = new Map<string, bigint>();
    for (const s of world.steps) {
      const r = await engine.run(s.sql, s.params).catch((e: Error) => {
        throw new Error(`${s.sql}\n${e.stack}`);
      });
      if (s.into !== undefined && r.lastInsertRowid != null && r.lastInsertRowid > (given.get(s.into) ?? 0n)) given.set(s.into, r.lastInsertRowid);
    }
    for (const t of world.tables) {
      if (t.rowid !== "auto" || t.name !== "audit log") continue;
      const n = (await engine.run(`SELECT max(n) FROM "audit log"`)).rows[0]![0];
      if (n) given.set(t.name, int(n));
    }
    await source.run(source.backup({ partBytes: rng.pick([700, 3000, 60_000, 4 << 20]) }).backup("b1"));
    const dumpOptions: DumpOptions = { chunkChars: rng.pick([50, 4096, 65536]), exactReals: rng.bool(0.3) };
    const dump = await dumpOf(source, "b1", dumpOptions);
    expect(dump.summary.notes.map((n) => n.table).sort()).toEqual([...world.notKept].sort());

    // (a) SQLite へ。
    lite.exec(dump.sql);
    // ダンプに入らない索引 (列の値を持たない FTS5 の表) は、引いて比べない。
    const options = { searches: world.searches, notKept: world.notKept };
    await sameState(engine, lite, `seed ${seed} (a) D∞ → SQLite`, options);
    for (const t of world.tables) {
      if (t.rowid !== "auto" || !given.has(t.name)) continue;
      const seq = lite.run("SELECT seq FROM sqlite_sequence WHERE name = ?", [{ tag: "text", value: t.name }]).rows;
      expect(seq.length, `sqlite_sequence of ${t.name}`).toBe(1);
      expect(int(seq[0]![0])).toBeGreaterThanOrEqual(given.get(t.name)!);
    }

    // (b) 別の D∞ へ。
    target = await emptyCluster(source, { seed: seed + 5000, regionSpans: regionSpans(rng) });
    const loaded = await loadInto(target, dump.sql, {
      chunk: rng.pick([7, 500, 65_536]),
      workers: rng.pick([1, 2, 3]),
      batchStatements: rng.pick([1, 3, 64, 256]),
      batchBytes: rng.pick([200, 20_000, 1 << 20]),
    });
    expect(loaded.skipped).toEqual({ "transaction control": 2 });
    const back = new SqlEngine(target.newWorker());
    await sameState(engine, back, `seed ${seed} (b) D∞ → D∞`, options);
    // 読み込んだ先のダンプは、同じ文面になる。
    await target.run(target.backup({ partBytes: rng.pick([900, 50_000]) }).backup("b2"));
    expect(stable((await dumpOf(target, "b2", dumpOptions)).sql)).toBe(stable(dump.sql));
    // 次の rowid。どの Worker から足しても、読み込んだ行より後で、AUTOINCREMENT の表では、取った側が配った番号より後になる。
    // Worker どうしでは順にならない (Worker ごとに番号の範囲を予約する) ので、読み込んだ直後の最大と比べる。
    const floors = new Map<string, bigint>();
    for (const t of world.tables) {
      if (t.rowid === "none") continue;
      const v = (await back.run(`SELECT max(${t.rowidName}) FROM ${q(t.name)}`)).rows[0]![0];
      const known = [...(v ? [int(v)] : []), ...(t.rowid === "auto" && given.has(t.name) ? [given.get(t.name)!] : [])];
      if (known.length) floors.set(t.name, known.reduce((a, b) => (a > b ? a : b)));
    }
    const fresh = new SqlEngine(target.newWorker());
    for (const t of world.tables) {
      const floor = floors.get(t.name);
      if (floor === undefined) continue;
      const s = t.fresh();
      lite.run(s.sql, s.params);
      expect(int(lite.run("SELECT last_insert_rowid()").rows[0]![0]), `next rowid of ${t.name} in SQLite`).toBeGreaterThan(floor);
      for (const db of [fresh, back, fresh]) {
        const again = t.fresh();
        const { lastInsertRowid } = await db.run(again.sql, again.params);
        expect(lastInsertRowid, `next rowid of ${t.name} in D∞`).toBeGreaterThan(floor);
      }
    }
  } finally {
    lite.close();
    target?.close();
    source.close();
  }
}

async function fromSqlite(seed: number) {
  const rng = new SeededRng(seed ^ 0x5eed);
  const world = generateWorld(rng, { nul: false, fts: false, large: seed % 3 === 0, rows: rng.pick([6, 30, 80]), moderateReals: true });
  const first = new SqliteOracle();
  const second = new SqliteOracle();
  const c = cluster({ seed, regionSpans: regionSpans(rng), prefix: "c" });
  try {
    for (const s of world.steps) {
      try {
        first.run(s.sql, s.params);
      } catch (e) {
        throw new Error(`${s.sql}\n${(e as Error).stack}`);
      }
    }
    const text = sqliteDump(first.db);
    await loadInto(c, text, { chunk: rng.pick([11, 3000, 65_536]), workers: rng.pick([1, 2]), batchStatements: rng.pick([2, 64, 256]) });
    await c.run(c.backup({ partBytes: rng.pick([700, 60_000]) }).backup("b1"));
    second.exec((await dumpOf(c, "b1", { exactReals: rng.bool(0.3) })).sql);
    const hidden = new Set(world.tables.filter((t) => t.rowid === "hidden").map((t) => t.name));
    await sameState(first, second, `seed ${seed} (c) SQLite → D∞ → SQLite`, { withoutRowid: hidden, withoutPragmas: true });
    // AUTOINCREMENT の番号は、戻らない。
    const sequences = first.run("SELECT 1 FROM sqlite_master WHERE name = 'sqlite_sequence'").rows.length ? first.run("SELECT name, seq FROM sqlite_sequence").rows : [];
    for (const [name, seq] of sequences) {
      const after = second.run("SELECT seq FROM sqlite_sequence WHERE name = ?", [name!]).rows;
      expect(after.length, `sqlite_sequence of ${(name as { value: string }).value}`).toBe(1);
      expect(int(after[0]![0])).toBeGreaterThanOrEqual(int(seq));
    }
  } finally {
    first.close();
    second.close();
    c.close();
  }
}

describe("論理ダンプの往復", () => {
  for (const seed of SEEDS) {
    it(`D∞ から: seed ${seed}`, () => fromDinf(seed), 120_000);
    it(`SQLite から: seed ${seed}`, () => fromSqlite(seed), 120_000);
  }

  // REAL の literal は、SQLite が読むと同じ数に戻る。指数の端の数も、最短の 10 進で書けない数も。
  for (const seed of SEEDS)
    it(`REAL の文面: seed ${seed}`, () => {
      const rng = new SeededRng(seed);
      const lite = new SqliteOracle();
      const view = new DataView(new ArrayBuffer(8));
      try {
        const values = Array.from({ length: 4000 }, (_, i) => {
          for (;;) {
            // 半分は全てのビットが乱数 (指数の端が多い)、半分は指数が中ほどの数。
            view.setUint32(0, rng.nextUint32());
            view.setUint32(4, rng.nextUint32());
            if (i % 2) view.setUint16(0, (view.getUint16(0) & 0x800f) | ((1023 - 250 + rng.int(0, 500)) << 4));
            const x = view.getFloat64(0);
            if (Number.isFinite(x)) return x;
          }
        });
        for (const exact of [false, true])
          for (let at = 0; at < values.length; at += 400) {
            const chunk = values.slice(at, at + 400);
            const row = lite.db.prepare(`SELECT ${chunk.map((x) => realLiteral(x, exact)).join(", ")}`);
            row.setReturnArrays(true);
            const got = row.get() as unknown as number[];
            chunk.forEach((x, i) => {
              if (!Object.is(got[i], x)) throw new Error(`${realLiteral(x, exact)} reads back as ${got[i]}, not ${x} (exact=${exact})`);
            });
          }
      } finally {
        lite.close();
      }
    });
});

// ---- 決まった入力の試験 ----

/** 小さいデータベースを作って、バックアップを取る。大きい値は、行とチャンクが別の部品に分かれる。 */
async function small() {
  const source = cluster({ seed: 3, regions: 2, prefix: "src" });
  const engine = new SqlEngine(source.client);
  for (const sql of [
    "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, a, b)",
    "CREATE TABLE h(k TEXT PRIMARY KEY, v)",
    "INSERT INTO t(a, b) VALUES(1.0, 'one'), (1, 'nul' || char(0) || 'tail'), (2.5, x'00ff'), (9223372036854775807, NULL)",
    "DELETE FROM t WHERE id = 4",
    "INSERT INTO h VALUES('a', 1), ('b', 2), ('c', 3)",
    "PRAGMA user_version = 9",
  ])
    await engine.run(sql);
  await engine.run("INSERT INTO t(a, b) VALUES(?, ?)", [{ tag: "text", value: "big" }, { tag: "blob", value: new Uint8Array(1_300_000).fill(5) }]);
  // 最後に配った番号 (6) の行を消す。残った行の最大は 5。
  await engine.run("INSERT INTO t(a) VALUES('last')");
  await engine.run("DELETE FROM t WHERE id = 6");
  await source.run(source.backup({ partBytes: 600 }).backup("b1"));
  return { source, engine };
}

describe("論理ダンプ: 壊れたバックアップと、検査が欠落に気付くこと", () => {
  it("無い部品・目録と合わない部品・チャンクの欠けた行では、COMMIT を書かずに断る", async () => {
    const { source } = await small();
    try {
      const manifest = manifestOf(source, "b1");
      const parts = manifest.parts.filter((p) => p.key !== null);
      expect(parts.length).toBeGreaterThan(4);
      const attempt = async (m: typeof manifest, readPart: (key: string) => Uint8Array | null) => {
        let text = "";
        const error = await writeDump(m, { readPart: async (key) => readPart(key) }, (t) => void (text += t), { chunkChars: 1 }).then(
          () => null,
          (e: Error) => e,
        );
        return { text, error };
      };
      const get = (key: string) => source.backups.objects.get(key) ?? null;
      expect((await attempt(manifest, get)).error).toBeNull();

      const victim = parts[2]!.key!;
      const missing = await attempt(manifest, (key) => (key === victim ? null : get(key)));
      expect(missing.error?.message).toMatch(new RegExp(`backup part ${victim} is missing`));
      expect(missing.text).not.toMatch(/COMMIT/);

      const flipped = await attempt(manifest, (key) => {
        const bytes = get(key)!.slice();
        if (key === victim) bytes[bytes.length - 1]! ^= 1;
        return bytes;
      });
      expect(flipped.error?.message).toMatch(/does not match its manifest/);
      expect(flipped.text).not.toMatch(/COMMIT/);
      // 別の部品の中身 (正しい形の部品だが、目録の SHA-256 と合わない)。
      const swapped = await attempt(manifest, (key) => get(key === victim ? parts[0]!.key! : key));
      expect(swapped.error?.message).toMatch(/does not match its manifest/);

      // チャンクだけの部品を、空の区間に差し替えた目録。行は読めるが、その値が揃わない。
      const chunkOnly = parts.find((p) => {
        const page = decodeSstPage(get(p.key!)!);
        return page.latest.length === 0 && (page.overflowLatest?.length ?? 0) > 0;
      })!;
      expect(chunkOnly).toBeDefined();
      const holed = { ...manifest, parts: manifest.parts.map((p) => (p === chunkOnly ? { ...p, key: null, rows: 0, bytes: 0, sha256: null } : p)) };
      const torn = await attempt(holed, get);
      expect(torn.error?.message).toMatch(/TOAST chunk|ends inside a row/);
      expect(torn.text).not.toMatch(/COMMIT/);

      // 行の後ろにチャンクが無く、別の行が続く部品 (目録の SHA-256 と行数は、その部品に合わせてある)。
      const pages = parts.map((p) => ({ part: p, page: decodeSstPage(get(p.key!)!) }));
      const bigRow = pages.find(({ page }) => page.latest.some((r) => r.value!.length < 200 && decodeRawRow(r.value!).some(isToastPointer)))!;
      const later = pages[pages.indexOf(bigRow) + 1]!.page.overflowLatest![0]!;
      const forged = encodeSstPage({ latest: [...bigRow.page.latest, { ...bigRow.page.latest.at(-1)!, key: nextKeyAfter(later.key) }], undo: [], outcomes: [] });
      const relisted = {
        ...manifest,
        parts: manifest.parts.map((p) => (p === bigRow.part ? { ...p, rows: bigRow.page.latest.length + 1, bytes: forged.length, sha256: createHash("sha256").update(forged).digest("hex") } : p)),
      };
      const stray = await attempt({ ...relisted, bytes: relisted.parts.reduce((n, p) => n + p.bytes, 0), rows: relisted.parts.reduce((n, p) => n + p.rows, 0) }, (key) => (key === bigRow.part.key ? forged : get(key)));
      expect(stray.error?.message).toMatch(/lacks a TOAST chunk of one of its rows/);
      expect(stray.text).not.toMatch(/COMMIT/);

      // 部品の欠けた目録と、知らない形式の目録は、目録を読む所で断る。
      const encode = (m: unknown) => new TextEncoder().encode(JSON.stringify(m));
      expect(() => decodeManifest(encode({ ...manifest, parts: manifest.parts.slice(0, -1) }))).toThrow(/does not list every part/);
      expect(() => decodeManifest(encode({ ...manifest, format: 1 }))).toThrow(/format 1; this version reads format/);
    } finally {
      source.close();
    }
  });

  it("陰性対照: 型・NUL の後ろ・rowid・行・番号を落とした文面を、検査が見つける", async () => {
    const { source, engine } = await small();
    try {
      const { sql } = await dumpOf(source, "b1");
      const verdict = async (text: string) => {
        const lite = new SqliteOracle();
        try {
          lite.exec(text);
          return await sameState(engine, lite, "control").then(
            () => "same",
            (e: Error) => e.message,
          );
        } finally {
          lite.close();
        }
      };
      expect(await verdict(sql)).toBe("same");
      const mutate = (from: string | RegExp, to: string) => {
        const out = sql.replace(from, to);
        expect(out, String(from)).not.toBe(sql);
        return out;
      };
      // REAL の 1.0 を INTEGER の 1 に。
      expect(await verdict(mutate("VALUES(1,1.0,", "VALUES(1,1,"))).toMatch(/expected REAL\(1\).*actual INT\(1\)/s);
      // NUL の後ろを落とす (`sqlite3 .dump` と同じ落とし方)。
      expect(await verdict(mutate(/CAST\(X'6E756C007461696C' AS TEXT\)/, "'nul'"))).toMatch(/expected TEXT\("nul\\u0000tail"\).*actual TEXT\("nul"\)/s);
      // 隠し rowid を落とす (SQLite が 1 から振り直す)。
      expect(await verdict(sql.replaceAll(/INSERT INTO "h"\(rowid,"k","v"\) VALUES\(\d+,/g, 'INSERT INTO "h"("k","v") VALUES('))).toMatch(/SELECT rowid AS "row id", \* FROM "h"/);
      // 行を 1 つ落とす。
      expect(await verdict(mutate(/INSERT INTO "h"[^\n]*'b',2\);\n/, ""))).toMatch(/row count mismatch: expected 3, actual 2/);
      // 大きい値の 1 バイトを変える。
      expect(await verdict(mutate("0505050505", "0505050605"))).toMatch(/FROM "t"/);
      expect(await verdict(mutate("PRAGMA user_version=9;\n", ""))).toMatch(/PRAGMA user_version/);
      // AUTOINCREMENT の番号を落とすと、SQLite は、取った側が配って消した番号 (6) をもう 1 度配る。ダンプは、その後から続ける。
      const next = (text: string) => {
        const lite = new SqliteOracle();
        try {
          lite.exec(text);
          lite.run("INSERT INTO t(a) VALUES('next')");
          return int(lite.run("SELECT last_insert_rowid()").rows[0]![0]);
        } finally {
          lite.close();
        }
      };
      expect(next(sql)).toBeGreaterThan(6n);
      expect(next(mutate(/INSERT INTO sqlite_sequence[^\n]*\n/, ""))).toBe(6n);
    } finally {
      source.close();
    }
  });

  it("ダンプに入らないものは、文面と要約に書く: 列の値を持たない FTS5 と、元の表のない外部コンテンツ", async () => {
    const source = cluster({ seed: 4, regions: 1, prefix: "src" });
    try {
      const engine = new SqlEngine(source.client);
      for (const sql of [
        "CREATE VIRTUAL TABLE bare USING fts5(t, content='')",
        "CREATE VIRTUAL TABLE gone USING fts5(body, content='nowhere', content_rowid='id')",
        "CREATE TABLE narrow(id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE VIRTUAL TABLE wrong USING fts5(body, content='narrow', content_rowid='id')",
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE VIRTUAL TABLE good USING fts5(body, content='docs', content_rowid='id')",
        "INSERT INTO bare(rowid, t) VALUES(1, 'alpha')",
        "INSERT INTO docs VALUES(1, 'alpha beta'), (2, 'gamma'), (3, 'alpha')",
        "INSERT INTO good(rowid, body) VALUES(1, 'alpha beta'), (3, 'alpha')",
      ])
        await engine.run(sql);
      await source.run(source.backup().backup("b1"));
      const { sql, summary } = await dumpOf(source, "b1");
      expect(summary.notes.map((n) => [n.table, n.message.replace(/\. The table is created empty$/, "")])).toEqual([
        ["bare", "contentless fts5 table: it holds only an index, which is not in this dump"],
        ["gone", 'external-content fts5 table: its index is not in this dump, because its content table "nowhere" does not exist'],
        ["wrong", 'external-content fts5 table: its index is not in this dump, because its content table "narrow" has no column "body"'],
      ]);
      for (const table of ["bare", "gone", "wrong"]) expect(sql).toMatch(new RegExp(`^-- "${table}": `, "m"));
      // 元の表のある外部コンテンツは、索引にあった rowid の分だけ、元の表から作り直す (2 は索引に無かった)。
      expect(sql).toContain('INSERT INTO "good"(rowid,"body") SELECT "id","body" FROM "docs" WHERE "id" IN (1,3);');
      const lite = new SqliteOracle();
      try {
        lite.exec(sql);
        expect(lite.run(`SELECT rowid FROM good WHERE good MATCH 'alpha' ORDER BY rowid`).rows.map((r) => int(r[0]))).toEqual([1n, 3n]);
        expect(lite.run(`SELECT rowid FROM good WHERE good MATCH 'gamma'`).rows).toEqual([]);
      } finally {
        lite.close();
      }
    } finally {
      source.close();
    }
  });
});

describe("論理ダンプの読み込み (load)", () => {
  /** 送られたものを覚えるだけの送り先。fail が真を返した束は、失敗させる。 */
  function recorder(fail: (stmts: readonly { sql: string }[]) => Error | null = () => null, objects = 0) {
    const calls: string[] = [];
    const target: LoadTarget = {
      objects: async () => objects,
      execute: async (stmt) => {
        const e = fail([stmt]);
        if (e) throw e;
        calls.push(`execute ${stmt.sql}`);
      },
      batch: async (stmts) => {
        const e = fail(stmts);
        if (e) throw e;
        calls.push(`batch ${stmts.map((s) => s.sql + (s.args?.length ? ` [${show([s.args])}]` : "")).join(" | ")}`);
      },
      raiseRowid: async (table, after) => void calls.push(`raise ${table} ${after}`),
    };
    return { calls, target };
  }
  const feed = async (target: LoadTarget, sql: string, options: LoadOptions = {}, chunk = 5) => {
    const loader = new Loader(target, options);
    for (let at = 0; at < sql.length; at += chunk) await loader.push(sql.slice(at, at + chunk));
    return loader.finish();
  };

  it("文の分け方は、文面をどこで切って渡しても同じ: 引用・注釈・トリガの本体の中の ; では切らない", () => {
    const text = [
      "PRAGMA foreign_keys=OFF;",
      "BEGIN TRANSACTION;",
      "CREATE TABLE \"a;b\"(x TEXT DEFAULT ';', [y;z] INT, `q;` BLOB); -- trailing; comment",
      "/* block; comment\n spanning; lines */ INSERT INTO t VALUES('it''s; here', \"x;\", ';--', '/*');",
      "INSERT INTO t VALUES(1, 'two\nlines; and -- no comment\r\n', x'00', 1e-5, -3);",
      "CREATE TRIGGER tr AFTER INSERT ON t BEGIN\n  INSERT INTO log VALUES('; END;', new.x);\n  SELECT CASE WHEN new.x THEN 1 ELSE 2 END;\n  UPDATE t SET x = x - 1 WHERE x / 2 > 1; -- c;\nEND;",
      "CREATE TEMP TRIGGER t2 BEFORE DELETE ON t BEGIN SELECT 1; END;",
      "EXPLAIN CREATE TRIGGER t3 AFTER DELETE ON t BEGIN SELECT 1; END;",
      ";;",
      "CREATE VIEW \"end\" AS SELECT 1 AS \"create\", 2 AS trigger;",
      "SELECT 1 - -1, 5 / 2, '-', '/';",
      "COMMIT;",
      "SELECT 'no semicolon at the end' -- last",
    ].join("\n");
    const split = (size: number) => {
      const s = new StatementSplitter();
      const out = [];
      for (let at = 0; at < text.length; at += size) out.push(...s.push(text.slice(at, at + size)));
      return [...out, ...s.end()];
    };
    const whole = split(text.length);
    expect(whole.map((s) => s.sql.trim().split("\n")[0]!.slice(0, 28))).toEqual([
      "PRAGMA foreign_keys=OFF;",
      "BEGIN TRANSACTION;",
      'CREATE TABLE "a;b"(x TEXT DE',
      "INSERT INTO t VALUES('it''s;",
      "INSERT INTO t VALUES(1, 'two",
      "CREATE TRIGGER tr AFTER INSE",
      "CREATE TEMP TRIGGER t2 BEFOR",
      "EXPLAIN CREATE TRIGGER t3 AF",
      'CREATE VIEW "end" AS SELECT ',
      "SELECT 1 - -1, 5 / 2, '-', '",
      "COMMIT;",
      "SELECT 'no semicolon at the ",
    ]);
    expect(whole.map((s) => s.line)).toEqual([1, 2, 3, 5, 6, 9, 14, 15, 17, 18, 19, 20]);
    expect(whole[5]!.sql.trim().endsWith("END;")).toBe(true);
    for (const size of [1, 2, 3, 7, 16, 61]) expect(split(size), `chunks of ${size}`).toEqual(whole);
  });

  it("literal だけの 1 行の INSERT は、値を引数にして送る。ほかの文は、文面のまま送る", () => {
    const args = (sql: string) => {
      const r = insertOf(sql);
      return r && "args" in r ? `${r.sql} [${show([r.args])}]` : r ? `text into ${r.table}` : null;
    };
    expect(args("INSERT INTO t VALUES(1,-2,1.0,-0.0,1e3,'it''s',X'00ff',NULL,null);")).toBe(
      "INSERT INTO t VALUES(?,?,?,?,?,?,?,?,?) [(INT(1), INT(-2), REAL(1), REAL(-0.0), REAL(1000), TEXT(\"it's\"), BLOB(0x00ff), NULL, NULL)]",
    );
    expect(args('insert or replace into "a b"("x", [y]) values ( 9223372036854775807 , -9223372036854775808, 9223372036854775808, 9e999, -9e999 )')).toBe(
      'insert or replace into "a b"("x", [y]) values(?,?,?,?,?) [(INT(9223372036854775807), INT(-9223372036854775808), REAL(9223372036854776000), REAL(Infinity), REAL(-Infinity))]',
    );
    expect(args("INSERT INTO main.t VALUES(CAST(X'6100' AS TEXT), .5, 5., +7)")).toBe('INSERT INTO main.t VALUES(?,?,?,?) [(TEXT("a\\u0000"), REAL(0.5), REAL(5), INT(7))]');
    // 改行と復帰は、sqlite3 のシェルと同じ replace() の形で来る。値にして送る。
    expect(args("INSERT INTO t VALUES(replace(replace('a\\nb\\rc''\\n','\\r',char(13)),'\\n',char(10)), replace('x(lf0)y','(lf0)',char(10)))")).toBe(
      'INSERT INTO t VALUES(?,?) [(TEXT("a\\nb\\rc\'\\n"), TEXT("x\\ny"))]',
    );
    // 式・2 行・後ろに続く句・読めない数は、文面のまま。
    for (const sql of [
      "INSERT INTO t VALUES(replace('a','b','c'))",
      "INSERT INTO t VALUES(replace('a','b',char(10,13)))",
      "INSERT INTO t VALUES(lower('A'))",
      "INSERT INTO t VALUES(1),(2)",
      "INSERT INTO t VALUES(1) ON CONFLICT DO NOTHING",
      "INSERT INTO t VALUES(1) RETURNING *",
      "INSERT INTO t VALUES((3602879701896397/4503599627370496.0/8.0))",
      "INSERT INTO t VALUES(0x10)",
      "INSERT INTO t VALUES(1_000)",
      "INSERT INTO t VALUES(-'a')",
      "INSERT INTO t VALUES(CAST(X'ff' AS TEXT))",
      "INSERT INTO t SELECT 1",
      "INSERT INTO t DEFAULT VALUES",
    ])
      expect(args(sql), sql).toBe("text into t");
    expect(args("UPDATE t SET a = 1")).toBeNull();
    expect(args("  -- c\n /* d */ REPLACE INTO sqlite_sequence VALUES('t', 5);")).toBe('REPLACE INTO sqlite_sequence VALUES(?,?) [(TEXT("t"), INT(5))]');
  });

  it("行は束で、定義は 1 つずつ送る。BEGIN・COMMIT・ANALYZE・統計の行は送らず、sqlite_sequence は採番の位置を進める", async () => {
    const { calls, target } = recorder();
    const summary = await feed(
      target,
      "PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;\nCREATE TABLE t(a);\nINSERT INTO t VALUES(1);\nINSERT INTO t VALUES(2);\nINSERT INTO t VALUES(3);\nUPDATE t SET a = a + 1;\n" +
        "ANALYZE sqlite_schema;\nINSERT INTO sqlite_stat1 VALUES('t',NULL,'3');\nDELETE FROM sqlite_sequence;\nINSERT INTO sqlite_sequence VALUES('t',41);\nDELETE FROM t WHERE a = 2;\nCREATE INDEX i ON t(a);\nCOMMIT;\n",
      { batchStatements: 2 },
    );
    expect(calls).toEqual([
      "execute PRAGMA foreign_keys=OFF;",
      "execute CREATE TABLE t(a);",
      "batch INSERT INTO t VALUES(?) [(INT(1))] | INSERT INTO t VALUES(?) [(INT(2))]",
      "batch INSERT INTO t VALUES(?) [(INT(3))] | UPDATE t SET a = a + 1;",
      "raise t 41",
      "batch DELETE FROM t WHERE a = 2;",
      "execute CREATE INDEX i ON t(a);",
    ]);
    expect(summary).toEqual({ statements: 9, batches: 3, skipped: { "transaction control": 2, ANALYZE: 1, "sqlite_stat rows": 1, "sqlite_sequence and sqlite_stat deletes": 1 } });
    // 束は大きさでも切る。上限より大きい文は、それだけの束になる。
    const sized = recorder();
    await feed(sized.target, `INSERT INTO t VALUES('${"x".repeat(300)}');\nINSERT INTO t VALUES(1);\nINSERT INTO t VALUES(2);\nINSERT INTO t VALUES('${"y".repeat(300)}');\n`, { batchBytes: 400 });
    expect(sized.calls.map((c) => c.split(" | ").length)).toEqual([1, 2, 1]);
  });

  it("表のあるデータベースは断る (--force で流す)。束が失敗したら 1 文ずつ送り直し、失敗した文の番号と行を挙げる", async () => {
    const full = recorder(() => null, 3);
    await expect(feed(full.target, "CREATE TABLE t(a);")).rejects.toThrow(/already has tables; load into an empty database/);
    expect(full.calls).toEqual([]);
    await feed(full.target, "CREATE TABLE t(a);", { force: true });
    expect(full.calls).toEqual(["execute CREATE TABLE t(a);"]);

    // 3 つ目の INSERT が悪い。束は全部か無かなので、1 文ずつ送り直すと、前の 2 つは入り、3 つ目で止まる。
    const bad = recorder((stmts) => (stmts.some((s) => s.sql.includes("VALUES(?)") === false && s.sql.includes("oops")) ? Object.assign(new Error("no such column: oops"), { code: "SQLITE_ERROR" }) : null));
    const error = await feed(bad.target, "INSERT INTO t VALUES(1);\nINSERT INTO t VALUES(2);\n\n-- note\nINSERT INTO t\n VALUES(oops);\nINSERT INTO t VALUES(4);\n", {}, 9).then(
      () => null,
      (e: LoadError) => e,
    );
    expect(error).toBeInstanceOf(LoadError);
    expect(error).toMatchObject({ statement: 3, line: 5, code: "SQLITE_ERROR" });
    expect(error!.message).toBe("statement 3 (line 5) failed: no such column: oops\n  INSERT INTO t VALUES(oops);");
    expect(bad.calls).toEqual(["batch INSERT INTO t VALUES(?) [(INT(1))]", "batch INSERT INTO t VALUES(?) [(INT(2))]"]);

    // 大きさのせいで失敗した束は、1 文ずつなら通る。読み込みは続く。
    const tight = recorder((stmts) => (stmts.length > 1 ? Object.assign(new Error("resource limit exceeded: commit too large"), { code: "RESOURCE_LIMIT" }) : null));
    expect((await feed(tight.target, "INSERT INTO t VALUES(1);\nINSERT INTO t VALUES(2);\nINSERT INTO t VALUES(3);\n")).statements).toBe(3);
    expect(tight.calls.length).toBe(3);

    // 確定したかどうか分からない束は、送り直さない (行が 2 倍になり得る)。
    let sent = 0;
    const unknown = recorder(() => (++sent === 1 ? Object.assign(new Error("the commit's outcome is unknown"), { code: "COMMIT_OUTCOME_UNKNOWN" }) : null));
    await expect(feed(unknown.target, "INSERT INTO t VALUES(1);\nINSERT INTO t VALUES(2);\n")).rejects.toThrow(/statements 1 to 2 .*outcome is unknown.*may or may not/s);
    expect(sent).toBe(1);

    // ROLLBACK で終わるファイルは、失敗したダンプである。
    const rolled = recorder();
    await expect(feed(rolled.target, "BEGIN TRANSACTION;\nCREATE TABLE t(a);\nROLLBACK; -- due to errors\n")).rejects.toThrow(/statement 3 \(line 3\) is ROLLBACK/);
    // sqlite_sequence の行は、表の名前と番号でなければ読めない。
    await expect(feed(recorder().target, "INSERT INTO sqlite_sequence SELECT 't', 1;")).rejects.toThrow(/a row of sqlite_sequence must be written as VALUES/);
  });

  it("本物のエンジンへ: 失敗した文で止まり、前の文は残る。仮想表を含む `sqlite3 .dump` は、writable_schema の文を挙げて止まる", async () => {
    const c = cluster({ seed: 5, regions: 2, prefix: "t" });
    const first = new SqliteOracle();
    try {
      const error = await loadInto(c, "CREATE TABLE t(a INTEGER PRIMARY KEY, b NOT NULL);\nINSERT INTO t VALUES(1,'x');\nINSERT INTO t VALUES(2,NULL);\nINSERT INTO t VALUES(3,'z');\n").then(
        () => null,
        (e: LoadError) => e,
      );
      expect(error?.message).toMatch(/^statement 3 \(line 3\) failed: NOT NULL constraint failed: t\.b\n {2}INSERT INTO t VALUES\(2,NULL\);$/);
      const engine = new SqlEngine(c.newWorker());
      expect((await engine.run("SELECT a FROM t")).rows.map((r) => int(r[0]))).toEqual([1n]);
      // 2 度目は断る。
      await expect(loadInto(c, "CREATE TABLE u(a);")).rejects.toThrow(/already has tables/);

      first.exec("CREATE VIRTUAL TABLE f USING fts5(body); INSERT INTO f VALUES('alpha');");
      const fts = await loadInto(c, sqliteDump(first.db), { force: true }).then(
        () => null,
        (e: LoadError) => e,
      );
      expect(fts?.message).toMatch(/^statement 3 \(line 3\) failed: unsupported: PRAGMA writable_schema = ON\n {2}PRAGMA writable_schema=ON;$/);
    } finally {
      first.close();
      c.close();
    }
  });

  // この計算機に sqlite3 があれば、本物のシェルが書いた文面で確かめる (生成器の試験は、同じ形を自分で作っている)。
  const sqlite3 = spawnSync("sqlite3", ["--version"], { encoding: "utf8" });
  it.skipIf(sqlite3.status !== 0)("本物の `sqlite3 .dump` の文面を読み込むと、同じ中身になる。exactReals のダンプは、古い sqlite3 でも同じ数に戻る", async () => {
    const dir = mkdtempSync(join(tmpdir(), "dinf-sqlite3-"));
    const c = cluster({ seed: 6, regions: 4, prefix: "t" });
    const second = new SqliteOracle();
    try {
      const file = join(dir, "first.db");
      const first = new SqliteOracle(file);
      for (const sql of [
        "CREATE TABLE auto(id INTEGER PRIMARY KEY AUTOINCREMENT, v, g AS (typeof(v)) STORED, w AS (id * 2))",
        'CREATE TABLE "key table"(k TEXT PRIMARY KEY, n INT, r REAL, b BLOB) WITHOUT ROWID',
        "CREATE TABLE hidden(a TEXT COLLATE NOCASE, b NUMERIC DEFAULT 7, c)",
        "CREATE TABLE strict_t(id INTEGER PRIMARY KEY, a INT, t TEXT NOT NULL, x ANY) STRICT",
        "CREATE INDEX hidden_a ON hidden(a) WHERE a IS NOT NULL",
        "CREATE UNIQUE INDEX auto_v ON auto(lower(v))",
        "CREATE VIEW v1 AS SELECT id, g FROM auto",
        "CREATE TRIGGER hidden_ai AFTER INSERT ON hidden BEGIN INSERT INTO auto(v) VALUES('from ' || new.c); SELECT CASE WHEN new.a IS NULL THEN 1 END; END",
        "INSERT INTO auto(v) VALUES('a'), (1), (1.5), (x'00ff'), ('it''s'), ('two\nlines\r\nhere'), ('semi;colon -- not a comment')",
        "DELETE FROM auto WHERE id = 7",
        `INSERT INTO "key table" VALUES('k1', 9223372036854775807, 0.1, x''), ('k''2', -9223372036854775808, 9e999, x'00'), ('k3', 0, -9e999, NULL), ('k4', 1, 123456.789, zeroblob(100000))`,
        // x87 の long double で読む sqlite3 (3.45.1) が、小数の literal から 1 つ隣の数に読む値。
        `INSERT INTO "key table" VALUES('k5', 2, 0.184128, NULL), ('k6', 3, 0.059409, NULL), ('k7', 4, 924403.551642626, NULL), ('k8', 5, 1e-300, NULL), ('k9', 6, 1.7976931348623157e308, NULL)`,
        "INSERT INTO hidden(a, c) VALUES('x', 1), ('X', 2.0), (NULL, 'three')",
        "INSERT INTO strict_t VALUES(1, 5, 'five', 5), (2, NULL, '', x'05'), (3, -1, 'π', 5.5)",
        "ANALYZE",
      ])
        first.exec(sql);
      first.close();
      const text = execFileSync("sqlite3", [file, ".dump"], { encoding: "utf8", maxBuffer: 64 << 20 });
      expect(text).toMatch(/INSERT INTO sqlite_stat1/);
      const summary = await loadInto(c, text);
      expect(summary.skipped).toEqual({ "transaction control": 2, ANALYZE: 1, "sqlite_stat rows": expect.any(Number), "sqlite_sequence and sqlite_stat deletes": 1 });
      await c.run(c.backup({ partBytes: 3000 }).backup("b1"));
      const dump = await dumpOf(c, "b1", { exactReals: true });
      second.exec(dump.sql);
      const reopened = new SqliteOracle(file);
      try {
        await sameState(reopened, second, "sqlite3 .dump → D∞ → SQLite", { withoutRowid: new Set(["hidden"]), withoutPragmas: true });
        expect(int(second.run("SELECT seq FROM sqlite_sequence WHERE name = 'auto'").rows[0]![0])).toBeGreaterThanOrEqual(10n);
      } finally {
        reopened.close();
      }
      // 逆向き: exactReals のダンプを本物の sqlite3 に読ませて、そのファイルを開く。小数の literal を読み違える版でも、同じ数になる。
      const out = join(dir, "second.db");
      writeFileSync(join(dir, "dump.sql"), dump.sql);
      execFileSync("sqlite3", [out, `.read ${join(dir, "dump.sql")}`], { encoding: "utf8" });
      const viaShell = new SqliteOracle(out);
      try {
        await sameState(second, viaShell, "D∞ → sqlite3 のシェル", { withoutPragmas: false });
      } finally {
        viaShell.close();
      }
    } finally {
      second.close();
      c.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
