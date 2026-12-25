// 表を全部読む走査が読む行の検査 (規則 2 の費用のオラクル / I6)。
//
// 表の区間 `d | 表` には、行 (kind 0) のほかに、同じ slot に置く索引の項目 (ローカル索引と、宣言した主キーの索引。kind = indexId) が
// 並ぶ。slot の中は kind の順なので、行を全部読む走査は、slot ごとに「行、項目、行、項目、…」と出会う。項目を 1 つずつ読んで捨てると、
// 主キーを宣言した rowid の表 (公開アプリでいちばん多い形) の全走査は、読む行がちょうど 2 倍になる。Durable Objects の SQLite は
// 読んだ行で課金される。
//
// Region のカーソルは、読みたい kind を受け取る (CursorOptions.only)。読み捨てが少ない間は今までどおりページを続けて読み
// (小さい表で SQLite への文を増やさない)、読み捨てた数が上限を超えたら、以後は slot ごとの、その kind の範囲に区切って読む。
// ここで確かめること:
// - 答えは、区間を全部読んで kind で選んだものと同じ (前向き・逆順・区間の途中から・索引の kind)。
// - 読む行は「読みたい行の数 + 一定の余分」まで。余分は slot の数とページの大きさで決まり、表の大きさでは増えない。
// - 小さい表 (数十行) では、SQLite への文の数が増えない。
// - SQL から: 主キーを宣言した表と、ローカル索引を持つ表の全走査、索引の作成 (backfill) の走査。

import { describe, expect, it } from "vitest";
import { compareBytes, decodeDataKeyHeader, encodeDataSlotPrefix, encodeDataTableSpan, encodeKeyValue, concatBytes, HASH_SLOTS } from "../src/codec/key";
import type { KeySpan, KvEntry } from "../src/contracts/phase1";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { encodeHlc } from "../src/hlc";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { MvccStore, SCAN_SKIP_BUDGET } from "../src/storage/mvcc-store";
import { sqlInt } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.SCAN_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6, 7, 8];
/** カーソルの 1 ページの行数の上限 (mvcc-store.ts の CURSOR_MAX_ROWS)。 */
const PAGE = 128;
/** 読み捨ててよい行の上限: 区切って読み始めるまでの読み捨てと、そのとき手元にあった 1 ページ。 */
const SLACK = SCAN_SKIP_BUDGET + PAGE;
const T = 7;
const ts = (n: number) => encodeHlc(1_700_000_000_000 + n, 0);
const key = (slot: number, kind: number, n: number) => concatBytes([encodeDataSlotPrefix(T, slot, kind), encodeKeyValue(sqlInt(n), "ASC")]);

/** slot ごとに rows(slot) 行と、kind 5・kind 9 の項目を持つ表。隣の表にも行を置く。 */
function build(rows: (slot: number) => number, entries: (slot: number) => number) {
  const probe = new StorageProbe();
  const db = new SqliteBackend();
  const store = new MvccStore(probe.wrap("r", db), {});
  const ops: { kind: "put"; key: Uint8Array; value: Uint8Array }[] = [];
  let n = 0;
  for (let slot = 0; slot < HASH_SLOTS; slot++) {
    for (let i = 0; i < rows(slot); i++) ops.push({ kind: "put", key: key(slot, 0, n++), value: Uint8Array.of(1) });
    for (const kind of [5, 9]) for (let i = 0; i < entries(slot); i++) ops.push({ kind: "put", key: key(slot, kind, n++), value: Uint8Array.of(2) });
  }
  for (const other of [T - 1, T + 1]) ops.push({ kind: "put", key: concatBytes([encodeDataSlotPrefix(other, 3, 0), Uint8Array.of(1)]), value: Uint8Array.of(3) });
  for (let at = 0; at < ops.length; at += 500) store.applyCommitBatch(ts(1 + at), ops.slice(at, at + 500));
  const read = (span: KeySpan, reverse: boolean, kind?: number) => {
    probe.reset();
    const cur = store.openCursor(span, ts(1_000_000), reverse, kind === undefined ? {} : { only: { tableId: T, kind } });
    const out: KvEntry[] = [];
    for (let e = cur.next(); e; e = cur.next()) out.push(e);
    cur.close();
    return { out, rows: probe.accesses.reduce((sum, a) => sum + a.rows.length, 0), statements: probe.accesses.length };
  };
  return { read, close: () => db.close(), keys: ops.map((op) => op.key).sort(compareBytes) };
}
const kindOf = (k: Uint8Array) => decodeDataKeyHeader(k)?.kind;
const hexes = (entries: readonly KvEntry[]) => entries.map((e) => Buffer.from(e.key).toString("hex"));

describe("kind を選ぶカーソル", () => {
  it.each(SEEDS)("seed %i: 答えは全部読んで選んだものと同じで、読む行は、読みたい行の数 + 一定の余分まで", (seed) => {
    const rng = new SeededRng(seed * 7919 + 3);
    // slot ごとの行の数は、0 から数百までばらつかせる。項目のない slot、行のない slot も作る。
    const scale = rng.pick([2, 40, 300]);
    const sizes = Array.from({ length: HASH_SLOTS }, () => (rng.int(0, 6) === 0 ? 0 : rng.int(1, scale)));
    const some = Array.from({ length: HASH_SLOTS }, () => (rng.int(0, 5) === 0 ? 0 : rng.int(1, scale)));
    const t = build((slot) => sizes[slot]!, (slot) => some[slot]!);
    try {
      const whole = encodeDataTableSpan(T);
      const spans: KeySpan[] = [whole];
      // 区間の途中から、途中まで (続きからの再開と、Region の境目で切った区間)。
      for (let i = 0; i < 6; i++) {
        const [a, b] = [rng.pick(t.keys), rng.pick(t.keys)].sort(compareBytes);
        if (compareBytes(a!, b!) < 0) spans.push({ startKey: compareBytes(a!, whole.startKey) < 0 ? whole.startKey : a!, endKey: compareBytes(b!, whole.endKey) > 0 ? whole.endKey : b! });
      }
      for (const span of spans)
        for (const reverse of [false, true])
          for (const kind of [0, 5, 9, 4]) {
            const plain = t.read(span, reverse);
            const want = hexes(plain.out.filter((e) => kindOf(e.key) === kind));
            const got = t.read(span, reverse, kind);
            const label = `kind ${kind} ${reverse ? "逆順" : "前向き"} 区間 ${spans.indexOf(span)}`;
            // カーソルは、ほかの kind を返してもよい (呼ぶ側も選ぶ)。返したものから選んで比べる。
            expect(hexes(got.out.filter((e) => kindOf(e.key) === kind)), label).toEqual(want);
            expect(got.rows, label).toBeLessThanOrEqual(want.length + SLACK);
            // 区切って読むのは slot ごとに 1 回なので、文は slot の数までしか増えない。
            expect(got.statements, label).toBeLessThanOrEqual(plain.statements + HASH_SLOTS + 2);
          }
    } finally {
      t.close();
    }
  });

  it("小さい表 (数十行) では、SQLite への文を増やさない", () => {
    // 30 行と、その主キーの項目。slot ごとに 0 か 1 行。
    const t = build((slot) => (slot % 2 ? 1 : 0), (slot) => (slot % 2 ? 1 : 0));
    try {
      for (const reverse of [false, true]) {
        const plain = t.read(encodeDataTableSpan(T), reverse);
        const got = t.read(encodeDataTableSpan(T), reverse, 0);
        expect(got.out.filter((e) => kindOf(e.key) === 0)).toHaveLength(32);
        expect(got.statements).toBeLessThanOrEqual(plain.statements);
        expect(got.rows).toBeLessThanOrEqual(plain.rows);
      }
    } finally {
      t.close();
    }
  });

  it("大きい表では、読み捨ては表の大きさに依らない", () => {
    for (const perSlot of [60, 240]) {
      const t = build(() => perSlot, () => perSlot);
      try {
        const got = t.read(encodeDataTableSpan(T), false, 0);
        expect(got.out).toHaveLength(perSlot * HASH_SLOTS);
        expect(got.rows - got.out.length).toBeLessThanOrEqual(SLACK);
      } finally {
        t.close();
      }
    }
  });
});

describe("SQL から見た全走査", () => {
  const N = 1_500;
  const rowsRead = (probe: StorageProbe) => probe.accesses.reduce((n, a) => n + a.rows.length, 0);
  const setup = async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 5, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const e = new SqlEngine(c.client);
    for (const sql of [
      // 主キーを宣言した rowid の表: 行ごとに、主キーの項目が同じ slot にある。
      "CREATE TABLE jobs (id TEXT PRIMARY KEY, n INT, removed_at TEXT, body TEXT)",
      // ローカル索引を持つ表: 行ごとに、索引の項目が同じ slot にある。
      "CREATE TABLE w (a INT, b INT, c INT, PRIMARY KEY (a, b)) WITHOUT ROWID",
      "CREATE INDEX w_ac ON w (a, c)",
      "CREATE TABLE small (id TEXT PRIMARY KEY, n INT)",
      `INSERT INTO small VALUES ${Array.from({ length: 30 }, (_, i) => `('s${i}', ${i})`).join(", ")}`,
    ])
      await e.run(sql);
    for (let at = 0; at < N; at += 300) {
      await e.run(`INSERT INTO jobs VALUES ${Array.from({ length: 300 }, (_, i) => `('j${String(at + i).padStart(5, "0")}', ${at + i}, NULL, 'b')`).join(", ")}`);
      await e.run(`INSERT INTO w VALUES ${Array.from({ length: 300 }, (_, i) => `(${at + i}, ${i % 7}, ${i})`).join(", ")}`);
    }
    return { probe, c, e };
  };

  it("主キーを宣言した表と、ローカル索引を持つ表の全走査は、行の数 + 一定の余分までしか読まない", async () => {
    const { probe, c, e } = await setup();
    try {
      for (const [sql, rows] of [
        ["SELECT * FROM jobs WHERE removed_at IS NULL ORDER BY id LIMIT 20", 20],
        ["SELECT sum(n), count(body) FROM jobs", 1],
        ["SELECT count(*) FROM w WHERE c % 2 = 0", 1],
        // 何ページにも分けて返す走査 (続きのページは、最初から区切って読む)。
        ["SELECT id, n, body FROM jobs WHERE n % 3 > 0", N - N / 3],
      ] as const) {
        expect((await e.explain(sql)).physical, sql).toMatch(/CoprocessorScan\(tbl:/);
        probe.reset();
        expect((await e.run(sql)).rows, sql).toHaveLength(rows);
        // 上位 20 件は、表を読んだ後に 20 行を引き直さない (Region が行のまま返す)。
        expect(rowsRead(probe), sql).toBeLessThanOrEqual(N + SLACK);
        expect(rowsRead(probe), sql).toBeGreaterThanOrEqual(N);
      }
      // 小さい表は、今までどおり数回の文で読み切る。
      probe.reset();
      await e.run("SELECT sum(n) FROM small");
      expect(rowsRead(probe)).toBeLessThanOrEqual(60);
      expect(probe.accesses.length).toBeLessThanOrEqual(4);
    } finally {
      c.close();
    }
  });

  it("索引の作成 (backfill) が表を読むときも、主キーの項目を読まない", async () => {
    const { probe, c, e } = await setup();
    try {
      probe.reset();
      await e.run("CREATE INDEX jobs_n ON jobs (n)");
      // backfill は表の行を Region の scan で読む。行の区間に当たった読取だけを数える (索引の項目を書くための読取は別の区間)。
      const table = c.meta.getCatalog().tablesByFoldedName.get("jobs")!;
      const scanned = probe
        .touching(encodeDataTableSpan(table.tableId))
        .filter((a) => a.range && compareBytes(a.range.endKey, a.range.startKey) > 0 && a.rows.length > 1)
        .reduce((n, a) => n + a.rows.length, 0);
      expect(scanned).toBeGreaterThanOrEqual(N);
      expect(scanned).toBeLessThanOrEqual(N + SLACK);
      expect((await e.run("SELECT count(*) FROM jobs WHERE n >= 0")).rows[0]![0]).toEqual(sqlInt(N));

      // 取引の中の CREATE INDEX は、Worker が表を読んで項目を作る (自分の未確定の書込も重ねる)。
      await e.run("BEGIN");
      await e.run("INSERT INTO jobs VALUES ('mine', 7, NULL, 'b')");
      probe.reset();
      await e.run("CREATE INDEX jobs_body ON jobs (body, n)");
      expect(rowsRead(probe)).toBeGreaterThanOrEqual(N);
      expect(rowsRead(probe)).toBeLessThanOrEqual(N + SLACK);
      await e.run("COMMIT");
      expect((await e.run("SELECT count(*) FROM jobs WHERE body = 'b'")).rows[0]![0]).toEqual(sqlInt(N + 1));
    } finally {
      c.close();
    }
  });
});
