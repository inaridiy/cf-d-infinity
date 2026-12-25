// 取引が書いた後の読取: Region には書いた鍵を読み飛ばさせ、Worker が自分の書いた行を足す (operators.ts の ownWritesUnder)。
//
// 取引の確定していない書込は Region から見えない。前は、書込が読む区間に掛かると押し下げを全部やめて、Worker が区間を読み切り、
// 条件も集約も上位 n 件も自分で評価していた。今は、押し下げたまま、書いた鍵の一覧 (計画の excludeKeys) を Region に渡す。
// ここでは、決まった表で、書込の種類ごとに、書いた後の読取の答えを SQLite と比べ、押し下げが残っていることと読む行を確かめる。
// 乱択の検査は test/reads-after-own-writes.test.ts (費用)、test/key-order-serial.test.ts (読取集合)、
// test/declared-key-layout.test.ts (鍵の形)。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { EXCLUDE_MAX_BYTES, EXCLUDE_MAX_KEYS } from "../src/exec/operators";
import type { SqlValue } from "../src/value";
import { CostBed, type Measure, type Outcome } from "./cost/harness";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";

const N = 3_000;
const text = (o: Outcome, ordered: boolean) => {
  if ("error" in o) return ["error"];
  const lines = o.rows.map((r) => r.map((v: SqlValue) => (v === null ? "NULL" : v.tag === "blob" ? `x${v.value.length}` : String(v.value))).join("|"));
  return ordered ? lines : lines.sort();
};
const id = (n: number) => `'k${String(n).padStart(5, "0")}'`;
const chunks = <T>(n: number, row: (i: number) => T) => Array.from({ length: Math.ceil(n / 500) }, (_, b) => Array.from({ length: Math.min(500, n - b * 500) }, (_, k) => row(b * 500 + k)).join(", "));

const DDL = [
  // 行の鍵が主キー。
  "CREATE TABLE p (id INTEGER PRIMARY KEY, g INT, v INT, w TEXT)",
  "CREATE INDEX p_g ON p (g, id)",
  "CREATE INDEX p_v_part ON p (v) WHERE g = 1",
  "CREATE INDEX p_expr ON p (v + g)",
  // 主キーを宣言した rowid の表。主キーの項目は、行と同じ slot にある。
  "CREATE TABLE k (id TEXT PRIMARY KEY, g INT, v INT, w TEXT)",
  "CREATE INDEX k_g ON k (g)",
  "CREATE TABLE wr (a INT, b INT, v INT, PRIMARY KEY (a, b)) WITHOUT ROWID",
  // 64 KiB を超える値 (TOAST) を持つ行。
  "CREATE TABLE big (id INTEGER PRIMARY KEY, g INT, body TEXT)",
  "CREATE TABLE log (id INTEGER PRIMARY KEY, what TEXT)",
  "CREATE TRIGGER k_ai AFTER INSERT ON k WHEN new.g = 99 BEGIN INSERT INTO log VALUES (NULL, new.id); UPDATE p SET v = v + 1000 WHERE id = 7; DELETE FROM wr WHERE a = 3 AND b = 3; END",
  ...chunks(N, (i) => `(${i + 1}, ${i % 10}, ${(i * 7) % 100}, 'w${i}')`).map((rows) => `INSERT INTO p VALUES ${rows}`),
  ...chunks(N, (i) => `(${id(i + 1)}, ${i % 10}, ${(i * 7) % 100}, 'w${i}')`).map((rows) => `INSERT INTO k VALUES ${rows}`),
  ...chunks(N, (i) => `(${i % 60}, ${Math.floor(i / 60)}, ${i % 7})`).map((rows) => `INSERT INTO wr VALUES ${rows}`),
  `INSERT INTO big VALUES ${Array.from({ length: 12 }, (_, i) => `(${i + 1}, ${i % 3}, printf('%.${i % 4 === 0 ? 100_000 : 40}c', 'b'))`).join(", ")}`,
];

/** 読取の文と、書く前に読む行の上限 (表は 3,000 行。400 は、表の大きさに依らない読取)。 */
type Read = readonly [sql: string, rows: number];
const READS: readonly Read[] = [
  // 主キーの順の先頭と末尾、範囲、max / min。表の大きさに依らない。
  ["SELECT id, v FROM p ORDER BY id LIMIT 5", 400],
  ["SELECT id, v FROM p ORDER BY id DESC LIMIT 5 OFFSET 1", 400],
  ["SELECT max(id) FROM p", 400],
  ["SELECT min(id) FROM p", 400],
  ["SELECT id, w FROM p WHERE id BETWEEN 2990 AND 3010", 400],
  ["SELECT id, v FROM k ORDER BY id LIMIT 5", 400],
  ["SELECT id, v FROM k ORDER BY id DESC LIMIT 5", 400],
  ["SELECT max(id) FROM k", 400],
  ["SELECT min(id) FROM k", 400],
  // 鍵でない列の条件と、鍵の範囲と順。項目を束で読み、束の行に Region が条件を当てる (ordered_filter)。束の数は当たる行の
  // 並び方で変わるので、ここでは当たる行の多い条件だけを流す (薄い条件は test/ordered-filter.test.ts と費用オラクル)。
  ["SELECT id, v FROM k WHERE g <> 4 AND id > 'k00100' ORDER BY id LIMIT 5", 400],
  ["SELECT id, v FROM k WHERE g <> 4 AND id < 'k02900' ORDER BY id DESC LIMIT 5 OFFSET 2", 400],
  ["SELECT a, b FROM wr WHERE a = 3 ORDER BY b DESC LIMIT 4", 400],
  ["SELECT a, b, v FROM wr ORDER BY a DESC, b DESC LIMIT 4", 400],
  // 索引で引く読取と、索引の順に読んで止まる読取。
  ["SELECT id, v FROM p WHERE g = 3 ORDER BY id LIMIT 6", 400],
  ["SELECT id FROM p WHERE g = 1 AND v > 97", 400],
  ["SELECT id FROM p WHERE v + g = 107", 400],
  ["SELECT id, w FROM k WHERE g = 99", 400],
  // 条件・集約を Region が評価する読取。読む行は表の全部だが、Worker へ来るのは答えだけ。
  ["SELECT count(*), sum(v), max(w) FROM p", 2 * N + 400],
  ["SELECT g, count(*), sum(v) FROM p GROUP BY g", 2 * N + 400],
  ["SELECT count(*) FROM p WHERE v > 90 AND w LIKE 'w1%'", 2 * N + 400],
  ["SELECT g, count(*), min(id) FROM k GROUP BY g", 2 * N + 400],
  ["SELECT count(*) FROM wr WHERE v = 3", N + 400],
  // 結合 (右を主キーの接頭辞と索引で引く)。
  ["SELECT p.id, wr.b FROM p JOIN wr ON wr.a = p.g WHERE p.id IN (3, 4, 3001) AND wr.b < 3", 400],
  ["SELECT k.id, p.v FROM k JOIN p ON p.id = k.v WHERE k.g = 99", 400],
  // 大きい値。
  ["SELECT id, length(body) FROM big ORDER BY id", 400],
  ["SELECT g, count(*), sum(length(body)) FROM big GROUP BY g", 400],
  // 自動採番の値は比べない (取り消した取引の番号を飛ばす。test/rowid-numbers.test.ts)。
  ["SELECT what FROM log ORDER BY what", 400],
];

/** 取引の中で流す書込の組。どれも、上の読取の区間に掛かる。 */
const WRITES: readonly (readonly [name: string, sqls: readonly string[]])[] = [
  ["行を足す (端と途中)", ["INSERT INTO p VALUES (3001, 3, 1, 'mine'), (-5, 1, 99, 'low')", `INSERT INTO k VALUES ('k99999', 3, 14, 'mine'), ('a0', 1, 14, 'low')`, "INSERT INTO wr VALUES (3, 999, 3), (60, 0, 3)"]],
  ["行を消す", ["DELETE FROM p WHERE id IN (1, 2, 3000, 13)", `DELETE FROM k WHERE id IN (${id(1)}, ${id(3000)}, ${id(103)})`, "DELETE FROM wr WHERE a = 3 AND b >= 48", "DELETE FROM wr WHERE a = 59"]],
  ["鍵でない列を書き換える (索引の項目が動く)", ["UPDATE p SET g = 3, v = 98 WHERE id IN (1, 11, 2999)", `UPDATE k SET v = 14, g = 99 WHERE id IN (${id(101)}, ${id(2999)})`, "UPDATE wr SET v = 3 WHERE a = 3 AND b < 2"]],
  ["主キーを書き換える (項目が別の slot へ移る)", ["UPDATE p SET id = id + 5000 WHERE id IN (1, 3000)", `UPDATE k SET id = 'zz' || id WHERE id IN (${id(1)}, ${id(2)})`, `UPDATE k SET id = 'a' || id WHERE id = ${id(3000)}`, "UPDATE wr SET a = 61 WHERE a = 3 AND b = 0"]],
  ["rowid を明示した行と、OR REPLACE", [`INSERT INTO k (rowid, id, g, v, w) VALUES (9000000001, 'k50000', 99, 14, 'explicit')`, `INSERT OR REPLACE INTO k VALUES (${id(5)}, 99, 14, 'replaced')`, "INSERT OR REPLACE INTO p VALUES (3000, 1, 99, 'replaced'), (3002, 1, 99, 'new')", "INSERT OR REPLACE INTO wr VALUES (3, 49, 3)"]],
  ["SAVEPOINT の巻き戻し", ["INSERT INTO p VALUES (4000, 3, 1, 'kept')", "SAVEPOINT s", "DELETE FROM p WHERE id < 100", `INSERT INTO k VALUES ('k77777', 99, 14, 'gone')`, "ROLLBACK TO s", `INSERT INTO k VALUES ('k88888', 3, 14, 'after')`]],
  ["TRIGGER の書込", [`INSERT INTO k VALUES ('k66666', 99, 14, 'fires')`, `INSERT INTO k VALUES ('k66667', 99, 14, 'fires again')`]],
  ["TOAST に出る行", ["INSERT INTO big VALUES (100, 1, printf('%.90000c', 'm'))", "UPDATE big SET body = printf('%.70000c', 'u') WHERE id = 2", "UPDATE big SET g = 7 WHERE id = 1", "DELETE FROM big WHERE id = 5"]],
  ["部分索引と式の索引の項目", ["UPDATE p SET g = 1, v = 99 WHERE id IN (20, 21)", "UPDATE p SET g = 2 WHERE g = 1 AND v = 98", "UPDATE p SET v = 100, g = 7 WHERE id = 30"]],
];

describe("取引が書いた後の読取", () => {
  let bed: CostBed;
  beforeAll(async () => {
    const index = [Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)];
    bed = await CostBed.of(DDL, spansFromCuts([...tableSlotCuts([1, 2, 3, 4, 5], 2), ...index]));
  }, 120_000);
  afterAll(() => bed.close());

  const read = async (sql: string): Promise<Measure> => {
    const got = await bed.measure(sql, "txn");
    const ordered = /ORDER BY/.test(sql);
    expect(text(got.outcome, ordered), sql).toEqual(text(bed.sqlite(sql, "txn"), ordered));
    return got;
  };

  for (const [name, writes] of WRITES)
    it(`${name}: 答えは SQLite と同じで、押し下げたまま読む`, async () => {
      // 書く前の費用。取引は開いているが、まだ何も書いていない。
      await bed.begin();
      const before = new Map<string, Measure>();
      try {
        for (const [sql] of READS) before.set(sql, await read(sql));
        for (const sql of writes) {
          const got = await bed.measure(sql, "txn");
          expect("error" in got.outcome ? got.outcome.error : "ok", sql).toBe("ok");
          bed.sqlite(sql, "txn");
        }
        const staged = bed.staged();
        expect(staged.keys.length).toBeGreaterThan(0);
        for (const [sql, rows] of READS) {
          const got = await read(sql);
          const alone = before.get(sql)!;
          // Worker は区間を走査しない。RPC は、書く前を超えない。
          expect(got.methods, sql).not.toMatch(/\bscan×/);
          expect(got.rpcs, `${sql}: ${alone.methods} → ${got.methods}`).toBeLessThanOrEqual(alone.rpcs + 1);
          // 読む行は、書く前の行 + 書いた鍵の数まで (slot の頭出しの揺れに 64 行)。表の大きさに依らない読取は、上限も超えない。
          expect(got.rows, sql).toBeLessThanOrEqual(alone.rows + staged.keys.length + 64);
          expect(alone.rows, sql).toBeLessThanOrEqual(rows);
          expect(got.excludeBytes, sql).toBeLessThanOrEqual(Math.min(EXCLUDE_MAX_BYTES, staged.bytes));
        }
      } finally {
        await bed.end("ROLLBACK");
      }
    }, 120_000);

  it("書いた鍵が上限を超えたら、Worker が自分で読む: 答えは同じ", async () => {
    await bed.begin();
    try {
      // 5,000 行を足す (行と索引の項目で、鍵は 2 万を超える)。
      for (const rows of chunks(5_000, (i) => `(${10_000 + i}, ${i % 10}, ${i % 100}, 'bulk${i}')`)) {
        const sql = `INSERT INTO p VALUES ${rows}`;
        await bed.measure(sql, "txn");
        bed.sqlite(sql, "txn");
      }
      expect(bed.staged().keys.length).toBeGreaterThan(EXCLUDE_MAX_KEYS);
      // 表の全部を読む文は、書いた鍵が上限を超えているので、一覧を送らずに Worker が読む。
      for (const sql of ["SELECT id, v FROM p ORDER BY id DESC LIMIT 5", "SELECT count(*), sum(v), max(w) FROM p", "SELECT g, count(*) FROM p GROUP BY g", "SELECT max(id) FROM p"]) {
        const got = await read(sql);
        expect(got.excludeBytes, sql).toBe(0);
        expect(got.methods, sql).toMatch(/\bscan×/);
      }
      // 上限は、走査が読む区間に入る鍵で数える。g = 3 の索引の区間には、書いた項目が 500 個しかない。
      const narrow = await read("SELECT id FROM p WHERE g = 3 ORDER BY id DESC LIMIT 6");
      expect(narrow.excludeBytes).toBeGreaterThan(0);
      expect(narrow.excludeBytes).toBeLessThanOrEqual(EXCLUDE_MAX_BYTES);
      // 書いていない表の読取は、押し下げたまま。
      const other = await read("SELECT g, count(*), min(id) FROM k GROUP BY g");
      expect(other.methods).not.toMatch(/\bscan×/);
    } finally {
      await bed.end("ROLLBACK");
    }
  }, 120_000);

  it("書いた行の式は、求められてから評価する: SQLite が評価しない行で誤りにならない", async () => {
    await bed.begin();
    try {
      // abs() は、いちばん小さい整数で誤りになる。その値の行を、表の最後に足す。
      for (const sql of ["INSERT INTO p VALUES (9001, 1, -9223372036854775808, 'min')"]) {
        await bed.measure(sql, "txn");
        bed.sqlite(sql, "txn");
      }
      const both = async (sql: string) => {
        const [got, want] = [(await bed.measure(sql, "txn")).outcome, bed.sqlite(sql, "txn")];
        expect("error" in got, `${sql}: ${"error" in got ? got.error : "ok"}`).toBe("error" in want);
        if (!("error" in got)) expect(text(got, /ORDER BY/.test(sql)), sql).toEqual(text(want, /ORDER BY/.test(sql)));
        return "error" in got;
      };
      // LIMIT で止まる: 書いた行まで来ない。
      expect(await both("SELECT count(*) FROM (SELECT abs(v) FROM p LIMIT 3)")).toBe(false);
      expect(await both("SELECT count(*) FROM (SELECT id FROM p WHERE abs(v) >= 0 LIMIT 3)")).toBe(false);
      expect(await both("SELECT id, abs(v) FROM p ORDER BY id LIMIT 3")).toBe(false);
      // 書いた行を評価する文は、SQLite と同じく誤りになる。
      expect(await both("SELECT id, abs(v) FROM p ORDER BY id DESC LIMIT 3")).toBe(true);
      expect(await both("SELECT count(*) FROM p WHERE abs(v) >= 0")).toBe(true);
      expect(await both("SELECT sum(abs(v)) FROM p WHERE g = 1")).toBe(true);
    } finally {
      await bed.end("ROLLBACK");
    }
  }, 120_000);

  it("書いていない取引と、取引の外の文は、RPC が変わらない", async () => {
    for (const [sql] of READS) {
      const alone = await bed.measure(sql, "auto");
      await bed.begin();
      try {
        const inTxn = await bed.measure(sql, "txn");
        expect(inTxn.excludeBytes).toBe(0);
        expect(alone.excludeBytes).toBe(0);
        expect(inTxn.rows, sql).toBe(alone.rows);
      } finally {
        await bed.end("ROLLBACK");
      }
    }
  }, 120_000);
});
