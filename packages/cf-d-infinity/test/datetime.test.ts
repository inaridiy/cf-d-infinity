// 日時関数と、時刻に依る DEFAULT の差分テスト (`SqlEngine` と SQLite)。
//
// - 日時関数: 時刻の文字列・数・修飾子・書式を種から作り、SQLite と同じ値になるかを見る。
//   'now' は両者で時計が違うので、固定した時刻を 'now' の代わりに SQLite へ渡して比べる。
//   'localtime' と 'utc' は SQLite では動かす機械の時間帯で変わるので、比べずに UTC のままであることを確かめる。
// - DEFAULT: 1 Region と 4 Region で同じになり、値が文の時刻であることを見る。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { expectSameEverywhere } from "./oracle/placement-diff";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const NOW_MS = Date.UTC(2026, 11, 23, 9, 8, 7, 654);
const NOW_TEXT = "2026-12-23 09:08:07.654";

const q = (s: string) => `'${s.replaceAll("'", "''")}'`;

function generator(seed: number) {
  const rng = new SeededRng(seed);
  const int = (n: number) => Math.floor(rng.nextFloat() * n);
  const pick = <T>(xs: readonly T[]): T => xs[int(xs.length)]!;
  const p2 = (n: number) => String(n).padStart(2, "0");
  const p4 = (n: number) => String(n).padStart(4, "0");

  const time = () => {
    const hm = `${p2(int(26))}:${p2(int(61))}`;
    const r = int(5);
    if (r === 0) return hm;
    const s = `${hm}:${p2(int(61))}`;
    return r < 3 ? s : `${s}.${String(int(10 ** (1 + int(9))))}`;
  };
  const zone = () => pick(["", "", "", "Z", " z ", "+09:00", "-03:30", "+00:00", " +14:59", "+15:00", "x"]);
  const date = () => {
    const y = pick([0, 1, 4, 100, 400, 1600, 1899, 1900, 1969, 1970, 1999, 2000, 2023, 2024, 2026, 2100, 9999, int(10000)]);
    return `${int(12) === 0 ? "-" : ""}${p4(y)}-${p2(1 + int(12))}-${p2(pick([1, 28, 29, 30, 31, 32, 1 + int(31)]))}`;
  };
  const stamp = (): string => {
    switch (int(9)) {
      case 0:
        return q(time() + zone());
      case 1:
        return q(date());
      case 2:
        return pick(["0", "1", "-1", "2460000.5", "5373484.4999999", "5373484.5", "1700000000", "-62167219200", "253402300799", "253402300800", "1e300", "0.5", "1e-6", "0.00001"]);
      case 3:
        return q(pick(["2460000.5", " 1700000000 ", "+5", "1e3", "abc", "", "2024-1-1", "2024-02-30T", "-4713-11-24 12:00:00", "-4714-01-01", ".5", "5.", "1e"]));
      case 4:
        return pick(["NULL", "X'323032342D30312D3032'", String(int(5_400_000) + rng.nextFloat()), String(int(2_000_000_000))]);
      default:
        return q(`${date()}${pick([" ", "T", "  ", " T "])}${time()}${zone()}`);
    }
  };
  const num = () =>
    pick(["1", "-1", "+1", "0", "12", "-13", "1.5", "-2.75", "400", "-100000", "1e3", "0.0005", "-0.0005", "99999999", String(int(4000) - 2000), (rng.nextFloat() * 100 - 50).toFixed(4)]);
  const modifier = (): string => {
    switch (int(8)) {
      case 0:
      case 1:
      case 2:
        return q(`${num()} ${pick(["day", "days", "hour", "hours", "minute", "minutes", "second", "seconds", "month", "months", "year", "YEARS", "week", "da"])}`);
      case 3:
        return q(`${pick(["+", "-", ""])}${p2(int(25))}:${p2(int(60))}${pick(["", ":30", ":59.9996", ":07.25"])}`);
      case 4:
        return q(`${pick(["+", "-", ""])}${pick([p4(int(3000)), String(10000 + int(5000))])}-${p2(int(13))}-${p2(int(32))}${pick(["", "", " 01:02", " 23:59:59.5", "x", " 1:2"])}`);
      case 5:
        return q(pick(["start of month", "start of year", "start of day", "Start Of Month", "start of week", "start of "]));
      case 6:
        return q(`weekday ${pick(["0", "1", "2", "3", "4", "5", "6", "7", "1.5", "-1", "x"])}`);
      default:
        return pick([...["unixepoch", "julianday", "auto", "subsec", "subsecond", "ceiling", "floor", "bogus", "", "UNIXEPOCH"].map(q), "NULL", "5"]);
    }
  };
  const args = () => {
    const first = stamp();
    const n = pick([0, 0, 1, 1, 1, 2, 2, 3]);
    return [first, ...Array.from({ length: n }, () => (/^[-\d.]+$/.test(first) && int(3) === 0 ? q(pick(["unixepoch", "auto", "julianday"])) : modifier()))].join(", ");
  };
  const FIELDS = [..."defFgGHIjklmMpPRsSTuUVwWY%"]; // %J は 16 桁目の丸めが違い得るので、別に見る
  const format = () =>
    q(Array.from({ length: 1 + int(4) }, () => (int(60) === 0 ? pick(["%q", "%"]) : `%${pick(FIELDS)}`)).join(pick(["", "-", " あ "])));
  return (): string => {
    const r = int(12);
    if (r < 5) return `strftime(${format()}, ${args()})`;
    if (r === 5) return `timediff(${stamp()}, ${stamp()})`;
    return `${pick(["date", "time", "datetime", "julianday", "unixepoch"])}(${args()})`;
  };
}

const seeds = process.env.DATETIME_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4];

const text = (rows: readonly (readonly unknown[])[]) =>
  rows.map((r) => r.map((v) => (v === null ? null : String((v as { value: unknown }).value))));

describe("日時関数", () => {
  it.each(seeds)("引数・修飾子・書式を作って SQLite と同じ値になる seed %i", async (seed) => {
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    try {
      let nonNull = 0;
      const next = generator(seed);
      for (let i = 0; i < 150; i++) {
        const exprs = Array.from({ length: 20 }, next);
        const sql = `SELECT ${exprs.join(", ")}`;
        const want = oracle.run(sql);
        const got = await engine.run(sql);
        nonNull += want.rows[0]!.filter((v) => v !== null).length;
        for (let k = 0; k < exprs.length; k++) {
          const cell = (r: { rows: typeof want.rows }) => ({ columns: ["v"], rows: [[r.rows[0]![k]!]] });
          const cmp = compareStrictResults(cell(want), cell(got), { sortMode: "nosort" });
          if (!cmp.ok) throw new Error(`SELECT ${exprs[k]}\n${cmp.diff}`);
        }
      }
      // 大半が NULL になるような生成では、検査にならない。
      expect(nonNull).toBeGreaterThan(150 * 20 * 0.3);
    } finally {
      oracle.close();
    }
  });

  it("strftime('%J') は julianday と同じ日を 16 桁で書く (16 桁目の丸めだけは SQLite と違い得る)", async () => {
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    const rng = new SeededRng(7);
    try {
      const args = ["'-4713-11-24 12:00:00'", "'-4713-11-24 12:00:00.001'", "'-4713-11-24 12:00:09'", "2460000.5", "2460000", ...Array.from({ length: 300 }, () => String(rng.nextFloat() * 5373484))];
      for (const arg of args) {
        const sql = `SELECT strftime('%J', ${arg})`;
        const want = text(oracle.run(sql).rows)[0]![0]!;
        const got = text((await engine.run(sql)).rows)[0]![0]!;
        if (got === want) continue;
        expect(got.length, `${sql}: ${got} ${want}`).toBe(want.length);
        expect(Math.abs(Number(got) - Number(want))).toBeLessThanOrEqual(1.1e-15 * 10 ** Math.ceil(Math.log10(Number(want))));
      }
    } finally {
      oracle.close();
    }
  });

  it("'now' は文の時刻で、引数なし・subsec・CURRENT_* も同じ時刻になる", async () => {
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    try {
      const forms = (now: string, noArg: string) =>
        `SELECT datetime(${noArg}), date(${now}), time(${now}, 'subsec'), unixepoch(${noArg}), julianday(${now}),
                strftime('%s', ${now}), datetime(${now}, '-7 days', 'start of month'), timediff(${now}, '2000-01-01')`;
      expect((await engine.run(forms("'NOW'", ""))).rows).toEqual(oracle.run(forms(q(NOW_TEXT), q(NOW_TEXT))).rows);
      expect(
        text((await engine.run("SELECT CURRENT_TIMESTAMP, current_date, CURRENT_TIME, unixepoch('subsec'), datetime('now', 'localtime'), datetime('now', 'utc')")).rows),
      ).toEqual([["2026-12-23 09:08:07", "2026-12-23", "09:08:07", String(NOW_MS / 1000), "2026-12-23 09:08:07", "2026-12-23 09:08:07"]]);
    } finally {
      oracle.close();
    }
  });

  it("'now' から求めた境界は、索引の範囲になる", async () => {
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, created_at TEXT NOT NULL, pad TEXT)");
    await engine.run("CREATE INDEX t_created ON t (created_at)");
    const plan = (cond: string) => engine.run(`EXPLAIN SELECT id FROM t WHERE created_at >= ${cond}`).then((r) => text(r.rows).flat().join("\n"));
    // 値を直に書いた文と、同じ計画になる。
    expect(await plan("datetime('now', '-7 days')")).toBe(await plan("'2026-12-16 09:08:07'"));
  });

  it("窓の枠の幅には使えない (SQLite と同じ)", async () => {
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    const sql = "WITH t(x) AS (VALUES (1), (2)) SELECT sum(x) OVER (ORDER BY x ROWS BETWEEN unixepoch() PRECEDING AND CURRENT ROW) FROM t";
    try {
      expect(() => oracle.run(sql)).toThrow(/must be a non-negative integer/);
      await expect(engine.run(sql)).rejects.toThrow(/must be a non-negative integer/);
    } finally {
      oracle.close();
    }
  });

  it("部分索引の述語で時刻を読めば、SQLite と同じく行を書くときに断る。時刻を読まない使い方はできる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, at TEXT)", "CREATE INDEX i ON t (at) WHERE at > date('now')", "INSERT INTO t VALUES (1, '2024-01-01')", "DROP INDEX i",
      "CREATE INDEX i ON t (at) WHERE date(at) > '2024-01-01'", "INSERT INTO t VALUES (1, '2024-01-01'), (2, '2024-01-02')", "INSERT INTO t VALUES (3, 'now')",
      "SELECT id FROM t WHERE date(at) > '2024-01-01'",
    ]);
  });
});

describe("時刻に依る DEFAULT", () => {
  const DDL = `CREATE TABLE t (
    id INTEGER PRIMARY KEY,
    a TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    b INTEGER NOT NULL DEFAULT (unixepoch()),
    c INTEGER DEFAULT (cast(unixepoch('subsec') * 1000 as integer)),
    d TEXT DEFAULT ( strftime('%Y-%m-%dT%H:%M:%fZ', 'now') ),
    e TEXT DEFAULT (unixepoch() + 60),
    f TEXT DEFAULT current_date,
    g TEXT DEFAULT (date('2024-02-30')),
    v TEXT DEFAULT 'x' UNIQUE)`;

  it.each([1, 4] as const)("%i Region: INSERT の各形で文の時刻を入れる", async (regions) => {
    const cluster = new SimCluster<V2CoprocessorPlan>({ regions, coprocessorRunner: runV2Coprocessor, maxBatchRows: 3 });
    try {
      let now = NOW_MS;
      const engine = new SqlEngine(cluster.client, { nowMs: () => now });
      const run = async (sql: string) => text((await engine.run(sql)).rows);
      await engine.run(DDL);
      const at = (ms: number) => {
        const iso = new Date(ms).toISOString();
        const sec = String(Math.floor(ms / 1000));
        return [iso.slice(0, 19).replace("T", " "), sec, String(ms), iso, String(Math.floor(ms / 1000) + 60), iso.slice(0, 10), "2024-03-01"];
      };
      const cols = "a, b, c, d, e, f, g";

      expect(await run(`INSERT INTO t DEFAULT VALUES RETURNING ${cols}`)).toEqual([at(now)]);
      now += 1500;
      expect(await run(`INSERT INTO t (id, v) VALUES (100, 'p'), (-100, 'q'), (7, 'r') RETURNING ${cols}`)).toEqual([at(now), at(now), at(now)]);
      now += 1500;
      expect(await run(`INSERT INTO t (v) SELECT v || '2' FROM t WHERE id = 100 RETURNING ${cols}`)).toEqual([at(now)]);
      // 値を書いた列は、NULL でも DEFAULT にならない。
      expect(await run("INSERT INTO t (v, a, c) VALUES ('w', 'mine', NULL) RETURNING a, c")).toEqual([["mine", null]]);
      // UPSERT の excluded は、挿入しようとした行の DEFAULT を持つ。
      now += 1500;
      expect(await run("INSERT INTO t (v) VALUES ('p') ON CONFLICT (v) DO UPDATE SET a = excluded.a RETURNING id, a, b")).toEqual([
        ["100", at(now)[0]!, at(NOW_MS + 1500)[1]!],
      ]);
      // 書いた値は、読む時刻には依らない。
      now += 86_400_000;
      expect(await run(`SELECT ${cols} FROM t WHERE id = 7`)).toEqual([at(NOW_MS + 1500)]);
    } finally {
      cluster.close();
    }
  });

  it("PRAGMA table_info の dflt_value は SQLite と同じ文面になる", async () => {
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    try {
      oracle.run(DDL);
      await engine.run(DDL);
      const dflt = (rows: readonly (readonly unknown[])[]) => text(rows).map((r) => [r[1], r[4]]);
      expect(dflt((await engine.run("PRAGMA table_info(t)")).rows)).toEqual(
        dflt(oracle.run("SELECT * FROM pragma_table_info('t')").rows),
      );
    } finally {
      oracle.close();
    }
  });

  it("INTEGER PRIMARY KEY の DEFAULT は使わず、自動採番する", async () => {
    const oracle = new SqliteOracle();
    try {
      for (const dflt of ["5", "(unixepoch('2020-01-01'))"]) {
        const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
        for (const sql of [
          "DROP TABLE IF EXISTS k",
          `CREATE TABLE k (id INTEGER PRIMARY KEY DEFAULT ${dflt}, v TEXT)`,
          "INSERT INTO k (v) VALUES ('a')",
          "INSERT INTO k DEFAULT VALUES",
        ]) {
          oracle.run(sql);
          await engine.run(sql);
        }
        expect((await engine.run("SELECT id, v FROM k ORDER BY id")).rows).toEqual(oracle.run("SELECT id, v FROM k ORDER BY id").rows);
      }
    } finally {
      oracle.close();
    }
  });

  it("DEFAULT の評価が失敗したら、複数行の INSERT も丸ごと失敗する", async () => {
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    await engine.run("CREATE TABLE u (a, b DEFAULT (unixepoch() + abs(-9223372036854775808)), c DEFAULT CURRENT_TIMESTAMP)");
    await expect(engine.run("INSERT INTO u (a) VALUES (1), (2)")).rejects.toThrow("integer overflow");
    expect((await engine.run("SELECT * FROM u")).rows).toEqual([]);
  });

  it("DEFAULT に引数は書けない", async () => {
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    for (const dflt of ["(unixepoch(?1))", "(?1)"]) {
      await expect(engine.run(`CREATE TABLE p (a, b DEFAULT ${dflt})`, [{ tag: "text", value: "2000-01-01" }])).rejects.toThrow(/not constant/);
    }
  });

  it("ADD COLUMN では、表が空のときだけ足せる", async () => {
    const engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => NOW_MS });
    await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    await engine.run("ALTER TABLE t ADD COLUMN made TEXT DEFAULT CURRENT_TIMESTAMP");
    await engine.run("INSERT INTO t (id) VALUES (1)");
    expect((await engine.run("SELECT typeof(made), length(made) FROM t")).rows).toEqual([[{ tag: "text", value: "text" }, { tag: "int", value: 19n }]]);
    await expect(engine.run("ALTER TABLE t ADD COLUMN at TEXT DEFAULT CURRENT_TIMESTAMP")).rejects.toThrow(
      "Cannot add a column with non-constant default",
    );
  });
});
