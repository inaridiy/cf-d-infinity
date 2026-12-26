// 大きい値を持つ表で、読む量が要る分を超える、直していない形 (test/cost/large-values.ts の KNOWN_LARGE)。
// 乱択の費用オラクル (test/large-value-costs.test.ts) が見つけたものを、原因ごとに 1 つの文にした再現。答えはどれも正しい。
//
// どれも、望む費用を表明している (今は落ちる)。行の外に置いた値 (TOAST) のチャンクは 1 つ 512 KiB まで、列の値が 64 KiB を
// 超えると行の外に出る。
//
// 1〜5 は「索引で行のキーを引いてから、Worker が行を点読取で読む」道で起きる (索引引きと、書ける取引の中の鍵の読取)。Region が表を
// 走査する道は、条件に要る列だけを先に取り出し、答えに要る列だけを返すので、起きない。
// 6 は Region の走査、7 は取引の写しの大きさの上限 (64 KiB) による。
//
//   OPEN=1 npx vitest run test/open/large-value-costs.test.ts

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { CostBed } from "../cost/harness";
import { compareStrictResults } from "../oracle/sqlite-oracle";
import { spansFromCuts } from "../sim/region-cuts";

const KIB = 1024;
const text = (bytes: number) => `substr(replace(hex(zeroblob(${bytes / 2})), '00', 'ab'), 1, ${bytes})`;

describe("大きい値を持つ表の、要る分を超える読取", () => {
  let bed: CostBed;
  beforeAll(async () => {
    bed = await CostBed.of(
      [
        "CREATE TABLE doc (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, title TEXT, body TEXT, extra BLOB, note TEXT)",
        "CREATE INDEX doc_g ON doc (g)",
        // g = 1: 100 KiB の body (1 チャンク) が 4 行。2 行は extra (200 KiB) も持つ。
        ...[1, 2, 3, 4].map((n) => `INSERT INTO doc VALUES (${n}, 1, 't${n}', ${text(100 * KIB)}, ${n % 2 ? `CAST(${text(200 * KIB)} AS BLOB)` : "NULL"}, 'n${n}')`),
        // g = 2: 700 KiB の body (2 チャンク) が 3 行。1 回の応答 (1 MiB) に 1 行しか載らない。
        ...[5, 6, 7].map((n) => `INSERT INTO doc VALUES (${n}, 2, 't${n}', ${text(700 * KIB)}, NULL, 'n${n}')`),
        // 行の中に置いたままの大きい値: 60 KiB の列が 7 つで、1 行が 420 KiB。
        "CREATE TABLE wide (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, small TEXT, m1 TEXT, m2 TEXT, m3 TEXT, m4 TEXT, m5 TEXT, m6 TEXT, m7 TEXT)",
        "CREATE INDEX wide_g ON wide (g)",
        ...[1, 2].map((n) => `INSERT INTO wide VALUES (${n}, 1, 's${n}', ${Array.from({ length: 7 }, () => text(60 * KIB)).join(", ")})`),
      ],
      spansFromCuts([]),
    );
  });
  afterAll(() => bed.close());

  /** 文を流し、答えが SQLite と同じことを確かめて、費用を返す。 */
  const cost = async (sql: string, mode: "auto" | "rollback" = "auto") => {
    const m = await bed.measure(sql, mode);
    const want = bed.sqlite(sql, mode);
    if ("error" in want || "error" in m.outcome) throw new Error(`${sql}: ${JSON.stringify("error" in want ? want : m.outcome)}`);
    expect(compareStrictResults({ columns: [], rows: want.rows }, { columns: [], rows: m.outcome.rows }, { sortMode: /ORDER BY/.test(sql) ? "nosort" : "rowsort" })).toMatchObject({ ok: true });
    return m;
  };

  it("filter-after-hydration: 小さい列の条件で落ちる行の、大きい値は読まない", async () => {
    // 4 行のうち、条件に合うのは 1 行。今は 4 行の body を読んでから、note の条件を当てる (チャンク 4、受け取る量 400 KiB)。
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 AND note = 'n2'");
    expect(m.chunks).toBe(1);
    expect(m.received).toBeLessThan(200 * KIB);
  });

  it("top-n-after-hydration: 小さい列の順の上位 1 件は、その 1 行の大きい値だけを読む", async () => {
    // 今は、候補の 4 行の body を読んでから、上位 1 件を決める。
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 ORDER BY title DESC LIMIT 1");
    expect(m.chunks).toBe(1);
    expect(m.received).toBeLessThan(200 * KIB);
  });

  it("is-null-reads-value: 大きい列が NULL かどうかは、値を読まずに決まる", async () => {
    // 行の中には、値の置き場所を指す印がある。今は、extra の値 (200 KiB が 2 つ) を読んでから IS NULL を評価する。
    const m = await cost("SELECT id, extra IS NULL FROM doc WHERE g = 1 ORDER BY id");
    expect(m.chunks).toBe(0);
    expect(m.received).toBeLessThan(64 * KIB);
  });

  it("value-evaluated-on-worker: 大きい値の式の答えが小さければ、受け取る量も小さい", async () => {
    // 答えは 4 つの数。今は、Worker が 4 つの body (400 KiB) を受け取って length を評価する。Region が評価すれば、値は Region を出ない。
    const m = await cost("SELECT id, length(body) FROM doc WHERE g = 1 ORDER BY id");
    expect(m.received).toBeLessThan(64 * KIB);
  });

  it("whole-row-on-worker: 行の中の大きい値を読まない文は、行を丸ごと受け取らない", async () => {
    // 索引で引く文 (単独でも) と、書ける取引の中の鍵の読取は、Worker が行を丸ごと読む。今は 840 KiB と 420 KiB を受け取る。
    const byIndex = await cost("SELECT id, small FROM wide WHERE g = 1 ORDER BY id");
    expect(byIndex.received).toBeLessThan(64 * KIB);
    const inTxn = await cost("SELECT id, small FROM wide WHERE id = 1", "rollback");
    expect(inTxn.received).toBeLessThan(64 * KIB);
  });

  it("page-cut-rereads-row: Region の走査は、応答のページに収まらなかった行の大きい値を、2 度読まない", async () => {
    // 3 行 (2 チャンクずつ) を、1 ページに 1 行ずつ返す。今は、ページに収まらないと分かった行を捨て、次のページで読み直す
    // (チャンク 6 のところ 10)。受け取る量は変わらない。
    const m = await cost("SELECT id, body FROM doc WHERE id IN (5, 6, 7)");
    expect(m.methods).toBe("execCoprocessor×3");
    expect(m.chunks).toBe(6);
  });

  it("row-read-twice: 64 KiB を超える行の小さい列を書き換える UPDATE は、行を 1 度だけ読む", async () => {
    // 取引は 64 KiB を超える値を覚えないので、行を探すときと書くときに 1 度ずつ読む (2 往復、840 KiB)。
    const m = await cost("UPDATE wide SET small = 'changed' WHERE id = 1", "rollback");
    expect(m.trips).toBe(1);
    expect(m.received).toBeLessThan(500 * KIB);
  });
});
