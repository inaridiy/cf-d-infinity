// 大きい値を持つ表で、読む量が要る分を超える、直していない形 (test/cost/large-values.ts の KNOWN_LARGE)。
// 乱択の費用オラクル (test/large-value-costs.test.ts) が見つけたものを、原因ごとに 1 つの文にした再現。答えはどれも正しい。
//
// どれも、望む費用を表明している (今は落ちる)。行の外に置いた値 (TOAST) のチャンクは 1 つ 512 KiB まで、列の値が 64 KiB を
// 超えると行の外に出る。
//
// 上位 n 件の 2 つ (offset-values-read、virtual-columns-read-first) と、表が分かれているときの 1 つ (top-n-per-region) は、値を読む
// 時が、答えの行の決まる時より早い。次の 2 つは「Worker が行を鍵で読む」道で起きる (索引引きと、書ける取引の中の鍵の読取)。
// 最後の 1 つは、取引の写しの大きさの上限 (64 KiB) による。直したものは test/large-value-reads.test.ts にある。
//
//   OPEN=1 npx vitest run test/open/large-value-costs.test.ts

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { CostBed } from "../cost/harness";
import { compareStrictResults } from "../oracle/sqlite-oracle";
import { SIM_TABLE_ID, spansFromCuts, tableSlotCuts } from "../sim/region-cuts";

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

  it("offset-values-read: OFFSET で捨てる行の大きい値は読まない", async () => {
    // 答えは 1 行。今は、走査が上位 2 行 (LIMIT + OFFSET) を残して値を読み、上の上位 n 件が 1 行を捨てる (チャンク 2)。
    // 直すなら、値を読むのを、上位 n 件が答えの行を決めた後にする (上位 n 件の上に、値を読む節を置く)。
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 ORDER BY title LIMIT 1 OFFSET 1");
    expect(m.chunks).toBe(1);
  });

  it("virtual-columns-read-first: 計算する列 (VIRTUAL) を出す上位 1 件も、その 1 行の大きい値だけを読む", async () => {
    // VIRTUAL 列は、元の列を取り出してから計算する。今は、その列を出す文では、上位 n 件に残る行を先に選ばない (候補の 4 行を読む)。
    await bed.measure("CREATE TABLE vdoc (id INTEGER PRIMARY KEY, g INTEGER, title TEXT, body TEXT, tl INTEGER GENERATED ALWAYS AS (length(title)) VIRTUAL)", "auto");
    bed.oracle.db.exec("CREATE TABLE vdoc (id INTEGER PRIMARY KEY, g INTEGER, title TEXT, body TEXT, tl INTEGER GENERATED ALWAYS AS (length(title)) VIRTUAL)");
    for (const sql of ["CREATE INDEX vdoc_g ON vdoc (g)", ...[1, 2, 3, 4].map((n) => `INSERT INTO vdoc (id, g, title, body) VALUES (${n}, 1, 't${n}', ${text(100 * KIB)})`)]) {
      await bed.measure(sql, "auto");
      bed.oracle.db.exec(sql);
    }
    const m = await cost("SELECT id, tl, body FROM vdoc WHERE g = 1 ORDER BY title DESC LIMIT 1");
    expect(m.chunks).toBe(1);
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

  it("row-read-twice: 64 KiB を超える行の小さい列を書き換える UPDATE は、行を 1 度だけ読む", async () => {
    // 取引は 64 KiB を超える値を覚えないので、行を探すときと書くときに 1 度ずつ読む (2 往復、840 KiB)。
    const m = await cost("UPDATE wide SET small = 'changed' WHERE id = 1", "rollback");
    expect(m.trips).toBe(1);
    expect(m.received).toBeLessThan(500 * KIB);
  });
});

describe("表が複数の Region に分かれているときの、要る分を超える読取", () => {
  let bed: CostBed;
  beforeAll(async () => {
    bed = await CostBed.of(
      [
        "CREATE TABLE doc (id INTEGER PRIMARY KEY, title TEXT, body TEXT)",
        ...[1, 2, 3, 4, 5, 6, 7, 8].map((n) => `INSERT INTO doc VALUES (${n}, 't${n}', ${text(100 * KIB)})`),
      ],
      // 表を 2 つの Region に分ける (行は、主キーのハッシュで両方に散る)。
      spansFromCuts(tableSlotCuts([SIM_TABLE_ID], 2)),
    );
  });
  afterAll(() => bed.close());

  it("top-n-per-region: Region が上位 n 件まで行う走査は、表が分かれていても、答えに残る行の大きい値だけを読む", async () => {
    // Region は、自分の上位 n 件に残った行の値を読んで返す。今は、2 つの Region がそれぞれ 1 行を読み、Worker が 1 行を捨てる
    // (チャンク 2)。表が 1 つの Region にあれば 1 (test/large-value-reads.test.ts)。答えは同じで、読む量だけが置き場所で変わる。
    // 直すなら、Region が値の代わりに印を返し、Worker が、全部の Region から選んだ後に値を読む (往復が 1 つ増える)。
    const sql = "SELECT id, body FROM doc ORDER BY title DESC LIMIT 1";
    const m = await bed.measure(sql, "auto");
    const want = bed.sqlite(sql, "auto");
    if ("error" in want || "error" in m.outcome) throw new Error(`${sql}: ${JSON.stringify("error" in want ? want : m.outcome)}`);
    expect(compareStrictResults({ columns: [], rows: want.rows }, { columns: [], rows: m.outcome.rows }, { sortMode: "nosort" })).toMatchObject({ ok: true });
    expect(m.methods).toBe("execCoprocessor×2");
    expect(m.chunks).toBe(1);
  });
});
