// 大きい値を持つ表で、文が要る分だけを読むことの、決まった形の検査 (乱択の検査は test/large-value-costs.test.ts)。
//
// 不変条件: 行の外に置いた値 (TOAST。列の値が 64 KiB を超えると行の外に出る。チャンクは 1 つ 512 KiB まで) のチャンクは、その値を
// 使うと決まってから読む。乱択の費用オラクルが見つけた原因を、直したものから、原因ごとに 1 つの文にして置く。直していないものは
// test/open/large-value-costs.test.ts。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { CostBed } from "./cost/harness";
import { compareStrictResults } from "./oracle/sqlite-oracle";
import { spansFromCuts } from "./sim/region-cuts";

const KIB = 1024;
const text = (bytes: number) => `substr(replace(hex(zeroblob(${bytes / 2})), '00', 'ab'), 1, ${bytes})`;

describe("大きい値を持つ表で、要る分だけを読む", () => {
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
    // 4 行のうち、条件に合うのは 1 行。条件の読む列 (note) を先に取り出し、合った行だけ body を読む (前は、4 行の body を読んでいた)。
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 AND note = 'n2'");
    expect(m.chunks).toBe(1);
    expect(m.received).toBeLessThan(200 * KIB);
  });

  it("is-null-reads-value: 大きい列が NULL かどうかは、値を読まずに決まる", async () => {
    // 行の中には、値の置き場所を指す印がある。行の外に置いた値は必ず NULL でないので、印だけで決まる (前は、200 KiB の値を 2 つ読んでいた)。
    const m = await cost("SELECT id, extra IS NULL FROM doc WHERE g = 1 ORDER BY id");
    expect(m.chunks).toBe(0);
    expect(m.received).toBeLessThan(64 * KIB);
  });

  it("大きい列が NULL かどうかと、値の両方を見る文は、値を読む", async () => {
    const m = await cost("SELECT id, extra IS NULL, length(coalesce(extra, x'00')) FROM doc WHERE g = 1 ORDER BY id");
    expect(m.chunks).toBe(2);
  });

  it("NULL かどうかだけを見る列と、値を読む列: 読むのは、条件に合った行の、値を読む列だけ", async () => {
    // extra が NULL でない 2 行の body だけを読む。extra の値は読まない。
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 AND extra IS NOT NULL ORDER BY id");
    expect(m.chunks).toBe(2);
  });

  it("Region が表を走査する文も、大きい列が NULL かどうかは、値を読まずに決める", async () => {
    const m = await cost("SELECT id, extra IS NULL FROM doc WHERE note LIKE 'n%' ORDER BY id");
    expect(m.methods).toBe("execCoprocessor×1");
    expect(m.chunks).toBe(0);
  });

  it("大きい列そのものに条件があり、別の大きい列を答えに出す文は、往復を増やさないように、全部を 1 回で読む", async () => {
    // extra (200 KiB) を持つのは 2 行。条件の列を先に読んで、合った 2 行だけ body を読めば、チャンクは 6 から 4 に減るが、チャンクを
    // 読む往復が 2 回に分かれる。往復を増やさないほうを選んだ (codec/toast.ts の decodeMatchingTableRowsAsync)。
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 AND length(extra) > 1000 ORDER BY id");
    expect(m.chunks).toBe(6);
    expect(m.trips).toBe(3);
  });

  it("Region の走査は、応答のページに収まらなかった行の大きい値を、2 度読まない", async () => {
    // 3 行 (2 チャンクずつ) を、1 ページ (1 MiB) に 1 行ずつ返す。行の中の印に値の大きさがあるので、収まらない行は、読まずに
    // 次のページへ回す (前は、読んでから捨てて、次のページで読み直していた: チャンク 10)。ページの数は変わらない。
    const m = await cost("SELECT id, body FROM doc WHERE id IN (5, 6, 7)");
    expect(m.methods).toBe("execCoprocessor×3");
    expect(m.chunks).toBe(6);
  });

  it("1 バイトに収まらない文字の値でも、ページの切れ目は変わらず、答えも同じ", async () => {
    // 印にあるのは UTF-8 のバイト数と文字の数。応答に占める大きさ (UTF-16) の下限を、そこから決める。
    await bed.measure("CREATE TABLE ja (id INTEGER PRIMARY KEY, body TEXT)", "auto");
    bed.oracle.db.exec("CREATE TABLE ja (id INTEGER PRIMARY KEY, body TEXT)");
    for (const n of [1, 2, 3, 4]) {
      const sql = `INSERT INTO ja VALUES (${n}, replace(hex(zeroblob(${100_000 + n * 20_000})), '00', 'あ'))`;
      await bed.measure(sql, "auto");
      bed.oracle.db.exec(sql);
    }
    const m = await cost("SELECT id, body FROM ja WHERE id IN (1, 2, 3, 4)");
    // 4 つの値は UTF-16 で 240〜360 KB。3 つで 1 ページ (1 MiB) が埋まり、4 つ目は次のページ。UTF-8 では 360〜540 KB で、
    // チャンクは 1・1・1・2 個。4 つ目を読んでから捨てれば、7 個になる。
    expect(m.methods).toBe("execCoprocessor×2");
    expect(m.chunks).toBe(5);
  });

  // 上位 n 件の下の走査は、上の上位 n 件の並びと n を受け取り、上位 n 件に残らない行の大きい値を読まない
  // (答えの検査は test/top-n-late-values.test.ts)。
  it("小さい列の順の上位 1 件は、その 1 行の大きい値だけを読む", async () => {
    // 索引で引いた 4 行のうち、上位に残るのは 1 行 (前は、4 行の body を読んでから選んでいた)。
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 ORDER BY title DESC LIMIT 1");
    expect(m.chunks).toBe(1);
    expect(m.received).toBeLessThan(200 * KIB);
  });

  it("OFFSET のある上位 n 件は、LIMIT + OFFSET 行の大きい値を読む", async () => {
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 ORDER BY title LIMIT 1 OFFSET 1");
    expect(m.chunks).toBe(2);
  });

  it("取引の中の、鍵の一覧からの上位 1 件も、その 1 行だけを読む", async () => {
    const m = await cost("SELECT id, body FROM doc WHERE id IN (1, 2, 3, 4) ORDER BY title DESC LIMIT 1", "rollback");
    expect(m.methods).not.toMatch(/execCoprocessor/);
    expect(m.chunks).toBe(1);
  });

  it("並びの式が大きい列を読む文は、候補の全部の値を読む", async () => {
    const m = await cost("SELECT id, body FROM doc WHERE g = 1 ORDER BY length(body), id DESC LIMIT 1");
    expect(m.chunks).toBe(4);
  });

  it("上位 n 件と走査の間に条件の節がある文と、行の値で誤りになりうる式を出す文は、今までどおり全部を読む", async () => {
    // 条件が副問い合わせを持つと、走査の外の節になる。その条件で落ちる行は、走査の上位 n 件に数えてはならない。
    const filtered = await cost("SELECT id, body FROM doc WHERE g = 1 AND id + (SELECT 0) < 4 ORDER BY title DESC LIMIT 1");
    expect(filtered.chunks).toBe(4);
    // abs() は値によって誤りになる。落とした行では評価されなくなるので、渡さない (誤りの出方を、行の届く順に依らせない)。
    const fallible = await cost("SELECT id, body, abs(g - 1) FROM doc WHERE g = 1 ORDER BY title DESC LIMIT 1");
    expect(fallible.chunks).toBe(4);
  });

  // Region が上位 n 件まで行う走査 (索引のない並び、鍵の一覧、主キーの範囲) は、候補を 1 つも落とさず、そのまま答えに載るだけの
  // 大きい値を、上位 n 件が決まってから、残った行の分だけ読む。
  it("索引のない列の順で表の全部から上位 1 件: Region が読む大きい値は、その 1 行の分だけ", async () => {
    // 前は、表の全部の行の大きい値を読んでから選んでいた (body 10 個と extra 2 個)。
    const m = await cost("SELECT * FROM doc ORDER BY note DESC LIMIT 1");
    expect(m.methods).toBe("execCoprocessor×1");
    // note の最後は n7 (g = 2 の行。body は 2 チャンク、extra は NULL)。
    expect(m.chunks).toBe(2);
  });

  it("鍵の一覧と、主キーの範囲からの上位 1 件も、その 1 行だけ", async () => {
    const keys = await cost("SELECT id, body FROM doc WHERE id IN (1, 2, 3, 4) ORDER BY title DESC LIMIT 1");
    expect(keys.methods).toBe("execCoprocessor×1");
    expect(keys.chunks).toBe(1);
    const range = await cost("SELECT id, body FROM doc WHERE id >= 2 AND g = 1 ORDER BY note LIMIT 1 OFFSET 1");
    // LIMIT + OFFSET の 2 行。
    expect(range.chunks).toBe(2);
  });

  it("Region の上位 n 件でも、並びや式が読む大きい値は、先に読む", async () => {
    // 並びが大きい列を読む。
    expect((await cost("SELECT id FROM doc WHERE id IN (1, 2, 3, 4) ORDER BY length(body), id DESC LIMIT 1")).chunks).toBe(4);
    // 答えの式が大きい列を読む (そのまま載る値ではない)。
    expect((await cost("SELECT id, length(body) FROM doc WHERE id IN (1, 2, 3, 4) ORDER BY title LIMIT 1")).chunks).toBe(4);
    // 同じ列を、そのまま出すのと式で使うのと両方。
    expect((await cost("SELECT id, body, length(body) FROM doc WHERE id IN (1, 2, 3, 4) ORDER BY title LIMIT 1")).chunks).toBe(4);
  });

  it("取引が書いた行を除かせる走査と、主キーの順に併合する走査でも、答えは同じで、読むのは残った行だけ", async () => {
    await bed.begin();
    try {
      for (const sql of ["UPDATE doc SET note = 'n9' WHERE id = 1", "DELETE FROM doc WHERE id = 6"]) {
        await bed.measure(sql, "txn");
        bed.oracle.db.exec(sql);
      }
      // 書いた行 (id = 1) は Worker が足し、消した行は出ない。
      const got = await bed.measure("SELECT id, body FROM doc ORDER BY note DESC LIMIT 2", "txn");
      expect(got.outcome).toEqual({ rows: bed.oracle.run("SELECT id, body FROM doc ORDER BY note DESC LIMIT 2").rows });
      // Region が読むのは、自分の上位 2 行 (n7 と n5 の行。2 チャンクずつ) だけ。Worker が、書いた行 (id = 1) の 1 チャンクを足す
      // (前は、Region が、書いた鍵の他の 5 行を全部読んでいた: 8)。
      expect(got.chunks).toBe(5);
    } finally {
      await bed.end("ROLLBACK");
    }
    // 主キーの順の上位 n 件。
    const merged = await cost("SELECT id, body FROM doc ORDER BY id DESC LIMIT 2");
    expect(merged.chunks).toBe(4);
  });

  it("残った行の合計が Region の応答の上限 (16 MiB) を超える上位 n 件は、値を読む前に、上位 n 件を外した走査に切り替わる", async () => {
    // 3 MiB の BLOB (6 チャンク) が 6 行で 18 MiB。Region は、印にある大きさで応答に収まらないと分かるので、値を読まずに断る。
    // Worker は、上位 n 件を外した走査 (1 ページに 1 行) に切り替えて、自分で上位 n 件を選ぶ (Worker の上限は 32 MiB)。答えは同じ。
    for (const sql of ["CREATE TABLE huge (id INTEGER PRIMARY KEY, note TEXT, body BLOB)", ...[1, 2, 3, 4, 5, 6].map((n) => `INSERT INTO huge VALUES (${n}, 'h${(n * 5) % 7}', zeroblob(${3 * KIB * KIB}))`)]) {
      await bed.measure(sql, "auto");
      bed.oracle.db.exec(sql);
    }
    const all = await cost("SELECT id, body FROM huge ORDER BY note LIMIT 6");
    // 6 行の 36 チャンクを 1 度ずつ (前は、Region が全部読んでから断って、もう 1 度読んでいた: 72)。
    expect(all.chunks).toBe(36);
    // 収まる数なら、Region が選んで返す。
    const two = await cost("SELECT id, body FROM huge ORDER BY note LIMIT 2");
    expect(two.methods).toBe("execCoprocessor×1");
    expect(two.chunks).toBe(12);
    // 文字列は、応答では 1 文字 1 バイトでも、記憶の見積もりは 1 文字 2 バイト: 応答に収まらない大きさは、Worker の上限も超える。
    // 資源の上限の誤りで、行の置き場所には依らない (今までと同じ)。
    for (const sql of ["CREATE TABLE hugetext (id INTEGER PRIMARY KEY, note TEXT, body TEXT)", ...[1, 2, 3, 4, 5, 6].map((n) => `INSERT INTO hugetext VALUES (${n}, 'h${n}', ${text(3 * KIB * KIB)})`)]) {
      await bed.measure(sql, "auto");
      bed.oracle.db.exec(sql);
    }
    const refused = await bed.measure("SELECT id, body FROM hugetext ORDER BY note LIMIT 6", "auto");
    expect(refused.outcome).toMatchObject({ error: expect.stringContaining("top-N memory limit exceeded") });
    // どちらの上限も、値を読む前に分かる (Worker は、5 行目までを受け取ってから断る)。
    expect(refused.chunks).toBeLessThanOrEqual(36);
  }, 120_000);
});
