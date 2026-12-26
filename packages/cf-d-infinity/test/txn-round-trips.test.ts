// 規則 2 オラクル (I6): 開いている取引の中の 1 文が、前の応答を待ってから送る RPC の段数 (直列の往復)。
//
// ORM は文を 1 つずつ待つので、対話の取引の時間は (文の数) × (1 文の段数) × (1 往復の時間) になる。本番では、およそ 100 文の
// 取引が 7.3 秒かかった (1 往復が約 35 ms)。ここでは、アプリケーションが書く形ごとに 1 文の段数を固定し、変わったら落とす。
// 段数は仮想時計で数える (test/cost/harness.ts): RPC 1 回が 1 ms、Worker の中の計算は 0 ms なので、同時に送った RPC は 1 段。
//
// 表は公開アプリケーションでいちばん多い形: `id TEXT PRIMARY KEY` (rowid の表なので、行は rowid で d/ にあり、主キーは索引に
// ある。その項目は、行と同じ slot に置く: src/codec/key.ts の placesRowsByRowid) に、一意索引と普通の索引が 1 つずつ。Region は
// 4 つ (d/ を 2 つ、g/、u/)。比べる相手に、行のキーがそのまま主キーの `INTEGER PRIMARY KEY` の表も置く。答えは 1 文ごとに SQLite と
// 比べる。
//
// 主キーの項目が `u/` にあったとき (保存の形 1) の段数は、各行の後ろの「前:」に書く。
//
//   STATS=1 npx vitest run test/txn-round-trips.test.ts     # 形ごとの段数と RPC を表にして出す

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { HASH_SLOTS, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX, hashSlotOf } from "../src/codec/key";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { CostBed, answerDiff } from "./cost/harness";
import type { Stmt } from "./cost/generator";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";

const CHUNKS = 20;
const SETUP = [
  "CREATE TABLE t (id TEXT PRIMARY KEY, email TEXT NOT NULL, g INTEGER, v TEXT)",
  "CREATE UNIQUE INDEX t_email ON t (email)",
  "CREATE INDEX t_g ON t (g)",
  "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
  "CREATE TABLE requests (id TEXT PRIMARY KEY, owner_id TEXT NOT NULL, status TEXT)",
  `CREATE TABLE chunks (request_id TEXT NOT NULL, content_id TEXT NOT NULL, chunk_index INTEGER NOT NULL, body TEXT, done INTEGER NOT NULL DEFAULT 0,
     PRIMARY KEY (request_id, content_id, chunk_index))`,
  `INSERT INTO t VALUES ${Array.from({ length: 40 }, (_, i) => `('k${i}', 'e${i}@x', ${i % 5}, 'v${i}')`).join(", ")}`,
  `INSERT INTO notes VALUES ${Array.from({ length: 40 }, (_, i) => `(${i + 1}, 'b${i + 1}')`).join(", ")}`,
  "INSERT INTO requests VALUES ('r1', 'o1', 'open'), ('r2', 'o2', 'open')",
  `INSERT INTO chunks (request_id, content_id, chunk_index, body) VALUES ${Array.from({ length: CHUNKS }, (_, i) => `('r1', 'c${i % 3}', ${i}, 'b${i}')`).join(", ")}`,
];

const SELECT_CHUNK = "SELECT body, done FROM chunks WHERE request_id = ? AND content_id = ? AND chunk_index = ?";
/** 本番のループの 1 文: 自分のチャンクを、持ち主を確かめながら 1 つずつ書き換える。 */
const UPDATE_CHUNK = `UPDATE chunks SET done = 1, body = ? WHERE request_id = ? AND content_id = ? AND chunk_index = ?
  AND EXISTS (SELECT 1 FROM requests r WHERE r.id = chunks.request_id AND r.owner_id = ?) RETURNING chunk_index, done`;

type Step = readonly [sql: string, params: readonly (string | number)[], steps: number];
interface Shape {
  name: string;
  /** 取引の中で順に流す文と、それぞれの段数。 */
  run: readonly Step[];
  /** 取引の終え方。COMMIT なら、その段数。 */
  commit?: number;
}

const chunkKey = (i: number) => ["r1", `c${i % 3}`, i] as const;

const SHAPES: readonly Shape[] = [
  // 主キーの項目と行は同じ Region にあるので、項目を読む 1 回の点読取が行も返す (前: 2 段)。
  { name: "主キーで読む (2 回目は同じ行)", run: [["SELECT * FROM t WHERE id = ?", ["k3"], 1], ["SELECT * FROM t WHERE id = ?", ["k3"], 0]] },
  {
    name: "主キーで読んでから、同じ行を書き換える",
    run: [["SELECT * FROM t WHERE id = ?", ["k3"], 1], ["UPDATE t SET v = ? WHERE id = ?", ["x", "k3"], 0], ["SELECT v FROM t WHERE id = ?", ["k3"], 0]],
  },
  {
    // INSERT OR IGNORE は、主キーの項目だけを読んで覚える。その鍵の行は、ほかの鍵の項目を読む束に相乗りする (相乗りしなければ 2 段)。
    name: "あれば何もしない INSERT の後、その鍵とほかの鍵を IN で読む",
    run: [["INSERT OR IGNORE INTO t VALUES (?, ?, 0, 'new')", ["k3", "none@x"], 2], ["SELECT * FROM t WHERE id IN (?, ?, ?)", ["k3", "k4", "k5"], 1]],
  },
  { name: "読まずに主キーで書き換える", run: [["UPDATE t SET v = ? WHERE id = ?", ["x", "k4"], 1]] },
  { name: "主キーで読んでから、同じ行を消す", run: [["SELECT * FROM t WHERE id = ?", ["k5"], 1], ["DELETE FROM t WHERE id = ?", ["k5"], 0]] },
  { name: "読まずに主キーで消す", run: [["DELETE FROM t WHERE id = ?", ["k6"], 1]] },
  {
    name: "一意索引で読んでから、同じ行を書き換える",
    run: [["SELECT * FROM t WHERE email = ?", ["e7@x"], 2], ["UPDATE t SET v = ? WHERE email = ?", ["x", "e7@x"], 0]],
  },
  // 取引の最初の読取は、1 つの Region で読取時刻を決めてから残りを送るので、Region が 2 つなら 1 段多い。
  { name: "1 行を入れる", run: [["INSERT INTO t VALUES (?, ?, ?, ?)", ["n1", "n1@x", 1, "v"], 2], ["INSERT INTO t VALUES (?, ?, ?, ?)", ["n2", "n2@x", 1, "v"], 1]] },
  {
    name: "読んでから、あれば書き換え、なければ入れる",
    run: [
      ["SELECT * FROM t WHERE id = ?", ["k8"], 1],
      ["INSERT INTO t VALUES (?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET v = excluded.v", ["k8", "e8@x", 1, "x"], 0],
    ],
  },
  {
    name: "INTEGER PRIMARY KEY: 読んでから書き換える、読まずに書き換える、読まずに消す",
    run: [
      ["SELECT * FROM notes WHERE id = ?", [7], 1],
      ["UPDATE notes SET body = ? WHERE id = ?", ["x", 7], 0],
      ["UPDATE notes SET body = ? WHERE id = ?", ["x", 8], 1],
      ["DELETE FROM notes WHERE id = ?", [9], 1],
    ],
  },
  {
    name: `本番のループ: ${CHUNKS} 個のチャンクを 1 つずつ書き換える`,
    // 前: 最初の文が 4 段、後の文が 2 段、COMMIT が 3 段 (20 文で 42 段)。今は表が 1 つの Region に収まっているので、確定は 1 相。
    run: Array.from({ length: CHUNKS }, (_, i): Step => [UPDATE_CHUNK, [`n${i}`, ...chunkKey(i), "o1"], i === 0 ? 2 : 1]),
    commit: 1,
  },
  {
    name: `読んでから書くループ: ${CHUNKS} 個のチャンクを 1 つずつ読み、書き換える`,
    run: Array.from({ length: CHUNKS }, (_, i): Step[] => [
      // 前: 読む文が 2 段、最初の書く文が 2 段、COMMIT が 3 段 (40 文で 42 段)。
      [SELECT_CHUNK, chunkKey(i), 1],
      [UPDATE_CHUNK, [`m${i}`, ...chunkKey(i), "o1"], i === 0 ? 1 : 0],
    ]).flat(),
    commit: 1,
  },
];

const value = (v: string | number): SqlValue => (typeof v === "number" ? sqlInt(v) : sqlText(v));

describe("開いている取引の中の 1 文の直列の往復", () => {
  let bed: CostBed;
  beforeAll(async () => {
    // 表 t (tableId 1) の slot の半分で d/ を分け、g/ と u/ を別の Region にする。
    bed = await CostBed.of(SETUP, spansFromCuts([...tableSlotCuts([1], 2), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)]));
    expect(bed.cluster.meta.routes()).toHaveLength(4);
  });
  afterAll(() => bed.close());

  for (const shape of SHAPES)
    it(shape.name, async () => {
      await bed.begin();
      const got: number[] = [];
      const lines: string[] = [];
      let rpcs = 0;
      for (const [sql, raw] of shape.run) {
        const params = raw.map(value);
        const m = await bed.measure(sql, "txn", params);
        const diff = answerDiff({ ordered: false } as Stmt, bed.sqlite(sql, "txn", params), m.outcome);
        expect(diff, sql).toBeNull();
        got.push(m.trips);
        rpcs += m.rpcs;
        lines.push(`  ${String(m.trips).padStart(2)} 段  ${m.methods.padEnd(34)} ${sql.replace(/\s+/g, " ").slice(0, 96)}`);
      }
      const end = await bed.end(shape.commit === undefined ? "ROLLBACK" : "COMMIT");
      const total = got.reduce((a, b) => a + b, 0);
      if (process.env.STATS)
        console.log(
          [
            `${shape.name}: ${shape.run.length} 文で ${total} 段・RPC ${rpcs} 回` + (shape.commit === undefined ? "" : `、COMMIT ${end.trips} 段 (${end.methods})`),
            ...(lines.length > 8 ? [...lines.slice(0, 4), "  ...", ...lines.slice(-2)] : lines),
          ].join("\n"),
        );
      expect(got, lines.join("\n")).toEqual(shape.run.map(([, , steps]) => steps));
      if (shape.commit !== undefined) {
        expect(end.outcome).toEqual({ rows: [] });
        expect(end.trips).toBe(shape.commit);
        // 確定した後の表も SQLite と同じ。
        for (const sql of ["SELECT * FROM chunks ORDER BY request_id, content_id, chunk_index", "SELECT * FROM requests ORDER BY id"])
          expect(answerDiff({ ordered: true } as Stmt, bed.sqlite(sql, "auto"), (await bed.measure(sql, "auto")).outcome), sql).toBeNull();
      }
    });
});

// autocommit の 1 文 (確定を含む)。宣言した主キーの項目と行が同じ Region にあれば、鍵で 1 行を読み書きする文は 1 つの Region で済み、
// 確定は 1 相になる。鍵の範囲・順・先頭の列の接頭辞の読取は、段数と、Region の SQLite から読む行の数を固定する。
type Auto = readonly [sql: string, params: readonly (string | number)[], steps: number, rows: number];
const AUTO: readonly Auto[] = [
  // ほかの索引のない表 (requests): 入れる・鍵で読む・鍵で書き換える・鍵で消す。1 つの Region で済み、確定は 1 相。
  ["INSERT INTO requests VALUES (?, ?, ?)", ["r3", "o1", "open"], 2, 0], // 前: 4 段 (2 相)
  ["SELECT * FROM requests WHERE id = ?", ["r3"], 1, 2], // 前: 2 段
  ["UPDATE requests SET status = ? WHERE id = ?", ["done", "r1"], 2, 3], // 前: 5 段
  ["DELETE FROM requests WHERE id = ?", ["r2"], 2, 4], // 前: 4 段
  ["INSERT INTO requests VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET status = excluded.status", ["r1", "o1", "again"], 2, 3],
  ["INSERT OR REPLACE INTO requests VALUES (?, ?, ?)", ["r3", "o9", "new"], 2, 4],
  // 一意索引と普通の索引のある表 (t): 索引の Region にも書くので 2 相のまま。
  ["INSERT INTO t VALUES (?, ?, ?, ?)", ["a1", "a1@x", 1, "v"], 4, 0], // 前: 4 段
  ["SELECT * FROM t WHERE id = ?", ["k5"], 1, 2], // 前: 2 段
  // 比べる相手: 行のキーがそのまま主キーの表。
  ["INSERT INTO notes VALUES (?, ?)", [100, "x"], 2, 0],
  ["UPDATE notes SET body = ? WHERE id = ?", ["y", 7], 2, 2],
  // 宣言した主キーの範囲・順 (TEXT の 1 列)。項目は表の 2 つの Region に分かれている: 取引の最初の読取は、1 つの Region で読取時刻を
  // 決めてから残りを送るので、項目が `u/` の 1 つの Region にあったときより 1 段多い。読む行は、slot ごとの頭出し (項目のある
  // slot の数まで) と、答えの行。表が大きくなっても増えない (test/cost-oracle.test.ts)。
  ["SELECT id, v FROM t WHERE id > ? ORDER BY id LIMIT 5", ["k20"], 3, 29], // 前: 2 段・32 行
  ["SELECT id, v FROM t ORDER BY id DESC LIMIT 3", [], 3, 37], // 前: 2 段・12 行
  ["SELECT id FROM t WHERE id BETWEEN ? AND ?", ["k10", "k19"], 2, 10], // 前: 1 段・10 行
  ["SELECT max(id) FROM t", [], 2, 32],
  ["SELECT min(id) FROM t", [], 2, 32],
  ["SELECT max(id), min(id) FROM t", [], 2, 41], // 前: 1 段・41 行 (2 つの集約は、項目を全部読む)
  // 同じ読取を、1 つの Region に収まる表で。
  ["SELECT id, status FROM requests WHERE id > ? ORDER BY id LIMIT 5", ["r0"], 2, 5],
  // 複合主キーの先頭の列の接頭辞と、その中の順 (1 つの slot の中にある)。
  // 行が要る接頭辞の読取は、項目を走査する Region が行も返す (scan の follow)。
  ["SELECT chunk_index, body FROM chunks WHERE request_id = ?", ["r1"], 1, 40], // 前: 2 段・40 行
  ["SELECT chunk_index FROM chunks WHERE request_id = ? AND content_id = ? ORDER BY chunk_index DESC LIMIT 3", ["r1", "c0"], 1, 7],  // 最初の衝突で止まる文が、新しい行を入れるとき。制約を 1 つずつ確かめてから rowid の空きを読んでいた (前: 3 段と 5 段)。
  ["INSERT INTO requests VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET status = excluded.status", ["r8", "o1", "fresh"], 2, 0],
  ["INSERT OR IGNORE INTO t VALUES (?, ?, ?, ?)", ["a8", "a8@x", 1, "v"], 4, 0],
];

describe("autocommit の 1 文の直列の往復と、読む行", () => {
  let bed: CostBed;
  beforeAll(async () => {
    bed = await CostBed.of(SETUP, spansFromCuts([...tableSlotCuts([1], 2), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)]));
  });
  afterAll(() => bed.close());

  it("鍵で 1 行を読み書きする文、鍵の範囲・順・接頭辞", async () => {
    const lines: string[] = [];
    const got: [number, number][] = [];
    for (const [sql, raw] of AUTO) {
      const params = raw.map(value);
      const m = await bed.measure(sql, "auto", params);
      expect(answerDiff({ ordered: /ORDER BY/.test(sql) } as Stmt, bed.sqlite(sql, "auto", params), m.outcome), sql).toBeNull();
      got.push([m.trips, m.rows]);
      lines.push(`  ${String(m.trips).padStart(2)} 段 ${String(m.rows).padStart(4)} 行  ${m.methods.padEnd(64)} ${sql.replace(/\s+/g, " ").slice(0, 90)}`);
    }
    if (process.env.STATS) console.log(["autocommit:", ...lines].join("\n"));
    expect(got, lines.join("\n")).toEqual(AUTO.map(([, , steps, rows]) => [steps, rows]));
    for (const sql of ["SELECT * FROM requests ORDER BY id", "SELECT * FROM t ORDER BY id", "SELECT * FROM notes ORDER BY id"])
      expect(answerDiff({ ordered: true } as Stmt, bed.sqlite(sql, "auto"), (await bed.measure(sql, "auto")).outcome), sql).toBeNull();
  });
});

// 項目と行が同じ Region にあることは、近道であって前提ではない (規則 4)。rowid を明示した行は、項目とは別の slot に入る。表を slot の
// 半分で 2 つの Region に分け、行が反対側の Region にある鍵を作って、答えが同じで、往復が 1 つ増えるだけであることを固定する。
describe("主キーの項目と行が別の Region にあるとき", () => {
  it("答えは同じで、行を読む往復が 1 つ増える (batchGet と scan の follow は、行を持つ Region だけが行を返す)", async () => {
    // 'far' の項目の slot と、表の反対の半分にある slot。行の slot は rowid の下位の桁で決まる。
    const away = (hashSlotOf(sqlText("far")) + HASH_SLOTS / 2) % HASH_SLOTS;
    const bed = await CostBed.of(
      [
        "CREATE TABLE p (a TEXT, n INT, v TEXT, PRIMARY KEY (a, n))",
        "INSERT INTO p VALUES ('near', 0, 'x'), ('near', 1, 'y'), ('near', 2, 'z')",
        `INSERT INTO p (rowid, a, n, v) VALUES ${[0, 1, 2].map((n) => `(${64_000_000 + n * 64 + away}, 'far', ${n}, 'v${n}')`).join(", ")}`,
      ],
      spansFromCuts(tableSlotCuts([1], 2)),
    );
    try {
      expect(bed.cluster.meta.routes()).toHaveLength(2);
      const got: [string, number, string][] = [];
      for (const sql of [
        "SELECT v FROM p WHERE a = 'near' AND n = 1",
        "SELECT v FROM p WHERE a = 'far' AND n = 1",
        "SELECT n, v FROM p WHERE a = 'near'",
        "SELECT n, v FROM p WHERE a = 'far'",
        "UPDATE p SET v = 'w' WHERE a = 'near' AND n = 2",
        "UPDATE p SET v = 'w' WHERE a = 'far' AND n = 2",
        "SELECT a, n, v FROM p ORDER BY a, n",
      ]) {
        const m = await bed.measure(sql, "auto");
        expect(answerDiff({ ordered: /ORDER BY/.test(sql) } as Stmt, bed.sqlite(sql, "auto"), m.outcome), sql).toBeNull();
        got.push([sql, m.trips, m.methods]);
      }
      expect(got).toEqual([
        ["SELECT v FROM p WHERE a = 'near' AND n = 1", 1, "batchGet×1"],
        ["SELECT v FROM p WHERE a = 'far' AND n = 1", 2, "batchGet×2"],
        ["SELECT n, v FROM p WHERE a = 'near'", 1, "scan×1"],
        ["SELECT n, v FROM p WHERE a = 'far'", 2, "batchGet×1 scan×1"],
        ["UPDATE p SET v = 'w' WHERE a = 'near' AND n = 2", 2, "batchGet×1 commit1pc×1"],
        // 読んだ Region が 2 つで、書く Region が 1 つ: 項目が `u/` にあったときと同じ道 (Single-Writer) で、同じ 5 段。
        ["UPDATE p SET v = 'w' WHERE a = 'far' AND n = 2", 5, "batchGet×1 commitSingleWriter×1 get×1 prepareSingleWriter×1 refresh×1"],
        ["SELECT a, n, v FROM p ORDER BY a, n", expect.any(Number), expect.any(String)],
      ]);
    } finally {
      bed.close();
    }
  });
});

// 項目と一緒に読んだ行は、読まれるまで持つ (txn-client.ts の followedRows)。前に読んだ行の置き場 (pointCache) は 1,024 件で、古い
// ものから捨てる。同じ行がそこに残っている時に「もうある」と数えると、同じ束の項目がその行を押し出し、行だけを読む往復が増える。
// どれだけ読んだ後でも 1 段であることを、間に読む行の数を変えて確かめる。
describe("前に読んだ行を、項目と一緒に読み直すとき", () => {
  it("取引がそれまでに読んだ行の数に依らず、項目と行は 1 段で読める", async () => {
    const ROWS = 1_100;
    const id = (i: number) => `'k${String(i).padStart(4, "0")}'`;
    const list = (from: number, count: number) => Array.from({ length: count }, (_, i) => id(from + i)).join(", ");
    const bed = await CostBed.of(
      ["CREATE TABLE t (id TEXT PRIMARY KEY, v TEXT)", `INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_, i) => `(${id(i)}, 'v${i}')`).join(", ")}`],
      spansFromCuts([]),
    );
    try {
      const steps: [between: number, steps: number][] = [];
      for (let between = 480; between <= 512; between += 4) {
        await bed.begin();
        await bed.measure(`SELECT * FROM t WHERE id IN (${list(0, 10)})`, "txn");
        await bed.measure(`SELECT * FROM t WHERE id IN (${list(100, between)})`, "txn");
        const sql = `SELECT * FROM t WHERE id IN (${list(0, 10)}, ${list(1_000, 20)})`;
        const m = await bed.measure(sql, "txn");
        expect(answerDiff({ ordered: false } as Stmt, bed.sqlite(sql, "txn"), m.outcome)).toBeNull();
        steps.push([between, m.trips]);
        await bed.end("ROLLBACK");
      }
      expect(steps).toEqual(steps.map(([between]) => [between, 1]));
    } finally {
      bed.close();
    }
  });
});
