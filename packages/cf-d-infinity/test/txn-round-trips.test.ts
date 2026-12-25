// 規則 2 オラクル (I6): 開いている取引の中の 1 文が、前の応答を待ってから送る RPC の段数 (直列の往復)。
//
// ORM は文を 1 つずつ待つので、対話の取引の時間は (文の数) × (1 文の段数) × (1 往復の時間) になる。本番では、およそ 100 文の
// 取引が 7.3 秒かかった (1 往復が約 35 ms)。ここでは、アプリケーションが書く形ごとに 1 文の段数を固定し、変わったら落とす。
// 段数は仮想時計で数える (test/cost/harness.ts): RPC 1 回が 1 ms、Worker の中の計算は 0 ms なので、同時に送った RPC は 1 段。
//
// 表は公開アプリケーションでいちばん多い形: `id TEXT PRIMARY KEY` (rowid の表なので、主キーは一意索引 u/ にあり、行は rowid で
// d/ にある) に、一意索引と普通の索引が 1 つずつ。Region は 4 つ (d/ を 2 つ、g/、u/)。比べる相手に、行のキーがそのまま主キーの
// `INTEGER PRIMARY KEY` の表も置く。答えは 1 文ごとに SQLite と比べる。
//
//   STATS=1 npx vitest run test/txn-round-trips.test.ts     # 形ごとの段数と RPC を表にして出す

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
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
  { name: "主キーで読む (2 回目は同じ行)", run: [["SELECT * FROM t WHERE id = ?", ["k3"], 2], ["SELECT * FROM t WHERE id = ?", ["k3"], 0]] },
  {
    name: "主キーで読んでから、同じ行を書き換える",
    run: [["SELECT * FROM t WHERE id = ?", ["k3"], 2], ["UPDATE t SET v = ? WHERE id = ?", ["x", "k3"], 0], ["SELECT v FROM t WHERE id = ?", ["k3"], 0]],
  },
  { name: "読まずに主キーで書き換える", run: [["UPDATE t SET v = ? WHERE id = ?", ["x", "k4"], 2]] },
  { name: "主キーで読んでから、同じ行を消す", run: [["SELECT * FROM t WHERE id = ?", ["k5"], 2], ["DELETE FROM t WHERE id = ?", ["k5"], 0]] },
  { name: "読まずに主キーで消す", run: [["DELETE FROM t WHERE id = ?", ["k6"], 2]] },
  {
    name: "一意索引で読んでから、同じ行を書き換える",
    run: [["SELECT * FROM t WHERE email = ?", ["e7@x"], 2], ["UPDATE t SET v = ? WHERE email = ?", ["x", "e7@x"], 0]],
  },
  // 取引の最初の読取は、1 つの Region で読取時刻を決めてから残りを送るので、Region が 2 つなら 1 段多い。
  { name: "1 行を入れる", run: [["INSERT INTO t VALUES (?, ?, ?, ?)", ["n1", "n1@x", 1, "v"], 2], ["INSERT INTO t VALUES (?, ?, ?, ?)", ["n2", "n2@x", 1, "v"], 1]] },
  {
    name: "読んでから、あれば書き換え、なければ入れる",
    run: [
      ["SELECT * FROM t WHERE id = ?", ["k8"], 2],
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
    run: Array.from({ length: CHUNKS }, (_, i): Step => [UPDATE_CHUNK, [`n${i}`, ...chunkKey(i), "o1"], i === 0 ? 4 : 2]),
    commit: 3,
  },
  {
    name: `読んでから書くループ: ${CHUNKS} 個のチャンクを 1 つずつ読み、書き換える`,
    run: Array.from({ length: CHUNKS }, (_, i): Step[] => [
      [SELECT_CHUNK, chunkKey(i), 2],
      [UPDATE_CHUNK, [`m${i}`, ...chunkKey(i), "o1"], i === 0 ? 2 : 0],
    ]).flat(),
    commit: 3,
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
