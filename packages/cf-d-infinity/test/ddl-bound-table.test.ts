// DDL は、束縛した時の表の形にだけ適用する (規則 2 オラクル、I4)。
//
// CREATE INDEX の式と WHERE、ADD COLUMN の CHECK と生成列は、束縛した時の列の番号と置き場所を指す。束縛してから適用するまでに
// 別の接続が列の名前や並びを変えると、sqlite_master の文面と実際の働きが食い違う: 文面は今の列 x を名指すのに、古い列 x
// (今の y) を見る索引や、もうない列を名指して、表のその後の ALTER TABLE を全て失敗させる索引ができる。
//
// 開始の時刻をずらしながら、列の名前を入れ替える接続と、その列に束縛する DDL の接続を重ねる。終わった後の sqlite_master の文面を
// そのまま本物の SQLite に渡し、同じ書込を同じだけ受け付け、同じ行になることを確かめる。

import { afterEach, describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";

const SEEDS = Number(process.env.SEEDS ?? 60);
const SWAP = ["ALTER TABLE t RENAME COLUMN x TO z", "ALTER TABLE t RENAME COLUMN y TO x", "ALTER TABLE t RENAME COLUMN z TO y"];
/** x に束縛する DDL。 */
const DDL = {
  "一意索引 (列)": "CREATE UNIQUE INDEX u ON t (x)",
  "一意索引 (式)": "CREATE UNIQUE INDEX u ON t (lower(x))",
  "部分索引": "CREATE UNIQUE INDEX u ON t (k) WHERE x = 'p'",
  "生成列": "ALTER TABLE t ADD COLUMN g AS (lower(x))",
  "CHECK": "ALTER TABLE t ADD COLUMN g INT DEFAULT 1 CHECK (x <> 'bad')",
  // 列に束縛した式は持たないが、前の版の列の一覧から作った文面を残してはならない。
  "列の追加": "ALTER TABLE t ADD COLUMN g INT DEFAULT 1",
};
/** 列 x と y のどちらを見ているかで、受け付けるかどうかか、できる行が変わる書込。 */
const WRITES = [
  "INSERT INTO t(id, k, x, y) VALUES (1, 1, 'same', 'Ya')",
  "INSERT INTO t(id, k, x, y) VALUES (2, 2, 'same', 'Yb')",
  "INSERT INTO t(id, k, x, y) VALUES (3, 3, 'Xc', 'equal')",
  "INSERT INTO t(id, k, x, y) VALUES (4, 4, 'Xd', 'equal')",
  "INSERT INTO t(id, k, x, y) VALUES (5, 9, 'p', 'Ye')",
  "INSERT INTO t(id, k, x, y) VALUES (6, 9, 'p', 'Yf')",
  "INSERT INTO t(id, k, x, y) VALUES (7, 8, 'Xg', 'p')",
  "INSERT INTO t(id, k, x, y) VALUES (8, 8, 'Xh', 'p')",
  "INSERT INTO t(id, k, x, y) VALUES (10, 10, 'bad', 'Yi')",
  "INSERT INTO t(id, k, x, y) VALUES (11, 11, 'Xj', 'bad')",
];

let cluster: SimCluster<V2CoprocessorPlan> | undefined;
const closeCluster = () => {
  cluster?.close();
  cluster = undefined;
};
afterEach(closeCluster);

async function race(seed: number, ddl: string) {
  const c = (cluster = new SimCluster<V2CoprocessorPlan>({ seed, regions: 4, maxDelayMs: 10, coprocessorRunner: runV2Coprocessor }));
  const [a, b] = [new SqlEngine(c.newClient()), new SqlEngine(c.newClient())];
  await c.run(a.run("CREATE TABLE t (id INTEGER PRIMARY KEY, k INT, x TEXT, y TEXT)"));
  // b に、入れ替える前のカタログを持たせる。
  await c.run(b.run("SELECT * FROM t"));
  const [swapped, made] = await c.run(
    Promise.allSettled([
      (async () => {
        for (const sql of SWAP) await a.run(sql);
      })(),
      (async () => {
        await sleep(c.rt, (seed * 7) % 400);
        try {
          await b.run(ddl);
        } catch (e) {
          // 失敗した文は取引を開いたままにする。クライアントと同じく巻き戻し、DDL の予約を放す。
          if (b.inTransaction()) await b.rollback();
          throw e;
        }
      })(),
    ]),
  );
  return { c, e: new SqlEngine(c.newClient()), swapped, made };
}

/** sqlite_master の文面を本物の SQLite に渡し、同じ書込への反応と、できた行を比べる。 */
async function textMatchesBehaviour(c: SimCluster<V2CoprocessorPlan>, e: SqlEngine, label: string) {
  const oracle = new SqliteOracle();
  try {
    const { rows } = await c.run(e.run("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY rowid"));
    const texts = rows.map(([sql]) => String(sql!.value));
    for (const sql of texts) expect(() => oracle.db.exec(sql), `${label}: SQLite が文面を断る: ${texts.join("; ")}`).not.toThrow();
    for (const sql of WRITES) {
      let [expected, got] = [true, true];
      try {
        oracle.db.exec(sql);
      } catch {
        expected = false;
      }
      await c.run(e.run(sql)).catch(() => (got = false));
      expect(got, `${label}: ${sql}\n${texts.join("; ")}`).toBe(expected);
    }
    const all = "SELECT * FROM t ORDER BY id";
    const cmp = compareStrictResults(oracle.run(all), await c.run(e.run(all)), { sortMode: "nosort" });
    expect(cmp, `${label}: ${cmp.diff ?? ""}\n${texts.join("; ")}`).toMatchObject({ ok: true });
    // 文面が壊れていれば、表のその後の変更は全て失敗する。
    await c.run(e.run("ALTER TABLE t RENAME COLUMN k TO kk"));
  } finally {
    oracle.close();
  }
}

describe("列の名前を入れ替える接続と重なった DDL", () => {
  for (const [name, ddl] of Object.entries(DDL))
    for (const [how, text] of [["自動確定", ddl], ["1 要求の中の取引", `BEGIN; ${ddl}; COMMIT`]] as const)
      it(`${name}: ${how}`, async () => {
        let both = 0;
        for (let seed = 1; seed <= SEEDS; seed++) {
          const { c, e, swapped, made } = await race(seed, text);
          const label = `seed ${seed}`;
          expect(swapped, label).toMatchObject({ status: "fulfilled" });
          // 途中の版では x がないので、その誤りだけは正しい。
          if (made.status === "rejected") expect(String(made.reason.message), label).toMatch(/no such column: x/);
          else both++;
          await textMatchesBehaviour(c, e, label);
          closeCluster();
        }
        // 重なりが空振りしていないこと。
        expect(both).toBeGreaterThan(SEEDS / 3);
      });
});
