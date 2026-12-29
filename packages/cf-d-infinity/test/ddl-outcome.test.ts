// I4。DDL の文の成否は、変更が確定したかだけで決まる。確定した後に Worker が手元のカタログを新しくできなくても、文は失敗にならない
// (失敗と答えれば、呼んだ側はやり直し、"already exists" を受け取る)。変更そのものが断られた理由も、カタログの取り直しの失敗に
// 置き換わらない。
//
// 文ごとに、その文が送る getCatalog の k 個目から後を全て失敗させる。k は 1 から、文が送る数を超えるまで。MetaDO が戻った後、
// 同じ Worker と別の Worker に変更が見えることと、文が成功したことが一致するかを調べる。オンライン DDL のジョブが残っていれば、
// 文は確定も中止もしていない (アラームか、同じ文の送り直しが続ける)。この時は、必ず失敗と答える。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { MetaRpc } from "../src/meta/meta-kernel";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { SimCluster } from "./sim/sim-cluster";

const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT)",
  "INSERT INTO t VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'z')",
  "CREATE INDEX old ON t (b)",
];
const SCHEMA = "SELECT group_concat(name || ':' || sql, ';') FROM (SELECT name, sql FROM sqlite_schema ORDER BY name)";

const STATEMENTS = {
  "CREATE TABLE": "CREATE TABLE u (id INTEGER PRIMARY KEY)",
  "DROP TABLE": "DROP TABLE t",
  "ADD COLUMN": "ALTER TABLE t ADD COLUMN c INTEGER",
  "ADD COLUMN (行を確かめる)": "ALTER TABLE t ADD COLUMN c INTEGER CHECK (c IS NULL OR c > 0)",
  "RENAME TO": "ALTER TABLE t RENAME TO t2",
  "CREATE INDEX": "CREATE INDEX ia ON t (a)",
  "CREATE UNIQUE INDEX": "CREATE UNIQUE INDEX ub ON t (b)",
  "DROP INDEX": "DROP INDEX old",
};

/** sql を、fromCall 個目から後の getCatalog を失敗させて実行する。 */
async function run(sql: string, fromCall: number) {
  const c = new SimCluster<V2CoprocessorPlan>({ regions: 2, coprocessorRunner: runV2Coprocessor });
  try {
    let calls = -Infinity;
    const meta: MetaRpc = {
      ...c.metaRpc,
      async getCatalog(...args) {
        if (++calls >= fromCall) throw new Error("MetaDO is overloaded");
        return c.metaRpc.getCatalog(...args);
      },
    };
    const engine = new SqlEngine(new DistributedTxnClient({ runtime: c.rt, rpc: c.rpc, tx: c.txRpc, meta }));
    const schema = async (e: SqlEngine) => JSON.stringify((await c.run(e.run(SCHEMA))).rows, (_k, v: unknown) => (typeof v === "bigint" ? String(v) : v));
    for (const s of SETUP) await c.run(engine.run(s));
    const before = await schema(engine);
    calls = 0;
    const error = await c.run(engine.run(sql)).then(() => undefined, (e: Error) => e);
    const failedCalls = calls - fromCall + 1;
    calls = -Infinity;
    const unfinished = c.meta.activeOnlineDdl() !== null;
    const other = new SqlEngine(c.newWorker());
    return { error, failedCalls, unfinished, changed: (await schema(other)) !== before, seen: (await schema(engine)) !== before };
  } finally {
    c.close();
  }
}

describe("カタログの取り直しに失敗しても、DDL の文の成否は確定したかどうかと一致する", () => {
  it.each(Object.entries(STATEMENTS))("%s", async (_name, sql) => {
    let afterCommit = 0;
    for (let k = 1; ; k++) {
      const r = await run(sql, k);
      const error = r.error?.message;
      if (r.unfinished) expect({ k, error }).not.toEqual({ k, error: undefined });
      else expect({ k, changed: r.changed, seen: r.seen, error }).toEqual({ k, changed: !error, seen: !error, error });
      if (r.failedCalls <= 0) break;
      if (!r.error) afterCommit++;
    }
    // 確定した後の取り直しを、少なくとも 1 度は失敗させている。
    expect(afterCommit).toBeGreaterThan(0);
  });

  it("重複する値への CREATE UNIQUE INDEX は、断られた後の取り直しに失敗しても、制約違反を返す", async () => {
    let afterRefusal = 0;
    for (let k = 1; ; k++) {
      const r = await run("CREATE UNIQUE INDEX ua ON t (a)", k);
      expect({ k, changed: r.changed, seen: r.seen }).toEqual({ k, changed: false, seen: false });
      const refused = r.error?.message.includes("UNIQUE constraint failed") ?? false;
      if (r.failedCalls <= 0) {
        expect(refused).toBe(true);
        break;
      }
      if (refused) afterRefusal++;
      // ジョブを始める前か、終える前に失敗した文だけが、失敗した呼出しの誤りを返す。
      else expect({ k, unstarted: k === 1 || r.unfinished }).toEqual({ k, unstarted: true });
    }
    expect(afterRefusal).toBeGreaterThan(0);
  });
});
