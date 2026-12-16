// 規則 2 スケール予算オラクル (軸 A、Phase 2-S2 で直す。持ち主は DistributedTxnClient と MetaDO の制御面)。
//
// 1 つの Region に閉じた点 SELECT と autocommit の 1PC INSERT は、カタログ・経路・rowid ブロックのキャッシュが温まった後、
// クラスタの Region 数 N に依らず次の予算で済まなければならない。
// - MetaDO への RPC: 0 (Worker の Catalog / Routes キャッシュと rowid ブロック予約で賄う)
// - TxDO への RPC: 0 (1PC)
// - Region への RPC: 1〜2、宛先は行を持つ 1 つの Region だけ (触れていない Region へは 0)
// N = 4 と N = 32 で同じ予算になること (費用が Region 数に比例しないこと) も確かめる。
//
// 現状は失敗する (N = 4 と N = 32 で同じ数。Region 数に比例はしないが、MetaDO を毎文通る):
// - 点 SELECT: MetaDO 2 (getCatalog, begin)、Region 1 (execCoprocessor)
// - 明示値の 1PC INSERT: MetaDO 4 (getCatalog, begin, bumpRowidCounter, witnessCommit)、Region 2 (get, commit1pc)
// - 自動採番の INSERT: MetaDO 5 (上に allocateRowidBlock が加わる)、Region 3 (get, get, commit1pc) で Region 予算も超える
// 自動採番の INSERT は依頼の 2 文に加えて置いた (rowid ブロックの予約が MetaDO 往復を生む経路なので)。

import { expect, it } from "vitest";
import { encodeDataRowKey, slot16Of } from "../../src/codec/key";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { sqlInt, type SqlValue } from "../../src/value";
import { tableSlotSpans } from "../sim/region-cuts";
import { SimCluster } from "../sim/sim-cluster";
import { keyIn } from "../sim/storage-probe";

type Cluster = SimCluster<V2CoprocessorPlan>;

function ownerOf(c: Cluster, id: bigint) {
  const t = c.meta.getCatalog().tablesByFoldedName.get("t")!;
  const v = sqlInt(id);
  const key = encodeDataRowKey(t.tableId, slot16Of(v), [v]);
  return c.meta.routes().find((r) => keyIn(r.span, key))!.regionId;
}

/** 1 文の間に送られた RPC を宛先ごとに数え、予算の観点で要約する。 */
async function rpcSummary(c: Cluster, engine: SqlEngine, owner: string | null, sql: string, params: SqlValue[] = []) {
  const from = c.trace.length;
  await c.run(engine.run(sql, params));
  const counts: Record<string, number> = {};
  for (const line of c.trace.slice(from)) {
    const id = line.split(" ")[1]!;
    counts[id] = (counts[id] ?? 0) + 1;
  }
  const regions = Object.keys(counts).filter((id) => /^r\d+$/.test(id));
  const regionRpcs = regions.reduce((n, id) => n + counts[id]!, 0);
  if (process.env.STATS === "1")
    console.log(c.meta.routes().length, sql, regionRpcs, c.trace.slice(from).map((l) => l.split(" ").slice(1, 3).join(":")).join(" "));
  return {
    meta: counts.meta ?? 0,
    tx: counts.tx ?? 0,
    regionRpcsWithinBudget: regionRpcs >= 1 && regionRpcs <= 2,
    // 自動採番の行は実行後でないと置き場所が分からないので、触れた Region が 1 つであることだけを見る。
    onlyOwnerTouched: owner === null ? regions.length === 1 : regions.length === 1 && regions[0] === owner,
  };
}

async function measure(n: 4 | 32) {
  const c: Cluster = new SimCluster<V2CoprocessorPlan>({
    regionSpans: tableSlotSpans(n),
    coprocessorRunner: runV2Coprocessor,
  });
  try {
    const engine = new SqlEngine(c.client);
    await c.run(engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"));
    await c.run(engine.run(`INSERT INTO t VALUES ${Array.from({ length: 64 }, (_, i) => `(${i + 1}, 'v${i + 1}')`).join(", ")}`));
    // キャッシュを温める (同じ形の文を一通り流す)。
    for (let i = 0; i < 3; i++) {
      await c.run(engine.run("SELECT v FROM t WHERE id = ?", [sqlInt(BigInt(10 + i))]));
      // 明示値は直後の自動採番 (明示値 + 1) とぶつからないよう 10 ずつ離す。
      await c.run(engine.run("INSERT INTO t VALUES (?, 'w')", [sqlInt(BigInt(300 + 10 * i))]));
      await c.run(engine.run("INSERT INTO t (v) VALUES ('warm')"));
    }
    return {
      pointSelect: await rpcSummary(c, engine, ownerOf(c, 17n), "SELECT v FROM t WHERE id = ?", [sqlInt(17n)]),
      insert1pc: await rpcSummary(c, engine, ownerOf(c, 1000n), "INSERT INTO t VALUES (?, 'x')", [sqlInt(1000n)]),
      insertAutoRowid: await rpcSummary(c, engine, null, "INSERT INTO t (v) VALUES ('auto')"),
      regions: c.meta.routes().length,
    };
  } finally {
    c.close();
  }
}

it("温まった後の 1 Region の点 SELECT と 1PC INSERT は、Region 数 (4 と 32) に依らず MetaDO 0・Region RPC 1〜2・他 Region 0", async () => {
  const budget = { meta: 0, tx: 0, regionRpcsWithinBudget: true, onlyOwnerTouched: true };
  const [small, large] = [await measure(4), await measure(32)];
  expect(small.regions).toBe(4);
  expect(large.regions).toBe(32);
  expect({ n4: { ...small, regions: undefined }, n32: { ...large, regions: undefined } }).toEqual({
    n4: { pointSelect: budget, insert1pc: budget, insertAutoRowid: budget, regions: undefined },
    n32: { pointSelect: budget, insert1pc: budget, insertAutoRowid: budget, regions: undefined },
  });
});
