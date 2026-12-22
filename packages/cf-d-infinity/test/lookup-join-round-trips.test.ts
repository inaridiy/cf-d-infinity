// 規則 2 オラクル (I6): 1 対多に広がる IndexLookupJoin の往復は、広がった行数に比例して直列に伸びてはならない。
//
// 本番 Shadow で「タグごとの論文数」(tags → paper_tags → papers の 2 段 LEFT JOIN) が全件 2 秒を超えた。
// 外側の行数だけを見ると小さいのに、内側の行を小さな束で 1 往復ずつ直列に読んでいたためである。
// 同じ文を HashJoin に誘導したものを基準に、次を確かめる。
// - 答えは SqliteOracle と一致する
// - 仮想時計で測った所要時間は、HashJoin の 1.5 倍 + 往復 10 回分に収まる (広がりの大きさに依らない)
// - LIMIT で早く止まる文は、読む行を増やさない

import { describe, expect, it } from "vitest";
import type { KeySpan } from "../src/contracts/phase1";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";

/** 遅れは 0〜2*RTT の一様乱数で、平均が RTT になる。 */
const RTT = 20;
const hex = (s: string) => Uint8Array.from(Buffer.from(s, "hex"));
// 本番と同じく、papers・残りの表・g/・u/ を別の Region に置く。split は papers をさらに slot16 で 2 つに分ける。
const LAYOUTS: Record<string, string[]> = {
  "1R": ["00", "ff"],
  "d/g/u 分離": ["00", "6400000002", "67", "75", "ff"],
  "papers 分割": ["00", "64000000018000", "6400000002", "67", "75", "ff"],
};
const DDL = [
  "CREATE TABLE papers (id TEXT NOT NULL PRIMARY KEY, owner_id TEXT NOT NULL, abstract TEXT, deleted_at TEXT)",
  "CREATE TABLE tags (id TEXT NOT NULL PRIMARY KEY, owner_id TEXT NOT NULL, name TEXT NOT NULL, UNIQUE (owner_id, name))",
  "CREATE TABLE paper_tags (paper_id TEXT NOT NULL, tag_id TEXT NOT NULL, PRIMARY KEY (paper_id, tag_id))",
  "CREATE INDEX paper_tags_tag_idx ON paper_tags (tag_id)",
];
const scatter = (prefix: string, i: number) => `${prefix}-${(Math.imul(i, 2654435761) >>> 0).toString(16).padStart(8, "0")}`;

function seed(papers: number, tags: number, perPaper: number): string[] {
  const inserts = (table: string, rows: string[]) =>
    Array.from({ length: Math.ceil(rows.length / 200) }, (_, i) => `INSERT INTO ${table} VALUES ${rows.slice(i * 200, i * 200 + 200).join(", ")}`);
  const body = "x".repeat(1_500);
  const links = new Set<string>();
  for (let i = 0; i < papers; i++)
    for (let k = 0; k < perPaper; k++) links.add(`('${scatter("p", i)}', '${scatter("t", (i * 7 + k * 13) % tags)}')`);
  return [
    ...DDL,
    ...inserts("papers", Array.from({ length: papers }, (_, i) => `('${scatter("p", i)}', 'o1', '${body}', ${i % 11 ? "NULL" : "'d'"})`)),
    // 論文のないタグ (LEFT JOIN の未一致) も混ぜる。
    ...inserts("tags", Array.from({ length: tags + 3 }, (_, i) => `('${scatter("t", i)}', 'o1', 'n${i}')`)),
    ...inserts("paper_tags", [...links]),
  ];
}

const countByTag = (pt: string, p: string) => `SELECT t.id, t.name, count(p.id) FROM tags t
  LEFT JOIN paper_tags pt ON ${pt} LEFT JOIN papers p ON ${p} AND p.deleted_at IS NULL
  WHERE t.owner_id = 'o1' GROUP BY t.id, t.name ORDER BY t.name`;
const LOOKUP = countByTag("pt.tag_id = t.id", "p.id = pt.paper_id");
const HASH = countByTag("pt.tag_id || '' = t.id", "p.id || '' = pt.paper_id");

async function withCluster(
  layout: string,
  statements: string[],
  body: (measure: (sql: string) => Promise<{ ms: number; rpcs: number; plan: string }>) => Promise<void>,
) {
  const cuts = LAYOUTS[layout]!.map(hex);
  const regionSpans: KeySpan[] = cuts.slice(1).map((endKey, i) => ({ startKey: cuts[i]!, endKey }));
  const options = { regionSpans, coprocessorRunner: runV2Coprocessor, maxDelayMs: 0 };
  const c = new SimCluster<V2CoprocessorPlan>(options);
  const oracle = new SqliteOracle();
  try {
    for (const sql of statements) oracle.run(sql);
    const writer = new SqlEngine(c.client);
    await c.run((async () => { for (const sql of statements) await writer.run(sql); })());
    options.maxDelayMs = 2 * RTT;
    await body(async (sql) => {
      const reader = new SqlEngine(c.newClient());
      const plan = (await c.run(reader.explain(sql))).physical;
      c.resetRpcStats();
      const from = c.rt.now();
      const res = await c.run(reader.run(sql));
      expect(compareStrictResults(oracle.run(sql), res)).toMatchObject({ ok: true });
      return { ms: c.rt.now() - from, rpcs: [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0), plan };
    });
  } finally {
    oracle.close();
    c.close();
  }
}

describe("IndexLookupJoin の往復は 1 対多の広がりに比例しない", () => {
  for (const layout of Object.keys(LAYOUTS))
    for (const [papers, tags, perPaper] of [[60, 20, 3], [400, 20, 4], [400, 300, 6]] as const)
      it(`${layout}: 論文 ${papers} × タグ ${tags} × ${perPaper}`, async () => {
        await withCluster(layout, seed(papers, tags, perPaper), async (measure) => {
          const lookup = await measure(LOOKUP);
          const hash = await measure(HASH);
          expect(lookup.plan.match(/IndexLookupJoin/g)).toHaveLength(2);
          expect(hash.plan.match(/HashJoin/g)).toHaveLength(2);
          if (process.env.STATS) console.log(layout, papers, tags, perPaper, "lookup", lookup.ms, lookup.rpcs, "hash", hash.ms, hash.rpcs);
          expect(lookup.ms, `lookup ${lookup.ms} ms / ${lookup.rpcs} RPC, hash ${hash.ms} ms / ${hash.rpcs} RPC`)
            .toBeLessThanOrEqual(hash.ms * 1.5 + 10 * RTT);
        });
      }, 60_000);

  it("LIMIT で早く止まる結合は、束を大きくしても少ない往復で終わる", async () => {
    await withCluster("d/g/u 分離", seed(400, 20, 4), async (measure) => {
      const { rpcs, plan } = await measure(
        "SELECT t.name, p.id FROM tags t JOIN paper_tags pt ON pt.tag_id = t.id JOIN papers p ON p.id = pt.paper_id WHERE t.id = '" +
          scatter("t", 3) + "' ORDER BY p.id LIMIT 5",
      );
      expect(plan).toContain("IndexLookupJoin");
      expect(rpcs).toBeLessThanOrEqual(12);
    });
  }, 60_000);
});
