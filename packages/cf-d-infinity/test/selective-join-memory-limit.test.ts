// 回帰オラクル (`test/open/` から昇格)。
//
// [DINF-R1] 不変条件 I6 (配置非依存・選択的 JOIN の実行予算)。
// 持ち主: Optimizer (`src/sql/optimizer-physical.ts`) + Executor (`src/exec/operators.ts`)。
//
// `IndexLookupJoin` (選択的な左表から右側 PK / 公開済み非部分索引へ小バッチで引き当て) と
// `HashJoin` の `lazyBuild` (左 0 行なら右表を走査しない) により、左表が少数行に絞られているとき
// 右表が 32 MiB を超えても `ResourceLimitError` を起こさず、対象行だけを読んで `SqliteOracle` と一致する。
// `STATS=1 npx vitest run test/selective-join-memory-limit.test.ts` で詳細数値を出力する。

import { describe, expect, it } from "vitest";
import { decodeDataKeyHeader, encodeDataTableSpan, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlText } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";

const stats = process.env.STATS === "1";

const SCHEMA = [
  `CREATE TABLE req (
    display_id TEXT NOT NULL PRIMARY KEY,
    owner_id TEXT NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL
  )`,
  `CREATE INDEX req_owner_created_idx ON req (owner_id, created_at)`,
  `CREATE TABLE con (
    request_display_id TEXT NOT NULL,
    display_id TEXT NOT NULL,
    title TEXT NOT NULL,
    source_markdown TEXT NOT NULL,
    translated_markdown TEXT NOT NULL,
    status TEXT NOT NULL,
    content_index INTEGER NOT NULL,
    PRIMARY KEY (request_display_id, display_id)
  )`,
  `CREATE INDEX con_req_idx ON con (request_display_id, content_index)`,
] as const;

const JOIN_QUERY = `
  SELECT
    req.display_id,
    con.display_id,
    substr(con.source_markdown, 1, 800),
    substr(con.translated_markdown, 1, 800)
  FROM req
  JOIN con ON con.request_display_id = req.display_id
  WHERE req.owner_id = ?
    AND req.status = 'completed'
    AND con.status = 'completed'
    AND length(trim(con.translated_markdown)) > 0
  ORDER BY req.created_at DESC, req.display_id ASC, con.content_index ASC, con.display_id ASC
  LIMIT 20
`;

/** 表の行のキーか (同じ d/ に並ぶ索引の項目は数えない: 宣言した主キーの項目と、ローカル索引)。 */
const isRowOf = (key: Uint8Array, tableId: number) => {
  const h = decodeDataKeyHeader(key);
  return h?.tableId === tableId && h.kind === 0;
};

function makeCluster(regions: "single" | "multi", probe: StorageProbe) {
  // tableId 1 = req, tableId 2 = con。本番 (`r4a`/`r4b`/`r7`/`r8`) に倣い con の d/ を 2 分割し g/・u/ も分離する。
  const regionSpans =
    regions === "multi"
      ? spansFromCuts([
          ...tableSlotCuts([2], 2),
          Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX),
          Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX),
        ])
      : undefined;
  return new SimCluster<V2CoprocessorPlan>({
    seed: 42,
    regions: 1,
    ...(regionSpans ? { regionSpans } : {}),
    coprocessorRunner: runV2Coprocessor,
    storageProbe: probe,
  });
}

async function seed(
  engine: SqlEngine,
  oracle: SqliteOracle | null,
  opts: { totalReqs: number; targetReqs: number; chaptersPerReq: number; markdownBytesEach: number },
) {
  for (const ddl of SCHEMA) {
    await engine.run(ddl);
    oracle?.run(ddl);
  }
  const srcBody = "A".repeat(opts.markdownBytesEach);
  const trBody = "B".repeat(opts.markdownBytesEach);
  const batchReqs = 50;
  for (let start = 0; start < opts.totalReqs; start += batchReqs) {
    await engine.begin();
    const end = Math.min(opts.totalReqs, start + batchReqs);
    for (let r = start; r < end; r++) {
      const reqId = `req_${String(r).padStart(4, "0")}`;
      const owner = r < opts.targetReqs ? "owner_target" : "owner_other";
      const created = `2026-10-${String(1 + (r % 28)).padStart(2, "0")}T${String(r % 24).padStart(2, "0")}:00:00.000Z`;
      await engine.run(
        "INSERT INTO req VALUES (?, ?, ?, 'completed', ?)",
        [sqlText(reqId), sqlText(owner), sqlText(`Paper ${r}`), sqlText(created)],
      );
      oracle?.run(
        `INSERT INTO req VALUES ('${reqId}', '${owner}', 'Paper ${r}', 'completed', '${created}')`,
      );
    }
    await engine.commit();
  }
  // 1 コミットあたり 2.2 MB WAL 上限を下回るように 1 リクエスト (= chaptersPerReq 行) ごとまたは分割して投入する。
  const perCommit = Math.max(1, Math.floor(800_000 / (opts.markdownBytesEach * 2 + 256)));
  for (let r = 0; r < opts.totalReqs; r++) {
    const reqId = `req_${String(r).padStart(4, "0")}`;
    for (let c = 0; c < opts.chaptersPerReq; c += perCommit) {
      await engine.begin();
      const end = Math.min(opts.chaptersPerReq, c + perCommit);
      for (let i = c; i < end; i++) {
        const conId = `ch_${String(i).padStart(2, "0")}`;
        const src = `${reqId}:${conId}:${srcBody}`;
        const tr = `${reqId}:${conId}:${trBody}`;
        await engine.run(
          "INSERT INTO con VALUES (?, ?, ?, ?, ?, 'completed', ?)",
          [sqlText(reqId), sqlText(conId), sqlText(`Ch ${i}`), sqlText(src), sqlText(tr), { tag: "int", value: BigInt(i) }],
        );
        oracle?.run(
          `INSERT INTO con VALUES ('${reqId}', '${conId}', 'Ch ${i}', '${src}', '${tr}', 'completed', ${i})`,
        );
      }
      await engine.commit();
    }
  }
}

describe("[DINF-R1] 選択的左表 × 大型長文右表 JOIN の 32 MiB 超過と全表走査", () => {
  it("既定 32 MiB 上限下でも、2,200 行 × 35 KB の右表に対し選択的 JOIN (対象 100 行・LIMIT 20) が成功する", async () => {
    const probe = new StorageProbe();
    const cluster = makeCluster("multi", probe);
    const oracle = new SqliteOracle();
    try {
      const loader = new SqlEngine(cluster.client);
      // 110 req × 20 章 = 2,200 行、各行 source 17.5 KB + translated 17.5 KB = 35 KB (計 ~77 MB)。
      // 対象オーナー owner_target は 5 req × 20 章 = 100 行 (~3.5 MB << 32 MiB)。
      await seed(loader, oracle, {
        totalReqs: 110,
        targetReqs: 5,
        chaptersPerReq: 20,
        markdownBytesEach: 17_500,
      });

      const reader = new SqlEngine(cluster.newClient());
      if (stats) {
        const plan = await reader.explain(JOIN_QUERY, [sqlText("owner_target")]);
        console.log(`[DINF-R1 77MB physical plan]\n${plan.physical}`);
      }

      probe.reset();
      cluster.regionRpcCounts.clear();
      const conTableId = cluster.meta.getCatalog().tablesByFoldedName.get("con")!.tableId;
      const conSpan = encodeDataTableSpan(conTableId);

      const expected = oracle.run(JOIN_QUERY.replace("?", "'owner_target'")).rows;
      let errMsg: string | null = null;
      let actualRows: unknown = null;
      try {
        actualRows = (await reader.run(JOIN_QUERY, [sqlText("owner_target")])).rows;
      } catch (e) {
        errMsg = (e as Error).message;
      }
      const conRowsRead = probe
        .touching(conSpan)
        .reduce((n, a) => n + a.rows.filter((k) => isRowOf(k, conTableId)).length, 0);
      if (stats) {
        console.log(
          `[DINF-R1 77MB result] err=${errMsg} conRowsRead=${conRowsRead} rpcs=${JSON.stringify([...cluster.regionRpcCounts.entries()])}`,
        );
      }

      expect(errMsg).toBeNull();
      expect(actualRows).toEqual(expected);
      expect(conRowsRead).toBeLessThanOrEqual(200);
    } finally {
      oracle.close();
      cluster.close();
    }
  }, 120_000);

  it("左表が 0 行の INNER JOIN でも、右表の全件構築で ResourceLimitError にならない", async () => {
    const probe = new StorageProbe();
    const cluster = makeCluster("multi", probe);
    try {
      const loader = new SqlEngine(cluster.client);
      await seed(loader, null, {
        totalReqs: 40,
        targetReqs: 2,
        chaptersPerReq: 5,
        markdownBytesEach: 4_000, // 200 行 × 8 KB ≒ 1.6 MB
      });
      const reader = new SqlEngine(cluster.newClient(), { maxMemoryBytes: 512 * 1024 });
      probe.reset();
      const conTableId = cluster.meta.getCatalog().tablesByFoldedName.get("con")!.tableId;
      const conSpan = encodeDataTableSpan(conTableId);
      let errMsg: string | null = null;
      let rowCount = -1;
      try {
        rowCount = (await reader.run(JOIN_QUERY, [sqlText("nobody")])).rows.length;
      } catch (e) {
        errMsg = (e as Error).message;
      }
      const conRowsRead = probe
        .touching(conSpan)
        .reduce((n, a) => n + a.rows.filter((k) => isRowOf(k, conTableId)).length, 0);
      if (stats) {
        console.log(`[DINF-R1 empty-left 1.6MB/512KB] err=${errMsg} rows=${rowCount} conRowsRead=${conRowsRead}`);
      }
      expect(errMsg).toBeNull();
      expect(rowCount).toBe(0);
      expect(conRowsRead).toBe(0);
    } finally {
      cluster.close();
    }
  });

  it("FTS5 MATCH (左表 1 件) × 大型右表 INNER JOIN でも右表を全件構築せず成功する", async () => {
    const probe = new StorageProbe();
    const cluster = makeCluster("multi", probe);
    try {
      const loader = new SqlEngine(cluster.client);
      await seed(loader, null, {
        totalReqs: 40,
        targetReqs: 2,
        chaptersPerReq: 5,
        markdownBytesEach: 4_000, // 200 行 × 8 KB ≒ 1.6 MB
      });
      await loader.run(
        `CREATE VIRTUAL TABLE tm_fts USING fts5(title_tokens, source_tokens, content_display_id UNINDEXED, request_display_id UNINDEXED, tokenize='unicode61')`,
      );
      await loader.run(
        `INSERT INTO tm_fts VALUES ('raretitle', 'xyzzyunique', 'ch_00', 'req_0000')`,
      );
      const ftsJoin = `
        SELECT
          con.request_display_id,
          con.display_id,
          con.source_markdown,
          con.translated_markdown,
          bm25(tm_fts, 2.0, 1.0) AS score
        FROM tm_fts
        INNER JOIN con
          ON con.request_display_id = tm_fts.request_display_id
         AND con.display_id = tm_fts.content_display_id
        WHERE tm_fts MATCH 'xyzzyunique'
        ORDER BY score ASC
        LIMIT 3
      `;
      const reader = new SqlEngine(cluster.newClient(), { maxMemoryBytes: 512 * 1024 });
      if (stats) {
        const plan = await reader.explain(ftsJoin);
        console.log(`[DINF-R1 FTS JOIN physical plan]\n${plan.physical}`);
      }
      let errMsg: string | null = null;
      let rows = 0;
      try {
        rows = (await reader.run(ftsJoin)).rows.length;
      } catch (e) {
        errMsg = (e as Error).message;
      }
      if (stats) {
        console.log(`[DINF-R1 FTS JOIN 1.6MB/512KB] err=${errMsg} rows=${rows}`);
      }
      expect(errMsg).toBeNull();
      expect(rows).toBe(1);
    } finally {
      cluster.close();
    }
  });

  it("逆順 FROM 大型表 INNER JOIN 選択的小表 でも左右入替 IndexLookupJoin で成功し列順も一致する", async () => {
    const probe = new StorageProbe();
    const cluster = makeCluster("multi", probe);
    const oracle = new SqliteOracle();
    try {
      const loader = new SqlEngine(cluster.client);
      await seed(loader, oracle, {
        totalReqs: 40,
        targetReqs: 2,
        chaptersPerReq: 5,
        markdownBytesEach: 4_000, // 200 行 × 8 KB ≒ 1.6 MB
      });
      const reversedQuery = `
        SELECT
          con.display_id,
          req.display_id,
          substr(con.source_markdown, 1, 100)
        FROM con
        INNER JOIN req ON con.request_display_id = req.display_id
        WHERE req.owner_id = ?
          AND req.status = 'completed'
          AND con.status = 'completed'
        ORDER BY req.created_at DESC, con.content_index ASC
        LIMIT 5
      `;
      const reader = new SqlEngine(cluster.newClient(), { maxMemoryBytes: 512 * 1024 });
      const plan = await reader.explain(reversedQuery, [sqlText("owner_target")]);
      expect(plan.physical).toMatch(/IndexLookupJoin\(INNER, via=con\.sqlite_autoindex_con_1\[unique\], prefix=1/);
      probe.reset();
      const conTableId = cluster.meta.getCatalog().tablesByFoldedName.get("con")!.tableId;
      const actual = (await reader.run(reversedQuery, [sqlText("owner_target")])).rows;
      const expected = oracle.run(reversedQuery.replace("?", "'owner_target'")).rows;
      expect(actual).toEqual(expected);
      const conRowsRead = probe
        .touching(encodeDataTableSpan(conTableId))
        .reduce((n, a) => n + a.rows.filter((k) => isRowOf(k, conTableId)).length, 0);
      expect(conRowsRead).toBeLessThanOrEqual(20);
    } finally {
      oracle.close();
      cluster.close();
    }
  });
});
