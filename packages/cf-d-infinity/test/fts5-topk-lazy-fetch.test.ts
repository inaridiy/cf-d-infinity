// [Q10-OPT] 不変条件 I6 (FTS5 Top-K 遅延 d/ 取得・並列語スキャン・node:sqlite スコア/タイブレーク完全一致)。
//
// `OR` 多語クエリで多数行が一致する `ORDER BY bm25(...) ASC LIMIT K` において、
// TopN 確定前に全一致行の重い `d/` 行を `batchGet` せず、スコア計算後の上位小チャンクだけを
// 遅延取得しつつ、タイブレーク・残差フィルタ・JOIN・1 vs 6 Region 配置で `SqliteOracle` と一致することを検証する。

import { describe, expect, it } from "vitest";
import {
  decodeDataKeyHeader,
  encodeDataTableSpan,
  KEY_PREFIX_FTS,
  KEY_PREFIX_GLOBAL_INDEX,
  KEY_PREFIX_UNIQUE_INDEX,
} from "../src/codec/key";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlText } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";

function makeFtsCluster(multi: boolean, probe?: StorageProbe) {
  const regionSpans = multi
    ? spansFromCuts([
        Uint8Array.of(0x64, 0, 0, 0, 2),
        Uint8Array.of(KEY_PREFIX_FTS),
        Uint8Array.of(KEY_PREFIX_FTS, 0, 0, 0, 1, 0x02),
        Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX),
        Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX),
      ])
    : undefined;
  return new SimCluster<V2CoprocessorPlan>({
    seed: 17,
    regions: 1,
    ...(regionSpans ? { regionSpans } : {}),
    maxDelayMs: multi ? 20 : 0,
    coprocessorRunner: runV2Coprocessor,
    ...(probe ? { storageProbe: probe } : {}),
  });
}

describe("[Q10-OPT] FTS5 Top-K 遅延 d/ 取得と語スキャン並列化", () => {
  it("OR 多語一致 (240 件ヒット) + ORDER BY bm25 LIMIT 3 で全件の d/ を batchGet せず、node:sqlite と一致する", async () => {
    const probe = new StorageProbe();
    const c = makeFtsCluster(true, probe);
    const oracle = new SqliteOracle();
    try {
      const ddl = [
        `CREATE VIRTUAL TABLE tm_fts USING fts5(title_tokens, source_tokens, content_id UNINDEXED, owner_id UNINDEXED, tokenize='unicode61')`,
        `CREATE TABLE contents (content_id TEXT NOT NULL PRIMARY KEY, body TEXT NOT NULL)`,
      ];
      const loader = new SqlEngine(c.client);
      for (const s of ddl) {
        await loader.run(s);
        oracle.run(s);
      }
      // 240 行すべてに共通語 "common" と大きな source_tokens (~8 KB) を入れ、上位 3 行に希少語を埋める。
      const filler = "common alpha beta gamma delta epsilon ".repeat(220); // ~8.3 KB
      for (let start = 0; start < 240; start += 20) {
        await loader.begin();
        for (let i = start; i < Math.min(240, start + 20); i++) {
          const cid = `ch_${String(i).padStart(3, "0")}`;
          const owner = i === 1 ? "owner_2" : "owner_1"; // 最上位候補の 1 件を他オーナーにしてフィルタ耐性も検証
          const extra =
            i === 1
              ? "quicksilver quicksilver quicksilver hyperlane hyperlane "
              : i === 42
                ? "quicksilver quicksilver hyperlane "
                : i === 108
                  ? "quicksilver hyperlane "
                  : i === 199
                    ? "hyperlane "
                    : "";
          const title = i === 42 ? "quicksilver title" : `doc ${i}`;
          const src = extra + filler;
          await loader.run(`INSERT INTO tm_fts VALUES (?, ?, ?, ?)`, [
            sqlText(title),
            sqlText(src),
            sqlText(cid),
            sqlText(owner),
          ]);
          oracle.run(`INSERT INTO tm_fts VALUES (?, ?, ?, ?)`, [
            sqlText(title),
            sqlText(src),
            sqlText(cid),
            sqlText(owner),
          ]);
          await loader.run(`INSERT INTO contents VALUES (?, ?)`, [sqlText(cid), sqlText(`BODY:${cid}:${filler.slice(0, 4000)}`)]);
          oracle.run(`INSERT INTO contents VALUES (?, ?)`, [sqlText(cid), sqlText(`BODY:${cid}:${filler.slice(0, 4000)}`)]);
        }
        await loader.commit();
      }

      const reader = new SqlEngine(c.newClient());
      const ftsTableId = c.meta.getCatalog().tablesByFoldedName.get("tm_fts")!.tableId;
      const conTableId = c.meta.getCatalog().tablesByFoldedName.get("contents")!.tableId;
      const ftsDataSpan = encodeDataTableSpan(ftsTableId);
      const conDataSpan = encodeDataTableSpan(conTableId);

      // 1. 単独 FTS5 Top-3 (残差フィルタ owner_id = 'owner_1' 付き)
      const qStandalone = `
        SELECT content_id, bm25(tm_fts, 2.0, 1.0) AS score
        FROM tm_fts
        WHERE tm_fts MATCH '"quicksilver" OR "hyperlane" OR "common" OR "alpha" OR "beta" OR "gamma" OR "delta" OR "epsilon"'
          AND owner_id = 'owner_1'
        ORDER BY score ASC, content_id ASC
        LIMIT 3
      `;
      probe.reset();
      c.regionRpcCounts.clear();
      const gotStandalone = await c.run(Promise.resolve().then(() => reader.run(qStandalone)));
      const wantStandalone = oracle.run(qStandalone);
      expect(gotStandalone.rows.map((r) => r[0])).toEqual(wantStandalone.rows.map((r) => r[0]));
      for (let i = 0; i < wantStandalone.rows.length; i++) {
        const a = (gotStandalone.rows[i]![1] as { value: number }).value;
        const b = (wantStandalone.rows[i]![1] as { value: number }).value;
        expect(Math.abs(a - b)).toBeLessThanOrEqual(1e-12);
      }
      const ftsDataRowsRead = probe
        .touching(ftsDataSpan)
        .reduce((n, a) => n + a.rows.filter((k) => decodeDataKeyHeader(k)?.tableId === ftsTableId).length, 0);
      // 全 240 行ではなく上位小チャンクのみ (<= 32 行) を読むこと。
      expect(ftsDataRowsRead).toBeLessThanOrEqual(32);

      const expStandalone = await reader.explain(qStandalone);
      expect(expStandalone.physical).toContain("scoreOrder=ASC");
      expect(expStandalone.physical).toContain("presorted");

      // 2. FTS5 INNER JOIN contents (exact-point IndexLookupJoin 経由でも Top-3 早期打切りが効く)
      const qJoin = `
        SELECT tm_fts.content_id, substr(contents.body, 1, 20), bm25(tm_fts, 2.0, 1.0) AS score
        FROM tm_fts
        INNER JOIN contents ON contents.content_id = tm_fts.content_id
        WHERE tm_fts MATCH '"quicksilver" OR "hyperlane" OR "common" OR "alpha" OR "beta" OR "gamma"'
          AND tm_fts.owner_id = 'owner_1'
        ORDER BY score ASC, tm_fts.content_id ASC
        LIMIT 3
      `;
      const expJoin = await reader.explain(qJoin);
      expect(expJoin.physical).toContain("scoreOrder=ASC");
      expect(expJoin.physical).toContain("ordered");
      expect(expJoin.physical).toContain("presorted");
      probe.reset();
      const gotJoin = await c.run(Promise.resolve().then(() => reader.run(qJoin)));
      const wantJoin = oracle.run(qJoin);
      expect(gotJoin.rows.map((r) => r.slice(0, 2))).toEqual(wantJoin.rows.map((r) => r.slice(0, 2)));
      for (let i = 0; i < wantJoin.rows.length; i++) {
        const a = (gotJoin.rows[i]![2] as { value: number }).value;
        const b = (wantJoin.rows[i]![2] as { value: number }).value;
        expect(Math.abs(a - b)).toBeLessThanOrEqual(1e-12);
      }
      const conRowsRead = probe
        .touching(conDataSpan)
        .reduce((n, a) => n + a.rows.filter((k) => decodeDataKeyHeader(k)?.tableId === conTableId).length, 0);
      expect(conRowsRead).toBeLessThanOrEqual(32);

      // 3. 逆順 FROM contents INNER JOIN tm_fts でも左右入替 + presorted Top-K が効き、NO-OPT と一致する
      const qRevJoin = `
        SELECT tm_fts.content_id, substr(contents.body, 1, 20), bm25(tm_fts, 2.0, 1.0) AS score
        FROM contents
        INNER JOIN tm_fts ON contents.content_id = tm_fts.content_id
        WHERE tm_fts MATCH '"quicksilver" OR "hyperlane" OR "common" OR "alpha" OR "beta" OR "gamma"'
          AND tm_fts.owner_id = 'owner_1'
        ORDER BY score ASC, tm_fts.content_id ASC
        LIMIT 3
      `;
      const expRevJoin = await reader.explain(qRevJoin);
      expect(expRevJoin.physical).toContain("scoreOrder=ASC");
      expect(expRevJoin.physical).toContain("presorted");
      probe.reset();
      const gotRevJoin = await c.run(Promise.resolve().then(() => reader.run(qRevJoin)));
      const revConRowsRead = probe
        .touching(conDataSpan)
        .reduce((n, a) => n + a.rows.filter((k) => decodeDataKeyHeader(k)?.tableId === conTableId).length, 0);
      expect(revConRowsRead).toBeLessThanOrEqual(32);
      const readerNoOpt = new SqlEngine(c.newClient(), { disableOptimizations: true });
      const gotNoOpt = await c.run(Promise.resolve().then(() => readerNoOpt.run(qRevJoin)));
      expect(gotRevJoin.rows.map((r) => r.slice(0, 2))).toEqual(wantJoin.rows.map((r) => r.slice(0, 2)));
      expect(gotNoOpt.rows.map((r) => r.slice(0, 2))).toEqual(wantJoin.rows.map((r) => r.slice(0, 2)));

      // 4. LEFT JOIN (右側欠損あり) でも presorted + ordered が一致する
      await loader.run(`DELETE FROM contents WHERE content_id = 'ch_042'`);
      oracle.run(`DELETE FROM contents WHERE content_id = 'ch_042'`);
      const qLeftJoin = `
        SELECT tm_fts.content_id, contents.body IS NULL, bm25(tm_fts, 2.0, 1.0) AS score
        FROM tm_fts
        LEFT JOIN contents ON contents.content_id = tm_fts.content_id
        WHERE tm_fts MATCH '"quicksilver" OR "hyperlane" OR "common"'
          AND tm_fts.owner_id = 'owner_1'
        ORDER BY score ASC, tm_fts.content_id ASC
        LIMIT 3
      `;
      const gotLeft = await c.run(Promise.resolve().then(() => reader.run(qLeftJoin)));
      const wantLeft = oracle.run(qLeftJoin);
      expect(gotLeft.rows.map((r) => r.slice(0, 2))).toEqual(wantLeft.rows.map((r) => r.slice(0, 2)));
      for (let i = 0; i < wantLeft.rows.length; i++) {
        const a = (gotLeft.rows[i]![2] as { value: number }).value;
        const b = (wantLeft.rows[i]![2] as { value: number }).value;
        expect(Math.abs(a - b)).toBeLessThanOrEqual(1e-12);
      }
    } finally {
      oracle.close();
      c.close();
    }
  });

  it("同点スコアのタイブレーク (第 2 キー ORDER BY)・OFFSET・DESC・rank・全件フィルタ落ち境界が node:sqlite と一致する", async () => {
    const c1 = makeFtsCluster(false);
    const c6 = makeFtsCluster(true);
    const oracle = new SqliteOracle();
    try {
      const ddl = `CREATE VIRTUAL TABLE d USING fts5(body, tag UNINDEXED, grp UNINDEXED, tokenize='unicode61')`;
      const e1 = new SqlEngine(c1.client);
      const e6 = new SqlEngine(c6.client);
      await e1.run(ddl);
      await e6.run(ddl);
      oracle.run(ddl);

      // 30 行が完全同一テキスト (同点スコア!)、さらに別スコア行を混ぜてタイブレーク境界を検証
      await e1.begin();
      await e6.begin();
      for (let i = 0; i < 30; i++) {
        const tag = `t_${String(29 - i).padStart(2, "0")}`; // rowid 順と逆順の文字列で第 2 キー逆転をテスト
        const grp = i < 20 ? "a" : "b";
        const body = i === 25 ? "rare rare common" : "common token";
        await e1.run(`INSERT INTO d VALUES (?, ?, ?)`, [sqlText(body), sqlText(tag), sqlText(grp)]);
        await e6.run(`INSERT INTO d VALUES (?, ?, ?)`, [sqlText(body), sqlText(tag), sqlText(grp)]);
        oracle.run(`INSERT INTO d VALUES (?, ?, ?)`, [sqlText(body), sqlText(tag), sqlText(grp)]);
      }
      await e1.commit();
      await e6.commit();

      const queries = [
        // 同点スコア 29 件から第 2 キー tag ASC で上位 3 件 (rowid 末尾の t_00, t_01, t_02 が勝つ!)
        `SELECT tag, bm25(d) AS s FROM d WHERE d MATCH 'common OR rare' ORDER BY s ASC, tag ASC LIMIT 3`,
        // OFFSET 付き
        `SELECT tag, bm25(d) AS s FROM d WHERE d MATCH 'common OR rare' ORDER BY s ASC, tag ASC LIMIT 3 OFFSET 2`,
        // DESC 順
        `SELECT tag, bm25(d) AS s FROM d WHERE d MATCH 'common OR rare' ORDER BY s DESC, tag DESC LIMIT 4`,
        // rank カラム
        `SELECT tag, rank FROM d WHERE d MATCH 'common OR rare' ORDER BY rank ASC, tag ASC LIMIT 3`,
        // 残差フィルタで最上位 (i=25, grp='b') が弾かれるケース
        `SELECT tag, bm25(d) AS s FROM d WHERE d MATCH 'common OR rare' AND grp = 'a' ORDER BY s ASC, tag ASC LIMIT 3`,
        // LIMIT 0
        `SELECT tag, bm25(d) AS s FROM d WHERE d MATCH 'common OR rare' ORDER BY s ASC LIMIT 0`,
      ];
      for (const q of queries) {
        const want = oracle.run(q).rows;
        const r1 = (await e1.run(q)).rows;
        const r6 = (await c6.run(Promise.resolve().then(() => e6.run(q)))).rows;
        expect(r1.map((r) => r[0]), `1R mismatch: ${q}`).toEqual(want.map((r) => r[0]));
        expect(r6.map((r) => r[0]), `6R mismatch: ${q}`).toEqual(want.map((r) => r[0]));
      }
    } finally {
      oracle.close();
      c1.close();
      c6.close();
    }
  });
});
