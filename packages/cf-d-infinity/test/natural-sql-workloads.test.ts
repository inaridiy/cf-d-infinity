// Phase Next-1b 統合テスト: Rebabel 風の自然な SQL ワークロードを
// 10 クエリ JS 分割・手動 64 件チャンク・JS `.filter()`・重複非部分索引なしで直接 D∞ 上で実行し、
// 1 Region / 6 Region 配置・`NO-OPT`・`SqliteOracle` の完全一致と読取行数・メモリ上限を検証する。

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
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";

function makeCluster(multi: boolean, probe?: StorageProbe) {
  const regionSpans = multi
    ? spansFromCuts([
        Uint8Array.of(0x64, 0, 0, 0, 3),
        Uint8Array.of(KEY_PREFIX_FTS),
        Uint8Array.of(KEY_PREFIX_FTS, 0, 0, 0, 7, 0x01, 0x70),
        Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX),
        Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX),
      ])
    : undefined;
  return new SimCluster<V2CoprocessorPlan>({
    seed: 101,
    regions: 1,
    ...(regionSpans ? { regionSpans } : {}),
    maxDelayMs: multi ? 10 : 0,
    coprocessorRunner: runV2Coprocessor,
    ...(probe ? { storageProbe: probe } : {}),
  });
}

/** 表の行のキーか (同じ d/ に並ぶ索引の項目は数えない: 宣言した主キーの項目と、ローカル索引)。 */
const isRowOf = (key: Uint8Array, tableId: number) => {
  const h = decodeDataKeyHeader(key);
  return h?.tableId === tableId && h.kind === 0;
};

function countTableRowsRead(probe: StorageProbe, tableId: number): number {
  return probe
    .touching(encodeDataTableSpan(tableId))
    .reduce((n, a) => n + a.rows.filter((k) => isRowOf(k, tableId)).length, 0);
}

describe("自然な SQL ワークロード統合検証 (DINF-R1 + Q10-OPT + DINF-R4 Tier 1)", () => {
  it("Library 一覧 (JOIN + COUNT(*) OVER () + 部分索引)・IN (120) 一括水和・逆順 JOIN + 部分索引を 1R/6R で自然 SQL のまま実行できる", async () => {
    const probe = new StorageProbe();
    const c1 = makeCluster(false);
    const c6 = makeCluster(true, probe);
    const oracle = new SqliteOracle();
    try {
      const ddl = [
        `CREATE TABLE papers (
          id TEXT NOT NULL PRIMARY KEY,
          owner_id TEXT NOT NULL,
          title TEXT NOT NULL,
          deleted_at TEXT,
          created_at TEXT NOT NULL
        )`,
        `CREATE INDEX papers_live_owner_idx ON papers (owner_id, created_at DESC) WHERE deleted_at IS NULL`,
        `CREATE TABLE tags (
          id TEXT NOT NULL PRIMARY KEY,
          owner_id TEXT NOT NULL,
          name TEXT NOT NULL
        )`,
        `CREATE INDEX tags_owner_name_idx ON tags (owner_id, name)`,
        `CREATE TABLE paper_tags (
          paper_id TEXT NOT NULL,
          tag_id TEXT NOT NULL,
          PRIMARY KEY (paper_id, tag_id)
        ) WITHOUT ROWID`,
        `CREATE INDEX paper_tags_tag_idx ON paper_tags (tag_id, paper_id)`,
        `CREATE TABLE sourcing_jobs (
          id TEXT NOT NULL PRIMARY KEY,
          paper_id TEXT NOT NULL,
          status TEXT NOT NULL
        )`,
        `CREATE INDEX sourcing_jobs_active_idx ON sourcing_jobs (paper_id) WHERE status IN ('queued', 'running')`,
        `CREATE TABLE source_texts (
          paper_id TEXT NOT NULL PRIMARY KEY,
          markdown TEXT NOT NULL
        )`,
      ];
      const e1 = new SqlEngine(c1.client);
      const e6 = new SqlEngine(c6.client);
      for (const s of ddl) {
        await e1.run(s);
        await e6.run(s);
        oracle.run(s);
      }

      // 2 オーナー × 200 論文 = 400 論文 (うち owner_1 の生存論文は 60 件だけ、残りは論理削除または他オーナー)
      await e1.begin();
      await e6.begin();
      for (const [tid, oid, name] of [
        ["tag_ml", "owner_1", "ml"],
        ["tag_db", "owner_1", "db"],
        ["tag_other", "owner_2", "ml"],
      ] as const) {
        await e1.run("INSERT INTO tags VALUES (?, ?, ?)", [sqlText(tid), sqlText(oid), sqlText(name)]);
        await e6.run("INSERT INTO tags VALUES (?, ?, ?)", [sqlText(tid), sqlText(oid), sqlText(name)]);
        oracle.run("INSERT INTO tags VALUES (?, ?, ?)", [sqlText(tid), sqlText(oid), sqlText(name)]);
      }
      await e1.commit();
      await e6.commit();

      const bigMd = "Markdown content block for paper body. ".repeat(300); // ~11.7 KB
      for (let start = 0; start < 400; start += 50) {
        await e1.begin();
        await e6.begin();
        for (let i = start; i < start + 50; i++) {
          const pid = `p_${String(i).padStart(4, "0")}`;
          const owner = i < 200 ? "owner_1" : "owner_2";
          const deletedAt: SqlValue = owner === "owner_1" && i < 60 ? null : sqlText("2026-01-01T00:00:00Z");
          const createdAt = `2026-${String(1 + (i % 12)).padStart(2, "0")}-${String(1 + (i % 28)).padStart(2, "0")}T12:00:00Z`;
          const pVals: SqlValue[] = [sqlText(pid), sqlText(owner), sqlText(`Paper #${i}`), deletedAt, sqlText(createdAt)];
          await e1.run("INSERT INTO papers VALUES (?, ?, ?, ?, ?)", pVals);
          await e6.run("INSERT INTO papers VALUES (?, ?, ?, ?, ?)", pVals);
          oracle.run("INSERT INTO papers VALUES (?, ?, ?, ?, ?)", pVals);

          if (owner === "owner_1" && i % 3 === 0) {
            const tagId = i % 6 === 0 ? "tag_ml" : "tag_db";
            await e1.run("INSERT INTO paper_tags VALUES (?, ?)", [sqlText(pid), sqlText(tagId)]);
            await e6.run("INSERT INTO paper_tags VALUES (?, ?)", [sqlText(pid), sqlText(tagId)]);
            oracle.run("INSERT INTO paper_tags VALUES (?, ?)", [sqlText(pid), sqlText(tagId)]);
          }

          // アクティブジョブは全 400 件中 6 件だけ
          const status = i < 6 ? "running" : i < 10 ? "queued" : "completed";
          await e1.run("INSERT INTO sourcing_jobs VALUES (?, ?, ?)", [sqlText(`j_${i}`), sqlText(pid), sqlText(status)]);
          await e6.run("INSERT INTO sourcing_jobs VALUES (?, ?, ?)", [sqlText(`j_${i}`), sqlText(pid), sqlText(status)]);
          oracle.run("INSERT INTO sourcing_jobs VALUES (?, ?, ?)", [sqlText(`j_${i}`), sqlText(pid), sqlText(status)]);

          if (i < 200) {
            // 200 × ~11.7 KB = ~2.34 MB の長文テーブル
            const md = `${pid}:${bigMd}`;
            await e1.run("INSERT INTO source_texts VALUES (?, ?)", [sqlText(pid), sqlText(md)]);
            await e6.run("INSERT INTO source_texts VALUES (?, ?)", [sqlText(pid), sqlText(md)]);
            oracle.run("INSERT INTO source_texts VALUES (?, ?)", [sqlText(pid), sqlText(md)]);
          }
        }
        await e1.commit();
        await e6.commit();
      }

      const cat = c6.meta.getCatalog();
      const papersTid = cat.tablesByFoldedName.get("papers")!.tableId;
      const jobsTid = cat.tablesByFoldedName.get("sourcing_jobs")!.tableId;
      const textsTid = cat.tablesByFoldedName.get("source_texts")!.tableId;
      const reader6 = new SqlEngine(c6.newClient(), { maxMemoryBytes: 512 * 1024 });
      const readerNoOpt = new SqlEngine(c6.newClient(), { disableOptimizations: true });

      // 1. Library 一覧: 部分索引 + COUNT(*) OVER () + LIMIT 20 (単一自然 SQL)
      const qLibrary = `
        SELECT p.id, p.title, p.created_at, COUNT(*) OVER () AS total_count
        FROM papers p
        WHERE p.owner_id = ? AND p.deleted_at IS NULL
        ORDER BY p.created_at DESC, p.id ASC
        LIMIT 20 OFFSET 0
      `;
      expect((await reader6.explain(qLibrary, [sqlText("owner_1")])).physical).toContain("papers_live_owner_idx");
      probe.reset();
      const rLib6 = (await c6.run(Promise.resolve().then(() => reader6.run(qLibrary, [sqlText("owner_1")])))).rows;
      expect(countTableRowsRead(probe, papersTid)).toBeLessThanOrEqual(70);
      const wantLib = oracle.run(qLibrary, [sqlText("owner_1")]).rows;
      expect(rLib6).toEqual(wantLib);
      expect((await e1.run(qLibrary, [sqlText("owner_1")])).rows).toEqual(wantLib);
      expect((await c6.run(Promise.resolve().then(() => readerNoOpt.run(qLibrary, [sqlText("owner_1")])))).rows).toEqual(wantLib);

      // 2. タグ絞込 Library 一覧: 3 表 JOIN + COUNT(*) OVER () + 部分索引 (単一自然 SQL)
      const qTagLib = `
        SELECT p.id, p.title, t.name, COUNT(*) OVER () AS total_count
        FROM papers p
        INNER JOIN paper_tags pt ON pt.paper_id = p.id
        INNER JOIN tags t ON t.id = pt.tag_id
        WHERE p.owner_id = ? AND p.deleted_at IS NULL AND t.owner_id = ? AND t.name = ?
        ORDER BY p.created_at DESC, p.id ASC
        LIMIT 10
      `;
      const tagParams = [sqlText("owner_1"), sqlText("owner_1"), sqlText("ml")];
      probe.reset();
      const rTag6 = (await c6.run(Promise.resolve().then(() => reader6.run(qTagLib, tagParams)))).rows;
      expect(countTableRowsRead(probe, papersTid)).toBeLessThanOrEqual(70);
      const wantTag = oracle.run(qTagLib, tagParams).rows;
      expect(rTag6).toEqual(wantTag);
      expect((await e1.run(qTagLib, tagParams)).rows).toEqual(wantTag);

      // 3. 大規模 IN (120) 一括水和 (手動 64 件チャンク分割なし、単一パラメータ化 SQL)
      const ids120 = Array.from({ length: 120 }, (_, i) => sqlText(`p_${String(i * 3).padStart(4, "0")}`));
      const ph120 = ids120.map(() => "?").join(",");
      const qBatchPapers = `SELECT id, title FROM papers WHERE id IN (${ph120}) ORDER BY id`;
      probe.reset();
      const rBatch6 = (await c6.run(Promise.resolve().then(() => reader6.run(qBatchPapers, ids120)))).rows;
      expect(countTableRowsRead(probe, papersTid)).toBeLessThanOrEqual(130);
      const wantBatch = oracle.run(qBatchPapers, ids120).rows;
      expect(rBatch6).toEqual(wantBatch);
      expect((await e1.run(qBatchPapers, ids120)).rows).toEqual(wantBatch);

      // 4. 逆順 FROM 大型長文表 (2.34 MB) INNER JOIN 選択的部分索引ジョブ表 (512 KiB メモリ上限下で成功!)
      const qRevActive = `
        SELECT j.id, j.paper_id, length(st.markdown)
        FROM source_texts st
        INNER JOIN sourcing_jobs j ON j.paper_id = st.paper_id
        WHERE j.status = 'running'
        ORDER BY j.id
      `;
      const expRev = await reader6.explain(qRevActive);
      expect(expRev.physical).toContain("sourcing_jobs_active_idx");
      expect(expRev.physical).toContain("IndexLookupJoin");
      probe.reset();
      const rRev6 = (await c6.run(Promise.resolve().then(() => reader6.run(qRevActive)))).rows;
      expect(countTableRowsRead(probe, jobsTid)).toBeLessThanOrEqual(15);
      expect(countTableRowsRead(probe, textsTid)).toBeLessThanOrEqual(15);
      const wantRev = oracle.run(qRevActive).rows;
      expect(rRev6).toEqual(wantRev);
      expect((await e1.run(qRevActive)).rows).toEqual(wantRev);
    } finally {
      oracle.close();
      c1.close();
      c6.close();
    }
  });

  it("3 表 Translation Memory FTS5 + BM25 検索を 512 KiB メモリ上限下・6 Region で単一 SQL 実行し node:sqlite と一致する", async () => {
    const probe = new StorageProbe();
    const c1 = makeCluster(false);
    const c6 = makeCluster(true, probe);
    const oracle = new SqliteOracle();
    try {
      const ddl = [
        `CREATE VIRTUAL TABLE tm_fts USING fts5(
          title_tokens,
          source_tokens,
          content_id UNINDEXED,
          request_id UNINDEXED,
          owner_id UNINDEXED,
          tokenize='unicode61'
        )`,
        `CREATE TABLE tm_requests (
          display_id TEXT NOT NULL PRIMARY KEY,
          owner_id TEXT NOT NULL,
          status TEXT NOT NULL,
          created_at TEXT NOT NULL
        )`,
        `CREATE TABLE tm_contents (
          request_id TEXT NOT NULL,
          display_id TEXT NOT NULL,
          status TEXT NOT NULL,
          source_md TEXT NOT NULL,
          translated_md TEXT NOT NULL,
          PRIMARY KEY (request_id, display_id)
        )`,
      ];
      const e1 = new SqlEngine(c1.client);
      const e6 = new SqlEngine(c6.client);
      for (const s of ddl) {
        await e1.run(s);
        await e6.run(s);
        oracle.run(s);
      }

      // 180 章 × (~6 KB source + ~6 KB translated = ~12 KB -> 2.16 MB > 512 KiB メモリ上限!)
      const filler = "common alpha beta gamma delta distributed storage ".repeat(120); // ~6 KB
      for (let start = 0; start < 180; start += 20) {
        await e1.begin();
        await e6.begin();
        for (let i = start; i < start + 20; i++) {
          const rid = `req_${String(Math.floor(i / 3)).padStart(3, "0")}`;
          const cid = `ch_${String(i).padStart(3, "0")}`;
          const owner = i === 0 ? "owner_2" : "owner_1";
          if (i % 3 === 0) {
            const createdAt = `2026-05-${String(1 + (i % 28)).padStart(2, "0")}T12:00:00Z`;
            await e1.run("INSERT INTO tm_requests VALUES (?, ?, 'completed', ?)", [sqlText(rid), sqlText(owner), sqlText(createdAt)]);
            await e6.run("INSERT INTO tm_requests VALUES (?, ?, 'completed', ?)", [sqlText(rid), sqlText(owner), sqlText(createdAt)]);
            oracle.run("INSERT INTO tm_requests VALUES (?, ?, 'completed', ?)", [sqlText(rid), sqlText(owner), sqlText(createdAt)]);
          }
          const extra =
            i === 0
              ? "quicksilver quicksilver quicksilver hyperlane "
              : i === 27
                ? "quicksilver quicksilver hyperlane "
                : i === 91
                  ? "quicksilver hyperlane "
                  : i === 155
                    ? "hyperlane "
                    : "";
          const title = i === 27 ? "quicksilver checkpoint" : `chapter ${i}`;
          const src = extra + filler;
          const tr = `【訳 ${cid}】 ` + filler;
          await e1.run("INSERT INTO tm_fts VALUES (?, ?, ?, ?, ?)", [sqlText(title), sqlText(src), sqlText(cid), sqlText(rid), sqlText(owner)]);
          await e6.run("INSERT INTO tm_fts VALUES (?, ?, ?, ?, ?)", [sqlText(title), sqlText(src), sqlText(cid), sqlText(rid), sqlText(owner)]);
          oracle.run("INSERT INTO tm_fts VALUES (?, ?, ?, ?, ?)", [sqlText(title), sqlText(src), sqlText(cid), sqlText(rid), sqlText(owner)]);

          await e1.run("INSERT INTO tm_contents VALUES (?, ?, 'completed', ?, ?)", [sqlText(rid), sqlText(cid), sqlText(src), sqlText(tr)]);
          await e6.run("INSERT INTO tm_contents VALUES (?, ?, 'completed', ?, ?)", [sqlText(rid), sqlText(cid), sqlText(src), sqlText(tr)]);
          oracle.run("INSERT INTO tm_contents VALUES (?, ?, 'completed', ?, ?)", [sqlText(rid), sqlText(cid), sqlText(src), sqlText(tr)]);
        }
        await e1.commit();
        await e6.commit();
      }

      const cat = c6.meta.getCatalog();
      const ftsTid = cat.tablesByFoldedName.get("tm_fts")!.tableId;
      const conTid = cat.tablesByFoldedName.get("tm_contents")!.tableId;
      const tightReader6 = new SqlEngine(c6.newClient(), { maxMemoryBytes: 512 * 1024 });

      const qTm = `
        SELECT
          c.request_id,
          c.display_id,
          substr(c.translated_md, 1, 16),
          bm25(tm_fts, 2.0, 1.0) AS score
        FROM tm_fts
        INNER JOIN tm_contents c
          ON c.request_id = tm_fts.request_id AND c.display_id = tm_fts.content_id
        INNER JOIN tm_requests r
          ON r.display_id = c.request_id
        WHERE tm_fts MATCH '"quicksilver" OR "hyperlane" OR "common" OR "alpha" OR "beta" OR "gamma" OR "delta" OR "storage"'
          AND r.owner_id = 'owner_1'
          AND r.status = 'completed'
          AND c.status = 'completed'
        ORDER BY score ASC, r.created_at DESC, c.display_id ASC
        LIMIT 3
      `;
      const exp = await tightReader6.explain(qTm);
      expect(exp.physical).toContain("TopN(limit=3, offset=0, presorted)");
      expect(exp.physical).toContain("scoreOrder=ASC");
      expect(exp.physical).toContain("ordered");

      probe.reset();
      const r6 = (await c6.run(Promise.resolve().then(() => tightReader6.run(qTm)))).rows;
      const ftsRowsRead = countTableRowsRead(probe, ftsTid);
      const conRowsRead = countTableRowsRead(probe, conTid);
      expect(ftsRowsRead).toBeLessThanOrEqual(24);
      expect(conRowsRead).toBeLessThanOrEqual(24);

      const r1 = (await e1.run(qTm)).rows;
      const want = oracle.run(qTm).rows;
      expect(r6.map((r) => r.slice(0, 3))).toEqual(want.map((r) => r.slice(0, 3)));
      expect(r1.map((r) => r.slice(0, 3))).toEqual(want.map((r) => r.slice(0, 3)));
      for (let i = 0; i < want.length; i++) {
        const s6 = (r6[i]![3] as { value: number }).value;
        const s1 = (r1[i]![3] as { value: number }).value;
        const sw = (want[i]![3] as { value: number }).value;
        expect(Math.abs(s6 - sw)).toBeLessThanOrEqual(1e-12);
        expect(Math.abs(s1 - sw)).toBeLessThanOrEqual(1e-12);
      }
      // 念のため 0 件ヒットでもエラーにならず空配列を返すことを確認
      const emptyRes = await c6.run(
        Promise.resolve().then(() => tightReader6.run(qTm.replace(/"quicksilver"[^']+/, '"nonexistenttermxyz"'))),
      );
      expect(emptyRes.rows).toEqual([]);
      expect(sqlInt(BigInt(r6.length))).toEqual(sqlInt(3n));
    } finally {
      oracle.close();
      c1.close();
      c6.close();
    }
  });
});
