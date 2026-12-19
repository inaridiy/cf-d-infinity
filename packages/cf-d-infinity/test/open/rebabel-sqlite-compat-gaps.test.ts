// 未修正の SQLite 互換ギャップの再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// [DINF-R4] 不変条件 I6 (SQLite 互換・アクセスパス選択・`OMITTED_DINF_CONSTRAINTS` 群)。
// 持ち主: `Binder` (`src/sql/binder-*.ts`) + `Expr` (`src/sql/functions.ts`) +
// `Optimizer` (`src/sql/optimizer-spans.ts`)。
//
// `remake-rebabel` の移植 (`sqlite-*.ts` 約 1.2 万行) でアプリ側の手動 64 件分割・重複非部分索引 29 本・
// JS 側 JSON/日時加工・制約削除 (`OMITTED_DINF_CONSTRAINTS`) で回避していた項目を固定する。
// 既存の `test/open/returning-table-alias.test.ts` と併せて追跡する。

import { describe, expect, it } from "vitest";
import { decodeDataKeyHeader, encodeDataTableSpan, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../../src/codec/key";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { sqlText } from "../../src/value";
import { spansFromCuts } from "../sim/region-cuts";
import { SimCluster } from "../sim/sim-cluster";
import { StorageProbe } from "../sim/storage-probe";
import { onAll } from "./helpers";

describe("[DINF-R4] Rebabel 移植で回避した SQLite 互換・最適化ギャップ", () => {
  it("IN (...) が 65 件以上でも全表走査に落ちず索引/点参照スパンを使う", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({
      seed: 1,
      regions: 1,
      regionSpans: spansFromCuts([Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)]),
      coprocessorRunner: runV2Coprocessor,
      storageProbe: probe,
    });
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE items (id TEXT NOT NULL PRIMARY KEY, k TEXT NOT NULL, v INTEGER)");
      await e.run("CREATE INDEX items_k_idx ON items (k)");
      await e.begin();
      for (let i = 0; i < 1000; i++) {
        await e.run("INSERT INTO items VALUES (?, ?, ?)", [
          sqlText(`id_${i}`),
          sqlText(`k_${i}`),
          { tag: "int", value: BigInt(i) },
        ]);
      }
      await e.commit();
      const ids = Array.from({ length: 80 }, (_, i) => `'k_${i}'`).join(",");
      const sql = `SELECT id FROM items WHERE k IN (${ids})`;
      probe.reset();
      const res = await e.run(sql);
      expect(res.rows.length).toBe(80);
      const tid = c.meta.getCatalog().tablesByFoldedName.get("items")!.tableId;
      const rowsRead = probe
        .touching(encodeDataTableSpan(tid))
        .reduce((n, a) => n + a.rows.filter((k) => decodeDataKeyHeader(k)?.tableId === tid).length, 0);
      // 1,000 行全件ではなく 80 件のヒット行だけを読むべき (現行 `optimizer-spans.ts:356,512,586` は 64 件超で全表走査)。
      expect(rowsRead).toBeLessThanOrEqual(100);
    } finally {
      c.close();
    }
  });

  it("SELECT の WHERE が部分索引述語を含意するとき部分索引を選択する", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({
      seed: 1,
      regions: 1,
      regionSpans: spansFromCuts([Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)]),
      coprocessorRunner: runV2Coprocessor,
      storageProbe: probe,
    });
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE jobs (id INTEGER PRIMARY KEY, status TEXT NOT NULL, payload TEXT)");
      await e.run("CREATE INDEX jobs_failed_idx ON jobs (id) WHERE status = 'failed'");
      await e.begin();
      for (let i = 0; i < 500; i++) {
        await e.run("INSERT INTO jobs VALUES (?, ?, 'x')", [
          { tag: "int", value: BigInt(i) },
          sqlText(i < 5 ? "failed" : "completed"),
        ]);
      }
      await e.commit();
      probe.reset();
      const res = await e.run("SELECT id FROM jobs WHERE status = 'failed'");
      expect(res.rows.length).toBe(5);
      const tid = c.meta.getCatalog().tablesByFoldedName.get("jobs")!.tableId;
      const rowsRead = probe
        .touching(encodeDataTableSpan(tid))
        .reduce((n, a) => n + a.rows.filter((k) => decodeDataKeyHeader(k)?.tableId === tid).length, 0);
      // 現行 `optimizer-spans.ts:565` は `whereExpr !== undefined` を無条件に無視し全表走査する。
      expect(rowsRead).toBeLessThanOrEqual(10);
    } finally {
      c.close();
    }
  });

  it("CHECK 制約を強制する", async () => {
    const r = await onAll(
      ["CREATE TABLE t (id INTEGER PRIMARY KEY, status TEXT CHECK (status IN ('a', 'b')))"],
      "INSERT INTO t VALUES (1, 'c')",
    );
    expect(typeof r.sqlite).toBe("string");
    expect(String(r.sqlite)).toMatch(/CHECK constraint failed/i);
    expect(r.oneRegion).toEqual(r.sqlite);
    expect(r.fourRegions).toEqual(r.sqlite);
  });

  it("DEFAULT CURRENT_TIMESTAMP を受理し UTC 時刻文字列を埋める", async () => {
    const r = await onAll(
      ["CREATE TABLE t (id INTEGER PRIMARY KEY, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)", "INSERT INTO t (id) VALUES (1)"],
      "SELECT typeof(created_at), length(created_at) FROM t WHERE id = 1",
    );
    expect(r.oneRegion).toEqual(r.sqlite);
    expect(r.fourRegions).toEqual(r.sqlite);
  });

  it("標準 JSON 生成・更新関数 (json_object / json_set / json_patch) を SQLite と同じに評価する", async () => {
    const r = await onAll(
      [],
      `SELECT json_object('a', 1), json_set('{"a":1}', '$.b', 2), json_patch('{"a":1}', '{"b":2,"a":3}')`,
    );
    expect(r.oneRegion).toEqual(r.sqlite);
    expect(r.fourRegions).toEqual(r.sqlite);
  });

  it("標準日時関数 (strftime / unixepoch / datetime) を SQLite と同じに評価する", async () => {
    const r = await onAll(
      [],
      `SELECT strftime('%Y-%m', '2026-10-15T12:34:56Z'), unixepoch('2026-10-15T12:34:56Z'), datetime('2026-10-15T12:34:56Z', '+1 hour')`,
    );
    expect(r.oneRegion).toEqual(r.sqlite);
    expect(r.fourRegions).toEqual(r.sqlite);
  });

  it("UPDATE ... FROM を SQLite と同じに実行する", async () => {
    const r = await onAll(
      [
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, v TEXT)",
        "CREATE TABLE src (id INTEGER PRIMARY KEY, v TEXT)",
        "INSERT INTO dst VALUES (1, 'old'), (2, 'keep')",
        "INSERT INTO src VALUES (1, 'new')",
        "UPDATE dst SET v = src.v FROM src WHERE dst.id = src.id",
      ],
      "SELECT id, v FROM dst ORDER BY id",
    );
    expect(r.oneRegion).toEqual(r.sqlite);
    expect(r.fourRegions).toEqual(r.sqlite);
  });

  it("式一意索引 (CREATE UNIQUE INDEX ... ON t(a, coalesce(b, ''))) を強制する", async () => {
    const r = await onAll(
      [
        "CREATE TABLE va (id INTEGER PRIMARY KEY, alias_key TEXT NOT NULL, scope_owner_id TEXT)",
        "CREATE UNIQUE INDEX va_u ON va (alias_key, coalesce(scope_owner_id, ''))",
        "INSERT INTO va VALUES (1, 'neurips', NULL)",
      ],
      "INSERT INTO va VALUES (2, 'neurips', NULL)",
    );
    expect(typeof r.sqlite).toBe("string");
    expect(r.oneRegion).toEqual(r.sqlite);
    expect(r.fourRegions).toEqual(r.sqlite);
  });
});
