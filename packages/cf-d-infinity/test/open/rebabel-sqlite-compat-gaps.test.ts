// 未修正の SQLite 互換ギャップの再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// [DINF-R4] 不変条件 I6 (SQLite 互換・`OMITTED_DINF_CONSTRAINTS` 群)。
// 持ち主: `Binder` (`src/sql/binder-*.ts`) + `Expr` (`src/sql/functions.ts`)。
//
// `remake-rebabel` の移植 (`sqlite-*.ts` 約 1.2 万行) でアプリ側の JS 側 JSON/日時加工・
// 制約削除 (`OMITTED_DINF_CONSTRAINTS`) 等で回避していた未実装項目を追跡する
// (`IN > 64` と部分索引 `SELECT` 選択は `test/in-list-and-partial-index-select.test.ts` へ昇格済み)。
// 既存の `test/open/returning-table-alias.test.ts` と併せて追跡する。

import { describe, expect, it } from "vitest";
import { onAll } from "./helpers";

describe("[DINF-R4] Rebabel 移植で回避した SQLite 互換ギャップ (未実装)", () => {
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
