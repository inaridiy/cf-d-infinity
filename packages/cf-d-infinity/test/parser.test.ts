// 継承した MIT ライセンス SQLite パーサー (`src/sql/parser.ts` / `src/sql/lexer.ts`) のスモーク試験。

import { describe, expect, it } from "vitest";
import { SqlError } from "../src/errors";
import { tokenize } from "../src/sql/lexer";
import { parseSql } from "../src/sql/parser";

describe("SQLite parser & lexer smoke tests", () => {
  it("parses standard SQLite DDL, DML, CTEs, joins, window functions, and Drizzle queries", () => {
    const queries = [
      // Drizzle スタイルのスキーマ定義
      `CREATE TABLE "users" (
         "id" integer PRIMARY KEY NOT NULL,
         "email" text NOT NULL UNIQUE COLLATE NOCASE,
         "balance" numeric DEFAULT 0 NOT NULL,
         "bio" text,
         "created_at" integer NOT NULL
       );`,
      `CREATE UNIQUE INDEX "users_email_idx" ON "users" ("email" ASC);`,
      `CREATE INDEX "users_balance_idx" ON "users" ("balance" DESC, "id" ASC) WHERE "balance" > 0;`,
      // UPSERT + RETURNING
      `INSERT INTO "users" ("id", "email", "balance", "created_at")
       VALUES (?1, :email, $bal, @ts)
       ON CONFLICT("email") DO UPDATE SET "balance" = "balance" + excluded."balance"
       RETURNING "id", "balance";`,
      // CTE + JOIN + Window + CAST + CASE + ORDER BY + LIMIT
      `WITH active AS (
         SELECT u.id, u.balance, ROW_NUMBER() OVER (PARTITION BY u.created_at ORDER BY u.balance DESC) AS rn
         FROM users AS u
         LEFT JOIN orders o ON o.user_id = u.id
         WHERE u.bio IS NOT NULL AND u.email LIKE '%@example.com' ESCAPE '\\'
       )
       SELECT id, CAST(balance AS REAL) AS bal, CASE WHEN rn = 1 THEN 'top' ELSE 'other' END AS tier
       FROM active
       ORDER BY bal DESC NULLS LAST, id ASC
       LIMIT 50 OFFSET 10;`,
      // 複合クエリ・UPDATE・DELETE・トランザクション制御
      `SELECT 1 UNION ALL SELECT 2 INTERSECT SELECT 2 EXCEPT SELECT 3;`,
      `UPDATE users SET balance = balance - ? WHERE id = ? AND balance >= ?;`,
      `DELETE FROM users WHERE id IN (SELECT id FROM inactive_users);`,
      `BEGIN IMMEDIATE TRANSACTION; SAVEPOINT sp1; RELEASE SAVEPOINT sp1; COMMIT;`,
      `ALTER TABLE users RENAME COLUMN bio TO profile_bio;`,
      `DROP INDEX IF EXISTS users_balance_idx;`,
    ];

    for (const sql of queries) {
      const stmts = parseSql(sql);
      expect(stmts.length).toBeGreaterThan(0);
    }
  });

  it("tokenizes comments, hex blobs, quoted identifiers, and rejects syntax errors with SqlError", () => {
    const toks = tokenize(`SELECT /* c */ X'00ff', 'it''s', "col""1", 1_000 -- tail`);
    expect(toks.some((t) => t.kind === "blob" && t.text === "X'00ff'")).toBe(true);
    expect(toks.some((t) => t.kind === "string")).toBe(true);
    expect(toks.some((t) => t.kind === "quoted")).toBe(true);
    expect(toks.some((t) => t.kind === "number" && t.text === "1_000")).toBe(true);

    expect(() => parseSql("SELECT FROM WHERE")).toThrow(SqlError);
    expect(() => parseSql("INSERT INTO")).toThrow(SqlError);
  });
});
