// `INSERT … SELECT` の元が、絞った索引から読み始めて、相手を主キーで引く結合のとき、SQLite と違う行に違う番号を振る (直していない)。
//
// ORDER BY のない INSERT … SELECT は、読んだ順に rowid を振る。元の計画が条件で絞った索引の順に行を出すなら、SQLite も同じ索引を
// 選べば同じ順になるので、並べ替えを足さない (src/exec/dml.ts、src/sql/key-order.ts の followsNarrowedIndex)。ところが、相手を主キーの
// 点で引く結合 (IndexLookupJoin の point) は、左の行の順ではなく、引いた鍵の束の順に行を出す。番号は保存されるので、後から直せない。
// 直すなら: followsNarrowedIndex が、左の順を保たない結合を「索引の順」に数えない (並べ替えを足す) か、結合が左の順を保つ。
//
//   OPEN=1 npx vitest run test/open/insert-select-lookup-join-order.test.ts

import { describe, expect, it } from "vitest";
import type { SqlValue } from "../../src/value";
import { CostBed } from "../cost/harness";
import { spansFromCuts } from "../sim/region-cuts";

const rows = (n: number, row: (i: number) => string) => Array.from({ length: n }, (_, i) => row(i)).join(", ");
const text = (r: { rows: SqlValue[][] }) => r.rows.map((x) => x.map((v) => (v === null ? "NULL" : String(v.value))).join("|"));

describe("INSERT … SELECT: 絞った索引から読み始めて主キーで引く結合", () => {
  it("SQLite と同じ行に同じ番号を振る", async () => {
    const bed = await CostBed.of(
      [
        "CREATE TABLE tenant (id INTEGER PRIMARY KEY, slug TEXT UNIQUE)",
        "CREATE TABLE usr (id INTEGER PRIMARY KEY, email TEXT)",
        "CREATE TABLE member (id INTEGER PRIMARY KEY, tenant_id INT, user_id INT)",
        "CREATE INDEX member_tenant ON member (tenant_id)",
        "CREATE TABLE log (id INTEGER PRIMARY KEY, v TEXT)",
        `INSERT INTO tenant VALUES ${rows(10, (i) => `(${i}, 's${i}')`)}`,
        `INSERT INTO usr VALUES ${rows(100, (i) => `(${i}, 'u${i}')`)}`,
        `INSERT INTO member VALUES ${rows(200, (i) => `(${i}, ${i % 10}, ${(i * 7) % 100})`)}`,
      ],
      spansFromCuts([]),
    );
    try {
      const insert = "INSERT INTO log (v) SELECT u.email || '/' || m.id FROM tenant t JOIN member m ON m.tenant_id = t.id JOIN usr u ON u.id = m.user_id WHERE t.slug = 's3'";
      await bed.cluster.run(bed.engine.run(insert));
      bed.oracle.run(insert);
      const read = "SELECT id, v FROM log ORDER BY id";
      // SQLite: 組織を slug で引き、会員を tenant_id の索引の順 (会員の主キーの順) に読む。
      expect(text(await bed.cluster.run(bed.engine.run(read)))).toEqual(text(bed.oracle.run(read)));
    } finally {
      bed.close();
    }
  }, 120_000);
});
