// 規則 2 オラクル (I6): 列をまたぐ OR を、索引ごとの読取の和にする (optimizer-spans.ts の indexUnionOf)。
// 乱択の検査は test/cost-oracle.test.ts。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { SCHEMA, fixture } from "./cost/fixture";

describe("列をまたぐ OR は、項ごとの索引の読取の和になる", () => {
  let f: Awaited<ReturnType<typeof fixture>>;
  beforeAll(async () => {
    f = await fixture(SCHEMA);
  });
  afterAll(() => f.close());

  for (const sql of [
    "SELECT id FROM p WHERE email = 'e7@x' OR name = 'n9'",
    // 残りの条件 (g = 0) で索引を選べる文。どの項も点読みに決まるので、和にする。
    "SELECT id, name FROM p WHERE (id = 3 OR email = 'e3@x') AND g = 0",
    // 2 つの項に当たる行は 1 度だけ出る。
    "SELECT count(*) FROM p WHERE id = 3 OR email = 'e3@x'",
    "SELECT p.id, c.id FROM p JOIN c ON c.p = p.id WHERE p.email = 'e7@x' OR p.name = 'n9' ORDER BY p.id, c.id",
    "UPDATE p SET g = 9 WHERE email = 'e8@x' OR name = 'n150' RETURNING id",
    "DELETE FROM c WHERE id = 1700 OR (p = 17 AND at < 200) RETURNING id",
  ])
    it(sql, async () => {
      const { rows, plan } = await f.cost(sql);
      expect(rows, plan).toBeLessThanOrEqual(64);
    });

  it("項の 1 つが索引で引けなければ、和にしない", async () => {
    const { plan } = await f.cost("SELECT id FROM p WHERE email = 'e7@x' OR g + 1 = 2");
    expect(plan).not.toContain("Compound");
  });

  // 表の統計がないので、和が今より多く読みうる形は直さない。
  it("範囲だけの項があれば、和にしない (当たる行が多いかもしれない)", async () => {
    const { plan } = await f.cost("SELECT id FROM p WHERE email = 'e7@x' OR at > 5990");
    expect(plan).not.toContain("Compound");
  });

  it("今すでに索引で絞れている文は、点読みでない項があれば、和にしない", async () => {
    const { rows, plan } = await f.cost("SELECT id, name FROM p WHERE (id = 3 OR email = 'e3@x' OR name = 'n3') AND g = 0");
    expect(plan).not.toContain("Compound");
    // g = 0 の索引で読む (200 行と、その索引の項目)。
    expect(rows).toBeLessThanOrEqual(700);
  });

  it("5 項より多い OR は、和にしない", async () => {
    const { plan } = await f.cost("SELECT id FROM p WHERE email = 'e1@x' OR email = 'e2@x' OR name = 'n3' OR name = 'n4' OR id = 5");
    expect(plan).not.toMatch(/Compound[\s\S]*Compound[\s\S]*Compound[\s\S]*Compound/);
  });

  it("ページ送りのカーソルは和にせず、索引の順のまま LIMIT で止まる", async () => {
    const { rows, plan } = await f.cost("SELECT id, at FROM p WHERE g = 1 AND (at > 3000 OR (at = 3000 AND id > 300)) ORDER BY at, id LIMIT 5");
    expect(plan).not.toContain("Compound");
    expect(rows).toBeLessThanOrEqual(64);
  });

  it("どの項の範囲に入る行の書込とも競合し、どの項にも当たらない書込とは競合しない", async () => {
    const read = "SELECT id FROM p WHERE email = 'e7@x' OR name = 'n9'";
    expect(await f.conflicts(read, "INSERT INTO p VALUES (400001, 'u1@x', 'n9', 0, 1)")).toBe(true);
    expect(await f.conflicts(read, "UPDATE p SET email = 'moved@x' WHERE id = 7")).toBe(true);
    expect(await f.conflicts(read, "INSERT INTO p VALUES (400002, 'u2@x', 'other', 0, 2)")).toBe(false);
  });
});
