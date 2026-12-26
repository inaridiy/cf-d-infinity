// 不変条件: 1 つの名前は、1 つのものだけを指す。
//
// Durable Object は名前で引き、R2 のオブジェクトはキーで引く。別のデータベース (DINF_DO_NAME_PREFIX が違う) や別の Region が同じ名前に
// なると、片方がもう片方の WAL を読む、公開したばかりの Region を退役させる、といった形で行を失う。名前を作るのは 2 か所:
//   1. 接頭辞 (src/cloudflare/worker-rpc.ts): DO の名前と R2 のキーは、接頭辞と論理名の組ごとに違う。
//   2. Region の名前 (src/meta/meta-kernel.ts): 分割と復元が作る名前は、今ある Region とも、退役した Region とも重ならない。

import { describe, expect, it } from "vitest";
import { doNamePrefixOf, prefixedDoName, r2KeyPrefixOf } from "../src/cloudflare/worker-rpc";
import { KEYSPACE_END, KEYSPACE_START, REGION_ID_RE } from "../src/contracts/phase1";
import { SqlEngine } from "../src/exec/engine";
import { cluster, emptyCluster } from "./sim/backup-fixtures";

/** alphabet の文字を並べた、長さ max までの全ての文字列。 */
function* strings(alphabet: string, max: number): Generator<string> {
  let level = [""];
  for (let n = 0; n <= max; n++) {
    yield* level;
    level = level.flatMap((s) => [...alphabet].map((c) => s + c));
  }
}

describe("接頭辞", () => {
  const prefixes = [...strings("a-:", 4)].filter((p) => {
    try {
      doNamePrefixOf({ DINF_DO_NAME_PREFIX: p });
      return true;
    } catch {
      return false;
    }
  });
  const names = [...strings("a-", 4)].filter((n) => REGION_ID_RE.test(n));

  it("DO の名前は、接頭辞と論理名の組ごとに違う", () => {
    expect(prefixes.length).toBeGreaterThan(10);
    const owner = new Map<string, string>();
    for (const prefix of prefixes)
      for (const name of names) {
        const full = prefixedDoName({ DINF_DO_NAME_PREFIX: prefix }, name);
        const pair = JSON.stringify([prefix, name]);
        expect(owner.get(full) ?? pair, full).toBe(pair);
        owner.set(full, pair);
      }
  });

  it("R2 の置き場は接頭辞ごとに違い、ほかの置き場の中にもない", () => {
    const places = prefixes.map((prefix) => r2KeyPrefixOf({ DINF_DO_NAME_PREFIX: prefix }));
    expect(new Set(places).size).toBe(prefixes.length);
    // 接頭辞のないデータベースは wal/・sst/・sst-pages/ に、バックアップは backups/ に置く。
    for (const [i, a] of places.entries())
      if (a) {
        expect(a).toMatch(/^ns\//);
        for (const [j, b] of places.entries()) if (i !== j && b) expect(b.startsWith(a), `${b} は ${a} の中`).toBe(false);
      }
  });
});

describe("復元が作る Region の名前", () => {
  it.each([
    { regionIds: ["r0"] },
    { regionIds: ["restore-x-0"] },
    { regionIds: ["restore-x-1"] },
    { regionIds: ["restore-x-0", "restore-x-n-0"] },
    { regionIds: ["restore-x-1", "restore-x-n-1"] },
  ])("最初の Region が $regionIds でも、戻した行を読み書きできる", async ({ regionIds }) => {
    const source = cluster({ regions: 1 });
    const sql = new SqlEngine(source.client);
    await source.run(sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"));
    await source.run(sql.run("INSERT INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) SELECT i, 'row' || i FROM n"));
    await source.run(source.backup({ partBytes: 1024 }).backup("x"));

    const cuts = [KEYSPACE_START, ...(regionIds.length > 1 ? [new Uint8Array([0x80])] : []), KEYSPACE_END];
    const regionSpans = regionIds.map((_, i) => ({ startKey: cuts[i]!, endKey: cuts[i + 1]! }));
    const target = await emptyCluster(source, { regionIds, regionSpans });
    await target.run(target.restorer().restore("x", { regions: 2 }));
    expect(target.meta.routes()).toHaveLength(2);
    for (const { regionId } of target.meta.routes()) expect(regionIds).not.toContain(regionId);

    const restored = new SqlEngine(target.newWorker());
    await target.run(restored.run("INSERT INTO t VALUES (201, 'new')"));
    const { rows } = await target.run(restored.run("SELECT count(*), min(id), max(id) FROM t"));
    expect(rows).toEqual([[201n, 1n, 201n].map((value) => ({ tag: "int", value }))]);
    target.close();
    source.close();
  });
});
