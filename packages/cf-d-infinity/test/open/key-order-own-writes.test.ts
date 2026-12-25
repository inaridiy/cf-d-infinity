// 取引が同じ範囲に書いた後の、主キーの範囲と順の読取 (直していない。費用オラクルの key-order-own-writes)。
//
// 主キーの範囲と順は、Region の Coprocessor が slot ごとに頭出しして読む (test/pk-order.test.ts)。取引の確定していない書込が
// その範囲にあると、Region からは見えないので、Worker が表を読んで自分の書込を重ねる (答えは正しい。読む行が表の大きさに
// 比例する)。`ORDER BY id DESC LIMIT n` は範囲に端がないので、表に 1 行でも書いた取引は、いつもこうなる。
// 直すなら: 書いたキーを Region に除かせ、Worker が自分の書込の行を足して上位を選び直す。
//
// 主キーを宣言した rowid の表 (`id TEXT PRIMARY KEY`) も同じ: 主キーの項目は行と同じ slot に分かれているので、順は Region が
// slot を併合して作る。取引が項目を書いた後 (行を入れた、消した、鍵の列を書き換えた) は、Worker が範囲に当たる項目を全部読む
// (往復は Region の数だけ。読む項目が、範囲の大きさに比例する)。
//
//   OPEN=1 npx vitest run test/open/key-order-own-writes.test.ts

import { expect, it } from "vitest";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { SimCluster } from "../sim/sim-cluster";
import { StorageProbe } from "../sim/storage-probe";

it("取引が表に書いた後も、主キーの順の先頭は、読む行が表の大きさに依らない", async () => {
  const probe = new StorageProbe();
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
  try {
    const e = new SqlEngine(c.client);
    await e.run("CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT)");
    for (let at = 0; at < 3_000; at += 300) await e.run(`INSERT INTO p VALUES ${Array.from({ length: 300 }, (_, i) => `(${at + i + 1}, 'n')`).join(", ")}`);
    await e.begin();
    await e.run("INSERT INTO p VALUES (5000, 'mine')");
    for (const [sql, first] of [["SELECT id FROM p ORDER BY id DESC LIMIT 3", 5000n], ["SELECT max(id) FROM p", 5000n], ["SELECT id FROM p WHERE id BETWEEN 4990 AND 5010", 5000n]] as const) {
      probe.reset();
      const { rows } = await e.run(sql);
      expect(rows[0]![0], sql).toEqual({ tag: "int", value: first });
      expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0), sql).toBeLessThanOrEqual(400);
    }
    await e.rollback();
  } finally {
    c.close();
  }
});

it("主キーを宣言した rowid の表でも、取引が行を入れた後の、主キーの順の先頭は、読む行が表の大きさに依らない", async () => {
  const probe = new StorageProbe();
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
  try {
    const e = new SqlEngine(c.client);
    const id = (n: number) => `'k${String(n).padStart(5, "0")}'`;
    await e.run("CREATE TABLE p (id TEXT PRIMARY KEY, name TEXT)");
    for (let at = 0; at < 3_000; at += 300) await e.run(`INSERT INTO p VALUES ${Array.from({ length: 300 }, (_, i) => `(${id(at + i + 1)}, 'n')`).join(", ")}`);
    await e.begin();
    await e.run(`INSERT INTO p VALUES (${id(5000)}, 'mine')`);
    for (const sql of ["SELECT id FROM p ORDER BY id DESC LIMIT 3", "SELECT max(id) FROM p"]) {
      probe.reset();
      const { rows } = await e.run(sql);
      expect(rows[0]![0], sql).toEqual({ tag: "text", value: "k05000" });
      expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0), sql).toBeLessThanOrEqual(400);
    }
    await e.rollback();
  } finally {
    c.close();
  }
});
