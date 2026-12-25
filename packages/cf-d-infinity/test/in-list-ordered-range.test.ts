// 規則 2 オラクル (I6): IN のリストに同じ列の範囲や ORDER BY + LIMIT が重なっても、要る区間だけを索引順に読んで止まる。
//
// 本番 Shadow の照合は「担当の ID のリスト」と「前のページの続き」を同時に指定して複合主キーを読み進める。リストが範囲で
// 絞られず、整列済みとも見なされないため、200 行のページごとに表全体を読み直していた (1 ページ約 5 秒)。
// - 1 ページで読む行は、表やリストの大きさではなくページの大きさで決まる
// - 索引順に頼った早期打切りは、向き・NULL・照合順序・Region 分割・未確定の書込があっても SqliteOracle と一致する

import { describe, expect, it } from "vitest";
import { DEFAULT_BATCH_SIZE } from "../src/batch";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlText, type SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const LAYOUTS = {
  "1R": undefined,
  "d/g/u 分離": [Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)],
};

function setup(cuts: Uint8Array[] | undefined, statements: string[]) {
  const probe = new StorageProbe();
  const c = new SimCluster<V2CoprocessorPlan>({
    seed: 7,
    ...(cuts ? { regionSpans: spansFromCuts(cuts) } : { regions: 1 }),
    coprocessorRunner: runV2Coprocessor,
    storageProbe: probe,
  });
  const engine = new SqlEngine(c.client);
  const oracle = new SqliteOracle();
  const load = async () => {
    for (const sql of statements) {
      oracle.run(sql);
      await engine.run(sql);
    }
  };
  const close = () => {
    oracle.close();
    c.close();
  };
  return { probe, c, engine, oracle, load, close };
}

const rowsRead = (probe: StorageProbe) => probe.accesses.reduce((n, a) => n + a.rows.length, 0);

describe("IN のリストと範囲・順序の合成", () => {
  for (const [layout, cuts] of Object.entries(LAYOUTS))
    it(`${layout}: ID のリストで絞ったページ送りは、1 ページ分だけを読む`, async () => {
      const REQUESTS = 120;
      const PER = 40;
      const PAGE = 100;
      const id = (i: number) => `q${String(i).padStart(4, "0")}`;
      const rows = Array.from({ length: REQUESTS * PER }, (_, n) => `('${id(Math.floor(n / PER))}', 'c', 'k${String(n % PER).padStart(3, "0")}', 'x')`);
      const s = setup(cuts, [
        "CREATE TABLE refs (a TEXT NOT NULL, b TEXT NOT NULL, k TEXT NOT NULL, raw TEXT, PRIMARY KEY (a, b, k))",
        ...Array.from({ length: rows.length / 400 }, (_, i) => `INSERT INTO refs VALUES ${rows.slice(i * 400, i * 400 + 400).join(", ")}`),
      ]);
      try {
        await s.load();
        // 6 件に 1 件はリストから外し、飛び飛びの区間にする。
        const ids = Array.from({ length: REQUESTS }, (_, i) => i).filter((i) => i % 6 !== 5).map((i) => sqlText(id(i)));
        const inList = `a IN (${ids.map(() => "?").join(", ")})`;
        let cursor: SqlValue[] | null = null;
        let pages = 0;
        for (;;) {
          const after: string = cursor ? " AND (a >= ? AND (a > ? OR (a = ? AND b > ?) OR (a = ? AND b = ? AND k > ?)))" : "";
          const [a, b, k]: SqlValue[] = cursor ?? [];
          const params: SqlValue[] = [...ids, ...(cursor ? [a!, a!, a!, b!, a!, b!, k!] : [])];
          const sql: string = `SELECT a, b, k FROM refs WHERE ${inList}${after} ORDER BY a, b, k LIMIT ${PAGE}`;
          s.probe.reset();
          const got = await s.engine.run(sql, params);
          // 続きの位置がある ID の先頭と、打切りを決める次の ID の 1 行までは余分に読む。
          expect(rowsRead(s.probe), `page ${pages}`).toBeLessThanOrEqual(PAGE + 3 * PER);
          expect(got.rows).toEqual(s.oracle.run(sql, params).rows);
          if (got.rows.length === 0) break;
          cursor = got.rows.at(-1)!;
          pages++;
        }
        expect(pages).toBe((ids.length * PER) / PAGE);

        // 降順でも、末尾から読んで止まる。未確定の書込と重なって Coprocessor を通らないときは、Worker が自分で読む: 主キーの項目は
        // 鍵の先頭の列のハッシュの slot に分かれているので、区間を順につなげても鍵の順にならず、リストに当たる項目を全部読んでから
        // 上位を選ぶ (読む数は表の大きさではなく、リストに当たる行の数で決まる。表の主キーの順の読取と同じ: docs/overview.md)。
        // ページの切れ目で、Region のカーソルが先読みした数行が加わる。
        await s.engine.begin();
        s.oracle.run("BEGIN");
        for (const staged of [false, true]) {
          if (staged) {
            const put = `INSERT INTO refs VALUES ('${id(3)}', 'c', 'zz', 'x')`;
            await s.engine.run(put);
            s.oracle.run(put);
          }
          const sql = `SELECT a, b, k FROM refs WHERE ${inList} ORDER BY a DESC, b DESC, k DESC LIMIT 5`;
          s.probe.reset();
          const got = await s.engine.run(sql, ids);
          expect(rowsRead(s.probe), `staged=${staged}`).toBeLessThanOrEqual(staged ? ids.length * PER + 64 : DEFAULT_BATCH_SIZE + 2 * PER);
          expect(got.rows).toEqual(s.oracle.run(sql, ids).rows);
        }
      } finally {
        s.close();
      }
    });

  for (const [layout, cuts] of Object.entries(LAYOUTS))
    it(`${layout}: リスト・範囲・向き・未確定の書込をどう組み合わせても SqliteOracle と一致する`, async () => {
      const rng = new SeededRng(Number(process.env.IN_ORDER_SEED ?? 1));
      const rnd = () => rng.nextFloat();
      const pick = <T>(xs: readonly T[]): T => xs[Math.floor(rnd() * xs.length)]!;
      const text = () => pick(["NULL", "''", "'a'", "'A'", "'b'", "'B'", "'c'", "'ca'", "'d'", "'e'", "'é'"]);
      const num = () => pick(["NULL", "-3", "-1", "0", "1", "1.5", "2", "3", "7", "'x'"]);
      let id = 0;
      const row = () => `(${++id}, ${text()}, ${num()}, ${text()}, ${pick(["1", "2"])}, 'body${id}')`;
      const s = setup(cuts, [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, n NUMERIC, nc TEXT COLLATE NOCASE, g INTEGER, body TEXT)",
        "CREATE INDEX t_x ON t (x, n)",
        "CREATE INDEX t_n_desc ON t (n DESC, id)",
        "CREATE INDEX t_nc ON t (nc, id)",
        "CREATE INDEX t_g_x ON t (g, x, id)",
        "CREATE UNIQUE INDEX t_u ON t (g, n, id)",
        ...Array.from({ length: 4 }, () => `INSERT INTO t VALUES ${Array.from({ length: 40 }, row).join(", ")}`),
      ]);
      try {
        await s.load();
        let early = 0;
        for (let i = 0; i < 400; i++) {
          // 後半は取引の中で未確定の書込を重ね、Coprocessor を通らない経路を通す。
          if (i === 120) {
            await s.engine.begin();
            s.oracle.run("BEGIN");
            for (const sql of [`INSERT INTO t VALUES ${Array.from({ length: 30 }, row).join(", ")}`, "DELETE FROM t WHERE id % 17 = 0", "UPDATE t SET x = 'c' WHERE id % 13 = 0"]) {
              await s.engine.run(sql);
              s.oracle.run(sql);
            }
          }
          const [col, lit] = pick([["x", text], ["n", num], ["nc", text]] as const);
          const conds = [`${col} IN (${Array.from({ length: 1 + Math.floor(rnd() * 6) }, lit).join(", ")})`];
          for (const op of [">", ">=", "<", "<="]) if (rnd() < 0.3) conds.push(`${col} ${op} ${lit()}`);
          if (rnd() < 0.4) conds.push(`g = ${pick(["1", "2"])}`);
          if (rnd() < 0.2) conds.push(`${col} IN (${Array.from({ length: 4 }, lit).join(", ")})`);
          const dir = pick(["ASC", "DESC"]);
          const sql = `SELECT ${pick(["id", `id, ${col}`, "id, x, body"])} FROM t WHERE ${conds.join(" AND ")} ORDER BY ${col} ${dir}, id LIMIT ${1 + Math.floor(rnd() * 12)}${rnd() < 0.3 ? " OFFSET 3" : ""}`;
          const { physical } = await s.engine.explain(sql);
          if (/presorted/.test(physical) && /spans=([2-9]|\d\d)/.test(physical)) early++;
          expect((await s.engine.run(sql)).rows, sql).toEqual(s.oracle.run(sql).rows);
        }
        // 早期打切りの経路を実際に通っている。
        expect(early).toBeGreaterThan(60);
      } finally {
        s.close();
      }
    });
});
