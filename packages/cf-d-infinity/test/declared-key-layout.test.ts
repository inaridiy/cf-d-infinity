// 主キーを宣言した rowid の表の、保存の形の検査 (不変条件 I5: 行と索引の項目は食い違わない / 規則 4: 置き場所で答えが変わらない)。
//
// そういう表の行は隠し rowid の鍵で、宣言した主キーは索引の項目にある。項目は鍵の先頭の列のハッシュの slot に置き、行もその slot に
// 来るように rowid を `seq * 64 + slot` と採番する (src/codec/key.ts の placesRowsByRowid)。読む側は、項目と行が同じ slot にあることを
// 当てにしてはならない: rowid を明示した行、鍵の先頭の列を書き換えた行は別の slot になり、Region の境目が slot の途中にあれば
// 同じ slot でも別の Region になる。ここでは、そうなる書込を乱数で多く混ぜ、1 文ごとに node:sqlite と比べる:
// - 鍵の形: TEXT、NULL の鍵 (何行でも入る)、複合で DESC の列、NOCASE、RTRIM、型のない列 (1 と 1.0 は同じ鍵)、INTEGER ... DESC
// - 書込: 自動採番の INSERT、rowid を明示した INSERT、OR REPLACE、OR IGNORE、UPSERT、鍵の先頭の列の UPDATE、rowid の UPDATE、DELETE
// - 読取: 点、IN、範囲、先頭の列の接頭辞、鍵の順と逆順の LIMIT / OFFSET、max / min、鍵でない列の条件と鍵の順 (範囲つきも)、件数
// - 取引の中 (確定していない書込を重ねる) と ROLLBACK
// - 表の改名、作り直し (新しい表に写して入れ替える)、CREATE TABLE AS、索引の作成と削除
// Region は 1・4・8 (表の slot の境で分ける) と、最適化を止めた計画。最後に、分散問い合わせ (Tier 2) でも読む。
//
// 自動採番の rowid の値は SQLite と違う (docs/overview.md)。挿入の順に増えることだけが同じなので、rowid は並びにだけ使い、値は
// 選ばない。明示する rowid は 10^9 から 10^6 ずつ増やす: 自動採番が明示した値の間に入らない。
//
//   KEYLAYOUT_SEEDS=7 KEYLAYOUT_STATEMENTS=400 npx vitest run test/declared-key-layout.test.ts

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { buildRegionSst, flushRegionWalToR2 } from "../src/r2/wal-sst";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.KEYLAYOUT_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4];
const STATEMENTS = Number(process.env.KEYLAYOUT_STATEMENTS ?? 240);

interface Table {
  readonly name: string;
  /** 主キーの列と、その定義。 */
  readonly key: readonly (readonly [column: string, type: string])[];
  /** PRIMARY KEY の中身 (列ごとの向き)。 */
  readonly primary: string;
  /** 鍵の列ごとの、値の候補 (SQL の字面)。等しい鍵になる違う字面を含む。 */
  readonly values: readonly (readonly string[])[];
}
const TABLES: readonly Table[] = [
  { name: "a", key: [["k", "TEXT"]], primary: "k", values: [[...Array.from({ length: 24 }, (_, i) => `'k${String(i).padStart(2, "0")}'`), "NULL", "NULL", "NULL"]] },
  { name: "b", key: [["p", "TEXT"], ["q", "INT"]], primary: "p, q DESC", values: [["'x'", "'y'", "'z'", "NULL"], ["0", "1", "2", "3", "NULL"]] },
  { name: "c", key: [["k", "TEXT COLLATE NOCASE"]], primary: "k", values: [["'ab'", "'AB'", "'Ab'", "'cd'", "'CD'", "'ef'", "'gh'", "'GH'"]] },
  { name: "d", key: [["k", "TEXT COLLATE RTRIM"]], primary: "k", values: [["'ab'", "'ab '", "'ab  '", "'cd'", "'cd '", "'ef'", "' ef'"]] },
  { name: "e", key: [["k", ""]], primary: "k", values: [["1", "1.0", "2", "2.0", "3.5", "'1'", "'2'", "NULL", "-0.0", "0"]] },
  { name: "f", key: [["k", "INTEGER"]], primary: "k DESC", values: [["1", "2", "3", "4", "5", "6", "7", "8"]] },
];
const ddlOf = (t: Table, name = t.name) =>
  `CREATE TABLE ${name} (${t.key.map(([c, type]) => `${c} ${type}`).join(", ")}, v INT, w TEXT, PRIMARY KEY (${t.primary}))`;
const INDEXES = ["CREATE INDEX a_v ON a (v)", "CREATE UNIQUE INDEX b_w ON b (w)", "CREATE INDEX c_v ON c (v, k)"];

interface Step {
  /** D∞ に渡す文。 */
  readonly sql: string;
  /** SQLite に渡す文 (同じ順位の行の順を rowid まで書いたもの)。省けば同じ。 */
  readonly total?: string;
}

class Workload {
  private counter = 0;
  private explicit = 1_000_000_000;
  private readonly used: number[] = [];
  inTxn = false;
  constructor(private readonly rng: SeededRng) {}

  private keyOf(t: Table): string[] {
    return t.values.map((pool) => this.rng.pick(pool));
  }
  private cols(t: Table): string {
    return t.key.map(([c]) => c).join(", ");
  }
  private eq(t: Table, key: readonly string[]): string {
    return t.key.map(([c], i) => (key[i] === "NULL" ? `${c} IS NULL` : `${c} = ${key[i]}`)).join(" AND ");
  }
  private row(t: Table): string {
    return `${this.keyOf(t).join(", ")}, ${this.rng.int(0, 4)}, 'w${this.counter++}'`;
  }
  /** 明示する rowid。5 回に 1 回は、使ったことのある値 (衝突する)。 */
  private rowid(): number {
    if (this.used.length > 0 && this.rng.int(0, 5) === 0) return this.rng.pick(this.used);
    this.explicit += 1_000_000;
    this.used.push(this.explicit);
    return this.explicit;
  }

  private write(t: Table): Step {
    const { rng } = this;
    const k1 = t.key[0]![0];
    const one = rng.pick(t.values[0]!);
    const at = one === "NULL" ? `${k1} IS NULL` : `${k1} = ${one}`;
    switch (rng.int(0, 14)) {
      case 0:
      case 1:
      case 2:
        return { sql: `INSERT INTO ${t.name} (${this.cols(t)}, v, w) VALUES (${this.row(t)})` };
      case 3:
        // 鍵の重なる行は入らない。残りの行は、鍵ごとに違う slot に入る。
        return { sql: `INSERT OR IGNORE INTO ${t.name} (${this.cols(t)}, v, w) VALUES ${Array.from({ length: 6 }, () => `(${this.row(t)})`).join(", ")}` };
      case 4:
        return { sql: `INSERT INTO ${t.name} (rowid, ${this.cols(t)}, v, w) VALUES (${this.rowid()}, ${this.row(t)})` };
      case 5:
        return { sql: `INSERT OR REPLACE INTO ${t.name} (${this.cols(t)}, v, w) VALUES (${this.row(t)})` };
      case 6:
        return { sql: `INSERT INTO ${t.name} (${this.cols(t)}, v, w) VALUES (${this.row(t)}), (${this.row(t)})` };
      case 7:
        return { sql: `INSERT INTO ${t.name} (${this.cols(t)}, v, w) VALUES (${this.row(t)}) ON CONFLICT (${this.cols(t)}) DO UPDATE SET v = ${t.name}.v + excluded.v + 10` };
      case 8:
        // 鍵の先頭の列を書き換える: 項目は新しい slot へ移り、行は元の slot に残る。
        return { sql: `UPDATE ${rng.int(0, 3) === 0 ? "OR REPLACE " : ""}${t.name} SET ${k1} = ${rng.pick(t.values[0]!)} WHERE ${at}` };
      case 9:
        return { sql: `UPDATE ${t.name} SET v = v + 1 WHERE ${at}` };
      case 10:
        return { sql: `UPDATE ${t.name} SET v = v + 100 WHERE ${k1} > ${rng.pick(t.values[0]!.filter((x) => x !== "NULL"))}` };
      case 11:
        // 行の鍵 (rowid) を書き換える: 行が別の slot へ移り、項目は元の slot に残る。
        return { sql: `UPDATE ${t.name} SET rowid = ${this.rowid()} WHERE ${this.eq(t, this.keyOf(t))}` };
      case 12:
        return { sql: `DELETE FROM ${t.name} WHERE ${at}` };
      default:
        return { sql: `DELETE FROM ${t.name} WHERE ${k1} >= ${rng.pick(t.values[0]!.filter((x) => x !== "NULL"))} AND v = ${rng.int(0, 4)}` };
    }
  }

  private read(t: Table): Step {
    const { rng } = this;
    const k1 = t.key[0]![0];
    const list = `${this.cols(t)}, v, w`;
    const some = () => rng.pick(t.values[0]!.filter((x) => x !== "NULL"));
    const limit = rng.pick(["LIMIT 1", "LIMIT 3", "LIMIT 5 OFFSET 2", "LIMIT 40"]);
    /** 同じ順位の行の順は、書かれた最後の項の向きの rowid で決まる (src/sql/tie-order.ts)。 */
    const ordered = (select: string, order: string): Step => ({
      sql: `${select} ORDER BY ${order} ${limit}`,
      total: `${select} ORDER BY ${order}, rowid${/ DESC$/.test(order) ? " DESC" : ""} ${limit}`,
    });
    const keyOrder = (flip: boolean) =>
      t.primary
        .split(", ")
        .map((term) => (/ DESC$/.test(term) !== flip ? `${term.replace(/ DESC$/, "")} DESC` : term.replace(/ DESC$/, "")))
        .join(", ");
    switch (rng.int(0, 15)) {
      case 0:
      case 1:
        return { sql: `SELECT ${list} FROM ${t.name} WHERE ${this.eq(t, this.keyOf(t))}` };
      case 2:
        return { sql: `SELECT ${list} FROM ${t.name} WHERE ${k1} IN (${some()}, ${some()}, ${some()})` };
      case 3:
        return { sql: `SELECT ${list} FROM ${t.name} WHERE ${k1} BETWEEN ${some()} AND ${some()}` };
      case 4:
        return ordered(`SELECT ${list} FROM ${t.name} WHERE ${k1} > ${some()}`, keyOrder(false));
      case 5:
        return ordered(`SELECT ${list} FROM ${t.name}`, keyOrder(rng.bool(0.5)));
      case 6:
        return ordered(`SELECT ${this.cols(t)} FROM ${t.name} WHERE ${k1} <= ${some()}`, keyOrder(true));
      case 7:
        return { sql: `SELECT max(${k1}) FROM ${t.name}` };
      case 8:
        return { sql: `SELECT min(${k1}), max(${k1}), count(*), count(${k1}) FROM ${t.name}` };
      case 9:
        return { sql: `SELECT min(${k1}) FROM ${t.name} WHERE ${k1} > ${some()}` };
      case 10:
        // 鍵でない列の条件と、鍵の順。上位 n 件は、項目だけでは決まらない。
        return ordered(`SELECT ${list} FROM ${t.name} WHERE v = ${rng.int(0, 4)}`, keyOrder(false));
      case 11:
        return { sql: `SELECT count(*) FROM ${t.name} WHERE ${k1} >= ${some()} AND ${k1} < ${some()}` };
      case 14:
        // 続きから読むページ送り: 鍵の範囲と、鍵でない列の条件と、鍵の順。項目を束で読み、行に条件を当てて止まる。
        return ordered(`SELECT ${list} FROM ${t.name} WHERE ${k1} > ${some()} AND v <> ${rng.int(0, 4)}`, keyOrder(false));
      case 15:
        return ordered(`SELECT ${list} FROM ${t.name} WHERE w IS NOT NULL AND v >= ${rng.int(0, 3)}`, keyOrder(true));
      default:
        // 先頭の列の接頭辞と、その中の順 (複合の鍵)。1 列の鍵では点の読取になる。
        return ordered(`SELECT ${list} FROM ${t.name} WHERE ${k1} = ${some()}`, keyOrder(rng.bool(0.5)));
    }
  }

  /** 取引の外でだけ流す、表の作り直しと索引の DDL。 */
  private ddl(): Step[] {
    const { rng } = this;
    const t = rng.pick(TABLES);
    const copy = `${this.cols(t)}, v, w`;
    switch (rng.int(0, 4)) {
      case 0:
        return [{ sql: `ALTER TABLE ${t.name} RENAME TO ${t.name}_tmp` }, { sql: `SELECT count(*) FROM ${t.name}_tmp WHERE ${t.key[0]![0]} IS NOT NULL` }, { sql: `ALTER TABLE ${t.name}_tmp RENAME TO ${t.name}` }];
      case 1:
        // 作り直し: 新しい表に写して入れ替える (ORM の移行が書く形)。rowid は採番し直すので、写す順を決めておく。
        return [
          { sql: ddlOf(t, `${t.name}_new`) },
          { sql: `INSERT INTO ${t.name}_new (${copy}) SELECT ${copy} FROM ${t.name} ORDER BY rowid` },
          { sql: `DROP TABLE ${t.name}` },
          { sql: `ALTER TABLE ${t.name}_new RENAME TO ${t.name}` },
          ...INDEXES.filter((sql) => sql.includes(` ON ${t.name} `)).map((sql) => ({ sql })),
        ];
      case 2:
        return [{ sql: `CREATE TABLE snap AS SELECT ${copy} FROM ${t.name} ORDER BY rowid` }, { sql: "SELECT * FROM snap ORDER BY w" }, { sql: "DROP TABLE snap" }];
      default:
        return [{ sql: `CREATE INDEX ${t.name}_w ON ${t.name} (w, v)` }, { sql: `SELECT ${copy} FROM ${t.name} WHERE w > 'w1' ORDER BY w LIMIT 5` }, { sql: `DROP INDEX ${t.name}_w` }];
    }
  }

  next(): Step[] {
    const { rng } = this;
    const roll = rng.int(0, 100);
    if (roll < 4) {
      this.inTxn = !this.inTxn;
      return [{ sql: this.inTxn ? "BEGIN" : rng.int(0, 4) === 0 ? "ROLLBACK" : "COMMIT" }];
    }
    if (roll < 7 && !this.inTxn) return this.ddl();
    const t = rng.pick(TABLES);
    return [roll < 55 ? this.write(t) : this.read(t)];
  }
}

type Outcome = { readonly ok: OracleResult } | { readonly error: string };
const attempt = async (f: () => OracleResult | Promise<OracleResult>): Promise<Outcome> => {
  try {
    return { ok: await f() };
  } catch (e) {
    return { error: (e as Error).message };
  }
};
const diff = (sql: string, expected: Outcome, actual: Outcome): string | null => {
  if ("ok" in expected && "ok" in actual) {
    const cmp = compareStrictResults(expected.ok, actual.ok, { sortMode: /ORDER BY[^)]*$/i.test(sql) ? "nosort" : "rowsort" });
    return cmp.ok ? null : cmp.diff!;
  }
  const show = (o: Outcome) => ("ok" in o ? "ok" : `error: ${o.error}`);
  return show(expected) === show(actual) ? null : `${show(actual)}  (sqlite: ${show(expected)})`;
};

/** 全部の表の中身。w は行ごとに違う。 */
const DUMPS = TABLES.map((t) => `SELECT ${t.key.map(([c]) => c).join(", ")}, v, w FROM ${t.name} ORDER BY w`);

for (const seed of SEEDS)
  describe(`宣言した主キーの配置: seed ${seed}`, () => {
    for (const [label, regions, disableOptimizations] of [["Region 1", 1, false], ["Region 4", 4, false], ["Region 8", 8, false], ["Region 4、最適化なし", 4, true]] as const)
      it(`${label}: どの文も SQLite と同じ答えを返す`, async () => {
        const c = new SimCluster<V2CoprocessorPlan>({ seed, regions, splitTables: TABLES.map((_, i) => i + 1), coprocessorRunner: runV2Coprocessor });
        const oracle = new SqliteOracle();
        try {
          // Region 8 では、項目を束で読む読み方 (鍵でない列の条件と鍵の順) の束を小さくする: 数十行の表でも、束を重ね、
          // 続きの位置を鍵から作り (NULL の鍵、DESC の列、NOCASE)、予算を超えて表を読む計画に切り替わる。
          const engine = new SqlEngine(c.client, disableOptimizations ? { disableOptimizations: true } : regions === 8 ? { orderedFilter: { first: 2, budget: 16 } } : {});
          const failures: string[] = [];
          const stats = { ok: 0, errors: 0, rows: 0 };
          const run = async ({ sql, total = sql }: Step) => {
            const expected = await attempt(() => oracle.run(total));
            const d = diff(sql, expected, await attempt(() => c.run(engine.run(sql))));
            if (d) failures.push(`${sql}\n    ${d}`);
            if ("ok" in expected) (stats.ok++, (stats.rows += expected.ok.rows.length));
            else stats.errors++;
          };
          for (const sql of [...TABLES.map((t) => ddlOf(t)), ...INDEXES]) await run({ sql });
          const work = new Workload(new SeededRng(seed * 7919 + 13));
          for (let i = 0; i < STATEMENTS && failures.length === 0; i++) for (const step of work.next()) await run(step);
          if (work.inTxn) await run({ sql: "COMMIT" });
          for (const sql of DUMPS) await run({ sql });
          expect(failures, failures.slice(0, 3).join("\n\n")).toEqual([]);
          // 文が通らず、行も返らなければ、何も確かめていない。制約の誤りも混ざること (誤りの文言も比べている)。
          if (process.env.STATS) console.log(`seed ${seed} ${label}: ${JSON.stringify(stats)} 行数 ${TABLES.map((t) => `${t.name}=${String((oracle.run(`SELECT count(*) FROM ${t.name}`).rows[0]![0] as { value: bigint }).value)}`).join(" ")}`);
          expect(stats.ok).toBeGreaterThan(STATEMENTS / 2);
          expect(stats.errors).toBeGreaterThan(0);
          expect(stats.rows).toBeGreaterThan(STATEMENTS / 4);

          // 分散問い合わせ (Tier 2) は、R2 に上げたスナップショットを読む。
          if (!disableOptimizations) {
            for (const { regionId } of c.meta.routes()) {
              await flushRegionWalToR2(c.rpc, c.r2, regionId);
              await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 4_000);
            }
            // q が NULL の行は同じ順位になるので、行ごとに違う w まで並びに書く。
            for (const sql of [...DUMPS, "SELECT k, v FROM a WHERE k > 'k03' ORDER BY k LIMIT 4", "SELECT p, q, v, w FROM b WHERE p = 'x' ORDER BY q DESC, w", "SELECT max(k), min(k) FROM c"]) {
              const d = diff(sql, await attempt(() => oracle.run(sql)), await attempt(() => c.run(c.mpp().run(sql))));
              expect(d, `Tier 2: ${sql}`).toBeNull();
            }
          }
        } finally {
          oracle.close();
          c.close();
        }
      }, 120_000);
  });
