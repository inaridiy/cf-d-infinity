// オンライン DDL の混沌試験に足す、機能を盛った表 t と、その定義を動かし続ける役・検査器。
//
// - 表 t は VIRTUAL と STORED の生成列を持ち、式の索引・部分索引・生成列の索引をオンラインで作っては落とす (混沌試験の ddl 役)。
// - BEFORE / AFTER の TRIGGER が、t の行の写しを表 mirror に、mirror の TRIGGER が、その数え上げを表 tally に保つ。どの表も別の
//   Region にある。TRIGGER を作る取引は写しを作り直し、落とす取引は写しを空にする。どの時刻でも、写しは t と同じか、空である。
// - 列 n は、CHECK と、世代ごとに違う既定値で、足しては落とす。前の世代の値が見えれば、落とした列の値が生き返っている。
// - 列 b の名前を変える。b は、生成列・索引・TRIGGER・VIEW が使っている。
//
// 確定した取引は全て控え、定義の変更で区切って確定時刻の順に SQLite で流し直す。最後の中身が同じなら、結果は直列な順序と等しい。

import { ConflictError, ConstraintError, SqlError } from "../../src/errors";
import { SqlEngine } from "../../src/exec/engine";
import { hlcToBigInt } from "../../src/hlc";
import { sleep } from "../../src/runtime";
import type { DistributedTxnClient } from "../../src/txn/txn-client";
import { SqliteOracle, compareStrictResults } from "../oracle/sqlite-oracle";
import { int, inTxn, json, retry, type Cluster, type Statement } from "./ddl-workload";
import type { SeededRng } from "./virtual-runtime";

const SETUP = [
  "CREATE TABLE t (g INTEGER, id INTEGER, a INTEGER, b TEXT, v INTEGER AS (a * 2 + length(b)), s TEXT AS (b || ':' || g) STORED, PRIMARY KEY (g, id)) WITHOUT ROWID",
  "CREATE TABLE mirror (id INTEGER PRIMARY KEY, g INTEGER, a INTEGER, txt TEXT, v INTEGER, s TEXT)",
  // 書くのは TRIGGER だけの索引。
  "CREATE INDEX ma ON mirror (a, s)",
  "CREATE TABLE tally (k INTEGER PRIMARY KEY, n INTEGER, total INTEGER)",
  "CREATE VIEW vw AS SELECT id, b AS txt, v FROM t WHERE v > 100",
];
/** ddl 役が作っては落とす索引。la だけが local で、残りは global。iu は、書込が重ならないので作れる一意の索引。 */
export const FEATURE_INDEXES: Record<string, string> = {
  ia: "CREATE INDEX ia ON t (a % 7, v)",
  la: "CREATE INDEX la ON t (g, s)",
  iu: "CREATE UNIQUE INDEX iu ON t (id * 3) WHERE a % 2 = 0",
  ie: "CREATE INDEX ie ON t (b || a) WHERE length(b) > 1",
  ip: "CREATE INDEX ip ON t (a) WHERE v > 100",
};
const COPY = "new.id, new.g, new.a, new.b, new.v, new.s";
const TRIGGERS: Record<string, string> = {
  mi: "CREATE TRIGGER mi AFTER INSERT ON mirror BEGIN UPDATE tally SET n = n + 1, total = total + new.a WHERE k = new.id % 4; END",
  md: "CREATE TRIGGER md BEFORE DELETE ON mirror BEGIN UPDATE tally SET n = n - 1, total = total - old.a WHERE k = old.id % 4; END",
  mu: "CREATE TRIGGER mu AFTER UPDATE OF a ON mirror WHEN old.a <> new.a BEGIN UPDATE tally SET total = total - old.a + new.a WHERE k = new.id % 4; END",
  tbd: "CREATE TRIGGER tbd BEFORE DELETE ON t BEGIN DELETE FROM mirror WHERE id = old.id; END",
  tbu: "CREATE TRIGGER tbu BEFORE UPDATE ON t BEGIN DELETE FROM mirror WHERE id = old.id; END",
  tau: `CREATE TRIGGER tau AFTER UPDATE ON t BEGIN INSERT INTO mirror VALUES (${COPY}); END`,
  // INSERT OR REPLACE が消した行では DELETE の TRIGGER が動かないので、写しは重ねて書く。
  tai: `CREATE TRIGGER tai AFTER INSERT ON t BEGIN INSERT INTO mirror VALUES (${COPY}) ON CONFLICT (id) DO UPDATE SET g = excluded.g, a = excluded.a, txt = excluded.txt, v = excluded.v, s = excluded.s; END`,
};
const ATTACH = ["INSERT INTO tally VALUES (0, 0, 0), (1, 0, 0), (2, 0, 0), (3, 0, 0)", ...Object.values(TRIGGERS), "INSERT INTO mirror SELECT id, g, a, b, v, s FROM t"];
const DETACH = [...Object.keys(TRIGGERS).map((name) => `DROP TRIGGER ${name}`), "DELETE FROM mirror", "DELETE FROM tally"];
const addColumn = (generation: number) => `ALTER TABLE t ADD COLUMN n INTEGER DEFAULT ${generation}000 CHECK (n BETWEEN ${generation}000 AND ${generation}999)`;
/** 定義の変更。1 つが 1 つの取引になる。 */
const UNITS: readonly (readonly string[])[] = [
  ATTACH,
  [addColumn(1)],
  ["ALTER TABLE t RENAME COLUMN b TO b2"],
  ["ALTER TABLE t DROP COLUMN n"],
  [addColumn(2)],
  DETACH,
  ["ALTER TABLE t RENAME COLUMN b2 TO b"],
  ["ALTER TABLE t DROP COLUMN n", addColumn(3)],
  ATTACH,
];

interface Committed {
  readonly sql: readonly string[];
  readonly epoch: number;
  readonly ts: bigint;
}

export class Features {
  readonly violations: string[] = [];
  readonly stats = { units: 0, unitsDuringIndexDdl: 0, checked: 0, attached: 0, generations: 0, rejected: 0, replayed: 0 };
  /** 定義の変更が確定するまで、書き手に次の書込を控えさせる。 */
  quiet = false;
  private readonly committed: Committed[] = [];
  private readonly units: (readonly string[])[] = [];
  /** 定義の文面が変わった版。k 番目が units の k 番目のもの。 */
  private readonly epochs: number[] = [];
  private definition?: string;
  private readonly last = new WeakMap<SqlEngine, Committed>();

  constructor(private readonly c: Cluster, private readonly rng: SeededRng) {}

  /** 今の列の名前で書いた文。b だけが名前を変える。改名の文は、書いた通りに動かす。 */
  private render = (sql: string) => /RENAME/.test(sql) ? sql : sql.replace(/\bb\b/g, this.c.meta.getCatalog().tablesByFoldedName.get("t")?.columns[3]?.name ?? "b");
  /** 名前を変えている列を今の名前で書く Session。写しの版との食い違いは、やり直せる誤りにする。確定の時刻と版も控える。 */
  engine(client: DistributedTxnClient): SqlEngine {
    const session = Object.create(client) as DistributedTxnClient;
    const e = new SqlEngine(session);
    let sent: string[] = [];
    session.begin = async (...args) => {
      const tx = await client.begin(...args);
      const { schemaEpoch: epoch } = tx.catalog;
      const commit = tx.commit.bind(tx);
      tx.commit = async () => {
        const done = await commit();
        // 何も書かなかった取引は readTs を返す。同じ時刻に確定した書込は見えているので、その後に置く。
        const [read, ts] = [tx.readTs, done.commitTs].map(hlcToBigInt) as [bigint, bigint];
        this.last.set(e, { sql: sent, epoch, ts: ts * 2n + (read === ts ? 1n : 0n) });
        return done;
      };
      return tx;
    };
    for (const method of ["run", "explain"] as const) {
      const original = e[method].bind(e) as (sql: string, ...rest: unknown[]) => Promise<never>;
      e[method] = async (sql: string, ...rest: unknown[]) => {
        const text = this.render(sql);
        if (method === "run" && text !== "COMMIT") sent = e.inTransaction() ? [...sent, text] : text === "BEGIN" ? [] : [text];
        try {
          return await original(text, ...rest);
        } catch (x) {
          if (x instanceof SqlError && /(no such column: (\w+\.)?|has no column named )b2?$/.test(x.message)) throw new ConflictError(x.message);
          throw x;
        }
      };
    }
    return e;
  }

  /** MetaDO への要求のたびに呼び、t に関わる定義の文面が変わった版を控える。索引の段は文面を変えない。 */
  observe() {
    const { schemaEpoch, tablesByFoldedName, triggers = [], viewsByFoldedName = new Map() } = this.c.meta.getCatalog();
    // 最初の定義が揃うまでは数えない。
    if (!this.epochs.length) return;
    const definition = json([["t", "mirror", "tally"].map((n) => tablesByFoldedName.get(n)?.sql), triggers.map((t) => t.sql), [...viewsByFoldedName.values()].map((v) => v.sql)]);
    if (this.definition !== undefined && definition !== this.definition) this.epochs.push(schemaEpoch);
    this.definition = definition;
  }

  async setup(e: SqlEngine, rows: number) {
    for (const sql of [...SETUP, `INSERT INTO t(g, id, a, b) VALUES ${Array.from({ length: rows }, (_, i) => `(${(i + 1) % 8}, ${i + 1}, ${(i + 1) * 10}, 'r')`).join(", ")}`]) {
      await e.run(sql);
      this.units.push([sql]);
    }
    this.epochs.push(...this.units.map(() => 0));
    this.observe();
  }

  /** 書き手が、普段の文に混ぜる文。 */
  statement(): Statement {
    const { rng } = this;
    const id = rng.int(1, 60);
    const pk = `g = ${id % 8} AND id = ${id}`;
    return rng.pick<Statement>([
      ["n", [`UPDATE t SET n = n + 1 WHERE ${pk}`]],
      ["bad n", [`UPDATE t SET n = -1 WHERE ${pk}`]],
      ["many", [`UPDATE t SET a = a + 3, b = b || 'm' WHERE g = ${id % 8} AND id < 12`]],
      ["short", [`UPDATE t SET b = 'k', a = ${rng.int(0, 90)} WHERE ${pk}`]],
      ["ignore", [`INSERT OR IGNORE INTO t(g, id, a, b) VALUES (${id % 8}, ${id}, 7, 'i'), (${(id + 1) % 8}, ${id + 1}, 8, 'ii')`]],
      ["delete+insert", [`DELETE FROM t WHERE ${pk}`, `INSERT INTO t(g, id, a, b) VALUES (${id % 8}, ${id}, ${rng.int(0, 400)}, 'd')`]],
    ]);
  }
  /** 索引を使う問い合わせ。索引を使わない実行と比べる。 */
  readonly indexed = {
    plan: /t\.(ia|la|iu|ie|ip)\[|idx:(ia|la|iu|ie|ip)/,
    queries: (x: number) => [
      `SELECT g, id, v FROM t WHERE a % 7 = ${x % 7} AND v BETWEEN ${x} AND ${x + 300} ORDER BY g, id`,
      `SELECT id, s FROM t WHERE g = ${x % 8} AND s > 'k' ORDER BY s, id`,
      `SELECT id, a FROM t WHERE a % 2 = 0 AND id * 3 BETWEEN ${x % 90} AND ${(x % 90) + 60} ORDER BY id`,
      `SELECT id, b || a FROM t WHERE length(b) > 1 AND b || a > 'b${x % 9}' ORDER BY b || a, id`,
      `SELECT id, a FROM t WHERE v > 100 AND a BETWEEN ${x} AND ${x + 60} ORDER BY a, id`,
    ],
  };
  /** 確定した取引を控える。列 n がない時の誤りと CHECK の誤りは、正しい失敗。 */
  readonly onCommit = (e: SqlEngine) => void this.committed.push(this.last.get(e)!);
  readonly expected = (e: unknown): boolean => {
    const ok = e instanceof ConstraintError ? /CHECK constraint failed/.test(e.message) : e instanceof SqlError && e.message === "no such column: n";
    if (ok) this.stats.rejected++;
    return ok;
  };

  /** 定義を順に変える。書込の途切れない表では、読んだ区間が必ず変わるので、何度か負けたら書き手を控えさせる。 */
  async designer(newEngine: () => SqlEngine) {
    const { c, rng } = this;
    for (const unit of UNITS) {
      await sleep(c.rt, rng.int(10, 60));
      let failures = 0;
      const seen = this.epochs.length;
      this.units.push([]);
      await retry(c, rng, async () => {
        this.quiet = failures++ > 2;
        const e = newEngine();
        const sql = unit.map(this.render);
        this.units[this.units.length - 1] = sql;
        if (c.meta.activeOnlineDdl()) this.stats.unitsDuringIndexDdl++;
        if (sql.length === 1) await e.run(sql[0]!);
        else await inTxn(e, async () => { for (const s of sql) await e.run(s); });
      }).finally(() => (this.quiet = false));
      this.observe();
      if (this.epochs.length !== seen + 1) this.violations.push(`features: ${unit[0]} published ${this.epochs.length - seen} definitions`);
      this.stats.units++;
    }
  }

  /** 1 つのスナップショットで、写し・数え上げ・VIEW・列 n の世代を t と照合する。 */
  async check(e: SqlEngine, who: string) {
    const { c, rng, stats } = this;
    await retry(c, rng, () => inTxn(e, async () => {
      const one = async (sql: string) => (await e.run(sql)).rows[0]!;
      const [kept, copied, rows, differ, n, total, sum] = (await one(`SELECT (SELECT count(*) FROM tally), (SELECT count(*) FROM mirror), (SELECT count(*) FROM t),
        (SELECT count(*) FROM (SELECT id, g, a, b, v, s FROM t EXCEPT SELECT id, g, a, txt, v, s FROM mirror)),
        (SELECT coalesce(sum(n), 0) FROM tally), (SELECT coalesce(sum(total), 0) FROM tally), (SELECT coalesce(sum(a), 0) FROM mirror)`)).map(int);
      stats.checked++;
      if (kept) stats.attached++;
      if (kept ? copied !== rows || differ !== 0n || n !== rows || total !== sum : copied !== 0n)
        this.violations.push(`triggerComplete: ${who} read ${json([kept, copied, rows, differ, n, total, sum])}`);
      const [extra, seen, wanted] = (await one("SELECT (SELECT count(*) FROM (SELECT id, txt, v FROM vw EXCEPT SELECT id, b, v FROM t WHERE v > 100)), (SELECT count(*) FROM vw), (SELECT count(*) FROM t WHERE a * 2 + length(b) > 100)")).map(int);
      if (extra !== 0n || seen !== wanted) this.violations.push(`view: ${who} read ${json([extra, seen, wanted])}`);
      const generations = await one("SELECT min(n) / 1000, max(n) / 1000, count(*) - count(n) FROM t").catch((x: unknown) => {
        if (x instanceof SqlError && x.message === "no such column: n") return null;
        throw x;
      });
      if (!generations || generations[0] === null) return;
      stats.generations++;
      const [low, high, nulls] = generations.map(int);
      if (low !== high || nulls !== 0n) this.violations.push(`dropped column: ${who} read ${json([low, high, nulls])}`);
    }));
  }

  /** 確定した取引を、定義の変更で区切り、確定時刻の順に SQLite で流し直して、最後の中身と定義を比べる。 */
  async replay(e: SqlEngine) {
    const { c, rng, epochs } = this;
    const oracle = new SqliteOracle();
    let at = "";
    const place = (epoch: number) => epochs.filter((at) => at <= epoch).length;
    const steps = [
      ...this.units.map((sql, i) => ({ sql, at: i + 1, ts: -1n })),
      ...this.committed.map(({ sql, epoch, ts }) => ({ sql, at: place(epoch), ts })),
    ].sort((x, y) => x.at - y.at || (x.ts < y.ts ? -1 : x.ts > y.ts ? 1 : 0));
    try {
      for (const { sql } of steps) for (const s of sql) oracle.run((at = s));
      for (const sql of ["SELECT * FROM t ORDER BY g, id", "SELECT * FROM mirror ORDER BY id", "SELECT * FROM tally ORDER BY k", "SELECT * FROM vw ORDER BY id", "SELECT type, name, sql FROM sqlite_master WHERE type IN ('trigger', 'view') OR name IN ('t', 'mirror', 'tally') ORDER BY name"]) {
        const actual = await retry(c, rng, () => e.run(sql));
        const same = compareStrictResults(oracle.run(sql), actual, { sortMode: "nosort", checkColumnNames: true });
        if (!same.ok) this.violations.push(`serial replay: ${sql}: ${same.diff}`);
      }
      this.stats.replayed = steps.length;
    } catch (x) {
      this.violations.push(`serial replay: ${at}: ${(x as Error).message}`);
    } finally {
      oracle.close();
    }
  }
}
