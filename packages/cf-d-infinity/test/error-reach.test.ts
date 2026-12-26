// 「誤りは、その式に届いた行についてだけ出る」の試験 (E1)。
//
// JSON でない行に json_extract を掛けると誤りになる。守る条件 (`k = 'json'`、`json_valid(j)`) が、同じ表・結合の相手・副問い合わせ・
// CASE の中のどこにあっても、SQLite が誤りにしない文を D∞ が誤りにしてはならない。LIMIT の外の行も同じである。
//
// どの行まで評価するかは SQLite でも計画で変わる。そこで SQLite には、索引の有無・走査の向き (reverse_unordered_selects)・
// 結合の順 (CROSS JOIN で固定) を変えて同じ文を答えさせ、次を確かめる。
// - SQLite がどの計画でも答えるなら、D∞ も同じ答えを返す。LIMIT のある文だけは、LIMIT が切る行の誤りを D∞ が出してもよい。
// - 1 つの表だけを読み切る文では、WHERE の AND の項をどの順に見ても誤りになる行があるなら、D∞ も誤りにする。
// - 書く行の式 (CHECK・式の索引・生成列) と INSERT … SELECT は、SQLite が誤りにする文を必ず誤りにし、何も書かない。誤りを飲むと、
//   壊れた行が残る。
// - D∞ が答えるか誤りにするかは、Region の分かれ方に依らない。
// seed は REACH_SEEDS=1,2,... で差し替えられる。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { DiffWorld } from "./sim/diff-world";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";
import { spansFromCuts } from "./sim/region-cuts";
import { KEY_PREFIX_GLOBAL_INDEX, encodeDataSlotPrefix, encodeGlobalIndexKey } from "../src/codec/key";
import { sqlInt } from "../src/value";

/** SQLite は `a.k = 'json'` の値をほかの項の a.k にも代入するので、`iif(a.k = 'json', …)` が守りにならない。`+` を付けると、書かれた通りに見る。 */
const asWritten = (where: string) => where.replaceAll(/\ba\.k\b/g, "+a.k");

/** SQLite は、索引 a_n を順に読むと、n だけの項を先に見る。D∞ は、索引で n の範囲を絞る。どちらも起きないようにして、全ての行を書かれた順に見せる。 */
const unindexed = (sql: string) => sql.replaceAll(/\ba\.n\b/g, "+a.n");

type Outcome = { readonly ok: OracleResult } | { readonly error: string };
const outcome = async (run: () => OracleResult | Promise<OracleResult>): Promise<Outcome> => {
  try {
    return { ok: await run() };
  } catch (e) {
    return { error: (e as Error).message };
  }
};
const show = (o: Outcome) => ("error" in o ? `誤り: ${o.error}` : JSON.stringify(o.ok.rows.map((r) => r.map((v) => (v === null ? null : String(v.value))))));

const SEEDS = process.env.REACH_SEEDS?.split(",").map(Number) ?? Array.from({ length: 12 }, (_, i) => i + 1);
const INDEXES = ["CREATE INDEX a_k ON a (k)", "CREATE INDEX b_a ON b (a_id)", "CREATE INDEX c_b ON c (b_id, k)", "CREATE INDEX a_ref ON a (ref, id)", "CREATE INDEX a_n ON a (n)", "CREATE INDEX a_rn ON a (ref, n)"];
const nowMs = () => 1_766_620_800_000;

/** 表 a の索引を、どれも値の並びの途中で割る。buildRandomRegionSpans は、1 つの索引の途中では割らない。 */
function cutInsideIndexes(seed: number) {
  const rng = new SeededRng(seed);
  const cuts = [encodeDataSlotPrefix(1, rng.int(24, 40)), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX)];
  for (let index = 1; index <= INDEXES.length; index++)
    for (const value of [sqlInt(BigInt(rng.int(-2, 2))), sqlInt(BigInt(rng.int(2, 5)))]) cuts.push(encodeGlobalIndexKey(1, index, [value], [sqlInt(BigInt(rng.int(1, 9)))]));
  return spansFromCuts(cuts);
}

class World {
  private readonly cluster: SimCluster<V2CoprocessorPlan>[] = [];
  /** 索引のない SQLite と、ある SQLite。 */
  readonly oracles = [new SqliteOracle(), new SqliteOracle()];
  readonly engines: { readonly name: string; readonly group: number; readonly engine: SqlEngine }[] = [];

  /** 書込の試験が作る表と索引の番号。 */
  nextTable = 1;

  constructor(seed: number) {
    for (const group of [0, 1]) {
      const sim = new SimCluster<V2CoprocessorPlan>({ seed, regionSpans: buildRandomRegionSpans(seed + 1, 4), coprocessorRunner: runV2Coprocessor, maxBatchRows: 3 });
      this.cluster.push(sim);
      const tag = group ? "索引あり" : "索引なし";
      this.engines.push(
        { name: `1 Region・${tag}`, group, engine: new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 1) }), { nowMs }) },
        { name: `5 Region・${tag}`, group, engine: new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 5), maxBatchRows: 3 }), { nowMs }) },
        { name: `SimCluster・${tag}`, group, engine: new SqlEngine(sim.client, { nowMs }) },
      );
    }
    const cut = new SimCluster<V2CoprocessorPlan>({ seed, regionSpans: cutInsideIndexes(seed), coprocessorRunner: runV2Coprocessor });
    this.cluster.push(cut);
    this.engines.push({ name: "索引の途中でも割れた SimCluster", group: 1, engine: new SqlEngine(cut.client, { nowMs }) });
  }

  async setup(sqls: readonly string[]) {
    for (const [i, indexes] of [[], INDEXES].entries())
      for (const sql of [...sqls, ...indexes]) {
        this.oracles[i]!.run(sql);
        for (const e of this.engines) if (e.group === i) await e.engine.run(sql);
      }
  }

  /** rows: "skip" は、どの行が選ばれるかも決まらない文 (Region の分かれ方に依らないことだけを見る)。limited は、LIMIT のある文。parts は、相関副問い合わせを持つ文の WHERE を表ごとに切り出した文で、そのどれかが SQLite でも誤りになるなら、D∞ は (内側の表の、どの外側の行にも当たらない行の) 誤りを出してもよい。orders は、結合の順を固定した書き換え。terms は、表 a だけを読む文の AND の項。 */
  async check(sql: string, opts: { readonly orders?: readonly string[]; readonly terms?: readonly string[]; readonly limited?: boolean; readonly parts?: readonly string[]; readonly rows?: "ordered" | "any" | "skip" } = {}) {
    const wants: Outcome[] = [];
    for (const o of this.oracles)
      for (const reverse of [0, 1]) {
        o.db.exec(`PRAGMA reverse_unordered_selects = ${reverse}`);
        for (const s of [sql, ...(opts.orders ?? [])]) wants.push(await outcome(() => o.run(s)));
      }
    const oks = wants.flatMap((w) => ("ok" in w ? [w.ok] : []));
    const fails = wants.flatMap((w) => ("error" in w ? [w.error] : []));
    let partFails = false;
    for (const part of opts.parts ?? []) for (const o of this.oracles) partFails ||= "error" in (await outcome(() => o.run(part)));
    const mustFail = opts.terms && (await this.failsInAnyOrder(opts.terms));
    const gots: Outcome[] = [];
    for (const { engine } of this.engines) gots.push(await outcome(() => engine.run(sql)));
    const say = (i: number, why: string) => `[${this.engines[i]!.name}] ${why}\n${sql}\nD∞: ${show(gots[i]!)}\nSQLite: ${[...new Set(wants.map(show))].join("\n   または ")}`;
    for (const [i, got] of gots.entries()) {
      if ("error" in got) {
        if (fails.length === 0 && !opts.limited && !partFails) throw new Error(say(i, "SQLite がどの計画でも答える文を、誤りにした"));
        if (!["malformed JSON", "integer overflow"].includes(got.error)) throw new Error(say(i, "誤りの文言が違う"));
      }
      if (mustFail && !("error" in got)) throw new Error(say(i, "どの順に見ても誤りになる行があるのに、答えた"));
      if ("ok" in got && oks.length > 0 && opts.rows !== "skip") {
        const cmp = compareStrictResults(oks[0]!, got.ok, { sortMode: opts.rows === "ordered" ? "nosort" : "rowsort", checkColumnNames: false });
        if (!cmp.ok) throw new Error(say(i, `答えが違う: ${cmp.diff}`));
      }
      const first = this.engines.findIndex((e) => e.group === this.engines[i]!.group);
      if ("error" in got !== "error" in gots[first]!) throw new Error(say(i, `Region の分かれ方で結果が変わる。${this.engines[first]!.name}: ${show(gots[first]!)}`));
    }
    return { failed: oks.length === 0, mixed: oks.length > 0 && fails.length > 0 };
  }

  /**
   * 書く文を全台で実行し、SQLite と成否・表の中身を比べる。mayFail は、SELECT の LIMIT が切った行の誤りを D∞ が出してよい文。
   * D∞ だけが誤りにしたら、中身が揃うように SQLite の側も戻す。
   */
  async write(sql: string, table: string, mayFail = false) {
    const wants = this.oracles.map((o) => {
      o.db.exec("SAVEPOINT w");
      try {
        o.run(sql);
        return null;
      } catch (e) {
        return (e as Error).message;
      }
    });
    const gots = await Promise.all(this.engines.map(async ({ engine }) => engine.run(sql).then(() => null, (e: Error) => e.message)));
    const say = (i: number, why: string) => `[${this.engines[i]!.name}] ${why}\n${sql}\nD∞: ${gots[i] ?? "書けた"}\nSQLite: ${wants[this.engines[i]!.group] ?? "書けた"}`;
    for (const [i, { group }] of this.engines.entries()) {
      const first = this.engines.findIndex((e) => e.group === group);
      if ((gots[i] === null) !== (gots[first] === null)) throw new Error(say(i, "Region の分かれ方で結果が変わる"));
      if (wants[group] !== null && gots[i] === null) throw new Error(say(i, "SQLite が拒む文を書いた"));
      if (wants[group] === null && gots[i] !== null && !mayFail) throw new Error(say(i, "SQLite が書く文を拒んだ"));
    }
    for (const [i, o] of this.oracles.entries()) {
      const refused = gots[this.engines.findIndex((e) => e.group === i)] !== null;
      o.db.exec(refused ? "ROLLBACK TO w; RELEASE w" : "RELEASE w");
      const want = o.run(`SELECT * FROM ${table}`);
      for (const [k, e] of this.engines.entries()) {
        if (e.group !== i) continue;
        const cmp = compareStrictResults(want, await e.engine.run(`SELECT * FROM ${table}`), { sortMode: "rowsort", checkColumnNames: false });
        if (!cmp.ok) throw new Error(say(k, `表の中身が違う: ${cmp.diff}`));
      }
    }
    return { failed: wants.every((w) => w !== null), mixed: wants.some((w) => w !== null) };
  }

  /** どの項を先に見ても誤りになる行があるか。OR の中にも同じことが言えるが、項の並べ替えでは確かめられないので見ない。 */
  private async failsInAnyOrder(terms: readonly string[]): Promise<boolean | undefined> {
    if (terms.some((t) => t.includes(" OR "))) return undefined;
    const [oracle] = this.oracles;
    for (const [id] of oracle!.run("SELECT id FROM a").rows) {
      const orders = terms.map((t, i) => asWritten([t, ...terms.filter((_, k) => k !== i)].join(" AND ")));
      const all = await Promise.all(orders.map((o) => outcome(() => oracle!.run(`SELECT 1 FROM a WHERE id = ${id!.value} AND ${o}`))));
      if (all.every((o) => "error" in o)) return true;
    }
    return false;
  }

  close() {
    for (const o of this.oracles) o.close();
    for (const c of this.cluster) c.close();
  }
}

class Gen {
  constructor(private readonly rng: SeededRng) {}
  int(n: number) {
    return Math.floor(this.rng.nextFloat() * n);
  }
  pick<T>(xs: readonly T[]): T {
    return xs[this.int(xs.length)]!;
  }
  chance(p: number) {
    return this.rng.nextFloat() < p;
  }

  /** 1 行分の k・j・n。k は中身の種類を表すが、たまに嘘をつく。 */
  doc(): string {
    const [k, j] = this.pick<[string, string]>([
      ["'json'", `'{"x":${this.int(4)},"ref":${this.int(8)}}'`],
      ["'json'", `'{"x":${this.int(4)},"ref":${this.int(8)}}'`],
      ["'json'", `'{"y":[1,2]}'`],
      ["'text'", "'not json {'"],
      ["'text'", "'x'"],
      ["NULL", "NULL"],
      ["NULL", "'also not'"],
      ["'text'", "'7'"],
    ]);
    const n = this.pick(["1", "-2", "3", "NULL", "-9223372036854775808"]);
    return `${this.chance(0.04) ? "'json'" : k}, ${j}, ${n}`;
  }
  tables(): string[] {
    const sqls = [
      "CREATE TABLE a (id INTEGER PRIMARY KEY, ref INTEGER, k TEXT, j TEXT, n INTEGER)",
      "CREATE TABLE b (id INTEGER PRIMARY KEY, a_id INTEGER, k TEXT, j TEXT, n INTEGER)",
      "CREATE TABLE c (id INTEGER PRIMARY KEY, b_id INTEGER, k TEXT, j TEXT, n INTEGER)",
      "CREATE TABLE g (id INTEGER PRIMARY KEY)",
      "INSERT INTO g VALUES (1), (2), (4), (5), (7)",
    ];
    for (const [t, ref] of [["a", 6], ["b", 12], ["c", 12]] as const) {
      const n = 4 + this.int(8);
      for (let i = 1; i <= n; i++) sqls.push(`INSERT INTO ${t} VALUES (${i}, ${1 + this.int(ref)}, ${this.doc()})`);
    }
    return sqls;
  }

  /** 行によって誤りになる条件。 */
  risky(t: string): string {
    const c = this.int(4);
    return this.pick([
      `json_extract(${t}.j, '$.x') = ${c}`,
      `json_extract(${t}.j, '$.x') >= ${c}`,
      `${t}.j ->> '$.x' IS NOT NULL`,
      `json_type(${t}.j) = 'object'`,
      `json_extract(${t}.j, '$.x') IN (0, 1, ${c})`,
      `abs(${t}.n) < 3`,
      `lower(json_extract(${t}.j, '$.x')) <> 'q'`,
    ]);
  }
  /** 誤りにならない条件。どれかは、JSON でない行を落とす。 */
  guard(t: string, sub: boolean): string {
    const c = 1 + this.int(8);
    return this.pick([
      `${t}.k = 'json'`,
      `${t}.k = 'json'`,
      `json_valid(${t}.j)`,
      `json_valid(${t}.j)`,
      `${t}.id <= ${c}`,
      `${t}.id = ${c}`,
      `${t}.k IS NOT NULL`,
      `${t}.n > 0`,
      ...(sub ? [`${t}.id IN (SELECT id FROM g)`, `EXISTS (SELECT 1 FROM g WHERE g.id = ${t}.id)`, `${t}.id < (SELECT max(id) FROM g)`] : []),
    ]);
  }
  term(t: string, sub: boolean): string {
    const r = this.risky(t);
    const g = this.guard(t, sub);
    if (this.chance(0.2)) return g;
    return this.pick([
      () => r,
      () => r,
      () => r,
      () => `CASE WHEN ${g} THEN ${r} END`,
      () => `CASE WHEN ${g} THEN ${r} ELSE ${t}.id > 2 END`,
      () => `iif(${g}, ${r}, 0)`,
      () => `(${g} AND ${r} OR +${t}.id = 3)`,
      () => `coalesce(nullif(${t}.id, 2), ${r})`,
      () => `NOT (${r})`,
    ])();
  }
  /** 表 ts の上の AND。守る条件を先に書いた組が多い。 */
  where(ts: readonly string[], sub = false, max = 4): string {
    return this.terms(ts, sub, max).join(" AND ");
  }
  terms(ts: readonly string[], sub: boolean, max: number): string[] {
    const out: string[] = [];
    for (let i = 1 + this.int(max); i > 0; i--) {
      const t = this.pick(ts);
      if (this.chance(0.4)) {
        out.push(this.guard(this.pick(ts), sub), this.risky(t));
      } else out.push(this.term(t, sub));
    }
    // SQLite は rowid の条件を、どこに書かれていても行を引くのに使い、他の項より先に見る。D∞ は書かれた順に見るので、先に書いておく
    // (既知の違い。docs/overview.md)。
    const seeks = (c: string) => Number(/^\w\.id (=|<=?|IN) /.test(c));
    // SQLite は、同じ項が 2 つあると先のほうを消すので、守りの順が変わる。1 つずつにする。
    // `t.id = 6` があると、SQLite はその値を `t.id <= 1` にも代入し、偽になれば何も読まない。一緒には置かない。
    const pinned = (c: string) => /^\w\.id <=/.test(c) && out.some((x) => x.startsWith(`${c[0]}.id = `));
    return [...new Set(out)].filter((c) => !pinned(c)).sort((x, y) => seeks(y) - seeks(x));
  }
  limit(): string {
    return `LIMIT ${1 + this.int(4)}${this.chance(0.3) ? ` OFFSET ${this.int(3)}` : ""}`;
  }
  column(t: string): string {
    return this.pick([`json_extract(${t}.j, '$.x')`, `${t}.j ->> '$.x'`, `abs(${t}.n)`, `iif(json_valid(${t}.j), json_extract(${t}.j, '$.y[0]'), ${t}.n)`, `${t}.k`]);
  }
}

/** 誤りになりうる式を比べる結合の条件と、その式を表の全ての行に掛ける文 (鍵は、表の全ての行について先に計算することがある)。 */
const KEYS: readonly (readonly [string, ...string[]])[] = [
  ["b.id = json_extract(a.j, '$.ref')", "SELECT json_extract(j, '$.ref') FROM a"],
  ["json_extract(b.j, '$.ref') = a.id", "SELECT json_extract(j, '$.ref') FROM b"],
  ["json_extract(b.j, '$.x') = json_extract(a.j, '$.x')", "SELECT json_extract(j, '$.x') FROM a", "SELECT json_extract(j, '$.x') FROM b"],
  ["b.id = abs(a.n)", "SELECT abs(n) FROM a"],
];

/** 文の形ごとの生成器。 */
const SHAPES: Record<string, (g: Gen, w: World) => ReturnType<World["check"]>> = {
  "1 つの表": (g, w) => {
    const terms = g.terms(["a"], false, 4);
    return w.check(`SELECT a.id FROM a WHERE ${terms.join(" AND ")}`, { terms });
  },
  "1 つの表と副問い合わせの守り": (g, w) => w.check(`SELECT a.id FROM a WHERE ${g.where(["a"], true)}`),
  "結合": (g, w) => {
    const on = g.chance(0.5) ? "b.a_id = a.id" : "b.id = a.ref";
    const where = g.where(["a", "b"], g.chance(0.3));
    const extra = g.chance(0.3) ? ` AND ${g.term(g.pick(["a", "b"]), false)}` : "";
    const q = (from: string) => `SELECT a.id, b.id FROM ${from} ON ${on}${extra} WHERE ${where}`;
    return w.check(q("a JOIN b"), { orders: [q("a CROSS JOIN b"), q("b CROSS JOIN a")] });
  },
  "3 つの表の結合": (g, w) => {
    const [ab, bc] = ["b.a_id = a.id", "c.b_id = b.id"];
    const where = g.where(["a", "b", "c"]);
    const extra = g.chance(0.3) ? ` AND ${g.term(g.pick(["a", "b"]), false)}` : "";
    const all = (from: string) => `SELECT a.id, b.id, c.id FROM ${from} WHERE ${ab}${extra} AND ${bc} AND ${where}`;
    const perms = ["a CROSS JOIN b CROSS JOIN c", "b CROSS JOIN a CROSS JOIN c", "b CROSS JOIN c CROSS JOIN a", "c CROSS JOIN b CROSS JOIN a"];
    return w.check(`SELECT a.id, b.id, c.id FROM a JOIN b ON ${ab}${extra} JOIN c ON ${bc} WHERE ${where}`, { orders: perms.map(all) });
  },
  "結合の鍵": (g, w) => {
    const [on, ...keys] = g.pick(KEYS);
    const terms = [g.where(["a", "b"], g.chance(0.3), 2), on].sort(() => (g.chance(0.5) ? 1 : -1));
    const q = (from: string) => `SELECT a.id, b.id FROM ${from} WHERE ${terms.join(" AND ")}`;
    return w.check(q("a, b"), { orders: [q("a CROSS JOIN b"), q("b CROSS JOIN a")], parts: keys });
  },
  // 右の列が NULL なら落ちる WHERE があると、SQLite は INNER JOIN とみなし、b から読んだり、ON より WHERE を先に見たりする。LEFT JOIN の
  // ままなら (WHERE を ifnull で包む) 誤りになる文は比べない。
  "LEFT JOIN": (g, w) => {
    const [on, where] = [g.where([g.pick(["a", "b"])], false, 2), g.where(["a", g.pick(["a", "b"])], false, 2)];
    const q = (join: string, last = where) => `SELECT a.id, b.id FROM a ${join} JOIN b ON b.a_id = a.id AND ${on} WHERE ${last}`;
    return w.check(q("LEFT"), { parts: [q("CROSS")], orders: [q("LEFT", `ifnull((${where}), 0)`)] });
  },
  "導出表の結合": (g, w) => {
    const inner = g.where(["b"], false, 2);
    const where = g.where(["a", "d"], false, 2);
    const q = (join: string) => `SELECT a.id, d.id FROM ${join} WHERE d.a_id = a.id AND ${where}`;
    const d = `(SELECT b.id, b.a_id, b.k, b.j, b.n FROM b WHERE ${inner}) AS d`;
    // SQLite は導出表を外へ開き、外の条件を先に見る。開かせず (LIMIT)、中の条件を先に見ると誤りになる文は比べない。
    const alone = d.replace(") AS d", " LIMIT -1) AS d");
    return w.check(q(`a, ${d}`), { orders: [q(`a CROSS JOIN ${d}`), q(`${d} CROSS JOIN a`), q(`a, ${alone}`)] });
  },
  "EXISTS と IN": (g, w) => {
    const inner = g.where(["b"], false, 2);
    const sub = g.pick([
      `EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id AND ${inner})`,
      `EXISTS (SELECT 1 FROM b WHERE ${inner} AND b.a_id = a.id)`,
      `NOT EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id AND ${inner})`,
      `a.ref IN (SELECT b.id FROM b WHERE b.a_id = a.id AND ${inner})`,
      `a.id IN (SELECT b.a_id FROM b WHERE ${inner})`,
    ]);
    const outer = g.where(["a"], false, 2);
    return w.check(`SELECT a.id FROM a WHERE ${g.chance(0.6) ? `${outer} AND ${sub}` : `${sub} AND ${outer}`}`, {
      parts: [`SELECT a.id FROM a WHERE ${outer}`, `SELECT b.id FROM b WHERE ${inner}`],
    });
  },
  "SELECT の列の副問い合わせ": (g, w) => {
    const value = g.pick(["count(*)", "max(b.id + 0)", "total(b.n)", "max(json_extract(b.j, '$.x'))"]);
    const [inner, outer] = [g.where(["b"], false, 2), g.where(["a"], false, 2)];
    return w.check(`SELECT a.id, (SELECT ${value} FROM b WHERE b.a_id = a.id AND ${inner}) FROM a WHERE ${outer}`, {
      parts: [`SELECT a.id FROM a WHERE ${outer}`, `SELECT ${value} FROM b WHERE ${inner}`],
    });
  },
  // 関数の行に依らない条件は、文書を開く前に決まる。
  "表値関数の守り": (g, w) => {
    const doc = g.pick(["'not json {'", "'x'", "'[1,2,3]'", "'{\"x\":2}'", "NULL"]);
    const own = g.pick([`json_valid(${doc})`, `${doc} IS NOT NULL AND json_valid(${doc})`, "1 = 0", "e.value > 1"]);
    const where = g.where(["a"], g.chance(0.3), 2);
    const inA = `json_valid(a.j) AND ${g.pick(["1", "e.value > 0", "a.k = 'json'", g.term("a", false)])}`;
    return g.pick([
      () => w.check(`SELECT e.value FROM json_each(${doc}) AS e WHERE ${own}`),
      () => w.check(`SELECT a.id, e.key, e.value FROM a, json_each(a.j) AS e WHERE ${where} AND e.value IS NOT NULL`),
      () => w.check(`SELECT a.id, e.key FROM a JOIN json_tree(a.j) AS e ON ${inA}`),
      () => w.check(`SELECT a.id, (SELECT count(*) FROM json_each(a.j) AS e WHERE ${inA}) FROM a`),
      () => w.check(`SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM json_each(a.j) AS e WHERE ${inA}) AND a.id > 1`),
    ])();
  },
  "ORDER BY と LIMIT": (g, w) => {
    const order = g.pick(["a.id", "a.id DESC", "a.k, a.id", "a.ref, a.id", "a.ref DESC, a.id DESC", "lower(a.k), a.id"]);
    return w.check(`SELECT a.id, ${g.column("a")}, ${g.column("a")} FROM a${g.chance(0.6) ? ` WHERE ${g.where(["a"], false, 2)}` : ""} ORDER BY ${order} ${g.limit()}`, { rows: "ordered", limited: true });
  },
  // 列も条件も索引の項目 (ref, n, 主キー) だけで足りる。項目を索引の順に読んで途中で止まる計画になる。
  "索引だけで答える ORDER BY と LIMIT": (g, w) => {
    const c = g.int(6);
    const value = () => g.pick(["a.id", "a.n", "a.ref", "abs(a.n)", "abs(a.n)", "abs(a.n) + a.ref", "a.n + 1"]);
    const where = g.pick(["", "", `a.ref > ${c}`, `a.ref = ${c}`, "a.n > -5", "a.n IS NOT NULL", "abs(a.n) < 3", `a.ref > ${c} AND abs(a.n) < 9`]);
    const order = g.pick(["a.n", "a.n DESC", "a.n, a.id", "a.n DESC, a.id DESC", "a.n DESC, a.n + 1", "a.n DESC, abs(a.n)", "a.ref, a.n DESC", "a.ref DESC, a.n DESC, a.id DESC", "a.ref, abs(a.n)", "a.ref, a.id"]);
    // 並びが行を 1 つに決めなければ、どの行が返るかは SQLite でも計画で変わる。
    return w.check(`SELECT ${value()}, ${value()} FROM a${where && ` WHERE ${where}`} ORDER BY ${order} ${g.limit()}`, { rows: order.includes("a.id") ? "ordered" : "skip", limited: true });
  },
  "結合の ORDER BY と LIMIT": (g, w) => {
    const q = (from: string, tail: string) => `SELECT a.id, b.id, ${g2} FROM ${from} ON b.a_id = a.id WHERE ${where} ORDER BY ${tail}`;
    const g2 = `${g.column("a")}, ${g.column("b")}`;
    const where = g.where(["a", "b"], false, 2);
    const tail = `${g.pick(["a.id, b.id", "b.id", "b.k, b.id", "a.k DESC, b.id DESC"])} ${g.limit()}`;
    return w.check(q("a JOIN b", tail), { rows: "ordered", limited: true, orders: [q("a CROSS JOIN b", tail), q("b CROSS JOIN a", tail)] });
  },
  "順の決まらない LIMIT": (g, w) =>
    // LIMIT で止まる文も、どの Region 数でも同じように答えるか誤りにする。
    w.check(
      g.pick([
        `SELECT a.id, ${g.column("a")} FROM a WHERE ${g.where(["a"], false, 2)} ${g.limit()}`,
        `SELECT DISTINCT ${g.column("a")} FROM a ${g.limit()}`,
        `SELECT a.id, b.id FROM a JOIN b ON ${g.pick(KEYS)[0]} ${g.limit()}`,
        `SELECT a.id, b.id FROM a ${g.pick(["JOIN", "LEFT JOIN"])} b ON b.a_id = a.id AND ${g.where(["a", "b"], false, 2)} ${g.limit()}`,
        `SELECT a.id, b.id FROM a ${g.pick(["JOIN", "LEFT JOIN"])} b ON b.id > a.id AND ${g.where(["a", "b"], false, 2)} ${g.limit()}`,
        `SELECT a.id, e.value FROM a, json_each(a.j) AS e ${g.limit()}`,
        `SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id AND ${g.where(["a", "b"], false, 1)}) ${g.limit()}`,
        `SELECT a.id, (SELECT max(json_extract(b.j, '$.x')) FROM b WHERE b.a_id = a.id) FROM a ${g.limit()}`,
        `SELECT a.id, ${g.column("b")} FROM a JOIN b ON b.a_id = a.id WHERE ${g.where(["a", "b"], false, 1)} ${g.limit()}`,
        `SELECT a.id, ${g.column("a")} FROM a UNION ALL SELECT b.id, ${g.column("b")} FROM b ${g.limit()}`,
      ]),
      { rows: "skip", limited: true },
    ),
  "CHECK・式の索引・生成列のある表への書込": async (g, w) => {
    const n = w.nextTable++;
    const t = `w${n}`;
    // どの式でも、AND と OR の項が偽でも、もう一方の誤りを飲んではならない。
    const e = () => {
      const [r, q] = [g.risky(t), g.guard(t, false)].map((x) => x.replaceAll(`${t}.`, ""));
      return g.pick([r!, `${r} AND ${q}`, `${q} AND ${r}`, `${r} OR ${q}`, `CASE WHEN ${r} AND ${q} THEN 0 ELSE 1 END`, `iif(${r} AND ${q}, 0, 1)`]);
    };
    const cols = "id INTEGER PRIMARY KEY, ref INTEGER, k TEXT, j TEXT, n INTEGER";
    const kind = g.int(4);
    const ddl = [
      `CREATE TABLE ${t} (${cols}${kind === 0 ? `, CHECK (${e()})` : kind === 1 ? `, v AS (${e()}) STORED` : ""})`,
      ...(kind === 2 ? [`CREATE INDEX ${t}_x ON ${t} (${e()})`] : kind === 3 ? [`CREATE INDEX ${t}_p ON ${t} (k) WHERE ${e()}`] : []),
    ];
    for (const sql of ddl) {
      for (const o of w.oracles) o.run(sql);
      for (const { engine } of w.engines) await engine.run(sql);
    }
    const seen = { failed: true, mixed: false };
    const add = (r: { failed: boolean; mixed: boolean }) => ((seen.failed &&= r.failed), (seen.mixed ||= r.mixed));
    const into = `INSERT INTO ${t} (id, ref, k, j, n)`;
    for (let i = 0; i < 4; i++) add(await w.write(`${into} VALUES (${100 + i}, 1, ${g.doc()})`, t));
    // どの行も SELECT が全部読む。LIMIT と OFFSET が落とす行も、WHERE では誤りになる。
    const cut = g.chance(0.7) ? ` ${g.limit()}` : "";
    add(await w.write(`${into} SELECT id, ref, k, j, n FROM a WHERE ${unindexed(asWritten(g.where(["a"], false, 2)))} ORDER BY ${g.pick(["a.id", "+a.n, a.id"])}${cut}`, t, cut !== ""));
    for (const { engine } of w.engines) await engine.run(`DROP TABLE ${t}`);
    for (const o of w.oracles) o.run(`DROP TABLE ${t}`);
    return seen;
  },
  // 既にある行について式の索引を作る。誤りになる行があれば、作れない。
  "式の索引を作る": async (g, w) => {
    const name = `x${w.nextTable++}`;
    const e = `CASE WHEN ${g.risky("a")} AND ${g.guard("a", false)} THEN 0 ELSE 1 END`.replaceAll("a.", "");
    const r = await w.write(`CREATE INDEX ${name} ON a (${e})`, "a");
    if (!r.failed) {
      for (const { engine } of w.engines) await engine.run(`DROP INDEX ${name}`);
      for (const o of w.oracles) o.run(`DROP INDEX ${name}`);
    }
    return r;
  },
  "集約": (g, w) => {
    const terms = g.terms(["a"], false, 2);
    // 集約の引数は、WHERE を通った行にだけ掛かる。
    return w.check(`SELECT a.k, count(*), max(json_extract(a.j, '$.x')) FROM a WHERE ${terms.join(" AND ")} GROUP BY a.k`);
  },
};

/** 1 巡に何度も試す形。索引の境目と誤りの行と LIMIT が重なった文でだけ、D∞ の誤りが見える。 */
const TIMES: Record<string, number> = { "索引だけで答える ORDER BY と LIMIT": 10 };

describe("誤りは、式に届いた行についてだけ出る", () => {
  it.each(SEEDS)("seed %i", async (seed) => {
    const g = new Gen(new SeededRng(seed));
    const w = new World(seed);
    const seen = { failed: 0, mixed: 0, all: 0 };
    const wrong: string[] = [];
    try {
      await w.setup(g.tables());
      // 1 つの形だけを多く回すときは ONLY と ROUNDS を渡す。
      const shapes = Object.entries(SHAPES).filter(([name]) => name.includes(process.env.ONLY ?? ""));
      for (let round = 0; round < Number(process.env.ROUNDS ?? 6); round++)
        for (const [name, shape] of shapes)
          for (let time = 0; time < (TIMES[name] ?? 1); time++) {
            const r = await shape(g, w).catch((e: Error) => void wrong.push(`${name}: ${e.message}`));
            if (time > 0) continue;
            seen.all++;
            if (r?.failed) seen.failed++;
            if (r?.mixed) seen.mixed++;
          }
      expect(wrong, wrong.join("\n\n")).toEqual([]);
      // 誤りになる文とならない文の両方が出ていなければ、何も確かめていない。
      expect(seen.failed).toBeLessThan(seen.all * 0.8);
      expect(seen.failed + seen.mixed).toBeGreaterThan(seen.all * 0.1);
    } finally {
      w.close();
    }
  });
});

describe("決まった形", () => {
  const SETUP = [
    "CREATE TABLE a (id INTEGER PRIMARY KEY, kind TEXT, j TEXT)",
    "CREATE TABLE b (id INTEGER PRIMARY KEY, a_id INTEGER, payload TEXT)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE log (m_id INTEGER, ref)",
    "CREATE INDEX b_a ON b (a_id)",
    "INSERT INTO a VALUES (1, 'json', '{\"x\":1}'), (2, 'text', 'plain'), (3, 'json', '[1,2]')",
    "INSERT INTO b VALUES (1, 1, '{\"x\":1}'), (2, 2, 'not json'), (3, 3, NULL)",
  ];
  // 「最適化なし」は試験用の素朴な計画で、守りを表値関数や結合の手前へ移す処理も通らない。だから比べる相手に入れない。
  const world = (seed: number) => {
    const w = new DiffWorld(seed);
    w.engines.splice(w.engines.findIndex((e) => e.name === "最適化なし"), 1);
    return w;
  };
  const BAD = [{ tag: "text", value: "not json" }] as const;

  it("引き金の本体と、パラメータの表値関数を、守りが止める", async () => {
    const w = world(21);
    try {
      await w.checkAll([
        ...SETUP,
        "CREATE TRIGGER a_refs AFTER INSERT ON a BEGIN INSERT INTO log SELECT new.id, value FROM json_each(new.j) WHERE json_valid(new.j); END",
      ]);
      // 引き金の変更まで数える total_changes とは変更行数が合わないので、check を通さずに書く。
      const insert = "INSERT INTO a VALUES (4, 'json', '[7,8]'), (5, 'text', 'not json'), (6, 'text', NULL)";
      w.oracle.run(insert);
      for (const { engine } of w.engines) await engine.run(insert);
      expect((await w.check("SELECT m_id, ref FROM log ORDER BY m_id, ref"))!.rows).toHaveLength(2);
      await w.check("SELECT value FROM json_each(?1) WHERE json_valid(?1)", BAD);
      // 守りがなければ、どちらも誤り。
      expect(await w.check("SELECT value FROM json_each(?1)", BAD)).toBeNull();
    } finally {
      w.close();
    }
  });

  it("同じトランザクションで書いた行にも同じ規則が掛かる", async () => {
    const w = world(22);
    // CROSS JOIN は、SQLite が a を先に読むように順を決める。b が先なら、SQLite も a の守りを見る前に誤りになる。
    const guarded = "SELECT b.id FROM a CROSS JOIN b ON b.a_id = a.id WHERE a.kind = 'json' AND json_extract(b.payload, '$.x') = 1 ORDER BY b.id";
    try {
      await w.checkAll([...SETUP, "BEGIN", "INSERT INTO b VALUES (4, 2, 'broken'), (5, 1, '{\"x\":1}')", guarded]);
      await w.check("INSERT INTO b VALUES (6, 3, 'broken')");
      expect(await w.check(guarded)).toBeNull();
      await w.checkAll(["ROLLBACK", guarded]);
    } finally {
      w.close();
    }
  });

  it("AND や CASE の中の誤りも、書く行では飲まない。OFFSET が飛ばす行の WHERE の誤りも出す", async () => {
    const w = world(25);
    try {
      await w.checkAll([
        "CREATE TABLE u (id INT, j TEXT, CHECK (CASE WHEN json_extract(j, '$') AND id > 1 THEN 0 ELSE 1 END))",
        "CREATE TABLE s (id INTEGER PRIMARY KEY, j TEXT)",
        "CREATE TABLE dst (id INT)",
        "INSERT INTO s VALUES (1, 'bad'), (2, '1'), (3, '1')",
      ]);
      expect(await w.check("INSERT INTO u VALUES (1, 'bad')")).toBeNull();
      expect(await w.check("CREATE INDEX s_x ON s (CASE WHEN json_extract(j, '$') AND id > 1 THEN 0 ELSE 1 END)")).toBeNull();
      expect(await w.check("INSERT INTO dst SELECT id FROM s WHERE json_extract(j, '$') ORDER BY id LIMIT 1 OFFSET 1")).toBeNull();
      await w.checkAll(["SELECT * FROM u", "SELECT * FROM dst"]);
    } finally {
      w.close();
    }
  });

  it("式の索引は、式が誤りになる行の書込を拒む", async () => {
    const w = world(23);
    try {
      await w.checkAll([...SETUP, "CREATE INDEX t_x ON t (json_extract(v, '$.x'))", "INSERT INTO t VALUES (1, '{\"x\":1}')"]);
      expect(await w.check("INSERT INTO t VALUES (2, 'broken')")).toBeNull();
      await w.check("SELECT id FROM t WHERE json_extract(v, '$.x') = 1");
    } finally {
      w.close();
    }
  });

  it("誤りになりうる条件があっても、結合は索引で引き、読む行は表の大きさに比例しない", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 24, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    try {
      const e = new SqlEngine(c.client);
      for (const sql of SETUP.slice(0, 5)) await e.run(sql);
      for (const [table, row] of [["a", (k: number) => `(${k}, 'json', '{}')`], ["b", (k: number) => `(${k}, ${k}, '${k === 7 ? '{"x":1}' : "broken"}')`]] as const)
        await e.run(`INSERT INTO ${table} VALUES ${Array.from({ length: 500 }, (_, k) => row(k)).join(", ")}`);
      probe.reset();
      const r = await e.run("SELECT b.id FROM a JOIN b ON b.a_id = a.id WHERE a.id = 7 AND a.kind = 'json' AND json_extract(b.payload, '$.x') = 1");
      expect(r.rows).toEqual([[{ tag: "int", value: 7n }]]);
      expect(probe.accesses.reduce((n, x) => n + x.rows.length, 0)).toBeLessThanOrEqual(6);
    } finally {
      c.close();
    }
  });
});
