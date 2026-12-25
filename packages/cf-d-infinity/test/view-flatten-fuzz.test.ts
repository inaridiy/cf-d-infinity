// 導出表と VIEW を溶かす最適化 (flatten.ts) と、集約・複合の下への述語の押し下げを、乱数で作った VIEW と問い合わせで調べる。
// 溶かさない実行 (disableOptimizations) と SQLite の両方を正解にする。親和性・照合の違う列、NULL を作る LEFT JOIN、式の列、
// 定数の列、相関副問い合わせを混ぜる。
//
// 親和性の違う腕を UNION ALL でつないだ列の比較は、SQLite では答えが SQLite 自身の最適化で変わる (腕を外側に溶かすと、腕の列の
// 親和性で比べる)。偶数の seed はそういう腕を作り、溶かす前後だけを比べる。奇数の seed は腕の列をそろえ、SQLite とも比べる。
// seed は VIEW_SEEDS=1,2,... で差し替えられる。

import { expect, it } from "vitest";
import { withEnv } from "./schema-env";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.VIEW_SEEDS?.split(",").map(Number) ?? Array.from({ length: 24 }, (_, i) => i + 1);
const QUERIES = 40;

class Gen {
  constructor(private readonly rng: SeededRng) {}
  int = (n: number) => Math.floor(this.rng.nextFloat() * n);
  pick = <T>(xs: readonly T[]): T => xs[this.int(xs.length)]!;
  chance = (p: number) => this.rng.nextFloat() < p;

  /** 比べる相手。型も照合も混ぜる。 */
  value = () => this.pick(["1", "2", "'2'", "'a'", "'A'", "'b '", "NULL", "2.0", "'10'", "x'61'", "-1"]);
  scalar(cols: readonly string[]): string {
    const c = () => this.pick(cols);
    return this.pick([c, c, c, () => `${c()} + 1`, () => `coalesce(${c()}, 'nil')`, () => `${c()} || '!'`, () => `typeof(${c()})`, () => this.value(), () => `CASE WHEN ${c()} > 1 THEN ${c()} ELSE 0 END`, () => `CAST(${c()} AS TEXT)`, () => `${c()} COLLATE NOCASE`])();
  }
  predicate(cols: readonly string[], sub?: () => string): string {
    const c = () => this.pick(cols);
    const base = this.pick([
      () => `${c()} ${this.pick(["=", "<", ">=", "<>", "IS", "IS NOT"])} ${this.chance(0.6) ? this.value() : c()}`,
      () => `${c()} IN (${this.value()}, ${this.value()})`,
      () => `${c()} IS ${this.pick(["", "NOT "])}NULL`,
      () => `${this.scalar(cols)} = ${this.value()}`,
      () => `${c()} BETWEEN ${this.value()} AND ${this.value()}`,
      ...(sub ? [sub] : []),
    ])();
    return this.chance(0.25) ? `(${base} ${this.pick(["AND", "OR"])} ${this.predicate(cols)})` : base;
  }
}

const TABLES: Record<string, string[]> = { t: ["a", "b", "c", "id"], u: ["a", "d", "id"] };

/** 列 x0, x1, ... を出す問い合わせ。 */
function select(g: Gen, sources: Record<string, string[]>, width: number, mixed: boolean): string {
  const names = Object.keys(sources);
  const from = (alias: string) => {
    const name = g.pick(names);
    return { sql: `${name} AS ${alias}`, cols: sources[name]!.map((c) => `${alias}.${c}`) };
  };
  const list = (cols: readonly string[]) => Array.from({ length: width }, (_, i) => `${g.scalar(cols)} AS x${i}`).join(", ");
  const p = from("p");
  const where = (cols: readonly string[]) =>
    g.chance(0.6) ? ` WHERE ${g.predicate(cols, () => { const s = from("s"); return `${g.pick(["", "NOT "])}EXISTS (SELECT 1 FROM ${s.sql} WHERE ${g.pick(s.cols)} = ${g.pick(cols)})`; })}` : "";
  const shape = g.int(10);
  if (shape < 4) return `SELECT ${list(p.cols)} FROM ${p.sql}${where(p.cols)}`;
  if (shape < 7) {
    const q = from("q");
    const cols = [...p.cols, ...q.cols];
    return `SELECT ${list(cols)} FROM ${p.sql} ${g.pick(["JOIN", "LEFT JOIN"])} ${q.sql} ON ${g.pick(p.cols)} = ${g.pick(q.cols)}${g.chance(0.3) ? ` AND ${g.predicate(cols)}` : ""}${where(cols)}`;
  }
  if (shape < 8) {
    const key = g.pick(p.cols.filter((c) => !/\.(b|x\d)$/.test(c)).concat(p.cols[0]!));
    return `SELECT ${Array.from({ length: width }, (_, i) => `${i === 0 ? `typeof(${key})` : i === 1 ? "count(*)" : `max(${g.pick(p.cols)})`} AS x${i}`).join(", ")} FROM ${p.sql}${where(p.cols)} GROUP BY typeof(${key})`;
  }
  if (!mixed) {
    const columns = list(p.cols);
    return `SELECT ${columns}, 'l' AS tag FROM ${p.sql}${where(p.cols)} UNION ALL SELECT ${columns}, 'r' FROM ${p.sql}${where(p.cols)}`;
  }
  const q = from("q");
  return `SELECT ${list(p.cols)} FROM ${p.sql}${where(p.cols)} UNION ALL SELECT ${list(q.cols)} FROM ${q.sql}${where(q.cols)}`;
}

it.each(SEEDS)("seed %i", (seed) =>
  withEnv(9500 + seed * 2, async (env) => {
    const g = new Gen(new SeededRng(seed));
    const mixed = seed % 2 === 0;
    const value = () => g.pick(["NULL", "1", "2", "10", "'2'", "'a'", "'A'", "'b'", "2.5", "x'61'"]);
    await env.same("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT COLLATE NOCASE, c)", "CREATE TABLE u(id INTEGER PRIMARY KEY, a TEXT, d NUMERIC)", "CREATE INDEX t_a ON t(a)", "CREATE INDEX t_b ON t(b)", "CREATE INDEX u_a ON u(a)");
    await env.same(...["t", "u"].map((t) => `INSERT INTO ${t} VALUES ${Array.from({ length: 9 }, (_, i) => `(${[i, ...TABLES[t]!.slice(1).map(value)].join(", ")})`).join(", ")}`));
    const sources: Record<string, string[]> = { ...TABLES };
    for (let i = 0; i < 5; i++) {
      const width = 2 + g.int(2);
      await env.same(`CREATE VIEW v${i} AS ${select(g, sources, width, mixed)}`);
      sources[`v${i}`] = Array.from({ length: width }, (_, k) => `x${k}`);
    }
    const failures: string[] = [];
    for (let i = 0; i < QUERIES; i++) {
      const sql = select(g, sources, 2, mixed);
      const d = mixed ? await env.disagree(sql) : await env.diff(sql);
      if (d) failures.push(d);
    }
    const views = env.oracle.run("SELECT sql FROM sqlite_master WHERE type = 'view'").rows.map((r) => (r[0] as { value: string }).value);
    expect(failures, views.join("\n")).toEqual([]);
  }),
);
