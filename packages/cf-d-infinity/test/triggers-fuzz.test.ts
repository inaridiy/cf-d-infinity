// 乱数で作った TRIGGER と DML の差分試験。順序・入れ子・制約の誤り・OR 句・UPSERT・RETURNING が重なる所を、SQLite と比べる。
//
// 文は、SQLite の答えが走査の道に依らない形だけを作る。複数の行に当たる WHERE は、id か索引のない列だけを見る。
// D∞ では失敗した INSERT も自動の rowid を使うので、続けて動かす文では id を必ず書き、log の id は比べない。
//
// seed は FUZZ_SEEDS=1,2,... で差し替えられる。

import { describe, expect, it } from "vitest";
import { withEnv, type SchemaEnv } from "./schema-env";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.FUZZ_SEEDS?.split(",").map(Number) ?? Array.from({ length: 24 }, (_, i) => i + 1);
const TABLES: Record<string, { readonly ddl: string; readonly columns: readonly string[]; readonly loose: readonly string[] }> = {
  // loose は、制約のない列。
  p: { ddl: "CREATE TABLE p(id INTEGER PRIMARY KEY, a, b UNIQUE, c INTEGER NOT NULL DEFAULT 3 CHECK (c < 50), g AS (a || '/' || c))", columns: ["a", "b", "c"], loose: ["a"] },
  q: { ddl: "CREATE TABLE q(id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b INTEGER, c REAL, UNIQUE (b, c))", columns: ["a", "b", "c"], loose: ["a"] },
  w: { ddl: "CREATE TABLE w(id TEXT, a, b, c, PRIMARY KEY (id)) WITHOUT ROWID", columns: ["a", "b", "c"], loose: ["a", "b", "c"] },
};
type TableName = keyof typeof TABLES;

class Gen {
  /** autoIds なら、INSERT の id を NULL にすることがある。 */
  constructor(private readonly rng: SeededRng, private readonly autoIds = false) {}
  private readonly names = Object.keys(TABLES) as TableName[];
  table = () => (this.autoIds && this.rng.bool(0.6) ? "q" : this.rng.pick(this.names));
  id = () => String(this.autoIds && this.rng.bool(0.5) ? this.rng.int(51, 54) : this.rng.int(1, 7));
  constant = () => this.rng.pick(["NULL", "1", "2", "3", "'x'", "'X'", "'7'", "2.5", "60", String(this.rng.int(0, 40))]);
  private row = (rows: readonly string[]) => `${this.rng.pick(rows)}.${this.rng.pick(["id", "a", "b", "c"])}`;
  /** 値の式。rows は、TRIGGER の本体から見える行。 */
  value(rows: readonly string[]): string {
    if (rows.length === 0 || this.rng.bool(0.3)) return this.constant();
    return this.rng.pick([() => this.row(rows), () => this.row(rows), () => `${this.row(rows)} + 1`, () => `coalesce(${this.row(rows)}, 5)`, () => `(SELECT count(*) FROM ${this.table()} WHERE a = ${this.row(rows)})`])();
  }
  private key(rows: readonly string[]): string {
    return rows.length > 0 && this.rng.bool(0.5) ? this.rng.pick([`${this.rng.pick(rows)}.id`, `${this.rng.pick(rows)}.id + 1`]) : this.id();
  }
  private where(rows: readonly string[]): string {
    return this.rng.pick([() => `id = ${this.key(rows)}`, () => `id = ${this.key(rows)}`, () => `id IN (${this.key(rows)}, ${this.key(rows)})`, () => `id > ${this.id()}`, () => `a = ${this.value(rows)}`, () => `a IS NOT ${this.value(rows)}`])();
  }
  private or = (): string => this.rng.pick(["", "", "", " OR IGNORE", " OR REPLACE", " OR ABORT"]);
  insert(rows: readonly string[]): string {
    const { rng } = this;
    const t = this.table();
    if (rng.bool(0.15)) {
      const from = this.table();
      return `INSERT${this.or()} INTO ${t}(id, a, b, c) SELECT id + ${rng.int(1, 4)}, a, b, c FROM ${from} WHERE ${this.where(rows)} ORDER BY id`;
    }
    const id = () => (this.autoIds && t !== "w" && rng.bool(0.7) ? "NULL" : this.key(rows));
    const row = () => `(${id()}, ${this.value(rows)}, ${this.value(rows)}, ${this.value(rows)})`;
    const values = Array.from({ length: rng.pick([1, 1, 2, 3]) }, row).join(", ");
    if (rng.bool(0.3)) {
      // SQLite の excluded.c は、親和性を掛ける前の値である。D∞ は掛けた後の値を見せるので、同じ列への代入だけを作る。
      const column = rng.pick(TABLES[t]!.columns);
      // DO UPDATE の式に副問い合わせがあると、D∞ は行を入れなくても自動の rowid を使う。
      const set = `${column} = ${rng.pick([`excluded.${column}`, `excluded.${column}`, `${t}.c + 1`, this.autoIds ? this.constant() : this.value(rows)])}`;
      return `INSERT INTO ${t}(id, a, b, c) VALUES ${values} ON CONFLICT${rng.pick(["(id)", ""])} DO ${rng.pick(["NOTHING", `UPDATE SET ${set}`, `UPDATE SET ${set}`])}`;
    }
    return `INSERT${this.or()} INTO ${t}(id, a, b, c) VALUES ${values}`;
  }
  update(rows: readonly string[]): string {
    const { rng } = this;
    const t = this.table();
    const one = rng.bool(0.5);
    // 制約のある列を複数の行で書き換えると、TRIGGER のない表では、先に見つかる誤りが走査の順で変わる。
    const columns = one ? TABLES[t]!.columns : TABLES[t]!.loose;
    const set = [rng.pick(columns), ...(rng.bool(0.3) ? [rng.pick(columns)] : [])].filter((c, i, all) => all.indexOf(c) === i);
    const where = one ? `id = ${this.key(rows)}` : this.where(rows);
    const move = one && !this.autoIds && rng.bool(0.4) ? [`${t === "w" ? "id" : rng.pick(["id", "rowid", "ROWID", "_rowid_"])} = ${this.key(rows)}`] : [];
    return `UPDATE${one ? this.or() : ""} ${t} SET ${[...move, ...set.map((c) => `${c} = ${rng.pick([this.value(rows), "a", "c"])}`)].join(", ")} WHERE ${where}`;
  }
  delete = (rows: readonly string[]) => `DELETE FROM ${this.table()} WHERE ${this.where(rows)}`;
  write(rows: readonly string[]): string {
    // いちばん大きい id の行が消えると、SQLite はその番号をもう 1 度使う。D∞ は使わない。
    if (this.autoIds) return this.rng.bool(0.7) ? this.insert(rows) : this.update(rows);
    return this.rng.pick([() => this.insert(rows), () => this.update(rows), () => this.update(rows), () => this.delete(rows)])();
  }
  trigger(name: string): string {
    const { rng } = this;
    const event = rng.pick(this.autoIds ? ["INSERT", "INSERT", "UPDATE"] : ["INSERT", "UPDATE", "DELETE"]);
    const rows = event === "INSERT" ? ["new"] : event === "DELETE" ? ["old"] : ["new", "old"];
    const of = event === "UPDATE" && rng.bool(0.6) ? ` OF ${rng.pick(["a", "b, c", "id", "id", "rowid", "a, _rowid_"])}` : "";
    const when = rng.bool(0.3) ? ` WHEN ${this.value(rows)} ${rng.pick(["=", "<", "IS NOT"])} ${this.value(rows)}` : "";
    const log = () => `INSERT INTO log(m) VALUES ('${name} ' || ${rows.map((r) => `quote(${r}.id) || quote(${r}.a) || quote(${r}.c)`).join(" || '>' || ")} || changes())`;
    const step = () =>
      rng.pick([log, log, () => this.write(rows), () => this.write(rows), () => `SELECT RAISE(${rng.pick(["IGNORE", `ABORT, '${name}'`])}) WHERE ${this.value(rows)} = ${this.value(rows)}`])();
    return `CREATE TRIGGER ${name} ${rng.pick(["BEFORE", "AFTER", "AFTER"])} ${event}${of} ON ${this.table()}${when} BEGIN ${[log(), ...Array.from({ length: rng.int(0, 3) }, step)].join("; ")}; END`;
  }
}

/** 動かした文を控えながら、結果と全ての表の中身を SQLite と比べる。 */
function runner(env: SchemaEnv) {
  const script: string[] = [];
  const look = async (sql: string) => {
    const d = await env.diff(sql);
    if (d) throw new Error(`${d}\n--- script\n${script.join(";\n")}`);
  };
  const run = async (sql: string) => {
    script.push(sql);
    await look(sql);
    for (const t of Object.keys(TABLES)) await look(`SELECT * FROM ${t} ORDER BY id`);
    await look("SELECT m FROM log ORDER BY n");
    await look("SELECT changes(), total_changes()");
  };
  const setup = async () => {
    for (const sql of [...Object.values(TABLES).map((t) => t.ddl), "CREATE TABLE log(n INTEGER PRIMARY KEY, m)"]) await look(sql);
  };
  return { run, setup, script };
}

describe("乱数で作った TRIGGER と DML は、SQLite と同じ結果になる", () => {
  it.each(SEEDS)("seed %i", (seed) =>
    withEnv(20_000 + seed * 2, async (env) => {
      const rng = new SeededRng(seed * 7919 + 1);
      const gen = new Gen(rng);
      const { run, setup, script } = runner(env);
      await setup();
      for (let i = 0; i < 6; i++) await run(gen.insert([]));
      const triggers = rng.int(1, 6);
      for (let i = 0; i < triggers; i++) await run(gen.trigger("t" + i));
      for (let i = 0; i < 25; i++) {
        if (rng.bool(0.08)) await run(rng.pick(["BEGIN", "COMMIT", "ROLLBACK"]));
        await run(gen.write([]) + (rng.bool(0.15) ? " RETURNING *" : ""));
      }
      expect(script.length).toBeGreaterThan(30);
    }));

  // 失敗した文と消した行の後では、自動の rowid が SQLite と違う。それが起きる前の 1 文だけを、作り直した表で比べる。
  it.each(SEEDS)("seed %i: 自動の rowid", async (seed) => {
    const rng = new SeededRng(seed * 104_729 + 3);
    for (let round = 0; round < 15; round++)
      await withEnv(40_000 + seed * 2, async (env) => {
        const gen = new Gen(rng, true);
        const { run, setup } = runner(env);
        await setup();
        await run(`INSERT INTO p(id, a, b, c) VALUES (1, 1, 1, 1), (50, 'x', 1000, 2)`);
        await run(`INSERT INTO q(id, a, b, c) VALUES (1, 1, 1, 1), (50, 'x', 1000, 2)`);
        for (let i = 0; i < 3; i++) await run(gen.trigger("t" + i));
        await run(gen.insert([]) + (rng.bool(0.2) ? " RETURNING *" : ""));
      });
  });
});
