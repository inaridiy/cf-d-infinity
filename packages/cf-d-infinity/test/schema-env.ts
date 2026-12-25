// スキーマの読取と変更 (sqlite_master・PRAGMA・VIEW・ALTER TABLE) の差分試験の土台。node:sqlite を正解とし、4 Region に散らした
// SqlEngine 2 つ (最適化なし・あり) を同じ文で動かす。成功なら列の名前と値の型まで、失敗なら文言まで比べる。

import { expect } from "vitest";
import { SqlError, UnsupportedError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";

const NOW_MS = Date.UTC(2026, 0, 2, 3, 4, 5);
export type P = number | string | null;
const v = (x: P): SqlValue => (x === null ? null : typeof x === "number" ? sqlInt(BigInt(x)) : sqlText(x));

type Outcome = { readonly ok: OracleResult } | { readonly error: string; readonly cause: unknown };
const show = (o: Outcome) => ("ok" in o ? "ok" : `error: ${o.error}`);

export class SchemaEnv {
  readonly oracle = new SqliteOracle();
  readonly clients: readonly InMemTxnClient[];
  readonly engines: readonly (readonly [string, SqlEngine])[];
  constructor(seed: number) {
    this.clients = [0, 1].map((i) => new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed + i, 4), maxBatchRows: 3 }));
    this.engines = [
      ["off", new SqlEngine(this.clients[0]!, { disableOptimizations: true, nowMs: () => NOW_MS })],
      ["on", new SqlEngine(this.clients[1]!, { nowMs: () => NOW_MS })],
    ];
  }

  private async outcomes(sql: string, params: readonly P[]): Promise<readonly (readonly [string, Outcome])[]> {
    const run = async (f: () => OracleResult | Promise<OracleResult>): Promise<Outcome> => {
      try {
        return { ok: await f() };
      } catch (e) {
        return { error: (e as Error).message, cause: e };
      }
    };
    const out: [string, Outcome][] = [["sqlite", await run(() => this.oracle.run(sql, params.map(v)))]];
    for (const [label, e] of this.engines) out.push([label, await run(() => e.run(sql, params.map(v)))]);
    return out;
  }

  /** 同じ文を全てで動かし、食い違いを文字列で返す。一致なら null。両方が失敗したときは文言も比べる。 */
  async diff(sql: string, params: readonly P[] = []): Promise<string | null> {
    const [[, expected], ...actuals] = await this.outcomes(sql, params) as [[string, Outcome], ...[string, Outcome][]];
    const sortMode = /ORDER BY[^)]*$/i.test(sql) ? "nosort" : "rowsort";
    // SQLite の ALTER TABLE ADD COLUMN は、内部で動かす検査の問い合わせの列の名前を漏らす。
    const checkColumnNames = !/^ALTER/i.test(sql);
    const out: string[] = [];
    for (const [label, actual] of actuals) {
      if ("ok" in expected && "ok" in actual) {
        const cmp = compareStrictResults(expected.ok, actual.ok, { sortMode, checkColumnNames });
        if (!cmp.ok) out.push(`[${label}] ${cmp.diff}`);
      } else if (show(expected) !== show(actual)) out.push(`[${label}] ${show(actual)}  (sqlite: ${show(expected)})`);
    }
    return out.length === 0 ? null : `${sql}\n    ${out.join("\n    ")}`;
  }

  /** 最適化なしとありの答えだけを比べる (SQLite の答えが SQLite 自身の最適化で変わる問い合わせに使う)。 */
  async disagree(sql: string): Promise<string | null> {
    const [, off, on] = (await this.outcomes(sql, [])).map(([, o]) => o);
    if ("ok" in off! && "ok" in on!) {
      const cmp = compareStrictResults(off.ok, on.ok, { sortMode: "rowsort", checkColumnNames: true });
      return cmp.ok ? null : `${sql}\n    ${cmp.diff}`;
    }
    return show(off!) === show(on!) ? null : `${sql}\n    ${show(off!)} / ${show(on!)}`;
  }

  /** 全ての文が SQLite と一致することを確かめる。 */
  async same(...cases: readonly (string | readonly [string, readonly P[]])[]): Promise<void> {
    const failures: string[] = [];
    for (const c of cases) {
      const d = typeof c === "string" ? await this.diff(c) : await this.diff(c[0], c[1]);
      if (d) failures.push(d);
    }
    expect(failures).toEqual([]);
  }

  /** SQLite では通る文を、D∞ がどの配置でも形で断ることを確かめる。 */
  async refused(pattern: RegExp, ...sqls: readonly string[]): Promise<void> {
    for (const sql of sqls)
      for (const [label, e] of this.engines) {
        const error: unknown = await e.run(sql).then(() => undefined, (x) => x);
        expect(error, `[${label}] ${sql}`).toBeInstanceOf(UnsupportedError);
        expect((error as Error).message, `[${label}] ${sql}`).toMatch(pattern);
      }
  }

  /** D∞ だけで動かす (SQLite と答えの違う文に使う)。 */
  async dinf(sql: string): Promise<OracleResult[]> {
    const out: OracleResult[] = [];
    for (const [, e] of this.engines) out.push(await e.run(sql));
    return out;
  }

  close(): void {
    this.oracle.close();
  }
}

export async function withEnv(seed: number, f: (env: SchemaEnv) => Promise<void>): Promise<void> {
  const env = new SchemaEnv(seed);
  try {
    await f(env);
  } finally {
    env.close();
  }
}

export { SqlError, UnsupportedError };
