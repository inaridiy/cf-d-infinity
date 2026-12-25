// FTS5 の差分検査の土台。同じ文を SQLite と D∞ に流し、値・型・変更行数・誤りの文面を比べる。
//
// D∞ は 1 Region と、行・語・文書長・統計の途中で切った多数の Region の 2 つを使い、問い合わせは最適化の有無でも比べる。

import { expect } from "vitest";
import { FTS_SUBKIND_DOCLEN, FTS_SUBKIND_POSTING, FTS_SUBKIND_STATS, encodeFtsStatsKey } from "../../src/codec/fts";
import { concatBytes, encodeDataSlotPrefix, encodeFtsHeader, encodeFtsTermBytes } from "../../src/codec/key";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { sqlInt, sqlReal, sqlText, type SqlValue } from "../../src/value";
import { SqliteOracle, formatStrictValue, type OracleResult } from "../oracle/sqlite-oracle";
import { spansFromCuts } from "./region-cuts";
import { SimCluster } from "./sim-cluster";
import type { StorageProbe } from "./storage-probe";

export type Param = SqlValue | string | number | bigint;
const toParam = (p: Param): SqlValue =>
  typeof p === "string" ? sqlText(p) : typeof p === "bigint" ? sqlInt(p) : typeof p === "number" ? (Number.isInteger(p) ? sqlInt(BigInt(p)) : sqlReal(p)) : p;

const utf8 = new TextEncoder();
/** 表 tableIds の行と索引を、それぞれの途中で切る。 */
export function ftsCuts(tableIds: readonly number[]): Uint8Array[] {
  return tableIds.flatMap((t) => [
    ...[0x4000, 0x8000, 0xc000].map((s) => encodeDataSlotPrefix(t, s)),
    encodeFtsHeader(t, FTS_SUBKIND_POSTING),
    ...["c", "m", "\u3000"].map((w) => concatBytes([encodeFtsHeader(t, FTS_SUBKIND_POSTING), encodeFtsTermBytes(utf8.encode(w), false)])),
    encodeFtsHeader(t, FTS_SUBKIND_DOCLEN),
    encodeFtsHeader(t, FTS_SUBKIND_STATS),
    encodeFtsStatsKey(t, 7),
  ]);
}

export type Outcome = { readonly rows: SqlValue[][]; readonly columns: string[] } | { readonly error: string; readonly thrown: unknown };

const near = (a: number, b: number): boolean => Object.is(a, b) || Math.abs(a - b) <= 1e-12 * Math.max(Math.abs(a), Math.abs(b), 1e-3);
const sameValue = (a: SqlValue, b: SqlValue): boolean =>
  // bm25 の対数は実装で最後の桁が違いうるので、REAL だけは相対誤差で比べる。
  a?.tag === "real" && b?.tag === "real" ? near(a.value, b.value) : formatStrictValue(a) === formatStrictValue(b);

export class Fts5Diff {
  readonly oracle = new SqliteOracle();
  readonly clusters: SimCluster<V2CoprocessorPlan>[];
  /** 1 Region と多数の Region。文を実行するのは、それぞれの最適化ありの側。 */
  readonly engines: SqlEngine[];

  constructor(opts: { readonly seed?: number; readonly tableIds?: readonly number[]; readonly probe?: StorageProbe } = {}) {
    const common = { seed: opts.seed ?? 1, coprocessorRunner: runV2Coprocessor, ...(opts.probe ? { storageProbe: opts.probe } : {}) };
    this.clusters = [
      new SimCluster<V2CoprocessorPlan>({ ...common, regions: 1 }),
      new SimCluster<V2CoprocessorPlan>({ ...common, regionSpans: spansFromCuts(ftsCuts(opts.tableIds ?? [1, 2])) }),
    ];
    this.engines = this.clusters.map((c) => new SqlEngine(c.client));
  }

  close(): void {
    this.oracle.close();
    for (const c of this.clusters) c.close();
  }

  private runOracle(sql: string, params: readonly SqlValue[]): Outcome {
    try {
      return this.oracle.run(sql, params);
    } catch (e) {
      return { error: (e as Error).message, thrown: e };
    }
  }
  private async runEngine(engine: SqlEngine, sql: string, params: readonly SqlValue[]): Promise<Outcome> {
    try {
      const r: OracleResult = await engine.run(sql, params);
      return { rows: r.rows, columns: r.columns };
    } catch (e) {
      return { error: (e as Error).message, thrown: e };
    }
  }

  /** 食い違いの説明。一致していれば undefined。 */
  static diff(expected: Outcome, actual: Outcome, ordered: boolean): string | undefined {
    if ("error" in expected || "error" in actual) {
      const show = (o: Outcome) => ("error" in o ? `誤り "${o.error}"` : `${o.rows.length} 行 ${JSON.stringify(o.rows.slice(0, 3).map((r) => r.map(formatStrictValue)))}`);
      return "error" in expected && "error" in actual && expected.error === actual.error
        ? undefined
        : `SQLite は ${show(expected)}、D∞ は ${show(actual)}`;
    }
    const sort = (rows: SqlValue[][]) => (ordered ? rows : [...rows].sort((a, b) => (JSON.stringify(a.map(formatStrictValue)) < JSON.stringify(b.map(formatStrictValue)) ? -1 : 1)));
    const e = sort(expected.rows);
    const a = sort(actual.rows);
    const at = e.findIndex((r, i) => !a[i] || r.length !== a[i]!.length || !r.every((v, k) => sameValue(v, a[i]![k]!)));
    if (e.length === a.length && at < 0) return undefined;
    const i = at < 0 ? e.length : at;
    return `${e.length} 行と ${a.length} 行、${i} 行目: SQLite は ${e[i]?.map(formatStrictValue).join(" | ")}、D∞ は ${a[i]?.map(formatStrictValue).join(" | ")}`;
  }

  /** 書込と定義の文。全ての側で 1 度ずつ実行し、結果か誤りが同じことを確かめる。 */
  async exec(sql: string, ...params: Param[]): Promise<Outcome> {
    const values = params.map(toParam);
    const expected = this.runOracle(sql, values);
    for (const [i, engine] of this.engines.entries())
      expect(Fts5Diff.diff(expected, await this.runEngine(engine, sql, values), true), `${i ? "多 Region" : "1 Region"}: ${sql} ${JSON.stringify(params, (_, v) => (typeof v === "bigint" ? String(v) : v))}`).toBeUndefined();
    return expected;
  }

  /** 読取の文。最適化の有無も含めた全ての組で、食い違いを返す。 */
  async differences(sql: string, params: readonly Param[] = [], ordered = false): Promise<string[]> {
    const values = params.map(toParam);
    const expected = this.runOracle(sql, values);
    const out: string[] = [];
    for (const [i, engine] of this.engines.entries())
      for (const raw of [false, true]) {
        engine.setDisableOptimizations(raw);
        const d = Fts5Diff.diff(expected, await this.runEngine(engine, sql, values), ordered);
        engine.setDisableOptimizations(false);
        if (d) out.push(`${i ? "多 Region" : "1 Region"}${raw ? "・最適化なし" : ""}: ${sql} ${JSON.stringify(params)}: ${d}`);
      }
    return out;
  }

  async query(sql: string, ...params: Param[]): Promise<void> {
    expect((await this.differences(sql, params, /ORDER BY/i.test(sql))).join("\n")).toBe("");
  }
}
