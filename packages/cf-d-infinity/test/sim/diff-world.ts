// 同じ文を SQLite オラクルと、配置の違う D∞ 数台に流し、行・記憶クラス・誤り・変更行数を厳密に比べる (差分試験の共通の土台)。
//
// D∞ は 4 台: 1 Region、最適化なし、乱数の境界で分けた 5 Region (いずれもインメモリの TxnClient)、2PC まで通る SimCluster。
// どの文も全台で実行し、答えが 1 台でも SQLite と違えば文と差を挙げて落とす。

import { UnsupportedError } from "../../src/errors";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import type { SqlValue } from "../../src/value";
import { SqliteOracle, compareStrictResults, formatStrictValue, type OracleResult } from "../oracle/sqlite-oracle";
import { InMemTxnClient, buildRandomRegionSpans } from "./inmem-txn";
import { SimCluster } from "./sim-cluster";

export interface CheckOptions {
  /** 既定は、ORDER BY を持つ問い合わせなら書かれた順。ORDER BY のない問い合わせと DML の RETURNING は順序を問わない。 */
  readonly ordered?: boolean;
  /** 列名は比べない。 */
  readonly ignoreColumnNames?: boolean;
  /** 誤りの文言まで比べる (既定は、誤りになることだけ)。 */
  readonly errorText?: boolean;
}

type Outcome = { readonly ok: OracleResult; readonly changes?: number } | { readonly error: Error };

const DML = /^\s*(with\b.*\)\s*)?(insert|replace|update|delete)\b/is;

/** 乱数の試験が回す種。`SEEDS=101-200` か `SEEDS=50` で範囲を変えられる。 */
export function seedRange(count: number): number[] {
  const [a, b] = (process.env.SEEDS ?? `${count}`).split("-").map(Number) as [number, number?];
  const [from, to] = b === undefined ? [1, a] : [a, b];
  return Array.from({ length: to - from + 1 }, (_, i) => from + i);
}

export const show = (rows: readonly (readonly SqlValue[])[]) =>
  rows.map((r) => `(${r.map(formatStrictValue).join(", ")})`).join(" ");

export class DiffWorld {
  readonly oracle = new SqliteOracle();
  readonly engines: { readonly name: string; readonly engine: SqlEngine }[];
  private readonly cluster: SimCluster<V2CoprocessorPlan>;

  constructor(seed: number) {
    this.cluster = new SimCluster<V2CoprocessorPlan>({
      seed,
      regionSpans: buildRandomRegionSpans(seed + 1, 4),
      coprocessorRunner: runV2Coprocessor,
      maxBatchRows: 3,
    });
    // 時刻の値は比べられないので、長さや型を比べる。
    const nowMs = () => 1_700_000_000_000;
    this.engines = [
      { name: "1 Region", engine: new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 1) }), { nowMs }) },
      {
        name: "最適化なし",
        engine: new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 1) }), { disableOptimizations: true, nowMs }),
      },
      {
        name: "5 Region",
        engine: new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 5), maxBatchRows: 3 }), { nowMs }),
      },
      { name: "SimCluster", engine: new SqlEngine(this.cluster.client, { nowMs }) },
    ];
  }

  close(): void {
    this.oracle.close();
    this.cluster.close();
  }

  private onOracle(sql: string, params: readonly SqlValue[]): Outcome {
    try {
      const before = this.oracle.db.prepare("SELECT total_changes() AS n").get()!.n as bigint;
      const ok = this.oracle.run(sql, params);
      const after = this.oracle.db.prepare("SELECT total_changes() AS n").get()!.n as bigint;
      return { ok, changes: Number(after - before) };
    } catch (e) {
      return { error: e as Error };
    }
  }

  /** 全台で実行して比べる。SQLite の結果 (誤りなら null) を返す。 */
  async check(sql: string, params: readonly SqlValue[] = [], opts: CheckOptions = {}): Promise<OracleResult | null> {
    const want = this.onOracle(sql, params);
    const isDml = DML.test(sql);
    const ordered = opts.ordered ?? (!isDml && /\border\s+by\b/i.test(sql));
    const where = (name: string) => `[${name}] ${sql}${params.length ? ` -- ${show([params])}` : ""}`;
    for (const { name, engine } of this.engines) {
      let got: Outcome;
      try {
        const r = await engine.run(sql, params);
        got = { ok: r, changes: r.changes };
      } catch (e) {
        got = { error: e as Error };
      }
      if ("error" in want) {
        if (!("error" in got)) throw new Error(`${where(name)}\nSQLite は誤り: ${want.error.message}\nD∞: ${show(got.ok.rows)}`);
        if (opts.errorText && got.error.message !== want.error.message) {
          throw new Error(`${where(name)}\nSQLite の誤り: ${want.error.message}\nD∞ の誤り: ${got.error.message}`);
        }
        continue;
      }
      if ("error" in got) {
        throw new Error(`${where(name)}\nSQLite: ${show(want.ok.rows)}\nD∞ は誤り: ${got.error.stack}`);
      }
      const cmp = compareStrictResults(want.ok, got.ok, {
        sortMode: ordered ? "nosort" : "rowsort",
        checkColumnNames: !opts.ignoreColumnNames,
      });
      if (!cmp.ok) throw new Error(`${where(name)}\n${cmp.diff}\nSQLite: ${show(want.ok.rows)}\nD∞:     ${show(got.ok.rows)}`);
      if (got.changes !== undefined && isDml && got.changes !== want.changes) {
        throw new Error(`${where(name)}\n変更行数が違う: SQLite ${want.changes}, D∞ ${got.changes}`);
      }
    }
    return "ok" in want ? want.ok : null;
  }

  async checkAll(statements: readonly string[], opts: CheckOptions = {}): Promise<void> {
    for (const sql of statements) await this.check(sql, [], opts);
  }

  /** 文の形で決まる拒否 (規則 2): 全台が UnsupportedError になる。 */
  async refuses(sql: string): Promise<void> {
    for (const { name, engine } of this.engines) {
      const e = await engine.run(sql).then(
        (r) => new Error(`成功した: ${show(r.rows)}`),
        (err: Error) => err,
      );
      if (!(e instanceof UnsupportedError)) throw new Error(`[${name}] ${sql}\nUnsupportedError ではない: ${e.stack}`);
    }
  }
}
