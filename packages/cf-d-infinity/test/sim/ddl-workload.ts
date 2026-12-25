// オンライン DDL (Q4) の試験が共有する、表 t・クラスタ・途切れない DML の負荷。

import type { IndexKind, SchemaState } from "../../src/contracts/phase1";
import { ConflictError, SnapshotTooOldError, StaleSchemaError } from "../../src/errors";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { MetaRpc } from "../../src/meta/meta-kernel";
import type { RegionRpc } from "../../src/region/region-kernel";
import { sleep } from "../../src/runtime";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { DistributedTxnClient } from "../../src/txn/txn-client";
import { WorkerCache } from "../../src/txn/worker-cache";
import type { SqlValue } from "../../src/value";
import { F1Watch } from "./ddl-oracles";
import { SimCluster } from "./sim-cluster";
import type { SeededRng } from "./virtual-runtime";

export type Cluster = SimCluster<V2CoprocessorPlan>;
export type Options = NonNullable<ConstructorParameters<typeof SimCluster<V2CoprocessorPlan>>[0]>;
export type Kind = Extract<IndexKind, "global" | "local">;
export const KINDS = ["global", "local"] as const;
export const LEASE_MS = 40;

// ローカル索引は主キーの先頭列で始まる。主キーを (g, id) にすると、主キー走査と区別できる索引 (g, a) を作れる。
const TABLE = "CREATE TABLE t (g INTEGER, id INTEGER, a INTEGER, b TEXT, PRIMARY KEY (g, id)) WITHOUT ROWID";
/**
 * 同じ列で、主キーを宣言した rowid の表。行の鍵は隠し rowid で、主キー (g, id) は索引の項目にある (行と同じ slot に置かれる)。
 * 索引 (g, a) は、行の鍵で始まらないのでグローバルになる。
 */
export const ROWID_TABLE = "CREATE TABLE t (g INTEGER, id INTEGER, a INTEGER, b TEXT, PRIMARY KEY (g, id))";
/** TOAST になる大きさ (列のしきい値 64 KiB を超える)。 */
const BIG = 66_000;
export const CREATE: Record<Kind, string> = { global: "CREATE INDEX ia ON t (a)", local: "CREATE INDEX ia ON t (g, a)" };
export const INDEX_PLAN = /t\.ia\[|idx:ia/;
export const pk = (id: number) => `g = ${id % 8} AND id = ${id}`;
export const int = (v: SqlValue | undefined) => (v as { value: bigint }).value;
export const json = (rows: unknown) => JSON.stringify(rows, (_, v) => (typeof v === "bigint" ? String(v) : v));

export function cluster(opts: Options = {}) {
  const watch = new F1Watch();
  const c: Cluster = new SimCluster<V2CoprocessorPlan>({
    regions: 4,
    catalogLeaseMs: LEASE_MS,
    coprocessorRunner: runV2Coprocessor,
    ...opts,
    onDelivered: (id, method) => {
      watch.check(c, id, method);
      opts.onDelivered?.(id, method);
    },
  });
  return { c, watch };
}
export const worker = (c: Cluster) => new SqlEngine(c.newWorker());

/** 別の Worker の client。送る全ての要求の境目に around を挟む。 */
export type Around = (method: string, args: unknown[], send: () => Promise<unknown>) => Promise<unknown>;
export function wrapped(c: Cluster, around: Around) {
  const rpc = ((id: string, method: string, ...args: unknown[]) =>
    around(method, [id, ...args], () => (c.rpc as (...a: unknown[]) => Promise<unknown>)(id, method, ...args))) as RegionRpc;
  const entries = Object.entries(c.metaRpc) as [string, (...args: unknown[]) => Promise<unknown>][];
  const meta = Object.fromEntries(
    entries.map(([method, call]) => [method, (...args: unknown[]) => around(method, args, () => call(...args))]),
  ) as unknown as MetaRpc;
  const cache = new WorkerCache(meta, c.rt, { workerId: "wrapped" + c.workers.length, catalogLeaseMs: LEASE_MS });
  c.workers.push(cache);
  return new DistributedTxnClient({ runtime: c.rt, rpc, meta, tx: c.txRpc, cache, faults: c.faults });
}
export async function seedRows(engine: SqlEngine, n: number, table = TABLE) {
  await engine.run(table);
  await engine.run(`INSERT INTO t VALUES ${Array.from({ length: n }, (_, i) => `(${(i + 1) % 8}, ${i + 1}, ${(i + 1) * 10}, 'r')`).join(", ")}`);
}


// 利用者が取引ごと再試行してよい誤り。これ以外が書き手に漏れれば違反になる。
export const retryable = (e: unknown) => e instanceof ConflictError || e instanceof StaleSchemaError || e instanceof SnapshotTooOldError;
/**
 * 利用者の再試行。自動確定の文はエンジンも予算の間やり直す (src/exec/unit-retry.ts) ので、故障を入れて二度と通らなくなった文を
 * 回数だけで打ち切ると、時計が延々と進む。経った時間でも打ち切る。
 */
export async function retry<T>(c: Cluster, rng: SeededRng, run: () => Promise<T>, onRetry: () => void = () => {}): Promise<T> {
  const giveUpAt = c.rt.now() + 60_000;
  for (let attempt = 0; ; attempt++) {
    try {
      return await run();
    } catch (e) {
      if (!retryable(e) || attempt >= 400 || c.rt.now() >= giveUpAt) throw e;
      onRetry();
      await sleep(c.rt, rng.int(1, 6 + Math.min(attempt, 10) * 2));
    }
  }
}
export async function inTxn(engine: SqlEngine, body: () => Promise<void>) {
  try {
    await engine.run("BEGIN");
    await body();
    await engine.run("COMMIT");
  } catch (e) {
    if (engine.inTransaction()) await engine.run("ROLLBACK");
    throw e;
  }
}

export type Statement = readonly [label: string, sql: readonly string[]];
/** 表 t に機能を足した試験が、負荷に差し込むもの (ddl-features.ts)。 */
export interface WorkloadHooks {
  /** 4 回に 1 回、普段の文の代わりに流す文。 */
  statement(): Statement;
  onCommit(engine: SqlEngine): void;
  /** 正しい失敗か。やり直さずに次の文へ進む。 */
  expected(e: unknown): boolean;
  /** audit が比べる問い合わせと、その計画が索引を使っているかを見分ける形。 */
  readonly indexed: { readonly plan: RegExp; queries(from: number): readonly string[] };
  /** 真の間は、次の文を始めない。 */
  readonly quiet: boolean;
}

/** 表 t への途切れない DML。stop が真になるまで、休まずに INSERT・UPDATE・DELETE・UPSERT と複数行の 2PC を流す。 */
export class Workload {
  readonly commitsIn: Partial<Record<SchemaState | "none", number>> = {};
  readonly violations: string[] = [];
  readonly log: string[] = [];
  commits = 0;
  retries = 0;
  /** 書き手の誰かが確定してから次に誰かが確定するまでの最長の間隔 (ms)。 */
  maxGapMs = 0;
  private lastCommitAt?: number;
  private nextId = 1000;

  constructor(
    private readonly c: Cluster,
    private readonly rng: SeededRng,
    private readonly indexes: readonly string[] = ["ia"],
    private readonly newEngine = () => worker(c),
    private readonly hooks?: WorkloadHooks,
    /**
     * 表 t が ROWID_TABLE。INSERT の半分は rowid を明示し (行が項目と別の slot に入る)、b の書き換えの一部は 64 KiB を超える値に
     * する。主キーの移動 (move) は、どちらの表でも流れている: この表では、項目だけが新しい slot へ移る。
     */
    private readonly declaredKey = false,
  ) {}
  private state(): SchemaState | "none" {
    const job = this.c.meta.activeOnlineDdl();
    if (job) return job.state;
    const t = this.c.meta.getCatalog().tablesByFoldedName.get("t")!;
    return t.indexes.some((i) => this.indexes.includes(i.name)) ? "public" : "none";
  }
  private statement(): Statement {
    const { rng, hooks } = this;
    if (hooks && rng.bool(0.25)) return hooks.statement();
    // 半分は少数の行に集める。版の違う Worker が同じ行を続けて書かなければ、段階を飛ばす欠陥は現れない。
    const id = rng.bool(0.5) ? rng.int(1, 9) : rng.int(1, 60);
    const a = rng.int(0, 400);
    switch (rng.int(0, 7)) {
      case 0: {
        const fresh = this.nextId++;
        if (this.declaredKey && rng.bool(0.5))
          // 明示する rowid は、大きい方から下げていく: 自動採番は明示した最大の値の次から続くので、増やしていくと重なる。
          return ["insert rowid", [`INSERT INTO t(rowid, g, id, a, b) VALUES (${9_000_000_000_000_000 - fresh * 1_000}, ${fresh % 8}, ${fresh}, ${a}, 'n')`]];
        return ["insert", [`INSERT INTO t(g, id, a, b) VALUES (${fresh % 8}, ${fresh}, ${a}, 'n')`]];
      }
      case 1:
        return ["update a", [`UPDATE t SET a = ${a} WHERE ${pk(id)}`]];
      case 2:
        if (this.declaredKey && rng.bool(0.15)) return ["update big", [`UPDATE t SET b = '${String.fromCharCode(97 + (a % 26)).repeat(BIG + a)}' WHERE ${pk(id)}`]];
        return ["update b", [`UPDATE t SET b = 'b${a}' WHERE ${pk(id)}`]];
      case 3:
        return ["delete", [`DELETE FROM t WHERE ${pk(id)}`]];
      case 4:
        return ["upsert", [`INSERT INTO t(g, id, a, b) VALUES (${id % 8}, ${id}, ${a}, 'u') ON CONFLICT (g, id) DO UPDATE SET a = excluded.a`]];
      case 5: {
        const other = (id % 59) + 1;
        return ["2pc", [`UPDATE t SET a = a + 1 WHERE ${pk(id)}`, `INSERT OR REPLACE INTO t(g, id, a, b) VALUES (${other % 8}, ${other}, ${a}, '2')`]];
      }
      default: {
        const to = this.nextId++;
        return ["move", [`UPDATE t SET g = ${to % 8}, id = ${to} WHERE ${pk(id)}`]];
      }
    }
  }
  async writer(stop: () => boolean) {
    const { c, rng, hooks } = this;
    const engine = this.newEngine();
    this.lastCommitAt ??= c.rt.now();
    try {
      while (!stop()) {
        const [label, sql] = this.statement();
        const done = await retry(c, rng, async () => {
          if (sql.length === 1) await engine.run(sql[0]!);
          else await inTxn(engine, async () => { for (const s of sql) await engine.run(s); });
          return true;
        }, () => this.retries++).catch((e: unknown) => {
          if (hooks?.expected(e)) return false;
          throw e;
        });
        while (hooks?.quiet && !stop()) await sleep(c.rt, 5);
        if (!done) continue;
        hooks?.onCommit(engine);
        const state = this.state();
        this.commitsIn[state] = (this.commitsIn[state] ?? 0) + 1;
        this.maxGapMs = Math.max(this.maxGapMs, c.rt.now() - this.lastCommitAt!);
        this.lastCommitAt = c.rt.now();
        this.commits++;
        this.log.push(label);
        await sleep(c.rt, rng.int(0, 4));
      }
    } catch (e) {
      this.violations.push(`writer: ${(e as Error).name}: ${(e as Error).message}`);
    }
  }
  /** 1 つのスナップショットの中で、索引を使う問い合わせと全表走査を比べる。返り値は、実際に索引を使った回数。 */
  async audit(engine: SqlEngine): Promise<number> {
    const { c, rng, hooks } = this;
    const from = rng.int(0, 300);
    const queries = hooks?.indexed.queries(from) ?? [
      `SELECT g, id, a, b FROM t WHERE a = ${from} ORDER BY g, id`,
      `SELECT id, a FROM t WHERE a BETWEEN ${from} AND ${from + 60} ORDER BY a, id`,
      `SELECT g, a FROM t WHERE g = ${from % 8} ORDER BY a`,
    ];
    let used = 0;
    await retry(c, rng, async () => {
      used = 0;
      const found: string[] = [];
      await inTxn(engine, async () => {
        found.length = 0;
        for (const sql of queries) {
          if ((hooks?.indexed.plan ?? INDEX_PLAN).test((await engine.explain(sql)).physical)) used++;
          const viaIndex = json((await engine.run(sql)).rows);
          engine.setDisableOptimizations(true);
          const viaScan = json((await engine.run(sql)).rows);
          engine.setDisableOptimizations(false);
          if (viaIndex !== viaScan) found.push(`audit: ${sql}: ${viaIndex} vs ${viaScan}`);
        }
      }).finally(() => engine.setDisableOptimizations(false));
      this.violations.push(...found);
    }, () => this.retries++);
    return used;
  }
}
