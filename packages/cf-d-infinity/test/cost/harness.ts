// 費用オラクルの測る側: 同じ表定義とデータを D∞ (SimCluster) と SQLite に載せ、1 文ごとに次を取る。
// - D∞: Region の SQLite が返した行 (StorageProbe)、Region への RPC の数、直列の往復の数、答え
// - SQLite: 答えと、EXPLAIN QUERY PLAN から決めた「読む行が詰め物の数に依らないか」
//
// 直列の往復は仮想時計で数える。Region と TxDO への RPC を 1 回 1 ms にし、Worker の中の計算は 0 ms なので、
// 文の所要時間 (ms) が、前の応答を待ってから送った RPC の最長の列の長さになる。同時に送った RPC は 1 回分にしかならない。

import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX, concatBytes, encodeDataSlotPrefix } from "../../src/codec/key";
import type { CoprocessorRunner, KeySpan, TxnClient } from "../../src/contracts/phase1";
import { UnsupportedError } from "../../src/errors";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine, type SqlEngineOptions } from "../../src/exec/engine";
import type { RegionRpc } from "../../src/region/region-kernel";
import { sleep } from "../../src/runtime";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { DistributedTxnClient } from "../../src/txn/txn-client";
import type { TxRpc } from "../../src/txn/txdo";
import type { SqlValue } from "../../src/value";
import { SqliteOracle, compareStrictResults } from "../oracle/sqlite-oracle";
import { spansFromCuts, tableSlotCuts } from "../sim/region-cuts";
import { SimCluster } from "../sim/sim-cluster";
import { StorageProbe } from "../sim/storage-probe";
import { ddlOf, loadStatements, type Schema, type Stmt } from "./generator";

/** mid は split に加えて、どの表にも slot の途中の境目を 2 つ置く (1 つの slot が Region より大きくなった表の形)。 */
export type Layout = "1R" | "dgu" | "split" | "mid";
export type Outcome = { rows: SqlValue[][] } | { error: string; unsupported: boolean };

export interface Measure {
  /** Region の SQLite が返した行の数。 */
  rows: number;
  /** そのうち、行の外に置いた大きい値 (TOAST) のチャンクの数。 */
  chunks: number;
  /** 1 つの Region のカーソルが、同時に手元に持ったページの値の大きさの最大 (MvccStore.cursorBytes)。 */
  held: number;
  /**
   * Coprocessor の 1 回の要求に載せた「読み飛ばす鍵」の大きさの最大 (取引が自分で書いた鍵を Region に除かせる一覧。
   * 計画の `excludeKeys`)。まだ無い仕組みなので、今は 0。
   */
  excludeBytes: number;
  /** Region が Worker に返した値の大きさ (全部の RPC の応答の合計)。行の数が同じでも、読まない列を返せば増える。 */
  received: number;
  /** Region への RPC の数。 */
  rpcs: number;
  /** 直列の往復の数。 */
  trips: number;
  /** RPC の種類ごとの数。 */
  methods: string;
  outcome: Outcome;
}

/** 文の走らせ方。auto: 単独の文。rollback: 取引を開いて走らせ、取り消す (データを変えない)。txn: 開いている取引の中。 */
export type Mode = "auto" | "rollback" | "txn";

function regionSpans(layout: Layout, tables: number) {
  if (layout === "1R") return spansFromCuts([]);
  const index = [Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)];
  if (layout === "dgu") return spansFromCuts(index);
  const ids = Array.from({ length: tables }, (_, i) => i + 1);
  // slot の頭の後ろに、鍵の値の途中までのバイトを足したキー。その slot の行は、鍵の符号がこれより小さいか大きいかで両側に分かれる。
  const inside = layout === "mid" ? ids.flatMap((t) => [16, 48].map((slot) => concatBytes([encodeDataSlotPrefix(t, slot), Uint8Array.of(0x04, 0x04)]))) : [];
  return spansFromCuts([...tableSlotCuts(ids, 2), ...inside, ...index]);
}

/** RPC の応答に載っている値の大きさ。文字列は文字の数、数は 8、バイト列は長さで数える。 */
function sizeOf(v: unknown): number {
  if (v == null) return 0;
  if (typeof v === "string") return v.length;
  if (typeof v === "number" || typeof v === "bigint") return 8;
  if (typeof v !== "object") return 1;
  if (ArrayBuffer.isView(v)) return v.byteLength;
  let n = 0;
  for (const x of Array.isArray(v) ? v : Object.values(v)) n += sizeOf(x);
  return n;
}

/** 1 つの表の行を持つ Region の数。 */
export const tableRegions = (layout: Layout): number => ({ "1R": 1, dgu: 1, split: 2, mid: 4 })[layout];

/** 測る相手に、試験の側から掛ける変異 (src は変えない)。陰性対照が使う。 */
export interface BedHooks {
  /** エンジンに渡す取引のクライアントを包む。 */
  wrapClient?: (client: TxnClient) => TxnClient;
  /** Region が Coprocessor の計画を実行する関数を差し替える。 */
  coprocessorRunner?: CoprocessorRunner<V2CoprocessorPlan>;
}

export class CostBed {
  readonly oracle = new SqliteOracle();
  readonly probe = new StorageProbe();
  readonly cluster: SimCluster<V2CoprocessorPlan>;
  readonly engine: SqlEngine;
  private excludeBytes = 0;
  private received = 0;
  private ticks = 0;

  private constructor(
    readonly schema: Schema,
    readonly n: number,
    spans: KeySpan[],
    seed: number,
    engineOptions: SqlEngineOptions,
    hooks: BedHooks = {},
  ) {
    // tick(x) は x をそのまま返し、呼ばれた回数を数える。WHERE の条件を包むと、SQLite がその条件を確かめた行が数えられる。
    this.oracle.db.function("tick", { deterministic: false }, (x: unknown) => {
      this.ticks++;
      return x as null;
    });
    const c = new SimCluster<V2CoprocessorPlan>({
      seed,
      regionSpans: spans,
      coprocessorRunner: hooks.coprocessorRunner ?? runV2Coprocessor,
      storageProbe: this.probe,
    });
    this.cluster = c;
    const delayed = <F extends (...args: never[]) => unknown>(f: F): F =>
      (async (...args: never[]) => {
        await sleep(c.rt, 1);
        return f(...args);
      }) as unknown as F;
    const tx = Object.fromEntries(Object.entries(c.txRpc).map(([k, f]) => [k, delayed(f as (...args: never[]) => unknown)])) as unknown as TxRpc;
    const send = delayed(c.rpc as never) as unknown as (id: string, method: string, req: { plan?: { excludeKeys?: readonly Uint8Array[] } }) => Promise<unknown>;
    const rpc = ((id: string, method: string, req: { plan?: { excludeKeys?: readonly Uint8Array[] } }) => {
      const bytes = method === "execCoprocessor" ? (req.plan?.excludeKeys ?? []).reduce((n, k) => n + k.length, 0) : 0;
      if (bytes > this.excludeBytes) this.excludeBytes = bytes;
      return send(id, method, req).then((res) => {
        this.received += sizeOf(res);
        return res;
      });
    }) as unknown as RegionRpc;
    const client = new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx, cache: c.workers[0]! });
    this.engine = new SqlEngine(hooks.wrapClient ? hooks.wrapClient(client) : client, engineOptions);
  }

  static async build(schema: Schema, n: number, layout: Layout, seed: number, engineOptions: SqlEngineOptions = {}): Promise<CostBed> {
    const bed = new CostBed(schema, n, regionSpans(layout, schema.tables.length), seed, engineOptions);
    await bed.load([...ddlOf(schema), ...loadStatements(schema, 0, n)]);
    return bed;
  }

  /** 生成器を通さず、決まった表定義とデータを決まった Region の分け方に載せる。 */
  static async of(statements: readonly string[], spans: KeySpan[], seed = 1, engineOptions: SqlEngineOptions = {}, hooks: BedHooks = {}): Promise<CostBed> {
    const bed = new CostBed({ tables: [] }, 0, spans, seed, engineOptions, hooks);
    await bed.load(statements);
    return bed;
  }

  // 載せるときは時計を進めない。
  private async load(statements: readonly string[]) {
    const loader = new SqlEngine(this.cluster.client);
    for (const sql of statements) {
      this.oracle.db.exec(sql);
      await loader.run(sql);
    }
  }

  close() {
    this.oracle.close();
    this.cluster.close();
  }

  private async step<T>(task: Promise<T>): Promise<T> {
    return this.cluster.run(task);
  }

  async begin() {
    this.oracle.db.exec("BEGIN");
    await this.step(this.engine.begin());
  }

  /** 取引を終える。D∞ の側の費用を返す。 */
  async end(how: "COMMIT" | "ROLLBACK"): Promise<Measure> {
    this.oracle.db.exec(how);
    return this.observe(() => (how === "COMMIT" ? this.engine.commit() : this.engine.rollback()).then(() => ({ rows: [] })));
  }

  private async observe(run: () => Promise<{ rows: SqlValue[][] }>): Promise<Measure> {
    const c = this.cluster;
    this.probe.reset();
    c.resetRpcStats();
    const stores = c.meta.routes().map((r) => c.region(r.regionId).store);
    for (const s of stores) s.cursorBytes.peak = s.cursorBytes.held;
    this.excludeBytes = 0;
    this.received = 0;
    const from = c.rt.now();
    let outcome: Outcome;
    try {
      outcome = { rows: (await this.step(run())).rows };
    } catch (e) {
      outcome = { error: (e as Error).message, unsupported: e instanceof UnsupportedError };
    }
    const counts = [...c.regionRpcCounts.entries()].sort(([a], [b]) => (a < b ? -1 : 1));
    return {
      rows: this.probe.accesses.reduce((sum, a) => sum + a.rows.length, 0),
      chunks: this.probe.overflow.reduce((sum, a) => sum + a.rows.length, 0),
      held: Math.max(0, ...stores.map((s) => s.cursorBytes.peak)),
      excludeBytes: this.excludeBytes,
      received: this.received,
      rpcs: counts.reduce((sum, [, k]) => sum + k, 0),
      trips: c.rt.now() - from,
      methods: counts.map(([m, k]) => `${m}×${k}`).join(" "),
      outcome,
    };
  }

  /** 開いている取引が、まだ確定していない書込を持つ鍵と、その大きさの合計 (行、索引の項目、TOAST のチャンクの全部)。 */
  staged(): { keys: Uint8Array[]; bytes: number } {
    const txn = (this.engine as unknown as { activeTxn: { lastWrite?: { values(): Iterable<{ key: Uint8Array }> } } | null }).activeTxn;
    const keys = [...(txn?.lastWrite?.values() ?? [])].map((op) => op.key);
    return { keys, bytes: keys.reduce((n, key) => n + key.length, 0) };
  }

  /** 確定したデータから、keys の鍵を D∞ の側だけで消す。取引が書いた鍵なら、書いた鍵を読み飛ばす Region から見えるデータになる。 */
  async erase(keys: readonly Uint8Array[]) {
    await this.step(
      (async () => {
        const txn = await this.cluster.client.begin();
        txn.stageWrites(keys.map((key) => ({ kind: "delete" as const, key })));
        await txn.commit();
      })(),
    );
  }

  /** D∞ で 1 文を走らせて測る。 */
  async measure(sql: string, mode: Mode, params: readonly SqlValue[] = []): Promise<Measure> {
    if (mode !== "rollback") return this.observe(() => this.engine.run(sql, params));
    await this.step(this.engine.begin());
    try {
      return await this.observe(() => this.engine.run(sql, params));
    } finally {
      await this.step(this.engine.rollback()).catch(() => {});
    }
  }

  /** SQLite で同じ文を走らせる。 */
  sqlite(sql: string, mode: Mode, params: readonly SqlValue[] = []): Outcome {
    if (mode === "rollback") this.oracle.db.exec("BEGIN");
    try {
      return { rows: this.oracle.run(sql, params).rows };
    } catch (e) {
      return { error: (e as Error).message, unsupported: false };
    } finally {
      if (mode === "rollback") this.oracle.db.exec("ROLLBACK");
    }
  }

  /**
   * SQLite が答えを出すまでに調べた行の数。counted は sql の条件を tick() で包んだ文。包んだことで SQLite の計画が変わるなら
   * (条件の索引で読んでいた文)、数えた行は元の文のものではないので null。
   */
  examined(sql: string, counted: string): number | null {
    if (this.queryPlan(sql).join("\n") !== this.queryPlan(counted).join("\n")) return null;
    this.ticks = 0;
    this.oracle.db.prepare(counted).all();
    return this.ticks;
  }

  queryPlan(sql: string): string[] {
    return (this.oracle.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as { detail: string }[]).map((r) => r.detail);
  }

  async explain(sql: string): Promise<string> {
    try {
      return (await this.engine.explain(sql)).physical;
    } catch (e) {
      return `(explain: ${(e as Error).message})`;
    }
  }
}

/** 答えの照合。違えば、その説明を返す。 */
export function answerDiff(
  stmt: Stmt,
  want: Outcome,
  got: Outcome,
  /** `Stmt.perRow` の文で、行の鍵から値を求め直す (SQLite で `check` を流す)。 */
  recompute?: (sql: string, params: readonly SqlValue[]) => SqlValue[][],
): string | null {
  if ("error" in got && got.unsupported) return null;
  if ("error" in want || "error" in got) {
    if ("error" in want && "error" in got) return null;
    return `SQLite: ${"error" in want ? want.error : `${want.rows.length} rows`}, D∞: ${"error" in got ? got.error : `${got.rows.length} rows`}`;
  }
  if (stmt.sameColumns) {
    const [first, ...rest] = got.rows[0] ?? [];
    const text = (v: SqlValue | undefined) => (v == null ? "NULL" : String(v.value));
    if (got.rows.length !== 1 || rest.some((v) => text(v) !== text(first))) return `同じ CTE の参照が、違う行を見た: ${(got.rows[0] ?? []).map(text).join(", ")}`;
    return text(first) === text(want.rows[0]?.[0]) ? null : `行の数: SQLite ${text(want.rows[0]?.[0])}, D∞ ${text(first)}`;
  }
  if (stmt.perRow) {
    // どの行を返すかは決まっていない。行の数と、返した行ごとの値を確かめる。
    if (want.rows.length !== got.rows.length) return `行の数: SQLite ${want.rows.length}, D∞ ${got.rows.length}`;
    if (!recompute) return null;
    for (const row of got.rows) {
      const again = recompute(stmt.perRow.check, [row[0] ?? null]);
      const cmp = compareStrictResults({ columns: [], rows: [[again[0]?.[0] ?? null]] }, { columns: [], rows: [[row[row.length - 1] ?? null]] });
      if (!cmp.ok) return `鍵 ${JSON.stringify(row[0], (_, v) => (typeof v === "bigint" ? String(v) : v))} の行: 鍵から求め直した値と違う。${cmp.diff ?? ""}`;
    }
    return null;
  }
  const cmp = compareStrictResults({ columns: [], rows: want.rows }, { columns: [], rows: got.rows }, { sortMode: stmt.ordered ? "nosort" : "rowsort" });
  return cmp.ok ? null : (cmp.diff ?? "differs");
}

export interface Verdict {
  /** SQLite の読む行が詰め物の数に依らない。 */
  bounded: boolean;
  reason: string;
}

/** 表への到達の 1 行: `SEARCH a EXISTS USING COVERING INDEX t1_c (c>? AND c<?)`、`SCAN b`、`SEARCH c USING ... (id=?) LEFT-JOIN`。 */
const ACCESS = /^(SCAN|SEARCH) (\S+)(?: EXISTS)?(?: USING (.*?))?(?: \(([^()]*)\))?(?: LEFT-JOIN)?$/;

/**
 * SQLite の計画から、読む行が詰め物の数に依らないかを決める。確かに依らないと言える場合だけ bounded にする。
 *
 * 表への到達 1 つずつについて:
 * - SEARCH で、条件に「薄い」列 (詰め物が熱い値を持たない列) の等値か、上を切る範囲があれば、読むのは熱い行だけ。
 * - 索引の順に読んで途中で止まる形 (LIMIT、1 つの min / max) は、WHERE の列を索引の条件が使い切っていて、
 *   並べ替えがなければ、読む行は LIMIT で決まる。
 * - それ以外の SCAN と、その場で作る索引 (AUTOMATIC) は、表の大きさに比例する。
 */
export function sqliteVerdict(plan: readonly string[], stmt: Stmt, schema: Schema): Verdict {
  // 計画は表を別名で呼ぶ。別名のない表は、表の名前のまま出る。
  const tables = new Map(schema.tables.map((t) => [t.name, t]));
  for (const m of stmt.sql.matchAll(/\b(t[1-9])\s+(?:AS\s+)?([a-z]\d*)\b/g)) tables.set(m[2]!, tables.get(m[1]!)!);
  // 並べ替えのうち、途中で止まれなくなるのは全体の並べ替えだけ。索引の順の残りの項だけを並べ直すもの
  // (LAST TERM OF ORDER BY) は、先頭の項が同じ行の中だけを並べるので、LIMIT で止まれる。
  const sorts = plan.some((line) => /USE TEMP B-TREE FOR ORDER BY/.test(line));
  const accesses = plan.map((line) => ACCESS.exec(line.trim())).filter((m): m is RegExpExecArray => m !== null);
  // 読み取れなかった到達の行があれば、何も言わない。
  const unread = plan.find((line) => /^(SCAN|SEARCH) t?[1-9a-z]\b/.test(line.trim()) && !ACCESS.test(line.trim()));
  if (unread) return { bounded: false, reason: `(読めない行) ${unread}` };
  const onTables = accesses.filter((m) => tables.has(m[2]!));
  for (const m of accesses) {
    const [line, how, name, using = "", constraint = ""] = m;
    const table = tables.get(name!);
    // 副問い合わせや CTE の結果の走査。中身の表への到達は、別の行に出ている。
    if (!table) continue;
    if (/AUTOMATIC/.test(using)) return { bounded: false, reason: line };
    const terms = constraint ? constraint.split(" AND ") : [];
    const colOf = (term: string) => /^(\w+)/.exec(term)?.[1] ?? "";
    const sparse = (col: string) => (col === "rowid" ? true : col === "g" ? !table.dense.g : col === "s" ? !table.dense.s : ["id", "p", "q", "n", "c"].includes(col));
    const pins = terms.some((term) => {
      const col = colOf(term);
      if (!sparse(col)) return false;
      return /^\w+=\?$/.test(term) || /^\w+<\?$/.test(term) || terms.some((u) => colOf(u) === col && /^\w+<\?$/.test(u));
    });
    if (how === "SEARCH" && pins) continue;
    const early = stmt.earlyStop;
    if (early && onTables.length === 1 && !sorts) {
      const used = new Set(terms.map(colOf).map((c) => (c === "rowid" ? "id" : c)));
      const consumed = early.whereCols.every((c) => used.has(c));
      // 部分索引は、索引の条件に出ない条件で行を絞っている。WHERE がそれを含んでいても、使い切ったとは言えない。
      const partial = table.indexes.find((ix) => using.includes(` ${ix.name}`) || using.endsWith(ix.name))?.where;
      if (consumed && !partial) {
        if (!early.minmax) continue;
        // min / max は、等値の条件の次の索引の列が、その列のときだけ端の 1 行で済む。
        const ix = table.indexes.find((x) => using.endsWith(x.name));
        const order = ix ? ix.cols : /PRIMARY KEY/.test(using) || how === "SCAN" ? table.pkCols : [];
        const eqs = terms.filter((term) => /^\w+=\?$/.test(term)).length;
        if (order[eqs] === early.minmax || (early.minmax === "id" && order.length === 0)) continue;
      }
    }
    return { bounded: false, reason: line };
  }
  return { bounded: true, reason: "" };
}
