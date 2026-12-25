// 再帰 CTE の演算子 (SQLite の generateWithRecursiveQuery)。
//
// 待ち行列から 1 行取り出し、出力し、その行を腕で展開して、生まれた行を待ち行列へ入れる。UNION なら一度入れた行は二度と
// 入れない。ORDER BY があれば待ち行列はその順、無ければ入れた順。出力の順と LIMIT の効き方は、この手順で決まる。
//
// 1 行の展開は、索引引きなら 1 往復になる。木の節が 1,000 あれば 1,000 往復になってしまうので、待ち行列でこの後に
// 控えている行も一緒に展開しておく (`linear` のとき)。行の展開は他の行に依らないので、先に済ませても答えは変わらない。
// 先読みは 1 行から倍々に広げ、LIMIT で要らないと分かっている行は読まない。先読みの中の誤りは、その行に着くまで
// 起きていないことにするため、1 行ずつに戻してやり直す。
//
// 終わらない再帰は、メモリの上限か行数の上限 (`MAX_RECURSIVE_ROWS`) で明示の誤りにする。出力は少しずつ返すので、
// 外側の LIMIT で止まる問い合わせは、終わらない再帰でも SQLite と同じように答えを返す。

import { DEFAULT_BATCH_SIZE, fromRows, toRows, type Batch, type BatchOperator } from "../batch";
import { ConflictError, ResourceLimitError, SnapshotTooOldError, SqlError } from "../errors";
import {
  castToInt64,
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  toSqliteBool,
  tupleHashKey,
  type BoundExpr,
  type EvalContext,
} from "../sql/expr";
import type { OrderByItem, PhysicalPlan } from "../sql/plan";
import { compareOrderByKeys, sqlInt, type SqlValue } from "../value";
import { estimateRowBytes } from "./coprocessor";
import type { ExecRuntime } from "./operators";

/** 1 つの再帰 CTE が作れる行数。 */
export const MAX_RECURSIVE_ROWS = 1_000_000;
/** まとめて展開する行数の上限。 */
const MAX_EXPAND_ROWS = 256;

type RecursivePlan = Extract<PhysicalPlan, { kind: "recursive" }>;
type Row = SqlValue[];

/** 待ち行列の 1 行。`children` は先に展開してあれば、生まれた行。 */
interface Entry {
  readonly row: Row;
  readonly keys: SqlValue[];
  readonly seq: number;
  readonly bytes: number;
  children: Row[] | null;
}

/** 取り出す順に並ぶ待ち行列。ORDER BY が無ければ入れた順。 */
class RowQueue {
  private items: Entry[] = [];
  private head = 0;

  constructor(private readonly orderBy: readonly OrderByItem[] | undefined) {}

  private before(a: Entry, b: Entry): boolean {
    const c = compareOrderByKeys(a.keys, b.keys, this.orderBy!);
    return c !== 0 ? c < 0 : a.seq < b.seq;
  }

  push(e: Entry): void {
    this.items.push(e);
    if (!this.orderBy) return;
    // 二分ヒープ
    const h = this.items;
    let i = h.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (!this.before(e, h[p]!)) break;
      h[i] = h[p]!;
      i = p;
    }
    h[i] = e;
  }

  pop(): Entry | undefined {
    const h = this.items;
    if (!this.orderBy) {
      const e = h[this.head++];
      if (this.head > 1024 && this.head * 2 > h.length) {
        this.items = h.slice(this.head);
        this.head = 0;
      }
      return e;
    }
    const top = h[0];
    const last = h.pop();
    if (top === undefined || last === undefined || h.length === 0) return top;
    let i = 0;
    for (;;) {
      let c = 2 * i + 1;
      if (c >= h.length) break;
      if (c + 1 < h.length && this.before(h[c + 1]!, h[c]!)) c++;
      if (!this.before(h[c]!, last)) break;
      h[i] = h[c]!;
      i = c;
    }
    h[i] = last;
    return top;
  }

  /** この後に取り出す見込みの行のうち、まだ展開していないものを `n` 行まで。 */
  upcoming(n: number): Entry[] {
    const out: Entry[] = [];
    const end = Math.min(this.items.length, this.head + 4 * MAX_EXPAND_ROWS);
    for (let i = this.head; i < end && out.length < n; i++) {
      if (!this.items[i]!.children) out.push(this.items[i]!);
    }
    return out;
  }
}

/** 作業表・射影・フィルタだけの腕は、演算子を組まずに行から行へ直に計算する (数列を作る再帰は 1 行ずつ進む)。 */
function localArm(plan: PhysicalPlan, workId: number): ((rows: Row[], ctx: EvalContext) => Row[]) | null {
  switch (plan.kind) {
    case "working_scan":
      return plan.workId === workId ? (rows) => rows : null;
    case "filter": {
      const input = localArm(plan.input, workId);
      const { predicate } = plan;
      if (!input || exprContainsSubquery(predicate)) return null;
      return (rows, ctx) => input(rows, ctx).filter((r) => toSqliteBool(evalExprSync(predicate, r, ctx)) === true);
    }
    case "project": {
      const input = localArm(plan.input, workId);
      const { exprs } = plan;
      if (!input || exprs.some(exprContainsSubquery)) return null;
      return (rows, ctx) => input(rows, ctx).map((r) => exprs.map((e) => evalExprSync(e, r, ctx)));
    }
    default:
      return null;
  }
}

/** 腕の中の `working_scan`。いま展開している行を返す。 */
export class WorkingScanOperator implements BatchOperator {
  private done = false;
  constructor(private readonly rows: readonly Row[]) {}
  open(): void {
    this.done = false;
  }
  async next(): Promise<Batch | null> {
    if (this.done || this.rows.length === 0) return null;
    this.done = true;
    return fromRows(this.rows as Row[]);
  }
  close(): void {}
}

export class RecursiveOperator implements BatchOperator {
  private readonly queue: RowQueue;
  private readonly seen = new Set<string>();
  private readonly width: number;
  private readonly armRt: ExecRuntime;
  private readonly local: (((rows: Row[], ctx: EvalContext) => Row[]) | null)[];
  private seq = 0;
  private steps = 0;
  private bytes = 0;
  private started = false;
  private finished = false;
  private skip = 0;
  private remaining = Infinity;
  /** 出力した行。次の行を取り出す前に展開する。 */
  private parent: Entry | null = null;
  private failure: { readonly error: unknown } | null = null;
  private expandRows = 1;
  private outputRows = 1;

  constructor(
    private readonly plan: RecursivePlan,
    private readonly rt: ExecRuntime,
    private readonly ctx: EvalContext,
    private readonly maxBytes: number,
    private readonly build: (plan: PhysicalPlan, rt: ExecRuntime) => BatchOperator,
  ) {
    this.queue = new RowQueue(plan.orderBy);
    this.width = plan.schema.length;
    this.armRt = {
      ...rt,
      stepCache: new Map(),
      uncorrelatedCache: rt.uncorrelatedCache ?? new Map(),
    };
    this.local = plan.arms.map((a) => localArm(a, plan.workId));
  }

  open(): void {}

  private charge(n: number): void {
    this.bytes += n;
    if (this.bytes > this.maxBytes) {
      throw new ResourceLimitError(
        `recursive query memory limit exceeded (${this.bytes} > ${this.maxBytes} bytes); does the recursion end?`,
      );
    }
  }

  private async bound(e: BoundExpr | undefined): Promise<number | null> {
    if (!e) return null;
    const v = await evalExprAsync(e, [], this.ctx);
    return v === null ? null : Number(castToInt64(v));
  }

  private async drain(plan: PhysicalPlan, rt: ExecRuntime, onRow: (row: Row) => void | Promise<void>): Promise<void> {
    const op = this.build(plan, rt);
    await op.open();
    try {
      for (let b = await op.next(); b; b = await op.next()) {
        for (const r of toRows(b)) await onRow(r);
      }
    } finally {
      await op.close();
    }
  }

  private async enqueue(row: Row): Promise<void> {
    if (this.plan.op === "UNION") {
      const key = tupleHashKey(row, this.plan.schema.map((c) => c.collation));
      if (this.seen.has(key)) return;
      this.seen.add(key);
      this.charge(48 + key.length * 2);
    }
    const keys: SqlValue[] = [];
    for (const o of this.plan.orderBy ?? []) keys.push(await evalExprAsync(o.expr, row, this.ctx));
    const bytes = 96 + estimateRowBytes(row) + (keys.length > 0 ? estimateRowBytes(keys) : 0);
    this.charge(bytes);
    this.queue.push({ row, keys, seq: this.seq++, bytes, children: null });
  }

  private async start(): Promise<void> {
    this.started = true;
    const limit = await this.bound(this.plan.limit);
    if (limit !== null && limit >= 0) this.remaining = limit;
    this.skip = Math.max(0, (await this.bound(this.plan.offset)) ?? 0);
    if (this.remaining === 0) {
      this.finished = true;
      return;
    }
    await this.drain(this.plan.input, this.rt, (r) => this.enqueue(r));
  }

  /** `entries` を腕で展開し、生まれた行をそれぞれの `children` に入れる。 */
  private async expand(entries: readonly Entry[]): Promise<void> {
    const work = entries.map((e, i) => [...e.row, sqlInt(BigInt(i))]);
    const children: Row[][] = entries.map(() => []);
    let bytes = 0;
    const add = (r: Row) => {
      // 1 行だけの展開では、番号が NULL (LEFT JOIN の右の作業表) でもその行の子になる。
      const origin = r[this.width];
      const at = entries.length > 1 && origin?.tag === "int" ? Number(origin.value) : 0;
      const row = r.slice(0, this.width);
      const n = estimateRowBytes(row);
      bytes += n;
      if (this.bytes + bytes > this.maxBytes) this.charge(bytes);
      children[at]!.push(row);
    };
    const rt: ExecRuntime = {
      ...this.armRt,
      workTables: new Map(this.rt.workTables ?? []).set(this.plan.workId, work),
    };
    for (let i = 0; i < this.plan.arms.length; i++) {
      const local = this.local[i];
      if (local) for (const r of local(work, this.ctx)) add(r);
      else await this.drain(this.plan.arms[i]!, rt, add);
    }
    for (let i = 0; i < entries.length; i++) entries[i]!.children = children[i]!;
  }

  private async childrenOf(parent: Entry): Promise<Row[]> {
    if (!parent.children) {
      const width = this.plan.linear ? Math.min(this.expandRows, this.remaining + this.skip) : 1;
      const ahead = width > 1 ? this.queue.upcoming(width - 1) : [];
      this.expandRows = Math.min(MAX_EXPAND_ROWS, this.expandRows * 2);
      if (ahead.length > 0) {
        try {
          await this.expand([parent, ...ahead]);
        } catch (e) {
          // 分散の競合は 1 行ずつでも直らない。それ以外は、まだ着いていない行の誤りかもしれない。
          if (!(e instanceof SqlError) || e instanceof ConflictError || e instanceof SnapshotTooOldError) throw e;
          this.expandRows = 1;
        }
      }
      if (!parent.children) await this.expand([parent]);
    }
    return parent.children!;
  }

  private async step(out: Row[]): Promise<void> {
    if (this.parent) {
      const { bytes } = this.parent;
      for (const row of await this.childrenOf(this.parent)) await this.enqueue(row);
      this.bytes -= bytes;
      this.parent = null;
    }
    const e = this.queue.pop();
    if (!e) {
      this.finished = true;
      return;
    }
    if (++this.steps > MAX_RECURSIVE_ROWS) {
      throw new ResourceLimitError(
        `recursive query produced more than ${MAX_RECURSIVE_ROWS} rows; does the recursion end? Add a condition or a LIMIT`,
      );
    }
    this.parent = e;
    if (this.skip > 0) {
      this.skip--;
      return;
    }
    out.push(e.row);
    if (--this.remaining === 0) this.finished = true;
  }

  async next(): Promise<Batch | null> {
    if (this.failure) throw this.failure.error;
    if (!this.started) await this.start();
    const out: Row[] = [];
    while (!this.finished && out.length < this.outputRows) {
      try {
        await this.step(out);
      } catch (error) {
        // 先に出した行だけで足りる呼び手には、誤りを見せない (SQLite は 1 行ずつ返す)。
        if (out.length === 0) throw error;
        this.failure = { error };
        break;
      }
    }
    this.outputRows = Math.min(DEFAULT_BATCH_SIZE, this.outputRows * 2);
    return out.length > 0 ? fromRows(out) : null;
  }

  close(): void {
    this.finished = true;
    this.seen.clear();
  }
}
