// 引数の値だけでは結果が決まらない関数の分類と評価。
//
// - 呼ぶたびに変わる関数 (random, randomblob) と、TRIGGER の本体の RAISE。行ごと、呼び出しごとに 1 度だけ評価する。だから畳み込まず、式を写して 2 度書かず、
//   Region へも渡さない (再送や分割で同じ行が 2 度評価され得るし、乱数の出どころは Worker の Runtime だけである)。
// - 接続の状態を読む関数 (changes, total_changes, last_insert_rowid)。文の始まりの値で、文の間は変わらない。例外は INSERT の
//   last_insert_rowid で、行を入れるたびに進む (exec/dml.ts が行ごとに評価する)。
// - 日時関数。文の時刻 (nowMs) が決まっていれば定数である。
//
// どの最適化も、式を定数とみなす前に isFixedInStatement を、式を写したり Region に渡したりする前に isVolatile を聞く。

import { SqlError } from "../errors";
import type { Runtime } from "../runtime";
import { sqlBlob, sqlInt, type SqlValue } from "../value";
import { TIME_FUNCS } from "./datetime";
import { exprContainsSubquery, exprHasOuterRef, someExpr, type BoundExpr, type ConnectionView, type EvalContext } from "./expr-ir";
import { mapPlanExprsAtDepth, type LogicalPlan } from "./plan";

/** raise は、評価したことそのものが結果なので、畳み込みも、写しも、Region へ渡すこともできない。 */
export const VOLATILE_FUNCS: ReadonlySet<string> = new Set(["random", "randomblob", "raise"]);
export const CONNECTION_FUNCS: ReadonlySet<string> = new Set(["changes", "total_changes", "last_insert_rowid"]);

const MAX_BLOB_BYTES = 16 * 1024 * 1024;

/** 束縛の時には値の決まらない関数か (DEFAULT を式のまま覚える、など)。 */
export const isLateFunc = (name: string): boolean => TIME_FUNCS.has(name) || VOLATILE_FUNCS.has(name) || CONNECTION_FUNCS.has(name);

/** この文脈で評価すれば、文の終わりまで同じ値になる関数か。 */
export function isFixedInStatement(name: string, ctx: EvalContext): boolean {
  if (VOLATILE_FUNCS.has(name)) return false;
  if (CONNECTION_FUNCS.has(name)) return ctx.connection !== undefined;
  return !TIME_FUNCS.has(name) || ctx.nowMs !== undefined;
}

/** 呼ぶたびに値の変わる関数を、副問い合わせの外に持つ式か。 */
export const isVolatile = (e: BoundExpr): boolean => someExpr(e, (n) => n.kind === "func" && VOLATILE_FUNCS.has(n.name));

export const readsConnection = (e: BoundExpr): boolean =>
  someExpr(e, (n) => n.kind === "func" && (VOLATILE_FUNCS.has(n.name) || CONNECTION_FUNCS.has(n.name)));

/** Region (Coprocessor) が、行と引数だけから評価できる式か。副問い合わせ・外側の行・接続の状態・乱数は Worker にしかない。 */
export const canEvalOnRegion = (e: BoundExpr): boolean => !exprContainsSubquery(e) && !exprHasOuterRef(e) && !readsConnection(e);

/** 計画のどこか (副問い合わせの中も含む) に、pred に合う式の節があるか。 */
export function planSomeExpr(plan: LogicalPlan, pred: (n: BoundExpr) => boolean): boolean {
  let found = false;
  const visit = (p: LogicalPlan): void => {
    mapPlanExprsAtDepth(p, 0, (e) => {
      if (!found) {
        someExpr(e, (n) => {
          if (pred(n)) found = true;
          else if ("query" in n) visit(n.query);
          return found;
        });
      }
      return e;
    });
  };
  visit(plan);
  return found;
}

export const planIsVolatile = (plan: LogicalPlan): boolean => planSomeExpr(plan, (n) => n.kind === "func" && VOLATILE_FUNCS.has(n.name));

/** RAISE(IGNORE)。TRIGGER を動かした行の書込を、そこでやめて次の行へ進む (exec/dml.ts が受ける)。 */
export class RaiseIgnore extends Error {}

/** 接続 1 本の状態。SqlEngine が持ち、文の間は式の評価がここから読む。 */
export class ConnectionState implements ConnectionView {
  /** 最後に終わった INSERT / UPDATE / DELETE が変えた行の数。失敗した文では 0。 */
  changes = 0n;
  totalChanges = 0n;
  /** 最後に入れた行の rowid。まだ 1 行も入れていなければ null (SQL からは 0 に見える)。取引を戻しても、文が失敗しても戻らない。 */
  lastInsertRowid: bigint | null = null;

  constructor(private readonly runtime: Pick<Runtime, "randomBytes">) {}

  randomBytes(n: number): Uint8Array {
    return this.runtime.randomBytes(n);
  }

  /** 自動確定の文を、競合の後で始めからやり直すための控え。 */
  save(): { restore(): void } {
    const { changes, totalChanges, lastInsertRowid } = this;
    return { restore: () => void Object.assign(this, { changes, totalChanges, lastInsertRowid }) };
  }
}

export function evalConnectionFunc(name: string, args: readonly SqlValue[], ctx: EvalContext, toInt: (v: NonNullable<SqlValue>) => bigint): SqlValue {
  const { connection } = ctx;
  if (!connection) throw new SqlError(`${name}() cannot be used here`);
  switch (name) {
    case "changes":
      return sqlInt(connection.changes);
    case "total_changes":
      return sqlInt(connection.totalChanges);
    case "last_insert_rowid":
      return sqlInt(connection.lastInsertRowid ?? 0n);
    case "random": {
      const bytes = connection.randomBytes(8);
      const r = new DataView(bytes.buffer, bytes.byteOffset, 8).getBigInt64(0);
      // SQLite と同じく、最小の整数は出さない。abs(random()) があふれない。
      return sqlInt(r < 0n ? -(r & 0x7fff_ffff_ffff_ffffn) : r);
    }
    case "randomblob": {
      const v = args[0] ?? null;
      const n = v === null ? 0n : toInt(v);
      if (n > BigInt(MAX_BLOB_BYTES)) throw new SqlError("string or blob too big");
      return sqlBlob(connection.randomBytes(Math.max(1, Number(n))));
    }
    default:
      throw new SqlError(`no such function: ${name}`);
  }
}

/**
 * 行ごとの乱数の控え。複数行の書き込みは、これから書く行の衝突検査のキーを先にまとめて読む。そのとき引いた乱数を、本番の評価で
 * 同じ順に使う。使わないと、乱数の主キーでは先読みが全て外れ、行の数だけ往復する。
 */
export class RowDraws {
  private readonly rows = new Map<number, Uint8Array[]>();
  private readonly active: boolean;
  /** exprs は、2 度 (先読みと本番で) 評価される式。乱数がなければ何もしない。 */
  constructor(
    private readonly ctx: EvalContext,
    exprs: readonly BoundExpr[],
  ) {
    this.active = ctx.connection !== undefined && exprs.some(isVolatile);
  }

  private with(randomBytes: (n: number) => Uint8Array): EvalContext {
    const base = this.ctx.connection!;
    const connection: ConnectionView = {
      get changes() {
        return base.changes;
      },
      get totalChanges() {
        return base.totalChanges;
      },
      get lastInsertRowid() {
        return base.lastInsertRowid;
      },
      randomBytes,
    };
    return { ...this.ctx, connection };
  }

  /** 先読みの評価の文脈。引いた乱数を覚える。 */
  ahead(row: number): EvalContext {
    if (!this.active) return this.ctx;
    const drawn: Uint8Array[] = [];
    this.rows.set(row, drawn);
    return this.with((n) => {
      const bytes = this.ctx.connection!.randomBytes(n);
      drawn.push(bytes);
      return bytes;
    });
  }

  /** 本番の評価の文脈。先読みで引いた乱数があれば使い切り、なければ新しく引く。 */
  final(row: number): EvalContext {
    const drawn = this.rows.get(row);
    if (!drawn) return this.ctx;
    this.rows.delete(row);
    return this.with((n) => (drawn[0]?.length === n ? drawn.shift()! : this.ctx.connection!.randomBytes(n)));
  }
}
