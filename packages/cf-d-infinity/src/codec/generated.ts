// 生成列 (`GENERATED ALWAYS AS`) の計算を 1 か所に集める (規則 1)。
//
// 生成列の値は、同じ行の他の列だけから決まる。STORED は行と一緒に書き、VIRTUAL は行に NULL を置いて読むたびに計算する。
// 行を復号する所 (toast.ts)・索引のキーを作る所 (index-entry.ts)・行を書く所 (exec/dml.ts) は、全てここを通る。
// 読む側は「どの列の値が欲しいか」だけを言い、そのために行のどのスロットを読むか (TOAST の水和) はここが決める。

import type { ColumnSchema, TableSchema } from "../contracts/phase1";
import { collectColRefs } from "../sql/expr";
import { evalRowExpr, rowExprContext } from "../sql/row-expr";
import { applyAffinity, type SqlValue } from "../value";

export type GeneratedColumn = ColumnSchema & { readonly generated: NonNullable<ColumnSchema["generated"]> };

interface Node {
  readonly column: GeneratedColumn;
  readonly refs: ReadonlySet<number>;
}

interface TableGenerated {
  /** 計算の順 (参照する列が必ず先に来る)。 */
  readonly order: readonly Node[];
  readonly bySlot: ReadonlyMap<number, Node>;
  readonly hasVirtual: boolean;
}

const cache = new WeakMap<TableSchema, TableGenerated>();
const CTX = rowExprContext("generated");

/**
 * 生成列を計算の順に並べる。循環があれば、並べられなかった最後の列を返す。
 * 宣言の順に何度もなめる順は SQLite (sqlite3ComputeGeneratedColumns) と同じで、どの列の誤りが先に出るかもこの順で決まる。
 */
export function orderGeneratedColumns<C extends Pick<ColumnSchema, "slotIndex" | "generated">>(
  columns: readonly C[],
): { readonly order: readonly { readonly column: C; readonly refs: ReadonlySet<number> }[]; readonly loop?: C } {
  let waiting = columns.flatMap((column) => {
    if (!column.generated) return [];
    const refs = new Set<number>();
    collectColRefs(column.generated.expr, refs);
    return [{ column, refs }];
  });
  const order: typeof waiting = [];
  const pending = new Set(waiting.map((n) => n.column.slotIndex));
  while (waiting.length > 0) {
    const next = waiting.filter((node) => {
      if ([...node.refs].some((r) => pending.has(r))) return true;
      pending.delete(node.column.slotIndex);
      order.push(node);
      return false;
    });
    if (next.length === waiting.length) return { order, loop: next.at(-1)!.column };
    waiting = next;
  }
  return { order };
}

function generatedOf(table: TableSchema): TableGenerated {
  let info = cache.get(table);
  if (!info) {
    const order = orderGeneratedColumns(table.columns).order as readonly Node[];
    info = {
      order,
      bySlot: new Map(order.map((n) => [n.column.slotIndex, n])),
      hasVirtual: order.some((n) => !n.column.generated.stored),
    };
    cache.set(table, info);
  }
  return info;
}

/** 表の生成列を、計算の順に返す。 */
export function generatedColumns(table: TableSchema): readonly GeneratedColumn[] {
  return generatedOf(table).order.map((n) => n.column);
}

export function hasVirtualColumns(table: TableSchema): boolean {
  return generatedOf(table).hasVirtual;
}

/** `slots` の値を得るのに読む、行が持つスロット。VIRTUAL 列は、計算の元の列に置き換える (元が VIRTUAL ならさらにその元)。 */
export function storedSlotsFor(table: TableSchema, slots: readonly number[]): readonly number[] {
  const { hasVirtual, bySlot } = generatedOf(table);
  if (!hasVirtual || !slots.some((s) => bySlot.get(s)?.column.generated.stored === false)) return slots;
  const out = new Set<number>();
  const seen = new Set<number>();
  const visit = (slot: number) => {
    if (seen.has(slot)) return;
    seen.add(slot);
    const node = bySlot.get(slot);
    if (node && !node.column.generated.stored) node.refs.forEach(visit);
    else out.add(slot);
  };
  slots.forEach(visit);
  return [...out];
}

/** 列 `column` の値を行から計算する。参照する生成列の値は揃っていること。 */
export function computeGenerated(column: GeneratedColumn, rowSlots: readonly SqlValue[]): SqlValue {
  return applyAffinity(evalRowExpr(column.generated, rowSlots, CTX), column.affinity);
}

/** 行の `wanted` のうち VIRTUAL 列を計算して埋めた行を返す。要らない列は計算しない (その列の式の誤りで読取を失敗させない)。 */
export function fillVirtualColumns(table: TableSchema, rowSlots: readonly SqlValue[], wanted: Iterable<number>): readonly SqlValue[] {
  const { hasVirtual, order, bySlot } = generatedOf(table);
  if (!hasVirtual) return rowSlots;
  const need = new Set<number>();
  const visit = (slot: number) => {
    const node = bySlot.get(slot);
    if (!node || node.column.generated.stored || need.has(slot)) return;
    need.add(slot);
    node.refs.forEach(visit);
  };
  for (const slot of wanted) visit(slot);
  if (need.size === 0) return rowSlots;
  const row = rowSlots.slice();
  for (const { column } of order) if (need.has(column.slotIndex)) row[column.slotIndex] = computeGenerated(column, row);
  return row;
}

/** `storedSlots` の順に並んだ値 `values` から、`outputSlots` の順の値を作る (`storedSlots` は `storedSlotsFor` の結果)。 */
export function projectOutputSlots(
  table: TableSchema,
  storedSlots: readonly number[],
  values: readonly SqlValue[],
  outputSlots: readonly number[],
): SqlValue[] {
  const row: SqlValue[] = new Array(table.physicalSlots.length).fill(null);
  storedSlots.forEach((slot, i) => (row[slot] = values[i]!));
  const filled = fillVirtualColumns(table, row, outputSlots);
  return outputSlots.map((slot) => filled[slot] ?? null);
}

/** `changed` のスロットが変わったとき値が変わり得る全てのスロット (`changed` 自身と、それに依る生成列)。 */
export function affectedSlots(table: TableSchema, changed: ReadonlySet<number>): ReadonlySet<number> {
  const out = new Set(changed);
  for (const { column, refs } of generatedOf(table).order) if ([...refs].some((r) => out.has(r))) out.add(column.slotIndex);
  return out;
}

/** 行の、書き込む形。VIRTUAL 列は計算した値を残さず NULL にする。 */
export function withoutVirtualValues<V>(table: TableSchema, rowSlots: readonly V[]): readonly (V | null)[] {
  const { hasVirtual, bySlot } = generatedOf(table);
  return hasVirtual ? rowSlots.map((v, slot) => (bySlot.get(slot)?.column.generated.stored === false ? null : v)) : rowSlots;
}
