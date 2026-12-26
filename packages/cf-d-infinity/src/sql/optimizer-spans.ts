// 最適化器の Pass 4: Memcomparable 索引選択と厳密な `KeySpan[]` 範囲抽出
// (Carbon Gate ASC/DESC NULL・接頭辞上限規則準拠)。
//
// 走査 1 つの述語から列ごとの等値・範囲・IN・IS NULL 制約を取り出し、主キー (`d/` の `slotOf` で決まる
// スロット) と公開済みの索引 (local / global / unique) の候補から読む区間の最も狭いものを選ぶ。

import { rowsDetermined } from "./determined";
import {
  compareBytes,
  concatBytes,
  encodeDataSlotPrefix,
  encodeDataTableSpan,
  encodeGlobalIndexPrefix,
  encodeKeyValue,
  encodeLocalIndexPrefix,
  encodeUniqueIndexPrefix,
  hashSlotOf,
  prefixEnd,
  SLOT_NUMBERS,
  slotOf,
  withDataSlot,
} from "../codec/key";
import { encodeUniquePointKey, isKeyIndex } from "../codec/index-entry";
import type { IndexColumnSpec, IndexSchema, KeySpan, TableSchema } from "../contracts/phase1";
import {
  applyAffinity,
  compareValues,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  EMPTY_EVAL_CTX,
  colRefPreserving,
  comparisonAffinity,
  evalExprSync,
  exprAffinity,
  exprCollation,
  exprEquals,
  mapChildExprs,
  remapExprCols,
  resolveComparisonCollation,
  someExpr,
  tupleHashKey,
  type BinaryOp,
  type BoundExpr,
} from "./expr";
import { indexVisibleToQueries } from "./index-states";
import {
  readsFtsIndex,
  type IndexOutputSource,
  type JoinLookupTarget,
  type LogicalPlan,
  type LookupKeySource,
  type OutputColumn,
  type PhysicalPlan,
  type ScanColumnSpec,
} from "./plan";
import { isVolatile } from "./connection-funcs";
import { identityCols } from "./decorrelate";
import { combineConjuncts, splitConjuncts } from "./optimizer-logical";

// ---- Pass 4: Memcomparable 索引選択 & KeySpan 範囲抽出 ----

/** `IN (...)` リストから展開する区間/点キーの上限 (単一 RPC サイズと複数列直積を安全に抑える)。 */
const MAX_IN_SPAN_EXPANSION = 2_048;
/** IN リスト展開で生成するスパン/キーの合計バイト数上限 (256 KiB)。長大 TEXT の IN によるメモリ膨張を防ぐ (Audit 1 P3-5)。 */
const MAX_IN_SPAN_BYTES = 256 * 1024;

function estimateSqlValueKeyBytes(v: SqlValue): number {
  if (v === null) return 2;
  if (v.tag === "text") return v.value.length * 3 + 4;
  if (v.tag === "blob") return v.value.byteLength + 4;
  return 12;
}

/** 値の IN を、索引の点か区間に開けるか。越えると、最小と最大の間を全部読む走査になる。 */
export function fitsInSpans(values: readonly SqlValue[]): boolean {
  return values.length === 0 || canExpandInValues(values, [new Uint8Array(16)], MAX_IN_SPAN_EXPANSION);
}

function canExpandInValues(
  values: readonly SqlValue[] | undefined,
  existingPrefixes: readonly Uint8Array[],
  maxSpans: number,
  maxBytes: number = MAX_IN_SPAN_BYTES,
): values is SqlValue[] {
  if (!values || values.length === 0) return false;
  if (existingPrefixes.length * values.length > maxSpans) return false;
  let prefixBytes = 0;
  for (const p of existingPrefixes) prefixBytes += p.byteLength;
  let valBytes = 0;
  for (const v of values) valBytes += estimateSqlValueKeyBytes(v);
  // 各スパンは startKey / endKey の 2 本分のバイト列を持つ。
  return (prefixBytes * values.length + valBytes * existingPrefixes.length) * 2 <= maxBytes;
}

interface ColConstraint {
  eq?: SqlValue;
  isNull?: boolean;
  inValues?: SqlValue[];
  lowers: { value: SqlValue; inclusive: boolean }[];
  uppers: { value: SqlValue; inclusive: boolean }[];
  /** NULL を区間から外す。並びを使う索引の、並びの列への `IS NOT NULL` だけが立てる (それだけでは索引を選ばない)。 */
  notNull?: boolean;
  impossible?: boolean;
}

/** 列の制約を導く OR の項の数の上限。 */
const MAX_OR_DISJUNCTS = 16;

/** `(scanColIdx, collation)` ペアの正規マップキー (多照合複合索引での上書き衝突を防止)。 */
function constraintKey(colIdx: number, collation: Collation): string {
  return `${colIdx}:${collation}`;
}

/** 述語リストから `(scanColIdx, collation)` ペアごとの等値/範囲/IN/IS NULL 制約を抽出する。 */
function extractColumnConstraints(
  predicates: readonly BoundExpr[],
  scanCols: readonly ScanColumnSpec[],
  targetKeySpecs: readonly IndexColumnSpec[],
  slotToScanIdx: ReadonlyMap<number, number>,
): Map<string, ColConstraint> {
  // 対象索引が参照する (scanColIdx -> collations[]) を構築 (同一列が複数照合で現れても保持!)
  const targetCollationsByCol = new Map<number, Set<Collation>>();
  for (const spec of targetKeySpecs) {
    const si = slotToScanIdx.get(spec.slotIndex);
    if (si === undefined) continue;
    let set = targetCollationsByCol.get(si);
    if (!set) {
      set = new Set<Collation>();
      targetCollationsByCol.set(si, set);
    }
    set.add(spec.collation);
  }

  const byKey = new Map<string, ColConstraint>();
  const get = (idx: number, coll: Collation): ColConstraint => {
    const k = constraintKey(idx, coll);
    let c = byKey.get(k);
    if (!c) {
      c = { lowers: [], uppers: [] };
      byKey.set(k, c);
    }
    return c;
  };

  const coerceLiteralForCol = (col: ScanColumnSpec, val: SqlValue): SqlValue =>
    coerceLiteralForAffinity(col.affinity, val);

  const flipOp = (op: string): string => {
    switch (op) {
      case "<":
        return ">";
      case "<=":
        return ">=";
      case ">":
        return "<";
      case ">=":
        return "<=";
      default:
        return op;
    }
  };

  const applyBound = (
    colIdx: number,
    op: "=" | "<" | "<=" | ">" | ">=" | "IS",
    litVal: SqlValue,
    cmpCollation: Collation,
  ) => {
    const allowedColls = targetCollationsByCol.get(colIdx);
    if (!allowedColls) return;

    if (op === "IS" && litVal === null) {
      // IS NULL は照合順序に依存しないため、対象列のすべての照合スロットへ登録する。
      for (const coll of allowedColls) {
        get(colIdx, coll).isNull = true;
      }
      return;
    }

    if (!allowedColls.has(cmpCollation)) return;
    const col = scanCols[colIdx]!;
    const c = get(colIdx, cmpCollation);

    if (op === "IS") {
      const coerced = coerceLiteralForCol(col, litVal);
      if (c.eq !== undefined && compareValues(c.eq, coerced, cmpCollation) !== 0) {
        c.impossible = true;
      } else {
        c.eq = coerced;
      }
      return;
    }
    if (litVal === null) {
      c.impossible = true;
      return;
    }
    const coerced = coerceLiteralForCol(col, litVal);
    if (op === "=") {
      if (c.eq !== undefined && compareValues(c.eq, coerced, cmpCollation) !== 0) {
        c.impossible = true;
      } else {
        c.eq = coerced;
      }
    } else if (op === ">" || op === ">=") {
      c.lowers.push({ value: coerced, inclusive: op === ">=" });
    } else if (op === "<" || op === "<=") {
      c.uppers.push({ value: coerced, inclusive: op === "<=" });
    }
  };

  /**
   * OR は、どの項も同じ列を縛っているときだけ、その列の制約になる。項ごとの制約の和を取る:
   * - どの項も値の集まり (`=` / IN) なら、その和の IN。`a = 1 OR a = 2` は `a IN (1, 2)` と同じ区間になる。
   * - そうでなければ、項ごとの下限のうち最小と、上限のうち最大。ページ送りのカーソル
   *   `c < ? OR (c = ? AND id < ?)` からは `c <= ?` が出る (SQLite も同じ範囲を導く)。
   * OR そのものは残余の条件として行ごとに確かめられるので、ここで出す制約は広すぎてもよく、狭すぎてはならない。
   */
  const applyDisjunction = (or: BoundExpr) => {
    const disjuncts: BoundExpr[] = [];
    const flatten = (e: BoundExpr) => {
      if (e.kind === "binary" && e.op === "OR") {
        flatten(e.left);
        flatten(e.right);
      } else disjuncts.push(e);
    };
    flatten(or);
    if (disjuncts.length > MAX_OR_DISJUNCTS) return;
    const perDisjunct = disjuncts.map((d) => extractColumnConstraints(splitConjuncts(d), scanCols, targetKeySpecs, slotToScanIdx));
    // 当たる行のない項は、和に何も足さない。
    const live = perDisjunct.filter((m) => ![...m.values()].some((c) => c.impossible));
    if (live.length === 0) return;
    for (const key of live[0]!.keys()) {
      const parts = live.map((m) => m.get(key));
      if (parts.some((c) => c === undefined || c.isNull)) continue;
      const cs = parts as ColConstraint[];
      const sep = key.indexOf(":");
      const colIdx = Number(key.slice(0, sep));
      const coll = key.slice(sep + 1) as Collation;
      const target = get(colIdx, coll);
      const valuesOf = (c: ColConstraint) => (c.eq !== undefined ? [c.eq] : c.inValues);
      if (cs.every((c) => valuesOf(c) !== undefined)) {
        const union = new Map<string, SqlValue>();
        for (const c of cs) for (const v of valuesOf(c)!) union.set(tupleHashKey([v], [coll]), v);
        if (union.size > MAX_IN_SPAN_EXPANSION) continue;
        const kept = target.inValues ? target.inValues.filter((v) => union.has(tupleHashKey([v], [coll]))) : [...union.values()];
        if (kept.length === 0) target.impossible = true;
        else target.inValues = kept;
        continue;
      }
      type Bound = { value: SqlValue; inclusive: boolean };
      // 項の中でいちばんきつい下限 (上限)。値の集まりは、いちばん外の値を含む境界になる。
      const boundOf = (c: ColConstraint, side: "lower" | "upper"): Bound | null => {
        const sign = side === "lower" ? 1 : -1;
        let bound: Bound | null = null;
        const tighten = (b: Bound) => {
          const cmp = bound ? compareValues(b.value, bound.value, coll) * sign : 1;
          if (cmp > 0 || (cmp === 0 && !b.inclusive)) bound = b;
        };
        for (const b of side === "lower" ? c.lowers : c.uppers) tighten(b);
        const values = valuesOf(c);
        if (values) tighten({ value: values.reduce((m, v) => (compareValues(v, m, coll) * sign < 0 ? v : m)), inclusive: true });
        return bound;
      };
      for (const side of ["lower", "upper"] as const) {
        const sign = side === "lower" ? 1 : -1;
        const bounds = cs.map((c) => boundOf(c, side));
        if (bounds.some((b) => b === null)) continue;
        // 和の境界は、いちばんゆるい項の境界。
        const loosest = (bounds as Bound[]).reduce((m, b) => {
          const cmp = compareValues(b.value, m.value, coll) * sign;
          return cmp < 0 || (cmp === 0 && b.inclusive) ? b : m;
        });
        (side === "lower" ? target.lowers : target.uppers).push(loosest);
      }
    }
  };

  for (const pred of predicates) {
    if (
      pred.kind === "is_null" &&
      !pred.negated &&
      pred.expr.kind === "col" &&
      (pred.expr.outerDepth ?? 0) === 0
    ) {
      const colIdx = pred.expr.index;
      const allowedColls = targetCollationsByCol.get(colIdx);
      if (allowedColls) {
        for (const coll of allowedColls) {
          get(colIdx, coll).isNull = true;
        }
      }
      continue;
    }

    if (
      pred.kind === "between" &&
      !pred.negated &&
      pred.expr.kind === "col" &&
      (pred.expr.outerDepth ?? 0) === 0
    ) {
      const colIdx = pred.expr.index;
      if (pred.low.kind === "literal" && pred.high.kind === "literal") {
        const collL = resolveComparisonCollation(pred.expr, pred.low);
        const collH = resolveComparisonCollation(pred.expr, pred.high);
        applyBound(colIdx, ">=", pred.low.value, collL);
        applyBound(colIdx, "<=", pred.high.value, collH);
      }
      continue;
    }

    if (
      pred.kind === "in_list" &&
      !pred.negated &&
      pred.expr.kind === "col" &&
      (pred.expr.outerDepth ?? 0) === 0
    ) {
      const colIdx = pred.expr.index;
      const allowedColls = targetCollationsByCol.get(colIdx);
      const cmpColl = exprCollation(pred.expr);
      if (allowedColls && allowedColls.has(cmpColl)) {
        const col = scanCols[colIdx]!;
        if (pred.list.every((it) => it.kind === "literal")) {
          const vals: SqlValue[] = [];
          const seen = new Set<string>();
          for (const it of pred.list) {
            const v = (it as Extract<BoundExpr, { kind: "literal" }>).value;
            if (v !== null) {
              const coerced = coerceLiteralForCol(col, v);
              const hk = tupleHashKey([coerced], [cmpColl]);
              if (!seen.has(hk)) {
                seen.add(hk);
                vals.push(coerced);
              }
            }
          }
          const c = get(colIdx, cmpColl);
          if (vals.length === 0) {
            c.impossible = true;
          } else if (c.inValues) {
            const intersected = c.inValues.filter((v) => seen.has(tupleHashKey([v], [cmpColl])));
            if (intersected.length === 0) c.impossible = true;
            else c.inValues = intersected;
          } else {
            c.inValues = vals;
          }
        }
      }
      continue;
    }

    if (pred.kind === "binary" && pred.op === "OR") {
      applyDisjunction(pred);
      continue;
    }

    if (pred.kind === "binary") {
      const op = pred.op;
      if (op === "=" || op === "<" || op === "<=" || op === ">" || op === ">=" || op === "IS") {
        const coll = resolveComparisonCollation(pred.left, pred.right);
        if (
          pred.left.kind === "col" &&
          (pred.left.outerDepth ?? 0) === 0 &&
          pred.right.kind === "literal"
        ) {
          applyBound(pred.left.index, op, pred.right.value, coll);
        } else if (
          pred.right.kind === "col" &&
          (pred.right.outerDepth ?? 0) === 0 &&
          pred.left.kind === "literal"
        ) {
          applyBound(
            pred.right.index,
            flipOp(op) as "=" | "<" | "<=" | ">" | ">=" | "IS",
            pred.left.value,
            coll,
          );
        }
      }
    }
  }

  // 同じ列の範囲や等値で外れる IN の値は、区間に展開しない (ページ送りの `id IN (...) AND id >= ?` で読み終えた値を読み直さない)。
  for (const [key, c] of byKey) {
    if (!c.inValues || c.impossible) continue;
    const coll = key.slice(key.indexOf(":") + 1) as Collation;
    const kept = c.inValues.filter(
      (v) =>
        (c.eq === undefined || compareValues(v, c.eq, coll) === 0) &&
        c.lowers.every((b) => compareValues(v, b.value, coll) >= (b.inclusive ? 0 : 1)) &&
        c.uppers.every((b) => compareValues(v, b.value, coll) <= (b.inclusive ? 0 : -1)),
    );
    if (kept.length === 0) c.impossible = true;
    else c.inValues = kept;
  }

  return byKey;
}

function maxBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  return compareBytes(a, b) >= 0 ? a : b;
}

function minBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  return compareBytes(a, b) <= 0 ? a : b;
}

/**
 * 接頭辞 `prefix` に対し、単一列 (dir, collation) の範囲制約から Memcomparable 半開区間 [startKey, endKey) を構成する。
 *
 * Carbon Gate 境界規則を厳密に適用:
 * - ASC: `<` / `<=` では NULL (`0x00`) を除外するため下限を `prefixEnd(concat(prefix, [0x00]))` に引き上げる。
 * - DESC: `<` / `<=` では NULL (`0xff`) を除外するため排他上限を `concat(prefix, [0xff])` に制限する。
 * - DESC: `>=` (`enc(a, DESC) <= enc(v, DESC)`) では後続列を切り捨てないよう排他上限に `prefixEnd(concat(prefix, enc(v, DESC)))` を使う。
 */
function buildSingleColSpan(
  prefix: Uint8Array,
  spec: IndexColumnSpec,
  c: ColConstraint,
): KeySpan | null {
  const defaultUpper = prefixEnd(prefix);
  if (!defaultUpper) return null;
  if (c.impossible) return null;

  if (c.isNull) {
    const nullBytes = encodeKeyValue(null, spec.dir, spec.collation);
    const startKey = concatBytes([prefix, nullBytes]);
    const endKey = spec.dir === "DESC" ? defaultUpper : (prefixEnd(startKey) ?? defaultUpper);
    return compareBytes(startKey, endKey) < 0 ? { startKey, endKey } : null;
  }

  if (c.eq !== undefined) {
    const ev = encodeKeyValue(c.eq, spec.dir, spec.collation);
    const startKey = concatBytes([prefix, ev]);
    const endKey = prefixEnd(startKey);
    if (!endKey || compareBytes(startKey, endKey) >= 0) return null;
    return { startKey, endKey };
  }

  let lo: Uint8Array = prefix;
  let hi: Uint8Array = defaultUpper;

  if (spec.dir === "ASC") {
    const nonNullLo = prefixEnd(concatBytes([prefix, new Uint8Array([0x00])]))!;
    if (c.notNull) lo = maxBytes(lo, nonNullLo);
    for (const lower of c.lowers) {
      const ev = encodeKeyValue(lower.value, "ASC", spec.collation);
      const bound = concatBytes([prefix, ev]);
      lo = maxBytes(lo, lower.inclusive ? bound : (prefixEnd(bound) ?? defaultUpper));
    }
    for (const upper of c.uppers) {
      // ASC の < / <= は NULL (0x00) を除外する。
      lo = maxBytes(lo, nonNullLo);
      const ev = encodeKeyValue(upper.value, "ASC", spec.collation);
      const bound = concatBytes([prefix, ev]);
      hi = minBytes(hi, upper.inclusive ? (prefixEnd(bound) ?? defaultUpper) : bound);
    }
  } else {
    // DESC: NULL は 0xff (上限側) に位置し、値の順序が反転する。
    const nonNullHi = concatBytes([prefix, new Uint8Array([0xff])]);
    if (c.notNull) hi = minBytes(hi, nonNullHi);
    for (const lower of c.lowers) {
      // a >= v  <=>  enc(a, DESC) <= enc(v, DESC) -> 排他上限は prefixEnd(prefix + enc(v, DESC))
      // a >  v  <=>  enc(a, DESC) <  enc(v, DESC) -> 排他上限は prefix + enc(v, DESC)
      const ev = encodeKeyValue(lower.value, "DESC", spec.collation);
      const bound = concatBytes([prefix, ev]);
      hi = minBytes(hi, lower.inclusive ? (prefixEnd(bound) ?? defaultUpper) : bound);
    }
    for (const upper of c.uppers) {
      // a <= v  <=>  enc(a, DESC) >= enc(v, DESC) かつ a IS NOT NULL (< 0xff)
      // a <  v  <=>  enc(a, DESC) >  enc(v, DESC) かつ a IS NOT NULL (< 0xff)
      const ev = encodeKeyValue(upper.value, "DESC", spec.collation);
      const bound = concatBytes([prefix, ev]);
      lo = maxBytes(lo, upper.inclusive ? bound : (prefixEnd(bound) ?? defaultUpper));
      hi = minBytes(hi, nonNullHi);
    }
  }

  return compareBytes(lo, hi) < 0 ? { startKey: lo, endKey: hi } : null;
}

function coerceLiteralForAffinity(affinity: Affinity, val: SqlValue): SqlValue {
  if (val === null) return null;
  if (affinity === "INTEGER" || affinity === "REAL" || affinity === "NUMERIC") {
    return applyAffinity(val, "NUMERIC");
  }
  if (affinity === "TEXT") {
    return applyAffinity(val, "TEXT");
  }
  return val;
}

function isNullOrNaN(v: SqlValue): boolean {
  return v === null || (v.tag === "real" && Number.isNaN(v.value));
}

// ---- 部分索引 WHERE 述語の健全な含意判定 ----

function flipComparisonOp(op: BinaryOp): BinaryOp | null {
  switch (op) {
    case "=":
    case "!=":
    case "IS":
    case "IS NOT":
      return op;
    case "<":
      return ">";
    case "<=":
      return ">=";
    case ">":
      return "<";
    case ">=":
      return "<=";
    default:
      return null;
  }
}

/**
 * 部分索引と式索引の照らし合わせのために、純定数の部分式 (`-5` 等) を畳み込む。`COLLATE` と、`CAST(1 AS INTEGER)` のように
 * 親和性を持つ式は残す。どちらも比較の相手の側の値の読み方を決めるので、値だけに畳むと別の条件になる。
 */
function foldPartialWhereConsts(expr: BoundExpr): BoundExpr {
  if (expr.kind === "literal" || expr.kind === "col") return expr;
  const cur = mapChildExprs(expr, foldPartialWhereConsts);
  if (cur.kind === "collate" || exprAffinity(cur) !== null) return cur;
  if (!someExpr(cur, (e) => e.kind === "col" || e.kind === "collate")) {
    try {
      return { kind: "literal", value: evalExprSync(cur, [], EMPTY_EVAL_CTX) };
    } catch {
      return cur;
    }
  }
  return cur;
}

function unwrapColSlot(expr: BoundExpr): number | null {
  let cur = expr;
  while (cur.kind === "collate") cur = cur.expr;
  return cur.kind === "col" && (cur.outerDepth ?? 0) === 0 ? cur.index : null;
}

function extractIsNullSlot(expr: BoundExpr): { readonly slot: number; readonly negated: boolean } | null {
  if (expr.kind === "is_null") {
    const slot = unwrapColSlot(expr.expr);
    return slot !== null ? { slot, negated: expr.negated } : null;
  }
  if (expr.kind === "binary" && (expr.op === "IS" || expr.op === "IS NOT")) {
    const negated = expr.op === "IS NOT";
    if (expr.right.kind === "literal" && expr.right.value === null) {
      const slot = unwrapColSlot(expr.left);
      return slot !== null ? { slot, negated } : null;
    }
    if (expr.left.kind === "literal" && expr.left.value === null) {
      const slot = unwrapColSlot(expr.right);
      return slot !== null ? { slot, negated } : null;
    }
  }
  return null;
}

/** 照合順序の向き (SQLite 7.2) を保ったまま、左右反転比較を含む構造等価性を判定する。 */
function exprEqualsNormalized(a: BoundExpr, b: BoundExpr): boolean {
  if (exprEquals(a, b)) return true;
  const na = extractIsNullSlot(a);
  const nb = extractIsNullSlot(b);
  if (na && nb && na.slot === nb.slot && na.negated === nb.negated) return true;
  if (a.kind === "binary" && b.kind === "binary") {
    const flipped = flipComparisonOp(a.op);
    if (
      flipped !== null &&
      flipped === b.op &&
      resolveComparisonCollation(a.left, a.right) === resolveComparisonCollation(b.left, b.right) &&
      exprEquals(a.left, b.right) &&
      exprEquals(a.right, b.left)
    ) {
      return true;
    }
  }
  return false;
}

type SimpleColPred =
  | {
      readonly kind: "cmp";
      readonly slot: number;
      readonly op: "=" | "!=" | "<" | "<=" | ">" | ">=";
      readonly value: SqlValue;
      readonly collation: Collation;
    }
  | {
      readonly kind: "in";
      readonly slot: number;
      readonly values: readonly SqlValue[];
      readonly collation: Collation;
    };

function extractSimpleColPred(
  expr: BoundExpr,
  affinityBySlot: ReadonlyMap<number, Affinity>,
): SimpleColPred | null {
  if (expr.kind === "binary") {
    const op = expr.op;
    if (op === "=" || op === "!=" || op === "<" || op === "<=" || op === ">" || op === ">=") {
      const coll = resolveComparisonCollation(expr.left, expr.right);
      if (expr.left.kind === "col" && (expr.left.outerDepth ?? 0) === 0 && expr.right.kind === "literal") {
        const aff = affinityBySlot.get(expr.left.index);
        if (!aff || isNullOrNaN(expr.right.value)) return null;
        return {
          kind: "cmp",
          slot: expr.left.index,
          op,
          value: coerceLiteralForAffinity(aff, expr.right.value),
          collation: coll,
        };
      }
      if (expr.right.kind === "col" && (expr.right.outerDepth ?? 0) === 0 && expr.left.kind === "literal") {
        const aff = affinityBySlot.get(expr.right.index);
        const flipped = flipComparisonOp(op) as "=" | "!=" | "<" | "<=" | ">" | ">=";
        if (!aff || isNullOrNaN(expr.left.value)) return null;
        return {
          kind: "cmp",
          slot: expr.right.index,
          op: flipped,
          value: coerceLiteralForAffinity(aff, expr.left.value),
          collation: coll,
        };
      }
    }
    return null;
  }
  if (
    expr.kind === "in_list" &&
    !expr.negated &&
    expr.expr.kind === "col" &&
    (expr.expr.outerDepth ?? 0) === 0 &&
    expr.list.every((it) => it.kind === "literal")
  ) {
    const aff = affinityBySlot.get(expr.expr.index);
    if (!aff) return null;
    const coll = exprCollation(expr.expr);
    const values: SqlValue[] = [];
    for (const it of expr.list) {
      const v = (it as Extract<BoundExpr, { kind: "literal" }>).value;
      if (!isNullOrNaN(v)) values.push(coerceLiteralForAffinity(aff, v));
    }
    return { kind: "in", slot: expr.expr.index, values, collation: coll };
  }
  return null;
}

/** 述語 `q` が真のとき列 `slot` が必ず非 NULL になるか判定する。 */
function predGuaranteesNonNull(q: BoundExpr, slot: number): boolean {
  const isN = extractIsNullSlot(q);
  if (isN && isN.slot === slot && isN.negated) return true;
  if (q.kind === "binary") {
    const { op, left, right } = q;
    if (op === "=" || op === "!=" || op === "<" || op === "<=" || op === ">" || op === ">=") {
      return unwrapColSlot(left) === slot || unwrapColSlot(right) === slot;
    }
    if (op === "IS") {
      if (unwrapColSlot(left) === slot && right.kind === "literal" && right.value !== null) return true;
      if (unwrapColSlot(right) === slot && left.kind === "literal" && left.value !== null) return true;
    }
  }
  if (q.kind === "between" && !q.negated && unwrapColSlot(q.expr) === slot) return true;
  if (q.kind === "in_list" && !q.negated && unwrapColSlot(q.expr) === slot) return true;
  return false;
}

/** `col = qVal` (照合 `qColl`) が単一列述語 `reqPred` を含意するか。 */
function eqValueImpliesSimplePred(
  slot: number,
  qVal: SqlValue,
  qColl: Collation,
  reqPred: SimpleColPred,
): boolean {
  if (reqPred.slot !== slot || reqPred.collation !== qColl) return false;
  if (reqPred.kind === "in") {
    return reqPred.values.some((rv) => compareValues(qVal, rv, qColl) === 0);
  }
  const cmp = compareValues(qVal, reqPred.value, qColl);
  switch (reqPred.op) {
    case "=":
      return cmp === 0;
    case "!=":
      return cmp !== 0;
    case ">":
      return cmp > 0;
    case ">=":
      return cmp >= 0;
    case "<":
      return cmp < 0;
    case "<=":
      return cmp <= 0;
  }
}

/** 単一列述語 `qPred` が単一列述語 `reqPred` を含意するか。 */
function simplePredImplies(qPred: SimpleColPred, reqPred: SimpleColPred): boolean {
  if (qPred.slot !== reqPred.slot || qPred.collation !== reqPred.collation) return false;
  if (qPred.kind === "in") {
    return qPred.values.length > 0 && qPred.values.every((v) => eqValueImpliesSimplePred(qPred.slot, v, qPred.collation, reqPred));
  }
  if (qPred.op === "=") {
    return eqValueImpliesSimplePred(qPred.slot, qPred.value, qPred.collation, reqPred);
  }
  if (reqPred.kind !== "cmp") return false;
  const cmp = compareValues(qPred.value, reqPred.value, qPred.collation);
  if (qPred.op === ">" || qPred.op === ">=") {
    if (reqPred.op === ">") return cmp > 0 || (qPred.op === ">" && cmp === 0);
    if (reqPred.op === ">=") return cmp >= 0;
    if (reqPred.op === "!=") return cmp > 0 || (qPred.op === ">" && cmp === 0);
  }
  if (qPred.op === "<" || qPred.op === "<=") {
    if (reqPred.op === "<") return cmp < 0 || (qPred.op === "<" && cmp === 0);
    if (reqPred.op === "<=") return cmp <= 0;
    if (reqPred.op === "!=") return cmp < 0 || (qPred.op === "<" && cmp === 0);
  }
  return false;
}

/** クエリ側の非否定 `BETWEEN` を `>=` / `<=` の連言へ展開し、比較含意に参加させる。 */
function expandQueryConjuncts(preds: readonly BoundExpr[]): BoundExpr[] {
  const out: BoundExpr[] = [];
  for (const p of preds) {
    for (const c of splitConjuncts(p)) {
      out.push(c);
      if (c.kind === "between" && !c.negated && c.expr.kind === "col" && (c.expr.outerDepth ?? 0) === 0) {
        out.push({ kind: "binary", op: ">=", left: c.expr, right: c.low });
        out.push({ kind: "binary", op: "<=", left: c.expr, right: c.high });
      }
    }
  }
  return out;
}

function impliesPartialExpr(
  queryConjuncts: readonly BoundExpr[],
  req: BoundExpr,
  affinityBySlot: ReadonlyMap<number, Affinity>,
  depth = 0,
): boolean {
  if (depth > 8) return false;
  if (req.kind === "binary" && req.op === "AND") {
    return (
      impliesPartialExpr(queryConjuncts, req.left, affinityBySlot, depth + 1) &&
      impliesPartialExpr(queryConjuncts, req.right, affinityBySlot, depth + 1)
    );
  }
  if (req.kind === "binary" && req.op === "OR") {
    if (
      impliesPartialExpr(queryConjuncts, req.left, affinityBySlot, depth + 1) ||
      impliesPartialExpr(queryConjuncts, req.right, affinityBySlot, depth + 1)
    ) {
      return true;
    }
  }
  if (req.kind === "between" && !req.negated && req.expr.kind === "col" && (req.expr.outerDepth ?? 0) === 0) {
    if (
      impliesPartialExpr(queryConjuncts, { kind: "binary", op: ">=", left: req.expr, right: req.low }, affinityBySlot, depth + 1) &&
      impliesPartialExpr(queryConjuncts, { kind: "binary", op: "<=", left: req.expr, right: req.high }, affinityBySlot, depth + 1)
    ) {
      return true;
    }
  }

  // 1. 直接一致 (左右反転比較・IS NULL 形式差を含む)
  if (queryConjuncts.some((q) => exprEqualsNormalized(q, req))) return true;

  // 2. `col IS NOT NULL` 要求
  const reqIsNull = extractIsNullSlot(req);
  if (reqIsNull && reqIsNull.negated) {
    if (queryConjuncts.some((q) => predGuaranteesNonNull(q, reqIsNull.slot))) return true;
  }

  // 3. 単一列リテラル比較・IN リストの含意
  const reqSimple = extractSimpleColPred(req, affinityBySlot);
  if (reqSimple) {
    for (const q of queryConjuncts) {
      const qSimple = extractSimpleColPred(q, affinityBySlot);
      if (qSimple && simplePredImplies(qSimple, reqSimple)) return true;
    }
  }

  // 4. クエリ側の選言 (`A OR B`) や `col IN (v1, ...)` が全枝で `req` を含意する場合
  for (const q of queryConjuncts) {
    if (q.kind === "binary" && q.op === "OR") {
      if (
        impliesPartialExpr(expandQueryConjuncts([q.left]), req, affinityBySlot, depth + 1) &&
        impliesPartialExpr(expandQueryConjuncts([q.right]), req, affinityBySlot, depth + 1)
      ) {
        return true;
      }
    } else if (
      q.kind === "in_list" &&
      !q.negated &&
      q.expr.kind === "col" &&
      (q.expr.outerDepth ?? 0) === 0 &&
      q.list.every((it) => it.kind === "literal")
    ) {
      const nonNull = q.list.filter((it) => !isNullOrNaN((it as Extract<BoundExpr, { kind: "literal" }>).value));
      if (
        nonNull.length > 0 &&
        nonNull.every((lit) =>
          impliesPartialExpr([{ kind: "binary", op: "=", left: q.expr, right: lit }], req, affinityBySlot, depth + 1),
        )
      ) {
        return true;
      }
    }
  }
  return false;
}

/**
 * 走査 `scan` の述語群が、部分索引の `whereExpr` (物理 `slotIndex` 空間) を健全に含意するか判定する。
 */
function predicatesImplyPartialWhere(
  scan: Extract<LogicalPlan, { kind: "scan" }>,
  table: TableSchema,
  whereExpr: BoundExpr,
): boolean {
  if (scan.predicates.length === 0) return false;
  const slotPreds: BoundExpr[] = [];
  for (const pred of scan.predicates) {
    for (const c of splitConjuncts(pred)) {
      const hasUnsupportedRef = someExpr(
        c,
        (e) =>
          (e.kind === "col" &&
            ((e.outerDepth ?? 0) !== 0 || (scan.columns[e.index]?.slotIndex ?? -1) < 0)) ||
          e.kind === "scalar_subquery" ||
          e.kind === "exists_subquery" ||
          e.kind === "in_subquery",
      );
      if (hasUnsupportedRef) continue;
      slotPreds.push(remapExprCols(c, (i) => scan.columns[i]!.slotIndex));
    }
  }
  if (slotPreds.length === 0) return false;

  const affinityBySlot = new Map<number, Affinity>();
  if (table.rowidMode !== "without_rowid") affinityBySlot.set(0, "INTEGER");
  for (const col of table.columns) affinityBySlot.set(col.slotIndex, col.affinity);

  const queryConjuncts = expandQueryConjuncts(slotPreds);
  const foldedWhere = foldPartialWhereConsts(whereExpr);
  return impliesPartialExpr(queryConjuncts, foldedWhere, affinityBySlot);
}

/** 複数列キー仕様と制約マップから、ソート・重複排除済みの半開区間列 `KeySpan[]` を生成する。 */
function buildSpansForKeySpecs(
  basePrefix: Uint8Array,
  keySpecs: readonly IndexColumnSpec[],
  slotToScanIdx: ReadonlyMap<number, number>,
  constraints: ReadonlyMap<string, ColConstraint>,
  maxSpans: number = MAX_IN_SPAN_EXPANSION,
  maxBytes: number = MAX_IN_SPAN_BYTES,
  /**
   * 項目を、鍵の先頭の列の値で決まる slot に置く索引 (宣言した主キーの索引) の、その slot。basePrefix は slot 0 のヘッダで渡す。
   * 先頭の列の値が決まれば区間をその slot に置き、決まらなければ同じ区間を全部の slot に並べる。
   */
  slotOfFirst?: (first: SqlValue) => number,
): {
  spans: KeySpan[];
  matchedCols: number;
  /** 先頭から単一定数等値 (`=` / `IS NULL` / 1 要素 `IN`) で連続一致した列数。 */
  singleValuePrefixCols: number;
  /** 先頭から等値または `IN (...)` リストで連続一致した列数 (末尾範囲列を含まない)。 */
  eqOrInCols: number;
  isPoint: boolean;
  /** 全列が非 NULL/非 NaN の等値または IN で埋まったときの値タプル列 (厳密点キー符号化用)。 */
  pointTuples?: SqlValue[][];
  impossible: boolean;
} {
  const defaultUpper = prefixEnd(basePrefix);
  if (!defaultUpper) {
    return {
      spans: [],
      matchedCols: 0,
      singleValuePrefixCols: 0,
      eqOrInCols: 0,
      isPoint: false,
      impossible: true,
    };
  }

  // 先頭の列の値が v の区間の頭を、その slot に置く。
  const placed = (i: number, prefix: Uint8Array, v: SqlValue) => (slotOfFirst && i === 0 ? withDataSlot(prefix, slotOfFirst(v)) : prefix);
  // 先頭の列の値が決まらなかった区間を、全部の slot に並べる (slot の昇順に並ぶ)。
  const everySlot = (spans: KeySpan[], firstFixed: boolean): KeySpan[] =>
    slotOfFirst && !firstFixed
      ? SLOT_NUMBERS.flatMap((slot) => spans.map((sp) => ({ startKey: withDataSlot(sp.startKey, slot), endKey: withDataSlot(sp.endKey, slot) })))
      : spans;

  // 先頭列から連続する等値 (および最大 1 列の IN リスト展開) を辿り、最後の列で範囲制約を適用する。
  let prefixes: Uint8Array[] = [basePrefix];
  let tuples: SqlValue[][] | null = [[]];
  let matchedCols = 0;
  let singleValuePrefixCols = 0;
  let sawMultiValue = false;

  for (let i = 0; i < keySpecs.length; i++) {
    const spec = keySpecs[i]!;
    const scanIdx = slotToScanIdx.get(spec.slotIndex);
    if (scanIdx === undefined) break;
    const c = constraints.get(constraintKey(scanIdx, spec.collation));
    if (!c) break;
    if (c.impossible) {
      return {
        spans: [],
        matchedCols: i + 1,
        singleValuePrefixCols,
        eqOrInCols: matchedCols,
        isPoint: false,
        impossible: true,
      };
    }

    if (c.eq !== undefined && !c.isNull) {
      const ev = encodeKeyValue(c.eq, spec.dir, spec.collation);
      prefixes = prefixes.map((p) => placed(i, concatBytes([p, ev]), c.eq!));
      if (isNullOrNaN(c.eq)) tuples = null;
      else if (tuples) tuples = tuples.map((t) => [...t, c.eq!]);
      matchedCols++;
      if (!sawMultiValue) singleValuePrefixCols++;
      continue;
    }
    if (c.isNull) {
      const ev = encodeKeyValue(null, spec.dir, spec.collation);
      prefixes = prefixes.map((p) => placed(i, concatBytes([p, ev]), null));
      tuples = null;
      matchedCols++;
      if (!sawMultiValue) singleValuePrefixCols++;
      continue;
    }
    if (canExpandInValues(c.inValues, prefixes, maxSpans, maxBytes)) {
      const next: Uint8Array[] = [];
      const nextTuples: SqlValue[][] | null = tuples && !c.inValues.some(isNullOrNaN) ? [] : null;
      for (let pi = 0; pi < prefixes.length; pi++) {
        const p = prefixes[pi]!;
        const t = nextTuples ? tuples![pi]! : null;
        for (const v of c.inValues) {
          next.push(placed(i, concatBytes([p, encodeKeyValue(v, spec.dir, spec.collation)]), v));
          if (nextTuples && t) nextTuples.push([...t, v]);
        }
      }
      prefixes = next;
      tuples = nextTuples;
      matchedCols++;
      if (c.inValues.length === 1 && !sawMultiValue) {
        singleValuePrefixCols++;
      } else {
        sawMultiValue = true;
      }
      continue;
    }
    if (c.lowers.length > 0 || c.uppers.length > 0 || c.notNull) {
      const spans: KeySpan[] = [];
      for (const p of prefixes) {
        const sp = buildSingleColSpan(p, spec, c);
        if (sp) spans.push(sp);
      }
      return {
        spans: normalizeSpans(everySlot(spans, i > 0)),
        matchedCols: matchedCols + 1,
        singleValuePrefixCols,
        eqOrInCols: matchedCols,
        isPoint: false,
        impossible: spans.length === 0,
      };
    }
    break;
  }

  const spans: KeySpan[] = [];
  for (const p of prefixes) {
    const endKey = prefixEnd(p);
    if (endKey && compareBytes(p, endKey) < 0) {
      spans.push({ startKey: p, endKey });
    }
  }
  const isPoint = matchedCols === keySpecs.length && spans.length === 1;
  return {
    spans: normalizeSpans(everySlot(spans, matchedCols > 0)),
    matchedCols,
    singleValuePrefixCols,
    eqOrInCols: matchedCols,
    isPoint,
    ...(matchedCols === keySpecs.length && tuples && tuples.length > 0 ? { pointTuples: tuples } : {}),
    impossible: spans.length === 0,
  };
}

/** 区間列を startKey 順に整列し、重なり・隣接区間を統合する。 */
export function normalizeSpans(spans: readonly KeySpan[]): KeySpan[] {
  if (spans.length <= 1) return [...spans];
  const sorted = [...spans].sort((a, b) => compareBytes(a.startKey, b.startKey));
  const merged: KeySpan[] = [sorted[0]!];
  for (let i = 1; i < sorted.length; i++) {
    const cur = sorted[i]!;
    const prev = merged[merged.length - 1]!;
    if (compareBytes(cur.startKey, prev.endKey) <= 0) {
      if (compareBytes(cur.endKey, prev.endKey) > 0) {
        merged[merged.length - 1] = { startKey: prev.startKey, endKey: cur.endKey };
      }
    } else {
      merged.push(cur);
    }
  }
  return merged;
}

/**
 * 索引が scan の必要全列を無損失カバーできるか判定し、出力マッピングを返す。
 * `keyOrderColumns` なら、比較にだけ使う主キーの列 (`orderOnly`) を、一意でない索引の項目の鍵から読んでよい。
 */
function buildCoveringOutputMap(
  scan: Extract<LogicalPlan, { kind: "scan" }>,
  index: IndexSchema,
  keyOrderColumns = false,
): IndexOutputSource[] | null {
  const idxSlotPos = new Map<number, number>();
  for (let i = 0; i < index.keyColumns.length; i++) {
    const { slotIndex: slot, expr } = index.keyColumns[i]!;
    if (!expr && !idxSlotPos.has(slot)) idxSlotPos.set(slot, i);
  }
  // unique 索引 (`u/`) は value = encodeRow([...uniqueValues, ...pkValues]) のため PK 列も無損失カバー可能。
  const pkSlotPos = new Map<number, number>();
  if (index.kind === "unique") {
    for (let i = 0; i < scan.table.pkColumns.length; i++) {
      const slot = scan.table.pkColumns[i]!.slotIndex;
      if (!pkSlotPos.has(slot)) pkSlotPos.set(slot, i);
    }
  }

  const out: IndexOutputSource[] = [];
  for (const col of scan.columns) {
    const ip = idxSlotPos.get(col.slotIndex);
    if (ip !== undefined) {
      out.push({ source: "index_value", index: ip });
      continue;
    }
    const pp = pkSlotPos.get(col.slotIndex);
    if (pp !== undefined) {
      out.push({ source: "pk_value", index: pp });
      continue;
    }
    // 一意でない索引の項目の鍵は「索引の列 ++ 主キーの列」。主キーの値そのものは項目にないが、順は鍵から分かる。
    const kp = keyOrderColumns && col.orderOnly && index.kind !== "unique" ? scan.table.pkColumns.findIndex((k) => k.slotIndex === col.slotIndex) : -1;
    if (kp >= 0) {
      out.push({ source: "pk_key", index: kp });
      continue;
    }
    return null;
  }
  return out;
}

/** 主キーか一意索引の全列が等値か IN で決まる走査の、行数の上限。決まらなければ null。 */
export function pointRowBound(scan: LogicalScan): number | null {
  const whole = conjunctivePointRowBound(scan);
  if (whole !== null) return whole;
  // 組の IN `(a, b) IN ((?, ?), …)` は枝ごとに数える。
  let rows = 0;
  for (const branch of scanAlternatives(scan) ?? [scan]) {
    const n = conjunctivePointRowBound(branch);
    if (n === null) return null;
    rows += n;
  }
  return rows;
}

function conjunctivePointRowBound(scan: LogicalScan): number | null {
  const view = viewIndexedExprs(scan);
  const { slotToScanIdx } = view;
  const uniqueKeys = [
    scan.table.pkColumns,
    ...scan.table.indexes
      .filter((ix) => ix.kind === "unique" && ix.whereExpr === undefined && indexVisibleToQueries(ix))
      .map((ix) => view.keyColumns(ix)),
  ];
  let best: number | null = null;
  for (const specs of uniqueKeys) {
    if (specs.length === 0) continue;
    const cons = extractColumnConstraints(view.predicates, view.columns, specs, slotToScanIdx);
    let rows = 1;
    for (const spec of specs) {
      const si = slotToScanIdx.get(spec.slotIndex);
      const c = si === undefined ? undefined : cons.get(constraintKey(si, spec.collation));
      if (c?.impossible) return 0;
      rows *= c?.eq !== undefined ? 1 : (c?.inValues?.length ?? Infinity);
    }
    if (Number.isFinite(rows)) best = Math.min(best ?? rows, rows);
  }
  return best;
}

type LogicalScan = Extract<LogicalPlan, { kind: "scan" }>;
type AccessPlan = Extract<PhysicalPlan, { kind: "table_scan" | "index_scan" | "index_lookup" }>;

/**
 * 式索引のキーを、走査の列の後ろに足した仮の列として見せた走査。
 *
 * 索引選びは「列に掛かる条件」だけを見る。そこで、索引の式と同じ部分式を仮の列への参照に置き換えた述語の写しと、式の代わりに
 * 仮の列を指すキー列を渡す。区間を狭めるためだけに使い、読んだ行に掛ける条件 (residualFilter) は元の述語のままなので、
 * ここでの見落としは遅くなるだけで、答えは変わらない。仮の列は計画には残らない。
 */
interface IndexView {
  readonly columns: readonly ScanColumnSpec[];
  readonly predicates: readonly BoundExpr[];
  readonly slotToScanIdx: ReadonlyMap<number, number>;
  keyColumns(index: IndexSchema): readonly IndexColumnSpec[];
  /** 走査の列に対する式の中の、索引の式と同じ部分を、仮の列への参照に置き換える。 */
  rewrite(expr: BoundExpr): BoundExpr;
}

function viewIndexedExprs(scan: LogicalScan): IndexView {
  const { table } = scan;
  const slotToScanIdx = new Map<number, number>();
  scan.columns.forEach((c, i) => {
    // 条件が指すのは、文に書かれた列である。並べ替えのために足した同じ slot の列 (orderOnly) は、ここでは見ない。
    if (c.slotIndex >= 0 && !c.orderOnly) slotToScanIdx.set(c.slotIndex, i);
  });
  // 走査の列で書き直した、索引の式。走査が読まない列に依る式は、どの述語にも現れないので見なくてよい。
  const exprs: { readonly expr: BoundExpr; readonly slot: number }[] = [];
  const slotOfKey = new Map<IndexColumnSpec, number>();
  const columns = [...scan.columns];
  for (const index of table.indexes) {
    if (!indexVisibleToQueries(index)) continue;
    for (const key of index.keyColumns) {
      if (!key.expr || someExpr(key.expr.expr, (e) => e.kind === "col" && !slotToScanIdx.has(e.index))) continue;
      const expr = foldPartialWhereConsts(remapExprCols(key.expr.expr, (slot) => slotToScanIdx.get(slot)!));
      let known = exprs.find((e) => exprEquals(e.expr, expr));
      if (!known) {
        known = { expr, slot: table.physicalSlots.length + exprs.length };
        exprs.push(known);
        slotToScanIdx.set(known.slot, columns.length);
        columns.push({
          slotIndex: known.slot, columnId: key.columnId, name: key.expr.text,
          affinity: exprAffinity(expr) ?? "BLOB", collation: exprCollation(expr), isRowid: false,
        });
      }
      slotOfKey.set(key, known.slot);
    }
  }
  if (exprs.length === 0)
    return { columns, predicates: scan.predicates, slotToScanIdx, keyColumns: (index) => index.keyColumns, rewrite: (e) => e };
  const replace = (expr: BoundExpr): BoundExpr => {
    const hit = exprs.find((e) => exprEquals(e.expr, expr));
    return hit ? colRefPreserving(slotToScanIdx.get(hit.slot)!, expr) : mapChildExprs(expr, replace);
  };
  const rewrite = (expr: BoundExpr) => replace(foldPartialWhereConsts(expr));
  return {
    columns,
    // 元の述語も残す。`a > 5` の式索引があっても、a の索引は a > 5 で絞れる。
    predicates: [...scan.predicates, ...scan.predicates.map(rewrite)],
    slotToScanIdx,
    keyColumns: (index) => index.keyColumns.map((k) => (k.expr ? { ...k, slotIndex: slotOfKey.get(k) ?? -1 } : k)),
    rewrite,
  };
}

/** 走査の列に対する式 `expr` が、どれかの索引のキーの式と同じか。 */
export function isIndexedExpr(scan: LogicalScan, expr: BoundExpr): boolean {
  return expr.kind !== "col" && viewIndexedExprs(scan).rewrite(expr).kind === "col";
}

/** 表の全ての行で、式索引が既に評価した式か。書くときに誤りにならなかったのだから、読むときも誤りにならない。 */
export function isEvaluatedOnWrite(scan: LogicalScan, expr: BoundExpr): boolean {
  const indexes = scan.table.indexes.filter((i) => !i.whereExpr && i.keyColumns.some((k) => k.expr));
  return indexes.length > 0 && isIndexedExpr({ ...scan, table: { ...scan.table, indexes } }, expr);
}

interface AccessPlanCandidate {
  /** 読む場所: 全表、主キー、または索引の番号。 */
  readonly path: "full" | "pk" | number;
  readonly score: number;
  readonly plan: AccessPlan;
  /** 等値でも IN でもなく、先頭の列の範囲だけで絞る読み方 (rankRangeReads が、その間の順を決める)。 */
  readonly range?: RangeRead;
}

interface RangeRead {
  /** 主キーの範囲か (行のキー、または宣言した主キーの項目)。 */
  readonly primary: boolean;
  /** 範囲の両側が閉じている (`id > ? AND id <= ?`、`BETWEEN`)。片側だけの範囲より狭いと見なす。 */
  readonly closed: boolean;
  /** 範囲の列の順が、上の LIMIT が欲しい並びである。 */
  readonly ordered: boolean;
}

/**
 * 範囲だけで絞る読み方どうしの順。どちらの範囲が狭いかは、表の統計がないので分からない。点数は、部分索引 (76) > 主キー (74) >
 * 普通の索引 (72) の順で、索引だけで答えられるものはその上にある。主キーの範囲が次のどちらかなら、二次索引の範囲より先にする
 * (SQLite も主キーを選ぶ):
 * - 欲しい並びが主キーの順である (`WHERE id > ? AND … ORDER BY id LIMIT n`)。鍵の順に読めば LIMIT の行数で止まれる。二次索引の
 *   範囲は、当たる項目を全部読んでから上位を選ぶ。
 * - 主キーの範囲は両側が閉じていて、二次索引の範囲は片側だけである (`WHERE id > ? AND id <= ? AND c > ?`)。
 * 主キーの範囲も片側だけで、並びも主キーの順でなければ、今の順のまま (部分索引は、条件で行を絞ってある分だけ狭いと見なす:
 * `WHERE id > ? AND done = 0 AND run_at <= ?`)。主キーの点数は変えないので、等値で絞る索引との順は変わらない。
 */
function rankRangeReads(candidates: readonly AccessPlanCandidate[]): AccessPlanCandidate[] {
  const primary = candidates.find((c) => c.range?.primary);
  if (!primary?.range) return [...candidates];
  const p = primary.range;
  return candidates.map((c) => {
    const r = c.range;
    if (!r || r.primary || c.score < primary.score || !(p.ordered || (p.closed && !r.closed))) return c;
    // 主キーのすぐ下へ。下げたものどうしの順は、元の点数のまま。
    return { ...c, score: primary.score - 1 + c.score / 1_000 };
  });
}

// ---- OR を枝ごとの区間に分ける ----

/** 1 つの走査の OR を分ける枝の上限。超える OR は、区間を狭めずに残余条件として評価する。 */
const MAX_ALTERNATIVES = 1_000;

/** 列と定数の単純な比較で、索引の区間になりうるもの。 */
function isSpanPredicate(e: BoundExpr): boolean {
  const isCol = (x: BoundExpr) => x.kind === "col" && (x.outerDepth ?? 0) === 0;
  switch (e.kind) {
    case "binary":
      return (isCol(e.left) && e.right.kind === "literal") || (isCol(e.right) && e.left.kind === "literal");
    case "is_null":
    case "between":
    case "in_list":
      return !e.negated && isCol(e.expr);
    default:
      return false;
  }
}

/** 式を選言標準形 (枝ごとの連言) にする。枝が max を超えるなら null。 */
function toDisjuncts(e: BoundExpr, max: number): BoundExpr[][] | null {
  if (e.kind !== "binary" || (e.op !== "OR" && e.op !== "AND")) return [[e]];
  const left = toDisjuncts(e.left, max);
  const right = left && toDisjuncts(e.right, max);
  if (!right) return null;
  if (e.op === "OR") return left.length + right.length <= max ? [...left, ...right] : null;
  if (left.length * right.length > max) return null;
  return left.flatMap((l) => right.map((r) => [...l, ...r]));
}

/**
 * 走査の条件にある OR を枝に分け、枝ごとの条件を持つ走査の列にする (和が元の走査)。分けるものがなければ null。
 * 組の境界 `(a, b) < (?, ?)` は `a < ? OR (a = ? AND b < ?)` に、組の IN は `(a = ? AND b = ?) OR …` に束縛されるので、
 * これだけで複合索引の区間になる。索引の列の向きが混ざっていても、枝ごとに区間を作るので正しい。
 */
function scanAlternatives(scan: LogicalScan): LogicalScan[] | null {
  const conjuncts = scan.predicates.flatMap(splitConjuncts);
  let branches: BoundExpr[][] | null = null;
  for (const c of conjuncts) {
    if (c.kind !== "binary" || c.op !== "OR") continue;
    const disjuncts = toDisjuncts(c, MAX_ALTERNATIVES);
    if (!disjuncts || !disjuncts.every((d) => d.some(isSpanPredicate))) continue;
    const prev: BoundExpr[][] = branches ?? [conjuncts];
    if (prev.length * disjuncts.length > MAX_ALTERNATIVES) continue;
    branches = prev.flatMap((b) => disjuncts.map((d) => [...b, ...d]));
  }
  return branches && branches.map((predicates) => ({ ...scan, predicates }));
}

/** 全ての枝が同じ場所を絞って読めるなら、区間の和を読む 1 つの走査にまとめる。 */
function mergeAlternatives(
  base: readonly AccessPlanCandidate[],
  branches: readonly (readonly AccessPlanCandidate[])[],
  residualFilter: BoundExpr | undefined,
): AccessPlanCandidate[] {
  const merged: AccessPlanCandidate[] = [];
  for (const { path } of branches[0]!) {
    if (path === "full") continue;
    const parts = branches.map((b) => b.find((c) => c.path === path));
    if (!parts.every((c) => c !== undefined && (c.plan.kind === "index_lookup" || c.plan.narrowed === true))) continue;
    const plans = parts.map((c) => c!.plan);
    const spans = normalizeSpans(plans.flatMap((p) => p.spans));
    if (spans.length > MAX_IN_SPAN_EXPANSION) continue;
    const score = Math.min(...parts.map((c) => c!.score)) + 0.5;
    const basePlan = base.find((c) => c.path === path)?.plan;
    // 全ての枝に共通の等値だけが、並び順の判断に使える固定の接頭辞になる。
    const singleValuePrefixCols = basePlan && "singleValuePrefixCols" in basePlan ? basePlan.singleValuePrefixCols : 0;
    const first = plans[0]!;
    if (first.kind === "table_scan") {
      const tables = plans.filter((p) => p.kind === "table_scan");
      if (tables.some((p) => p.slotSpans)) {
        // 範囲の枝がある。Coprocessor に渡す区間は枝ごとの和で、Worker が自分で読むときは表の全体になる。
        const slotSpans = normalizeSpans(tables.flatMap((p) => p.slotSpans ?? p.spans));
        if (slotSpans.length > MAX_IN_SPAN_EXPANSION) continue;
        merged.push({
          path,
          score,
          plan: { ...first, spans: [encodeDataTableSpan(first.table.tableId)], exactHeaderMatched: false, slotSpans, singleValuePrefixCols, residualFilter },
        });
      } else {
        merged.push({ path, score, plan: { ...first, spans, singleValuePrefixCols, residualFilter } });
      }
    } else if (first.kind === "index_scan") {
      merged.push({ path, score, plan: { ...first, spans, singleValuePrefixCols, residualFilter } });
    } else {
      const { pointKeys: _p, ...rest } = first;
      const pointKeys = plans.flatMap((p) => (p.kind === "index_lookup" && p.pointKeys ? [p.pointKeys] : []));
      merged.push({
        path,
        score,
        plan: {
          ...rest,
          spans,
          ...(pointKeys.length === plans.length ? { pointKeys: dedupeSortedKeys(pointKeys.flat()) } : {}),
          singleValuePrefixCols,
          residualFilter,
        },
      });
    }
  }
  return merged;
}

/** 上位の TopN が欲しい並び: 最初の ORDER BY の列と、その照合。 */
export interface OrderHint {
  readonly slotIndex: number;
  readonly collation: Collation;
}

export function selectAccessPathForScan(
  scan: LogicalScan,
  disableOptimizations: boolean,
  /**
   * 指定があれば、その並びで読める索引を優先する。ただし、条件が索引の等値の接頭辞で使い切られているときだけ
   * (残る条件があると、当たる行に行き着くまでに索引をどれだけ進むか分からない)。
   */
  orderHint?: OrderHint,
): PhysicalPlan {
  const empty: PhysicalPlan = { kind: "empty", schema: scan.schema };
  const base = accessCandidates(scan, disableOptimizations, orderHint);
  if (base === "empty") return empty;
  let candidates = base;
  const alternatives = disableOptimizations ? null : scanAlternatives(scan);
  if (alternatives) {
    const branches = alternatives.map((s) => accessCandidates(s, false)).filter((c) => c !== "empty");
    if (branches.length === 0) return empty;
    candidates = [...base, ...mergeAlternatives(base, branches, combineConjuncts(scan.predicates))];
  }
  return candidates.reduce((best, c) => (c.score > best.score ? c : best)).plan;
}

/**
 * 索引のキーの列の並び。一意でない索引のキーの後ろには必ず主キーが付くので、`(created_at, id)` の境界や並び順は
 * `created_at` だけの索引でも使える (SQLite の索引の後ろに付く rowid と同じ)。
 */
export function indexKeySpecs(
  table: TableSchema,
  index: IndexSchema,
  keyColumns: readonly IndexColumnSpec[] = index.keyColumns,
): readonly IndexColumnSpec[] {
  return index.kind === "unique" ? keyColumns : [...keyColumns, ...table.pkColumns];
}

/** 走査 1 つの、読む場所の候補を集める。条件が矛盾していて 1 行も当たらないなら "empty"。 */
function accessCandidates(scan: LogicalScan, disableOptimizations: boolean, orderHint?: OrderHint): AccessPlanCandidate[] | "empty" {
  const table = scan.table;
  const outputSlots = scan.columns.map((c) => c.slotIndex);
  const residualFilter = combineConjuncts(scan.predicates);

  // 全表走査も表の区間 `[d|tableId, d|(tableId+1))` だけを読む。区間内にはローカル索引も交互に並ぶので、
  // 行データ (kind = 0) の選別は Coprocessor のヘッダ検査に任せる (exactHeaderMatched = false)。
  const fullScanPlan: AccessPlan = {
    kind: "table_scan",
    table,
    spans: [encodeDataTableSpan(table.tableId)],
    exactHeaderMatched: false,
    outputSlots,
    residualFilter,
    schema: scan.schema,
  };

  // 欲しい並びが主キーの順なら、表を slot ごとに頭出しして併合すれば LIMIT の行数で止まれる。索引を端から端まで読む
  // 計画 (索引だけで答える全件走査 25) より先に選ぶ。条件で絞れる索引 (50 以上) は、そちらを選ぶ。
  const pk0 = table.pkColumns[0];
  const keyOrdered =
    orderHint !== undefined &&
    pk0 !== undefined &&
    pk0.slotIndex === orderHint.slotIndex &&
    pk0.collation === orderHint.collation &&
    table.fts === undefined;
  const full: AccessPlanCandidate = { path: "full", score: keyOrdered ? 30 : 10, plan: fullScanPlan };
  if (disableOptimizations) return [full];

  const view = viewIndexedExprs(scan);
  const { slotToScanIdx } = view;

  const candidates: AccessPlanCandidate[] = [full];

  /**
   * 索引が、欲しい並びで読めて、条件を使い切っているか。使い切っている、とは: どの条件も、等値で決まる接頭辞の列への
   * 等値・IS NULL か、並びの列への IS NOT NULL であること。そのとき、索引の順に読んだ行はどれも答えの行になる。
   */
  const providesOrder = (keySpecs: readonly IndexColumnSpec[], prefixCols: number): boolean => {
    const next = keySpecs[prefixCols];
    if (!orderHint || !next || next.slotIndex !== orderHint.slotIndex || next.collation !== orderHint.collation) return false;
    const prefix = keySpecs.slice(0, prefixCols);
    return scan.predicates.every((p) => {
      if (p.kind === "is_null" && p.negated) {
        return p.expr.kind === "col" && (p.expr.outerDepth ?? 0) === 0 && scan.columns[p.expr.index]?.slotIndex === next.slotIndex;
      }
      const alone = extractColumnConstraints([p], scan.columns, prefix, slotToScanIdx);
      return [...alone.values()].some((c) => (c.eq !== undefined || c.isNull) && !c.impossible);
    });
  };
  /** 並びの列への IS NOT NULL を、区間から NULL を外す制約にする。 */
  const withOrderNotNull = (constraints: Map<string, ColConstraint>, spec: IndexColumnSpec): Map<string, ColConstraint> => {
    const idx = slotToScanIdx.get(spec.slotIndex);
    const asked = scan.predicates.some(
      (p) => p.kind === "is_null" && p.negated && p.expr.kind === "col" && (p.expr.outerDepth ?? 0) === 0 && p.expr.index === idx,
    );
    if (!asked || idx === undefined) return constraints;
    const key = constraintKey(idx, spec.collation);
    const out = new Map(constraints);
    out.set(key, { ...(out.get(key) ?? { lowers: [], uppers: [] }), notNull: true });
    return out;
  };

  // 1. 主キー (`d/`) アクセス候補 (pk[0] の等値または IN が揃うときのみ slot を特定可能)
  if (table.pkColumns.length > 0 && scan.predicates.length > 0) {
    const pkConstraints = extractColumnConstraints(
      scan.predicates,
      scan.columns,
      table.pkColumns,
      slotToScanIdx,
    );
    const pk0 = table.pkColumns[0]!;
    const pk0ScanIdx = slotToScanIdx.get(pk0.slotIndex);
    const pk0Con =
      pk0ScanIdx !== undefined
        ? pkConstraints.get(constraintKey(pk0ScanIdx, pk0.collation))
        : undefined;

    if (pk0Con?.impossible) {
      return "empty";
    }

    const pk0Values: SqlValue[] | null =
      pk0Con?.eq !== undefined
        ? [pk0Con.eq]
        : pk0Con?.isNull
          ? [null]
          : canExpandInValues(pk0Con?.inValues, [new Uint8Array(16)], MAX_IN_SPAN_EXPANSION, MAX_IN_SPAN_BYTES)
            ? pk0Con!.inValues
            : null;

    if (pk0Values !== null) {
      const spans: KeySpan[] = [];
      let totalMatched = 1;
      let isPoint = true;
      // 主キーの全列が等値か IN で決まっている。当たる行は、区間の数までと分かっている。
      let allPoints = true;
      // 1 つの値で固定された、主キーの先頭からの列の数。その後ろの列の順に行が並ぶ。
      let fixedCols = pk0Values.length === 1 ? 1 : 0;
      let pkEqCols = 1;
      const tailMaxSpans = Math.max(1, Math.floor(MAX_IN_SPAN_EXPANSION / pk0Values.length));
      const tailMaxBytes = Math.max(1024, Math.floor(MAX_IN_SPAN_BYTES / pk0Values.length));
      for (const v0 of pk0Values) {
        const slot = slotOf(table, v0, pk0.collation);
        const hdr = encodeDataSlotPrefix(table.tableId, slot);
        const prefixWithPk0 = concatBytes([hdr, encodeKeyValue(v0, pk0.dir, pk0.collation)]);
        if (table.pkColumns.length === 1) {
          const endKey = prefixEnd(prefixWithPk0);
          if (endKey && compareBytes(prefixWithPk0, endKey) < 0) {
            spans.push({ startKey: prefixWithPk0, endKey });
          }
        } else {
          const tailRes = buildSpansForKeySpecs(
            prefixWithPk0,
            table.pkColumns.slice(1),
            slotToScanIdx,
            pkConstraints,
            tailMaxSpans,
            tailMaxBytes,
          );
          if (!tailRes.impossible) {
            spans.push(...tailRes.spans);
            if (fixedCols > 0) fixedCols = 1 + tailRes.singleValuePrefixCols;
            totalMatched = Math.max(totalMatched, 1 + tailRes.matchedCols);
            if (!tailRes.isPoint) isPoint = false;
            if (tailRes.eqOrInCols !== table.pkColumns.length - 1 || tailRes.matchedCols !== tailRes.eqOrInCols) allPoints = false;
            pkEqCols = Math.max(pkEqCols, 1 + tailRes.eqOrInCols);
          }
        }
      }
      const norm = normalizeSpans(spans);
      if (norm.length === 0) return "empty";
      // 行数の上限が分かっている読み方は、何行当たるか分からない索引の区間より先に選ぶ
      // (`id IN (...) AND status = ?` で、当たりの多い status の索引を読まない)。
      const score = isPoint && norm.length === 1 ? 100 : allPoints ? 99 : 75 + totalMatched * 5;
      candidates.push({
        path: "pk",
        score,
        plan: {
          kind: "table_scan",
          table,
          spans: norm,
          exactHeaderMatched: true,
          narrowed: true,
          singleValuePrefixCols: fixedCols,
          eqCols: pkEqCols,
          outputSlots,
          residualFilter,
          schema: scan.schema,
        },
      });
    } else if (pk0Con && (pk0Con.lowers.length > 0 || pk0Con.uppers.length > 0)) {
      // 主キーの先頭の列の範囲 (`id > ?`、`id BETWEEN ? AND ?`)。行は slot に散っているが、1 つの slot の中は主キーの順
      // なので、同じ範囲を slot の数だけ並べれば、当たる行だけを読める。
      // 区間は 1 つの slot の分だけ作り、ほかの slot には鍵の slot を替えて写す (slot の昇順に並ぶので、そのまま正規形)。
      const first = buildSpansForKeySpecs(encodeDataSlotPrefix(table.tableId, 0), table.pkColumns, slotToScanIdx, pkConstraints, 4, 4_096);
      if (first.impossible) return "empty";
      const inSlot = normalizeSpans(first.spans);
      if (inSlot.length === 0) return "empty";
      const norm = SLOT_NUMBERS.flatMap((slot) =>
        inSlot.map((s): KeySpan => ({ startKey: withDataSlot(s.startKey, slot), endKey: withDataSlot(s.endKey, slot) })),
      );
      const matched = first.matchedCols;
      if (matched > 0) {
        // 等値で絞る索引 (75 以上) より下、範囲で絞る索引 (72) より上: 行を直に読むので、索引引きより安い。
        candidates.push({
          path: "pk",
          score: 74,
          plan: { ...fullScanPlan, narrowed: true, slotSpans: norm },
          range: { primary: true, closed: pk0Con.lowers.length > 0 && pk0Con.uppers.length > 0, ordered: keyOrdered },
        });
      }
    }
  }

  // 2. 二次索引 (`u/` / `g/` / `local d/`) アクセス候補
  for (const index of table.indexes) {
    // F1 (Q4): public 以外の索引は投入途中・撤去途中なので、計画から見えない。
    // 部分索引はクエリ述語が `index.whereExpr` を健全に含意するときのみ候補にする。
    if (!indexVisibleToQueries(index) || index.keyColumns.length === 0) continue;
    const isPartial = index.whereExpr !== undefined;
    if (isPartial && !predicatesImplyPartialWhere(scan, table, index.whereExpr!)) continue;
    const keySpecs = indexKeySpecs(table, index, view.keyColumns(index));
    const idxConstraints = extractColumnConstraints(view.predicates, view.columns, keySpecs, slotToScanIdx);
    const coveringMap = buildCoveringOutputMap(scan, index, true);

    if (index.kind === "local") {
      // ローカル索引は先頭列 (= pk[0]) の等値/IN が必要
      const c0 = keySpecs[0]!;
      const c0Idx = slotToScanIdx.get(c0.slotIndex);
      const c0Con =
        c0Idx !== undefined ? idxConstraints.get(constraintKey(c0Idx, c0.collation)) : undefined;
      if (c0Con?.impossible) return "empty";
      const c0Vals: SqlValue[] | null =
        c0Con?.eq !== undefined
          ? [c0Con.eq]
          : c0Con?.isNull
            ? [null]
            : canExpandInValues(c0Con?.inValues, [new Uint8Array(16)], MAX_IN_SPAN_EXPANSION, MAX_IN_SPAN_BYTES)
              ? c0Con!.inValues
              : null;
      if (!c0Vals) continue;

      const spans: KeySpan[] = [];
      let matchedCols = 1;
      let eqOrInCols = 1;
      let singlePrefixCols = c0Vals.length === 1 ? 1 : 0;
      const tailMaxSpans = Math.max(1, Math.floor(MAX_IN_SPAN_EXPANSION / c0Vals.length));
      const tailMaxBytes = Math.max(1024, Math.floor(MAX_IN_SPAN_BYTES / c0Vals.length));
      for (const v0 of c0Vals) {
        const slot = slotOf(table, v0, c0.collation);
        const hdr = encodeLocalIndexPrefix(table.tableId, slot, index.indexId);
        const prefixWith0 = concatBytes([hdr, encodeKeyValue(v0, c0.dir, c0.collation)]);
        const tailRes = buildSpansForKeySpecs(
          prefixWith0,
          keySpecs.slice(1),
          slotToScanIdx,
          idxConstraints,
          tailMaxSpans,
          tailMaxBytes,
        );
        if (!tailRes.impossible) {
          spans.push(...tailRes.spans);
          matchedCols = Math.max(matchedCols, 1 + tailRes.matchedCols);
          eqOrInCols = Math.max(eqOrInCols, 1 + tailRes.eqOrInCols);
          if (c0Vals.length === 1) {
            singlePrefixCols = Math.max(singlePrefixCols, 1 + tailRes.singleValuePrefixCols);
          }
        }
      }
      const norm = normalizeSpans(spans);
      if (norm.length === 0) return "empty";
      const baseScore = (coveringMap ? 82 : 68) + (isPartial ? 4 : 0);
      const colScore = Math.min(
        13,
        singlePrefixCols * 5 +
          (eqOrInCols - singlePrefixCols) * 4 +
          (matchedCols > eqOrInCols ? 2 : 0),
      );
      candidates.push({
        path: index.indexId,
        score: baseScore + colScore,
        plan: coveringMap
          ? {
              kind: "index_scan",
              table,
              index,
              spans: norm,
              reverse: false,
              exactHeaderMatched: true,
              singleValuePrefixCols: singlePrefixCols,
              narrowed: true,
              keyConstrained: true,
              eqCols: eqOrInCols,
              outputMap: coveringMap,
              residualFilter,
              schema: scan.schema,
            }
          : {
              kind: "index_lookup",
              table,
              index,
              spans: norm,
              singleValuePrefixCols: singlePrefixCols,
              keyConstrained: true,
              eqCols: eqOrInCols,
              reverse: false,
              exactHeaderMatched: true,
              outputSlots,
              residualFilter,
              schema: scan.schema,
            },
      });
      continue;
    }

    // グローバル索引 (`g/`)、一意索引 (`u/`)、宣言した主キーの索引 (行と同じ `d/` の、鍵の先頭の列のハッシュの slot)
    const keyed = isKeyIndex(index);
    const slotOfFirst = keyed ? (first: SqlValue) => hashSlotOf(first, keySpecs[0]!.collation) : undefined;
    const hdr = keyed
      ? encodeLocalIndexPrefix(table.tableId, 0, index.indexId)
      : index.kind === "unique"
        ? encodeUniqueIndexPrefix(table.tableId, index.indexId)
        : encodeGlobalIndexPrefix(table.tableId, index.indexId);
    const spansFor = (cons: ReadonlyMap<string, ColConstraint>) =>
      buildSpansForKeySpecs(hdr, keySpecs, slotToScanIdx, cons, MAX_IN_SPAN_EXPANSION, MAX_IN_SPAN_BYTES, slotOfFirst);
    let spanRes = spansFor(idxConstraints);
    if (spanRes.impossible) return "empty";
    // 欲しい並びで読める索引。等値で決まる接頭辞の次の列が並びの列で、条件を使い切っている。
    // 宣言した主キーの索引は、先頭の列が決まらなければ slot ごとに分かれている。その並びは slot を併合して読む
    // (optimizer-physical の matchIndexOrder) ので、ここでも並びを持つ索引として扱う。
    const ordered = !isPartial && spanRes.eqOrInCols === spanRes.singleValuePrefixCols && providesOrder(keySpecs, spanRes.singleValuePrefixCols);
    if (ordered) {
      const next = keySpecs[spanRes.singleValuePrefixCols]!;
      const narrowed = spansFor(withOrderNotNull(idxConstraints, next));
      if (!narrowed.impossible) spanRes = { ...narrowed, matchedCols: Math.max(narrowed.matchedCols, spanRes.matchedCols) };
    }
    // 部分索引はキー列制約 0 本でも `whereExpr` により十分絞り込まれているため非カバーでも候補にする。
    if (spanRes.matchedCols === 0 && !coveringMap && !isPartial && !ordered) continue;

    let score: number;
    if (ordered && !(index.kind === "unique" && spanRes.isPoint)) {
      // 索引の順に読んだ行がそのまま答えなので、LIMIT の行数だけ読めば止まる。行数の上限が分かる読み方の次に良い。
      score = coveringMap ? 96.5 : 96;
    } else if (index.kind === "unique" && spanRes.isPoint) {
      score = (coveringMap ? 98 : 94) + (isPartial ? 1 : 0);
    } else if (index.kind === "unique" && spanRes.pointTuples) {
      // 一意索引の全列が IN で決まっている。当たる行は、値の組の数までと分かっている。
      score = coveringMap ? 97.5 : 93.5;
    } else if (spanRes.matchedCols > 0) {
      // 等値・IN 接頭辞を半開の範囲走査 (`id > ?`) より高く評価し、`WHERE paper_id = ? AND id > ?` で
      // 全表に近い `id > ?` より選択的な `paper_id = ?` を優先する。
      const colScore = Math.min(
        12,
        spanRes.singleValuePrefixCols * 5 +
          (spanRes.eqOrInCols - spanRes.singleValuePrefixCols) * 4 +
          (spanRes.matchedCols > spanRes.eqOrInCols ? 2 : 0),
      );
      score = (coveringMap ? 85 : 70) + colScore + (isPartial ? 4 : 0);
    } else if (isPartial) {
      // 部分索引の絞り込み走査 (全表走査 10・非部分カバー走査 25 より優先し、キー列一致 72+ より下)
      score = coveringMap ? 60 : 50;
    } else {
      // 全件カバーリング索引走査 (d/ 広域走査より g/u の単一テーブル範囲のほうが有利)
      score = 25;
    }

    // 先頭の列の範囲だけで絞っている。
    const k0 = keySpecs[0]!;
    const k0Idx = slotToScanIdx.get(k0.slotIndex);
    const k0Con = k0Idx !== undefined ? idxConstraints.get(constraintKey(k0Idx, k0.collation)) : undefined;
    const range: RangeRead | undefined =
      spanRes.matchedCols > 0 && spanRes.eqOrInCols === 0 && k0Con
        ? {
            primary: keyed,
            closed: k0Con.lowers.length > 0 && k0Con.uppers.length > 0,
            ordered: orderHint !== undefined && k0.slotIndex === orderHint.slotIndex && k0.collation === orderHint.collation,
          }
        : undefined;

    const uniquePointKeys =
      !coveringMap && index.kind === "unique" && spanRes.pointTuples && spanRes.pointTuples.length > 0
        ? dedupeSortedKeys(spanRes.pointTuples.map((vals) => encodeUniquePointKey(table, index, vals)))
        : undefined;

    candidates.push({
      path: index.indexId,
      score,
      ...(range ? { range } : {}),
      plan: coveringMap
        ? {
            kind: "index_scan",
            table,
            index,
            spans: spanRes.spans,
            reverse: false,
            exactHeaderMatched: true,
            singleValuePrefixCols: spanRes.singleValuePrefixCols,
            narrowed: spanRes.matchedCols > 0 || index.whereExpr !== undefined,
            keyConstrained: spanRes.matchedCols > 0,
            eqCols: spanRes.eqOrInCols,
            outputMap: coveringMap,
            residualFilter,
            schema: scan.schema,
          }
        : {
            kind: "index_lookup",
            table,
            index,
            spans: spanRes.spans,
            ...(uniquePointKeys ? { pointKeys: uniquePointKeys } : {}),
            singleValuePrefixCols: spanRes.singleValuePrefixCols,
            keyConstrained: spanRes.matchedCols > 0,
            eqCols: spanRes.eqOrInCols,
            reverse: false,
            exactHeaderMatched: true,
            outputSlots,
            residualFilter,
            schema: scan.schema,
          },
    });
  }

  return rankRangeReads(candidates);
}

/** バイトキー列を昇順に並べ、重複を除く。 */
export function dedupeSortedKeys(keys: readonly Uint8Array[]): Uint8Array[] {
  if (keys.length <= 1) return [...keys];
  const sorted = [...keys].sort(compareBytes);
  const out: Uint8Array[] = [sorted[0]!];
  for (let i = 1; i < sorted.length; i++) {
    if (compareBytes(sorted[i]!, out[out.length - 1]!) !== 0) out.push(sorted[i]!);
  }
  return out;
}

/**
 * 比較親和性 `cmpAff` が右列の保存済み値 (宣言親和性 `colAff` 適用済み) の型を変えないか判定する。
 * 例: `TEXT` 列に `'1'` が入っていて `INT = TEXT` (`cmpAff = "NUMERIC"`) のときは `encodeKeyValue(1)` で
 * `'1'` を見落とすため false を返し、HashJoin へフォールバックさせる。
 */
function canProbeColumnWithAffinity(colAff: Affinity, cmpAff: "NUMERIC" | "TEXT" | null): boolean {
  if (cmpAff === null) return true;
  if (cmpAff === "NUMERIC") return colAff === "INTEGER" || colAff === "REAL" || colAff === "NUMERIC";
  return colAff === "TEXT";
}

/**
 * 等値結合の右側ベース表スキャンに対して、`IndexLookupJoin` で使える最も選択的な PK / 公開済み索引を選ぶ
 * (部分索引は右側の静的述語が `index.whereExpr` を含意するときのみ候補にする)。
 * 右側単体の定数述語で既に PK/一意索引の点引きが決まっている場合は null を返し、既存の HashJoin を維持する。
 */
export function selectLookupAccessForJoin(
  scan: Extract<LogicalPlan, { kind: "scan" }>,
  rightKeys: readonly BoundExpr[],
  keyCollations: readonly Collation[],
  keyAffinities: readonly { readonly left: Affinity | null; readonly right: Affinity | null }[],
): JoinLookupTarget | null {
  const table = scan.table;
  const outputSlots = scan.columns.map((c) => c.slotIndex);
  const view = viewIndexedExprs(scan);
  const { slotToScanIdx } = view;

  // 右側の列 (か、式索引のキーと同じ式) ごとの (slotIndex:collation -> joinKeyIdx) マップを構築 (親和性・照合が厳密に安全な鍵のみ)。
  const joinKeyBySlotColl = new Map<string, number>();
  for (let i = 0; i < rightKeys.length; i++) {
    const rk = view.rewrite(rightKeys[i]!);
    if (rk.kind !== "col" || (rk.outerDepth ?? 0) !== 0) continue;
    const col = view.columns[rk.index];
    if (!col || col.slotIndex < 0) continue;
    const aff = keyAffinities[i]!;
    if (!canProbeColumnWithAffinity(col.affinity, comparisonAffinity(aff.left, aff.right))) continue;
    const k = `${col.slotIndex}:${keyCollations[i]!}`;
    if (!joinKeyBySlotColl.has(k)) joinKeyBySlotColl.set(k, i);
  }
  if (joinKeyBySlotColl.size === 0) return null;

  const matchPrefix = (
    keySpecs: readonly IndexColumnSpec[],
    staticConstraints: ReadonlyMap<string, ColConstraint>,
  ): { sources: LookupKeySource[]; joinCount: number; staticFull: boolean; impossible: boolean } => {
    const sources: LookupKeySource[] = [];
    let joinCount = 0;
    let staticPrefix = 0;
    let staticBroken = false;
    for (const spec of keySpecs) {
      const scanIdx = slotToScanIdx.get(spec.slotIndex);
      const c = scanIdx !== undefined ? staticConstraints.get(constraintKey(scanIdx, spec.collation)) : undefined;
      if (c?.impossible) return { sources: [], joinCount: 0, staticFull: false, impossible: true };
      const jk = joinKeyBySlotColl.get(`${spec.slotIndex}:${spec.collation}`);
      if (jk !== undefined) {
        sources.push({ kind: "join_key", joinKeyIdx: jk });
        joinCount++;
        if (!staticBroken && c?.eq !== undefined && !c.isNull && !isNullOrNaN(c.eq)) staticPrefix++;
        else staticBroken = true;
        continue;
      }
      if (c?.eq !== undefined && !c.isNull && !isNullOrNaN(c.eq)) {
        sources.push({ kind: "const", value: c.eq });
        if (!staticBroken) staticPrefix++;
        continue;
      }
      break;
    }
    return {
      sources,
      joinCount,
      staticFull: keySpecs.length > 0 && staticPrefix === keySpecs.length,
      impossible: false,
    };
  };

  interface LookupCandidate {
    readonly score: number;
    readonly joinCount: number;
    readonly kindRank: number; // pk=3, unique=2, local=1, global=0
    readonly target: JoinLookupTarget;
  }
  const candidates: LookupCandidate[] = [];

  if (table.pkColumns.length > 0) {
    const pkCons =
      scan.predicates.length > 0
        ? extractColumnConstraints(scan.predicates, scan.columns, table.pkColumns, slotToScanIdx)
        : new Map<string, ColConstraint>();
    const m = matchPrefix(table.pkColumns, pkCons);
    if (m.impossible) return null;
    if (m.staticFull) return null;
    if (m.joinCount > 0) {
      const isExactPoint = m.sources.length === table.pkColumns.length;
      candidates.push({
        score: isExactPoint ? 100 : 75 + m.sources.length * 5,
        joinCount: m.joinCount,
        kindRank: 3,
        target: { table, keySources: m.sources, isExactPoint, outputSlots, schema: scan.schema },
      });
    }
  }

  for (const index of table.indexes) {
    if (!indexVisibleToQueries(index) || index.keyColumns.length === 0) continue;
    const isPartial = index.whereExpr !== undefined;
    if (isPartial && !predicatesImplyPartialWhere(scan, table, index.whereExpr!)) continue;
    const keyColumns = view.keyColumns(index);
    const idxCons =
      scan.predicates.length > 0
        ? extractColumnConstraints(view.predicates, view.columns, keyColumns, slotToScanIdx)
        : new Map<string, ColConstraint>();
    const m = matchPrefix(keyColumns, idxCons);
    if (m.impossible) return null;
    if (index.kind === "unique" && m.staticFull) return null;
    if (m.joinCount === 0) continue;
    const coveringMap = buildCoveringOutputMap(scan, index);
    const isExactPoint = index.kind === "unique" && m.sources.length === index.keyColumns.length;
    const score =
      (isExactPoint
        ? coveringMap
          ? 98
          : 94
        : (index.kind === "local" ? (coveringMap ? 82 : 68) : coveringMap ? 85 : 70) + m.sources.length * 3) +
      (isPartial ? 4 : 0);
    candidates.push({
      score,
      joinCount: m.joinCount,
      kindRank: index.kind === "unique" ? 2 : index.kind === "local" ? 1 : 0,
      target: {
        table,
        index,
        keySources: m.sources,
        isExactPoint,
        ...(coveringMap ? { coveringMap } : {}),
        outputSlots,
        schema: scan.schema,
      },
    });
  }

  if (candidates.length === 0) return null;
  candidates.sort((a, b) => b.score - a.score || b.joinCount - a.joinCount || b.kindRank - a.kindRank);
  const { target } = candidates[0]!;
  // 右側が定数の条件だけで数行に決まっている (主キーの IN など) なら、何行当たるか分からない索引では引かない。
  return target.isExactPoint || pointRowBound(scan) === null ? target : null;
}

// ---- 列をまたぐ OR: 項ごとの読取の和 ----

type ScanPlan = Extract<LogicalPlan, { kind: "scan" }>;

/** 索引ごとの読取の和に直す OR の、項の数の上限。 */
const MAX_UNION_BRANCHES = 4;

function flattenOr(e: BoundExpr, out: BoundExpr[] = []): BoundExpr[] {
  if (e.kind === "binary" && e.op === "OR") {
    flattenOr(e.left, out);
    flattenOr(e.right, out);
  } else out.push(e);
  return out;
}

/**
 * 読み方の良さ。3: 当たる行数の上限が分かっている。2 台: 主キーか索引の列への条件で絞れている
 * (等値か IN で決まる列が多いほど良い。範囲だけなら 2)。1: 表か索引を読み切る (部分索引を条件なしで読むものも、ここ)。
 */
export function accessLevel(scan: ScanPlan, access: PhysicalPlan): number {
  // 連言だけで主キーか一意索引の全列が決まっていれば、その点読みが選ばれている。OR の項ごとの上限の和 (pointRowBound) は
  // 条件の性質で、読み方がそれを使っているとは限らない。
  if (access.kind === "empty" || conjunctivePointRowBound(scan) !== null) return 3;
  const constrained =
    access.kind === "index_lookup" || access.kind === "index_scan"
      ? access.keyConstrained === true
      : access.kind === "table_scan" && access.narrowed === true;
  return constrained ? 2 + Math.min((access as { eqCols?: number }).eqCols ?? 0, 9) / 10 : 1;
}

/**
 * 列をまたぐ OR (`email = ? OR name = ?`) を、項ごとの読取の和に直す。
 *
 * 走査 1 つは索引を 1 つしか選べないので、項ごとに別の索引が要る OR は表を読み切っていた。OR の 1 項と残りの条件で
 * 走査を項の数だけ作り、主キーで重複を除く。
 *
 *   Scan(t, [A OR B, C])  →  Project(Distinct[主キー](Scan(t, [A, C]) UNION ALL Scan(t, [B, C])))
 *
 * 項ごとの走査は自分の条件を全部確かめるので、和は元の条件と同じ行になる (OR が真になるのは、どれかの項が真のときだけ)。
 *
 * 表の統計はないので、和が今より多く読む場合を、条件で狭くしておく:
 * - 今の読み方が表か索引を読み切るとき: どの項も、主キーか索引の列への等値か IN で絞れていること (範囲だけの項、読み切る
 *   項があれば直さない)。等値は当たる行が少ないと見なす。1 つの等値の条件で索引を選ぶ今の計画器と、同じ仮定である。
 * - 今すでに別の条件の索引で絞れているとき: その索引の当たる行までしか読んでいない。和にすると、項ごとに別の索引を
 *   選び直して、それより多く読むことがある。どの項も主キーか一意索引の点読みに決まるときだけ直す (和が読むのは、
 *   項の数だけの行)。
 * - 項は MAX_UNION_BRANCHES まで。
 * 和の費用は、項を 1 つずつ別の文で流した費用の合計である。どの項も表の全部の行に当たる最悪の場合、項 1 つにつき
 * 表の 2 倍の行 (索引の項目と行) と 5 倍の RPC を読む (test/rewrite-or-union.test.ts に測った数がある)。
 */
export function indexUnionOf(scan: ScanPlan, access: PhysicalPlan = selectAccessPathForScan(scan, false)): LogicalPlan | null {
  const base = accessLevel(scan, access);
  // 走査を項の数だけ評価する。項ごとの走査は残りの条件を写して持つので、条件の値が評価ごとに変わる走査 (乱数など) は
  // 写しごとに違う行になる (rowsDetermined)。どの項も同じ表を同じ時刻に読み、主キーで重複を除くので、条件が決まれば
  // 和は元の走査と同じ行になる。
  if (base === 3 || readsFtsIndex(scan) || !rowsDetermined(scan)) return null;
  for (let i = 0; i < scan.predicates.length; i++) {
    const disjuncts = flattenOr(scan.predicates[i]!);
    if (disjuncts.length < 2 || disjuncts.length > MAX_UNION_BRANCHES) continue;
    const others = scan.predicates.filter((_, j) => j !== i);
    const branches = disjuncts.map((d): ScanPlan => ({ ...scan, predicates: [...splitConjuncts(d), ...others] }));
    const paths = branches.map((b) => selectAccessPathForScan(b, false));
    // 今が読み切る読み方なら、どの項も等値か IN で絞れていること (2.1 以上)。今すでに索引で絞れているなら、どの項も
    // 当たる行数の上限が分かっていること (3): 和が読むのは高々その行数で、今より多くても定数である。
    const needed = base === 1 ? 2 : 2.95;
    if (branches.some((b, k) => accessLevel(b, paths[k]!) <= needed)) continue;

    // 重複を除く鍵は主キー (rowid の表では隠れた rowid)。走査の列に無ければ足す。
    const table = scan.table;
    const columns: ScanColumnSpec[] = [...scan.columns];
    const schema: OutputColumn[] = [...scan.schema];
    const keyAt: number[] = [];
    for (const pk of table.pkColumns) {
      let at = columns.findIndex((c) => c.slotIndex === pk.slotIndex && c.ftsScore === undefined);
      if (at < 0) {
        const col = table.columns.find((c) => c.slotIndex === pk.slotIndex);
        // 隠れた rowid は表の列に無い (束縛器が走査に足すのと同じ形)。
        const spec: ScanColumnSpec = col
          ? { slotIndex: col.slotIndex, columnId: col.columnId, name: col.name, affinity: col.affinity, collation: col.collation, isRowid: table.rowidMode === "ipk" }
          : { slotIndex: pk.slotIndex, columnId: 0, name: "__hidden_rowid", affinity: "INTEGER", collation: "BINARY", isRowid: true };
        at = columns.push(spec) - 1;
        schema.push({ name: spec.name, tableName: scan.alias, affinity: spec.affinity, collation: spec.collation, hasCollation: true });
      }
      keyAt.push(at);
    }
    const order = [...keyAt, ...scan.columns.map((_, k) => k)];
    // 同じ行かは、主キーの照合で決まる。列に宣言した照合とは違うことがある (`k TEXT COLLATE NOCASE, PRIMARY KEY(k COLLATE BINARY)`)。
    const keyedSchema = order.map((k, i): OutputColumn => (i < keyAt.length ? { ...schema[k]!, collation: table.pkColumns[i]!.collation } : schema[k]!));
    const refs = identityCols(schema);
    const keyed = branches.map((b): LogicalPlan => ({
      kind: "project",
      input: { ...b, columns, schema },
      exprs: order.map((k) => refs[k]!),
      schema: keyedSchema,
    }));
    const union = keyed.reduce((left, right): LogicalPlan => ({ kind: "compound", op: "UNION ALL", left, right, schema: keyedSchema }));
    const distinct: LogicalPlan = { kind: "distinct", input: union, keyCount: keyAt.length, schema: keyedSchema };
    return { kind: "project", input: distinct, exprs: identityCols(keyedSchema).slice(keyAt.length), schema: scan.schema };
  }
  return null;
}
