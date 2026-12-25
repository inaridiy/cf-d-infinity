// 窓関数の実行演算子。
//
// 設計:
// - 入力を Worker のメモリへ全行実体化し (`maxMemoryBytes` を超えたら ResourceLimitError)、区分と順序が同じ呼出しの
//   組ごとに安定な並べ替えを 1 回だけ行う。行の Region 配置に依らず、全行がそろってから計算する (規則 4)。
// - 枠は区分内の位置 [s, e] (両端含む、s > e は空) として行ごとに求める。ROWS は位置、GROUPS は同順位グループ、RANGE は
//   ORDER BY 値で決める。EXCLUDE はその範囲から行を除く。
// - 集約は `createAggAccumulator` (SUM / TOTAL / AVG は ExactSumState) を使う。始端が前の行と同じなら差分だけ積み、
//   そうでなければ枠を数え直す。SQLite の sum() は区分の中で一度でも実数を積むと以後の結果が REAL になるので、
//   区分の先頭から枠の終端までに実数があったかを別に追い、あれば total() として数える。
// - 同順位の行の並びと ORDER BY の無い区分の並びは入力の並び (走査ならキー順) で、SQLite の rowid 順とは限らない。
//   SQL としては不定で、行の配置には依らない。
// - lag / lead / nth_value の offset と ntile の引数は SQLite (window.c) と同じ規則で数に直す。
// - 出力の行順は最初の呼出しの (区分, 順序) の並び。SQL としては外側の ORDER BY が無ければ順序は不定である。

import { estimateBytes, fromRows, toRows, DEFAULT_BATCH_SIZE, type Batch, type BatchOperator } from "../batch";
import { ResourceLimitError, SqlError } from "../errors";
import { INT64_MAX, INT64_MIN, applyAffinity, compareOrderByKeys, sqlInt, sqlReal, type SqlValue } from "../value";
import {
  castToInt64,
  createAggAccumulator,
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  numerifyForArithmetic,
  toSqliteBool,
  type AggAccumulator,
  type BoundAggCall,
  type BoundExpr,
  type EvalContext,
} from "../sql/expr";
import { classifySumInput } from "../sql/exact-sum";
import { toLosslessInt } from "../sql/binder-window";
import {
  sameWindowOrder,
  type OrderByItem,
  type PhysicalPlan,
  type WindowCall,
  type WindowFrame,
  type WindowFrameBound,
  type WindowSpec,
} from "../sql/plan";
import { estimateRowBytes } from "./coprocessor";

type WindowPlan = Extract<PhysicalPlan, { kind: "window" }>;

/** 1 つの区分の中の並び (位置 → 入力行番号) と、順序キー・同順位 (peer) の範囲。 */
interface PartitionView {
  readonly rows: readonly number[];
  readonly orderKeys: readonly (readonly SqlValue[])[];
  readonly peerStart: readonly number[];
  readonly peerEnd: readonly number[];
  /** 0 始まりの同順位グループ番号 (dense_rank - 1)。 */
  readonly peerOrdinal: readonly number[];
  /** 同順位グループの最初の位置 (`peerOrdinal` で引く)。 */
  readonly groupStarts: readonly number[];
}

type FrameEdge = { readonly kind: WindowFrameBound["kind"]; readonly offset: SqlValue };

/** offset を値にした枠。 */
interface Frame {
  readonly units: WindowFrame["units"];
  readonly start: FrameEdge;
  readonly end: FrameEdge;
  readonly exclude: WindowFrame["exclude"];
}

/** 区分の中の位置の範囲 (両端含む)。 */
type Range = readonly [number, number];

export class WindowOperator implements BatchOperator {
  private out: SqlValue[][] = [];
  private cursor = 0;
  private loaded = false;
  private bytes = 0;

  constructor(
    private readonly child: BatchOperator,
    private readonly plan: WindowPlan,
    private readonly ctx: EvalContext,
    private readonly maxBytes: number,
  ) {}

  async open(): Promise<void> {
    this.out = [];
    this.cursor = 0;
    this.loaded = false;
    this.bytes = 0;
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    if (!this.loaded) {
      this.loaded = true;
      this.out = await this.compute();
    }
    if (this.cursor >= this.out.length) return null;
    const chunk = this.out.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return fromRows(chunk);
  }

  async close(): Promise<void> {
    await this.child.close();
    this.out = [];
  }

  private charge(bytes: number): void {
    this.bytes += bytes;
    if (this.bytes > this.maxBytes) {
      throw new ResourceLimitError(`window memory limit exceeded (${this.bytes} > ${this.maxBytes} bytes)`);
    }
  }

  private async evalAt(expr: BoundExpr, row: readonly SqlValue[]): Promise<SqlValue> {
    return exprContainsSubquery(expr) ? evalExprAsync(expr, row, this.ctx) : evalExprSync(expr, row, this.ctx);
  }

  private async compute(): Promise<SqlValue[][]> {
    const rows: SqlValue[][] = [];
    for (;;) {
      const batch = await this.child.next();
      if (!batch) break;
      if (batch.rowCount === 0) continue;
      this.charge(estimateBytes(batch));
      for (const r of toRows(batch)) rows.push(r);
    }
    const calls = this.plan.calls;
    const results: SqlValue[][] = rows.map(() => new Array<SqlValue>(calls.length).fill(null));
    this.charge(rows.length * (48 + calls.length * 8));

    // 区分と順序が同じ呼出しをまとめ、並べ替えを共有する。
    const groups: { spec: WindowSpec; callIdx: number[] }[] = [];
    for (let k = 0; k < calls.length; k++) {
      const g = groups.find((x) => sameWindowOrder(x.spec, calls[k]!.spec));
      if (g) g.callIdx.push(k);
      else groups.push({ spec: calls[k]!.spec, callIdx: [k] });
    }

    if (rows.length === 0) return [];
    const frames: Frame[] = [];
    for (const c of calls) frames.push(await this.resolveFrame(c.spec.frame));

    let outputOrder: number[] | null = null;
    for (const group of groups) {
      const sorted = await this.sortForSpec(rows, group.spec);
      outputOrder ??= sorted.perm;
      for (const part of this.partitions(sorted, group.spec)) {
        for (const k of group.callIdx) {
          const vals = await this.computeCall(calls[k]!, frames[k]!, rows, part);
          for (let p = 0; p < part.rows.length; p++) results[part.rows[p]!]![k] = vals[p]!;
        }
      }
    }
    const order = outputOrder ?? rows.map((_r, i) => i);
    this.charge(rows.length * (48 + calls.length * 8));
    return order.map((r) => [...rows[r]!, ...results[r]!]);
  }

  /** 枠の offset を値にして検査する。ROWS と GROUPS は負でない整数、RANGE は負でない数。 */
  private async resolveFrame(frame: WindowFrame): Promise<Frame> {
    const edge = async (b: WindowFrameBound, which: "starting" | "ending"): Promise<FrameEdge> => {
      if (b.kind !== "preceding" && b.kind !== "following") return { kind: b.kind, offset: null };
      const v = await this.evalAt(b.offset, []);
      if (frame.units === "RANGE") {
        const n = v?.tag === "text" ? applyAffinity(v, "NUMERIC") : v;
        if ((n?.tag === "int" && n.value >= 0n) || (n?.tag === "real" && n.value >= 0)) return { kind: b.kind, offset: n };
        throw new SqlError(`frame ${which} offset must be a non-negative number`);
      }
      const n = toLosslessInt(v);
      if (n === null || n < 0n) throw new SqlError(`frame ${which} offset must be a non-negative integer`);
      return { kind: b.kind, offset: sqlInt(n) };
    };
    return { units: frame.units, start: await edge(frame.start, "starting"), end: await edge(frame.end, "ending"), exclude: frame.exclude };
  }

  /** 区分キー・順序キーを評価し、(区分, 順序, 入力順) で安定に並べる。 */
  private async sortForSpec(
    rows: readonly SqlValue[][],
    spec: WindowSpec,
  ): Promise<{ perm: number[]; pkeys: SqlValue[][]; okeys: SqlValue[][] }> {
    const pkeys: SqlValue[][] = new Array(rows.length);
    const okeys: SqlValue[][] = new Array(rows.length);
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i]!;
      const pk: SqlValue[] = new Array(spec.partitionBy.length);
      for (let j = 0; j < spec.partitionBy.length; j++) pk[j] = await this.evalAt(spec.partitionBy[j]!, row);
      const ok: SqlValue[] = new Array(spec.orderBy.length);
      for (let j = 0; j < spec.orderBy.length; j++) ok[j] = await this.evalAt(spec.orderBy[j]!.expr, row);
      pkeys[i] = pk;
      okeys[i] = ok;
      this.charge(estimateRowBytes(pk) + estimateRowBytes(ok));
    }
    const partItems = partitionItems(spec);
    const perm = rows.map((_r, i) => i);
    perm.sort((a, b) => {
      const c1 = compareOrderByKeys(pkeys[a]!, pkeys[b]!, partItems);
      if (c1 !== 0) return c1;
      const c2 = compareOrderByKeys(okeys[a]!, okeys[b]!, spec.orderBy);
      return c2 !== 0 ? c2 : a - b;
    });
    return { perm, pkeys, okeys };
  }

  private *partitions(
    sorted: { perm: number[]; pkeys: SqlValue[][]; okeys: SqlValue[][] },
    spec: WindowSpec,
  ): Generator<PartitionView> {
    const { perm, pkeys, okeys } = sorted;
    const partItems = partitionItems(spec);
    let ps = 0;
    while (ps < perm.length) {
      let pe = ps + 1;
      while (pe < perm.length && compareOrderByKeys(pkeys[perm[ps]!]!, pkeys[perm[pe]!]!, partItems) === 0) pe++;
      const prow = perm.slice(ps, pe);
      const n = prow.length;
      const orderKeys = prow.map((r) => okeys[r]!);
      const peerStart: number[] = new Array(n);
      const peerEnd: number[] = new Array(n);
      const peerOrdinal: number[] = new Array(n);
      const groupStarts: number[] = [];
      let gs = 0;
      let ord = 0;
      while (gs < n) {
        let ge = gs + 1;
        while (ge < n && compareOrderByKeys(orderKeys[gs]!, orderKeys[ge]!, spec.orderBy) === 0) ge++;
        for (let p = gs; p < ge; p++) {
          peerStart[p] = gs;
          peerEnd[p] = ge - 1;
          peerOrdinal[p] = ord;
        }
        groupStarts.push(gs);
        ord++;
        gs = ge;
      }
      yield { rows: prow, orderKeys, peerStart, peerEnd, peerOrdinal, groupStarts };
      ps = pe;
    }
  }

  /** 区分の各位置について呼出しの値を返す。 */
  private async computeCall(
    call: WindowCall,
    frame: Frame,
    rows: readonly SqlValue[][],
    part: PartitionView,
  ): Promise<SqlValue[]> {
    const n = part.rows.length;
    const out: SqlValue[] = new Array(n).fill(null);
    const argAt = async (argIdx: number, pos: number): Promise<SqlValue> =>
      this.evalAt(call.args[argIdx]!, rows[part.rows[pos]!]!);
    const argColumn = async (argIdx: number): Promise<SqlValue[]> => {
      const vals: SqlValue[] = new Array(n);
      for (let p = 0; p < n; p++) vals[p] = await argAt(argIdx, p);
      this.charge(estimateRowBytes(vals));
      return vals;
    };

    switch (call.func) {
      case "row_number":
        for (let p = 0; p < n; p++) out[p] = sqlInt(BigInt(p + 1));
        return out;
      case "rank":
        for (let p = 0; p < n; p++) out[p] = sqlInt(BigInt(part.peerStart[p]! + 1));
        return out;
      case "dense_rank":
        for (let p = 0; p < n; p++) out[p] = sqlInt(BigInt(part.peerOrdinal[p]! + 1));
        return out;
      case "percent_rank":
        for (let p = 0; p < n; p++) out[p] = sqlReal(n > 1 ? part.peerStart[p]! / (n - 1) : 0);
        return out;
      case "cume_dist":
        for (let p = 0; p < n; p++) out[p] = sqlReal((part.peerEnd[p]! + 1) / n);
        return out;
      case "ntile": {
        // SQLite: 区分の最初の行で引数を int64 に直し、正でなければ誤り。
        const first = await argAt(0, 0);
        const buckets = first === null ? 0n : castToInt64(first);
        if (buckets <= 0n) throw new SqlError("argument of ntile must be a positive integer");
        const total = BigInt(n);
        const size = total / buckets;
        for (let p = 0; p < n; p++) {
          const i = BigInt(p);
          if (size === 0n) {
            out[p] = sqlInt(i + 1n);
            continue;
          }
          const large = total - buckets * size;
          const small = large * (size + 1n);
          out[p] = sqlInt(i < small ? 1n + i / (size + 1n) : 1n + large + (i - small) / size);
        }
        return out;
      }
      case "lag":
      case "lead": {
        const values = await argColumn(0);
        for (let p = 0; p < n; p++) {
          const dflt = call.args.length >= 3 ? await argAt(2, p) : null;
          let target: number | null;
          if (call.args.length < 2) {
            target = call.func === "lead" ? p + 1 : p - 1;
          } else {
            target = offsetTarget(p, await argAt(1, p), call.func === "lead");
          }
          out[p] = target !== null && target >= 0 && target < n ? values[target]! : dflt;
        }
        return out;
      }
      case "first_value":
      case "last_value":
      case "nth_value": {
        const values = await argColumn(0);
        for (let p = 0; p < n; p++) {
          const ranges = frameRanges(call.spec, frame, p, part);
          let nth = 1n;
          // EXCLUDE の書かれた枠を、SQLite は集約として 1 行ずつ数える。枠が空なら、番号は調べない。
          if (call.func === "nth_value" && !(frame.exclude && ranges.length === 0)) {
            const v = toLosslessInt(await argAt(1, p));
            if (v === null || v <= 0n) throw new SqlError("second argument to nth_value must be a positive integer");
            nth = v;
          }
          if (ranges.length === 0) continue;
          if (call.func === "last_value") {
            out[p] = values[ranges[ranges.length - 1]![1]]!;
            continue;
          }
          for (const [s, e] of ranges) {
            const size = BigInt(e - s + 1);
            if (nth <= size) {
              out[p] = values[s + Number(nth) - 1]!;
              break;
            }
            nth -= size;
          }
        }
        return out;
      }
      case "count":
      case "sum":
      case "total":
      case "avg":
      case "min":
      case "max":
      case "group_concat":
      case "json_group_array":
      case "json_group_object":
      case "jsonb_group_array":
      case "jsonb_group_object":
        return this.computeAggregate(call, frame, rows, part);
    }
  }

  private checkAccumulator(acc: AggAccumulator): void {
    if (acc.estimateBytes() <= this.maxBytes) return;
    throw new ResourceLimitError(`window aggregate memory limit exceeded (${acc.estimateBytes()} > ${this.maxBytes} bytes)`);
  }

  private async computeAggregate(
    call: WindowCall,
    frame: Frame,
    rows: readonly SqlValue[][],
    part: PartitionView,
  ): Promise<SqlValue[]> {
    const n = part.rows.length;
    const aggCall: BoundAggCall = {
      func: call.func as BoundAggCall["func"],
      isStar: call.isStar,
      distinct: false,
      args: call.args,
      ...(call.filter ? { filter: call.filter } : {}),
      collation: call.collation,
    };
    const args: SqlValue[][] = new Array(n);
    const pass: boolean[] = new Array(n);
    for (let p = 0; p < n; p++) {
      const row = rows[part.rows[p]!]!;
      const a: SqlValue[] = new Array(call.args.length);
      for (let j = 0; j < call.args.length; j++) a[j] = await this.evalAt(call.args[j]!, row);
      args[p] = a;
      pass[p] = call.filter ? toSqliteBool(await this.evalAt(call.filter, row)) === true : true;
      this.charge(estimateRowBytes(a));
    }

    const out: SqlValue[] = new Array(n);
    let acc: AggAccumulator | null = null;
    let accStart = 0;
    let accEnd = -1;
    // sum(): 区分の先頭から現在の枠の終端までに実数があったか。SQLite は枠の終端が通過した行をすべて積み
    // (始端より前の行は逆関数で外す)、一度立った approx フラグは戻らないので、結果はそれ以後 REAL になる。
    let realSeen = false;
    let maxEndSeen = -1;
    let summed = aggCall;
    const stepRange = (a: AggAccumulator, from: number, to: number) => {
      for (let r = from; r <= to; r++) if (pass[r]) a.step(args[r]!);
    };
    for (let p = 0; p < n; p++) {
      if (frame.exclude) {
        // EXCLUDE の書かれた枠は、SQLite と同じく行ごとに数え直す (`realSeen` も持ち越さない)。
        const whole = createAggAccumulator(aggCall);
        for (const [s, e] of frameRanges(call.spec, frame, p, part)) stepRange(whole, s, e);
        this.checkAccumulator(whole);
        out[p] = whole.finalize();
        continue;
      }
      const [s, e] = frameBounds(call.spec, frame, p, part);
      if (call.func === "sum" && e > maxEndSeen) {
        for (let r = maxEndSeen + 1; r <= e; r++) {
          const v = args[r]![0] ?? null;
          if (realSeen || !pass[r] || v === null || classifySumInput(v).isInt) continue;
          // 枠に残った整数の和が int64 を超えても、誤りにせず実数で返す。
          realSeen = true;
          acc = null;
          summed = { ...aggCall, func: "total" };
        }
        maxEndSeen = e;
      }
      let value: SqlValue;
      if (s > e) {
        acc = null;
        value = createAggAccumulator(aggCall).finalize();
      } else {
        if (acc && s === accStart && e >= accEnd) {
          stepRange(acc, accEnd + 1, e);
        } else {
          acc = createAggAccumulator(summed);
          accStart = s;
          stepRange(acc, s, e);
        }
        accEnd = e;
        this.checkAccumulator(acc);
        // 数えた行がなければ、total() は 0.0、sum() は NULL。
        value = summed !== aggCall && !args.slice(s, e + 1).some((a, i) => pass[s + i] && a[0] !== null) ? null : acc.finalize();
      }
      out[p] = value;
    }
    return out;
  }
}

function partitionItems(spec: WindowSpec): OrderByItem[] {
  return spec.partitionCollations.map((collation, j) => ({
    expr: spec.partitionBy[j]!,
    dir: "ASC" as const,
    collation,
  }));
}

/**
 * lag / lead の行き先。SQLite は rowid ± offset を数値演算で求め、整数にならなければ既定値を返す
 * (NULL・非整数の実数・範囲外)。TEXT は数値の接頭辞で読む ('x' は 0)。
 */
function offsetTarget(pos: number, offset: SqlValue, lead: boolean): number | null {
  if (offset === null) return null;
  const off = numerifyForArithmetic(offset);
  if (off.tag === "int") {
    const t = lead ? BigInt(pos) + off.value : BigInt(pos) - off.value;
    if (t < 0n || t > 2_147_483_647n) return null;
    return Number(t);
  }
  const t = lead ? pos + off.value : pos - off.value;
  if (!Number.isInteger(t) || t < 0 || t > 2_147_483_647) return null;
  return t;
}

/** 区分内の位置 `p` の枠 [s, e] (両端含む)。s > e は空の枠。EXCLUDE は見ない。 */
function frameBounds(spec: WindowSpec, frame: Frame, p: number, part: PartitionView): Range {
  const n = part.rows.length;
  const s = boundPosition(spec, frame, frame.start, p, part, "start");
  const e = boundPosition(spec, frame, frame.end, p, part, "end");
  return [Math.max(s, 0), Math.min(e, n - 1)];
}

/** 枠から EXCLUDE の行を除いた、空でない範囲の並び。 */
function frameRanges(spec: WindowSpec, frame: Frame, p: number, part: PartitionView): Range[] {
  const [s, e] = frameBounds(spec, frame, p, part);
  const nonEmpty = (ranges: Range[]) => ranges.filter(([a, b]) => a <= b);
  if (!frame.exclude || frame.exclude === "NO OTHERS") return nonEmpty([[s, e]]);
  const [from, to] = frame.exclude === "CURRENT ROW" ? [p, p] : [part.peerStart[p]!, part.peerEnd[p]!];
  const self: Range[] = frame.exclude === "TIES" && p >= s && p <= e ? [[p, p]] : [];
  return nonEmpty([[s, Math.min(e, from - 1)], ...self, [Math.max(s, to + 1), e]]);
}

function boundPosition(
  spec: WindowSpec,
  frame: Frame,
  bound: FrameEdge,
  p: number,
  part: PartitionView,
  side: "start" | "end",
): number {
  const n = part.rows.length;
  switch (bound.kind) {
    case "unbounded_preceding":
      return 0;
    case "unbounded_following":
      return n - 1;
    case "current_row":
      if (frame.units === "ROWS") return p;
      return side === "start" ? part.peerStart[p]! : part.peerEnd[p]!;
    case "preceding":
    case "following": {
      if (frame.units === "RANGE") return rangeOffsetPosition(spec, bound.kind, bound.offset, p, part, side);
      // ROWS は位置を、GROUPS は同順位グループの番号を動かす。端を越えたら、越えた側の外 (-1 か個数) になる。
      const groups = frame.units === "GROUPS";
      const count = groups ? part.groupStarts.length : n;
      const from = BigInt(groups ? part.peerOrdinal[p]! : p);
      const off = bound.offset?.tag === "int" ? bound.offset.value : 0n;
      const t = bound.kind === "preceding" ? from - off : from + off;
      if (t < 0n) return -1;
      if (t >= BigInt(count)) return n;
      if (!groups) return Number(t);
      return side === "start" ? part.groupStarts[Number(t)]! : part.peerEnd[part.groupStarts[Number(t)]!]!;
    }
  }
}

/**
 * RANGE の `<n> PRECEDING / FOLLOWING`。ORDER BY は 1 項だけ。数値の値は ±n を、TEXT / BLOB は値そのものを
 * 境界にする。NULL の行の境界は NULL の同順位グループの端。始端は並び順で境界以上の最初の行、終端は境界以下の最後の行。
 * SQLite (`windowCodeRangeTest`) は、FOLLOWING では今の行に n を足して相手の行と比べ、PRECEDING では相手の行に n を足して
 * 今の行と比べる。大きい整数と小数の和は丸まるので、足す側を変えると答えが変わる。
 */
function rangeOffsetPosition(
  spec: WindowSpec,
  kind: "preceding" | "following",
  offset: SqlValue,
  p: number,
  part: PartitionView,
  side: "start" | "end",
): number {
  const item = spec.orderBy[0]!;
  const kv = part.orderKeys[p]![0] ?? null;
  if (kv === null) return side === "start" ? part.peerStart[p]! : part.peerEnd[p]!;
  const isNumber = (v: SqlValue) => v !== null && (v.tag === "int" || v.tag === "real");
  const shifted = (v: SqlValue) => (isNumber(v) && isNumber(offset) ? addNumeric(v, offset, item.dir !== "DESC") : v);
  const n = part.rows.length;
  const compare = (a: SqlValue, b: SqlValue) => compareOrderByKeys([a], [b], [item]);
  // n は負でないので、足さなくても枠に入る行は、足した結果が丸まっても入る。SQLite は、外へ広げる境界でだけこれを先に見る。
  const widens = (kind === "preceding") === (side === "start");
  const cmp = (pos: number) => {
    const key = part.orderKeys[pos]![0] ?? null;
    const plain = widens ? compare(key, kv) : 0;
    if (side === "start" ? plain > 0 : plain < 0) return plain;
    const c = kind === "following" ? compare(key, shifted(kv)) : compare(shifted(key), kv);
    return widens && plain === 0 && (side === "start" ? c < 0 : c > 0) ? 0 : c;
  };
  if (side === "start") {
    // 境界以上の最初の位置 (並びは単調なので二分探索)。
    let lo = 0;
    let hi = n;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (cmp(mid) >= 0) hi = mid;
      else lo = mid + 1;
    }
    return lo;
  }
  // 境界以下の最後の位置。PRECEDING の終端は、SQLite がまだ読んでいない、今の組より後ろの行へは進まない。
  let lo = -1;
  let hi = kind === "preceding" ? part.peerEnd[p]! : n - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (cmp(mid) <= 0) lo = mid;
    else hi = mid - 1;
  }
  return lo;
}

/** kv ± off。整数どうしで int64 に収まれば整数、それ以外は実数 (SQLite の OP_Add / OP_Subtract)。 */
function addNumeric(kv: SqlValue, off: SqlValue, add: boolean): SqlValue {
  if (kv === null || off === null) return null;
  if (kv.tag === "int" && off.tag === "int") {
    const r = add ? kv.value + off.value : kv.value - off.value;
    if (r >= INT64_MIN && r <= INT64_MAX) return sqlInt(r);
    return sqlReal(Number(kv.value) + (add ? 1 : -1) * Number(off.value));
  }
  const a = kv.tag === "int" ? Number(kv.value) : kv.tag === "real" ? kv.value : 0;
  const b = off.tag === "int" ? Number(off.value) : off.tag === "real" ? off.value : 0;
  return sqlReal(add ? a + b : a - b);
}
