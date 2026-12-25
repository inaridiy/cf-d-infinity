// Pure TypeScript カラムナ Batch と演算子インタフェース。
//
// 設計:
// - D∞ v2 の全クエリ実行層 (RegionDO 内同期 Coprocessor / Worker・QueryDO 非同期 Batch Executor /
//   Tier 3 Container) で共有するカラムナ実行単位。
// - SQLite はセル単位の動的型付けを持つため、単一型に揃った列は TypedArray (`BigInt64Array`,
//   `Float64Array`) + null ビットマップの高速ベクタに格納し、混在型列は `MixedColumn` へ自然に退避する。
// - フィルタ押し下げや射影では `selection` ベクタを用いてコピーなしで絞り込み、必要時のみ `compact()` で詰める。

import type { SqlValue } from "./value";

/** カラムナ演算の標準バッチ行数。 */
export const DEFAULT_BATCH_SIZE = 1024;

/** 列ベクタの物理表現種別。 */
export type ColumnType = "mixed" | "int" | "real" | "text" | "blob";

/** 符号付き 64-bit 整数列ベクタ。nulls ビットマップのビット 1 が NULL を表す。 */
export interface Int64Column {
  readonly type: "int";
  readonly values: BigInt64Array;
  readonly nulls: Uint8Array;
  readonly length: number;
}

/** IEEE-754 float64 列ベクタ。nulls ビットマップのビット 1 が NULL を表す。 */
export interface Float64Column {
  readonly type: "real";
  readonly values: Float64Array;
  readonly nulls: Uint8Array;
  readonly length: number;
}

/** UTF-8 文字列列ベクタ (埋め込み NUL を保持)。 */
export interface TextColumn {
  readonly type: "text";
  readonly values: (string | null)[];
  readonly length: number;
}

/** バイナリ BLOB 列ベクタ。 */
export interface BlobColumn {
  readonly type: "blob";
  readonly values: (Uint8Array | null)[];
  readonly length: number;
}

/** SQLite 動的型付けにより複数記憶クラスが混在する列ベクタ。 */
export interface MixedColumn {
  readonly type: "mixed";
  readonly values: SqlValue[];
  readonly length: number;
}

export type ColumnVector = Int64Column | Float64Column | TextColumn | BlobColumn | MixedColumn;

/** カラムナ実行バッチ。 */
export interface Batch {
  /** 有効行数 (selection がある場合は selection.length、なければ各列ベクタの length)。 */
  readonly rowCount: number;
  readonly columns: readonly ColumnVector[];
  /** 有効な物理行番号を指す選択ベクタ。未指定なら 0..rowCount-1 の密配列。 */
  readonly selection?: Uint32Array;
}

/** 非同期バッチ実行演算子 (Worker / QueryDO / 分散 MPP 側)。 */
export interface BatchOperator {
  open(): Promise<void> | void;
  next(): Promise<Batch | null>;
  close(): Promise<void> | void;
}

/** 同期バッチ実行演算子 (RegionDO 内の同期 Coprocessor 押し下げ用)。 */
export interface SyncBatchOperator {
  open(): void;
  nextSync(): Batch | null;
  close(): void;
}

/** rowCount 行分の null ビットマップに必要なバイト数を返す。 */
export function nullBitmapByteLength(rowCount: number): number {
  return (rowCount + 7) >>> 3;
}

/** 全ビット 0 (すべて非 NULL) で初期化された null ビットマップを作成する。 */
export function createNullBitmap(rowCount: number): Uint8Array {
  return new Uint8Array(nullBitmapByteLength(rowCount));
}

/** null ビットマップの指定行ビットが立っている (NULL である) か返す。 */
export function isNullBit(bitmap: Uint8Array, row: number): boolean {
  return ((bitmap[row >>> 3]! >>> (row & 7)) & 1) !== 0;
}

/** null ビットマップの指定行ビットを立てる (NULL にする)。 */
export function setNullBit(bitmap: Uint8Array, row: number): void {
  bitmap[row >>> 3] = bitmap[row >>> 3]! | (1 << (row & 7));
}

/** null ビットマップの指定行ビットを下ろす (非 NULL にする)。 */
export function clearNullBit(bitmap: Uint8Array, row: number): void {
  bitmap[row >>> 3] = bitmap[row >>> 3]! & ~(1 << (row & 7));
}

/** 物理行 physRow が列ベクタ col において NULL か判定する。 */
export function isNullAt(col: ColumnVector, physRow: number): boolean {
  switch (col.type) {
    case "int":
    case "real":
      return isNullBit(col.nulls, physRow);
    case "text":
    case "blob":
    case "mixed":
      return col.values[physRow] === null;
  }
}

/** 列ベクタ col の物理行 physRow から SqlValue を読み出す。 */
export function getColumnValue(col: ColumnVector, physRow: number): SqlValue {
  if (physRow < 0 || physRow >= col.length) {
    throw new RangeError(`column row index out of bounds: ${physRow} (length ${col.length})`);
  }
  switch (col.type) {
    case "int":
      return isNullBit(col.nulls, physRow) ? null : { tag: "int", value: col.values[physRow]! };
    case "real":
      return isNullBit(col.nulls, physRow) ? null : { tag: "real", value: col.values[physRow]! };
    case "text": {
      const s = col.values[physRow]!;
      return s === null ? null : { tag: "text", value: s };
    }
    case "blob": {
      const b = col.values[physRow]!;
      return b === null ? null : { tag: "blob", value: b };
    }
    case "mixed":
      return col.values[physRow]!;
  }
}

/** 指定した列型で空 (0 行) の Batch を生成する。 */
export function emptyBatch(columnTypes: readonly ColumnType[]): Batch {
  const columns: ColumnVector[] = columnTypes.map((type): ColumnVector => {
    switch (type) {
      case "int":
        return { type: "int", values: new BigInt64Array(0), nulls: new Uint8Array(0), length: 0 };
      case "real":
        return { type: "real", values: new Float64Array(0), nulls: new Uint8Array(0), length: 0 };
      case "text":
        return { type: "text", values: [], length: 0 };
      case "blob":
        return { type: "blob", values: [], length: 0 };
      case "mixed":
        return { type: "mixed", values: [], length: 0 };
    }
  });
  return { rowCount: 0, columns };
}

/** NaN を NULL へ正規化した SqlValue を返す。 */
function normalizeCell(v: SqlValue): SqlValue {
  return v !== null && v.tag === "real" && Number.isNaN(v.value) ? null : v;
}

/** 型付きの列に入れると失うものを持つか。JSON の印は、`mixed` の列でなければ運べない。 */
function needsMixed(v: SqlValue): boolean {
  return v !== null && v.tag === "text" && v.json === true;
}

/** 列データの実際のタグ分布から最も密な ColumnType を推論する。 */
function inferColumnType(rows: readonly (readonly SqlValue[])[], colIdx: number): ColumnType {
  let seen: Exclude<ColumnType, "mixed"> | null = null;
  for (let r = 0; r < rows.length; r++) {
    const v = normalizeCell(rows[r]![colIdx]!);
    if (v === null) continue;
    if (needsMixed(v)) return "mixed";
    if (seen === null) {
      seen = v.tag;
    } else if (seen !== v.tag) {
      return "mixed";
    }
  }
  return seen ?? "mixed";
}

function buildColumn(
  rows: readonly (readonly SqlValue[])[],
  colIdx: number,
  targetType: ColumnType,
): ColumnVector {
  const n = rows.length;

  // 指定された型に収まらない動的型セルが 1 つでもあれば、SQLite 互換のため mixed へ退避する。
  let actualType = targetType;
  if (actualType !== "mixed") {
    for (let r = 0; r < n; r++) {
      const v = normalizeCell(rows[r]![colIdx]!);
      if (v !== null && (v.tag !== actualType || needsMixed(v))) {
        actualType = "mixed";
        break;
      }
    }
  }

  switch (actualType) {
    case "int": {
      const values = new BigInt64Array(n);
      const nulls = createNullBitmap(n);
      for (let r = 0; r < n; r++) {
        const v = normalizeCell(rows[r]![colIdx]!);
        if (v === null) {
          setNullBit(nulls, r);
        } else if (v.tag === "int") {
          values[r] = v.value;
        }
      }
      return { type: "int", values, nulls, length: n };
    }
    case "real": {
      const values = new Float64Array(n);
      const nulls = createNullBitmap(n);
      for (let r = 0; r < n; r++) {
        const v = normalizeCell(rows[r]![colIdx]!);
        if (v === null) {
          setNullBit(nulls, r);
        } else if (v.tag === "real") {
          values[r] = v.value;
        }
      }
      return { type: "real", values, nulls, length: n };
    }
    case "text": {
      const values: (string | null)[] = new Array(n);
      for (let r = 0; r < n; r++) {
        const v = normalizeCell(rows[r]![colIdx]!);
        values[r] = v !== null && v.tag === "text" ? v.value : null;
      }
      return { type: "text", values, length: n };
    }
    case "blob": {
      const values: (Uint8Array | null)[] = new Array(n);
      for (let r = 0; r < n; r++) {
        const v = normalizeCell(rows[r]![colIdx]!);
        values[r] = v !== null && v.tag === "blob" ? v.value : null;
      }
      return { type: "blob", values, length: n };
    }
    case "mixed": {
      const values: SqlValue[] = new Array(n);
      for (let r = 0; r < n; r++) {
        values[r] = normalizeCell(rows[r]![colIdx]!);
      }
      return { type: "mixed", values, length: n };
    }
  }
}

/**
 * 行配列 (SqlValue[][]) からカラムナ Batch を構築する。
 * columnTypes を省略すると列ごとに最適な型付きベクタを自動推論する。
 * columnTypes を指定しても SQLite の動的型付けで異種セルが混入した列は自動的に mixed へ退避する。
 */
export function fromRows(
  rows: readonly (readonly SqlValue[])[],
  columnTypes?: readonly ColumnType[],
): Batch {
  if (rows.length === 0) {
    return emptyBatch(columnTypes ?? []);
  }
  const colCount = columnTypes ? columnTypes.length : rows[0]!.length;
  for (let r = 0; r < rows.length; r++) {
    if (rows[r]!.length !== colCount) {
      throw new RangeError(
        `fromRows: row ${r} has ${rows[r]!.length} column(s), expected ${colCount}`,
      );
    }
  }
  const columns: ColumnVector[] = new Array(colCount);
  for (let c = 0; c < colCount; c++) {
    const target = columnTypes ? columnTypes[c]! : inferColumnType(rows, c);
    columns[c] = buildColumn(rows, c, target);
  }
  return { rowCount: rows.length, columns };
}

/** Batch の論理行 rowIndex・列 colIndex の SqlValue を返す (selection を考慮)。 */
export function getValue(batch: Batch, colIndex: number, rowIndex: number): SqlValue {
  if (colIndex < 0 || colIndex >= batch.columns.length) {
    throw new RangeError(`column index out of bounds: ${colIndex}`);
  }
  if (rowIndex < 0 || rowIndex >= batch.rowCount) {
    throw new RangeError(`row index out of bounds: ${rowIndex} (rowCount ${batch.rowCount})`);
  }
  const phys = batch.selection ? batch.selection[rowIndex]! : rowIndex;
  return getColumnValue(batch.columns[colIndex]!, phys);
}

/** Batch を全有効行の行配列 (SqlValue[][]) へ実体化する (selection を考慮)。 */
export function toRows(batch: Batch): SqlValue[][] {
  const { rowCount, columns, selection } = batch;
  const colCount = columns.length;
  const out: SqlValue[][] = new Array(rowCount);
  for (let r = 0; r < rowCount; r++) {
    const phys = selection ? selection[r]! : r;
    const row: SqlValue[] = new Array(colCount);
    for (let c = 0; c < colCount; c++) {
      row[c] = getColumnValue(columns[c]!, phys);
    }
    out[r] = row;
  }
  return out;
}

/** Batch に新しい選択ベクタを適用する (既存の selection がある場合は合成する)。 */
export function withSelection(batch: Batch, selection: Uint32Array): Batch {
  const base = batch.selection;
  if (!base) {
    for (let i = 0; i < selection.length; i++) {
      if (selection[i]! >= batch.rowCount) {
        throw new RangeError(`selection index ${selection[i]} out of bounds (rowCount ${batch.rowCount})`);
      }
    }
    return { rowCount: selection.length, columns: batch.columns, selection };
  }
  const composed = new Uint32Array(selection.length);
  for (let i = 0; i < selection.length; i++) {
    const idx = selection[i]!;
    if (idx >= batch.rowCount) {
      throw new RangeError(`selection index ${idx} out of bounds (rowCount ${batch.rowCount})`);
    }
    composed[i] = base[idx]!;
  }
  return { rowCount: composed.length, columns: batch.columns, selection: composed };
}

/** Batch の論理行範囲 [start, start + length) をコピーなしで切り出す。 */
export function slice(batch: Batch, start: number, length?: number): Batch {
  const s = Math.max(0, Math.min(Math.trunc(start), batch.rowCount));
  const e =
    length === undefined
      ? batch.rowCount
      : Math.max(s, Math.min(s + Math.max(0, Math.trunc(length)), batch.rowCount));
  if (s === 0 && e === batch.rowCount) return batch;
  if (batch.selection) {
    return {
      rowCount: e - s,
      columns: batch.columns,
      selection: batch.selection.subarray(s, e),
    };
  }
  const sel = new Uint32Array(e - s);
  for (let i = 0; i < sel.length; i++) sel[i] = s + i;
  return { rowCount: sel.length, columns: batch.columns, selection: sel };
}

/** selection で間引かれた Batch を密な列ベクタへ詰め直す (selection なしならそのまま返す)。 */
export function compact(batch: Batch): Batch {
  const sel = batch.selection;
  if (!sel) return batch;
  const n = sel.length;
  const columns: ColumnVector[] = batch.columns.map((col): ColumnVector => {
    switch (col.type) {
      case "int": {
        const values = new BigInt64Array(n);
        const nulls = createNullBitmap(n);
        for (let i = 0; i < n; i++) {
          const p = sel[i]!;
          if (isNullBit(col.nulls, p)) {
            setNullBit(nulls, i);
          } else {
            values[i] = col.values[p]!;
          }
        }
        return { type: "int", values, nulls, length: n };
      }
      case "real": {
        const values = new Float64Array(n);
        const nulls = createNullBitmap(n);
        for (let i = 0; i < n; i++) {
          const p = sel[i]!;
          if (isNullBit(col.nulls, p)) {
            setNullBit(nulls, i);
          } else {
            values[i] = col.values[p]!;
          }
        }
        return { type: "real", values, nulls, length: n };
      }
      case "text": {
        const values: (string | null)[] = new Array(n);
        for (let i = 0; i < n; i++) values[i] = col.values[sel[i]!]!;
        return { type: "text", values, length: n };
      }
      case "blob": {
        const values: (Uint8Array | null)[] = new Array(n);
        for (let i = 0; i < n; i++) values[i] = col.values[sel[i]!]!;
        return { type: "blob", values, length: n };
      }
      case "mixed": {
        const values: SqlValue[] = new Array(n);
        for (let i = 0; i < n; i++) values[i] = col.values[sel[i]!]!;
        return { type: "mixed", values, length: n };
      }
    }
  });
  return { rowCount: n, columns };
}

/** Batch が占有するメモリ使用量 (バイト) の見積もりを返す (資源上限判定・スピル制御用)。 */
export function estimateBytes(batch: Batch): number {
  let bytes = 64 + (batch.selection ? batch.selection.byteLength : 0);
  for (const col of batch.columns) {
    bytes += 48;
    switch (col.type) {
      case "int":
      case "real":
        bytes += col.values.byteLength + col.nulls.byteLength;
        break;
      case "text":
        bytes += col.length * 8;
        for (let i = 0; i < col.length; i++) {
          const s = col.values[i];
          if (s !== null && s !== undefined) bytes += 24 + s.length * 2;
        }
        break;
      case "blob":
        bytes += col.length * 8;
        for (let i = 0; i < col.length; i++) {
          const b = col.values[i];
          if (b !== null && b !== undefined) bytes += 32 + b.byteLength;
        }
        break;
      case "mixed":
        bytes += col.length * 8;
        for (let i = 0; i < col.length; i++) {
          const v = col.values[i];
          if (v === null || v === undefined) continue;
          switch (v.tag) {
            case "int":
            case "real":
              bytes += 24;
              break;
            case "text":
              bytes += 32 + v.value.length * 2;
              break;
            case "blob":
              bytes += 40 + v.value.byteLength;
              break;
          }
        }
        break;
    }
  }
  return bytes;
}
