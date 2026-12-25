// `node:sqlite` (Node 24 組み込み SQLite 3) 上に構築する厳密差分オラクル。
//
// 特徴:
// - `readBigInts: true` + `AS MATERIALIZED` CTE ラッパ (`typeof(c)` + TEXT 時の `hex(CAST(c AS BLOB))`)
//   により、すべてのセルについて:
//     * `INTEGER 5n` と `REAL 5.0` を厳密に区別する
//     * IEEE-754 float64 を全ビット精度で保持する (小数 3 桁丸めは一切行わない)
//     * `node:sqlite` の既定文字列読み出しで欠落する埋め込み NUL (\0) を無損失復元する
//     * BLOB バイト列をそのまま保持する
// - テスト専用 (`src/` からは決して参照しない)。

import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { bytesEqual } from "../../src/codec/key";
import { Scanner } from "../../src/sql/lexer";
import { compareValues, storageClassOf, typeofValue, type SqlValue } from "../../src/value";

const utf8Decoder = new TextDecoder("utf-8", { fatal: false });

export interface OracleResult {
  readonly columns: string[];
  readonly rows: SqlValue[][];
}

export interface SqlEngine {
  run(sql: string, params?: readonly SqlValue[]): Promise<OracleResult> | OracleResult;
}

function hexToBytes(hex: string): Uint8Array {
  const len = hex.length >>> 1;
  const out = new Uint8Array(len);
  for (let i = 0; i < len; i++) {
    out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

function toNodeSqliteParam(v: SqlValue): SQLInputValue {
  if (v === null) return null;
  switch (v.tag) {
    case "int":
      return v.value;
    case "real":
      return Number.isNaN(v.value) ? null : v.value;
    case "text":
      return v.value;
    case "blob":
      return v.value;
  }
}

function fromRawNodeSqliteValue(raw: unknown): SqlValue {
  if (raw === null || raw === undefined) return null;
  if (typeof raw === "bigint") return { tag: "int", value: raw };
  if (typeof raw === "number") return Number.isNaN(raw) ? null : { tag: "real", value: raw };
  if (typeof raw === "string") return { tag: "text", value: raw };
  if (raw instanceof Uint8Array) return { tag: "blob", value: new Uint8Array(raw) };
  throw new Error(`unexpected node:sqlite cell type: ${typeof raw}`);
}

function fromTypedOracleCell(typeTag: unknown, rawVal: unknown): SqlValue {
  switch (typeTag) {
    case "null":
      return null;
    case "integer":
      if (typeof rawVal === "bigint") return { tag: "int", value: rawVal };
      if (typeof rawVal === "number") return { tag: "int", value: BigInt(rawVal) };
      throw new Error(`expected integer cell value, got ${typeof rawVal}`);
    case "real": {
      const n = typeof rawVal === "number" ? rawVal : Number(rawVal);
      return Number.isNaN(n) ? null : { tag: "real", value: n };
    }
    case "text":
      return { tag: "text", value: utf8Decoder.decode(hexToBytes(String(rawVal ?? ""))) };
    case "blob":
      if (rawVal instanceof Uint8Array) return { tag: "blob", value: new Uint8Array(rawVal) };
      throw new Error(`expected Uint8Array for blob cell, got ${typeof rawVal}`);
    default:
      throw new Error(`unexpected SQLite typeof(): ${String(typeTag)}`);
  }
}

/** 末尾のセミコロンと空白を削り、CTE の中身として安全に埋め込める形にする。 */
function stripTrailingSemicolons(sql: string): string {
  let s = sql.trim();
  while (s.endsWith(";")) {
    s = s.slice(0, -1).trimEnd();
  }
  return s;
}

/** セミコロン区切りで複数の文を含むか字句解析で判定する。 */
function hasMultipleStatements(sql: string): boolean {
  const sc = new Scanner(sql);
  let seenToken = false;
  let seenSemicolonAfterToken = false;
  while (sc.next()) {
    const isSemi = sc.kind === "op" && sql.slice(sc.start, sc.end) === ";";
    if (isSemi) {
      if (seenToken) seenSemicolonAfterToken = true;
    } else {
      if (seenSemicolonAfterToken) return true;
      seenToken = true;
    }
  }
  return false;
}

/** 厳密 SQLite 差分オラクル。 */
export class SqliteOracle implements SqlEngine {
  readonly db: DatabaseSync;

  /** `doubleQuotedStrings` は、二重引用符の文字列を受ける SQLite (libSQL と CLI の既定) に合わせるとき true にする。 */
  constructor(filename = ":memory:", opts: { readonly doubleQuotedStrings?: boolean } = {}) {
    this.db = new DatabaseSync(filename, {
      readBigInts: true,
      enableDoubleQuotedStringLiterals: opts.doubleQuotedStrings ?? false,
    });
  }

  close(): void {
    this.db.close();
  }

  /** 複数文 DDL/DML などの生実行。 */
  exec(sql: string): void {
    this.db.exec(sql);
  }

  /**
   * 1 文を実行し、結果行がある場合は全セルを厳密な SqlValue として返す。
   * SELECT / WITH / VALUES 系は `AS MATERIALIZED` CTE ラッパ経由で
   * `typeof` と埋め込み NUL を無損失取得する。
   */
  run(sql: string, params: readonly SqlValue[] = []): OracleResult {
    if (params.length === 0 && hasMultipleStatements(sql)) {
      this.db.exec(sql);
      return { columns: [], rows: [] };
    }
    const bound = params.map(toNodeSqliteParam);
    const stmt = this.db.prepare(sql);
    const colMeta = stmt.columns();

    if (colMeta.length === 0) {
      stmt.run(...bound);
      return { columns: [], rows: [] };
    }

    const columns = colMeta.map((c) => c.name);
    const inner = stripTrailingSemicolons(sql);
    const colNames = columns.map((_, i) => `c${i}`);
    const projections = colNames
      .map(
        (n) =>
          `typeof(${n}), CASE typeof(${n}) WHEN 'text' THEN hex(CAST(${n} AS BLOB)) ELSE ${n} END`,
      )
      .join(", ");
    const wrappedSql = `WITH __dinf_oracle_q(${colNames.join(", ")}) AS MATERIALIZED (\n${inner}\n) SELECT ${projections} FROM __dinf_oracle_q`;

    try {
      const wrappedStmt = this.db.prepare(wrappedSql);
      wrappedStmt.setReturnArrays(true);
      const rawRows = wrappedStmt.all(...bound) as unknown as unknown[][];
      const rows: SqlValue[][] = rawRows.map((rawRow) => {
        const out: SqlValue[] = new Array(columns.length);
        for (let i = 0; i < columns.length; i++) {
          out[i] = fromTypedOracleCell(rawRow[i * 2], rawRow[i * 2 + 1]);
        }
        return out;
      });
      return { columns, rows };
    } catch {
      // PRAGMA / EXPLAIN / INSERT ... RETURNING など CTE で包めない文は直接実行にフォールバックする。
      stmt.setReturnArrays(true);
      const rawRows = stmt.all(...bound) as unknown as unknown[][];
      const rows: SqlValue[][] = rawRows.map((rawRow) => rawRow.map(fromRawNodeSqliteValue));
      return { columns, rows };
    }
  }

  /** ラッパなしで 1 文を実行する。走査の順を見る検査 (`reverse_unordered_selects`) で、外側のラッパの走査まで逆になるのを避ける。 */
  runPlain(sql: string, params: readonly SqlValue[] = []): OracleResult {
    const stmt = this.db.prepare(sql);
    const columns = stmt.columns().map((c) => c.name);
    stmt.setReturnArrays(true);
    const rawRows = stmt.all(...params.map(toNodeSqliteParam)) as unknown as unknown[][];
    return { columns, rows: rawRows.map((rawRow) => rawRow.map(fromRawNodeSqliteValue)) };
  }

  /** 読み取りクエリの実行 (run の別名)。 */
  query(sql: string, params: readonly SqlValue[] = []): OracleResult {
    return this.run(sql, params);
  }

  /** 単一スカラー値 (先頭行の先頭列) を返す。結果が空なら null。 */
  queryScalar(sql: string, params: readonly SqlValue[] = []): SqlValue {
    const res = this.run(sql, params);
    return res.rows[0]?.[0] ?? null;
  }
}

export interface StrictCompareOptions {
  /** 行・値のソート基準 (sqllogictest 互換)。既定 "nosort"。 */
  readonly sortMode?: "nosort" | "rowsort" | "valuesort";
  /** 列名まで厳密一致を要求するか。既定 false。 */
  readonly checkColumnNames?: boolean;
  /** REAL の -0.0 と +0.0 を別物とみなすか。既定 false。 */
  readonly distinguishNegZero?: boolean;
}

/** 2 つの SqlValue が型 (storage class) を含めて完全に等しいか判定する。 */
export function strictValueEqual(
  a: SqlValue,
  b: SqlValue,
  opts: { distinguishNegZero?: boolean } = {},
): boolean {
  if (a === null || b === null) return a === b;
  if (a.tag !== b.tag) return false;
  switch (a.tag) {
    case "int":
      return a.value === (b as typeof a).value;
    case "real": {
      const bv = (b as typeof a).value;
      return opts.distinguishNegZero ? Object.is(a.value, bv) : a.value === bv;
    }
    case "text":
      return a.value === (b as typeof a).value;
    case "blob":
      return bytesEqual(a.value, (b as typeof a).value);
  }
}

/** 診断メッセージ向けに記憶クラスと全精度値を明示して整形する。 */
export function formatStrictValue(v: SqlValue): string {
  if (v === null) return "NULL";
  switch (v.tag) {
    case "int":
      return `INT(${v.value.toString()})`;
    case "real":
      return `REAL(${Object.is(v.value, -0) ? "-0.0" : String(v.value)})`;
    case "text":
      return `TEXT(${JSON.stringify(v.value)})`;
    case "blob":
      return `BLOB(0x${bytesToHex(v.value)})`;
  }
}

const STRICT_TAG_ORDER: Record<ReturnType<typeof storageClassOf>, number> = {
  null: 0,
  int: 1,
  real: 2,
  text: 3,
  blob: 4,
};

/** 値比較に記憶クラス順のタイブレークを加えた決定論的全順序 (rowsort / valuesort 用)。 */
export function compareStrictOrder(a: SqlValue, b: SqlValue): -1 | 0 | 1 {
  const c = compareValues(a, b, "BINARY");
  if (c !== 0) return c;
  const ta = STRICT_TAG_ORDER[storageClassOf(a)];
  const tb = STRICT_TAG_ORDER[storageClassOf(b)];
  return ta < tb ? -1 : ta > tb ? 1 : 0;
}

function compareStrictRow(a: readonly SqlValue[], b: readonly SqlValue[]): -1 | 0 | 1 {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const c = compareStrictOrder(a[i]!, b[i]!);
    if (c !== 0) return c;
  }
  return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
}

/** 2 つの OracleResult を型・全精度値・NUL 含めて厳密比較する。 */
export function compareStrictResults(
  expected: OracleResult,
  actual: OracleResult,
  opts: StrictCompareOptions = {},
): { ok: boolean; diff?: string } {
  const sortMode = opts.sortMode ?? "nosort";

  if (opts.checkColumnNames) {
    if (
      expected.columns.length !== actual.columns.length ||
      expected.columns.some((c, i) => c !== actual.columns[i])
    ) {
      return {
        ok: false,
        diff: `column names mismatch: expected [${expected.columns.join(", ")}], actual [${actual.columns.join(", ")}]`,
      };
    }
  }

  if (sortMode === "valuesort") {
    const expFlat = expected.rows.flat().sort(compareStrictOrder);
    const actFlat = actual.rows.flat().sort(compareStrictOrder);
    if (expFlat.length !== actFlat.length) {
      return {
        ok: false,
        diff: `value count mismatch: expected ${expFlat.length}, actual ${actFlat.length}`,
      };
    }
    for (let i = 0; i < expFlat.length; i++) {
      if (!strictValueEqual(expFlat[i]!, actFlat[i]!, opts)) {
        return {
          ok: false,
          diff: `value[${i}] mismatch: expected ${formatStrictValue(expFlat[i]!)}, actual ${formatStrictValue(actFlat[i]!)}`,
        };
      }
    }
    return { ok: true };
  }

  const expRows = sortMode === "rowsort" ? [...expected.rows].sort(compareStrictRow) : expected.rows;
  const actRows = sortMode === "rowsort" ? [...actual.rows].sort(compareStrictRow) : actual.rows;

  if (expRows.length !== actRows.length) {
    return {
      ok: false,
      diff: `row count mismatch: expected ${expRows.length}, actual ${actRows.length}`,
    };
  }

  for (let r = 0; r < expRows.length; r++) {
    const er = expRows[r]!;
    const ar = actRows[r]!;
    if (er.length !== ar.length) {
      return {
        ok: false,
        diff: `row ${r} column count mismatch: expected ${er.length}, actual ${ar.length}`,
      };
    }
    for (let c = 0; c < er.length; c++) {
      if (!strictValueEqual(er[c]!, ar[c]!, opts)) {
        return {
          ok: false,
          diff: `cell (${r}, ${c}) mismatch: expected ${formatStrictValue(er[c]!)} [typeof=${typeofValue(er[c]!)}], actual ${formatStrictValue(ar[c]!)} [typeof=${typeofValue(ar[c]!)}]`,
        };
      }
    }
  }

  return { ok: true };
}
