// 入口 (D1 互換 API・Hrana・Service Binding) が共有する値と結果の形。
//
// - 値は内部では SqlValue (5 記憶クラス) のまま運び、利用者へ渡す直前にだけ JS の値へ変える。INTEGER は黙って丸めない
//   (intMode。"number" で JS の数に正確に収まらない INTEGER は誤りにする。v1 で持ち主が決めた契約をそのまま継ぐ)。
// - このファイルはアプリ側の薄いクライアント (src/binding.ts) にも入る。SQL の字句解析や実行層を import しない。
// - 文の実行者 (SqlExecutor) は形だけをここで決める。実装は同じ isolate のエンジン (src/api/executor.ts) か、
//   Service Binding の向こう (src/binding.ts) である。D1 互換 API (src/api/d1-api.ts) はどちらの上でも同じに動く。

import type { SqlValue } from "../value";

/** 結果の INTEGER を JS のどの形で返すか (@libsql/client と同じ 3 通り)。 */
export type IntMode = "number" | "bigint" | "string";
/** 利用者へ返す 1 つの値。BLOB は D1 と同じく 0..255 の数の配列。 */
export type JsValue = null | number | bigint | string | number[];

/** 実行する文 1 つ。args は位置の引数 (?、?NNN)、named は名前つきの引数 (:a、@a、$a。接頭辞は省いてもよい)。 */
export interface WireStatement {
  readonly sql: string;
  readonly args?: readonly SqlValue[];
  readonly named?: Readonly<Record<string, SqlValue>>;
}

/** 文 1 つの結果。値は SqlValue のまま (structured clone でそのまま運べる)。 */
export interface WireResult {
  readonly columns: readonly string[];
  readonly rows: readonly (readonly SqlValue[])[];
  readonly changes: number;
  /**
   * 同じ接続 (session か batch) が、rowid を持つ表へ最後に入れた行の rowid。SQLite の last_insert_rowid と同じく、行を
   * 入れなかった文と WITHOUT ROWID の表への INSERT は前の値を持ち越す。その接続がまだ 1 行も入れていなければ null。
   */
  readonly lastInsertRowid: bigint | null;
  readonly durationMs: number;
  /** この結果を見た後に始める読取が守るべき時刻 (D1 の bookmark)。16 進の HLC。 */
  readonly bookmark: string | null;
}

/** 接続 1 本 (SQLite の 1 接続にあたる)。明示取引はこの上でだけ続く。 */
export interface SqlSessionLike {
  execute(stmt: WireStatement): Promise<WireResult & { readonly inTransaction: boolean }>;
  /**
   * 全文を、開いた取引の一部として、全部か無かで実行する (D1 の batch)。1 文でも失敗すれば、この batch の書込だけを巻き戻し、取引は
   * 開いたまま残る。取引や、batch の外の SAVEPOINT を終える文は、実行せずに断る。
   */
  batch(stmts: readonly WireStatement[]): Promise<WireResult[]>;
  /** 取引が開いているか。失敗した文は結果を返さないので、その後の状態はこれで確かめる (失敗した COMMIT は取引を終えている)。 */
  inTransaction(): boolean | Promise<boolean>;
  /** 開いた取引があれば巻き戻して閉じる。何度呼んでもよい。 */
  close(): Promise<void>;
}

/** 文の実行者。execute と batch は自動確定、取引を続けるには openSession で接続を取る。 */
export interface SqlExecutorLike {
  execute(stmt: WireStatement, opts?: ExecOptions): Promise<WireResult>;
  /** 全文を 1 取引で実行する (D1 の batch)。1 文でも失敗すれば何も残さない。 */
  batch(stmts: readonly WireStatement[], opts?: ExecOptions): Promise<WireResult[]>;
  openSession(opts?: ExecOptions): Promise<SqlSessionLike>;
}

export interface ExecOptions {
  /** この時刻より前を読まない (D1 の Sessions API の bookmark)。 */
  readonly bookmark?: string | null;
}

/** Region の経路と範囲 (16 進文字列)。 */
export interface WireRegionRoute {
  readonly regionId: string;
  readonly routeEpoch: number;
  readonly startKeyHex: string;
  readonly endKeyHex: string;
}

/** バックアップ 1 件 (Service Binding 運用 API 用)。incomplete は目録が無い。deleted は消した後に部品が残っている。 */
export interface WireBackupInfo {
  readonly id: string;
  readonly state: "complete" | "incomplete" | "deleted";
  /** 表が表す時刻 (HLC の 16 進)。 */
  readonly pinTs?: string;
  readonly createdAtMs?: number;
  readonly rows?: number;
  readonly bytes?: number;
  readonly parts?: number;
  /** 取った側の DINF_DO_NAME_PREFIX (無ければ空)。 */
  readonly sourcePrefix?: string;
}
export interface WireRestoreResult {
  readonly backupId: string;
  readonly pinTs: string;
  readonly regions: number;
  readonly rows: number;
  readonly bytes: number;
}

/** Region 1 つの行数・容量・推奨分割キーの統計 (Service Binding 運用 API 用)。 */
export interface WireRegionStats extends WireRegionRoute {
  readonly lifecycle: string;
  readonly seq: number;
  readonly flushedSeq: number;
  readonly liveRows: number;
  readonly liveBytes: number;
  readonly overflowChunks: number;
  readonly overflowBytes: number;
  readonly tombstones: number;
  readonly activeGenerations: number;
  readonly databaseBytes: number | null;
  readonly suggestedSplitKeyHex: string | null;
  /** 自動 Split の希望があれば、その状態 (無ければ欄ごと無い)。 */
  readonly split?: WireSplitWish;
}

/**
 * Region の分割の希望 (MetaDO の記録)。open は順番か待ちの明けるのを待っている、cool は試行を使い切った後の冷却、dropped は
 * 条件を満たさなくなって捨てた記録。reason は直近の失敗か、捨てた理由。
 */
export interface WireSplitWish {
  readonly state: "open" | "cool" | "dropped";
  readonly tries: number;
  readonly reason: string | null;
  /** 次に試す時刻 (ms)。dropped では意味を持たない。 */
  readonly nextAtMs: number;
}

// ---- 誤りの運搬 ----

/** RPC を越える誤り。クラスは届かないので、名前と SQLite の誤りの種類 (code) を値で運ぶ。 */
export interface WireError {
  readonly name: string;
  readonly message: string;
  readonly code: string;
}

/** 入口から利用者へ返す誤り。code は SQLITE_CONSTRAINT・SQLITE_BUSY・UNSUPPORTED など。 */
export class DinfError extends Error {
  constructor(
    message: string,
    readonly code: string = "SQLITE_ERROR",
  ) {
    super(message);
    this.name = "DinfError";
  }
}

/** 誤りの種類。実行層の SqlError は code を持つ。取引の競合 (StaleSchemaError など) は再試行できる BUSY とみなす。 */
export function errorCode(e: unknown): string {
  if (e && typeof e === "object") {
    const code = (e as { code?: unknown }).code;
    if (typeof code === "string" && code) return code;
    const name = (e as { name?: unknown }).name;
    if (name === "StaleSchemaError" || name === "RetryableSplitError" || name === "NotOwnerError" || name === "SplitYieldError")
      return "SQLITE_BUSY";
    if (name === "RangeError" || name === "TypeError") return "SQLITE_MISUSE";
  }
  return "SQLITE_ERROR";
}

export function toWireError(e: unknown): WireError {
  if (e instanceof Error) return { name: e.name, message: e.message, code: errorCode(e) };
  return { name: "Error", message: String(e), code: "SQLITE_ERROR" };
}

export function fromWireError(w: WireError): DinfError {
  const e = new DinfError(w.message, w.code);
  e.name = w.name || "DinfError";
  return e;
}

/** RPC の応答の封筒。誤りも値として返すので、運ぶ途中で種類を失わない。 */
export type Envelope<T> = { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: WireError };

export async function enveloped<T>(run: () => Promise<T> | T): Promise<Envelope<T>> {
  try {
    return { ok: true, value: await run() };
  } catch (e) {
    return { ok: false, error: toWireError(e) };
  }
}

export function unwrap<T>(env: Envelope<T>): T {
  if (env.ok) return env.value;
  throw fromWireError(env.error);
}

// ---- JS の値 → SqlValue ----

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

const kindOf = (v: unknown): string => (Array.isArray(v) ? "an array" : v === null ? "null" : `a ${typeof v}`);

/** バイトの範囲だけを写す (Node の Buffer は共有の大きな ArrayBuffer の一部を指すことがある)。 */
export function copyBytes(v: ArrayBufferView | ArrayBuffer): Uint8Array {
  const src = v instanceof ArrayBuffer ? new Uint8Array(v) : new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
  const out = new Uint8Array(src.byteLength);
  out.set(src);
  return out;
}

/**
 * 引数 1 つを SqlValue にする (D1 互換 API・Service Binding)。
 *   - undefined と null は NULL、真偽値は INTEGER の 1 と 0、文字列は TEXT。
 *   - JS の数は、安全な整数なら INTEGER、ほかは REAL。-0 は符号を保つため REAL の -0.0、NaN は SQLite と同じく NULL。
 *   - bigint は INTEGER (64 ビットに収まらなければ断る)。
 *   - Uint8Array・ArrayBuffer・型つき配列・DataView はそのバイトの BLOB。
 *   - arrayAsBlob のときだけ、0..255 の数の配列を BLOB として受け付ける (D1 は BLOB を数の配列で受け渡す)。
 * index は引数の位置 (0 から)。誤りの文面には 1 から数えた番号で書く。
 */
export function jsToSql(v: unknown, index = 0, arrayAsBlob = false): SqlValue {
  switch (typeof v) {
    case "undefined":
      return null;
    case "boolean":
      return { tag: "int", value: v ? 1n : 0n };
    case "number":
      if (Number.isNaN(v)) return null;
      if (Number.isSafeInteger(v) && !Object.is(v, -0)) return { tag: "int", value: BigInt(v) };
      return { tag: "real", value: v };
    case "bigint":
      if (v < INT64_MIN || v > INT64_MAX)
        throw new DinfError(`parameter ${index + 1}: the integer ${v} does not fit in 64 bits`, "SQLITE_RANGE");
      return { tag: "int", value: v };
    case "string":
      return { tag: "text", value: v };
  }
  if (v === null) return null;
  if (v instanceof ArrayBuffer || ArrayBuffer.isView(v)) return { tag: "blob", value: copyBytes(v) };
  if (arrayAsBlob && Array.isArray(v)) {
    const bytes = new Uint8Array(v.length);
    for (let j = 0; j < v.length; j++) {
      const b: unknown = j in v ? v[j] : undefined;
      if (typeof b !== "number" || !(b >= 0 && b < 256))
        throw new DinfError(
          `parameter ${index + 1} is an array with ${kindOf(b)} at index ${j}; an array parameter is the bytes of a BLOB (numbers 0..255)`,
          "SQLITE_MISMATCH",
        );
      bytes[j] = b;
    }
    return { tag: "blob", value: bytes };
  }
  throw new DinfError(
    `parameter ${index + 1} is ${kindOf(v)}; a parameter must be null, a boolean, a number, a bigint, a string or bytes`,
    "SQLITE_MISMATCH",
  );
}

// ---- SqlValue → JS の値 ----

export function intModeOf(v: unknown): IntMode {
  if (v === undefined || v === null) return "number";
  if (v === "number" || v === "bigint" || v === "string") return v;
  throw new DinfError(`intMode must be "number", "bigint" or "string", not ${String(v)}`, "SQLITE_MISUSE");
}

function integerOut(v: bigint, mode: IntMode): number | bigint | string {
  if (mode === "bigint") return v;
  if (mode === "string") return String(v);
  if (v > MAX_SAFE || v < -MAX_SAFE)
    throw new DinfError(
      `the result holds the integer ${v}, which a JavaScript number cannot hold exactly; use intMode "bigint" or "string", or CAST it to TEXT`,
      "SQLITE_RANGE",
    );
  return Number(v);
}

export function sqlToJs(v: SqlValue, mode: IntMode): JsValue {
  if (v === null) return null;
  switch (v.tag) {
    case "int":
      return integerOut(v.value, mode);
    case "real":
      return v.value;
    case "text":
      return v.value;
    case "blob":
      // D1 は all・run・first・raw・batch の全てで BLOB を数の配列にする。Prisma の D1 の接続は、値の型からここが
      // Array であることに依って BLOB と見分ける。
      return Array.from(v.value);
  }
}

/** 結果の行を列名で引ける object にする。同名の列は後の列が勝つ (D1 と同じ)。 */
export function rowObjects(r: Pick<WireResult, "columns" | "rows">, mode: IntMode): Record<string, JsValue>[] {
  return r.rows.map((row) => {
    const out: Record<string, JsValue> = {};
    r.columns.forEach((c, i) => (out[c] = sqlToJs(row[i] ?? null, mode)));
    return out;
  });
}

export function rowArrays(r: Pick<WireResult, "rows">, mode: IntMode): JsValue[][] {
  return r.rows.map((row) => row.map((v) => sqlToJs(v, mode)));
}

/** last_insert_rowid を intMode の形にする。返す rowid がなければ null (JS の数に収まらない rowid も丸めず null)。 */
export function rowidOut(id: bigint | null, mode: IntMode): number | bigint | string | null {
  if (id === null) return null;
  if (mode === "number" && (id > MAX_SAFE || id < -MAX_SAFE)) return null;
  return integerOut(id, mode);
}

// ---- 文の先頭の語 ----

/**
 * 文の最初の語を大文字で返す (空白と注釈を飛ばす)。取引を始める文 (BEGIN・SAVEPOINT) を接続へ回すかどうかの判定にだけ使う。
 * 字句解析器を持ち込まないための最小の読み手で、語でなければ空文字を返す。
 */
export function leadingKeyword(sql: string): string {
  let i = 0;
  const n = sql.length;
  for (;;) {
    while (i < n && /\s/.test(sql[i]!)) i++;
    if (sql.startsWith("--", i)) {
      const nl = sql.indexOf("\n", i);
      if (nl < 0) return "";
      i = nl + 1;
      continue;
    }
    if (sql.startsWith("/*", i)) {
      const end = sql.indexOf("*/", i + 2);
      if (end < 0) return "";
      i = end + 2;
      continue;
    }
    break;
  }
  let j = i;
  while (j < n && /[A-Za-z_]/.test(sql[j]!)) j++;
  return sql.slice(i, j).toUpperCase();
}

/** 取引を開く文か (接続へ回す)。 */
export function opensTransaction(sql: string): boolean {
  const k = leadingKeyword(sql);
  return k === "BEGIN" || k === "SAVEPOINT";
}

/**
 * 文面を最上位の `;` で切る (引用と注釈の中の `;` は切らない)。字句解析器を持ち込まないための最小の読み手で、
 * 誤った字句は切らずにそのまま残し、実行層の構文解析に断らせる。
 */
export function splitTopLevel(sql: string): string[] {
  const parts: string[] = [];
  let from = 0;
  let i = 0;
  let content = false;
  const n = sql.length;
  while (i < n) {
    const c = sql[i]!;
    if (c === "-" && sql[i + 1] === "-") {
      const nl = sql.indexOf("\n", i);
      i = nl < 0 ? n : nl + 1;
      continue;
    }
    if (c === "/" && sql[i + 1] === "*") {
      const end = sql.indexOf("*/", i + 2);
      i = end < 0 ? n : end + 2;
      continue;
    }
    if (c === "'" || c === '"' || c === "`" || c === "[") {
      const close = c === "[" ? "]" : c;
      let j = i + 1;
      for (; j < n; j++) {
        if (sql[j] === close) {
          if (close !== "]" && sql[j + 1] === close) {
            j++;
            continue;
          }
          break;
        }
      }
      i = j + 1;
      content = true;
      continue;
    }
    if (c === ";") {
      if (content) parts.push(sql.slice(from, i));
      from = i + 1;
      content = false;
      i++;
      continue;
    }
    if (!/\s/.test(c)) content = true;
    i++;
  }
  if (content) parts.push(sql.slice(from));
  return parts;
}

// ---- bookmark ----

/** 2 つの bookmark の新しい方。どちらも同じ長さの 16 進なので、文字列の比較が時刻の比較になる。 */
export function laterBookmark(a: string | null | undefined, b: string | null | undefined): string | null {
  if (!a) return b ?? null;
  if (!b) return a;
  return a.length !== b.length ? (a.length > b.length ? a : b) : a > b ? a : b;
}
