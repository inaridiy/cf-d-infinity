// HTTP の JSON の入口 (/sql、/batch、/ddl、/admin) の解読 (src/entry.ts の入口の不変条件)。
import type { IntMode } from "../binding";
import { BadRequest, ENTRY_LIMITS, field, list, shape, shown, sqlText, tokenTs, wholeNumber } from "../entry";
import type { Value } from "../types";
import { intModeOf, kindOf, slowLimit, toValue } from "./js";

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

/**
 * 小数点か指数のある JSON の数の literal で、値が安全な整数のもの (`5.0`、`1e5`)。文面では REAL だが、JS の数としては D1 の規則
 * (安全な整数は INTEGER) で INTEGER になるので、numberLiterals が包んで印にする。印はこのクラスで、numberLiterals だけが作る。
 * JSON の本文にも structured clone にも作れないので、利用者は偽れない (Service Binding で届いた同じ形の object は、toValue が断る)。
 */
class RealLiteral {
  constructor(readonly value: number) {}
}

/**
 * HTTP の /sql と /batch の本文の reviver (docs/design-values.md の「D1 互換の API、Service Binding、HTTP の JSON」)。JSON の数の
 * literal を、元の文面 (reviver の context.source) で読む。JSON.parse は文面を JS の数に丸めるので、値からは型が分からない
 * (`5.0` は 5 に、`9223372036854775807` は隣の double になる)。
 *   - 数字だけの literal は INTEGER。安全な整数の外で 64 ビットに収まるものは、文面から bigint にする。64 ビットに収まらないものは、
 *     SQLite がその literal を読むのと同じく REAL で、JS の数のままにする。
 *   - 小数点か指数のある literal は REAL。値が安全な整数のものは、RealLiteral で包む (jsonValue が REAL として外す)。
 * 引数は配列の要素にだけあるので、配列の要素の数だけを読み替える。本文の token などの数は、JS の数のまま返す。
 * 元の文面を渡さない実行環境 (JSON.parse の source text access のない V8) では、数を JS の数のまま返し、jsonValue が D1 の規則
 * (安全な整数は INTEGER、ほかは REAL) で読む。そこでは `5.0` も INTEGER になる (2026-11-16。docs/sql-language.md の「引数の型」)。
 */
export function numberLiterals(this: unknown, _key: string, value: unknown, context?: { source?: string }): unknown {
  if (typeof value !== "number" || !Array.isArray(this)) return value;
  const source = context?.source;
  if (typeof source !== "string") return value;
  if (/^-?[0-9]+$/.test(source)) {
    // 64 ビットに収まらない literal は、BigInt にするまでもない (数 MB の数字の BigInt は、秒の単位の計算になる)。
    if (Number.isSafeInteger(value) || Math.abs(value) > 2 ** 63) return value;
    const big = BigInt(source);
    return big >= INT64_MIN && big <= INT64_MAX ? big : value;
  }
  return Number.isSafeInteger(value) ? new RealLiteral(value) : value;
}

/**
 * HTTP の本文の引数 1 つを値にする。numberLiterals の印は REAL、ほかの数と bigint は D1 互換の API と同じ toValue で読む
 * (印の付かなかった数は、数字だけの literal か、値が安全な整数でない数である)。JSON の配列と object は値ではないので断る。
 * JSON には BLOB を書く形がない。
 */
function jsonValue(v: unknown, i: number): Value {
  if (v instanceof RealLiteral) return v.value;
  if (typeof v === "object" && v !== null) {
    throw new BadRequest(400, `parameter ${i + 1} is ${kindOf(v)}; a parameter in JSON must be null, true, false, a number or a string (write a BLOB as x'...' in the statement, or use Hrana)`);
  }
  return toValue(v, i);
}

/** HTTP の /sql と /batch の引数 (numberLiterals で読んだ本文の params) を値にする。 */
export const jsonParams = (params: unknown): Value[] => (params === undefined || params === null ? [] : list(params, "params").map((v, i) => jsonValue(v, i)));

/**
 * 本文を JSON として読む。大きすぎれば 413、JSON でなければ 400 で断る。reviver は、利用者の値を運ぶ本文 (/sql と /batch) にだけ
 * 渡す (numberLiterals)。Hrana の本文は型を書いた値 (`float` の数は REAL) を運ぶので、渡さない。
 */
export async function readJson(request: Request, reviver?: typeof numberLiterals): Promise<unknown> {
  const declared = Number(request.headers.get("content-length") ?? 0);
  if (declared > ENTRY_LIMITS.bodyChars) throw new BadRequest(413, `request body is larger than ${ENTRY_LIMITS.bodyChars} bytes`);
  const text = await request.text();
  if (text.length > ENTRY_LIMITS.bodyChars) throw new BadRequest(413, `request body is larger than ${ENTRY_LIMITS.bodyChars} characters`);
  try {
    return JSON.parse(text, reviver as Parameters<typeof JSON.parse>[1]);
  } catch (e) {
    // reviver は入れ子を再帰で訪ねるので、深い入れ子はスタックを使い切る (reviver のない JSON.parse は再帰しない)。
    throw new BadRequest(400, e instanceof RangeError ? "request body is nested too deeply" : "request body is not JSON");
  }
}

const body = (v: unknown) => shape(v, "request body");

export interface SqlRequest {
  sql: string;
  params: Value[];
  token: number;
  mode: IntMode;
}
export interface BatchRequest {
  statements: { sql: string; params: Value[] }[];
  token: number;
  mode: IntMode;
}

export function decodeSql(v: unknown): SqlRequest {
  const b = body(v);
  return { sql: sqlText(field(b, "sql")), params: jsonParams(field(b, "params")), token: tokenTs(field(b, "token")), mode: intModeOf(field(b, "intMode"), true) };
}

/** 1 つの文でも壊れていれば、何も実行せずに断る。 */
export function decodeBatch(v: unknown): BatchRequest {
  const b = body(v);
  const statements = list(field(b, "statements"), "statements", ENTRY_LIMITS.statements).map((s, i) => {
    const o = shape(s, `statement ${i + 1}`);
    return { sql: sqlText(field(o, "sql")), params: jsonParams(field(o, "params")) };
  });
  return { statements, token: tokenTs(field(b, "token")), mode: intModeOf(field(b, "intMode"), true) };
}

export function decodeDdl(v: unknown): { sql: string; token: number } {
  const b = body(v);
  return { sql: sqlText(field(b, "sql")), token: tokenTs(field(b, "token")) };
}

/** 管理の操作。cluster と shards と parent と child は、Durable Object の名前と数になる (入口の安全の確認、指摘 8)。 */
export type AdminRequest = { cluster: string; shards: number | undefined } & (
  | { op: "ddl"; sql: string }
  | { op: "split"; parent: string; child: string }
  | { op: "slow"; limit: number }
  | { op: "rowstats" | "status" }
);

function clusterName(name: unknown): string {
  if (name === undefined) return "shard";
  if (typeof name !== "string" || !/^[A-Za-z0-9_-]{1,64}$/.test(name)) throw new BadRequest(400, "cluster must be 1 to 64 letters, digits, '_' or '-'");
  return name;
}

/** シャードの名前。`<クラスタ>-<番号>` の形でなければ、別のクラスタの Meta を見るシャードができる。 */
function shardName(cluster: string, id: unknown): string {
  const at = cluster.length + 1;
  if (typeof id !== "string" || !id.startsWith(`${cluster}-`) || !/^[0-9]{1,6}$/.test(id.slice(at))) throw new BadRequest(400, `shard must look like ${cluster}-<number>`);
  return id;
}

/** 初めのシャードの数。 */
function shardCount(n: unknown): number | undefined {
  if (n === undefined) return undefined;
  const count = wholeNumber(n, "shards", 1);
  if (count > 4096) throw new BadRequest(400, `shards must be an integer from 1 to 4096, not ${shown(n)}`);
  return count;
}

export function decodeAdmin(path: string, v: unknown): AdminRequest {
  const b = body(v);
  const cluster = clusterName(field(b, "cluster"));
  const at = { cluster, shards: shardCount(field(b, "shards")) };
  switch (path) {
    case "/admin/ddl": return { ...at, op: "ddl", sql: sqlText(field(b, "sql")) };
    case "/admin/split": return { ...at, op: "split", parent: shardName(cluster, field(b, "parent")), child: shardName(cluster, field(b, "child")) };
    case "/admin/slow": return { ...at, op: "slow", limit: slowLimit(field(b, "limit")) };
    case "/admin/rowstats": return { ...at, op: "rowstats" };
    case "/admin/status": return { ...at, op: "status" };
    default: throw new BadRequest(400, `unknown admin path ${path}`);
  }
}
