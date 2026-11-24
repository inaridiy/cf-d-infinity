// 入口の共通の部品。
//
// 入口の不変条件: 外から来たメッセージ (HTTP の本文、Hrana の pipeline と WebSocket、Service Binding と D1 互換の API の引数) は、
// 入口で 1 度だけ、型のある値か、型のある断り (BadRequest) に解かれる。入口の奥 (実行、Db、Meta、シャード) は、確かめていない形を
// 見ない。壊れたメッセージは、接続を黙って殺さず、止めず、stream と行ロックを残さず、黙って捨てられない。
// 受け持つのは、プロトコルごとに 1 つの解読の module である。
//   src/decode/hrana.ts   Hrana (pipeline、WebSocket のメッセージ、baton)
//   src/decode/http.ts    HTTP の JSON (/sql、/batch、/ddl、/admin)
//   src/decode/js.ts      JS の値で届く引数 (Service Binding、D1 互換の API)
// どれも純粋で同期である。解き終わるまで Db を開かず、解いた後の実行は、形を確かめ直さない。検査は test/entry-fuzz.ts。
// ここには、それらが使う部品と、上限 (README の Limitations の「Request limits」に書く) を置く。
import { SqlError } from "./types";

export const ENTRY_LIMITS = {
  /** 1 回の HTTP の本文の文字数。 */
  bodyChars: 8 * 1024 * 1024,
  /** 1 回の要求の文の数 (`/batch` の文、Hrana の pipeline の要求、batch の段)。 */
  statements: 1000,
  /** 1 つの文の文字数。DO の SQLite は 100 KB を超える文を受け付けないが、Worker の SQLite で答える文もあるので、余裕を見る。 */
  sqlChars: 1024 * 1024,
  /** Hrana の batch の条件の、入れ子の深さ。条件は再帰で解き、再帰で評価するので、8 MB の JSON でスタックを使い切らないようにする。 */
  condDepth: 64,
  /** WebSocket の 1 つのメッセージの文字数かバイト数。 */
  wsMessage: 8 * 1024 * 1024,
  /** 1 つの WebSocket で開けるストリームの数。 */
  wsStreams: 64,
  /** 1 つの接続 (WebSocket か baton) が保存できる文の数。 */
  storedSql: 1000,
  /** WebSocket を開いてから hello が届くまでの期限 (ms)。 */
  helloMs: 10_000,
  /** 1 回に返す、遅い文の記録の数 (DinfMeta が残すのも、この数である)。 */
  slowQueries: 1000,
};

/**
 * 入口の断り。status は HTTP の状態の番号、code は Hrana の誤りの code である。Hrana の仕様は code を決めておらず、サーバに任せている。
 * ARGS_INVALID は、sqld が引数の誤りに使う code である。文を実行する前に断るので、断ったメッセージは何も書かない。
 */
export class BadRequest extends SqlError {
  constructor(readonly status: number, message: string, readonly code = "ARGS_INVALID") {
    super(message);
    this.name = "BadRequest";
  }
}

/** 解いた値か、断り。1 つの接続に並んだメッセージと、1 つの batch に並んだ段は、1 つが壊れていても、ほかは続く。 */
export type Decoded<T> = T | BadRequest;

/** f が断れば、断りを値として返す。断りでない失敗 (解読の欠陥) は、そのまま投げる。 */
export function decoded<T>(f: () => T): Decoded<T> {
  try {
    return f();
  } catch (e) {
    if (e instanceof BadRequest) return e;
    throw e;
  }
}

/**
 * 入口の規則を 1 つずつ外すスイッチ。検査 (test/entry-fuzz.test.ts) が、規則ごとに、外すと生成器が見つけることを確かめるのに使う。
 * 本番では、どれも入れない。
 */
export const entryFaults: {
  /** 名前つきの引数を、Object.prototype を継ぐ object に入れる (251bb14 まで)。 */
  plainNamedArgs?: boolean;
  /** 保存していない sql_id と、文面のない文を、空の文として実行する (251bb14 まで)。 */
  missingSqlIsEmpty?: boolean;
  /** 条件の入れ子の深さを見ない (251bb14 の前まで)。 */
  noCondDepth?: boolean;
  /** 形の壊れた段を、その段だけの誤りにする。前の段は実行される。 */
  brokenStepRuns?: boolean;
  /** Hrana の float の値の型を見ない (2026-11-16 まで)。 */
  floatUnchecked?: boolean;
  /** 開いている stream の番号の open_stream を受け付ける (251bb14 の前まで)。 */
  reopenStream?: boolean;
  /** 同じ pipeline の、close の後の要求を実行する (251bb14 まで)。 */
  serveClosedStream?: boolean;
  /** 答えられないメッセージの close を、前の要求の答えを待たずに送る (251bb14 まで)。 */
  closeOutOfTurn?: boolean;
  /** 接続が終わった後も、届いていた要求を実行する (251bb14 まで)。 */
  serveEndedSocket?: boolean;
  /** 接続の終わりに、実行中の要求を待たずに、1 度だけ stream を手放す (251bb14 まで)。 */
  releaseOnce?: boolean;
  /** WebSocket のメッセージが object かを見ない (251bb14 の前まで)。 */
  trustFrames?: boolean;
  /** 時刻 (token) でない値を、黙って 0 にする (251bb14 まで)。 */
  anyToken?: boolean;
  /** D1 互換の API の batch が、prepare の返したものでない文を受け付ける (251bb14 まで)。 */
  duckStatements?: boolean;
} = {};

// ---- 形を読む部品 ----

/** JSON の object。欄は own だけを読む (`__proto__` の欄や、Object.prototype の名前を、メッセージの欄と取り違えない)。 */
export type Shape = Readonly<Record<string, unknown>>;

export const isShape = (v: unknown): v is Shape => typeof v === "object" && v !== null && !Array.isArray(v);

/** 欄の値。なければ undefined。 */
export const field = (o: Shape, key: string): unknown => (Object.hasOwn(o, key) ? o[key] : undefined);

/** 誤りの文面に書く、JS の値の種類。値そのものは書かない (長いことも、書けないこともある)。 */
export const shown = (v: unknown): string =>
  v === undefined ? "nothing" : v === null ? "null" : Array.isArray(v) ? "an array" : typeof v === "object" ? "an object" : `a ${typeof v}`;

/** 誤りの文面に書く、短い文字列か、値の種類。 */
export const shownText = (v: unknown): string => (typeof v === "string" ? JSON.stringify(v.slice(0, 40)) : shown(v));

export function shape(v: unknown, what: string): Shape {
  if (!isShape(v)) throw new BadRequest(400, `${what} must be an object, not ${shown(v)}`);
  return v;
}

/** 配列。limit を超える数の要素は断る (413)。 */
export function list(v: unknown, what: string, limit = Infinity): readonly unknown[] {
  if (!Array.isArray(v)) throw new BadRequest(400, `${what} must be an array, not ${shown(v)}`);
  if (v.length > limit) throw new BadRequest(413, `${what}: at most ${limit} per request`);
  return v;
}

/** 番号 (request_id、stream_id、sql_id)。 */
export function wholeNumber(v: unknown, what: string, min = -Number.MAX_SAFE_INTEGER): number {
  if (typeof v !== "number" || !Number.isSafeInteger(v) || v < min) {
    throw new BadRequest(400, `${what} must be ${min === 0 ? "a non-negative" : min === 1 ? "a positive" : "a safe"} integer, not ${shown(v)}`);
  }
  return v;
}

/** 文の文面。長さの上限は、公開の入口 (HTTP と Hrana) だけが掛ける。 */
export function sqlText(v: unknown, limit = ENTRY_LIMITS.sqlChars): string {
  if (typeof v !== "string") throw new BadRequest(400, `sql must be a string, not ${shown(v)}`);
  if (v.length > limit) throw new BadRequest(413, `a statement is longer than ${limit} characters`);
  return v;
}

/** 因果の時刻 (token)。省略は「何も見ていない」である。 */
export function tokenTs(v: unknown): number {
  if (v === undefined || v === null) return 0;
  if (entryFaults.anyToken) return v as number;
  return wholeNumber(v, "token", 0);
}

/** トークンを一定時間で比べる。長さの違いだけは漏れる。 */
export function sameToken(a: string, b: string): boolean {
  if (a.length !== b.length) return false;
  let x = 0;
  for (let i = 0; i < a.length; i++) x |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return x === 0;
}
