// 入口の生成器と判定 (入口の不変条件: 外から来たメッセージは、入口で 1 度だけ、型のある値か型のある断りに解かれる。入口の奥は、確かめて
// いない形を見ない。壊れたメッセージは、接続を黙って殺さず、止めず、stream と行ロックを残さず、黙って捨てられない)。
//
// seed ごとに、正しい要求の列 (HTTP の /sql、/batch、/ddl、/admin、Hrana の pipeline と WebSocket、Service Binding、D1 互換の API) を作り、
// 2 回流す。1 回目は正しい要求だけ、2 回目は、その間に壊れたメッセージを混ぜ、正しい要求にも無害な余分 (知らない欄) を足す。
// 壊れたメッセージは、正しいメッセージの木の 1 か所を壊して作る。どう答えるべきかは、実装とは別に書いた、受け付ける形の定義 (下の ok…)
// が決める。判定は次のとおり。件数は rule ごとに数える。
//   internal-error       断りの文面が、内部の関数の誤り (TypeError など) である。HTTP の状態は、誤りをどれも 400 にするので、状態では見えない
//   status-5xx           入口が 5xx を返したか、投げた
//   unvalidated-shape    Db、Meta、シャードへ、確かめていない形が届いた (test/entry-world.ts)
//   accepted-malformed   受け付けない形を、成功と答えた
//   refused-valid        受け付ける形を、断った
//   refused-with-effects 断ったのに、シャードへ要求を送ったか、行を書いた
//   unanswered           答えない request_id か、答えの数が合わない
//   swallowed            答えられないメッセージを、閉じもせずに捨てた
//   closed-badly         閉じる code が決まりと違うか、答えてよいメッセージで閉じた
//   leak                 終わった接続の行ロック、session、タイマーが残った。静止した状態に intent が残った
//   answers-differ       正しい要求の答えか、最後の表の中身が、壊れたメッセージがないときと違う
//   wrong-answer         正しい要求の答えが、計算した期待と違う
//   recorded             入口が、起きるはずのない誤りとして記録した (console.error)
//   unhandled-rejection  誰も受け取らない失敗が残った
//
// 生成しないもの: 位置の引数と名前つきの引数を両方持つ文 (位置の引数が NULL になる。test/open/positional-and-named-args.test.ts)、
// 大きな番号の引数 (`?300000000`。test/open/parameter-number-limit.test.ts)。どちらも入口ではなく src/sql/cst.ts の bindParams の欠陥である。
import * as entryModule from "../src/entry";
import { ADMIN, INTERNAL, TOKEN, World, internal, show, type ClientSocket, type Entries, type Finding } from "./entry-world";
import { quiescentProblems } from "./invariants";
import { prng } from "./sim";

const LIMITS = Object.assign({ condDepth: 64 }, entryModule.ENTRY_LIMITS) as { condDepth: number; sqlChars: number; statements: number; bodyChars: number; wsMessage: number };

class Rand {
  readonly next: () => number;
  constructor(seed: number) {
    this.next = prng(seed);
  }
  int(n: number): number {
    return Math.floor(this.next() * n);
  }
  pick<T>(a: readonly T[]): T {
    return a[this.int(a.length)]!;
  }
  chance(p: number): boolean {
    return this.next() < p;
  }
}

type Json = unknown;
type Obj = Record<string, Json>;
const isObj = (v: unknown): v is Obj => typeof v === "object" && v !== null && !Array.isArray(v);
const own = (o: Obj, k: string): unknown => (Object.hasOwn(o, k) ? o[k] : undefined);
const absent = (v: unknown) => v === undefined || v === null;
const isInt = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v);

// ---- 受け付ける形の定義 (実装とは別に書く) ----

const okSql = (v: unknown) => typeof v === "string" && v.length <= LIMITS.sqlChars;
const okToken = (v: unknown) => absent(v) || (isInt(v) && v >= 0);

function okHValue(v: unknown): boolean {
  if (!isObj(v)) return false;
  const value = own(v, "value");
  switch (own(v, "type")) {
    case "null": return true;
    case "integer": return typeof value === "string" && /^-?[0-9]+$/.test(value) && BigInt(value) >= -(2n ** 63n) && BigInt(value) < 2n ** 63n;
    case "float": return typeof value === "number";
    case "text": return typeof value === "string";
    case "blob": {
      const b = own(v, "base64");
      return typeof b === "string" && /^[A-Za-z0-9+/]*={0,2}$/.test(b) && Buffer.from(b, "base64").toString("base64").replace(/=+$/, "").length === b.replace(/=+$/, "").length
        && (b.replace(/=+$/, "").length === b.length || b.length % 4 === 0);
    }
    default: return false;
  }
}

/** 文 (か、文を名指す要求) の、文面か保存した文の番号。 */
function okText(s: Obj, stored: ReadonlySet<number>): boolean {
  const [sql, id] = [own(s, "sql"), own(s, "sql_id")];
  if (!absent(sql) && !okSql(sql)) return false;
  if (!absent(id) && !isInt(id)) return false;
  return !absent(sql) || (isInt(id) && stored.has(id));
}

function okStmt(s: unknown, stored: ReadonlySet<number>): boolean {
  if (!isObj(s) || !okText(s, stored)) return false;
  const [args, named, rows] = [own(s, "args"), own(s, "named_args"), own(s, "want_rows")];
  if (!absent(args) && !(Array.isArray(args) && args.every(okHValue))) return false;
  if (!absent(named) && !(Array.isArray(named) && named.every((a) => isObj(a) && typeof own(a, "name") === "string" && okHValue(own(a, "value"))))) return false;
  return absent(rows) || typeof rows === "boolean";
}

function okCond(c: unknown, depth = 0): boolean {
  if (depth > LIMITS.condDepth || !isObj(c)) return false;
  switch (own(c, "type")) {
    case "ok": case "error": { const s = own(c, "step"); return isInt(s) && s >= 0; }
    case "not": return okCond(own(c, "cond"), depth + 1);
    case "and": case "or": { const l = own(c, "conds"); return Array.isArray(l) && l.every((x) => okCond(x, depth + 1)); }
    case "is_autocommit": return true;
    default: return false;
  }
}

/** 要求への期待。"steps" は、batch の段ごとの期待である (文の形の誤りは、その段だけの誤りになる)。 */
type Expect = "ok" | "refuse" | "any" | { steps: ("any" | "refuse")[] };

/** Hrana の要求 1 つが受け付ける形か。streams は WebSocket のときの、開いている stream。 */
function classify(r: unknown, stored: ReadonlySet<number>, streams: ReadonlySet<number> | null): Expect {
  if (!isObj(r)) return "refuse";
  const type = own(r, "type");
  if (streams) {
    const id = own(r, "stream_id");
    if (type === "open_stream") return isInt(id) && !streams.has(id) ? "any" : "refuse";
    if (type === "close_stream") return isInt(id) ? "any" : "refuse";
    if (type !== "store_sql" && type !== "close_sql" && !(isInt(id) && streams.has(id))) return "refuse";
  }
  switch (type) {
    case "execute": return okStmt(own(r, "stmt"), stored) ? "any" : "refuse";
    case "batch": {
      const b = own(r, "batch");
      const steps = isObj(b) ? own(b, "steps") : undefined;
      if (!Array.isArray(steps) || steps.length > LIMITS.statements) return "refuse";
      if (!steps.every((s) => isObj(s) && (absent(own(s, "condition")) || okCond(own(s, "condition"))))) return "refuse";
      return { steps: steps.map((s) => (okStmt(own(s as Obj, "stmt"), stored) ? "any" : "refuse")) };
    }
    case "sequence": case "describe": return okText(r, stored) ? "any" : "refuse";
    case "store_sql": return isInt(own(r, "sql_id")) && okSql(own(r, "sql")) ? "any" : "refuse";
    case "close_sql": return isInt(own(r, "sql_id")) ? "any" : "refuse";
    case "get_autocommit": return "any";
    case "close": return streams ? "refuse" : "any";
    default: return "refuse";
  }
}

const okJsonParams = (p: unknown) => absent(p) || (Array.isArray(p) && p.every((v) => v === null || ["boolean", "number", "string"].includes(typeof v)));
const okJsonMode = (m: unknown) => m === undefined || m === "number" || m === "string";
function okHttp(path: string, b: unknown): boolean {
  if (!isObj(b)) return false;
  switch (path) {
    case "/sql": return okSql(own(b, "sql")) && okJsonParams(own(b, "params")) && okToken(own(b, "token")) && okJsonMode(own(b, "intMode"));
    case "/batch": {
      const l = own(b, "statements");
      return Array.isArray(l) && l.length <= LIMITS.statements && l.every((s) => isObj(s) && okSql(own(s, "sql")) && okJsonParams(own(s, "params")))
        && okToken(own(b, "token")) && okJsonMode(own(b, "intMode"));
    }
    case "/ddl": return okSql(own(b, "sql")) && okToken(own(b, "token"));
  }
  const [cluster, shards, limit] = [own(b, "cluster"), own(b, "shards"), own(b, "limit")];
  if (cluster !== undefined && !(typeof cluster === "string" && /^[A-Za-z0-9_-]{1,64}$/.test(cluster))) return false;
  if (shards !== undefined && !(isInt(shards) && shards >= 1 && shards <= 4096)) return false;
  const shard = (v: unknown) => typeof v === "string" && new RegExp(`^${cluster ?? "shard"}-[0-9]{1,6}$`).test(v);
  switch (path) {
    case "/admin/ddl": return okSql(own(b, "sql"));
    case "/admin/split": return shard(own(b, "parent")) && shard(own(b, "child"));
    case "/admin/slow": return limit === undefined || (typeof limit === "number" && Number.isFinite(limit));
    case "/admin/status": case "/admin/rowstats": return true;
    default: return false;
  }
}

const okJs = (v: unknown): boolean =>
  absent(v) || ["boolean", "number", "string"].includes(typeof v) || (typeof v === "bigint" && v >= -(2n ** 63n) && v < 2n ** 63n) || v instanceof ArrayBuffer || ArrayBuffer.isView(v);
const okJsParams = (p: unknown) => p === undefined || (Array.isArray(p) && Array.from(p as unknown[]).every(okJs));
const okMode = (m: unknown) => m === undefined || m === "number" || m === "bigint" || m === "string";
const okRpc: Record<string, (a: unknown[]) => Expect> = {
  query: ([sql, params, token, mode]) => (typeof sql === "string" && okJsParams(params) && okToken(token) && okMode(mode) ? "any" : "refuse"),
  queryElements: ([sql, params, token, mode]) =>
    typeof sql === "string" && (params === undefined || (Array.isArray(params) && params.every((e) => e === null || typeof e === "string"))) && okToken(token) && okMode(mode) ? "any" : "refuse",
  batch: ([list, token, mode]) =>
    Array.isArray(list) && list.every((s) => isObj(s) && typeof own(s, "sql") === "string" && okJsParams(own(s, "params"))) && okToken(token) && okMode(mode) ? "any" : "refuse",
  begin: ([mode, token, ints]) => ((mode === undefined || mode === "write" || mode === "deferred") && okToken(token) && okMode(ints) ? "any" : "refuse"),
  slowQueries: ([limit]) => (limit === undefined || (typeof limit === "number" && Number.isFinite(limit)) ? "any" : "refuse"),
  exportRows: ([table, cursor, limit]) => {
    const okCursor = absent(cursor) || (isObj(cursor) && isInt(cursor.shard) && cursor.shard >= 0
      && (absent(cursor.after) || Array.isArray(cursor.after)) && (cursor.seen === undefined || (isInt(cursor.seen) && cursor.seen >= 0)));
    return typeof table === "string" && okCursor && (limit === undefined || (isInt(limit) && limit >= 1)) ? "any" : "refuse";
  },
  importRows: ([table, columns, rows, format]) =>
    typeof table === "string" && Array.isArray(columns) && columns.every((c) => typeof c === "string") && Array.isArray(rows) && format === 1 ? "any" : "refuse",
  execute: ([sql, params]) => (typeof sql === "string" && okJsParams(params) ? "any" : "refuse"),
};

// ---- 壊し方 ----

/** JSON の文面に直に書く literal。JSON.stringify で書けない数である。 */
const RAW = "@@raw:";
const toText = (v: unknown) => JSON.stringify(v).replace(/"@@raw:([^"]*)"/g, "$1");

const deepList = (n: number) => {
  let v: unknown = 1;
  for (let i = 0; i < n; i++) v = [v];
  return v;
};
const proto = (value: unknown) => Object.defineProperty({}, "__proto__", { value, enumerable: true, configurable: true, writable: true }) as Obj;

const JUNK: (() => unknown)[] = [
  () => null, () => true, () => false, () => 0, () => -1, () => 1.5, () => 2 ** 53, () => -(2 ** 60), () => 1e308, () => 7,
  () => `${RAW}1e999`, () => `${RAW}-1e999`, () => `${RAW}9007199254740993`, () => `${RAW}-0`, () => `${RAW}1${"0".repeat(60)}`,
  () => "", () => "x", () => "1", () => "0", () => "__proto__", () => "constructor", () => "toString", () => "9".repeat(30), () => "\u0000", () => "\ud800",
  () => [], () => ({}), () => [1, 2], () => [null], () => [[]], () => ({ type: "x" }), () => ({ length: 3 }), () => ({ length: -1 }), () => deepList(300),
  () => proto({ type: "execute", sql: "SELECT 1" }), () => ({ constructor: { name: "x" } }), () => ({ toString: 5 }), () => ({ then: "x" }), () => ({ toJSON: 5 }),
];

/** 木の中の場所を全部並べる。 */
function places(v: unknown, at: (string | number)[] = []): (string | number)[][] {
  const here = [at];
  if (Array.isArray(v)) return [...here, ...v.flatMap((x, i) => places(x, [...at, i]))];
  if (isObj(v)) return [...here, ...Object.keys(v).flatMap((k) => places(v[k], [...at, k]))];
  return here;
}

function edit(root: unknown, at: (string | number)[], f: (v: unknown, parent: Obj | unknown[] | null, key: string | number | null) => unknown): unknown {
  if (at.length === 0) return f(root, null, null);
  const copy: unknown = structuredClone(root);
  let parent = copy as Record<string | number, unknown>;
  for (const k of at.slice(0, -1)) parent = parent[k] as Record<string | number, unknown>;
  const key = at[at.length - 1]!;
  const next = f(parent[key], parent as Obj, key);
  if (next === DELETE) Array.isArray(parent) ? parent.splice(key as number, 1) : delete parent[key];
  else parent[key] = next;
  return copy;
}
const DELETE = Symbol("delete");

/** 木の 1 か所を壊す。 */
function mutate(r: Rand, root: unknown, junk: readonly (() => unknown)[] = JUNK): unknown {
  const at = r.pick(places(root));
  return edit(root, at, (v) => {
    switch (r.int(8)) {
      case 0: return at.length > 0 ? DELETE : r.pick(junk)();
      case 1: return Array.isArray(v) ? [...(v as unknown[]), r.pick(junk)()] : r.pick(junk)();
      case 2: return [v];
      case 3: return isObj(v) ? { ...v, [r.pick(["type", "sql", "step", "cond", "conds", "stmt", "stream_id", "sql_id", "args", "baton", "x"])]: r.pick(junk)() } : r.pick(junk)();
      default: return r.pick(junk)();
    }
  });
}

/** 無害な余分 (知らない欄)。受け付ける形も意味も変えない。 */
function decorate(r: Rand, root: unknown): unknown {
  const objects = places(root).filter((p) => isObj(p.reduce<unknown>((v, k) => (v as Obj)[k], root)));
  const at = r.pick(objects);
  return edit(root, at, (v) => {
    const o = { ...(v as Obj) };
    const key = r.pick(["zzz", "__proto__", "constructor", "toString", "hasOwnProperty", "length", "then", "replication_index_x"]);
    Object.defineProperty(o, key, { value: r.pick(JUNK)(), enumerable: true, configurable: true, writable: true });
    return o;
  });
}

// ---- 正しい要求 ----

type Scalar = null | bigint | number | string | Uint8Array;
const hv = (v: Scalar): Obj =>
  v === null ? { type: "null" }
    : typeof v === "bigint" ? { type: "integer", value: String(v) }
      : typeof v === "number" ? { type: "float", value: v }
        : typeof v === "string" ? { type: "text", value: v }
          : { type: "blob", base64: Buffer.from(v).toString("base64") };
const scalar = (r: Rand): Scalar =>
  r.pick<() => Scalar>([
    () => null, () => BigInt(r.int(1000)), () => 2n ** 62n + BigInt(r.int(100)), () => r.int(1000) / 8, () => `s${r.int(100)}`, () => "", () => "éあ",
    () => new Uint8Array([r.int(256), 0, 255]), () => new Uint8Array(0),
  ])();

/** 正しい要求 1 つ。want は、計算した期待 (答えの行)。 */
interface Valid {
  req: Obj;
  want?: Obj[][];
}

const execute = (sql: string, args: Scalar[] = []): Valid => ({ req: { type: "execute", stmt: { sql, args: args.map(hv), want_rows: true } } });

/** stream の上の正しい要求の列。表 t は、その stream だけが使う。終わりに取引は開いていない。 */
function streamScript(r: Rand, t: string, n: number): Valid[] {
  const out: Valid[] = [];
  let id = 100;
  const row = () => BigInt(1 + r.int(6));
  const one = (): Valid =>
    r.pick<() => Valid>([
      () => execute(`SELECT id, v, n FROM ${t} WHERE id = ?1`, [row()]),
      () => execute(`INSERT INTO ${t}(id, v, n) VALUES (?1, ?2, ?3)`, [BigInt(++id), scalar(r), BigInt(r.int(10))]),
      () => execute(`UPDATE ${t} SET n = n + ?2 WHERE id = ?1`, [row(), BigInt(1 + r.int(5))]),
      () => execute(`DELETE FROM ${t} WHERE id = ?1`, [BigInt(101 + r.int(6))]),
      () => execute(`SELECT count(*) AS c, sum(n) AS s FROM ${t}`),
      () => execute(`INSERT INTO ${t}(id, v, n) VALUES (1, 'dup', 0)`),
      () => execute("SELECT nope"),
    ])();
  while (out.length < n) {
    switch (r.int(8)) {
      case 0: { // 引数がそのまま返る
        const v = scalar(r);
        out.push({ ...execute("SELECT ?1 AS a", [v]), want: [[hv(v)]] });
        break;
      }
      case 1: { // 名前つきの引数。名前の印は、あってもなくてもよい。渡していない名前は NULL である
        const [a, b] = [scalar(r), scalar(r)];
        const bare = r.chance(0.5);
        const ghost = r.pick(["toString", "constructor", "length", "valueOf", "hasOwnProperty", "missing", "buffer"]);
        const named = [{ name: bare ? "a" : ":a", value: hv(a) }, { name: bare ? "b" : "@b", value: hv(b) }];
        if (r.chance(0.3)) named.push({ name: r.pick(["__proto__", ":__proto__", "constructor", "zz"]), value: hv(r.chance(0.5) ? new Uint8Array([1, 2]) : scalar(r)) });
        out.push({
          req: { type: "execute", stmt: { sql: `SELECT :a AS a, @b AS b, $${ghost}_ AS g, :${ghost} AS h`, named_args: named } },
          want: [[hv(a), hv(b), hv(null), ghost === "constructor" && named[2]?.name === "constructor" ? named[2]!.value : hv(null)]],
        });
        break;
      }
      case 2: { // 保存した文
        const k = 1 + r.int(3);
        const v = BigInt(r.int(50));
        out.push({ req: { type: "store_sql", sql_id: k, sql: "SELECT ?1 + 1 AS a" } });
        out.push({ req: { type: "execute", stmt: { sql_id: k, args: [hv(v)] } }, want: [[hv(v + 1n)]] });
        out.push({ req: { type: "close_sql", sql_id: k } });
        break;
      }
      case 3: // libSQL のクライアントが送る形の batch
        out.push({
          req: {
            type: "batch",
            batch: {
              steps: [
                { stmt: { sql: r.pick(["BEGIN", "BEGIN IMMEDIATE"]), want_rows: false } },
                { condition: { type: "ok", step: 0 }, stmt: one().req.stmt },
                { condition: { type: "and", conds: [{ type: "ok", step: 1 }, { type: "not", cond: { type: "is_autocommit" } }] }, stmt: one().req.stmt },
                { condition: { type: "ok", step: 2 }, stmt: { sql: "COMMIT" } },
                { condition: { type: "not", cond: { type: "ok", step: 3 } }, stmt: { sql: "ROLLBACK" } },
              ],
            },
          },
        });
        break;
      case 4: { // 取引
        out.push(execute(r.pick(["BEGIN", "BEGIN IMMEDIATE"])));
        for (let i = r.int(4); i > 0; i--) out.push(one());
        out.push({ req: { type: "get_autocommit" } });
        out.push(execute(r.pick(["COMMIT", "ROLLBACK"])));
        break;
      }
      case 5:
        out.push({ req: { type: "sequence", sql: "SELECT 1; SELECT 2" } }, { req: { type: "describe", sql: "SELECT 1" } });
        break;
      default: out.push(one());
    }
  }
  return out;
}

// ---- 壊れた要求 ----

interface Broken {
  text: string;
  expect: Expect;
}

/** 書き込みも、接続の状態も変えない、正しい要求。壊した後も受け付ける形なら、答えが誤りでも成功でもよい。 */
const probe = (r: Rand): Obj =>
  r.pick<() => Obj>([
    () => ({ type: "execute", stmt: { sql: "SELECT ?1 AS a, ?2 AS b", args: [hv(scalar(r)), hv(scalar(r))], want_rows: true } }),
    () => ({ type: "execute", stmt: { sql: "SELECT :a AS a", named_args: [{ name: ":a", value: hv(scalar(r)) }], want_rows: false } }),
    () => ({ type: "execute", stmt: { sql: "SELECT v FROM lk WHERE id = 1", args: [] } }),
    () => ({
      type: "batch",
      batch: {
        steps: [
          { stmt: { sql: "SELECT 1", args: [] } },
          { condition: { type: "ok", step: 0 }, stmt: { sql: "SELECT ?1", args: [hv(scalar(r))] } },
          { condition: { type: "or", conds: [{ type: "error", step: 1 }, { type: "not", cond: { type: "is_autocommit" } }] }, stmt: { sql: "SELECT 3" } },
        ],
      },
    }),
    () => ({ type: "sequence", sql: "SELECT 1" }),
    () => ({ type: "describe", sql: "SELECT 1" }),
    () => ({ type: "get_autocommit" }),
  ])();

/** 壊した後も受け付ける形なら、状態を変える要求。受け付けない形に壊れたものだけを使う。 */
const stateful = (r: Rand): Obj =>
  r.pick<() => Obj>([
    () => ({ type: "store_sql", sql_id: 1000 + r.int(9), sql: "SELECT 1" }),
    () => ({ type: "close_sql", sql_id: 1000 + r.int(9) }),
    () => ({ type: "execute", stmt: { sql: "INSERT INTO g VALUES (?1)", args: [hv(BigInt(r.int(1e6)))] } }),
    () => ({ type: "sequence", sql: "INSERT INTO g VALUES (77)" }),
  ])();

const notCond = (n: number) => '{"type":"not","cond":'.repeat(n) + '{"type":"is_autocommit"}' + "}".repeat(n);

/** 壊れた要求を 1 つ作る。stream は WebSocket のときの宛先の stream、open は、その接続で開いている全部の stream (壊した番号が当たり得る)。 */
function brokenRequest(r: Rand, stored: ReadonlySet<number>, stream: number | null, open: readonly number[] = []): Broken {
  const streams = stream === null ? null : new Set(open);
  const at = (o: Obj): Obj => (stream === null || ["store_sql", "close_sql"].includes(o.type as string) ? o : { ...o, stream_id: stream });
  const on = stream === null ? "" : `"stream_id":${stream},`;
  const made = (o: unknown): Broken => {
    const text = toText(o);
    return { text, expect: classify(JSON.parse(text), stored, streams) };
  };
  switch (r.int(17)) {
    case 14: case 15: { // 型の印と値の合わない引数
      const type = r.pick(["null", "integer", "float", "text", "blob", "bogus"]);
      const value = r.chance(0.5) ? { type, value: r.pick(JUNK)() } : { type, base64: r.pick(JUNK)(), value: r.pick(JUNK)() };
      return made(at({ type: "execute", stmt: r.chance(0.5) ? { sql: "SELECT ?1 AS a", args: [value] } : { sql: "SELECT :a AS a", named_args: [{ name: "a", value }] } }));
    }
    case 16: // 開いている stream の番号
      if (stream !== null) return made({ type: "open_stream", stream_id: r.pick(open) });
      return made(r.pick(JUNK)());
    case 0: return made(r.pick(JUNK)());
    case 1: return made(at({ type: r.pick(["bogus", "Execute", "open_cursor", "fetch_cursor", "__proto__", "constructor", "toString", "", " execute"]), stmt: { sql: "INSERT INTO g VALUES (1)" }, cursor_id: 1 }));
    case 2: return made(at({ type: "execute", stmt: { sql_id: 5000 + r.int(9), args: [] } })); // 保存していない番号
    case 3: return made(at(r.pick([{ type: "execute", stmt: {} }, { type: "sequence" }, { type: "describe" }, { type: "execute", stmt: { sql: null, sql_id: null } }, { type: "store_sql", sql_id: 1001 }])));
    case 4: { // 深い条件。境目と、その外
      const n = r.pick([LIMITS.condDepth, LIMITS.condDepth + 1, 200, 12_000]);
      const write = n > LIMITS.condDepth;
      return {
        text: `{"type":"batch",${on}"batch":{"steps":[{"stmt":{"sql":"${write ? `INSERT INTO g VALUES (${r.int(1e6)})` : "SELECT 1"}"}},{"condition":${notCond(n)},"stmt":{"sql":"SELECT 2"}}]}}`,
        expect: write ? "refuse" : { steps: ["any", "any"] },
      };
    }
    case 5: { // 後の段の条件が壊れた batch は、前の段も実行しない
      const steps: unknown[] = [{ stmt: { sql: "INSERT INTO g VALUES (?1)", args: [hv(BigInt(r.int(1e6)))] } }, { condition: { type: "ok", step: 0 }, stmt: { sql: "SELECT 1" } }];
      steps.push(r.pick<unknown>([
        null, 5, "x", [], { condition: 5, stmt: { sql: "SELECT 1" } }, { condition: { type: "bogus" }, stmt: { sql: "SELECT 1" } }, { condition: {}, stmt: { sql: "SELECT 1" } },
        { condition: { type: "ok", step: "0" }, stmt: { sql: "SELECT 1" } }, { condition: { type: "error", step: -1 }, stmt: { sql: "SELECT 1" } },
        { condition: { type: "and", conds: { length: 1 } }, stmt: { sql: "SELECT 1" } }, { condition: { type: "or", conds: [{ type: "ok", step: 0 }, { type: "nope" }] }, stmt: { sql: "SELECT 1" } },
        { condition: { type: "not" }, stmt: { sql: "SELECT 1" } },
      ]));
      return made(at({ type: "batch", batch: { steps } }));
    }
    case 6:
      if (r.chance(0.8)) return made(at({ type: "execute", stmt: { sql: r.pick<unknown>([5, null, {}, [], true]), args: [] } }));
      return made(at(r.pick<Obj>([
        { type: "execute", stmt: { sql: `SELECT 1 /*${"x".repeat(LIMITS.sqlChars)}*/` } },
        { type: "batch", batch: { steps: Array.from({ length: LIMITS.statements + 1 }, () => ({ stmt: { sql: "INSERT INTO g VALUES (2)" } })) } },
      ])));
    case 7:
      if (stream !== null) {
        return made(r.pick<Obj>([
          { type: "open_stream", stream_id: stream }, { type: "open_stream", stream_id: String(stream) }, { type: "open_stream" }, { type: "close_stream", stream_id: "x" }, { type: "close_stream" },
          { type: "execute", stream_id: 424242, stmt: { sql: "INSERT INTO g VALUES (3)" } }, { type: "execute", stmt: { sql: "INSERT INTO g VALUES (3)" } }, { type: "close", stream_id: stream },
          { type: "execute", stream_id: "__proto__", stmt: { sql: "INSERT INTO g VALUES (3)" } },
        ]));
      }
    // fallthrough
    case 8: case 9:
      for (let i = 0; i < 30; i++) {
        const b = made(mutate(r, at(stateful(r))));
        if (b.expect === "refuse") return b;
      }
    // fallthrough
    default:
      for (let i = 0; ; i++) {
        const b = made(mutate(r, at(probe(r))));
        // 要求の種類や stream の番号が変わって、状態を変える要求になったものは使わない。
        const parsed = JSON.parse(b.text) as unknown;
        if (b.expect !== "refuse" && isObj(parsed) && ["close", "close_stream", "open_stream", "store_sql", "close_sql"].includes(parsed.type as string)) continue;
        return b;
      }
  }
}

// ---- 実行 ----

interface Run {
  w: World;
  dirty: boolean;
  answers: Map<string, string>;
}

interface Event {
  actor: string;
  /** 壊れたメッセージを混ぜた実行だけの出来事。 */
  garbage: boolean;
  run(x: Run): Promise<void>;
}

/** Hrana の要求 1 つの答え ({ type: "ok", response } か { type: "error", error }) を、期待と比べる。 */
function judge(x: Run, where: string, text: string, expect: Expect, got: unknown, key?: string, want?: Obj[][]): void {
  const w = x.w;
  const short = `${where}: ${text.slice(0, 220)} -> ${show(got)}`;
  if (!isObj(got) || (got.type !== "ok" && got.type !== "error")) return w.note("unanswered", `no result for ${short}`);
  const error = (e: unknown) => {
    if (!isObj(e) || typeof e.message !== "string" || typeof e.code !== "string") return w.note("internal-error", `an error without a message and a code: ${short}`);
    if (INTERNAL.test(e.message)) w.note("internal-error", `${e.message.slice(0, 160)} for ${short}`);
  };
  if (got.type === "error") error(got.error);
  const result = got.type === "ok" && isObj(got.response) && isObj(got.response.result) ? got.response.result : null;
  const stepErrors = result && Array.isArray(result.step_errors) ? (result.step_errors as unknown[]) : null;
  for (const e of stepErrors ?? []) if (e !== null) error(e);
  if (key !== undefined) x.answers.set(key, JSON.stringify(got));
  if (want !== undefined) {
    const rows = result ? JSON.stringify(result.rows) : null;
    if (got.type === "error") w.note("refused-valid", short);
    else if (rows !== JSON.stringify(want)) w.note("wrong-answer", `${short}; expected ${JSON.stringify(want)}`);
  }
  if (expect === "refuse" && got.type === "ok") w.note("accepted-malformed", short);
  if (typeof expect === "object") {
    if (got.type === "error") w.note("refused-valid", short);
    else if (!stepErrors || stepErrors.length !== expect.steps.length) w.note("unanswered", `batch answers ${stepErrors?.length} of ${expect.steps.length} steps: ${short}`);
    // 条件で飛ばされた段は、誤りも結果もない。
    else for (const [i, e] of expect.steps.entries()) if (e === "refuse" && stepErrors[i] === null && (result!.step_results as unknown[])[i] !== null) w.note("accepted-malformed", `step ${i} of ${short}`);
  }
}

/** 断った要求は、シャードへ何も送らない。 */
async function noEffect(x: Run, what: string, f: () => Promise<boolean>): Promise<void> {
  await x.w.settle();
  const before = x.w.rpcs();
  const refused = await f();
  if (!refused) return;
  await x.w.settle();
  if (x.w.rpcs() !== before) x.w.note("refused-with-effects", `${what}: ${x.w.rpcs() - before} RPCs to the shards`);
}

const pipelineBody = (baton: string | null, requests: string[]) => `{"baton":${JSON.stringify(baton)},"requests":[${requests.join(",")}]}`;

interface Part {
  text: string;
  dirty?: string;
  expect: Expect;
  key?: string;
  want?: Obj[][];
}

/** 正しい要求に、無害な余分を付ける。 */
const validPart = (r: Rand, key: string, v: Valid, at: (o: Obj) => Obj = (o) => o): Part => {
  const req = at(v.req);
  return { text: toText(req), dirty: r.chance(0.3) ? toText(decorate(r, req)) : undefined, expect: "any", key, want: v.want };
};

/** 保存した文の番号を、要求の列に沿って追う。 */
function track(stored: Set<number>, v: Valid): void {
  if (v.req.type === "store_sql") stored.add(v.req.sql_id as number);
  if (v.req.type === "close_sql") stored.delete(v.req.sql_id as number);
}

function pipelineActor(r: Rand, name: string, table: string): Event[] {
  const script = streamScript(r, table, 10 + r.int(8));
  const events: Event[] = [];
  let baton: string | null = null;
  const path = r.pick(["/v3/pipeline", "/v2/pipeline"]);
  const post = async (x: Run, parts: Part[], check = true): Promise<boolean> => {
    const use = x.dirty ? parts : parts.filter((p) => p.key !== undefined);
    if (use.length === 0) return false;
    const texts = use.map((p) => (x.dirty ? (p.dirty ?? p.text) : p.text));
    const res = await x.w.http(path, pipelineBody(baton, texts));
    const body = res.json as { baton?: string | null; results?: unknown[] } | null;
    if (res.status !== 200 || !Array.isArray(body?.results)) {
      x.w.note("refused-valid", `${name}: pipeline ${res.status} ${res.text.slice(0, 200)} for ${texts.join(",").slice(0, 300)}`);
      if (INTERNAL.test(res.text)) x.w.note("internal-error", `${name}: ${res.text.slice(0, 200)}`);
      return false;
    }
    if (body.results.length !== use.length) x.w.note("unanswered", `${name}: ${body.results.length} results for ${use.length} requests`);
    use.forEach((p, i) => judge(x, name, texts[i]!, p.expect, body.results![i], p.key, p.want));
    baton = body.baton ?? null;
    return check && use.every((p) => p.expect === "refuse");
  };
  const stored = new Set<number>();
  let k = 0;
  for (let i = 0; i < script.length;) {
    const parts: Part[] = [];
    for (let n = 1 + r.int(4); n > 0 && i < script.length; n--, i++) {
      while (r.chance(0.25)) parts.push(brokenRequest(r, stored, null));
      parts.push(validPart(r, `${name}.${k++}`, script[i]!));
      track(stored, script[i]!);
    }
    while (r.chance(0.2)) parts.push(brokenRequest(r, stored, null));
    events.push({ actor: name, garbage: false, run: (x) => post(x, parts).then(() => undefined) });
    if (r.chance(0.3)) {
      // 断る要求だけの pipeline。
      const only = Array.from({ length: 1 + r.int(3) }, () => brokenRequest(r, stored, null)).filter((p) => p.expect === "refuse");
      if (only.length) events.push({ actor: name, garbage: true, run: (x) => noEffect(x, `${name} ${only.map((p) => p.text.slice(0, 120)).join(" | ")}`, () => post(x, only)) });
    }
    if (r.chance(0.4)) {
      // pipeline の形の誤り。baton は変わらない。
      const text = r.pick<() => string>([
        () => toText(r.pick(JUNK)()), () => "{", () => "", () => "[".repeat(50_000), () => `{"baton":null,"requests":${"[".repeat(5_000)}${"]".repeat(5_000)}`,
        () => toText(edit({ baton: null, requests: [probe(r)] }, [r.pick(["baton", "requests"])], () => r.pick(JUNK)())),
        () => toText({ baton: null, requests: Array.from({ length: LIMITS.statements + 1 }, () => ({ type: "execute", stmt: { sql: "INSERT INTO g VALUES (4)" } })) }),
        () => toText({ baton: null }), () => toText(proto({ baton: null, requests: [{ type: "execute", stmt: { sql: "INSERT INTO g VALUES (5)" } }] })),
      ])();
      let parsed: unknown;
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = undefined;
      }
      const ok = isObj(parsed) && Array.isArray(own(parsed, "requests")) && (own(parsed, "requests") as unknown[]).length <= LIMITS.statements && absent(own(parsed, "baton"));
      const badBaton = isObj(parsed) && typeof own(parsed, "baton") === "string";
      events.push({
        actor: name, garbage: true,
        run: (x) => noEffect(x, `${name} body ${text.slice(0, 120)}`, async () => {
          const res = await x.w.http(path, text);
          if (INTERNAL.test(res.text)) x.w.note("internal-error", `${name}: ${res.status} ${res.text.slice(0, 160)} for ${text.slice(0, 160)}`);
          const results = (res.json as { results?: { type: string }[] } | null)?.results;
          // 文字列の baton の誤りは、要求ごとの誤りで答えてもよい。
          const refused = res.status >= 400 || (badBaton && results !== undefined && results.every((q) => q.type === "error"));
          if (!ok && !refused) x.w.note("accepted-malformed", `${name}: ${res.status} ${res.text.slice(0, 160)} for ${text.slice(0, 160)}`);
          return !ok && refused;
        }),
      });
    }
    if (r.chance(0.4)) {
      const [how, pos, bit, tail] = [r.int(9), r.next(), r.int(6), r.next()];
      events.push({
        actor: name, garbage: true,
        run: (x) => noEffect(x, `${name} baton`, async () => {
          const bad = brokenBaton(baton, how, pos, bit, tail);
          if (bad === null) return false;
          const res = await x.w.http(path, pipelineBody(bad, ['{"type":"execute","stmt":{"sql":"INSERT INTO g VALUES (6)"}}', '{"type":"get_autocommit"}']));
          const body = res.json as { baton?: unknown; results?: { type: string }[] } | null;
          if (INTERNAL.test(res.text)) x.w.note("internal-error", `${name}: baton ${bad.slice(0, 60)}: ${res.text.slice(0, 200)}`);
          const refused = res.status >= 400 || (body?.results?.length === 2 && body.results.every((q) => q.type === "error") && absent(body.baton));
          if (!refused) x.w.note("accepted-malformed", `${name}: baton ${JSON.stringify(bad.slice(0, 60))}: ${res.text.slice(0, 200)}`);
          return refused;
        }),
      });
    }
  }
  // 閉じる。閉じた後の要求は実行されず、行ロックも残らない。
  const after = r.chance(0.5);
  events.push({
    actor: name, garbage: false,
    run: async (x) => {
      const late = x.dirty && after ? [{ text: '{"type":"execute","stmt":{"sql":"BEGIN IMMEDIATE"}}' }, { text: '{"type":"execute","stmt":{"sql":"SELECT v FROM lk WHERE id = 3"}}' }, { text: '{"type":"execute","stmt":{"sql":"INSERT INTO g VALUES (7)"}}' }] : [];
      await post(x, [{ text: '{"type":"close"}', expect: "any", key: `${name}.close` }, ...late.map((p): Part => ({ ...p, expect: "refuse" }))]);
      if (baton !== null) x.w.note("leak", `${name}: a baton after close`);
    },
  });
  return events;
}

/** 壊れた baton。元と同じ意味になる壊し方はしない。 */
function brokenBaton(baton: string | null, how: number, pos: number, bit: number, tail: number): string | null {
  const fresh = ["x", ".", "..", "a.b", "e30=.e30=", "e30=.!!!!", `${"A".repeat(5000)}.AAAA`, "\u0000.\u0000", "é.é", ""];
  if (baton === null || how === 0) return fresh[Math.floor(pos * fresh.length)]!;
  const dot = baton.lastIndexOf(".");
  const flip = (s: string, i: number) => s.slice(0, i) + String.fromCharCode(s.charCodeAt(i) ^ (1 << bit)) + s.slice(i + 1);
  switch (how) {
    case 1: return baton.slice(0, Math.floor(pos * dot)); // 署名がない
    case 2: return baton.slice(0, dot + 1 + Math.floor(pos * 40)); // 署名が短い
    case 3: case 4: return flip(baton, Math.floor(pos * dot)); // 中身の 1 ビット
    case 5: case 6: return flip(baton, dot + 1 + Math.floor(pos * 41)); // 署名の 1 ビット (最後の組の余りのビットは除く)
    case 7: return `${baton}.${baton.slice(dot + 1)}`;
    default: return `${baton.slice(0, dot)}${["=", "A", " ", "\n"][Math.floor(tail * 4)]}${baton.slice(dot)}`;
  }
}

// ---- WebSocket ----

interface Frame extends Part {
  /** 答えの request_id。 */
  id: number;
  hello?: boolean;
}

const wsFrame = (id: number, request: string) => `{"type":"request","request_id":${id},"request":${request}}`;

/** メッセージの束を待たずに送り、全部の答えを待って、期待と比べる。 */
async function burst(x: Run, name: string, sock: ClientSocket, frames: Frame[]): Promise<void> {
  const use = x.dirty ? frames : frames.filter((f) => f.key !== undefined);
  const from = sock.received.length;
  for (const f of use) sock.send(x.dirty ? (f.dirty ?? f.text) : f.text);
  const answers = () => sock.received.slice(from).filter((m) => m.type === "response_ok" || m.type === "response_error");
  for (let i = 0; i < 400 && answers().length < use.length && !sock.server.closed; i++) await x.w.c.sleep(1 + i);
  const got = answers();
  if (sock.server.closed) return x.w.note("closed-badly", `${name}: the server closed with ${show(sock.server.closed)} during ${use.map((f) => f.text.slice(0, 100)).join(" | ")}`);
  const byId = new Map<unknown, Record<string, unknown>[]>();
  for (const m of got) byId.set(m.request_id, [...(byId.get(m.request_id) ?? []), m]);
  for (const f of use) {
    const m = byId.get(f.id)?.shift();
    if (!m) x.w.note("unanswered", `${name}: request_id ${f.id}: ${f.text.slice(0, 200)}`);
    else judge(x, name, f.text, f.expect, m.type === "response_ok" ? { type: "ok", response: m.response } : { type: "error", error: m.error }, f.key, f.want);
  }
  const extra = [...byId.values()].flat();
  if (extra.length) x.w.note("unanswered", `${name}: answers to no request: ${show(extra)}`);
}

async function hello(x: Run, name: string, sock: ClientSocket): Promise<boolean> {
  sock.send(`{"type":"hello","jwt":"${TOKEN}"}`);
  for (let i = 0; i < 50 && !sock.received.some((m) => m.type === "hello_ok"); i++) await x.w.c.sleep(1);
  const ok = sock.received.some((m) => m.type === "hello_ok");
  if (!ok) x.w.note("unanswered", `${name}: no hello_ok`);
  return ok;
}

function wsActor(r: Rand, name: string, table: (i: number) => string): Event[] {
  const events: Event[] = [];
  let sock: ClientSocket;
  let id = 1;
  let junkId = 1_000_000;
  let k = 0;
  const streams = r.chance(0.5) ? [1] : [3, 7];
  const early = Array.from({ length: r.int(3) }, () => ({ id: junkId++, req: toText({ ...probe(r), stream_id: 1 }) }));
  events.push({
    actor: name, garbage: false,
    run: async (x) => {
      sock = await x.w.connect();
      if (x.dirty) {
        // hello の前の要求は、その request_id で断られる。
        for (const e of early) sock.send(wsFrame(e.id, e.req));
        await x.w.settle();
        for (const e of early) {
          const m = sock.received.filter((q) => q.request_id === e.id);
          if (m.length !== 1 || m[0]!.type !== "response_error") x.w.note(m.length === 0 ? "unanswered" : "accepted-malformed", `${name}: before hello: ${show(m)}`);
        }
      }
      await hello(x, name, sock);
      const open = streams.map((s): Frame => ({ id: id++, text: wsFrame(id - 1, `{"type":"open_stream","stream_id":${s}}`), expect: "any", key: `${name}.open${s}` }));
      await burst(x, name, sock, open);
    },
  });
  const stored = new Set<number>();
  const scripts = streams.map((s, i) => ({ s, t: table(i), list: streamScript(r, table(i), 7 + r.int(6)), at: 0 }));
  let frames: { part: Part; valid: boolean }[] = [];
  const flush = () => {
    const list = frames;
    frames = [];
    if (list.length === 0) return;
    events.push({
      actor: name, garbage: false,
      run: (x) => burst(x, name, sock, list.map(({ part, valid }): Frame => {
        const n = valid ? id++ : junkId++;
        return { ...part, id: n, text: wsFrame(n, part.text), dirty: part.dirty === undefined ? undefined : wsFrame(n, part.dirty) };
      })),
    });
  };
  for (;;) {
    const left = scripts.filter((q) => q.at < q.list.length);
    if (left.length === 0) break;
    const q = r.pick(left);
    while (r.chance(0.25)) frames.push({ part: brokenRequest(r, stored, q.s, streams), valid: false });
    const v = q.list[q.at++]!;
    // 保存した文は接続に 1 組なので、stream ごとに番号を分ける。
    const req = structuredClone(v.req);
    const shift = (o: Obj) => { if (typeof o.sql_id === "number") o.sql_id += q.s * 10; };
    shift(req);
    if (isObj(req.stmt)) shift(req.stmt);
    const moved = { ...v, req };
    frames.push({ part: validPart(r, `${name}.${k++}`, moved, (o) => (o.type === "store_sql" || o.type === "close_sql" ? o : { ...o, stream_id: q.s })), valid: true });
    track(stored, moved);
    if (r.chance(0.35)) flush();
    if (r.chance(0.15)) {
      flush();
      const solo = Array.from({ length: 1 + r.int(2) }, () => brokenRequest(r, stored, q.s, streams)).filter((p) => p.expect === "refuse");
      if (solo.length) {
        events.push({
          actor: name, garbage: true,
          run: (x) => noEffect(x, `${name} ${solo.map((p) => p.text.slice(0, 120)).join(" | ")}`, async () => {
            await burst(x, name, sock, solo.map((p): Frame => ({ ...p, id: junkId++, text: wsFrame(junkId - 1, p.text) })));
            return true;
          }),
        });
      }
    }
    if (r.chance(0.06)) {
      // 知らない種類のメッセージ。答えられる request_id があれば、それで断られる。同じ request_id の 2 つの要求は、2 つとも答えられる。
      flush();
      const twice = r.chance(0.5);
      events.push({
        actor: name, garbage: true,
        run: async (x) => {
          const n = junkId++;
          const text = twice ? wsFrame(n, `{"type":"get_autocommit","stream_id":${q.s}}`) : `{"type":"ping","request_id":${n}}`;
          const f: Frame = { id: n, text, expect: twice ? "any" : "refuse" };
          await burst(x, name, sock, twice ? [f, { ...f }] : [f]);
        },
      });
    }
  }
  flush();
  // 終わり方: stream を閉じてから切る、開いた取引のまま切る、開いた取引のまま黙って切れる。
  const how = r.pick(["close_stream", "close", "fail"] as const);
  events.push({
    actor: name, garbage: false,
    run: async (x) => {
      const last = (key: string, req: string): Frame => ({ id: id++, text: wsFrame(id - 1, req), expect: "any", key: `${name}.${key}` });
      if (how === "close_stream") await burst(x, name, sock, streams.map((s) => last(`close${s}`, `{"type":"close_stream","stream_id":${s}}`)));
      else {
        await burst(x, name, sock, [
          last("begin", `{"type":"execute","stream_id":${streams[0]},"stmt":{"sql":"BEGIN IMMEDIATE"}}`),
          last("lock", `{"type":"execute","stream_id":${streams[0]},"stmt":{"sql":"SELECT v FROM ${table(0)} WHERE id = 1"}}`),
        ]);
      }
      if (how === "fail") sock.fail();
      else sock.close();
      await x.w.settle();
    },
  });
  return events;
}

/** 接続の終わりの後に、行ロックも session もタイマーも残らない。 */
async function returned(x: Run, what: string, before: { locks: number; sessions: number; timers: number }): Promise<void> {
  const w = x.w;
  for (let i = 0; i < 40 && (w.locks() > before.locks || w.sessions > before.sessions || w.timers.size > before.timers); i++) await w.c.sleep(5);
  await w.settle();
  const now = { locks: w.locks(), sessions: w.sessions, timers: w.timers.size };
  // 行ロックの期限 (5 秒) より前に、戻っていなければならない。
  if (now.locks > before.locks || now.sessions > before.sessions || now.timers > before.timers) w.note("leak", `${what}: before ${show(before)}, after ${show(now)}`);
}
const held = (w: World) => ({ locks: w.locks(), sessions: w.sessions, timers: w.timers.size });

/** 行 k を別の接続がすぐに書ける (行ロックが残っていれば、期限まで待つ)。 */
async function writable(x: Run, what: string, k: number): Promise<void> {
  const t0 = x.w.c.runtime.now();
  const out = await x.w.within(x.w.db().query(`UPDATE lk SET v = v + 1 WHERE id = ${k}`).then(() => "ok", (e: Error) => e.message));
  if (out !== "ok" || x.w.c.runtime.now() - t0 > 1500) x.w.note("leak", `${what}: another connection waited ${x.w.c.runtime.now() - t0} ms for row ${k} (${out})`);
}

const OK_CODES = new Set([1002, 1003, 1007, 1008, 1009, 4001]);

/** 答えられないメッセージ (request_id がない、JSON でない、大きすぎる)。 */
const FATAL: ((r: Rand) => unknown)[] = [
  () => "null", () => "123", () => '"hello"', () => "true", () => "[1,2]", () => "{", () => "", () => "\u0000", () => "{}", () => "[".repeat(20_000),
  () => '{"type":"request"}', () => '{"type":"request","request_id":"1","request":{"type":"get_autocommit","stream_id":1}}', () => '{"type":"request","request_id":1.5,"request":null}',
  () => '{"type":"request","request_id":1e999,"request":{}}', () => '{"type":"request","request_id":null}', () => '{"type":"request","request_id":9007199254740993,"request":{"type":"open_stream","stream_id":9}}',
  () => '{"type":"bogus"}', () => '{"type":5}', () => '{"type":["request"]}', () => '{"__proto__":{"type":"request","request_id":1}}', () => '{"type":"constructor"}',
  () => "x".repeat(LIMITS.wsMessage + 1), () => new Uint8Array([0xff, 0xfe, 0x00]).buffer, () => new Uint8Array([]).buffer, () => ({ blob: true }), () => 5, () => undefined,
  (r) => new Uint8Array(Buffer.from(r.pick(["null", "{", "5"]))).buffer,
];

/** 新しい接続で、答えられないメッセージを途中に送る。前の要求は答えられ、code で閉じられ、後の要求は実行されず、何も残らない。 */
function fatalEvent(r: Rand, n: number): Event {
  const fatal = r.chance(0.25) ? r.pick(["null", "null", "5", "[]"]) : r.pick(FATAL)(r);
  const withTx = r.chance(0.7);
  const row = 1 + r.int(4);
  const before = Array.from({ length: r.int(3) }, () => toText({ ...probe(r), stream_id: 1 }));
  const wait = r.chance(0.3);
  const helloOk = r.chance(0.85);
  const what = `fatal ${n} ${typeof fatal === "string" ? JSON.stringify(fatal.slice(0, 60)) : show(fatal)}`;
  return {
    actor: `fatal${n}`, garbage: true,
    run: async (x) => {
      const had = held(x.w);
      const sock = await x.w.connect();
      let id = 10;
      const ids: number[] = [];
      const send = (req: string, count = true) => {
        if (count) ids.push(id);
        sock.send(wsFrame(id++, req));
      };
      if (helloOk) sock.send(`{"type":"hello","jwt":"${TOKEN}"}`);
      if (helloOk) {
        send('{"type":"open_stream","stream_id":1}');
        if (withTx) {
          send('{"type":"execute","stream_id":1,"stmt":{"sql":"BEGIN IMMEDIATE"}}');
          send(`{"type":"execute","stream_id":1,"stmt":{"sql":"SELECT v FROM lk WHERE id = ${row}"}}`);
        }
        for (const b of before) send(b);
      }
      if (wait) await x.w.settle();
      sock.send(fatal);
      send('{"type":"open_stream","stream_id":2}', false);
      send(`{"type":"execute","stream_id":1,"stmt":{"sql":"${withTx ? "COMMIT" : "SELECT 1"}"}}`, false);
      send('{"type":"execute","stream_id":2,"stmt":{"sql":"INSERT INTO g VALUES (8)"}}', false);
      for (let i = 0; i < 60 && !sock.server.closed; i++) await x.w.c.sleep(5);
      if (!sock.server.closed) x.w.note("swallowed", `${what}: the socket stays open`);
      else if (!OK_CODES.has(sock.server.closed.code ?? 0)) x.w.note("closed-badly", `${what}: ${show(sock.server.closed)}`);
      for (const q of ids) {
        const m = sock.received.filter((a) => a.request_id === q);
        if (m.length !== 1) x.w.note("unanswered", `${what}: request_id ${q}, sent before it, has ${m.length} answers`);
      }
      // 相手が Close を返さなくても、残らない。
      await returned(x, what, had);
      if (withTx && helloOk) await writable(x, what, row);
      sock.close();
      await x.w.settle();
    },
  };
}

/** 要求の途中で、クライアントから切る (か、切れる)。 */
function cutEvent(r: Rand, n: number): Event {
  const row = 5 + r.int(4);
  const delay = r.int(10);
  const how = r.pick(["close", "fail"] as const);
  const multi = r.chance(0.4);
  const waitOpen = r.chance(0.4);
  return {
    actor: `cut${n}`, garbage: true,
    run: async (x) => {
      const what = `cut ${n} (${how} after ${delay} ms${multi ? ", one request" : ""})`;
      const had = held(x.w);
      const sock = await x.w.connect();
      sock.send(`{"type":"hello","jwt":"${TOKEN}"}`);
      let id = 10;
      const send = (req: string) => sock.send(wsFrame(id++, req));
      send('{"type":"open_stream","stream_id":1}');
      if (waitOpen) await x.w.settle();
      if (multi) send(`{"type":"sequence","stream_id":1,"sql":"BEGIN IMMEDIATE; SELECT v FROM lk WHERE id = ${row}; SELECT v FROM lk WHERE id = ${row}"}`);
      else {
        send('{"type":"execute","stream_id":1,"stmt":{"sql":"BEGIN IMMEDIATE"}}');
        send(`{"type":"execute","stream_id":1,"stmt":{"sql":"SELECT v FROM lk WHERE id = ${row}"}}`);
      }
      send('{"type":"open_stream","stream_id":2}');
      send('{"type":"execute","stream_id":2,"stmt":{"sql":"BEGIN IMMEDIATE"}}');
      send('{"type":"execute","stream_id":2,"stmt":{"sql":"SELECT v FROM lk WHERE id = 9"}}');
      await x.w.c.sleep(delay);
      if (how === "fail") sock.fail();
      else sock.close();
      await returned(x, what, had);
      await writable(x, what, row);
    },
  };
}

/** hello の誤り。 */
function helloEvent(r: Rand, n: number): Event {
  const jwt = r.pick<unknown>(["wrong", 5, {}, [], { length: TOKEN.length }, null, true, "", proto({ length: 10 }), undefined]);
  const second = r.chance(0.5);
  return {
    actor: `hello${n}`, garbage: true,
    run: async (x) => {
      const had = held(x.w);
      const sock = await x.w.connect();
      if (second) {
        await hello(x, "hello", sock);
        sock.send(wsFrame(1, '{"type":"open_stream","stream_id":1}'));
        sock.send(wsFrame(2, '{"type":"execute","stream_id":1,"stmt":{"sql":"BEGIN IMMEDIATE"}}'));
        sock.send(wsFrame(3, '{"type":"execute","stream_id":1,"stmt":{"sql":"SELECT v FROM lk WHERE id = 10"}}'));
      }
      sock.send(toText(jwt === undefined ? { type: "hello" } : { type: "hello", jwt }));
      for (let i = 0; i < 60 && !sock.server.closed; i++) await x.w.c.sleep(5);
      const last = sock.received.at(-1);
      if (last?.type !== "hello_error" || !isObj(last.error) || INTERNAL.test(String(last.error.message))) x.w.note("unanswered", `hello with jwt ${show(jwt)}: ${show(last)}`);
      if (!sock.server.closed || !OK_CODES.has(sock.server.closed.code ?? 0)) x.w.note("closed-badly", `hello with jwt ${show(jwt)}: ${show(sock.server.closed)}`);
      await returned(x, `hello with jwt ${show(jwt)}`, had);
      sock.close();
      await x.w.settle();
    },
  };
}

// ---- HTTP の JSON の入口 ----

function httpActor(r: Rand, name: string, table: string): Event[] {
  const events: Event[] = [];
  let id = 200;
  const strip = (j: unknown) => {
    const o = { ...(j as Obj) };
    delete o.token; // 時刻は、実行ごとに違う。
    return JSON.stringify(o);
  };
  const valid = (key: string, path: string, body: Obj, token = TOKEN, want?: string) => {
    const text = toText(body);
    const extra = r.chance(0.3) ? toText(decorate(r, body)) : text;
    events.push({
      actor: name, garbage: false,
      run: async (x) => {
        const res = await x.w.http(path, x.dirty ? extra : text, { token });
        x.answers.set(`${name}.${key}`, `${res.status} ${strip(res.json)}`);
        if (INTERNAL.test(res.text) && res.status !== 200) x.w.note("internal-error", `${path} ${text.slice(0, 160)}: ${res.text.slice(0, 160)}`);
        if (want !== undefined && strip((res.json as Obj | null)?.rows ?? null) !== want) x.w.note("wrong-answer", `${path} ${text.slice(0, 160)}: ${res.text.slice(0, 200)}, expected ${want}`);
      },
    });
  };
  const broken = (path: string, template: Obj, token: string, readOnly: boolean) => {
    for (let i = 0; i < 20; i++) {
      const text = r.chance(0.12)
        ? r.pick<() => string>([() => "{", () => "", () => toText(r.pick(JUNK)()), () => "[".repeat(50_000), () => `{"sql":"SELECT 1","params":${"[".repeat(20_000)}${"]".repeat(20_000)}}`, () => `{"sql":"SELECT 1","intMode":${"[".repeat(9_000)}${"]".repeat(9_000)}}`, () => "﻿{}", () => "nul"])()
        : toText(mutate(r, template));
      let parsed: unknown;
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = undefined;
      }
      const ok = okHttp(path, parsed);
      if (ok && !readOnly) continue;
      events.push({
        actor: name, garbage: true,
        run: (x) => noEffect(x, `${path} ${text.slice(0, 160)}`, async () => {
          const res = await x.w.http(path, text, { token });
          const short = `${path} ${text.slice(0, 200)}: ${res.status} ${res.text.slice(0, 200)}`;
          if (res.status !== 200 && INTERNAL.test(res.text)) x.w.note("internal-error", short);
          if (!ok && res.status < 400) x.w.note("accepted-malformed", short);
          return !ok;
        }),
      });
      return;
    }
  };
  const dml = (): Obj => r.pick<() => Obj>([
    () => ({ sql: `SELECT id, v, n FROM ${table} WHERE id = ?`, params: [1 + r.int(6)] }),
    () => ({ sql: `INSERT INTO ${table}(id, v, n) VALUES (?, ?, ?)`, params: [++id, r.pick<unknown>(["a", 0.5, null, true]), r.int(9)] }),
    () => ({ sql: `UPDATE ${table} SET n = n + ? WHERE id = ?`, params: [r.int(5), 1 + r.int(6)] }),
    () => ({ sql: `SELECT count(*) AS c, sum(n) AS s FROM ${table}`, params: [] }),
    () => ({ sql: `INSERT INTO ${table}(id, v, n) VALUES (1, 'dup', 0)` }),
  ])();
  const n = 10 + r.int(6);
  for (let i = 0; i < n; i++) {
    switch (r.int(7)) {
      case 0: {
        const [a, b] = [r.int(1e6), r.pick(["5.0", "1e3", "0.5", "7"])];
        valid(`echo${i}`, "/sql", { sql: "SELECT ?1 AS a, typeof(?2) AS b", params: [a, `${RAW}${b}`], token: 0 }, TOKEN, JSON.stringify({ 0: { a, b: b === "7" ? "integer" : "real" } }));
        break;
      }
      case 1: valid(`batch${i}`, "/batch", { statements: [dml(), dml()], intMode: "string" }); break;
      case 2: valid(`ddl${i}`, "/ddl", { sql: `CREATE TABLE IF NOT EXISTS ${name}_d${r.int(2)}(id INTEGER PRIMARY KEY, x)` }); break;
      case 3: valid(`slow${i}`, "/admin/slow", { limit: r.pick([1, 50, 5.5, 1e6]) }, ADMIN); break;
      default: valid(`sql${i}`, "/sql", { ...dml(), intMode: r.pick(["number", "string"]) });
    }
    while (r.chance(0.5)) {
      switch (r.int(9)) {
        case 0: broken("/ddl", { sql: "CREATE TABLE IF NOT EXISTS lk(id INTEGER PRIMARY KEY, v)" }, TOKEN, false); break;
        case 1: broken("/admin/slow", { limit: 5, cluster: "shard" }, ADMIN, true); break;
        case 2: broken("/admin/ddl", { sql: "CREATE TABLE IF NOT EXISTS g2(id INTEGER PRIMARY KEY)", cluster: "shard", shards: 2 }, ADMIN, false); break;
        case 3: broken("/admin/split", { parent: "shard-0", child: "shard-1", cluster: "shard" }, ADMIN, false); break;
        case 4: broken(r.pick(["/admin/rowstats", "/admin/status"]), { cluster: "shard", shards: 2 }, ADMIN, false); break;
        case 5: // 最後の文が壊れた /batch は、前の文も実行しない
          broken("/batch", { statements: [{ sql: "INSERT INTO g VALUES (9)", params: [] }, { sql: "INSERT INTO g VALUES (10)", params: [1] }], token: 0, intMode: "number" }, TOKEN, false);
          break;
        case 6: broken("/batch", { statements: [{ sql: "SELECT 1", params: [] }, { sql: "SELECT ?", params: [2] }], token: 0 }, TOKEN, true); break;
        default: broken("/sql", { sql: "SELECT ?1 AS a, ?2 AS b", params: [1, "x"], token: 0, intMode: "string" }, TOKEN, true);
      }
    }
    if (r.chance(0.1)) {
      // 認証の誤りと、知らない道。
      const [path, token, status] = r.pick([["/sql", "wrong", 401], ["/sql", "", 401], ["/admin/ddl", TOKEN, 401], ["/v3/pipeline", ADMIN, 401], ["/nope", TOKEN, 404], ["/v3/cursor", TOKEN, 404]] as const);
      events.push({
        actor: name, garbage: true,
        run: (x) => noEffect(x, path, async () => {
          const res = await x.w.http(path, '{"sql":"INSERT INTO g VALUES (11)","requests":[]}', { token });
          if (res.status !== status) x.w.note("accepted-malformed", `${path} with token ${token}: ${res.status}, expected ${status}`);
          return true;
        }),
      });
    }
  }
  return events;
}

// ---- Service Binding と D1 互換の API ----

const JS_JUNK: (() => unknown)[] = [
  () => undefined, () => null, () => true, () => 0, () => -1, () => 1.5, () => NaN, () => Infinity, () => -Infinity, () => 2 ** 60, () => 10n, () => 2n ** 70n,
  () => "", () => "x", () => "__proto__", () => [], () => ({}), () => [1], () => [null], () => [undefined], () => new Array(3), () => new Date(0), () => new Map([[1, 2]]), () => /x/, () => new Uint8Array(3),
  () => new Error("x"), () => ({ length: 2 }), () => ({ sql: 5 }), () => deepList(200), () => proto({ a: 1 }),
  () => { const o: Obj = {}; o.self = o; return o; }, () => ({ toString: 5 }),
];

const shownJs = (v: unknown) => show(v);

/** 呼び出しの結果を文字列にする。誤りは種類と文面で書く。 */
async function outcome(x: Run, what: string, f: () => Promise<unknown>): Promise<{ text: string; error: unknown; value?: unknown }> {
  try {
    const out = await x.w.within(f());
    if (out === "hung") x.w.note("unanswered", `${what}: no answer`);
    // 時刻 (token) は、実行ごとに違う。
    return {
      text: JSON.stringify(out, (k, v: unknown) => (k === "token" ? undefined : typeof v === "bigint" ? `${v}n` : v instanceof Uint8Array ? `<${[...v].join(",")}>` : v)) ?? "undefined",
      error: null, value: out,
    };
  } catch (e) {
    const why = internal(e);
    if (why) x.w.note("internal-error", `${what}: ${why}`);
    return { text: `error ${(e as Error)?.message ?? String(e)}`, error: e };
  }
}

function bindingActor(r: Rand, name: string, table: string): Event[] {
  const events: Event[] = [];
  type Rpc = Record<string, (...a: unknown[]) => Promise<unknown>>;
  let db: Rpc;
  let tx: Rpc | null = null;
  let id = 300;
  const target = () => tx;
  events.push({ actor: name, garbage: false, run: async (x) => void (db = x.w.binding()) });
  const call = (key: string, method: string, args: unknown[], on: "db" | "tx" = "db") => {
    events.push({
      actor: name, garbage: false,
      run: async (x) => {
        const o = on === "tx" ? target() : db;
        if (!o) return;
        // 書き出しは、確定の適用が終わっていない行を、前の値で読むことがある (時点をそろえない)。適用を待つ。
        if (method === "exportRows") await x.w.settle();
        x.answers.set(`${name}.${key}`, (await outcome(x, `binding ${method}(${args.map(shownJs).join(", ")})`, () => o[method]!(...args))).text);
      },
    });
  };
  const broken = (method: string, args: unknown[], on: "db" | "tx" = "db") => {
    for (let i = 0; i < 20; i++) {
      const bad = mutate(r, args, JS_JUNK);
      if (!Array.isArray(bad)) continue;
      const list = bad as unknown[];
      try {
        structuredClone(list);
      } catch {
        continue; // 送る側で断られる。
      }
      const expect = okRpc[method]!(list);
      // begin の取引を開く形は、残ったロックの原因になるので送らない。書く文の形も送らない。
      if (expect !== "refuse" && (method === "begin" || method === "batch")) continue;
      events.push({
        actor: name, garbage: true,
        run: (x) => noEffect(x, `binding ${method}(${list.map(shownJs).join(", ")})`, async () => {
          const o = on === "tx" ? target() : db;
          if (!o) return false;
          const got = await outcome(x, `binding ${method}(${list.map(shownJs).join(", ")})`, () => o[method]!(...list));
          if (expect === "refuse" && got.error === null) {
            x.w.note("accepted-malformed", `binding ${method}(${list.map(shownJs).join(", ")}) -> ${got.text.slice(0, 160)}`);
            if (method === "begin") await (got.value as Rpc).rollback!();
          }
          return expect === "refuse" && got.error !== null;
        }),
      });
      return;
    }
  };
  const js = (): unknown => r.pick<() => unknown>([() => null, () => r.int(100), () => 0.5, () => "t", () => true, () => 2n ** 60n, () => new Uint8Array([1, 2])])();
  const n = 8 + r.int(6);
  for (let i = 0; i < n; i++) {
    switch (r.int(9)) {
      case 0: call(`echo${i}`, "query", ["SELECT ?1 AS a, typeof(?1) AS t", [js()], 0, "bigint"]); break;
      case 1: call(`ins${i}`, "query", [`INSERT INTO ${table}(id, v, n) VALUES (?, ?, ?)`, [++id, js(), r.int(9)]]); break;
      case 2: call(`batch${i}`, "batch", [[{ sql: `UPDATE ${table} SET n = n + 1 WHERE id = ?`, params: [1 + r.int(6)] }, { sql: `SELECT n FROM ${table} WHERE id = 1`, params: [] }], 0, "string"]); break;
      case 3: call(`elems${i}`, "queryElements", ["SELECT ?1 AS a, typeof(?2) AS t", ["i5", "r5.0"], 0, "bigint"]); break;
      case 4: call(`tables${i}`, "tables", []); call(`slow${i}`, "slowQueries", [r.pick([1, 20])]); break;
      case 5: call(`export${i}`, "exportRows", [table, null, 3]); break;
      default: {
        // 取引。途中の壊れた呼び出しは、取引を終わらせない。
        const mode = r.pick(["write", "deferred"]);
        events.push({ actor: name, garbage: false, run: async () => void (tx = (await db.begin!(mode, 0, "bigint")) as Rpc) });
        for (let j = 1 + r.int(3); j > 0; j--) {
          call(`tx${i}.${j}`, "execute", [r.pick([`SELECT id, n FROM ${table} WHERE id = ?`, `UPDATE ${table} SET n = n + 1 WHERE id = ?`]), [1 + r.int(6)]], "tx");
          while (r.chance(0.4)) broken("execute", ["SELECT ?1 AS a", [1]], "tx");
        }
        call(`txend${i}`, r.pick(["commit", "rollback"]), [], "tx");
        events.push({ actor: name, garbage: false, run: async () => void (tx = null) });
      }
    }
    while (r.chance(0.55)) {
      switch (r.int(9)) {
        case 0: broken("batch", [[{ sql: "INSERT INTO g VALUES (12)", params: [] }, { sql: "INSERT INTO g VALUES (?)", params: [1] }], 0, "number"]); break;
        case 1: broken("begin", ["write", 0, "number"]); break;
        case 2: broken("slowQueries", [5]); break;
        case 3: broken("exportRows", [table, { shard: 0, after: ["i1"], seen: 1 }, 2]); break;
        case 4: broken("importRows", ["g", ["id"], [], 1]); break;
        case 5: broken("queryElements", ["SELECT ?1 AS a", ["i1"], 0, "bigint"]); break;
        default: broken("query", ["SELECT ?1 AS a, ?2 AS b", [1, "x"], 0, "number"]);
      }
    }
  }
  return events;
}

function d1Actor(r: Rand, name: string, table: string): Event[] {
  const events: Event[] = [];
  type Stmt = { bind(...v: unknown[]): Stmt; all(): Promise<unknown>; first(c?: unknown): Promise<unknown>; raw(o?: unknown): Promise<unknown>; run(): Promise<unknown> };
  type D1 = { prepare(sql: unknown): Stmt; batch(l: unknown): Promise<unknown>; withSession(b?: unknown): D1 & { getBookmark(): string } };
  let d1: D1;
  let id = 400;
  const remote = r.chance(0.4);
  events.push({
    actor: name, garbage: false,
    run: async (x) => {
      d1 = (remote ? x.w.entries.connect(x.w.binding()) : new x.w.entries.D1Compatible(x.w.db())) as D1;
    },
  });
  const valid = (key: string, what: string, f: (d: D1) => Promise<unknown>) =>
    events.push({ actor: name, garbage: false, run: async (x) => void x.answers.set(`${name}.${key}`, (await outcome(x, `d1 ${what}`, () => f(d1))).text) });
  const broken = (what: string, expect: "refuse" | "any", f: (d: D1) => unknown) =>
    events.push({
      actor: name, garbage: true,
      run: (x) => noEffect(x, `d1 ${what}`, async () => {
        const got = await outcome(x, `d1 ${what}`, async () => f(d1));
        if (expect === "refuse" && got.error === null) x.w.note("accepted-malformed", `d1 ${what} -> ${got.text.slice(0, 160)}`);
        return expect === "refuse" && got.error !== null;
      }),
    });
  const n = 8 + r.int(5);
  for (let i = 0; i < n; i++) {
    const row = 1 + r.int(6);
    switch (r.int(5)) {
      case 0: valid(`first${i}`, "first", (d) => d.prepare(`SELECT id, v, n FROM ${table} WHERE id = ?`).bind(row).first()); break;
      case 1: { const k = ++id; valid(`ins${i}`, "run", (d) => d.prepare(`INSERT INTO ${table}(id, v, n) VALUES (?, ?, ?)`).bind(k, "x", row).run()); break; }
      case 2: valid(`batch${i}`, "batch", (d) => d.batch([d.prepare(`UPDATE ${table} SET n = n + 1 WHERE id = ?`).bind(row), d.prepare(`SELECT count(*) AS c, sum(n) AS s FROM ${table}`)])); break;
      case 3: valid(`raw${i}`, "raw", (d) => d.prepare(`SELECT n FROM ${table} ORDER BY id`).raw({ columnNames: true })); break;
      default: {
        const mark = r.pick(["first-primary", "first-unconstrained"]);
        valid(`all${i}`, "session", (d) => d.withSession(mark).prepare("SELECT ?1 AS a").bind(7).all());
      }
    }
    while (r.chance(0.6)) {
      const junk = r.pick(JS_JUNK)();
      const shown = shownJs(junk);
      switch (r.int(5)) {
        case 0: if (typeof junk !== "string") broken(`prepare(${shown})`, "refuse", (d) => d.prepare(junk).all()); break;
        case 1: {
          const ok = okJs(junk) || (!remote && Array.isArray(junk) && Array.from(junk as unknown[]).every((b) => typeof b === "number" && b >= 0 && b < 256));
          broken(`bind(${shown})`, ok ? "any" : "refuse", (d) => d.prepare("SELECT ?1 AS a").bind(junk).all());
          break;
        }
        case 2: if (!Array.isArray(junk)) broken(`batch(${shown})`, "refuse", (d) => d.batch(junk)); break;
        case 3: broken(`batch([insert, ${shown}])`, "refuse", (d) => d.batch([d.prepare("INSERT INTO g VALUES (13)"), junk])); break;
        default: {
          const mark = r.pick<unknown>([junk, "99999999999999999999", "abc", "-5", "1e400", "NaN", " 5", "5\n", "0x10", "", "9".repeat(400)]);
          // 時刻として読めない bookmark は、D1 と同じく無視する。
          broken(`withSession(${shownJs(mark)})`, "any", async (d) => {
            const s = d.withSession(mark);
            if (!/^[0-9]{1,16}$/.test(s.getBookmark())) throw new Error(`undefined bookmark:  ${s.getBookmark()}`);
            return s.prepare("SELECT 1 AS a").all();
          });
        }
      }
    }
  }
  return events;
}

// ---- 全体 ----

export interface FuzzResult {
  seed: number;
  findings: Finding[];
  events: number;
  garbage: number;
  answers: number;
  fingerprint: string;
}

const TABLES = ["tp", "tp2", "tw0", "tw1", "th", "tb", "td"];

/** 出来事の列。正しい要求の列は、壊れたメッセージがあってもなくても同じである。 */
function plan(seed: number): Event[] {
  const r = new Rand(seed);
  const actors = [
    pipelineActor(new Rand(seed * 31 + 1), "pipe", "tp"),
    pipelineActor(new Rand(seed * 31 + 2), "pipe2", "tp2"),
    wsActor(new Rand(seed * 31 + 3), "ws", (i) => `tw${i}`),
    httpActor(new Rand(seed * 31 + 4), "http", "th"),
    bindingActor(new Rand(seed * 31 + 5), "rpc", "tb"),
    d1Actor(new Rand(seed * 31 + 6), "d1", "td"),
  ];
  const g = new Rand(seed * 31 + 7);
  for (let i = 0; i < 3; i++) actors.push([fatalEvent(g, i)], [cutEvent(g, i)]);
  actors.push([helloEvent(g, 0)], [helloEvent(g, 1)]);
  const out: Event[] = [];
  for (;;) {
    const left = actors.filter((a) => a.length > 0);
    if (left.length === 0) return out;
    out.push(r.pick(left).shift()!);
  }
}

async function once(entries: Entries, seed: number, dirty: boolean): Promise<{ w: World; answers: Map<string, string>; events: number; garbage: number }> {
  const w = new World(entries, seed);
  const answers = new Map<string, string>();
  const x: Run = { w, dirty, answers };
  let [events, garbage] = [0, 0];
  try {
    const jitter = prng(seed * 7 + 1);
    w.c.net.jitter = () => jitter() * 3;
    const db = w.db();
    for (const t of TABLES) {
      await db.ddl(`CREATE TABLE ${t}(id INTEGER PRIMARY KEY, v, n INTEGER)`);
      await db.query(`INSERT INTO ${t} VALUES ${Array.from({ length: 6 }, (_v, i) => `(${i + 1}, 'v${i}', ${i})`).join(", ")}`);
    }
    await db.ddl("CREATE TABLE lk(id INTEGER PRIMARY KEY, v INTEGER)");
    await db.query(`INSERT INTO lk VALUES ${Array.from({ length: 10 }, (_v, i) => `(${i + 1}, 0)`).join(", ")}`);
    await db.ddl("CREATE TABLE g(id INTEGER)");
    await w.settle();
    for (const e of plan(seed)) {
      if (e.garbage && !dirty) continue;
      events++;
      if (e.garbage) garbage++;
      try {
        if ((await w.within(e.run(x), 400_000)) === "hung") w.note("unanswered", `${e.actor}: the event did not end`);
      } catch (err) {
        w.note("status-5xx", `${e.actor}: ${String((err as Error)?.stack ?? err).slice(0, 400)}`);
      }
    }
    await w.settle();
    if (w.locks() > 0) w.note("leak", `${w.locks()} row locks after every connection ended`);
    if (w.sessions > 0) w.note("leak", `${w.sessions} RPC sessions after every connection ended`);
    if (w.timers.size > 0) w.note("leak", `${w.timers.size} timers after every connection ended`);
    for (const p of await quiescentProblems(w.c)) w.note("leak", p);
    const left = (await w.db().query("SELECT count(*) AS c FROM g")).values[0]![0];
    if (left !== 0n) w.note("refused-with-effects", `${left} rows written by refused messages, or by messages after a fatal one: ${show((await w.db().query("SELECT id FROM g")).values.flat())}`);
    for (const t of TABLES) answers.set(`table ${t}`, show((await w.db().query(`SELECT * FROM ${t} ORDER BY id`)).values));
    for (const e of w.recorded) w.note("recorded", e);
  } finally {
    await w.dispose();
  }
  return { w, answers, events, garbage };
}

export async function fuzz(entries: Entries, seed: number): Promise<FuzzResult> {
  const clean = await once(entries, seed, false);
  const dirty = await once(entries, seed, true);
  const findings = [...clean.w.findings.map((f) => ({ ...f, detail: `without garbage: ${f.detail}` })), ...dirty.w.findings];
  for (const [k, v] of clean.answers) {
    const got = dirty.answers.get(k);
    if (got !== v) findings.push({ rule: "answers-differ", detail: `${k}: without garbage ${v.slice(0, 200)}, with garbage ${String(got).slice(0, 200)}` });
  }
  return { seed, findings, events: dirty.events, garbage: dirty.garbage, answers: clean.answers.size, fingerprint: `${clean.w.c.fingerprint()} / ${dirty.w.c.fingerprint()}` };
}

/** rule ごとの件数と、最初の 1 件。 */
export function summary(results: FuzzResult[]): string {
  const rules = new Map<string, { n: number; seeds: Set<number>; first: string }>();
  for (const res of results) {
    for (const f of res.findings) {
      const e = rules.get(f.rule) ?? { n: 0, seeds: new Set<number>(), first: `seed ${res.seed}: ${f.detail}` };
      e.n++;
      e.seeds.add(res.seed);
      rules.set(f.rule, e);
    }
  }
  const bad = results.filter((q) => q.findings.length > 0).length;
  const lines = [...rules].sort((a, b) => b[1].n - a[1].n).map(([rule, e]) => `  ${rule}: ${e.n} findings on ${e.seeds.size} seeds; first ${e.first.slice(0, 330)}`);
  return [`${bad} of ${results.length} seeds have findings; ${results.reduce((n, q) => n + q.garbage, 0)} garbage events, ${results.reduce((n, q) => n + q.answers, 0)} valid answers compared`, ...lines].join("\n");
}
