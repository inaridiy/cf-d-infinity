// ORM のテストが繋ぐデータベースの置き場所。名前ごとに 1 つのデータベースを持ち、入口の層 (src/api) が使う実行者を返す。
//
// 裏は 2 種類ある。
//   - "dinf": SimCluster (本番と同じカーネル) の上の D∞。
//   - "sqlite": 本物の SQLite (node:sqlite) を、同じ入口の層の後ろに置いたもの。
// 失敗を切り分けるために 2 つある。上流のテストそのままが通り、"sqlite" で落ちれば入口の層か差し替えの問題、
// "sqlite" で通り "dinf" で落ちれば実行層の問題である。
//
// ORM_SUITES_CORPUS を与えると、届いた文を結果とともに 1 行 1 個の JSON で書き足す。

import { createHash } from "node:crypto";
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { EngineExecutor, EngineSession, type StatementDescription, type SessionStep } from "../../../src/api/executor";
import { DinfError, leadingKeyword, toWireError, type ExecOptions, type WireResult, type WireStatement } from "../../../src/api/wire";
import { runV2Coprocessor } from "../../../src/exec/coprocessor";
import { systemRuntime, type Runtime } from "../../../src/runtime";
import { Scanner } from "../../../src/sql/lexer";
import type { V2CoprocessorPlan } from "../../../src/sql/plan";
import type { SqlValue } from "../../../src/value";
import { SimCluster } from "../../sim/sim-cluster";
import { relax } from "./relax";

type SessionResult = WireResult & { readonly inTransaction: boolean };
/** Hrana の置き場所と D1 互換 API が接続に求める形 (EngineSession の公開面)。 */
export interface HostSession {
  execute(stmt: WireStatement): Promise<SessionResult>;
  describe(sql: string): Promise<StatementDescription>;
  sequence(sql: string): Promise<void>;
  /** 1 つの要求で届いた段 (Hrana の batch)。 */
  runSteps(steps: readonly SessionStep[]): Promise<void>;
  inTransaction(): boolean;
  readonly bookmark: string | null;
  close(): Promise<void>;
}
export interface HostDatabase {
  readonly name: string;
  readonly runtime: Runtime;
  execute(stmt: WireStatement, opts?: ExecOptions): Promise<WireResult>;
  batch(stmts: readonly WireStatement[], opts?: ExecOptions): Promise<WireResult[]>;
  openSession(opts?: ExecOptions): Promise<HostSession>;
}

/** batch を 1 文ずつの execute で流す。やり直しのない相手 (SQLite) と、文ごとに写しを取るときに使う。 */
async function stepwise(s: Pick<HostSession, "execute" | "inTransaction">, steps: readonly SessionStep[]) {
  for (const { when, statement, succeeded, failed } of steps) {
    if (when && !when(s.inTransaction())) continue;
    let result: WireResult;
    try {
      result = await s.execute(statement());
    } catch (e) {
      failed(e);
      continue;
    }
    succeeded(result);
  }
}

// ---- D∞ ----

const RELAXED = new Set((process.env.ORM_SUITES_RELAX ?? "").split(",").filter(Boolean));
const relaxed = (stmt: WireStatement): WireStatement => (RELAXED.size === 0 ? stmt : { ...stmt, sql: relax(stmt.sql, RELAXED) });

/**
 * ORM_SUITES_RELAX=catalog のとき、sqlite_master と pragma_*() を読む文に代わりに答える、定義だけの SQLite。
 * D∞ が受け付けた DDL を (緩和する前の文面のまま) 写す。これらの表がないことの後ろに隠れた原因を見るためのもの。
 */
class ShadowCatalog {
  private readonly db: SqliteSession;
  constructor() {
    this.db = new SqliteSession(":memory:");
    this.db.executeSync({ sql: "PRAGMA foreign_keys = OFF" });
  }
  async run<T>(sql: string, viaDinf: () => Promise<T>, viaShadow: () => T): Promise<T> {
    if (!RELAXED.has("catalog")) return viaDinf();
    if (/\bsqlite_(master|schema)\b|\bpragma_\w+\s*\(|^\s*pragma\s+(table_xinfo|table_list|index_xinfo|foreign_key_list)\b/i.test(sql)) return viaShadow();
    const out = await viaDinf();
    // 取引の開始と終わりも写す。写さないと、巻き戻した DDL が写しにだけ残る。
    if (/^\s*(create|drop|alter|begin|commit|end|rollback|savepoint|release)\b/i.test(sql)) {
      try {
        await this.db.sequence(sql);
      } catch {
        // 写せない定義 (取引の巻き戻しで消えた表への変更など) は、無いものとして続ける。
      }
    }
    return out;
  }
  answer(stmt: WireStatement): SessionResult {
    return this.db.executeSync(stmt);
  }
}

function dinfDatabase(name: string): HostDatabase {
  const cluster = new SimCluster<V2CoprocessorPlan>({
    seed: 1,
    regions: 4,
    splitTables: [1, 2, 3, 4, 5, 6, 7, 8],
    coprocessorRunner: runV2Coprocessor,
  });
  const executor = new EngineExecutor(cluster.client, { runtime: cluster.rt, nowMs: () => Date.now() });
  const shadow = new ShadowCatalog();
  // 仮想時計を実時間に合わせて進める。SimCluster.run は待つものがないと次のタイマーまで時計を飛ばすので、開いた取引の
  // 期限が実際には経っていないのに切れる。上流のテストは文の間で実時間を使うので、ここでは飛ばさない。
  const offset = Date.now() - cluster.rt.now();
  let pending = 0;
  const drive = async () => {
    while (pending > 0) {
      await new Promise<void>((resolve) => setImmediate(resolve));
      const now = Date.now() - offset;
      if (now > cluster.rt.now()) await cluster.rt.advanceTo(now);
    }
  };
  const pump = async <T>(fn: () => Promise<T>): Promise<T> => {
    if (pending++ === 0) void drive();
    try {
      return await fn();
    } finally {
      pending--;
    }
  };
  return {
    name,
    runtime: cluster.rt,
    execute: (stmt, opts) =>
      shadow.run<WireResult>(stmt.sql, () => pump(() => executor.execute(relaxed(stmt), opts)), () => shadow.answer(stmt)),
    batch: (stmts, opts) => pump(() => executor.batch(stmts.map(relaxed), opts)),
    async openSession(opts) {
      const s: EngineSession = await executor.openSession(opts);
      const session: HostSession = {
        execute: (stmt) =>
          shadow.run(
            stmt.sql,
            () => pump(() => s.execute(relaxed(stmt))),
            () => ({ ...shadow.answer(stmt), inTransaction: s.inTransaction() }),
          ),
        describe: (sql) => pump(() => s.describe(sql)),
        sequence: (sql) => shadow.run(sql, () => pump(() => s.sequence(relaxed({ sql }).sql)), () => undefined),
        inTransaction: () => s.inTransaction(),
        get bookmark() {
          return s.bookmark;
        },
        runSteps: (steps) =>
          RELAXED.has("catalog")
            ? stepwise(session, steps)
            : pump(() => s.runSteps(steps.map((step) => ({ ...step, statement: () => relaxed(step.statement()) })))),
        close: () => pump(() => s.close()),
      };
      return session;
    },
  };
}

// ---- 本物の SQLite ----

const toNode = (v: SqlValue): SQLInputValue => (v === null ? null : v.value);
function fromNode(v: unknown): SqlValue {
  if (v === null || v === undefined) return null;
  if (typeof v === "bigint") return { tag: "int", value: v };
  if (typeof v === "number") return { tag: "real", value: v };
  if (typeof v === "string") return { tag: "text", value: v };
  return { tag: "blob", value: new Uint8Array(v as Uint8Array) };
}

/** 名前つきの引数を、文面の番号の位置へ置く (入口の層と同じ規則を SQLite 自身に任せる)。 */
function bindArgs(stmt: WireStatement): [Record<string, SQLInputValue>, SQLInputValue[]] {
  const named: Record<string, SQLInputValue> = {};
  for (const [k, v] of Object.entries(stmt.named ?? {})) named[k] = toNode(v);
  return [named, (stmt.args ?? []).map(toNode)];
}

const WRITES = new Set(["INSERT", "REPLACE", "UPDATE", "DELETE", "WITH"]);

class SqliteSession implements HostSession {
  readonly bookmark = null;
  private readonly db: DatabaseSync;
  constructor(path: string) {
    this.db = new DatabaseSync(path, { readBigInts: true, timeout: 5000, enableForeignKeyConstraints: true });
    // ORDER BY のない読み取りの順は SQL の約束にない。これを逆にしただけの SQLite で落ちるテストは、その順に頼っている。
    if (process.env.ORM_SUITES_BACKEND === "sqlite-reversed") this.db.exec("PRAGMA reverse_unordered_selects = ON");
  }
  inTransaction() {
    return this.db.isTransaction;
  }
  executeSync(stmt: WireStatement): SessionResult {
    try {
      const prepared = this.db.prepare(stmt.sql);
      prepared.setAllowBareNamedParameters(true);
      prepared.setAllowUnknownNamedParameters(true);
      const [named, args] = bindArgs(stmt);
      const columns = prepared.columns().map((c) => c.name);
      let rows: SqlValue[][] = [];
      if (columns.length > 0) {
        prepared.setReturnArrays(true);
        rows = (prepared.all(named, ...args) as unknown as unknown[][]).map((r) => r.map(fromNode));
      } else prepared.run(named, ...args);
      const kw = leadingKeyword(stmt.sql);
      let changes = 0;
      let rowid: bigint | null = null;
      if (WRITES.has(kw) && !(kw === "WITH" && !/\b(insert|update|delete|replace)\b/i.test(stmt.sql))) {
        const c = this.db.prepare("SELECT changes() AS c, last_insert_rowid() AS r").get() as { c: bigint; r: bigint };
        changes = Number(c.c);
        rowid = changes > 0 && kw !== "UPDATE" && kw !== "DELETE" ? c.r : null;
      }
      return { columns, rows, changes, lastInsertRowid: rowid, durationMs: 0, bookmark: null, inTransaction: this.db.isTransaction };
    } catch (e) {
      throw sqliteError(e);
    }
  }
  async execute(stmt: WireStatement) {
    return this.executeSync(stmt);
  }
  runSteps(steps: readonly SessionStep[]) {
    return stepwise(this, steps);
  }
  async describe(sql: string): Promise<StatementDescription> {
    const prepared = this.db.prepare(sql);
    return { params: [], columns: prepared.columns().map((c) => c.name), isExplain: false, isReadonly: leadingKeyword(sql) === "SELECT" };
  }
  async sequence(sql: string) {
    try {
      this.db.exec(sql);
    } catch (e) {
      throw sqliteError(e);
    }
  }
  async close() {
    if (this.db.isOpen) this.db.close();
  }
}

/** node:sqlite の誤りの番号を、入口の層が使う名前にする。 */
function sqliteError(e: unknown): Error {
  const code = (e as { errcode?: number }).errcode;
  if (code === undefined) return e as Error;
  const primary = code & 0xff;
  const name = primary === 19 ? "SQLITE_CONSTRAINT" : primary === 5 ? "SQLITE_BUSY" : primary === 6 ? "SQLITE_LOCKED" : "SQLITE_ERROR";
  return new DinfError((e as Error).message, name);
}

/** 一時の DB の置き場所。上流のテストの走者は作業スレッドを打ち切ることがあり、そのときは残るので、1 か所に集める。 */
function scratch(): string {
  const root = process.env.ORM_SUITES_DIR;
  if (!root) return tmpdir();
  mkdirSync(join(root, "tmp"), { recursive: true });
  return join(root, "tmp");
}

function sqliteDatabase(name: string): HostDatabase {
  const dir = mkdtempSync(join(scratch(), "sqlite-"));
  const path = join(dir, "db.sqlite");
  process.on("exit", () => {
    if (existsSync(dir)) rmSync(dir, { recursive: true, force: true });
  });
  const init = new DatabaseSync(path);
  init.exec("PRAGMA journal_mode = WAL");
  init.close();
  const auto = new SqliteSession(path);
  return {
    name,
    runtime: systemRuntime,
    async execute(stmt) {
      const { inTransaction, ...r } = auto.executeSync(stmt);
      if (inTransaction) {
        auto.executeSync({ sql: "ROLLBACK" });
        throw new DinfError("a transaction cannot stay open on an autocommit call; open a session for it", "SQLITE_MISUSE");
      }
      return r;
    },
    async batch(stmts) {
      auto.executeSync({ sql: "BEGIN" });
      try {
        const out = stmts.map((s) => auto.executeSync(s));
        auto.executeSync({ sql: "COMMIT" });
        return out;
      } catch (e) {
        if (auto.inTransaction()) auto.executeSync({ sql: "ROLLBACK" });
        throw e;
      }
    },
    openSession: async () => new SqliteSession(path),
  };
}

// ---- 記録 ----

const encodeValue = (v: SqlValue): unknown => {
  if (v === null) return null;
  if (v.tag === "text") return v.value;
  if (v.tag === "int") return { i: String(v.value) };
  if (v.tag === "real") return { r: Object.is(v.value, -0) ? "-0" : v.value };
  return { b: Buffer.from(v.value).toString("hex") };
};

/** 今動いているテストの名前。差し替えを読み込んだ側 (vitest・mocha の前処理) が入れる。 */
export const testName = () => (globalThis as { __ormSuiteTest?: string }).__ormSuiteTest ?? "";

/** 結果の指紋。順のままのものと、行を並べ替えたもの。並べ替えたものだけが SQLite と同じなら、違いは行の順である。 */
function digests(rows: WireResult["rows"]) {
  const lines = rows.map((r) => JSON.stringify(r.map(encodeValue)));
  const hash = (x: string[]) => createHash("sha256").update(x.join("\n")).digest("hex").slice(0, 16);
  return { digest: hash(lines), sortedDigest: hash([...lines].sort()), sample: lines.slice(0, 3).join(" ").slice(0, 300) };
}

let sequence = 0;
function record(db: string, conn: string, stmt: WireStatement | string, error: unknown, result: WireResult | null) {
  const file = process.env.ORM_SUITES_CORPUS;
  if (!file) return;
  const s = typeof stmt === "string" ? { sql: stmt } : stmt;
  const err = error === undefined ? null : toWireError(error);
  appendFileSync(
    file,
    JSON.stringify({
      library: process.env.ORM_SUITES_LIBRARY ?? "",
      backend: process.env.ORM_SUITES_BACKEND ?? "dinf",
      test: testName(),
      db: `${process.pid}/${db}`,
      conn,
      seq: sequence++,
      ...(typeof stmt === "string" ? { script: true } : {}),
      sql: s.sql,
      parameters: (s.args ?? []).map(encodeValue),
      ...(s.named && Object.keys(s.named).length > 0
        ? { named: Object.fromEntries(Object.entries(s.named).map(([k, v]) => [k, encodeValue(v)])) }
        : {}),
      outcome: err ? (err.code === "UNSUPPORTED" ? "refused" : "error") : "ok",
      reason: err ? `${err.code}: ${err.message}` : null,
      rows: result ? result.rows.length : null,
      ...(result ? { columns: result.columns, changes: result.changes, ...digests(result.rows) } : {}),
    }) + "\n",
  );
}

async function recorded<T extends WireResult | void>(db: string, conn: string, stmt: WireStatement | string, run: () => Promise<T>) {
  try {
    const r = await run();
    record(db, conn, stmt, undefined, r ?? null);
    return r;
  } catch (e) {
    record(db, conn, stmt, e, null);
    throw e;
  }
}

function recording(inner: HostDatabase): HostDatabase {
  let sessions = 0;
  const wrapSession = (s: HostSession, conn: string): HostSession => ({
    execute: (stmt) => recorded(inner.name, conn, stmt, () => s.execute(stmt)),
    describe: (sql) => s.describe(sql),
    sequence: (sql) => recorded(inner.name, conn, sql, () => s.sequence(sql)),
    runSteps: (steps) =>
      s.runSteps(
        steps.map((step) => {
          let stmt: WireStatement = { sql: "" };
          return {
            ...step,
            statement: () => (stmt = step.statement()),
            succeeded: (r) => {
              record(inner.name, conn, stmt, undefined, r);
              step.succeeded(r);
            },
            failed: (e) => {
              record(inner.name, conn, stmt, e, null);
              step.failed(e);
            },
          };
        }),
      ),
    inTransaction: () => s.inTransaction(),
    get bookmark() {
      return s.bookmark;
    },
    close: () => s.close(),
  });
  return {
    name: inner.name,
    runtime: inner.runtime,
    execute: (stmt, opts) => recorded(inner.name, "auto", stmt, () => inner.execute(stmt, opts)),
    async batch(stmts, opts) {
      // batch の途中の文の誤りも文ごとに残すため、1 本の接続の取引として流す (batch の実装と同じ手順)。
      if (stmts.length <= 1) return stmts.length === 0 ? [] : [await this.execute(stmts[0]!, opts)];
      const s = wrapSession(await inner.openSession(opts), `batch${++sessions}`);
      try {
        await s.execute({ sql: "BEGIN" });
        const out: WireResult[] = [];
        for (const stmt of stmts) out.push(await s.execute(stmt));
        await s.execute({ sql: "COMMIT" });
        return out;
      } catch (e) {
        if (s.inTransaction()) await s.execute({ sql: "ROLLBACK" }).catch(() => {});
        throw e;
      } finally {
        await s.close();
      }
    },
    openSession: async (opts) => wrapSession(await inner.openSession(opts), `s${++sessions}`),
  };
}

// ---- 名前ごとの置き場所 ----

const registry = ((globalThis as { __ormSuiteDatabases?: Map<string, HostDatabase> }).__ormSuiteDatabases ??= new Map());
// 番号も registry と同じ所に持つ。shim は種類ごとに別の束なので、束の中に持つと :memory: の DB どうしが同じ名前になる。
const counter = ((globalThis as { __ormSuiteAnonymous?: { next: number } }).__ormSuiteAnonymous ??= { next: 0 });

/**
 * 同じ名前なら同じデータベース。":memory:" と空の名前は、開くたびに新しい。
 * ファイルの名前なら、そこに空の印を置く。上流のテストはファイルを消して作り直すので、印が消えていれば新しくする。
 */
export function openDatabase(name: string): HostDatabase {
  const memory = name === "" || /:memory:/.test(name);
  const key = memory ? `memory-${++counter.next}` : name;
  const file = memory || name.includes("://") ? null : name.replace(/^file:/, "");
  let db = file !== null && !existsSync(file) ? undefined : registry.get(key);
  if (file !== null && !db) writeFileSync(file, "");
  if (!db) {
    db = recording(process.env.ORM_SUITES_BACKEND?.startsWith("sqlite") ? sqliteDatabase(key) : dinfDatabase(key));
    registry.set(key, db);
  }
  return db;
}

/** 行を返す文か (better-sqlite3 の Statement.reader)。文を実行する前に、字句だけで決める。 */
export function returnsRows(sql: string): boolean {
  const kw = leadingKeyword(sql);
  if (kw === "SELECT" || kw === "VALUES" || kw === "EXPLAIN") return true;
  if (kw === "PRAGMA") return !/=/.test(sql);
  const s = new Scanner(sql);
  let writes = false;
  while (s.next()) {
    if (s.kind !== "word") continue;
    const w = sql.slice(s.start, s.end).toUpperCase();
    if (w === "RETURNING") return true;
    if (w === "INSERT" || w === "UPDATE" || w === "DELETE" || w === "REPLACE") writes = true;
  }
  return kw === "WITH" && !writes;
}
