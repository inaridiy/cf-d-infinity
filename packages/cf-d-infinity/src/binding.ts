// `cf-d-infinity/client`: アプリの Worker から Service Binding で D∞ を使う薄いクライアント。
//
//   // wrangler.jsonc: "services": [{ "binding": "DB", "service": "<D∞ の Worker>", "entrypoint": "DinfDatabase" }]
//   import { connect } from "cf-d-infinity/client";
//   const db = connect(env.DB);            // D1 互換 (drizzle-orm/d1 にそのまま渡せる)
//
// このファイルとその import は、SQL の字句解析・実行層・DO の部品を含まない (scripts/build.mjs が確かめる)。
// 文は Service Binding の向こうの DinfDatabase (src/cloudflare/database.ts) が実行する。

import { D1Database, type D1Options } from "./api/d1-api";
import {
  unwrap,
  type Envelope,
  type ExecOptions,
  type SqlExecutorLike,
  type SqlSessionLike,
  type WireBackupInfo,
  type WireRegionRoute,
  type WireRegionStats,
  type WireRestoreResult,
  type WireResult,
  type WireStatement,
} from "./api/wire";

/** Service Binding の向こうの接続 1 本 (DinfSqlSession の stub)。 */
export interface DinfSessionStub {
  execute(stmt: WireStatement): Promise<Envelope<WireResult & { readonly inTransaction: boolean }>>;
  batch(stmts: WireStatement[]): Promise<Envelope<WireResult[]>>;
  inTransaction(): Promise<boolean>;
  close(): Promise<void>;
  [Symbol.dispose]?(): void;
}

/** DinfDatabase を指す Service Binding (env.DB) の、ここで使う部分。 */
export interface DinfBinding {
  execute(stmt: WireStatement, opts?: ExecOptions): Promise<Envelope<WireResult>>;
  batch(stmts: WireStatement[], opts?: ExecOptions): Promise<Envelope<WireResult[]>>;
  openSession(opts?: ExecOptions): Promise<DinfSessionStub>;
  tables?(): Promise<Envelope<string[]>>;
  regions?(opts?: { readonly fast?: boolean }): Promise<Envelope<WireRegionStats[]>>;
  splitRegion?(
    regionId: string,
    splitKeyHex?: string,
    splitId?: string,
  ): Promise<Envelope<{ readonly left: WireRegionRoute; readonly right: WireRegionRoute }>>;
  /** ある 1 つの時刻のデータベース全体を R2 に置く。id を省けば時刻から名前を作る。同じ id の呼び直しは同じ答えを返す。 */
  backup?(id?: string): Promise<Envelope<WireBackupInfo>>;
  backups?(): Promise<Envelope<WireBackupInfo[]>>;
  /** more が true なら、消すものがまだ残っている。もう一度呼ぶ。 */
  deleteBackup?(id: string): Promise<Envelope<{ readonly deleted: number; readonly more: boolean }>>;
  /** 1 度も使われていないデータベースに、バックアップを戻す。 */
  restore?(id: string, opts?: { readonly regions?: number }): Promise<Envelope<WireRestoreResult>>;
  /** バックアップの目録 (key が null) か部品の、offset から length バイト (1 回に 8 MiB まで)。論理ダンプが読む。 */
  readBackup?(id: string, key: string | null, offset: number, length: number): Promise<Envelope<{ readonly size: number; readonly bytes: Uint8Array }>>;
  /** 表が自動で採番する rowid を、after より後にする (論理ダンプの読み込みが、AUTOINCREMENT の番号を移す)。 */
  raiseRowid?(table: string, after: bigint): Promise<Envelope<null>>;
}

/** Service Binding の上の実行者。 */
export function bindingExecutor(binding: DinfBinding): SqlExecutorLike {
  return {
    execute: async (stmt, opts) => unwrap(await binding.execute(stmt, opts)),
    batch: async (stmts, opts) => unwrap(await binding.batch([...stmts], opts)),
    openSession: async (opts): Promise<SqlSessionLike> => {
      const session = await binding.openSession(opts);
      return {
        execute: async (stmt) => unwrap(await session.execute(stmt)),
        batch: async (stmts) => unwrap(await session.batch([...stmts])),
        inTransaction: async () => session.inTransaction(),
        close: async () => {
          // DinfSqlSession は Workers JS RPC の RpcTarget なので、リモート close 後に
          // RpcStub 本体のハンドルも必ず破棄してリークを防ぐ。
          try {
            await session.close();
          } finally {
            session[Symbol.dispose]?.();
          }
        },
      };
    },
  };
}

/**
 * D1 互換の D1Database を返す。1 つの D1Database は SQLite の接続 1 本にあたる (BEGIN で開いた取引は、同じ D1Database の
 * 後の文に続く)。要求ごとに作るか、取引は transaction(fn) で包む。
 */
export function connect(binding: DinfBinding, opts: D1Options = {}): D1Database {
  return new D1Database(bindingExecutor(binding), opts);
}

export { D1Database, D1DatabaseSession, D1PreparedStatement } from "./api/d1-api";
export type { D1ExecResult, D1Meta, D1Options, D1Result, D1SessionConstraint } from "./api/d1-api";
export { DinfError } from "./api/wire";
export type {
  Envelope,
  ExecOptions,
  IntMode,
  JsValue,
  SqlExecutorLike,
  WireBackupInfo,
  WireError,
  WireRegionRoute,
  WireRegionStats,
  WireRestoreResult,
  WireResult,
  WireStatement,
} from "./api/wire";
