// バックアップと復元の受け入れ試験 (I8、Q12)。
//
// 1 Region から始め、割り続けながら、次を並行させる。
// - 4 セッションの送金 (残高 2 行の更新と、AUTOINCREMENT の台帳への追記。台帳の TRIGGER が別の表を更新する)
// - TOAST になる大きな値と生成列を持つ行の更新、FTS5 の表への追記と削除、WITHOUT ROWID の表への UPSERT
// - 主キーを宣言した rowid の表 item (PRIMARY KEY (code, part)) への UPSERT・rowid を明示した INSERT・鍵の先頭の列の書き換え・
//   削除。主キーの項目は行と同じ slot に置かれる (src/codec/key.ts の placesRowsByRowid) が、rowid を明示した行と、code を書き換えた
//   行は項目と行が別の slot になり、行の多い Region の中央で割るので、境目は slot の途中にも項目の並びの途中にも来る。
//   TOAST の値も持つ
// - 索引のオンラインの作成と削除の繰り返し (item の索引も)、取引の中の DROP INDEX、表を作って埋めて落とす繰り返し。一度に外す DDL は、
//   全 Region に予約した後、決定の前で少し止まる (DDL を進める Worker が遅いか、消えたとき)。バックアップの半分は、そこで始まる
// - 連続 Split、WAL のフラッシュ・.sst・GC、RPC の遅延・重複・応答喪失、Region と MetaDO の再起動
// - でたらめな時刻のバックアップ。一部は進行役が途中で消え、同じ id で取り直す。一部は 2 つの進行役が同時に進める
//
// 終わった後、バックアップごとに、Region の数が違う新しいクラスタへ戻す。成功を返した確定を、確定時刻の順に、バックアップの
// 時刻 T まで本物の SQLite に流し直し、全ての表・VIEW・索引で引いた答え・FTS5 の検索を比べる。戻したクラスタに書いて、
// もう一度比べる。元のクラスタは、復元の前と後で変わっていてはならない。答えとは別に、元のクラスタでも戻したクラスタでも、
// どの索引の項目も行と 1 対 1 であることを、鍵の空間を直接読んで確かめる (指す行のない項目は、答えには現れない)。
//
// 違反は例外ではなく violations に集める。故障スイッチを入れると、同じ検査が違反を出すことも確かめる (規則 2)。
// seed は BACKUP_SEEDS=1,2,... で差し替えられる。

import { describe, expect, it } from "vitest";
import type { BackupInfo } from "../src/backup/format";
import { ConflictError, SnapshotTooOldError, StaleSchemaError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, hlcZero, type HlcBytes } from "../src/hlc";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { hexToBytes } from "../src/backup/format";
import { compareStrictResults, SqliteOracle } from "./oracle/sqlite-oracle";
import { indexDiff, keyPlacement } from "./sim/ddl-oracles";
import { show } from "./sim/diff-world";
import { expectRareScenes } from "./sim/rare-scenes";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.BACKUP_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];
const ACCOUNTS = 24;
const SESSIONS = 4;
const RETENTION_MS = 400;
/** TOAST になる大きさ (列のしきい値 64 KiB を超える)。 */
const BIG = 70_000;

const SCHEMA = [
  `CREATE TABLE acct (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, note TEXT, big TEXT,
     twice INTEGER GENERATED ALWAYS AS (balance * 2) STORED, parity INTEGER AS (id % 2))`,
  "CREATE INDEX acct_note ON acct (note)",
  "CREATE TABLE journal (seq INTEGER PRIMARY KEY AUTOINCREMENT, token TEXT UNIQUE, src INTEGER, dst INTEGER, amount INTEGER)",
  "CREATE TABLE stats (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, total INTEGER NOT NULL)",
  "CREATE TRIGGER journal_ai AFTER INSERT ON journal BEGIN UPDATE stats SET n = n + 1, total = total + new.amount WHERE id = new.src % 4; END",
  "CREATE VIRTUAL TABLE docs USING fts5(body)",
  "CREATE VIEW rich AS SELECT id, balance, twice FROM acct WHERE balance >= 1000",
  "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID",
  "CREATE TABLE item (code TEXT, part INTEGER, qty INTEGER NOT NULL, memo TEXT, PRIMARY KEY (code, part))",
];
/** 途中で作ったり外したりする索引。あるかどうかは、戻したカタログに合わせる。 */
const OPTIONAL_INDEXES: Record<string, string> = {
  acct_bal: "CREATE INDEX IF NOT EXISTS acct_bal ON acct (balance)",
  journal_src: "CREATE INDEX IF NOT EXISTS journal_src ON journal (src)",
  // TOAST の行を持つ、宣言した主キーの表への索引の作成 (backfill)。
  item_qty: "CREATE INDEX IF NOT EXISTS item_qty ON item (qty)",
};
const WORDS = ["alpha", "beta", "gamma", "delta", "omega"];
const CODES = ["c0", "c1", "c2", "c3", "c4", "c5"];
/** 明示する rowid の上端。ここから下げていく (増やしていくと、明示した最大の値の次から続く自動採番と重なる)。 */
const EXPLICIT_ROWID = 9_000_000_000_000_000;

type Stmt = readonly [sql: string, params: readonly SqlValue[], table?: string];
interface Commit {
  readonly ts: HlcBytes;
  /** 成功を返した仮想時刻。 */
  readonly ackedAt: number;
  readonly stmts: readonly Stmt[];
}
interface Scratch {
  readonly name: string;
  createdAt: number;
  dropStartedAt?: number;
  droppedAt?: number;
}
interface Taken {
  readonly info: BackupInfo;
  readonly startedAt: number;
  readonly endedAt: number;
}

const retryable = (e: unknown) => e instanceof ConflictError || e instanceof StaleSchemaError || e instanceof SnapshotTooOldError;
const int = (v: SqlValue | undefined): bigint => {
  if (!v || v.tag !== "int") throw new Error("expected integer, got " + JSON.stringify(v));
  return v.value;
};

/** 問い合わせの答えを SQLite と比べ、違えば違いを返す。 */
async function diff(engine: SqlEngine, oracle: SqliteOracle, sql: string, params: readonly SqlValue[] = []): Promise<string | null> {
  const want = oracle.run(sql, params);
  const got = await engine.run(sql, params);
  const cmp = compareStrictResults(want, got, { sortMode: /\border\s+by\b/i.test(sql) ? "nosort" : "rowsort", checkColumnNames: false });
  return cmp.ok ? null : `${sql} ${params.length ? show([params]).slice(0, 80) : ""}: ${cmp.diff} | SQLite ${show(want.rows).slice(0, 200)} | D∞ ${show(got.rows).slice(0, 200)}`;
}

async function chaos(seed: number, opts: { faults?: Faults; backups?: number } = {}) {
  const c = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 1,
    skewMs: [160],
    childSkewMs: [-80, 40, -120, 95, 200, -35, 15, -150],
    maxDelayMs: 4,
    duplicateRate: 0.05,
    dropRate: 0.08,
    resendDelayMs: 40,
    restartRate: 0.01,
    metaRestartRate: 0.01,
    genMaxBatches: 4,
    maxBatchRows: 5,
    intentTtlMs: 400,
    catalogLeaseMs: 60,
    coprocessorRunner: runV2Coprocessor,
    split: { catchUpLag: 2, drainGraceMs: 30, snapshotPageBytes: seed % 2 ? 4_000 : undefined },
    mpp: { sstPageBytes: 4_000, maxWalEntries: 16 },
    prefix: "source",
    faults: opts.faults,
  });
  const rng = new SeededRng(seed * 104729 + 7);
  const violations: string[] = [];
  const commits: Commit[] = [];
  const scratches: Scratch[] = [];
  const taken: Taken[] = [];
  const stats = {
    commits: 0, retries: 0, splits: 0, indexes: 0, scratch: 0, backups: 0, restarted: 0, concurrent: 0, parts: 0, maxRegions: 1,
    // 決定の前で止まった DDL の間に始めたバックアップ。
    besideDdl: 0,
    // 表 item: rowid を明示した行、code を書き換えた行、TOAST の行、項目と行が別の Region にある行 (元のクラスタの最後)。
    explicit: 0, moved: 0, big: 0, apart: 0, midSlot: 0,
  };

  const open = new Set<{ readonly readTs: HlcBytes }>();
  const pins = () => [...open].map((tx) => tx.readTs).filter((ts) => compareHlc(ts, hlcZero) > 0);
  const newEngine = (cluster: SimCluster<V2CoprocessorPlan> = c) => {
    const inner = cluster.newWorker();
    if (cluster !== c) return new SqlEngine(inner);
    const client = Object.create(inner) as DistributedTxnClient;
    client.begin = async (...args) => {
      const tx = await inner.begin(...args);
      open.add(tx);
      for (const end of ["commit", "rollback"] as const) {
        const original = tx[end].bind(tx) as () => Promise<never>;
        tx[end] = () => original().finally(() => open.delete(tx));
      }
      return tx;
    };
    client.executeDdl = async (op) => {
      const pin = { readTs: c.region(c.meta.routes()[0]!.regionId).current() };
      open.add(pin);
      return inner.executeDdl(op).finally(() => open.delete(pin));
    };
    return new SqlEngine(client);
  };
  const guard = async (name: string, run: () => Promise<void>) => {
    try {
      await run();
    } catch (e) {
      violations.push(`${name}: unexpected ${(e as Error).name}: ${(e as Error).message}`);
    }
  };
  const retry = async <T>(run: () => Promise<T>, max = 400): Promise<T> => {
    for (let attempt = 0; ; attempt++) {
      try {
        return await run();
      } catch (e) {
        if (!retryable(e) || attempt >= max) throw e;
        stats.retries++;
        await sleep(c.rt, rng.int(1, 8 + Math.min(attempt, 10) * 3));
      }
    }
  };
  const lastCommitTs = (engine: SqlEngine) => (engine as unknown as { lastCommitTs?: HlcBytes }).lastCommitTs!;
  const acked = (engine: SqlEngine, stmts: readonly Stmt[]) => {
    commits.push({ ts: lastCommitTs(engine), ackedAt: c.rt.now(), stmts });
    stats.commits++;
  };
  /** 取引を 1 つ実行し、成功を返したら、流し直すための文と確定時刻を残す。 */
  const inTxn = (engine: SqlEngine, body: (record: (stmt: Stmt) => void) => Promise<void>) =>
    retry(async () => {
      const stmts: Stmt[] = [];
      try {
        await engine.run("BEGIN");
        await body((stmt) => stmts.push(stmt));
        await engine.run("COMMIT");
      } catch (e) {
        if (engine.inTransaction()) await engine.run("ROLLBACK");
        throw e;
      }
      acked(engine, stmts);
    });
  /** 自動確定の 1 文。 */
  const auto = async (engine: SqlEngine, sql: string, params: readonly SqlValue[] = [], table?: string) => {
    await retry(() => engine.run(sql, params));
    acked(engine, [[sql, params, table]]);
  };

  let quiet = false;
  const pace = async (ms: number) => {
    await sleep(c.rt, ms);
    while (quiet) await sleep(c.rt, 5);
  };
  let writers = SESSIONS + 4;
  let ddlDone = false;
  let splitDone = false;
  let backupsDone = false;
  const busy = () => writers > 0 || !ddlDone || !splitDone || !backupsDone;
  // 書き手は、バックアップと Split が全て終わるまで書き続ける。
  const writing = (k: number, least: number) => k < least || !backupsDone || !splitDone;

  const transfer = (s: number) =>
    guard("transfer" + s, async () => {
      const engine = newEngine();
      for (let k = 0; writing(k, 6); k++) {
        const from = BigInt(rng.int(1, ACCOUNTS + 1));
        const to = ((from - 1n + BigInt(rng.int(1, ACCOUNTS))) % BigInt(ACCOUNTS)) + 1n;
        const amount = BigInt(rng.int(1, 300));
        await inTxn(engine, async (record) => {
          const balance = async (id: bigint) => int((await engine.run("SELECT balance FROM acct WHERE id = ?", [sqlInt(id)])).rows[0]?.[0]);
          const a = await balance(from);
          const b = await balance(to);
          if (a < amount) return;
          for (const [id, value] of [[from, a - amount], [to, b + amount]] as const) {
            const stmt: Stmt = ["UPDATE acct SET balance = ? WHERE id = ?", [sqlInt(value), sqlInt(id)]];
            await engine.run(stmt[0], stmt[1]);
            record(stmt);
          }
          const row = [sqlText(`${s}.${k}`), sqlInt(from), sqlInt(to), sqlInt(amount)];
          const { lastInsertRowid } = await engine.run("INSERT INTO journal (token, src, dst, amount) VALUES (?, ?, ?, ?)", row);
          // 自動で付いた番号は SQLite と違ってよい。流し直すときは、D∞ が付けた番号をそのまま使う。
          record(["INSERT INTO journal (seq, token, src, dst, amount) VALUES (?, ?, ?, ?, ?)", [sqlInt(lastInsertRowid!), ...row]]);
        });
        await pace(rng.int(0, 8));
      }
    }).finally(() => writers--);

  const noter = () =>
    guard("noter", async () => {
      const engine = newEngine();
      for (let k = 0; writing(k, 8); k++) {
        const id = sqlInt(BigInt(rng.int(1, ACCOUNTS + 1)));
        const big = rng.bool(0.2) ? sqlText(String.fromCharCode(97 + rng.int(0, 26)).repeat(BIG + rng.int(0, 500))) : rng.bool(0.3) ? null : sqlText("small" + k);
        await auto(engine, "UPDATE acct SET note = ?, big = ? WHERE id = ?", [sqlText("n" + rng.int(0, 5)), big, id]);
        await pace(rng.int(2, 14));
      }
    }).finally(() => writers--);

  const librarian = () =>
    guard("librarian", async () => {
      const engine = newEngine();
      let next = 1;
      for (let k = 0; writing(k, 8); k++) {
        if (next > 3 && rng.bool(0.25)) await auto(engine, "DELETE FROM docs WHERE rowid = ?", [sqlInt(BigInt(rng.int(1, next)))]);
        else {
          const body = Array.from({ length: rng.int(2, 6) }, () => rng.pick(WORDS)).join(" ");
          await auto(engine, "INSERT INTO docs (rowid, body) VALUES (?, ?)", [sqlInt(BigInt(next++)), sqlText(body)]);
        }
        await pace(rng.int(2, 14));
      }
    }).finally(() => writers--);

  const keeper = () =>
    guard("keeper", async () => {
      const engine = newEngine();
      for (let k = 0; writing(k, 8); k++) {
        const key = sqlText("k" + rng.int(0, 12));
        if (rng.bool(0.2)) await auto(engine, "DELETE FROM kv WHERE k = ?", [key]);
        else await auto(engine, "INSERT INTO kv VALUES (?, ?) ON CONFLICT (k) DO UPDATE SET v = excluded.v", [key, sqlText("v" + k)]);
        await pace(rng.int(2, 14));
      }
    }).finally(() => writers--);

  // 主キーを宣言した rowid の表。どの文も、流し直す SQLite で同じ行になる (自動の rowid の値は違ってよい。答えに出さない)。
  const clerk = () =>
    guard("clerk", async () => {
      const engine = newEngine();
      for (let k = 0; writing(k, 12); k++) {
        const key = [sqlText(rng.pick(CODES)), sqlInt(BigInt(rng.int(0, 8)))];
        const big = rng.bool(0.12);
        const memo = sqlText(big ? String.fromCharCode(97 + rng.int(0, 26)).repeat(BIG + rng.int(0, 300)) : "m" + k);
        const kind = rng.int(0, 8);
        if (kind <= 3) {
          await auto(engine, "INSERT INTO item (code, part, qty, memo) VALUES (?, ?, 1, ?) ON CONFLICT (code, part) DO UPDATE SET qty = qty + 1, memo = excluded.memo", [...key, memo]);
          if (big) stats.big++;
        } else if (kind === 4) {
          // rowid を明示する。行の slot は rowid の下位の桁で決まるので、項目とは別の slot になる。
          await auto(engine, "INSERT OR REPLACE INTO item (rowid, code, part, qty, memo) VALUES (?, ?, ?, 7, ?)", [sqlInt(BigInt(EXPLICIT_ROWID - k * 1_000)), ...key, memo]);
          stats.explicit++;
          if (big) stats.big++;
        } else if (kind <= 6) {
          // 鍵の先頭の列を書き換える。項目は新しい slot へ移り、行は元の slot に残る。行き先に行があれば、置き換える。
          await auto(engine, "UPDATE OR REPLACE item SET code = ? WHERE code = ? AND part = ?", [sqlText(rng.pick(CODES)), ...key]);
          stats.moved++;
        } else await auto(engine, "DELETE FROM item WHERE code = ? AND part = ?", key);
        await pace(rng.int(2, 12));
      }
    }).finally(() => writers--);

  // 一度に外す DDL を、予約の後、決定の前で止める。
  let deciding = 0;
  const txRpc = c.txRpc as { decideCommit: typeof c.txRpc.decideCommit };
  const decideCommit = txRpc.decideCommit;
  txRpc.decideCommit = async (...args) => {
    deciding++;
    await sleep(c.rt, rng.int(0, 60));
    return decideCommit(...args).finally(() => deciding--);
  };
  /** DDL は全キー空間の読取を検証するので、何度か負けたら、書き手に新しい取引の開始だけを控えさせる。 */
  const ddl = async (engine: SqlEngine, sql: string, inTransaction = false) => {
    let attempts = 0;
    try {
      await retry(async () => {
        quiet = ++attempts > 5;
        if (!inTransaction) return engine.run(sql);
        try {
          for (const step of ["BEGIN", sql, "COMMIT"]) await engine.run(step);
        } catch (e) {
          if (engine.inTransaction()) await engine.run("ROLLBACK");
          throw e;
        }
      });
    } finally {
      quiet = false;
    }
  };
  const schemer = () =>
    guard("schemer", async () => {
      const engine = newEngine();
      for (let round = 0; round < 3 || !backupsDone; round++) {
        for (const [name, create] of Object.entries(OPTIONAL_INDEXES)) {
          await sleep(c.rt, rng.int(10, 50));
          await ddl(engine, create);
          stats.indexes++;
          await sleep(c.rt, rng.int(10, 50));
          // 応答を失った DDL の送り直しは、済んでいれば何もしない形にする。
          await ddl(engine, `DROP INDEX IF EXISTS ${name}`, rng.bool(0.5));
          if (rng.bool(0.4)) await ddl(engine, create);
        }
        const scratch: Scratch = { name: "scratch" + round, createdAt: 0 };
        await ddl(engine, `CREATE TABLE IF NOT EXISTS ${scratch.name} (id INTEGER PRIMARY KEY, v TEXT)`);
        scratch.createdAt = c.rt.now();
        scratches.push(scratch);
        for (let i = 1; i <= 6; i++)
          await auto(engine, `INSERT INTO ${scratch.name} VALUES (?, ?)`, [sqlInt(BigInt(i)), sqlText("s" + i)], scratch.name);
        await sleep(c.rt, rng.int(20, 80));
        if (rng.bool(0.7)) {
          scratch.dropStartedAt = c.rt.now();
          await ddl(engine, `DROP TABLE IF EXISTS ${scratch.name}`);
          scratch.droppedAt = c.rt.now();
        }
        stats.scratch++;
      }
    }).finally(() => (ddlDone = true));

  const maintenance = () =>
    guard("maintenance", async () => {
      while (busy()) {
        for (const { regionId } of c.meta.routes()) await c.maintain(regionId, { sst: rng.bool(0.3), retentionMs: RETENTION_MS, pins: pins() });
        await sleep(c.rt, rng.int(5, 20));
      }
    });

  const splitter = () =>
    guard("splitter", async () => {
      for (let attempt = 0; attempt < 120 && (c.meta.routes().length < 7 || !backupsDone); attempt++) {
        await sleep(c.rt, c.meta.routes().length < 5 ? rng.int(5, 30) : rng.int(40, 160));
        const sized = c.meta.routes().map(({ regionId }) => ({ regionId, rows: c.region(regionId).store.exportPage(null, Infinity).latest }));
        sized.sort((a, b) => b.rows.length - a.rows.length);
        const pick = sized[rng.int(0, Math.min(2, sized.length))]!;
        if (pick.rows.length < 4 || c.meta.routes().length >= 12) continue;
        const done = await c
          .splitter()
          .splitRegion(pick.regionId, pick.rows[pick.rows.length >> 1]!.key)
          .then(() => true, (e: unknown) => {
            if (retryable(e)) return false;
            throw e;
          });
        if (done) stats.splits++;
        else await c.splitter().recover();
        stats.maxRegions = Math.max(stats.maxRegions, c.meta.routes().length);
      }
    }).finally(() => (splitDone = true));

  /** 小さい部品と小さい実行に分け、目録・部品・続きの位置の全ての境目を踏ませる。 */
  const driver = (overrides = {}) => c.backup({ partBytes: 2_000, maxTaskR2Ops: 12, pinTtlMs: 2_000, taskTimeoutMs: 1_500 }, overrides);
  const backuper = () =>
    guard("backuper", async () => {
      for (let i = 0; i < (opts.backups ?? 3); i++) {
        await sleep(c.rt, rng.int(60, 220));
        if (rng.bool(0.5)) for (let wait = 0; wait < 2_000 && !deciding; wait++) await sleep(c.rt, 1);
        if (deciding) stats.besideDdl++;
        const id = "b" + i;
        const startedAt = c.rt.now();
        const mode = rng.int(0, 3);
        let info: BackupInfo;
        if (mode === 0) {
          // 進行役が途中の要求で消える。部品は目録に指されないまま残り、同じ id の取り直しが新しい時刻で最初から取る。
          const services = c.backupServices();
          let left = rng.int(1, 6);
          const executor = {
            runBackup: (task: Parameters<typeof services.executor.runBackup>[0]) => (--left > 0 ? services.executor.runBackup(task) : new Promise<never>(() => {})),
            runRestore: services.executor.runRestore,
          };
          const crashed = await Promise.race([driver({ executor }).backup(id).then(() => false), sleep(c.rt, 400).then(() => true)]);
          if (crashed) stats.restarted++;
          info = await retry(() => driver().backup(id));
        } else if (mode === 1) {
          // 同じ id を 2 つの進行役が同時に進める。答えは 1 つでなければならない。
          const [a, b] = await Promise.all([retry(() => driver().backup(id)), retry(() => driver().backup(id))]);
          if (JSON.stringify(a) !== JSON.stringify(b)) violations.push(`backup ${id}: two drivers got two answers`);
          stats.concurrent++;
          info = a;
        } else info = await retry(() => driver().backup(id));
        taken.push({ info, startedAt, endedAt: c.rt.now() });
        stats.backups++;
        stats.parts += info.parts ?? 0;
      }
    }).finally(() => (backupsDone = true));

  const tables = ["acct", "journal", "stats", "kv"];
  /** 全ての表・VIEW・FTS5・索引で引いた答えを SQLite と比べる。 */
  const audit = async (engine: SqlEngine, oracle: SqliteOracle, label: string, scratchTables: readonly string[]) => {
    const check = async (sql: string, params: readonly SqlValue[] = []) => {
      const d = await diff(engine, oracle, sql, params).catch((e: Error) => `${sql}: ${e.name}: ${e.message}`);
      if (d) violations.push(`${label}: ${d}`);
    };
    for (const t of [...tables, ...scratchTables]) await check(`SELECT * FROM ${t} ORDER BY 1`);
    await check("SELECT rowid, body FROM docs ORDER BY rowid");
    for (const w of WORDS) await check(`SELECT rowid FROM docs WHERE docs MATCH '${w}' ORDER BY rowid`);
    await check("SELECT * FROM rich ORDER BY id");
    await check("SELECT type, name, tbl_name FROM sqlite_master WHERE name NOT LIKE 'docs_%' AND name NOT LIKE 'sqlite_%' ORDER BY name");
    // 索引で引く。エントリが欠けていれば行が欠け、余っていれば、消えた行や古い値が出る。
    for (let n = 0; n < 5; n++) await check("SELECT id FROM acct WHERE note = ? ORDER BY id", [sqlText("n" + n)]);
    for (const [balance] of oracle.run("SELECT DISTINCT balance FROM acct").rows) await check("SELECT id FROM acct WHERE balance = ? ORDER BY id", [balance!]);
    await check("SELECT id FROM acct WHERE balance BETWEEN 800 AND 1200 ORDER BY id");
    for (let src = 1; src <= ACCOUNTS; src++) await check("SELECT seq FROM journal WHERE src = ? ORDER BY seq", [sqlInt(BigInt(src))]);
    for (const [token] of oracle.run("SELECT token FROM journal").rows) await check("SELECT seq, amount FROM journal WHERE token = ?", [token!]);
    await check("SELECT k FROM kv WHERE k >= 'k3' ORDER BY k");
    // 宣言した主キーの表: 全部の行、鍵の先頭の列の接頭辞、点、鍵の順の上位、二次索引。
    await check("SELECT * FROM item ORDER BY code, part");
    for (const code of CODES) await check("SELECT part, qty, length(memo) FROM item WHERE code = ? ORDER BY part", [sqlText(code)]);
    await check("SELECT qty FROM item WHERE code = 'c2' AND part = 3");
    await check("SELECT code, part FROM item ORDER BY code DESC, part DESC LIMIT 5");
    await check("SELECT max(code), min(code), count(*) FROM item WHERE code > 'c1'");
    for (const [qty] of oracle.run("SELECT DISTINCT qty FROM item").rows) await check("SELECT code, part FROM item WHERE qty = ? ORDER BY code, part", [qty!]);
  };
  /** どの索引の項目も、行と 1 対 1。SQL の答えではなく、鍵の空間を直接読む。 */
  const physical = (cluster: SimCluster<V2CoprocessorPlan>, label: string) => {
    for (const t of cluster.meta.getCatalog().tablesById.values())
      for (const i of t.indexes) {
        const d = indexDiff(cluster, t.name, i.name);
        if (d.missing || d.orphans) violations.push(`${label}: index ${t.name}.${i.name}: missing=${d.missing} orphans=${d.orphans}`);
      }
  };
  const replay = (oracle: SqliteOracle, upTo: HlcBytes | null, existing: ReadonlySet<string>) => {
    const ordered = commits.filter((x) => !upTo || compareHlc(x.ts, upTo) <= 0).sort((a, b) => compareHlc(a.ts, b.ts));
    for (const { stmts } of ordered) {
      oracle.run("BEGIN");
      for (const [sql, params, table] of stmts) if (!table || existing.has(table)) oracle.run(sql, params);
      oracle.run("COMMIT");
    }
  };
  const newOracle = async (engine: SqlEngine) => {
    const oracle = new SqliteOracle();
    for (const sql of SCHEMA) oracle.run(sql);
    oracle.run(`INSERT INTO acct (id, balance) VALUES ${Array.from({ length: ACCOUNTS }, (_, i) => `(${i + 1}, 1000)`).join(", ")}`);
    oracle.run("INSERT INTO stats VALUES (0, 0, 0), (1, 0, 0), (2, 0, 0), (3, 0, 0)");
    // 途中で変わるもの (索引と、作っては落とす表) は、比べる相手のカタログに合わせる。
    const names = new Set((await engine.run("SELECT name FROM sqlite_master")).rows.map((r) => (r[0] as { value: string }).value));
    for (const [name, create] of Object.entries(OPTIONAL_INDEXES)) if (names.has(name)) oracle.run(create);
    const existing = new Set(scratches.map((s) => s.name).filter((name) => names.has(name)));
    for (const name of existing) oracle.run(`CREATE TABLE ${name} (id INTEGER PRIMARY KEY, v TEXT)`);
    return { oracle, existing };
  };

  try {
    const admin = newEngine();
    await c.run((async () => {
      for (const sql of SCHEMA) await admin.run(sql);
      await admin.run(`INSERT INTO acct (id, balance) VALUES ${Array.from({ length: ACCOUNTS }, (_, i) => `(${i + 1}, 1000)`).join(", ")}`);
      await admin.run("INSERT INTO stats VALUES (0, 0, 0), (1, 0, 0), (2, 0, 0), (3, 0, 0)");
    })());

    await c.run(Promise.all([
      ...Array.from({ length: SESSIONS }, (_, s) => transfer(s)),
      noter(), librarian(), keeper(), clerk(), schemer(), maintenance(), splitter(), backuper(),
    ]));
    await c.run(c.splitter().recover());
    await c.rt.drain();

    // 元のクラスタの最後の状態。復元の後にもう一度比べる。
    const whole = await newOracle(admin);
    replay(whole.oracle, null, whole.existing);
    await c.run(audit(admin, whole.oracle, "source", [...whole.existing]));
    physical(c, "source");
    const placed = keyPlacement(c, "item");
    Object.assign(stats, { apart: placed.apart, midSlot: placed.midSlot });
    const stored = () => [...c.backups.objects].map(([key, data]) => `${key}:${data.length}`).sort().join("\n");
    const before = stored();

    for (const { info, startedAt, endedAt } of taken) {
      const pinTs = hexToBytes(info.pinTs!) as HlcBytes;
      for (const x of commits)
        if (x.ackedAt < startedAt && compareHlc(x.ts, pinTs) > 0) violations.push(`${info.id}: a commit acknowledged before the backup is after its time`);
      const regions = rng.int(1, 6);
      const target = new SimCluster<V2CoprocessorPlan>({
        seed: seed * 31 + taken.length,
        regions: 1,
        backups: c.backups,
        prefix: "restored-" + info.id,
        maxDelayMs: 3,
        dropRate: 0.05,
        restartRate: 0.01,
        maxBatchRows: 5,
        catalogLeaseMs: 60,
        coprocessorRunner: runV2Coprocessor,
        faults: opts.faults,
      });
      try {
        await target.run(sleep(target.rt, c.rt.now() + 1_000));
        await target.run(target.restorer({ taskParts: 3 }).restore(info.id, { regions }));
        const engine = newEngine(target);
        const label = `${info.id} into ${target.meta.routes().length} regions`;
        const { oracle, existing } = await target.run(newOracle(engine));
        try {
          for (const s of scratches) {
            const has = existing.has(s.name);
            if (!has && s.createdAt < startedAt && (s.dropStartedAt === undefined || s.dropStartedAt > endedAt)) violations.push(`${label}: table ${s.name} is missing`);
            if (has && s.droppedAt !== undefined && s.droppedAt < startedAt) violations.push(`${label}: dropped table ${s.name} came back`);
          }
          replay(oracle, pinTs, existing);
          await target.run(audit(engine, oracle, label, [...existing]));
          physical(target, label);

          // 戻したデータベースに書く。新しい確定は戻した行を上書きし、自動の番号は、戻した行とも消した行とも重ならない。
          const maxSeq = int(oracle.run("SELECT ifnull(max(seq), 0) FROM journal").rows[0]![0]);
          await target.run((async () => {
            const both = async (sql: string, params: readonly SqlValue[] = []) => {
              oracle.run(sql, params);
              await engine.run(sql, params);
            };
            await both("UPDATE acct SET balance = balance + 7, note = 'after', big = ? WHERE id IN (1, 2, 3)", [sqlText("z".repeat(BIG))]);
            await both("DELETE FROM acct WHERE id = 4");
            await both("INSERT INTO docs (rowid, body) VALUES (100000, 'omega after restore')");
            await both("INSERT INTO kv VALUES ('k1', 'after') ON CONFLICT (k) DO UPDATE SET v = excluded.v");
            const row = [sqlText("after"), sqlInt(1n), sqlInt(2n), sqlInt(5n)];
            const { lastInsertRowid } = await engine.run("INSERT INTO journal (token, src, dst, amount) VALUES (?, ?, ?, ?)", row);
            if (lastInsertRowid! <= maxSeq) violations.push(`${label}: AUTOINCREMENT handed out ${lastInsertRowid}, at most ${maxSeq} was in use`);
            oracle.run("INSERT INTO journal (seq, token, src, dst, amount) VALUES (?, ?, ?, ?, ?)", [sqlInt(lastInsertRowid!), ...row]);
            // 宣言した主キーの表の自動の rowid は、戻した行のどれよりも後 (採番の位置も戻っている)。
            const maxRowid = int((await engine.run("SELECT ifnull(max(rowid), 0) FROM item")).rows[0]![0]);
            await both("UPDATE OR REPLACE item SET code = 'after' WHERE code = 'c3'");
            await both("DELETE FROM item WHERE code = 'c4' AND part < 4");
            const added = await engine.run("INSERT INTO item (code, part, qty, memo) VALUES ('after', 100, 1, ?)", [sqlText("y".repeat(BIG))]);
            oracle.run("INSERT INTO item (code, part, qty, memo) VALUES ('after', 100, 1, ?)", [sqlText("y".repeat(BIG))]);
            if (added.lastInsertRowid! <= maxRowid) violations.push(`${label}: item got rowid ${added.lastInsertRowid}, at most ${maxRowid} was in use`);
          })());
          await target.run(audit(engine, oracle, label + " after writes", [...existing]));
          physical(target, label + " after writes");
        } finally {
          oracle.close();
        }
      } catch (e) {
        violations.push(`${info.id}: restore failed: ${(e as Error).name}: ${(e as Error).message}`);
      } finally {
        target.close();
      }
    }

    // 復元は、元のクラスタにも、バックアップにも触れない。
    if (stored() !== before) violations.push("a restore changed the stored backups");
    await c.run(audit(admin, whole.oracle, "source after restores", [...whole.existing]));
    whole.oracle.close();
    return { violations, stats, trace: c.trace, taken: taken.map((t) => t.info) };
  } finally {
    c.close();
  }
}

describe("書込・Split・オンライン DDL・DROP TABLE・再起動・応答喪失の中のバックアップと、別のクラスタへの復元", () => {
  it.each(SEEDS)("seed %i: 戻した表・索引・FTS5・VIEW が、T までの確定を流し直した SQLite と一致する", async (seed) => {
    const { violations, stats } = await chaos(seed);
    if (process.env.BACKUP_STATS) console.log(seed, JSON.stringify(stats));
    expect(violations).toEqual([]);
    expect(stats.backups).toBe(3);
    expect(stats.splits).toBeGreaterThanOrEqual(3);
    expect(stats.indexes).toBeGreaterThanOrEqual(4);
    expect(stats.commits).toBeGreaterThan(60);
    // 宣言した主キーの表: rowid を明示した行、鍵の先頭の列を書き換えた行、TOAST の行が流れている。
    expectRareScenes("BACKUP_SEEDS", () => {
      for (const what of ["explicit", "moved", "big"] as const) expect(stats[what], what).toBeGreaterThan(0);
    });
  }, 240_000);
});

// 故障スイッチを入れると、同じ検査が違反を出す。どの種で出るかは決まっているので、最初に出た種で止める。
// 残りのスイッチ (採番を先に読む、カタログを後で読む、版を確かめない、など) は、決まった境目への割り込みが要るので、
// q12-backup-restore-replays.test.ts の再生で確かめる。ownClockOnly も再生だけにした。確定を見ていない Worker が進行役になり、かつ
// 時計の遅れた Region を起点にしたときだけ現れ、文の往復が減ってからは 36 個の seed のうち 2 個でしか出ない。
const CONTROLS = (process.env.BACKUP_FAULTS?.split(",") ?? [
  "pinIgnoresIntent",
  "pinIgnoresDdlFence",
  "writeOnlyIndexAsPublic",
  "unscopedPartPath",
  "unconditionalManifest",
  "restoreDropsCounter",
  "routesBeforeHydration",
]) as (keyof Faults)[];
describe("陰性対照: 故障スイッチを入れると、受け入れ試験が違反を出す", () => {
  it.each(CONTROLS)("%s", async (fault) => {
    let caught: number | undefined;
    for (let seed = 1; seed <= 12 && caught === undefined; seed++) {
      const { violations } = await chaos(seed, { faults: { [fault]: true } });
      if (violations.length) {
        caught = seed;
        if (process.env.BACKUP_STATS) console.log(fault, "seed", seed, violations.length, violations[0]!.slice(0, 300));
      }
    }
    expect(caught).toBeDefined();
  }, 240_000);

  it("keyEntryDeleteLost: 宣言した主キーの余った項目を、鍵の空間を直接読む照合が、元のクラスタでも戻したクラスタでも見つける", async () => {
    const { violations } = await chaos(1, { faults: { keyEntryDeleteLost: true } });
    const orphans = (where: RegExp) => violations.some((v) => where.test(v) && /index item\.sqlite_autoindex_item_1: missing=\d+ orphans=[1-9]/.test(v));
    expect(orphans(/^source: /)).toBe(true);
    expect(orphans(/^b\d+ into \d+ regions: /)).toBe(true);
  }, 240_000);
});
