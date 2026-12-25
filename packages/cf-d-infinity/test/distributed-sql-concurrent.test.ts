// 分散 SQL の決定的な並行オラクル (Phase 1 結合)。
//
// 4 Region の `SimCluster` (`VirtualRuntime`・時計ずれ・RPC 遅延/並べ替え/重複/応答喪失・RegionDO 再起動・
// TxDO 再起動) の上で、複数の `SqlEngine` セッションが対話的な取引を同時に流す。
// 1. 送金 + 残高監視: 総額 32,000・件数 32 が全ての読取で厳密に保たれ、最終残高が確定した送金台帳と一致する。
// 2. SQL の write skew (当番医)・空区間ファントム (二重予約)・SAVEPOINT をまたぐ write skew を許さない。
// 3. 異なる Region の行から同じ `u/` キーを奪い合う UNIQUE 競合・複数 NULL・ON CONFLICT DO UPDATE の計数。
// 4. 同じ seed は確定/競合の順序・RPC 履歴・最終状態まで同じになる。
//
// 各シナリオは違反を例外ではなく `violations` に集める。既存の故障スイッチを入れると違反が出ること
// (陰性対照) を同じ検査器で確かめ、検査器が実際に欠陥を捕まえられることを示す (規則 2)。
// seed は `CONC_SEEDS=1,2,...` で差し替えられる。

import { describe, expect, it } from "vitest";
import {
  compareBytes,
  encodeDataRowKey,
  encodeUniqueIndexPrefix,
  prefixEnd,
  hashSlotOf,
} from "../src/codec/key";
import { decodeRow } from "../src/codec/row";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { ConflictError, ConstraintError, StaleSchemaError } from "../src/errors";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

type Cluster = SimCluster<V2CoprocessorPlan>;
const REGIONS = ["r0", "r1", "r2", "r3"];
const SEEDS = process.env.CONC_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];

// 既定では最初に作る表 (tableId 1) を r0..r3 の 4 Region に分ける。表ごとの全キーは連続区間に収まる (軸 B) ので、
// 他の表も複数 Region にまたがらせたい場面は splitTables で表を足す (追加の Region は r4 以降になる)。
function makeCluster(seed: number, faults?: Faults, splitTables?: readonly number[]): Cluster {
  return new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 4,
    ...(splitTables ? { splitTables } : {}),
    skewMs: [160, -80, 40, -120],
    maxDelayMs: 5,
    duplicateRate: 0.1,
    dropRate: 0.15,
    restartRate: 0.02,
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 3,
    ...(faults ? { faults } : {}),
  });
}

const int = (v: SqlValue): bigint => {
  if (v === null || v.tag !== "int") throw new Error("expected integer, got " + JSON.stringify(v));
  return v.value;
};

function regionOfIntPk(c: Cluster, table: string, id: bigint): string {
  const t = c.meta.getCatalog().tablesByFoldedName.get(table)!;
  const v = sqlInt(id);
  const key = encodeDataRowKey(t.tableId, hashSlotOf(v), [v]);
  return c.meta
    .routes()
    .find((r) => compareBytes(key, r.span.startKey) >= 0 && compareBytes(key, r.span.endKey) < 0)!.regionId;
}

/** 各 Region に置かれる整数主キーを `perRegion` 個ずつ選ぶ。 */
function idsByRegion(c: Cluster, table: string, perRegion: number, from = 1n): Map<string, bigint[]> {
  const out = new Map(REGIONS.map((r) => [r, [] as bigint[]]));
  for (let id = from; [...out.values()].some((l) => l.length < perRegion); id++) {
    const list = out.get(regionOfIntPk(c, table, id))!;
    if (list.length < perRegion) list.push(id);
  }
  return out;
}

interface Ctx {
  readonly c: Cluster;
  readonly rng: SeededRng;
  readonly log: string[];
  readonly violations: string[];
  readonly stats: Record<string, number>;
}

function newCtx(seed: number, faults?: Faults, splitTables?: readonly number[]): Ctx {
  return {
    c: makeCluster(seed, faults, splitTables),
    rng: new SeededRng(seed * 7919 + 17),
    log: [],
    violations: [],
    stats: {},
  };
}
const bump = (ctx: Ctx, k: string, n = 1) => (ctx.stats[k] = (ctx.stats[k] ?? 0) + n);

type TxnOutcome = "committed" | "skipped" | "constraint" | "gave-up";

/**
 * 明示取引を ConflictError のときだけ再試行する。ConstraintError は `allowConstraint` のときだけ正当な終端とする。
 * それ以外の誤りは呼び出し側 (セッション) へ投げる。
 */
async function retryTxn(
  ctx: Ctx,
  engine: SqlEngine,
  label: string,
  body: () => Promise<"commit" | "skip">,
  opts: { allowConstraint?: boolean; maxAttempts?: number } = {},
): Promise<TxnOutcome> {
  const max = opts.maxAttempts ?? 30;
  for (let attempt = 0; attempt < max; attempt++) {
    try {
      await engine.run("BEGIN");
      const decision = await body();
      await engine.run(decision === "commit" ? "COMMIT" : "ROLLBACK");
      ctx.log.push(`${label} ${decision === "commit" ? "commit" : "skip"} #${attempt}`);
      bump(ctx, decision === "commit" ? "commits" : "skips");
      return decision === "commit" ? "committed" : "skipped";
    } catch (e) {
      // 文の途中で失敗したら取引を閉じる。COMMIT の失敗後は自動ロールバック済み (定型 ROLLBACK も受理される)。
      if (engine.inTransaction()) await engine.run("ROLLBACK");
      if (e instanceof ConflictError) {
        ctx.log.push(`${label} conflict #${attempt} ${(e as Error).message}`);
        bump(ctx, "conflicts");
        await sleep(ctx.c.rt, ctx.rng.int(1, 6 + attempt * 3));
        continue;
      }
      if (e instanceof ConstraintError && opts.allowConstraint) {
        ctx.log.push(`${label} constraint #${attempt}`);
        bump(ctx, "constraints");
        return "constraint";
      }
      throw e;
    }
  }
  ctx.log.push(`${label} gave-up`);
  bump(ctx, "gaveUp");
  return "gave-up";
}

/** autocommit 文を ConflictError のときだけ再試行する (読取専用文も書込中の intent に阻まれ得る)。 */
async function retryAuto(ctx: Ctx, engine: SqlEngine, sql: string, params: SqlValue[] = []) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await engine.run(sql, params);
    } catch (e) {
      if (!(e instanceof ConflictError) || attempt >= 50) throw e;
      bump(ctx, "autoConflicts");
      await sleep(ctx.c.rt, ctx.rng.int(1, 8));
    }
  }
}

const show = (v: unknown) => JSON.stringify(v, (_, x) => (typeof x === "bigint" ? `${x}` : x));

/** 索引経路と全表走査経路 (最適化なし) の両方で同じ文を流し、計画が実際に別経路であることも確かめる。 */
async function indexVsScan(ctx: Ctx, sql: string, params: SqlValue[], indexName: string) {
  const indexed = new SqlEngine(ctx.c.newClient());
  const scan = new SqlEngine(ctx.c.newClient(), { disableOptimizations: true });
  const [pi, ps] = [(await indexed.explain(sql, params)).physical, (await scan.explain(sql, params)).physical];
  if (!pi.includes(`idx:${indexName}`) || ps.includes("idx:") || !ps.includes("TableScan("))
    ctx.violations.push(`計画が索引/全走査に分かれていない: ${pi} / ${ps}`);
  const a = (await ctx.c.run(retryAuto(ctx, indexed, sql, params))).rows;
  const b = (await ctx.c.run(retryAuto(ctx, scan, sql, params))).rows;
  if (show(a) !== show(b)) ctx.violations.push(`索引と全走査の不一致 ${sql}: ${show(a)} / ${show(b)}`);
  return b;
}

/** セッションの予期しない例外を違反として記録する (陰性対照で故障が例外として現れても集計を続ける)。 */
async function session(ctx: Ctx, name: string, fn: () => Promise<void>) {
  try {
    await fn();
  } catch (e) {
    ctx.violations.push(`${name}: unexpected ${(e as Error).name}: ${(e as Error).message}`);
  }
}

/** done() が真になるまで定期的に TxDO を再起動する。 */
async function txRestarter(ctx: Ctx, done: () => boolean, everyMs = 23) {
  while (!done()) {
    await sleep(ctx.c.rt, everyMs + ctx.rng.int(0, 10));
    if (!done()) await ctx.c.restartTx();
  }
}

function faultCoverage(ctx: Ctx) {
  const t = ctx.c.trace;
  return {
    prepare2pc: t.some((s) => s.includes(" prepare2pc ")),
    commit1pc: t.some((s) => s.includes(" commit1pc ")),
    lost: t.some((s) => s.startsWith("lost ")),
    duplicate: t.some((s) => s.startsWith("duplicate ")),
    restartRegion: t.some((s) => s.startsWith("restart r")),
    restartTx: t.some((s) => s.startsWith("restart tx")),
  };
}

async function finish(ctx: Ctx, admin: SqlEngine) {
  await ctx.c.rt.drain();
  await ctx.c.run(ctx.c.restartTx()); // 残った決定を全て配り終える
  for (const r of ctx.c.regionIds()) if (ctx.c.region(r).hasIntents()) ctx.violations.push(`${r} に intent が残った`);
  return admin;
}

// ---------------------------------------------------------------------------
// Acid 1: 送金 + 連続残高監視
// ---------------------------------------------------------------------------

const ACCOUNTS = 32;
const INITIAL = 1000n;
/** 4 Region に 1 つずつ置かれる口座 (seed に依らず静的分割で決まる)。 */
let HOT_ACCOUNTS: number[] = [];

async function bankScenario(seed: number, faults?: Faults, opts: { sessions?: number; transfers?: number } = {}) {
  const ctx = newCtx(seed, faults);
  const { c } = ctx;
  const admin = new SqlEngine(c.newClient());
  const ledger = new Map<bigint, bigint>();
  let watcherReads = 0;
  try {
    await c.run(
      (async () => {
        await admin.run("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)");
        const rows = Array.from({ length: ACCOUNTS }, (_, i) => `(${i + 1}, ${INITIAL})`).join(", ");
        await admin.run(`INSERT INTO accounts (id, balance) VALUES ${rows}`);
      })(),
    );
    for (let id = 1n; id <= BigInt(ACCOUNTS); id++) ledger.set(id, INITIAL);
    const placed = new Set([...ledger.keys()].map((id) => regionOfIntPk(c, "accounts", id)));
    HOT_ACCOUNTS = REGIONS.map((r) => Number([...ledger.keys()].find((id) => regionOfIntPk(c, "accounts", id) === r)!));
    if (placed.size !== 4) ctx.violations.push(`口座が 4 Region に散っていない: ${[...placed]}`);

    // 監視者の合計は Coprocessor 部分集約 → 最終集約の 2 段で押し下げられる。
    const plan = (await admin.explain("SELECT SUM(balance), COUNT(*) FROM accounts")).physical;
    if (!/CoprocessorScan\(tbl:accounts->partialAgg/.test(plan) || !plan.includes("HashAgg(mode=final"))
      ctx.violations.push("watcher SUM is not a 2-phase pushdown: " + plan);

    let running = 0;
    const sessions = opts.sessions ?? 6,
      transfers = opts.transfers ?? 8;
    const transfer = (s: number) =>
      session(ctx, `transfer${s}`, async () => {
        const engine = new SqlEngine(c.newClient());
        for (let k = 0; k < transfers; k++) {
          // 半分は 4 つの「人気口座」(別 Region) に偏らせて競合を増やす。
          const pick = () => BigInt(ctx.rng.bool(0.5) ? HOT_ACCOUNTS[ctx.rng.int(0, 4)]! : ctx.rng.int(1, ACCOUNTS + 1));
          const from = pick();
          let to = pick();
          while (to === from) to = BigInt(ctx.rng.int(1, ACCOUNTS + 1));
          const amount = BigInt(ctx.rng.int(1, 300));
          const outcome = await retryTxn(ctx, engine, `t${s}.${k} ${from}->${to} ${amount}`, async () => {
            const a = int((await engine.run("SELECT balance FROM accounts WHERE id = ?", [sqlInt(from)])).rows[0]![0]!);
            const b = int((await engine.run("SELECT balance FROM accounts WHERE id = ?", [sqlInt(to)])).rows[0]![0]!);
            if (a < amount) return "skip";
            // 読んだ値から絶対値を書く (直列化可能でなければ失われた更新として現れる)。
            await engine.run("UPDATE accounts SET balance = ? WHERE id = ?", [sqlInt(a - amount), sqlInt(from)]);
            await engine.run("UPDATE accounts SET balance = ? WHERE id = ?", [sqlInt(b + amount), sqlInt(to)]);
            return "commit";
          });
          if (outcome === "committed") {
            ledger.set(from, ledger.get(from)! - amount);
            ledger.set(to, ledger.get(to)! + amount);
          }
        }
      }).finally(() => running--);

    const watcher = () =>
      session(ctx, "watcher", async () => {
        const engine = new SqlEngine(c.newClient());
        for (let n = 0; running > 0; n++) {
          // 押し下げ 2 段集約 (Coprocessor 部分集約 → 最終集約) と、全行走査の合計を交互に見る。
          const sql =
            n % 2 === 0 ? "SELECT SUM(balance), COUNT(*) FROM accounts" : "SELECT id, balance FROM accounts";
          try {
            const res = await engine.run(sql);
            const [sum, count] =
              n % 2 === 0
                ? [int(res.rows[0]![0]!), int(res.rows[0]![1]!)]
                : [res.rows.reduce((acc, r) => acc + int(r[1]!), 0n), BigInt(res.rows.length)];
            watcherReads++;
            if (sum !== BigInt(ACCOUNTS) * INITIAL || count !== BigInt(ACCOUNTS))
              ctx.violations.push(`watcher read #${n}: sum=${sum} count=${count}`);
          } catch (e) {
            if (!(e instanceof ConflictError)) throw e;
            bump(ctx, "watcherBlocked");
          }
          await sleep(c.rt, ctx.rng.int(0, 4));
        }
      });

    running = sessions;
    await c.run(
      Promise.all([
        ...Array.from({ length: sessions }, (_, s) => transfer(s)),
        watcher(),
        txRestarter(ctx, () => running === 0),
      ]),
    );
    await finish(ctx, admin);

    const final = (await c.run(retryAuto(ctx, admin, "SELECT id, balance FROM accounts ORDER BY id"))).rows.map(
      (r) => [int(r[0]!), int(r[1]!)] as const,
    );
    const total = await c.run(retryAuto(ctx, admin, "SELECT SUM(balance), COUNT(*) FROM accounts"));
    if (int(total.rows[0]![0]!) !== BigInt(ACCOUNTS) * INITIAL || int(total.rows[0]![1]!) !== BigInt(ACCOUNTS))
      ctx.violations.push(`final total ${total.rows[0]}`);
    for (const [id, bal] of final)
      if (ledger.get(id) !== bal) ctx.violations.push(`account ${id}: db=${bal} ledger=${ledger.get(id)}`);
    if (final.length !== ACCOUNTS) ctx.violations.push(`final rows ${final.length}`);
    return {
      violations: ctx.violations,
      log: ctx.log,
      trace: [...c.trace],
      final: final.map(([id, b]) => `${id}=${b}`),
      stats: { ...ctx.stats, watcherReads } as Record<string, number>,
      coverage: faultCoverage(ctx),
      pushdown: REGIONS.map((r) => c.trace.filter((t) => t.endsWith(` ${r} execCoprocessor `)).length),
    };
  } finally {
    c.close();
  }
}

// ---------------------------------------------------------------------------
// Acid 2: write skew (当番医)・SAVEPOINT 付き write skew・空区間ファントム (二重予約)
// ---------------------------------------------------------------------------

async function skewScenario(seed: number, faults?: Faults) {
  // doctors (表 1) に加え、予約の空区間ファントムを競う res_scan (表 3)・res_idx (表 4) も 4 Region ずつに分け、
  // 全表走査の読取と挿入が Region を跨ぐ (2PC) ようにする。
  const ctx = newCtx(seed, faults, [1, 3, 4]);
  const { c } = ctx;
  const admin = new SqlEngine(c.newClient());
  const SHIFTS = 8,
    ROOMS = 6,
    RACERS = 3;
  try {
    await c.run(
      (async () => {
        await admin.run("CREATE TABLE doctors (id INTEGER PRIMARY KEY, shift INTEGER NOT NULL, on_call INTEGER NOT NULL)");
        await admin.run("CREATE TABLE audit (id INTEGER PRIMARY KEY, note TEXT)");
        await admin.run("CREATE TABLE res_scan (id INTEGER PRIMARY KEY, room INTEGER, day INTEGER, who TEXT)");
        await admin.run("CREATE TABLE res_idx (id INTEGER PRIMARY KEY, room INTEGER, day INTEGER, who TEXT)");
        await admin.run("CREATE INDEX res_idx_rd ON res_idx (room, day)");
      })(),
    );
    // 各シフトの 2 人を別 Region に置く (読取は全 Region、書込は各自の Region)。
    const byRegion = idsByRegion(c, "doctors", SHIFTS);
    const pairs: [bigint, bigint][] = [];
    for (let s = 0; s < SHIFTS; s++) {
      const ra = REGIONS[s % 4]!,
        rb = REGIONS[(s + 1 + (s >> 2)) % 4]!;
      pairs.push([byRegion.get(ra)![s]!, byRegion.get(rb)![(s + SHIFTS - 1) % SHIFTS]!]);
    }
    if (new Set(pairs.flat()).size !== SHIFTS * 2) throw new Error("doctor ids overlap");
    await c.run(
      admin.run(
        `INSERT INTO doctors VALUES ${pairs.map(([a, b], s) => `(${a}, ${s}, 1), (${b}, ${s}, 1)`).join(", ")}`,
      ),
    );

    // 同じシフトの 2 人は同時に始め (同時に判断させるため)、シフトどうしは時間をずらす (表全体の読取が互いに競合しないように)。
    const offCall = (s: number, who: bigint, variant: number) =>
      session(ctx, `doctor${who}`, async () => {
        const engine = new SqlEngine(c.newClient());
        await sleep(c.rt, s * 40);
        await retryTxn(ctx, engine, `shift${s} doctor${who} v${variant}`, async () => {
          const count = async () =>
            int((await engine.run("SELECT COUNT(*) FROM doctors WHERE shift = ? AND on_call = 1", [sqlInt(BigInt(s))])).rows[0]![0]!);
          let n: bigint;
          if (variant === 0) {
            n = await count();
          } else if (variant === 1) {
            // 読んだ後に SAVEPOINT を切り、無関係な書込を巻き戻してから更新する。
            n = await count();
            await engine.run("SAVEPOINT s1");
            await engine.run("INSERT INTO audit (note) VALUES (?)", [sqlText(`try ${who}`)]);
            await engine.run("ROLLBACK TO s1");
          } else {
            // 判断の根拠となる読取そのものを巻き戻した SAVEPOINT の内側で行う。ReadSpan は残らねばならない。
            await engine.run("SAVEPOINT s1");
            n = await count();
            await engine.run("INSERT INTO audit (note) VALUES (?)", [sqlText(`try ${who}`)]);
            await engine.run("ROLLBACK TO s1");
            await engine.run("RELEASE s1");
          }
          if (n < 2n) return "skip";
          await engine.run("UPDATE doctors SET on_call = 0 WHERE id = ?", [sqlInt(who)]);
          if (variant === 2) {
            // 別表 (audit) にも同時に書いて Multi-Writer 2PC 経路の Read-Intent (noReadIntent 陰性対照) も踏む。
            await engine.run("INSERT INTO audit (note) VALUES (?)", [sqlText(`off ${who}`)]);
          }
          return "commit";
        });
      });

    const book = (table: string, room: number, day: number, who: string) =>
      session(ctx, `book ${table} ${who}`, async () => {
        const engine = new SqlEngine(c.newClient());
        await sleep(c.rt, (room >> 1) * 30);
        await retryTxn(ctx, engine, `${table} ${room}/${day} ${who}`, async () => {
          const n = int(
            (await engine.run(`SELECT COUNT(*) FROM ${table} WHERE room = ? AND day = ?`, [sqlInt(BigInt(room)), sqlInt(BigInt(day))])).rows[0]![0]!,
          );
          if (n !== 0n) return "skip";
          await engine.run(`INSERT INTO ${table} (room, day, who) VALUES (?, ?, ?)`, [sqlInt(BigInt(room)), sqlInt(BigInt(day)), sqlText(who)]);
          return "commit";
        });
      });

    let done = false;
    const work = async () => {
      const tasks: Promise<void>[] = [];
      pairs.forEach(([a, b], s) => tasks.push(offCall(s, a, s % 3), offCall(s, b, (s + 1) % 3)));
      for (const table of ["res_scan", "res_idx"])
        for (let room = 0; room < ROOMS; room++)
          for (let k = 0; k < RACERS; k++) tasks.push(book(table, room, room % 2, `${table[4]}${room}.${k}`));
      await Promise.all(tasks);
      done = true;
    };
    await c.run(Promise.all([work(), txRestarter(ctx, () => done)]));
    await finish(ctx, admin);

    const onCall = (await c.run(retryAuto(ctx, admin, "SELECT shift, SUM(on_call) FROM doctors GROUP BY shift ORDER BY shift"))).rows;
    for (const [shift, n] of onCall) if (int(n!) < 1n) ctx.violations.push(`shift ${int(shift!)} has nobody on call`);
    if (onCall.length !== SHIFTS) ctx.violations.push("shift rows " + onCall.length);
    const offCount = (await c.run(retryAuto(ctx, admin, "SELECT COUNT(*) FROM doctors WHERE on_call = 0"))).rows[0]![0]!;
    const audits = (await c.run(retryAuto(ctx, admin, "SELECT COUNT(*) FROM audit WHERE note LIKE 'try %'"))).rows[0]![0]!;
    if (int(audits) !== 0n) ctx.violations.push("rolled-back audit rows survived: " + int(audits));
    const bookings: string[] = [];
    for (const table of ["res_scan", "res_idx"]) {
      const rows = (await c.run(retryAuto(ctx, admin, `SELECT room, day, COUNT(*) FROM ${table} GROUP BY room, day ORDER BY room, day`))).rows;
      for (const [room, day, n] of rows)
        if (int(n!) > 1n) ctx.violations.push(`${table} double booking room ${int(room!)} day ${int(day!)} x${int(n!)}`);
      if (rows.length !== ROOMS) ctx.violations.push(`${table} booked rooms ${rows.length}`);
      bookings.push(...(await c.run(retryAuto(ctx, admin, `SELECT room, who FROM ${table} ORDER BY room`))).rows.map((r) => `${table}:${int(r[0]!)}=${(r[1] as { value: string }).value}`));
    }
    return {
      violations: ctx.violations,
      log: ctx.log,
      stats: { ...ctx.stats, offCall: Number(int(offCount)) },
      bookings,
      coverage: faultCoverage(ctx),
    };
  } finally {
    c.close();
  }
}

// ---------------------------------------------------------------------------
// Acid 3: Region をまたぐ UNIQUE 競合・複数 NULL・ON CONFLICT DO UPDATE
// ---------------------------------------------------------------------------

async function uniqueScenario(seed: number, faults?: Faults) {
  const ctx = newCtx(seed, faults);
  const { c } = ctx;
  const admin = new SqlEngine(c.newClient());
  const EMAILS = 5,
    RACERS = 4,
    NULLS = 6,
    HOT = 3,
    UPSERTERS = 4;
  const upserted = new Map<string, number>();
  try {
    await c.run(admin.run("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, n INTEGER NOT NULL DEFAULT 0)"));
    // 同じ email を奪い合う行の主キーは、それぞれ異なる Region (`u/` キーは最後の Region) に置く。
    const byRegion = idsByRegion(c, "users", EMAILS + NULLS + HOT * UPSERTERS * 4, 1000n);
    const nextId = (() => {
      const cursor = new Map(REGIONS.map((r) => [r, 0]));
      return (region: string) => {
        const i = cursor.get(region)!;
        cursor.set(region, i + 1);
        return byRegion.get(region)![i]!;
      };
    })();

    const winners = new Map<string, bigint[]>();
    const racer = (email: string, id: bigint) =>
      session(ctx, `racer ${email} ${id}`, async () => {
        const engine = new SqlEngine(c.newClient());
        await sleep(c.rt, ctx.rng.int(0, 3));
        const outcome = await retryTxn(
          ctx,
          engine,
          `insert ${email} id${id}`,
          async () => {
            await engine.run("INSERT INTO users (id, email) VALUES (?, ?)", [sqlInt(id), sqlText(email)]);
            return "commit";
          },
          { allowConstraint: true },
        );
        if (outcome === "committed") winners.set(email, [...(winners.get(email) ?? []), id]);
        if (outcome === "gave-up") ctx.violations.push(`racer ${email} ${id} gave up`);
      });
    const nullInserter = (id: bigint) =>
      session(ctx, `null ${id}`, async () => {
        const engine = new SqlEngine(c.newClient());
        const outcome = await retryTxn(ctx, engine, `insert NULL id${id}`, async () => {
          await engine.run("INSERT INTO users (id, email) VALUES (?, NULL)", [sqlInt(id)]);
          return "commit";
        });
        if (outcome !== "committed") ctx.violations.push(`NULL email insert ${id}: ${outcome}`);
      });
    const upserter = (email: string, u: number) =>
      session(ctx, `upsert ${email} ${u}`, async () => {
        const engine = new SqlEngine(c.newClient());
        for (let k = 0; k < 2; k++) {
          const id = nextId(REGIONS[(u + k) % 4]!); // 試行ごとに未使用の主キー (異なる Region)
          const outcome = await retryTxn(ctx, engine, `upsert ${email} u${u}.${k} id${id}`, async () => {
            await engine.run(
              "INSERT INTO users (id, email, n) VALUES (?, ?, 1) ON CONFLICT(email) DO UPDATE SET n = n + 1",
              [sqlInt(id), sqlText(email)],
            );
            return "commit";
          });
          if (outcome === "committed") upserted.set(email, (upserted.get(email) ?? 0) + 1);
          else ctx.violations.push(`upsert ${email} ${outcome}`);
        }
      });

    const tasks: Promise<void>[] = [];
    for (let e = 0; e < EMAILS; e++)
      for (let k = 0; k < RACERS; k++) tasks.push(racer(`user${e}@x`, nextId(REGIONS[(e + k) % 4]!)));
    for (let k = 0; k < NULLS; k++) tasks.push(nullInserter(nextId(REGIONS[k % 4]!)));
    for (let h = 0; h < HOT; h++) for (let u = 0; u < UPSERTERS; u++) tasks.push(upserter(`hot${h}@x`, u));
    let done = false;
    await c.run(Promise.all([Promise.all(tasks).then(() => (done = true)), txRestarter(ctx, () => done)]));
    await finish(ctx, admin);

    const dup = (await c.run(retryAuto(ctx, admin, "SELECT email, COUNT(*) FROM users WHERE email IS NOT NULL GROUP BY email HAVING COUNT(*) > 1"))).rows;
    if (dup.length) ctx.violations.push("duplicate emails " + JSON.stringify(dup, (_, v) => (typeof v === "bigint" ? `${v}` : v)));
    for (let e = 0; e < EMAILS; e++) {
      const email = `user${e}@x`;
      const w = winners.get(email) ?? [];
      if (w.length !== 1) ctx.violations.push(`${email} winners ${w}`);
      const rows = await indexVsScan(ctx, "SELECT id FROM users WHERE email = ?", [sqlText(email)], "sqlite_autoindex_users_1");
      if (rows.length !== 1 || int(rows[0]![0]!) !== w[0]) ctx.violations.push(`${email}: ${rows.length} rows, winner ${w[0]}`);
    }
    for (let h = 0; h < HOT; h++) {
      const email = `hot${h}@x`;
      const rows = (await c.run(retryAuto(ctx, admin, "SELECT n FROM users WHERE email = ?", [sqlText(email)]))).rows;
      if (rows.length !== 1 || int(rows[0]![0]!) !== BigInt(upserted.get(email) ?? 0))
        ctx.violations.push(`${email}: n=${rows.map((r) => int(r[0]!))} committed upserts=${upserted.get(email)}`);
    }
    const nulls = int((await c.run(retryAuto(ctx, admin, "SELECT COUNT(*) FROM users WHERE email IS NULL"))).rows[0]![0]!);
    if (nulls !== BigInt(NULLS)) ctx.violations.push(`NULL emails ${nulls}`);

    // `u/` 索引と行の 1 対 1 対応を KV で直接確かめる (NULL を含む行も主キー付きの u/ キーを持つ)。
    const table = c.meta.getCatalog().tablesByFoldedName.get("users")!;
    const index = table.indexes.find((i) => i.kind === "unique")!;
    const prefix = encodeUniqueIndexPrefix(table.tableId, index.indexId);
    const rowsById = new Map(
      (await c.run(retryAuto(ctx, admin, "SELECT id, email FROM users"))).rows.map((r) => [int(r[0]!), r[1]]),
    );
    const entries = await c.run(
      (async () => {
        const tx = await c.newClient().begin({ readOnly: true });
        const out: SqlValue[][] = [];
        for await (const e of tx.scanKv({ startKey: prefix, endKey: prefixEnd(prefix)! })) out.push(decodeRow(e.value));
        await tx.rollback();
        return out;
      })(),
    );
    if (entries.length !== rowsById.size) ctx.violations.push(`u/ entries ${entries.length} vs rows ${rowsById.size}`);
    for (const [email, id] of entries) {
      const row = rowsById.get(int(id!));
      if (row === undefined || JSON.stringify(row) !== JSON.stringify(email))
        ctx.violations.push(`dangling u/ entry for id ${int(id!)}`);
    }
    return {
      violations: ctx.violations,
      log: ctx.log,
      stats: { ...ctx.stats },
      final: [...rowsById].map(([id, e]) => `${id}:${e === null ? "NULL" : (e as { value: string }).value}`).sort(),
      trace: [...c.trace],
      coverage: faultCoverage(ctx),
    };
  } finally {
    c.close();
  }
}

// ---------------------------------------------------------------------------
// DDL epoch 更新と並行する autocommit / 明示取引
// ---------------------------------------------------------------------------

async function ddlScenario(seed: number) {
  const ctx = newCtx(seed);
  const { c } = ctx;
  const admin = new SqlEngine(c.newClient());
  const leaked: string[] = [];
  let inserted = 0;
  try {
    await c.run(
      (async () => {
        await admin.run("CREATE TABLE log (id INTEGER PRIMARY KEY, who TEXT, k INTEGER)");
        await admin.run("CREATE TABLE other (id INTEGER PRIMARY KEY)");
      })(),
    );
    let writing = 0;
    const writer = (w: number) =>
      session(ctx, `writer${w}`, async () => {
        const engine = new SqlEngine(c.newClient());
        for (let k = 0; k < 10; k++) {
          // autocommit: StaleSchemaError は SqlEngine が内部で再試行する契約だが、DDL の公開待ちの間は漏れる既知欠陥
          // (test/open/autocommit-stale-schema-window.test.ts)。ここでは漏れた回数を数え、利用者側の再試行で続ける。
          for (let attempt = 0; ; attempt++) {
            try {
              await engine.run("INSERT INTO log (who, k) VALUES (?, ?)", [sqlText(`w${w}`), sqlInt(BigInt(k))]);
              inserted++;
              ctx.log.push(`w${w}.${k} insert #${attempt}`);
              break;
            } catch (e) {
              if (e instanceof ConflictError && attempt < 30) {
                bump(ctx, "conflicts");
                await sleep(c.rt, ctx.rng.int(1, 6));
                continue;
              }
              if (e instanceof StaleSchemaError && attempt < 30) {
                leaked.push(`w${w}.${k}: ${e.message}`);
                await sleep(c.rt, ctx.rng.int(1, 6));
                continue;
              }
              throw e;
            }
          }
          await sleep(c.rt, ctx.rng.int(0, 4));
        }
      }).finally(() => writing--);
    const ddl = () =>
      session(ctx, "ddl", async () => {
        const engine = new SqlEngine(c.newClient());
        const statements = [
          "ALTER TABLE other ADD COLUMN c1 INTEGER",
          "CREATE INDEX log_who ON log (who, k)",
          "ALTER TABLE log ADD COLUMN extra TEXT DEFAULT 'x'",
          "ALTER TABLE other ADD COLUMN c2 TEXT",
        ];
        for (const sql of statements) {
          for (let attempt = 0; ; attempt++) {
            try {
              await engine.run(sql);
              ctx.log.push(`ddl ok #${attempt}: ${sql}`);
              bump(ctx, "ddl");
              break;
            } catch (e) {
              // DDL は全 Region の柵 (prepare 中の取引があれば ConflictError) で負けることがある。
              if (!(e instanceof ConflictError) || attempt >= 60) throw e;
              bump(ctx, "ddlConflicts");
              await sleep(c.rt, ctx.rng.int(2, 10));
            }
          }
          await sleep(c.rt, ctx.rng.int(3, 12));
        }
      });
    writing = 4;
    await c.run(
      Promise.all([...Array.from({ length: 4 }, (_, w) => writer(w)), ddl(), txRestarter(ctx, () => writing === 0)]),
    );
    await finish(ctx, admin);
    const rows = (await c.run(retryAuto(ctx, admin, "SELECT count(*), count(DISTINCT id), count(extra) FROM log"))).rows[0]!;
    if (int(rows[0]!) !== BigInt(inserted) || int(rows[1]!) !== BigInt(inserted) || int(rows[2]!) !== BigInt(inserted))
      ctx.violations.push(`log rows ${rows.map((v) => (v === null ? "NULL" : int(v)))} inserted ${inserted}`);
    const perWriter = await indexVsScan(ctx, "SELECT who, count(*) FROM log WHERE who >= 'w' GROUP BY who ORDER BY who", [], "log_who");
    if (perWriter.length !== 4) ctx.violations.push("writers " + perWriter.length);
    return { violations: ctx.violations, log: ctx.log, leaked, stats: { ...ctx.stats, inserted } as Record<string, number> };
  } finally {
    c.close();
  }
}

// ---------------------------------------------------------------------------
// 試験
// ---------------------------------------------------------------------------

describe("Acid 1: 6 セッション送金 + 連続残高監視 (4 Region・障害注入)", () => {
  it.each(SEEDS)("seed %i: 全ての読取で総額 32,000・32 件、最終残高は確定台帳と一致", async (seed) => {
    const r = await bankScenario(seed);
    expect(r.violations).toEqual([]);
    expect(r.stats.commits ?? 0, JSON.stringify(r.stats)).toBeGreaterThanOrEqual(12);
    // 監視の読取の数は、行の置き方 (slot の数) で数回ずれる。少なすぎないことだけを見る。
    expect(r.stats.watcherReads).toBeGreaterThanOrEqual(8);
    // 2 段集約が全 Region の Coprocessor へ押し下げられている。
    for (const n of r.pushdown) expect(n).toBeGreaterThan(0);
    if (seed === SEEDS[0]) {
      expect(r.coverage).toEqual({
        prepare2pc: true,
        commit1pc: true,
        lost: true,
        duplicate: true,
        restartRegion: true,
        restartTx: true,
      });
    }
  });

  it("陰性対照: intent を読み飛ばす故障 (readThroughIntent) では監視者か台帳が食い違う", async () => {
    let caught = 0;
    for (const seed of [1, 2, 3, 4, 5, 6]) {
      const r = await bankScenario(seed, { readThroughIntent: true });
      if (r.violations.some((v) => /^watcher read|ledger=|^final total/.test(v))) caught++;
    }
    expect(caught).toBeGreaterThan(0);
  });
});

describe("Acid 2: SQL write skew・SAVEPOINT write skew・空区間ファントム", () => {
  it.each(SEEDS)("seed %i: 当番医が 0 人にならず、二重予約も巻き戻した監査行も残らない", async (seed) => {
    const r = await skewScenario(seed);
    expect(r.violations).toEqual([]);
    // 各シフトで少なくとも 1 人は非番になれた (進行している) ことも見る。
    expect(r.stats.offCall).toBeGreaterThanOrEqual(4);
    expect(r.coverage.prepare2pc).toBe(true);
  });

  it("陰性対照: Read-Refresh 予約検査 (refreshIgnoresIntent)・2PC 共有予約 (noReadIntent)・空区間検査 (noEmptyCheck) は違反を出す", async () => {
    const expected = {
      refreshIgnoresIntent: /nobody on call/,
      noReadIntent: /nobody on call/,
      noEmptyCheck: /double booking/,
    };
    for (const fault of ["refreshIgnoresIntent", "noReadIntent", "noEmptyCheck"] as const) {
      let caught = 0;
      for (let seed = 1; seed <= 20 && !caught; seed++) {
        const r = await skewScenario(seed, { [fault]: true });
        if (r.violations.some((v) => expected[fault].test(v))) caught++;
      }
      expect(caught, fault).toBeGreaterThan(0);
    }
  });
});

describe("Acid 3: Region をまたぐ UNIQUE 競合・複数 NULL・ON CONFLICT DO UPDATE", () => {
  it.each(SEEDS)("seed %i: 非 NULL email の重複 0・NULL は共存・UPSERT 計数が一致・u/ 索引と行が 1 対 1", async (seed) => {
    const r = await uniqueScenario(seed);
    expect(r.violations).toEqual([]);
    expect(r.stats.constraints ?? 0).toBeGreaterThan(0);
  });
});

describe("DDL epoch 更新と並行する autocommit", () => {
  it.each(SEEDS.slice(0, 3))("seed %i: 4 書き手の autocommit INSERT と ADD COLUMN / CREATE INDEX が並行しても行と索引が揃う", async (seed) => {
    const r = await ddlScenario(seed);
    expect(r.violations).toEqual([]);
    expect(r.stats.ddl).toBe(4);
    expect(r.stats.inserted).toBe(40);
  });
});

describe("Acid 4: 決定性と複数 seed", () => {
  it.each(SEEDS.slice(0, 3))(
    "seed %i: 同じ seed は確定/競合の順序・RPC 履歴・最終状態まで同じになり、隣の seed とは異なる",
    async (seed) => {
      const a = await bankScenario(seed, undefined, { sessions: 4, transfers: 4 });
      const b = await bankScenario(seed, undefined, { sessions: 4, transfers: 4 });
      expect(b.log).toEqual(a.log);
      expect(b.trace).toEqual(a.trace);
      expect(b.final).toEqual(a.final);
      expect(b.stats).toEqual(a.stats);
      const u1 = await uniqueScenario(seed);
      const u2 = await uniqueScenario(seed);
      expect(u2.log).toEqual(u1.log);
      expect(u2.trace).toEqual(u1.trace);
      expect(u2.final).toEqual(u1.final);
      const other = await bankScenario(seed + 1000, undefined, { sessions: 4, transfers: 4 });
      expect(other.trace).not.toEqual(a.trace);
    },
  );
});
