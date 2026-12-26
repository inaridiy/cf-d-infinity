// 稼働中の連続 Split (P → L, R) の混沌試験 (I1・I2・I3・I4 の組合せ)。
//
// 1 Region から始め、d/・g/・u/ をまたいで 8 Region 以上まで割り続ける。その間ずっと次を並行させる。
// - 6 セッションの対話的な SQL 送金 (残高 2 行の更新 + UNIQUE・二次索引付きの台帳への追記)
// - autocommit の 1PC で 1 ずつ増やす計数。成功を応答した回数と最終値が一致しなければならない
// - Coprocessor 2 段集約による残高監視。全ての読取で総額 32,000・32 件でなければならない
// - 台帳の行・g/ 索引・u/ 索引を同じスナップショットで突き合わせる監査
// - WAL の R2 フラッシュ・.sst・DROP TABLE undo_<g>・墓標の回収、DDL
// - RPC の遅延・重複・応答喪失 (切替より遅い再送を含む)、RegionDO・TxDO・MetaDO の再起動、協調側の消失
//
// 同じ負荷を、主キーを宣言した rowid の表でも流す (declaredKey): 台帳の主キーを token (TEXT) に、計数の表の主キーを TEXT にする。
// 主キーの項目は行と同じ slot に置かれる (src/codec/key.ts の placesRowsByRowid) が、rowid を明示した行と、token を書き換えた行は
// 項目と行が別の slot になり、行の多い Region の中央のキーで割るので、境目は slot の途中にも、項目の並びの途中にも来る。台帳には
// 64 KiB を超える値 (TOAST) の行を混ぜ、書込と分割が続く中で索引を作る (backfill)。終わりに、どの索引の項目も行と 1 対 1 で
// あることを、鍵の空間を直接読んで確かめる。
//
// 違反は例外ではなく violations に集め、故障スイッチを入れると同じ検査器が違反を出すことも確かめる (規則 2)。
// seed は SPLIT_SEEDS=1,2,... で差し替えられる。奇数の seed では .sst を SST_PAGE_BYTES (既定 4,000) の小さなページに分け、
// 書き出しと水和の途中に書込・GC・再起動・協調側の消失を入れる。

import { describe, expect, it } from "vitest";
import { compareBytes, encodeDataSlotPrefix, KEY_PREFIX_DATA, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { ConflictError, SnapshotTooOldError, StaleSchemaError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, DEFAULT_MAX_CLOCK_OFFSET_MS, hlcZero, type HlcBytes } from "../src/hlc";
import { COMMIT_RETRY_BUDGET_MS } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { SplitServices } from "../src/split/split-coordinator";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { indexDiff, keyPlacement } from "./sim/ddl-oracles";
import { expectRareScenes } from "./sim/rare-scenes";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const PAGE_BYTES = Number(process.env.SST_PAGE_BYTES ?? 4_000);
/** ふつうの seed は 5〜10 秒で終わるが、40 に 1 つほど、単独でも 30〜50 秒掛かる seed がある (時計は仮想なので、計算の時間)。 */
const TIMEOUT_MS = 240_000;
const SEEDS = process.env.SPLIT_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];
const ACCOUNTS = 32;
const INITIAL = 1000n;
const TOTAL = BigInt(ACCOUNTS) * INITIAL;
const SESSIONS = 6;
const COUNTERS = 24;
const WATCH = "SELECT SUM(balance), COUNT(*) FROM accounts";
/** 保守の保持期間 (ms)。最も遅れた Region が発行した readTs を、最も進んだ Region の GC が追い越さない長さにする。 */
const RETENTION_MS = 400;
/** TOAST になる大きさ (列のしきい値 64 KiB を超える)。 */
const BIG = 66_000;
/** 明示する rowid の上端。ここから下げていく。 */
const EXPLICIT_ROWID = 9_000_000_000_000_000;

const int = (v: SqlValue | undefined): bigint => {
  if (!v || v.tag !== "int") throw new Error("expected integer, got " + String(v));
  return v.value;
};
// 利用者が取引ごと再試行してよい誤り。経路の拒否 (NotOwner / RetryableSplit) はここに含めない。漏れれば違反になる。
const retryable = (e: unknown) =>
  e instanceof ConflictError || e instanceof StaleSchemaError || e instanceof SnapshotTooOldError;

/** triggers なら、送金は台帳への追記 1 文だけで、残高 2 行は台帳の BEFORE と AFTER の TRIGGER が動かす。監査は台帳の VIEW を読む。 */
async function chaos(seed: number, opts: { faults?: Faults; transfers?: number; triggers?: boolean; declaredKey?: boolean } = {}) {
  const keyed = opts.declaredKey === true;
  const c = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 1,
    skewMs: [160],
    childSkewMs: [-80, 40, -120, 95, 200, -35, 15, -150],
    maxDelayMs: 4,
    duplicateRate: 0.1,
    dropRate: 0.12,
    resendDelayMs: 60,
    restartRate: 0.015,
    metaRestartRate: 0.01,
    genMaxBatches: 4,
    maxBatchRows: 5,
    intentTtlMs: 400,
    // 使われていない Worker の借用が切れるまで DDL が待つ時間を、負荷の長さに見合うまで縮める。
    catalogLeaseMs: 60,
    coprocessorRunner: runV2Coprocessor,
    split: { catchUpLag: 2, drainGraceMs: 30, snapshotPageBytes: seed % 2 ? PAGE_BYTES : undefined },
    faults: opts.faults,
  });
  const rng = new SeededRng(seed * 7919 + 17);
  const violations: string[] = [];
  const log: string[] = [];
  const stats = {
    commits: 0, hits: 0, retries: 0, watcherReads: 0, holds: 0, audits: 0, splits: 0, aborted: 0, crashed: 0,
    ddl: 0, ddlWhileSplitting: 0, dropped: 0, tombstones: 0, maxRegions: 1,
    // DDL の文を送ってから、それが確定するまでの間に終わった Split の数。
    splitsDuringDdl: 0,
    // 宣言した主キーの形: rowid を明示した行、token を書き換えた行、TOAST の行の数。
    explicit: 0, renamed: 0, big: 0,
  };
  const ledger = new Map<bigint, bigint>(Array.from({ length: ACCOUNTS }, (_, i) => [BigInt(i + 1), INITIAL]));
  const tokens = new Set<string>();
  const hits = new Map<bigint, bigint>(Array.from({ length: COUNTERS }, (_, i) => [BigInt(i + 1), 0n]));

  // 開いている取引の時刻を GC から守る。どの Region にも触れていない取引は保持期間が守る。
  const open = new Set<{ readonly readTs: HlcBytes }>();
  const pins = () => [...open].map((tx) => tx.readTs).filter((ts) => compareHlc(ts, hlcZero) > 0);
  // セッションごとに別の Worker から送る。カタログ・経路・時刻のどれも、他のセッションからは知らされない。
  const newEngine = () => {
    const inner = c.newWorker();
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
    // DDL が内部で開く取引の時刻は見えないので、それより前の時刻を代わりに固定する。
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
  const retry = async <T>(run: () => Promise<T>, max = 300): Promise<T> => {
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
  const inTxn = (engine: SqlEngine, body: () => Promise<void>) =>
    retry(async () => {
      try {
        await engine.run("BEGIN");
        await body();
        await engine.run("COMMIT");
      } catch (e) {
        if (engine.inTransaction()) await engine.run("ROLLBACK");
        throw e;
      }
    });

  // 現在の DDL は全キー空間の読取を検証するので、書込が途切れない間は確定できない。
  // 2 回負けたら書き手に新しい取引の開始だけを控えさせる。読取・Split・GC・再起動は止めない。
  // 「1 回負ける」は 1 回の拒否ではない: エンジンが 15 秒の予算 (仮想時間で約 20 秒) をやり直しに使い切ってから返す。その間も
  // 分割する側は休まず割り続ける (下の wanted) ので、DDL と重なる Split の数は、負けを待つ回数を減らしても足りる
  // (STATS=1 で出る splitsDuringDdl。種 1〜39 と 1005 の 40 種で、5 回まで待ったときが合わせて 617、2 回で 569、種ごとの中央値は
  // どちらも 14)。5 回まで待つと、書き手が勝ち続ける種で、最初の DDL だけに仮想時間で 100 秒を超えて待ち、その間に Region が 70 を
  // 超えるまで割れて、試験の時間の大半がそこに掛かった (種 1005 で 30 秒。2 回なら 4 秒で、ほかの種は 5 秒前後)。
  let quiet = false;
  /** DDL の文が今、確定を待っているか。 */
  let ddlRunning = false;
  const pace = async (ms: number) => {
    await sleep(c.rt, ms);
    while (quiet) await sleep(c.rt, 5);
  };
  let working = SESSIONS;
  let ddlDone = false;
  let splitDone = false;
  const busy = () => working > 0 || !ddlDone || !splitDone;

  const transfer = (s: number) =>
    guard("transfer" + s, async () => {
      const engine = newEngine();
      // 割り続けている間は必ず書き続ける。
      for (let k = 0; k < (opts.transfers ?? 8) || !splitDone; k++) {
        const from = BigInt(rng.int(1, ACCOUNTS + 1));
        const to = ((from - 1n + BigInt(rng.int(1, ACCOUNTS))) % BigInt(ACCOUNTS)) + 1n;
        const amount = BigInt(rng.int(1, 200));
        const token = `${s}.${k}`;
        // やり直しても同じ形の行を書くように、取引の外で決める。
        const shape = keyed ? { explicit: rng.bool(0.3), renamed: rng.bool(0.3), big: rng.bool(0.1) } : { explicit: false, renamed: false, big: false };
        let moved = false;
        await inTxn(engine, async () => {
          const balance = async (id: bigint) =>
            int((await engine.run("SELECT balance FROM accounts WHERE id = ?", [sqlInt(id)])).rows[0]?.[0]);
          const a = await balance(from),
            b = await balance(to);
          moved = a >= amount;
          if (!moved) return;
          if (opts.triggers) {
            await engine.run("INSERT INTO journal VALUES (NULL, ?, ?, ?, ?)", [sqlText(token), sqlInt(from), sqlInt(to), sqlInt(amount)]);
            return;
          }
          // 読んだ値から絶対値を書く。適用済みの確定を失敗と誤って応答していれば、再実行が UNIQUE で露見する。
          await engine.run("UPDATE accounts SET balance = ? WHERE id = ?", [sqlInt(a - amount), sqlInt(from)]);
          await engine.run("UPDATE accounts SET balance = ? WHERE id = ?", [sqlInt(b + amount), sqlInt(to)]);
          if (!keyed) {
            await engine.run("INSERT INTO journal (token, src, dst, amount) VALUES (?, ?, ?, ?)", [
              sqlText(token), sqlInt(from), sqlInt(to), sqlInt(amount),
            ]);
            return;
          }
          const row = [sqlText(token), sqlInt(from), sqlInt(to), sqlInt(amount), sqlText(shape.big ? "n".repeat(BIG) : "note")];
          // rowid を明示した行は、項目とは別の slot に入る (行の slot は rowid の下位の桁)。値は大きい方から下げていく: 自動採番は
          // 明示した最大の値の次から続くので、増やしていくと、後の明示値が自動で付いた値と重なる (SQLite でも同じ)。
          if (shape.explicit) await engine.run("INSERT INTO journal (rowid, token, src, dst, amount, note) VALUES (?, ?, ?, ?, ?, ?)", [sqlInt(EXPLICIT_ROWID - ((s + 1) * 1_000_000 + k) * 1_000), ...row]);
          else await engine.run("INSERT INTO journal (token, src, dst, amount, note) VALUES (?, ?, ?, ?, ?)", row);
          // 鍵を書き換えた行は、項目だけが新しい slot へ移る。
          if (shape.renamed) await engine.run("UPDATE journal SET token = ? WHERE token = ?", [sqlText(token + "'"), sqlText(token)]);
        });
        if (moved) {
          ledger.set(from, ledger.get(from)! - amount);
          ledger.set(to, ledger.get(to)! + amount);
          tokens.add(keyed && shape.renamed ? token + "'" : token);
          if (keyed) for (const what of ["explicit", "renamed", "big"] as const) if (shape[what]) stats[what]++;
          stats.commits++;
          log.push("commit " + token);
        }
        await pace(rng.int(0, 6));
      }
    }).finally(() => working--);

  // 1 行だけの autocommit は 1PC になる。応答を失った適用を失敗と答えれば、再実行で数が合わなくなる。
  const counter = (s: number) =>
    guard("counter" + s, async () => {
      const engine = newEngine();
      while (busy()) {
        const id = BigInt(rng.int(1, COUNTERS + 1));
        await retry(() => engine.run("UPDATE counters SET n = n + 1 WHERE id = ?", [keyed ? sqlText(String(id)) : sqlInt(id)]));
        hits.set(id, hits.get(id)! + 1n);
        stats.hits++;
        await pace(rng.int(0, 8));
      }
    });

  const watcher = () =>
    guard("watcher", async () => {
      const engine = newEngine();
      while (busy()) {
        const [sum, count] = (await retry(() => engine.run(WATCH))).rows[0]!.map(int);
        stats.watcherReads++;
        if (sum !== TOTAL || count !== BigInt(ACCOUNTS))
          violations.push(`watcher read #${stats.watcherReads}: sum=${sum} count=${count}`);
        await sleep(c.rt, rng.int(0, 4));
      }
    });

  // 開いたままの 1 つのスナップショットで、切替を跨いで口座ごとの残高を読み直す。何度読んでも最初と同じでなければならない。
  const holder = () =>
    guard("holder", async () => {
      const engine = newEngine();
      while (busy()) {
        await inTxn(engine, async () => {
          const read = async () =>
            (await engine.run("SELECT id, balance FROM accounts ORDER BY id")).rows.map((r) => r.map(int).join(":")).join();
          const first = await read();
          for (let i = 0; i < 4; i++) {
            await sleep(c.rt, rng.int(10, 60));
            if ((await read()) !== first) violations.push(`held snapshot changed (hold #${stats.holds})`);
          }
        });
        stats.holds++;
      }
    });

  // 1 つのスナップショットで、台帳の行・src 索引・残高の差分を突き合わせる。
  const book = opts.triggers ? "book" : "journal";
  const audit = async (engine: SqlEngine, name: string) => {
    let seen: bigint[] = [];
    await inTxn(engine, async () => {
      seen = [];
      for (const sql of [
        `SELECT COUNT(*), COUNT(DISTINCT token), COUNT(DISTINCT ${keyed ? "rowid" : "seq"}) FROM journal`,
        "SELECT COUNT(*) FROM journal WHERE src BETWEEN 1 AND 32",
        `SELECT (SELECT SUM(amount) FROM ${book} WHERE src = 1), (SELECT SUM(amount) FROM ${book} WHERE dst = 1), balance FROM accounts WHERE id = 1`,
        // 式の部分索引と、生成列。
        ...(opts.triggers ? ["SELECT (SELECT COUNT(*) FROM journal WHERE dst % 4 = 1 AND amount2 > 100) - (SELECT COUNT(*) FROM journal WHERE +dst % 4 = 1 AND amount2 + 0 > 100)"] : []),
      ])
        seen.push(...(await engine.run(sql)).rows[0]!.map((v) => (v === null ? 0n : int(v))));
    });
    const [rows, distinctTokens, distinctSeqs, indexed, out, into, balance, partial] = seen;
    if (partial) violations.push(`${name}: partial index differs by ${partial}`);
    if (rows !== distinctTokens || rows !== distinctSeqs || rows !== indexed || balance !== INITIAL - out! + into!)
      violations.push(`${name}: rows=${rows} tokens=${distinctTokens} seqs=${distinctSeqs} idx=${indexed} out=${out} in=${into} bal=${balance}`);
    return rows!;
  };
  const auditor = () =>
    guard("auditor", async () => {
      const engine = newEngine();
      while (busy()) {
        await audit(engine, "audit #" + ++stats.audits);
        await sleep(c.rt, rng.int(5, 25));
      }
    });

  const ddl = () =>
    guard("ddl", async () => {
      const engine = newEngine();
      for (const sql of [
        "ALTER TABLE other ADD COLUMN c1 INTEGER DEFAULT 7",
        "CREATE INDEX other_v ON other (v)",
        // TRIGGER・索引・生成列・VIEW が使っている列の名前を変える。
        opts.triggers ? "ALTER TABLE journal RENAME COLUMN amount TO paid" : "ALTER TABLE journal ADD COLUMN memo TEXT DEFAULT 'm'",
        // TOAST の行を持つ、宣言した主キーの表への索引の作成 (backfill)。書込と分割が続いている。
        ...(keyed ? ["CREATE INDEX journal_amount ON journal (amount)"] : []),
      ]) {
        await sleep(c.rt, rng.int(20, 60));
        let attempts = 0;
        ddlRunning = true;
        await retry(() => {
          quiet = ++attempts > 2;
          return engine.run(sql);
        }).finally(() => (ddlRunning = false));
        quiet = false;
        stats.ddl++;
        if (!splitDone) stats.ddlWhileSplitting++;
        log.push("ddl " + sql);
      }
    }).finally(() => {
      quiet = false;
      ddlDone = true;
    });

  const maintenance = () =>
    guard("maintenance", async () => {
      while (busy()) {
        for (const { regionId } of c.meta.routes()) {
          const done = await c.maintain(regionId, { sst: rng.bool(0.3), retentionMs: RETENTION_MS, pins: pins() });
          stats.dropped += done.dropped;
          stats.tombstones += done.tombstones;
        }
        await sleep(c.rt, rng.int(5, 20));
      }
    });

  // 最初に各名前空間の境目と送金表 accounts (tableId 1) の slot16 の中央を切り、その後は最も行の多い Region を
  // 中央のキーで割る (実際の自動分割と同じ選び方)。d/ は表ごとの区間なので、表の中を切らないと accounts は分かれない。
  const forced = [
    encodeDataSlotPrefix(1, 32),
    Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX),
    Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX),
  ];
  const nextCut = () => {
    if (forced.length) {
      const key = forced[0]!;
      const r = c.meta.routes().find((r) => compareBytes(r.span.startKey, key) < 0 && compareBytes(key, r.span.endKey) < 0);
      if (r) return { parent: r.regionId, key };
      forced.shift();
    }
    const sized = c.meta.routes().map(({ regionId }) => ({ regionId, rows: c.region(regionId).store.exportPage(null, Infinity).latest }));
    sized.sort((a, b) => b.rows.length - a.rows.length);
    const pick = sized[rng.int(0, Math.min(2, sized.length))]!;
    return pick.rows.length < 4 ? undefined : { parent: pick.regionId, key: pick.rows[pick.rows.length >> 1]!.key };
  };
  // 4 回に 1 回は協調側が途中の要求で消え、別の協調側が MetaDO の記録から後始末をする。
  const vanishing = (): SplitServices => {
    const services = c.splitServices();
    let left = rng.int(1, seed % 2 ? 80 : 30);
    const rpc = services.rpc as unknown as (...args: unknown[]) => Promise<unknown>;
    return {
      ...services,
      rpc: ((...args: unknown[]) => (--left > 0 ? rpc(...args) : new Promise(() => {}))) as unknown as SplitServices["rpc"],
    };
  };
  const splitter = () =>
    guard("splitter", async () => {
      // 8 Region までは休まず割る。その後も最初の DDL が確定するまでは必ず割り続け、DDL と Split を重ねる。
      const wanted = () => {
        const n = c.meta.routes().length;
        return n < 10 || stats.ddl === 0 || (!ddlDone && n < 16);
      };
      for (let attempt = 0; attempt < 200 && wanted(); attempt++) {
        await sleep(c.rt, c.meta.routes().length < 8 ? rng.int(5, 30) : rng.int(50, 250));
        const cut = nextCut();
        if (!cut) continue;
        const crash = rng.bool(0.25);
        const run = c.splitter(crash ? vanishing() : undefined).splitRegion(cut.parent, cut.key);
        const result = await Promise.race([
          run.then(() => "split", (e: unknown) => {
            if (retryable(e)) return "aborted";
            throw e;
          }),
          ...(crash ? [sleep(c.rt, 1_500).then(() => "crashed")] : []),
        ]);
        log.push(result);
        stats[result === "split" ? "splits" : result === "aborted" ? "aborted" : "crashed"]++;
        if (result === "split" && ddlRunning) stats.splitsDuringDdl++;
        if (result !== "split") await c.splitter().recover();
        stats.maxRegions = Math.max(stats.maxRegions, c.meta.routes().length);
      }
    }).finally(() => (splitDone = true));

  const txRestarter = () =>
    guard("restarter", async () => {
      while (busy()) {
        await sleep(c.rt, rng.int(150, 400));
        if (busy()) await c.restartTx();
      }
    });

  try {
    const admin = newEngine();
    await c.run((async () => {
      await admin.run("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)");
      if (keyed) await admin.run("CREATE TABLE journal (token TEXT PRIMARY KEY, src INTEGER, dst INTEGER, amount INTEGER, note TEXT)");
      else await admin.run(`CREATE TABLE journal (seq INTEGER PRIMARY KEY, token TEXT UNIQUE, src INTEGER, dst INTEGER, amount INTEGER${opts.triggers ? ", amount2 INTEGER AS (amount * 2)" : ""})`);
      await admin.run("CREATE INDEX journal_src ON journal (src)");
      await admin.run("CREATE TABLE other (id INTEGER PRIMARY KEY, v TEXT)");
      await admin.run(`INSERT INTO accounts VALUES ${[...ledger].map(([id, b]) => `(${id}, ${b})`).join(", ")}`);
      if (opts.triggers)
        for (const sql of [
          "CREATE INDEX journal_dst ON journal (dst % 4) WHERE amount2 > 100",
          "CREATE VIEW book AS SELECT src, dst, amount AS amount FROM journal",
          "CREATE TRIGGER pay BEFORE INSERT ON journal BEGIN UPDATE accounts SET balance = balance - new.amount WHERE id = new.src; END",
          "CREATE TRIGGER receive AFTER INSERT ON journal BEGIN UPDATE accounts SET balance = balance + new.amount WHERE id = new.dst; END",
        ]) await admin.run(sql);
      await admin.run(`CREATE TABLE counters (id ${keyed ? "TEXT" : "INTEGER"} PRIMARY KEY, n INTEGER NOT NULL)`);
      await admin.run(`INSERT INTO counters VALUES ${[...hits.keys()].map((id) => `(${id}, 0)`).join(", ")}`);
      await admin.run("INSERT INTO other VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    })());
    const plan = (await c.run(admin.explain(WATCH))).physical;
    if (!/CoprocessorScan\(tbl:accounts->partialAgg/.test(plan) || !plan.includes("HashAgg(mode=final"))
      violations.push("watcher is not a 2-phase pushdown: " + plan);

    await c.run(Promise.all([
      ...Array.from({ length: SESSIONS }, (_, s) => transfer(s)),
      counter(0), counter(1), watcher(), holder(), auditor(), ddl(), maintenance(), splitter(), txRestarter(),
    ]));

    // 残った決定と通知を配り終えてから、静止した全体を調べる。
    await c.run(c.splitter().recover());
    await c.rt.drain();
    await c.run(c.restartTx());
    const routes = c.meta.routes();
    if (c.meta.unfinishedSplits().length) violations.push("unfinished splits remain");
    for (const id of c.regionIds()) {
      const { lifecycle } = c.region(id);
      const owner = routes.find((r) => r.regionId === id);
      if (owner ? lifecycle !== "active" : lifecycle !== "retired") violations.push(`${id} is ${lifecycle}`);
      if (!owner && c.storedTables(id).join() !== "meta_state") violations.push(`${id} kept ${c.storedTables(id)}`);
      if (owner && c.region(id).hasIntents()) violations.push(`${id} kept intents`);
    }
    const keys: string[] = [];
    for (const { regionId, span } of routes)
      for (const { key, value } of c.region(regionId).store.exportPage(null, Infinity).latest) {
        if (compareBytes(key, span.startKey) < 0 || compareBytes(key, span.endKey) >= 0) violations.push("row outside its region");
        if (value) keys.push(key.join());
      }
    if (new Set(keys).size !== keys.length) violations.push("a row is owned by two regions");

    const rows = async (sql: string) => (await c.run(retry(() => admin.run(sql)))).rows;
    const final = (await rows("SELECT id, balance FROM accounts ORDER BY id")).map((r) => [int(r[0]), int(r[1])] as const);
    if (final.length !== ACCOUNTS) violations.push("final rows " + final.length);
    for (const [id, balance] of final)
      if (ledger.get(id) !== balance) violations.push(`account ${id}: db=${balance} ledger=${ledger.get(id)}`);
    for (const r of await rows("SELECT CAST(id AS INTEGER), n FROM counters"))
      if (hits.get(int(r[0])) !== int(r[1])) violations.push(`counter ${int(r[0])}: db=${int(r[1])} acknowledged=${hits.get(int(r[0]))}`);
    const recorded = (await rows("SELECT token FROM journal")).map((r) => (r[0] as { value: string }).value);
    for (const t of tokens) if (!recorded.includes(t)) violations.push("lost commit " + t);
    for (const t of recorded) if (!tokens.has(t)) violations.push("unacknowledged commit " + t);
    await c.run(audit(newEngine(), "final audit"));
    // どの索引の項目も、行と 1 対 1 (宣言した主キーの項目も)。SQL の答えではなく、鍵の空間を直接読む。
    const catalog = c.meta.getCatalog();
    if (keyed)
      for (const t of catalog.tablesById.values())
        for (const i of t.indexes) {
          const d = indexDiff(c, t.name, i.name);
          if (d.missing || d.orphans) violations.push(`index ${t.name}.${i.name}: missing=${d.missing} orphans=${d.orphans}`);
        }
    if ((await rows("SELECT id FROM other WHERE v = 'b' AND c1 = 7")).length !== 1) violations.push("DDL result is wrong");
    // 確定の記録は、再送の予算に時計のずれの上限を足した時間が過ぎてから消える (TxDO.gcDecidedTxns)。
    await c.rt.advanceBy(COMMIT_RETRY_BUDGET_MS + DEFAULT_MAX_CLOCK_OFFSET_MS + 1_000);
    c.tx.gcDecidedTxns(c.rt.now());
    if (c.storedTxRows().records) violations.push("transaction records leaked: " + c.storedTxRows().records);
    return {
      violations, log, stats,
      placed: keyed ? { journal: keyPlacement(c, "journal"), counters: keyPlacement(c, "counters") } : undefined,
      trace: c.trace,
      cuts: routes.slice(1).map((r) => r.span.startKey[0]!),
      rowsPerRegion: routes.map((r) => c.region(r.regionId).store.exportPage(null, Infinity).latest.length),
    };
  } finally {
    c.close();
  }
}

describe("連続 Split 中の 6 並列送金・残高監視・監査・GC・DDL・障害注入", () => {
  it.each(SEEDS)("seed %i: 全ての読取で 32,000 / 32、確定の喪失・重複行なし、退役した親は空", async (seed) => {
    const r = await chaos(seed);
    if (process.env.STATS) console.log(seed, JSON.stringify(r.stats), r.rowsPerRegion.join());
    expect(r.violations).toEqual([]);
    expect(r.stats.maxRegions).toBeGreaterThanOrEqual(8);
    expect(r.stats.commits).toBeGreaterThanOrEqual(SESSIONS * 4);
    expect(r.stats.hits).toBeGreaterThanOrEqual(30);
    expect(r.stats.watcherReads).toBeGreaterThanOrEqual(20);
    expect(r.stats.ddl).toBe(3);
    expect(r.stats.ddlWhileSplitting).toBeGreaterThan(0);
    expect(r.stats.dropped).toBeGreaterThan(5);
    expect(new Set(r.cuts)).toEqual(new Set([KEY_PREFIX_DATA, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX]));
  }, TIMEOUT_MS);

  it.each(process.env.SPLIT_SEEDS ? SEEDS : [1, 2, 3])("seed %i: 残高を台帳の TRIGGER が動かしても、同じ検査が全て通る", async (seed) => {
    const r = await chaos(seed, { triggers: true });
    if (process.env.STATS) console.log(seed, JSON.stringify(r.stats), r.rowsPerRegion.join());
    expect(r.violations).toEqual([]);
    expect(r.stats.maxRegions).toBeGreaterThanOrEqual(8);
    expect(r.stats.commits).toBeGreaterThanOrEqual(SESSIONS * 4);
    expect(r.stats.ddl).toBe(3);
  }, TIMEOUT_MS);

  it.each(process.env.SPLIT_SEEDS ? SEEDS : [1, 2, 3])("seed %i: 台帳と計数の表が、主キーを宣言した rowid の表でも、同じ検査が全て通り、項目と行が 1 対 1 で残る", async (seed) => {
    const r = await chaos(seed, { declaredKey: true });
    if (process.env.STATS) console.log(seed, JSON.stringify(r.stats), JSON.stringify(r.placed), r.rowsPerRegion.join());
    expect(r.violations).toEqual([]);
    expect(r.stats.maxRegions).toBeGreaterThanOrEqual(8);
    expect(r.stats.commits).toBeGreaterThanOrEqual(SESSIONS * 4);
    expect(r.stats.hits).toBeGreaterThanOrEqual(30);
    expect(r.stats.ddl).toBe(4);
    // rowid を明示した行、鍵を書き換えた行、TOAST の行が流れ、項目と行が別の Region に離れた行が残っている。
    expectRareScenes("SPLIT_SEEDS", () => {
      for (const what of ["explicit", "renamed", "big"] as const) expect(r.stats[what], what).toBeGreaterThan(0);
      expect(r.placed!.journal.apart + r.placed!.counters.apart).toBeGreaterThan(0);
    });
  }, TIMEOUT_MS);

  it("同じ seed は RPC の順序・確定の順序・最終状態まで同じになる", async () => {
    const [a, b] = [await chaos(11, { transfers: 4 }), await chaos(11, { transfers: 4 })];
    expect(a.trace.length).toBeGreaterThan(1_000);
    expect(b).toEqual(a);
    for (const event of ["duplicate ", "lost ", "lost r2 ", "restart tx", "restart meta", "restart r"])
      expect(a.trace.some((t) => t.includes(event)), event).toBe(true);
    // 同じ乱択を 2 回流すので、seed 1 つの試験の 2 倍の時間を取る。送金は分割が終わるまで続くので、文の往復が減ると確定の数が増える。
  }, 120_000);

  // 検査器が実際に欠陥を捕まえること。例外による停止ではなく、利用者から見える食い違いだけを数える。
  // 残りの故障は起きる窓が狭く乱択では安定して現れないので、q3-q7-split-replays.test.ts の再生だけで確かめる。
  it.each([
    ["noHistorySst", /^watcher read|^held snapshot/, false],
    ["cutoverWithIntent", /ledger=|^lost commit|^watcher read|^final/, false],
    ["cutoverWithIntent", /ledger=|^lost commit|^watcher read|^final/, true],
  ] as const)("陰性対照: %s では残高・台帳・監視のいずれかが食い違う (%s, TRIGGER: %s)", async (fault, expected, triggers) => {
    let caught = 0;
    for (const seed of [1, 2, 3]) {
      if (caught) break;
      const { violations } = await chaos(seed, { faults: { [fault]: true }, triggers });
      if (violations.some((v) => expected.test(v))) caught++;
    }
    expect(caught).toBeGreaterThan(0);
  }, TIMEOUT_MS);

  it("陰性対照: 宣言した主キーの項目の削除を落とす故障 (keyEntryDeleteLost) を、鍵の空間を直接読む照合が見つける", async () => {
    const { violations } = await chaos(2, { faults: { keyEntryDeleteLost: true }, declaredKey: true });
    expect(violations.some((v) => /^index journal\.sqlite_autoindex_journal_1: missing=\d+ orphans=[1-9]/.test(v))).toBe(true);
  }, TIMEOUT_MS);
});
