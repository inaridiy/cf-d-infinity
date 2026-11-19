// 問題 67 (M24e: specs/m24e_build_wound.qnt / docs/design-catalog-epoch.md の M24e) の乱択生成器・オラクル (生成器 18)。
//
// 生成器 13 (test/ddl-lock-restarts.test.ts) では届かない次の形を系統的に踏ませる:
//   - shape "build_withdrawn" (m24e_red_today / KNOWN_BUILD_WITHDRAWN):
//       pre-DDL の行ロックを再起動で失った取引が、build (5 秒超) の間に再書き込みまたは COMMIT で DDL を
//       取り消させ、5 秒以内に終わる。今の実装は 5 秒の期限の後に取り消しを知ってやり直さず SQLITE_BUSY にする。
//   - shape "lazy_after_build" (witnessBuildWoundBusy / m24e_red_lazy):
//       build (7〜8.5 秒) の間に取り消させた取引が、5 秒を越えて build 完了前 (5.4〜6.8 秒) に終わる。
//       DECIDE = 1 だけで EXPIRE = 2 のままにすると、遅れて入ったやり直しが待ち期限の後に怠惰に prepare して確定する。
//   - shape "lazy_before_deadline" (m24e_red_lazy / KNOWN_LAZY_PREPARE):
//       build は 5 秒の少し手前 (4.94〜4.97 秒) に終わり、取引は 5 秒を越えて (5.01〜5.04 秒) ロックを持つ。
//       やり直し e2 の prepared を 65〜95 ms 遅らせると、DECIDE = 0 でもやり直しを送り、EXPIRE = 2 のシャードが
//       ロック解放後に waitUntil を過ぎていても怠惰に prepare を適用して DDL を確定させてしまう。
//   - shape "wound_after_deadline" (witnessWoundAfterDeadline / m24e_red_pause):
//       build の最中だが 5 秒の期限の後に初めて取り消させる書き込みが来る。build 時間を期限から差し引かないと
//       (PAUSE)、5 秒の後にやり直して期限を大きく越えて確定・または待ち続ける。
import { keyString } from "../src/keys";
import { DDL_WAIT_MS } from "../src/meta";
import { Db } from "../src/client/db";
import { regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import { split } from "../src/autoscaler";
import { isTableLocked } from "../src/types";
import { KNOWN_BUILD_WITHDRAWN } from "./ddl-lock-holders";
import { quiescentProblems } from "./invariants";
import { prng, SimCluster, type Rpc } from "./sim";

export const KNOWN_LAZY_PREPARE = "ddl lazily prepared past its wait deadline (Problem 67)";

const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));

export type BuildWoundShape =
  | "build_withdrawn"
  | "lazy_after_build"
  | "lazy_before_deadline"
  | "wound_after_deadline";

export type WoundBy = "write" | "COMMIT";

export interface BuildWoundScript {
  seed: number;
  shape: BuildWoundShape;
  shards: 1 | 2;
  woundBy: WoundBy;
  endMethod: "COMMIT" | "ROLLBACK";
  sameRow: boolean;
  slowBuildMs: number;
  woundAtMs: number;
  endAtMs: number;
  slowRetryPreparedMs: number;
}

export interface StmtRecord {
  seq: number;
  kind: "begin" | "pre" | "wound" | "end";
  sentAt: number;
  at: number;
  outcome: "ok" | "busy" | "error";
  detail: string;
}

export interface RetryPreparedArrival {
  epoch: number;
  shard: string;
  sentAtMs: number;
  arrivedAtMs: number;
}

export interface BuildWoundRun {
  script: BuildWoundScript;
  ddlStartAt: number;
  ddlMs: number;
  committedAt: number | null;
  ddlResult: string;
  committedEpoch: number | null;
  acqAtByEpoch: Record<number, { atMs: number; beforeSeq: number }>;
  retryPreparedArrivals: RetryPreparedArrival[];
  woundsAfterSignal: number;
  holderStmts: StmtRecord[];
  finalRows: { id: number; w: number }[];
  expectedRows: { id: number; w: number }[];
  quiescent: string[];
}

export interface BuildWoundFinding {
  kind: string;
  detail: string;
}

export interface BuildWoundReport {
  run: BuildWoundRun;
  findings: BuildWoundFinding[];
}

export function buildWoundScript(seed: number): BuildWoundScript {
  const rnd = prng(seed ^ 0x243f6a88);
  const between = (lo: number, hi: number) => lo + Math.floor(rnd() * (hi - lo + 1));
  const shapes: BuildWoundShape[] = [
    "build_withdrawn",
    "lazy_before_deadline",
    "lazy_after_build",
    "wound_after_deadline",
  ];
  const shape = shapes[(seed - 1) % shapes.length]!;
  // lazy_before_deadline は 5 秒の少し手前の精密な窓を踏むため 1/2 シャード両方を混ぜつつ s0 だけを遅延する。
  const shards: 1 | 2 = rnd() < 0.5 ? 1 : 2;
  const sameRow = rnd() < 0.5;
  const endMethod: "COMMIT" | "ROLLBACK" = rnd() < 0.85 ? "COMMIT" : "ROLLBACK";

  if (shape === "build_withdrawn") {
    const woundBy: WoundBy = rnd() < 0.45 ? "COMMIT" : "write";
    const woundAtMs = between(600, 3200);
    const endAtMs = woundBy === "COMMIT" ? woundAtMs : Math.min(4700, woundAtMs + between(250, 1200));
    return {
      seed,
      shape,
      shards,
      woundBy,
      endMethod: woundBy === "COMMIT" ? "COMMIT" : endMethod,
      sameRow,
      slowBuildMs: between(5800, 7600),
      woundAtMs,
      endAtMs,
      slowRetryPreparedMs: 0,
    };
  }
  if (shape === "lazy_before_deadline") {
    const woundAtMs = between(600, 2400);
    const endAtMs = DDL_WAIT_MS + between(15, 38);
    return {
      seed,
      shape,
      shards,
      woundBy: "write",
      endMethod,
      sameRow,
      slowBuildMs: between(4940, 4968),
      woundAtMs,
      endAtMs,
      slowRetryPreparedMs: between(65, 95),
    };
  }
  if (shape === "lazy_after_build") {
    const woundAtMs = between(600, 2800);
    const endAtMs = DDL_WAIT_MS + between(450, 1600);
    return {
      seed,
      shape,
      shards,
      woundBy: "write",
      endMethod,
      sameRow,
      slowBuildMs: between(7200, 8600),
      woundAtMs,
      endAtMs,
      slowRetryPreparedMs: 0,
    };
  }
  // wound_after_deadline: 期限 (5 秒) の後までロックを取らず、5 秒を越えてから build 中に書き込む。
  // 一部は slowBuildMs を越える時刻までロックを持ち、PAUSE で待ち直したときの上限超過も踏ませる。
  const woundAtMs = DDL_WAIT_MS + between(150, 600);
  const slowBuildMs = between(7200, 8600);
  const longHold = rnd() < 0.3;
  const endAtMs = longHold ? slowBuildMs + between(1200, 2400) : woundAtMs + between(300, 1100);
  return {
    seed,
    shape,
    shards,
    woundBy: "write",
    endMethod,
    sameRow,
    slowBuildMs,
    woundAtMs,
    endAtMs,
    slowRetryPreparedMs: 0,
  };
}

const BUSY = /^(conflict|read too old|not owner|migrating|upgrading)/;
const fmtOutcome = (e: unknown): { outcome: "ok" | "busy" | "error"; detail: string } => {
  const msg = e instanceof Error ? e.message : String(e);
  return { outcome: BUSY.test(msg) ? "busy" : "error", detail: msg };
};

export async function runBuildWoundScript(s: BuildWoundScript): Promise<BuildWoundRun> {
  const c = new SimCluster({ shards: 1, seed: s.seed });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE x(id INTEGER PRIMARY KEY, v INTEGER NOT NULL, w INTEGER NOT NULL DEFAULT 0)");
  const rows = [1, 2, 3, 4, 5, 6];
  await admin.query(`INSERT INTO x(id, v) VALUES ${rows.map((id) => `(${id}, ${id * 10})`).join(", ")}`);
  await c.settle();

  const sorted = [...rows].sort((a, b) => token(a) - token(b));
  let r1 = sorted[0]!;
  let r2 = sorted[1]!;
  if (s.shards === 2) {
    const full = regionsOf((await c.catalog()).routing, "s0")[0]!;
    const cut = Math.floor(token(sorted[3]!) / SUBSLOTS) * SUBSLOTS;
    await split(c, "s0", "s1", { range: { start: cut, end: full.end } });
    const low = sorted.filter((id) => token(id) < cut);
    const high = sorted.filter((id) => token(id) >= cut);
    r1 = low[0]!;
    r2 = s.sameRow ? r1 : high[0]!;
  } else if (s.sameRow) {
    r2 = r1;
  }

  const now = () => c.runtime.now();
  const cat0 = await c.catalog();
  const routingShards = [...new Set(cat0.routing.ranges.map((r) => r.shard))];
  const r1Shard = cat0.routing.ranges.find((r) => token(r1) >= r.start && token(r1) < r.end)!.shard;

  const holderStmts: StmtRecord[] = [];
  let seq = 0;
  let ddlStartAt = 0;
  let signalEpoch: number | null = null;
  let signalAt: number | null = null;
  const acqAtByEpoch: Record<number, { atMs: number; beforeSeq: number }> = {};
  const retryPreparedArrivals: RetryPreparedArrival[] = [];
  let woundsAfterSignal = 0;
  let ddlSettled = false;

  const kernelOf = (id: string) =>
    (c.cores.get(id) as unknown as { k: { snap: { opens: { epoch: number }[] } } }).k;

  // DDL の用意と build の遅らせ方を c.net で追う。
  let resolveSignal!: () => void;
  const signalled = new Promise<void>((res) => {
    resolveSignal = res;
  });

  const retrySendTime = new Map<string, number>();
  c.net.gate = (m: Rpc) => {
    const req = m.req as { epoch?: number; sql?: string; lock?: unknown };
    if (m.from === "client" && m.method === "prepared" && typeof req.epoch === "number") {
      if (signalEpoch !== null && req.epoch > signalEpoch && s.slowRetryPreparedMs > 0) {
        const keyTag = `${m.to}:${req.epoch}`;
        if (!retrySendTime.has(keyTag)) {
          retrySendTime.set(keyTag, now());
          return c.sleep(s.slowRetryPreparedMs).then(() => {
            retryPreparedArrivals.push({
              epoch: req.epoch!,
              shard: m.to,
              sentAtMs: retrySendTime.get(keyTag)! - ddlStartAt,
              arrivedAtMs: now() - ddlStartAt,
            });
          });
        }
      }
      return undefined;
    }
    // CREATE UNIQUE INDEX の build スキャンを「s0 の 1 回当たり slowBuildMs」だけ遅らせる。
    if (
      m.from === "client" &&
      m.method === "exec" &&
      m.to === "s0" &&
      !req.lock &&
      /FROM "x" .*ORDER BY .* LIMIT \d+$/.test(req.sql ?? "")
    ) {
      return c.sleep(s.slowBuildMs);
    }
    return undefined;
  };

  c.net.answered = (m: Rpc, out: unknown) => {
    if (m.from !== "client") return;
    if ((m.method === "commit" || m.method === "commitLocal") && signalAt !== null && !ddlSettled) {
      const r = out as { ok?: boolean; reason?: string } | null;
      if (r && r.ok === false && r.reason && isTableLocked(new Error(r.reason))) woundsAfterSignal++;
    }
    if (m.method !== "prepared") return;
    const epoch = (m.req as { epoch?: number }).epoch;
    if (typeof epoch !== "number") return;
    if (!routingShards.every((id) => kernelOf(id).snap.opens.some((o) => o.epoch === epoch))) return;
    if (!(epoch in acqAtByEpoch)) {
      acqAtByEpoch[epoch] = { atMs: now() - ddlStartAt, beforeSeq: seq };
    }
    if (signalAt === null) {
      signalAt = now();
      signalEpoch = epoch;
      resolveSignal();
    }
  };

  c.net.reply = (m: Rpc) => {
    // 失敗 RPC (TableLocked 等) は failed にも記録されるため、そこも後から参照する。
    void m;
  };

  const holder = new Db(c, { retries: 0 });
  const runStmt = async (kind: StmtRecord["kind"], sql: string, params: number[] = []) => {
    const sentAt = now() - ddlStartAt;
    const prevFailed = c.net.failed.length;
    try {
      await holder.query(sql, params);
      const afterFailed = c.net.failed.slice(prevFailed);
      if (signalAt !== null && !ddlSettled) {
        woundsAfterSignal += afterFailed.filter((f) => isTableLocked(new Error(f.message))).length;
      }
      holderStmts.push({ seq: seq++, kind, sentAt, at: now() - ddlStartAt, outcome: "ok", detail: "ok" });
    } catch (e) {
      const afterFailed = c.net.failed.slice(prevFailed);
      if (signalAt !== null && !ddlSettled) {
        woundsAfterSignal += afterFailed.filter((f) => isTableLocked(new Error(f.message))).length;
      }
      const f = fmtOutcome(e);
      holderStmts.push({ seq: seq++, kind, sentAt, at: now() - ddlStartAt, ...f });
    }
  };

  // 1. DDL より前に取引が r1 を書いて行ロックを取る。
  await runStmt("begin", "BEGIN");
  await runStmt("pre", "UPDATE x SET w = w + 1 WHERE id = ?", [r1]);

  // 2. r1 のシャードが再起動し、行ロックを全部失う。
  c.restart(r1Shard);

  // 3. CREATE UNIQUE INDEX を始める。ddlStartAt を基準時刻にする。
  ddlStartAt = now();
  let committedAt: number | null = null;
  let ddlMs = 0;
  let committedEpoch: number | null = null;
  const ddlPromise = new Db(c)
    .ddl("CREATE UNIQUE INDEX xu ON x(v)")
    .then(async () => {
      committedAt = now() - ddlStartAt;
      ddlMs = committedAt;
      ddlSettled = true;
      committedEpoch = (await c.catalog()).schema;
      return "ok";
    })
    .catch((e: Error) => {
      ddlMs = now() - ddlStartAt;
      ddlSettled = true;
      return BUSY.test(e.message) ? `busy (${e.message})` : `error (${e.message})`;
    });

  await Promise.race([signalled, ddlPromise]);

  // 4. 指定の時刻に再起動後の書き込み (または COMMIT) で DDL を取り消させ、指定時刻までロックを保持する。
  const waitWound = ddlStartAt + s.woundAtMs - now();
  if (waitWound > 0) await c.sleep(waitWound);

  if (s.woundBy === "write") {
    await runStmt("wound", "UPDATE x SET w = w + 10 WHERE id = ?", [r2]);
    const waitEnd = ddlStartAt + s.endAtMs - now();
    if (waitEnd > 0) await c.sleep(waitEnd);
    await runStmt("end", s.endMethod);
  } else {
    await runStmt("end", "COMMIT");
  }

  const ddlResult = await ddlPromise;

  // c.net のフックを外してから静止検査と最終行の確認をする。
  c.net.gate = () => {};
  c.net.answered = () => {};
  c.net.reply = () => {};

  const quiescent = await quiescentProblems(c);
  const fetched = (await admin.query("SELECT id, w FROM x ORDER BY id")).rows as { id: number; w: number }[];
  const finalRows = fetched.map((r) => ({ id: Number(r.id), w: Number(r.w) }));

  // COMMIT していれば pre (+1) と write (+10 もし write したなら) が残り、ROLLBACK ならどちらも残らない。
  const expectedMap = new Map(rows.map((id) => [id, 0]));
  if (s.endMethod === "COMMIT") {
    expectedMap.set(r1, (expectedMap.get(r1) ?? 0) + 1);
    if (s.woundBy === "write") expectedMap.set(r2, (expectedMap.get(r2) ?? 0) + 10);
  }
  const expectedRows = rows.map((id) => ({ id, w: expectedMap.get(id)! }));

  return {
    script: s,
    ddlStartAt,
    ddlMs,
    committedAt,
    ddlResult,
    committedEpoch,
    acqAtByEpoch,
    retryPreparedArrivals,
    woundsAfterSignal,
    holderStmts,
    finalRows,
    expectedRows,
    quiescent,
  };
}

/**
 * 取引が時点 (tMs, beforeSeq) でまだ開いており、かつ pre-DDL のロックを失ったまま新しいロックを取っていないか。
 * (ddl-lock-holders.ts の lostAllAt と異なり、既に終了した取引を active 扱いしない。)
 */
function lostAllActiveAt(r: BuildWoundRun, tMs: number, beforeSeq?: number): boolean {
  const end = r.holderStmts.find((st) => st.kind === "end");
  const endAt = end?.sentAt ?? Infinity;
  // 既に終了していれば active ではない (終了と失失を区別する)。
  if (beforeSeq !== undefined ? (end && end.seq < beforeSeq) : endAt <= tMs) return false;
  // post-restart の書き込みが (tMs, beforeSeq) 以前に完了していれば、もうロックを取っている。
  const tookPostLock = r.holderStmts.some(
    (st) => st.kind === "wound" && st.outcome === "ok" && (beforeSeq !== undefined ? st.seq < beforeSeq : st.at <= tMs),
  );
  return !tookPostLock;
}

export function checkBuildWoundRun(r: BuildWoundRun): BuildWoundFinding[] {
  const findings: BuildWoundFinding[] = [];
  const add = (kind: string, detail: string) => findings.push({ kind, detail });
  const s = r.script;
  const cls = r.ddlResult === "ok" ? "ok" : r.ddlResult.startsWith("busy") ? "busy" : "error";

  for (const q of r.quiescent) add("quiescent", q);
  if (cls === "error") add("ddl error", r.ddlResult);

  for (const st of r.holderStmts) {
    if (st.outcome !== "ok") add("holder failed", `${st.kind}: ${st.detail}`);
  }
  if (JSON.stringify(r.finalRows) !== JSON.stringify(r.expectedRows)) {
    add("holder lost write (holderSurvives)", `got ${JSON.stringify(r.finalRows)}, expected ${JSON.stringify(r.expectedRows)}`);
  }

  const endStmt = r.holderStmts.find((st) => st.kind === "end");
  const woundStmt = r.holderStmts.find((st) => st.kind === "wound");
  const endAt = endStmt?.sentAt ?? Infinity;
  const mayBusy = endAt > DDL_WAIT_MS;
  const isBuildWithdrawnBusy = s.shape === "build_withdrawn" && r.woundsAfterSignal > 0 && /withdrawn to be run again/.test(r.ddlResult);

  // 1. asSqlite: 5 秒より前に終わる取引 (build_withdrawn) なのに DDL が SQLITE_BUSY で落ちた (m24e_red_today)。
  if (!mayBusy && cls !== "ok") {
    add(
      isBuildWithdrawnBusy ? KNOWN_BUILD_WITHDRAWN : "ddl failed before 5s",
      `holder ended at ${endAt} ms (<= ${DDL_WAIT_MS}), yet DDL finished with ${r.ddlResult} at ${r.ddlMs} ms`,
    );
  }

  // 2. busyInTime / waitBounded: SQLITE_BUSY で終わるときの時刻が期限 (と build 1 回分) を越えていないか。
  if (cls === "busy") {
    const late = r.woundsAfterSignal > 0 ? s.slowBuildMs : 0;
    const upper = Math.max(DDL_WAIT_MS, late) + 700;
    if (r.ddlMs < DDL_WAIT_MS - 100) {
      add("ddl busy too early", `busy at ${r.ddlMs} ms (< ${DDL_WAIT_MS - 100})`);
    } else if (!mayBusy && r.ddlMs <= upper) {
      // 上の !mayBusy チェックで KNOWN_BUILD_WITHDRAWN として既に報告済みなので重複させない。
    } else if (r.ddlMs > upper) {
      add("ddl busy past wait budget (waitBounded / m24e_red_pause)", `busy at ${r.ddlMs} ms > ${upper} ms (late=${late})`);
    }
  }

  // 3. okOnlyIfReleased & preparedStays & lazy prepare (m24e_red_lazy / m24e_red_pause):
  if (cls === "ok") {
    const at = r.committedAt ?? r.ddlMs;
    const acq = r.committedEpoch !== null ? r.acqAtByEpoch[r.committedEpoch] : undefined;

    // 取引の終了より前に確定してはならない (ただし active で全ロック喪失中なら別)。
    if (at < endAt && !lostAllActiveAt(r, at)) {
      add("ddl did not wait", `DDL committed at ${at} ms while holder ended at ${endAt} ms`);
    }
    if (acq && acq.atMs < endAt && !lostAllActiveAt(r, acq.atMs, acq.beforeSeq)) {
      add("ddl acquired prepare before holder ended", `epoch ${r.committedEpoch} acquired at ${acq.atMs} ms < endAt ${endAt} ms`);
    }

    // 取引が 5 秒を越えてロックを持っていた (woundAtMs <= endAt と endAt > DDL_WAIT_MS) のに確定した場合:
    //   - retry の prepared が waitUntil (DDL_WAIT_MS) より後に着いたり、pending が期限後に怠惰に適用されたなら m24e_red_lazy
    //   - build で期限を止めてやり直した等なら waitBounded / m24e_red_pause
    const heldPastDeadline = endAt > DDL_WAIT_MS && (!woundStmt || woundStmt.sentAt <= DDL_WAIT_MS || s.shape === "wound_after_deadline");
    if (heldPastDeadline) {
      const lazyArrived = r.retryPreparedArrivals.some((a) => a.arrivedAtMs > DDL_WAIT_MS);
      const lazyEpochAfterWait = acq !== undefined && acq.atMs > DDL_WAIT_MS && (lazyArrived || s.shape === "lazy_after_build" || s.shape === "lazy_before_deadline");
      if (lazyArrived || lazyEpochAfterWait) {
        add(
          KNOWN_LAZY_PREPARE,
          `holder ended at ${endAt} ms (> ${DDL_WAIT_MS}), yet DDL committed at ${at} ms (acq=${acq?.atMs} ms, arrivals=${JSON.stringify(r.retryPreparedArrivals)})`,
        );
      } else {
        add(
          "ddl committed despite holder past wait deadline (waitBounded / m24e_red_pause)",
          `holder ended at ${endAt} ms (> ${DDL_WAIT_MS}), yet DDL committed at ${at} ms (acq=${acq?.atMs} ms)`,
        );
      }
    }
  }

  return findings;
}

export async function lockBuildWoundSeed(seed: number): Promise<BuildWoundReport> {
  const script = buildWoundScript(seed);
  const run = await runBuildWoundScript(script);
  const findings = checkBuildWoundRun(run);
  return { run, findings };
}
