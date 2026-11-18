#!/usr/bin/env node
// 欠陥を 1 つずつ戻して、乱択の検査が見つけるかを表にする (計画書の Plan of Work の 5)。
//
//   node scripts/fault-table.mjs --to 40 --procs 8 --out /tmp/fault-table.md
//   node scripts/fault-table.mjs --to 40 --only ignoreTableLock,repinOnRestore
//   node scripts/fault-table.mjs --to 40 --out /tmp/fault-table.md --resume    (表にもうある欠陥は飛ばして、続きから)
//
// 1 回の vitest の実行には、時間の上限がある (--limit 秒、既定 900)。欠陥のせいで、同期の無限ループに入って止まる実行がある
// (試験の制限時間は、イベントループが回らないと効かない)。上限を超えた実行は、プロセスのグループごと止め、表に「止まった」と書く。
// 表は、欠陥 1 つごとに書き足す。途中で止めても、そこまでの行は残る。
//
//   node scripts/fault-table.mjs --to 100 --procs 2 --harness move-returns,move-chains --name "generator 10" --only rehandFinished,childAcceptsStale
//       (生成器 10 の試験だけを数える。move-returns には、seed ごとの試験の組が 3 つある)
//
// 欠陥のスイッチ (src/types.ts の Faults、src/client/spans.ts の spanFaults、src/client/db.ts の ClientFaults) を、環境変数
// FAULT で 1 つずつ入れ (test/sim.ts の injectedFaults)、乱択の検査の seed ごとの試験を、同じ seed の範囲で流す。
// `a+b` と書いた欠陥は、2 つのスイッチを一緒に入れる (1 つでは何も破らず、組でだけ欠陥になるもの)。
// 「見つけた」は、その欠陥を入れたときに落ちた試験の数である。欠陥を入れない行 (none) で落ちる数が、検査そのものの誤りの数になる。
// 作業ツリーで流すと、途中の編集が混ざる。コミットした版の worktree で流す。
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { availableParallelism, tmpdir } from "node:os";
import { join } from "node:path";

const args = process.argv.slice(2);
const flag = (name, d) => {
  const i = args.indexOf(name);
  return i < 0 ? d : args[i + 1];
};
const from = Number(flag("--from", "1"));
const to = Number(flag("--to", "40"));
const procs = Number(flag("--procs", String(Math.max(1, availableParallelism() - 2))));
const outFile = flag("--out", null);
const only = flag("--only", null)?.split(",");
const limitMs = Number(flag("--limit", "900")) * 1000;
const resume = args.includes("--resume");
// --name <正規表現> で、名前がそれに当たる seed ごとの試験だけを数える。
const nameFilter = flag("--name", null);

/**
 * 欠陥のスイッチ。triggerCapture は欠陥ではなく、遅い経路を使わせるだけである (見つからないのが正しい)。
 * dmlAtT と dmlSkipsClock、secondDmlNewSince と secondDmlNewSpanSince は、2 つの守りの片方ずつを外す。1 つだけ入れても
 * もう片方の守りが止めるので、欠陥にならない (見つからないのが正しい。2 つ揃えた試験は test/counterexamples.test.ts にある)。
 */
const SHARD = [
  "autoIgnoresUniqueIntents", "ddlIgnoresIntents", "childKeepsOldSchema", "noSchemaRecheck", "noWriteSetLimit", "noRealtimeBump",
  "anchorNoAbsorb", "skipReadOnlyPrepare", "refreshNoBump", "predicateProtected", "ignoreIntentsInValidation", "readerTimeoutPass",
  "hlcNoCeiling", "rowwiseUndo", "pushAfterDecide", "applyAfterMoved", "triggerCapture", "dropIntentsOnMove", "servePastMove",
  "ignoreFence", "staleWideRead", "finishWithoutClock", "noRangeFloor", "ignoreTableLock", "publishWithoutClock", "validateFromT", "trustLocks",
  "phase2BeforeSync", "dropNoLowWater", "gcUndone", "flushPastIntents", "unchangedIgnoresIntents", "commitIgnoresDigest", "prepareKeepsFirst",
  "lockedReadAtT", "dmlAtT", "dmlSkipsClock", "woundPrepared", "prepareWaits",
  // Meta が読むスイッチ (同じ Faults にある)。commitWithoutAcks は Worker の側にもあり、test/sim.ts の injectedFaults が両方に入れる。
  "commitAfterAbort", "commitWithoutAcks", "overlappingTransitions", "ddlDuringMove", "moveDuringDdl",
  // 子が移動を進める手順のスイッチ (段 4)。
  "endBeforeDrained", "pullWithoutEpoch",
  // 表ごとの epoch のスイッチ (docs/design-catalog-epoch.md の「表ごとの epoch」、M24)。epochOnPrepare と indexAsObject は、畳み込みが読む。
  "epochOnPrepare", "indexAsObject", "writeComparesRead", "applyRefusesAll", "applyRefusesTouched",
  "globalDdlFloor", "restoreAllTables", "noFloorOnChange", "ddlFloorAtApply", "refreshIgnoresSchema", "prepareIgnoresLocks", "noLockAtFence",
  // 取引の lease のスイッチ (docs/design-lock-lease.md、M25)。
  "perShardLockTtl", "localLockLease", "leaseIgnoresEpoch",
  // ロックを与える判断と fence のスイッチ (docs/design-catalog-epoch.md の「ロックを与える判断と fence」、M24c)。indexDdlUnfenced と
  // woundWithoutRestart は、Meta が読む。
  "lockGateWritesOnly", "indexDdlUnfenced", "lockDuringDdlWait", "woundWithoutRestart", "holdsOnlyHere",
  // 移動の要求と応答が、その移動より後に届くときの規則のスイッチ (docs/design-move-messages.md、M5d、計画書の不変条件 15)。見つけるのは
  // 生成器 10 (test/move-returns.test.ts と test/move-chains.test.ts の「generator 10」。--harness と --name で選ぶ)。
  // markBeforeWrite と bootMarksDiffer は、それだけでは何も破らない (見つからないのが正しい)。親の規則を外す rehandFinished との組で欠陥になる。
  "rehandFinished", "childAcceptsStale", "finishIncomingByInterval", "finishedAsRefusal", "askOnce", "markBeforeWrite", "bootMarksDiffer",
  "rehandFinished+markBeforeWrite", "rehandFinished+bootMarksDiffer",
  // 行ロックを運ぶ規則のスイッチ (docs/design-refresh-across-move.md の不変条件 F、M23e)。見つけるのは生成器 8 (test/placement-differential.test.ts の
  // 「generator 8」。--harness placement-differential --name "generator 8" で選ぶ)。
  "locksStayOnMove", "relockOnRenew", "freshCarriedLease", "renewNotForwarded", "unlockNotForwarded", "noEarlyUnlock", "carriedInMemory",
  // 行ロックを運ぶ規則のうち、M23n が確かめたもの (docs/design-refresh-across-move.md の「不変条件 F の残り」)。earlyRenewUngated と
  // forwardBeforeStored は、先に届いた延長の印。forwardToAllRecords、keepReturnedRecords、skipLockOnlyGroups は、実装が M23e に足した規則 1 から 3。
  // keepReturnedRecords は安全を破らない (無駄な転送の往復だけ)。生成器 8 の return の形の、戻ってきたロックの転送の確かめが見つける。
  "earlyRenewUngated", "forwardBeforeStored", "forwardToAllRecords", "keepReturnedRecords", "skipLockOnlyGroups",
  // 入口の尋ね直しと、文の期限のシャードの側のスイッチ (docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」、M23p)。
  // 見つけるのは生成器 11、14、15、16 (`--harness history --name "generator 1[1456]"`)。
  "enterRefusesUnarrived", "reaskAtOnce", "reaskConflict", "noShardDeadline", "reaskAtOnce+reaskConflict",
  // 分け直された、ロックを取って読んだ範囲を、新しい持ち主が確かめる規則のスイッチ (docs/design-refresh-across-move.md の「不変条件 F の残り」の
  // 「Worker の側の規則 (M23o)」の 4)。
  "trustCarriedLock", "requireCarriedLock",
];
const OTHER = [
  "rowSpanDespiteUnique", "repinOnRestore", "replayAcrossSchemaChange", "dropWithoutGuard", "noImplicitCommit", "ddlAfterFailedCommit",
  "publishBeforeBackfill", "checkBeforePrepare", "scanSkipsEmpty", "guardFromCommitTs",
  "lockedReadsSkipValidation", "secondDmlNewSince", "secondDmlNewSpanSince",
  // 表ごとの epoch の、Worker の側のスイッチ (M24)。
  "globalSchemaEpoch", "viewDepsOnly", "writeDepsOnlyWritten", "doomOnSchemaChange",
  // 行ロックを持つ取引と DDL のスイッチ (M24 の m24_retry)。
  "noWound", "noRetryAfterWound", "retryRestartsBudget", "retrySameEpoch", "renewRelocks",
  // Worker の文と範囲表のスイッチ (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 A。M23f、M19、M23i)。
  "claimAtSend", "recheckResendsOnly", "keepAnswersOnReplan", "keepStaleAnswer", "noRehome",
  // Worker 側の残りのスイッチ (同じ文書の「Worker 側の残り (2026-11-17)」。M23k、M23m、1 つの取引の文を並べること)。見つけるのは生成器 9 から 12
  // (`--harness history --name "generator (9|11)"`、`--harness late-abort`、`--harness overlapping-statements`)。noBufferCheck は、それだけでは
  // 何も破らない (行ごとに溜めるので。見つからないのが正しい)。シャードごとに溜める writesByShard との組で欠陥になる。
  "writesByShard", "rehomeAtCommitOnly", "rehomedWriteFromNow", "noBufferCheck", "writesByShard+noBufferCheck",
  "rerouteCount", "retryWithoutProgress", "overlapStatements",
  // 行ロックを失った取引の COMMIT のスイッチ (同じ節の 4。M24d)。Worker の 3 つと、シャードの 4 つ (types.ts の Faults にある)。見つけるのは
  // 生成器 13 (`--harness ddl-lock-restarts`)、生成器 10 (`--harness late-abort`。ownAbortedIntentConflicts)、生成器 8 (prepareReleasesLocks)。
  "commitNoWound", "commitWaitsFence", "retrySameCommitId",
  "commitNoHold", "commitGrantUnvalidated", "prepareReleasesLocks", "ownAbortedIntentConflicts", "anchorSkipsHold", "regrantAfterEnd",
  // 文の期限の、Worker の側のスイッチ (M23p の CUT = 1 と、KIND 4 の SHARED)。見つけるのは生成器 16。
  "workerCutsWait", "innerCommitOwnDeadline",
  // 行ロックを取って読んだ範囲の分け直しのスイッチ (docs/design-refresh-across-move.md の「不変条件 F の残り」の「Worker の側の規則 (M23o)」)。
  // 見つけるのは生成器 8 と 9 (`--harness placement-differential --name "generator 8"`、`--harness history --name "generator 9"`)。
  "refuseMovedLockedRead", "dropSinceOnRehome", "rehomeOnlyAtFollow", "replaceParentInLockShards",
];
const FAULTS = ["none", ...(only ?? [...SHARD, ...OTHER])];
const ALL_HARNESSES = ["test/replay.test.ts", "test/history.test.ts", "test/ddl-concurrent.test.ts"];
// --harness replay,history で、流す検査を選ぶ。
const HARNESSES = flag("--harness", null)?.split(",").map((h) => `test/${h}.test.ts`) ?? ALL_HARNESSES;

const children = [];
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, () => {
    for (const c of children) killGroup(c);
    process.exit(130);
  });
}

/** 子と、子が起こした vitest の作業プロセスを、まとめて止める。子は自分のプロセスのグループで起こしてある。 */
function killGroup(child) {
  try {
    process.kill(-child.pid, "SIGKILL");
  } catch {
    // もう終わっている
  }
}

/** 1 つの欠陥と 1 つの検査を、seed の範囲を分けて並べて流す。落ちた試験の数、全部の数、落ちた seed、止まった実行の数を返す。 */
async function run(fault, file) {
  const out = mkdtempSync(join(tmpdir(), "fault-table-"));
  const chunks = Math.min(procs, to - from + 1);
  const size = Math.ceil((to - from + 1) / chunks);
  const jobs = [];
  const hung = [];
  for (let i = 0; i < chunks; i++) {
    const a = from + i * size;
    const b = Math.min(to, a + size - 1);
    if (a > b) continue;
    const json = join(out, `${i}.json`);
    const names = nameFilter ? `^(?=.*seed \\d+)(?=.*${nameFilter})` : "seed \\d+";
    const argv = ["node_modules/vitest/vitest.mjs", "run", file, "--project", "sim", "--reporter=json", `--outputFile=${json}`, "-t", names];
    const env = { ...process.env, SEEDS: `${a}..${b}` };
    if (fault === "none") delete env.FAULT;
    else env.FAULT = fault;
    jobs.push(new Promise((done) => {
      const child = spawn(process.execPath, argv, { env, stdio: "ignore", detached: true });
      children.push(child);
      const timer = setTimeout(() => {
        hung.push(`${a}..${b}`);
        killGroup(child);
      }, limitMs);
      child.on("exit", () => {
        clearTimeout(timer);
        done(json);
      });
    }));
  }
  let found = 0;
  let total = 0;
  const seeds = new Set();
  for (const json of await Promise.all(jobs)) {
    let report;
    try {
      report = JSON.parse(readFileSync(json, "utf8"));
    } catch {
      continue;
    }
    for (const suite of report.testResults ?? []) {
      for (const t of suite.assertionResults ?? []) {
        if (t.status !== "passed" && t.status !== "failed") continue;
        // 欠陥を自分で入れて、決まった seed で見つかることを確かめる試験は、表に数えない (ほかの seed では落ちるのが正しい)。
        if (/put back|search: seeds/.test(t.fullName)) continue;
        total++;
        if (t.status === "failed") {
          found++;
          const seed = /seed (\d+)/.exec(t.fullName)?.[1];
          if (seed) seeds.add(Number(seed));
        }
      }
    }
  }
  rmSync(out, { recursive: true, force: true });
  return { found, total, seeds: [...seeds].sort((x, y) => x - y), hung };
}

const name = (f) => f.replace(/^test\//, "").replace(/\.test\.ts$/, "");
const header = [
  `seeds ${from}..${to}, project sim. Each cell is failed tests / seeded tests run, then the seeds that failed (first 6).`,
  `"hung a..b" means the run of seeds a..b did not finish within ${limitMs / 1000} s and was killed.`,
  "",
  `| fault | ${HARNESSES.map(name).join(" | ")} |`,
  `|---|${HARNESSES.map(() => "---").join("|")}|`,
];
const cell = (c) => [
  `${c.found}/${c.total}`,
  c.seeds.length ? `(${c.seeds.slice(0, 6).join(", ")}${c.seeds.length > 6 ? ", ..." : ""})` : "",
  c.hung.length ? `hung ${c.hung.join(", ")}` : "",
].filter(Boolean).join(" ");

// 続きから流すときは、表にもうある行を残し、その欠陥は流さない。
const kept = [];
if (resume && outFile) {
  try {
    for (const line of readFileSync(outFile, "utf8").split("\n")) {
      // 組で入れる欠陥の名前は `a+b` である。
      const m = /^\| ([\w+]+) \| /.exec(line);
      if (m && m[1] !== "fault") kept.push({ fault: m[1], line });
    }
  } catch {
    // まだ表がない
  }
}
const lines = [...header, ...kept.map((k) => k.line)];
const write = () => {
  if (outFile) writeFileSync(outFile, lines.join("\n") + "\n");
};
write();
const t0 = Date.now();
for (const fault of FAULTS) {
  if (kept.some((k) => k.fault === fault)) continue;
  const cells = [];
  for (const file of HARNESSES) {
    const r = await run(fault, file);
    cells.push(r);
    process.stderr.write(`${fault} ${file}: ${cell(r)} ${((Date.now() - t0) / 1000).toFixed(0)} s\n`);
  }
  lines.push(`| ${fault} | ${cells.map(cell).join(" | ")} |`);
  write();
}
process.stdout.write(lines.join("\n") + "\n");
