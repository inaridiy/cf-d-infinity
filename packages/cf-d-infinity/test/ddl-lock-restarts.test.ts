// 生成器 13 (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の「まだない生成器」の 13)。行ロックを持つ取引の
// シャードの再起動と、DDL (未解決の問題 59、モデル specs/m24d_commit_at_fence.qnt)。
//
// test/ddl-lock-holders.ts の生成器 9 (test/ddl-concurrent.test.ts の 9) の台本に、DDL を始める直前の再起動を足す (restartScript)。
// 再起動するのは、holder の 1 つが DDL の前に取ったロックの、r1 の行のシャードである。その holder は、6 割で r2 も DDL の前に書くので、
// 2 シャードの置き場所では、r1 と r2 のロックを別のシャードに持ち、片方だけを失うことがある (問題 59 の形。commitAtFenceShape)。2 割で、
// 再起動の後に別の接続が r1 を書く (ロックの消えた行。M24d の VALIDATE_FIRST)。
//
// 判定 (checkRun の生成器 13 の分。M24c の asSqlite に M24d が足した 1 つと、M24d の holderSurvives、noReblock、VALIDATE_FIRST)。
//   - holder が失敗してよいのは、失敗した文を送った時にロックを全部失っていたときと、ロックの消えた行を別の接続が書いたときだけである。
//     ロックを 1 つでも持ち続けた holder は、DDL のために失敗しない。
//   - DDL が SQLITE_BUSY になってよいのは期限の時で、holder が 5 秒より後まで終わらなかったときだけである。DDL が、holder の終わりより
//     前に確定してよいのは、確定の時に、その holder がロックを全部失っていたときだけである。
//   - 全部のシャードが prepare を適用した後の遷移を取り消させてよいのは、ロックを全部失った holder がいるときだけである (案 A)。
//   - 1 つの COMMIT は、書いた行のシャードごとに、高々 1 度しか DDL を取り消させない。検証の競合で失敗した COMMIT は、取り消させない。
// 再起動は、そのシャードのロックを失わせる故障なので、実行の間 (置き場所) では比べない。
// 既定の実行では、既知の未解決の欠陥 (ddl-lock-holders.ts の KNOWN_BUILD_WITHDRAWN。test/open/build-withdrawn-past-its-wait.test.ts) を
// 数えて伏せる。OPEN=1 では伏せない。
import { describe, expect, it } from "vitest";
import { commitAtFenceShape, KNOWN_BUILD_WITHDRAWN, lockRestartSeed, type SeedReport } from "./ddl-lock-holders";
import { seedsOr } from "./sim";

const OPEN = Boolean(process.env.OPEN);
const masked = (kind: string) => !OPEN && kind === KNOWN_BUILD_WITHDRAWN;

const defaults = Array.from({ length: 32 }, (_v, i) => i + 1);
const runs = new Map<number, Promise<SeedReport>>();
const once = (seed: number) => {
  if (!runs.has(seed)) runs.set(seed, lockRestartSeed(seed));
  return runs.get(seed)!;
};

describe("generator 13: a restart takes a lock-holding transaction's row locks on one shard while a DDL on its table runs (M24d)", () => {
  for (const seed of seedsOr(defaults)) {
    it(`answers as SQLite does, given the restart (seed ${seed})`, async () => {
      const r = await once(seed);
      const h = r.script.restart!;
      const txns = r.script.txns.map((t) => `${t.name} ${t.role} ${t.immediate ? "BEGIN IMMEDIATE" : "BEGIN"}${t.early2 ? " two locks" : ""} ends at ${t.endAt}`).join(", ");
      // TALLY=1 で、seed ごとの見つけたものを 1 行ずつ出す (seed の範囲を流して数えるため)。
      if (process.env.TALLY) console.info(`TALLY generator 13 seed ${seed}: ${JSON.stringify([...new Set(r.findings.map((f) => f.kind))])} shape59 ${r.runs.filter(commitAtFenceShape).length}`);
      expect(r.findings.filter((f) => !masked(f.kind)).map((f) => `${f.kind}: ${f.detail}`), `${r.script.ddl}: ${txns}; restart ${h.holder}${h.otherWrite ? " and another write" : ""}`).toEqual([]);
    }, 120_000);
  }
  it("reaches the shape of problem 59: a holder keeps one lock on a shard and loses the other to a restart, and commits during the DDL", async () => {
    const all = await Promise.all(defaults.map(once));
    const flat = all.flatMap((r) => r.runs);
    const coverage = {
      commitAtFence: flat.filter(commitAtFenceShape).length,
      otherWrite: flat.filter((r) => r.otherWrote).length,
      oneShardLostAll: flat.filter((r) => r.shards === 1 && r.restarted).length,
      commitWounds: flat.filter((r) => r.woundLog.some((w) => /COMMIT/.test(w.reason))).length,
      masked: all.flatMap((r) => r.findings).filter((f) => masked(f.kind)).length,
    };
    console.info(`generator 13: ${flat.length} runs; ${JSON.stringify(coverage)}`);
    expect({ commitAtFence: coverage.commitAtFence > 0, otherWrite: coverage.otherWrite > 0, commitWounds: coverage.commitWounds > 0 }).toEqual({ commitAtFence: true, otherWrite: true, commitWounds: true });
    // 伏せている欠陥が、既定の seed で実際に起きていることを見る (seed 3 と 27)。起きなくなったら、直ったか、検査がその形を作らなくなった。
    // seed を選んで流したときと OPEN=1 のときは見ない。
    if (!OPEN && !process.env.SEEDS) expect(coverage.masked, "KNOWN_BUILD_WITHDRAWN").toBeGreaterThan(0);
  });
});
