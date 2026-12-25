// 取引が書いた後の読取の、費用の上限と答え (test/cost/oracle.ts の runOwnWrites)。
//
// 取引の確定していない書込が読む範囲に掛かると、Region はその書込を知らない。Region には書いた鍵を読み飛ばさせ (計画の
// excludeKeys)、Worker が自分の書いた行に同じ条件・式・集約・上位 n 件を当てて、Region の答えに足す (operators.ts の
// ownWritesUnder)。押し下げは止めない。生成した文で、次を確かめる。比べる相手は、取引を確定した後の同じデータと、そこから
// 書いた鍵を消したデータ (Region が読むのはこれ) とに、同じ文を単独で流したときの、大きい方:
// - 読む行は、単独のときの行 + 取引が書いた鍵の数まで
// - RPC は、単独のときを超えない
// - 読み飛ばす鍵の一覧は、1 回の要求で 256 KiB まで
// - 答えは、同じ取引を流した SQLite と同じ
// 決まった形 (鍵の形、書込の種類、上限を超えたとき) は test/own-writes-pushdown.test.ts。索引の順に流して Worker が止める走査は、まだ
// 単独のときより費用が増える (test/cost/oracle.ts の KNOWN_OWN_WRITES、再現は test/open/own-writes-early-stop.test.ts)。
//
//   node scripts/sweep.mjs test/reads-after-own-writes.test.ts 1 40

import { describe, expect, it } from "vitest";
import { KNOWN_OWN_WRITES, runOwnWrites } from "./cost/oracle";

const SEEDS = (process.env.OWN_WRITES_SEEDS ?? "1,2,3,4").split(",").map(Number);

describe("取引が書いた後の読取", () => {
  for (const seed of SEEDS)
    it(`seed ${seed}: 読む行と RPC が単独のときを超えず、答えが SQLite と同じ`, async () => {
      const { findings: all, selects, staged } = await runOwnWrites(seed);
      // 直していない形 (KNOWN_OWN_WRITES) の費用は落とさない。答えの違いと、読み飛ばす鍵の一覧の大きさは、いつも落とす。
      const findings = all.filter((f) => f.kind === "answer" || f.kind === "exclude" || !(f.cause in KNOWN_OWN_WRITES));
      // 書込も読取も流れていなければ、何も確かめていない。
      expect(selects).toBeGreaterThan(10);
      expect(staged).toBeGreaterThan(0);
      const byCause = new Map<string, number>();
      for (const f of findings) byCause.set(`${f.kind} (${f.cause})`, (byCause.get(`${f.kind} (${f.cause})`) ?? 0) + 1);
      const summary = [...byCause].sort((a, b) => b[1] - a[1]).map(([k, n]) => `${k} × ${n}`).join("\n");
      const first = findings.slice(0, 3).map((f) => `${f.kind} (${f.cause})\n  ${f.sql}\n  ${f.detail}`).join("\n");
      expect(findings.length, `${selects} 文のうち:\n${summary}\n\n${first}`).toBe(0);
    }, 120_000);
});
