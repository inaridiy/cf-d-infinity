// 取引が書いた後の読取の、費用の上限と答え (直していない。test/cost/oracle.ts の runOwnWrites)。
//
// 取引の確定していない書込が読む範囲に掛かると、今は Coprocessor を使わず、Worker が自分で読んで書込を重ねる。主キーの
// 範囲や順の読取は表を読み切り、条件や集約や上位 n 件も Worker が行を受け取って評価する。直した後は、Region が書いた鍵を
// 読み飛ばし、Worker が自分の行を足す。そのときに守る上限を、ここで確かめる。比べる相手は、取引を確定した後の同じデータで、
// 同じ文を単独に流したとき:
// - 読む行は、単独のときの行 + 取引が書いた鍵の数まで
// - RPC は、単独のときを超えない
// - 読み飛ばす鍵の一覧は、1 回の要求で 256 KiB まで
// - 答えは、同じ取引を流した SQLite と同じ
// 今は、費用オラクルの KNOWN_TXN の形 (主キーの範囲と順、相関の副問い合わせ) と、ほかの多くの形で落ちる。
//
//   OPEN=1 npx vitest run test/open/reads-after-own-writes.test.ts
//   OPEN=1 node scripts/sweep.mjs test/open/reads-after-own-writes.test.ts 1 40

import { describe, expect, it } from "vitest";
import { runOwnWrites } from "../cost/oracle";

const SEEDS = (process.env.OWN_WRITES_SEEDS ?? "1,2,3,4").split(",").map(Number);

describe("取引が書いた後の読取", () => {
  for (const seed of SEEDS)
    it(`seed ${seed}: 読む行と RPC が単独のときを超えず、答えが SQLite と同じ`, async () => {
      const { findings, selects, staged } = await runOwnWrites(seed);
      // 書込も読取も流れていなければ、何も確かめていない。
      expect(selects).toBeGreaterThan(10);
      expect(staged).toBeGreaterThan(0);
      const byCause = new Map<string, number>();
      for (const f of findings) byCause.set(`${f.kind} (${f.cause})`, (byCause.get(`${f.kind} (${f.cause})`) ?? 0) + 1);
      const summary = [...byCause].sort((a, b) => b[1] - a[1]).map(([k, n]) => `${k} × ${n}`).join("\n");
      const first = findings.slice(0, 3).map((f) => `${f.kind} (${f.cause})\n  ${f.sql}\n  ${f.detail}`).join("\n");
      expect(findings.length, `${selects} 文のうち:\n${summary}\n\n${first}`).toBe(0);
      // 答えの違いは、今もあってはならない。
      expect(findings.filter((f) => f.kind === "answer")).toEqual([]);
    }, 120_000);
});
