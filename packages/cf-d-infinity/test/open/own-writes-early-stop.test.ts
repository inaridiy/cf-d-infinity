// 取引が書いた後の読取で、単独のときより費用が増える、直していない形 (test/cost/oracle.ts の KNOWN_OWN_WRITES)。
//
// 取引の書いた行は、Region の答えの後に足す (operators.ts の CoprocessorScanOperator)。集約と上位 n 件は、それで費用が変わらない。
// 索引の順に流して Worker が上位 n 件で止める走査 (条件が副問い合わせを持つなど、上位 n 件を Region に任せていないもの) は、後から
// 行を足すと順が崩れるので、Worker が索引を自分で読んで書込を重ねる。順は保たれ、同じ所で止まるが、Region の 1 回の走査が、Worker の
// ページごとの走査になる。
// 直すなら: Region に行のキーも返させ、書いた行を鍵の順の位置に挟む (索引から行のキーを読む走査は、そうしている)。
//
//   OPEN=1 npx vitest run test/open/own-writes-early-stop.test.ts

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { CostBed } from "../cost/harness";
import { spansFromCuts } from "../sim/region-cuts";

describe("取引が書いた後の、途中で止まる走査", () => {
  let bed: CostBed;
  beforeAll(async () => {
    bed = await CostBed.of(
      [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INT, c INT, s TEXT)",
        "CREATE INDEX t_g_c ON t (g, c)",
        `INSERT INTO t VALUES ${Array.from({ length: 600 }, (_, i) => `(${i + 1}, ${i % 3}, ${i}, 'x')`).join(", ")}`,
      ],
      spansFromCuts([]),
    );
  });
  afterAll(() => bed.close());

  it("stream-order: 索引の順に読んで止まる文は、取引が索引の項目を書いた後も、Region に読ませる", async () => {
    const sql = "SELECT a.c FROM t a WHERE a.c >= 590 AND (SELECT count(*) FROM t b WHERE b.c > a.c) < 2 ORDER BY a.g, a.c DESC LIMIT 1";
    const alone = await bed.measure(sql, "auto");
    await bed.begin();
    try {
      // 答えに関わらない行の、索引の項目を書き換える。
      await bed.measure("UPDATE t SET g = 2 WHERE id = 10", "txn");
      const got = await bed.measure(sql, "txn");
      expect(got.outcome).toEqual(alone.outcome);
      expect(got.methods).not.toMatch(/\bscan×/);
      expect(got.rpcs).toBeLessThanOrEqual(alone.rpcs);
    } finally {
      await bed.end("ROLLBACK");
    }
  });
});
