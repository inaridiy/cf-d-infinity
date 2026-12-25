// 取引が書いた後の読取で、単独のときより費用が増える、直していない 2 つの形 (test/cost/oracle.ts の KNOWN_OWN_WRITES)。
//
// 取引の書いた行は、Region の答えの後に足す (operators.ts の CoprocessorScanOperator)。集約と上位 n 件は、それで費用が変わらない。
// 途中で止まる走査では、足す位置で費用が変わる:
// - stops-early: 並びを決めずに途中で止まる文 (EXISTS、ORDER BY のない LIMIT) で、当たる行が取引の書いた行だけのとき。Region は
//   書いた鍵を除いた行を全部読んでから「当たる行は無い」と答え、その後で書いた行が当たる。単独なら、最初の数行で止まる。
// - stream-order: 索引の順に流して Worker が上位 n 件で止める走査 (条件が副問い合わせを持つなど、上位 n 件を Region に任せて
//   いないもの)。後から行を足すと順が崩れるので、Worker が索引を自分で読んで書込を重ねる。順は保たれ、同じ所で止まるが、Region の
//   1 回の走査が、Worker のページごとの走査になる。
// 直すなら: 流す走査は、Region に行のキーも返させ、書いた行を鍵の順の位置に挟む (索引から行のキーを読む走査は、そうしている)。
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

  it("stops-early: 当たる行が書いた行だけの EXISTS は、表を読み切らない", async () => {
    await bed.begin();
    try {
      await bed.measure("UPDATE t SET s = NULL WHERE id <= 3", "txn");
      const got = await bed.measure("SELECT EXISTS (SELECT 1 FROM t a WHERE a.s IS NULL)", "txn");
      expect(got.outcome).toEqual({ rows: [[{ tag: "int", value: 1n }]] });
      // 単独なら、最初の行で止まる。
      expect(got.rows).toBeLessThanOrEqual(100);
    } finally {
      await bed.end("ROLLBACK");
    }
  });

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
