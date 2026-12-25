// ReadSpan 健全性・最小性・Savepoint Write-Skew 防止の機械的オラクルテスト。
//
// 検証する 3 つの不変条件:
// 1. Delete/Corrupt-outside-ReadSpan 再実行検証:
//    任意の SELECT / INSERT / UPDATE / DELETE 実行後、記録された ReadSpan 和集合の「外側」にある
//    全 KV エントリを削除または破壊して再実行しても、結果・エラーが 1 ビットも変わらないこと。
// 2. 非重複点 UPDATE / DELETE の ReadSpan 互いに素検証:
//    異なる PK や異なるテーブルの点 UPDATE / DELETE が DATA_KEYSPACE_SPAN 全走査に落ちず、
//    厳密に互いに素な ReadSpan のみを記録すること。
// 3. Savepoint Write-Skew 防止検証:
//    T1 がキーを観測した後に SAVEPOINT 巻き戻し (明示 ROLLBACK TO または ConstraintError による
//    文単位ロールバック) を行っても、観測済み ReadSpan は保持され続け、並行 T2 の当該キー削除と
//    同時にコミットできない (ConflictError) こと。

import { describe, expect, it } from "vitest";
import { ConflictError, ConstraintError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { compareStrictResults } from "./oracle/sqlite-oracle";
import {
  InMemTxnClient,
  VIRTUAL_REGION_SPANS,
  spanSetsOverlap,
} from "./sim/inmem-txn";

async function assertReadSpanSoundness(
  baseClient: InMemTxnClient,
  sql: string,
  opts: { expectMutatedOutside?: boolean; sortMode?: "nosort" | "rowsort" } = {},
): Promise<void> {
  // 元の状態を複製して 1 回目を実行し、記録された ReadSpan と結果/エラーを得る
  const runClient = baseClient.cloneState();
  const runEngine = new SqlEngine(runClient);

  let origRes: Awaited<ReturnType<SqlEngine["run"]>> | undefined;
  let origErr: Error | undefined;
  try {
    origRes = await runEngine.run(sql);
  } catch (e) {
    origErr = e as Error;
  }
  const recordedSpans = runClient.getLastReadSpans();

  // Delete-outside-ReadSpan と Corrupt-outside-ReadSpan の両方で再実行検証!
  for (const mode of ["delete", "corrupt"] as const) {
    const { client: mutatedClient, mutatedCount } = baseClient.cloneWithMutatedOutsideSpans(
      recordedSpans,
      mode,
    );
    if (opts.expectMutatedOutside) {
      expect(
        mutatedCount,
        `expected at least 1 KV entry outside ReadSpans for SQL (${mode}):\n${sql}`,
      ).toBeGreaterThan(0);
    }
    const reEngine = new SqlEngine(mutatedClient);

    let reRes: Awaited<ReturnType<SqlEngine["run"]>> | undefined;
    let reErr: Error | undefined;
    try {
      reRes = await reEngine.run(sql);
    } catch (e) {
      reErr = e as Error;
    }

    if (origErr) {
      expect(
        reErr,
        `re-execution (${mode}) should throw same error as original (${origErr.message}) for:\n${sql}`,
      ).toBeDefined();
      expect(reErr!.name).toBe(origErr.name);
      continue;
    }
    if (reErr) {
      throw new Error(
        `re-execution (${mode} outside ReadSpan) failed unexpectedly for:\n${sql}\nError: ${reErr.message}`,
      );
    }
    expect(reRes!.changes, `changes mismatch (${mode}) for:\n${sql}`).toBe(origRes!.changes);
    const cmp = compareStrictResults(origRes!, reRes!, { sortMode: opts.sortMode ?? "nosort" });
    if (!cmp.ok) {
      throw new Error(`ReadSpan unsound (${mode} outside ReadSpan) for:\n${sql}\nDiff: ${cmp.diff}`);
    }
  }
}

describe("ReadSpan soundness, minimal DML spans, and Savepoint write-skew oracle", () => {
  it("preserves identical results/errors when all KV entries outside recorded ReadSpans are deleted or corrupted", async () => {
    const baseClient = new InMemTxnClient({ regionSpans: VIRTUAL_REGION_SPANS, maxBatchRows: 3 });
    const setupEngine = new SqlEngine(baseClient);

    await setupEngine.run(
      "CREATE TABLE t1 (id INTEGER PRIMARY KEY, u TEXT UNIQUE, cat TEXT, v INTEGER NOT NULL DEFAULT 0)",
    );
    await setupEngine.run("CREATE INDEX idx_t1_cat ON t1 (cat, v DESC)");
    await setupEngine.run(
      "CREATE TABLE t2 (k TEXT, seq INTEGER, note TEXT, PRIMARY KEY (k, seq)) WITHOUT ROWID",
    );
    await setupEngine.run("CREATE TABLE t3 (name TEXT UNIQUE, score INTEGER)");

    await setupEngine.run(`
      INSERT INTO t1 VALUES
        (1, 'u1', 'a', 10),
        (2, 'u2', 'a', 20),
        (3, 'u3', 'b', 30),
        (4, 'u4', 'b', 40),
        (5, 'u5', 'c', 50),
        (6, 'u6', 'c', 60)
    `);
    await setupEngine.run(`
      INSERT INTO t2 VALUES
        ('k1', 1, 'n1'),
        ('k1', 2, 'n2'),
        ('k2', 1, 'n3'),
        ('k3', 1, 'n4')
    `);
    await setupEngine.run("INSERT INTO t3 VALUES ('x1', 100), ('x2', 200), ('x3', 300)");

    // 点参照・索引走査・カバーリング索引・JOIN・DML (すべて ReadSpan 外に多数の非対象 KV が存在する!)
    const narrowStatements: string[] = [
      // SELECT (PK 点参照 / PK IN / UNIQUE 索引 / グローバル索引 / WITHOUT ROWID 接頭辞)
      "SELECT id, u, v FROM t1 WHERE id = 2",
      "SELECT id, u, v FROM t1 WHERE id IN (1, 5) ORDER BY id",
      "SELECT id, u FROM t1 WHERE u = 'u3'",
      "SELECT id, u, v FROM t1 WHERE u = 'u4'",
      "SELECT cat, v FROM t1 WHERE cat = 'b' ORDER BY v DESC",
      "SELECT id, cat, v FROM t1 WHERE cat = 'a' AND v >= 15 ORDER BY id",
      "SELECT k, seq, note FROM t2 WHERE k = 'k1' ORDER BY seq",
      "SELECT k, seq, note FROM t2 WHERE k = 'k2' AND seq = 1",
      // INSERT (成功・UNIQUE 衝突・PK 衝突・UPSERT)
      "INSERT INTO t1 VALUES (99, 'u99', 'z', 999) RETURNING id, u, v",
      "INSERT INTO t1 VALUES (1, 'u_dup', 'z', 1)",
      "INSERT INTO t1 VALUES (98, 'u2', 'z', 1)",
      "INSERT INTO t1 VALUES (2, 'u2', 'a', 222) ON CONFLICT (id) DO UPDATE SET v = excluded.v RETURNING id, v",
      // UPDATE (PK 点更新 / UNIQUE 索引経由更新)
      "UPDATE t1 SET v = v + 5 WHERE id = 2 RETURNING id, v",
      "UPDATE t1 SET v = 777 WHERE u = 'u3' RETURNING id, u, v",
      "UPDATE t2 SET note = 'changed' WHERE k = 'k2' AND seq = 1 RETURNING k, seq, note",
      // DELETE (PK 点削除 / UNIQUE 索引経由削除)
      "DELETE FROM t1 WHERE id = 4 RETURNING id, u",
      "DELETE FROM t1 WHERE u = 'u5' RETURNING id, u",
      "DELETE FROM t2 WHERE k = 'k3' AND seq = 1 RETURNING k, seq",
      // 多区間 exactHeaderMatched Coprocessor (PartialAgg / TopN) が readSpans 外を読まないこと
      "SELECT count(*), sum(v) FROM t1 WHERE id IN (2, 5)",
      "SELECT id, v FROM t1 WHERE id IN (1, 3, 5) ORDER BY v DESC LIMIT 2",
      "INSERT INTO t1 VALUES (10, 'u10', 'c', 100) RETURNING id, v",
      "INSERT INTO t1 VALUES (1, 'u1', 'a', 999) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE t1.v < excluded.v RETURNING id, v",
    ];

    for (const sql of narrowStatements) {
      await assertReadSpanSoundness(baseClient, sql, { expectMutatedOutside: true });
    }

    // 広域走査を含むクエリ (PartialAgg / TopN / JOIN / Subquery) でも ReadSpan 外削除・破壊に耐えること
    const wideStatements: string[] = [
      "SELECT count(*), sum(v), min(v), max(v) FROM t1",
      "SELECT cat, count(*), sum(v) FROM t1 GROUP BY cat ORDER BY cat",
      "SELECT id, v FROM t1 ORDER BY v DESC LIMIT 3",
      "SELECT t1.id, t3.score FROM t1 JOIN t3 ON t1.v * 10 = t3.score ORDER BY t1.id",
      "SELECT id FROM t1 WHERE v > (SELECT avg(v) FROM t1) ORDER BY id",
    ];
    for (const sql of wideStatements) {
      await assertReadSpanSoundness(baseClient, sql, { expectMutatedOutside: false });
    }
  });

  it("produces strictly disjoint ReadSpans for non-overlapping point UPDATE and DELETE statements", async () => {
    const baseClient = new InMemTxnClient({ regionSpans: VIRTUAL_REGION_SPANS });
    const setupEngine = new SqlEngine(baseClient);
    await setupEngine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE, v INTEGER)");
    await setupEngine.run("CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)");
    await setupEngine.run("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)");
    await setupEngine.run("INSERT INTO other VALUES (1, 100), (2, 200)");

    const captureSpans = async (sql: string) => {
      const c = baseClient.cloneState();
      const eng = new SqlEngine(c);
      await eng.run(sql);
      return c.getLastReadSpans();
    };

    // 1. 同一テーブルの異なる PK への UPDATE は ReadSpan が完全に互いに素であること!
    const upd1 = await captureSpans("UPDATE t SET v = 11 WHERE id = 1");
    const upd2 = await captureSpans("UPDATE t SET v = 22 WHERE id = 2");
    expect(upd1.length).toBeGreaterThan(0);
    expect(upd2.length).toBeGreaterThan(0);
    expect(spanSetsOverlap(upd1, upd2)).toBe(false);

    // 2. 同一テーブルの異なる PK への DELETE も ReadSpan が完全に互いに素であること!
    const del1 = await captureSpans("DELETE FROM t WHERE id = 1");
    const del2 = await captureSpans("DELETE FROM t WHERE id = 2");
    expect(del1.length).toBeGreaterThan(0);
    expect(del2.length).toBeGreaterThan(0);
    expect(spanSetsOverlap(del1, del2)).toBe(false);

    // 3. 異なるテーブルの同じ PK=1 への UPDATE / DELETE も ReadSpan が完全に互いに素であること!
    const updOther1 = await captureSpans("UPDATE other SET v = 101 WHERE id = 1");
    const delOther1 = await captureSpans("DELETE FROM other WHERE id = 1");
    expect(spanSetsOverlap(upd1, updOther1)).toBe(false);
    expect(spanSetsOverlap(del1, delOther1)).toBe(false);

    // 4. 異なる UNIQUE キーへの UPDATE も互いに素であること!
    const updU1 = await captureSpans("UPDATE t SET v = 111 WHERE u = 'a'");
    const updU2 = await captureSpans("UPDATE t SET v = 222 WHERE u = 'b'");
    expect(spanSetsOverlap(updU1, updU2)).toBe(false);

    // 5. Serializable 検証有効時、異なる PK への並行点 UPDATE は衝突せず両方コミットできること!
    const concClient = new InMemTxnClient({
      regionSpans: VIRTUAL_REGION_SPANS,
      enforceSerializable: true,
    });
    const engA = new SqlEngine(concClient);
    const engB = new SqlEngine(concClient);
    await engA.run("CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER)");
    await engA.run("INSERT INTO p VALUES (1, 10), (2, 20)");

    await engA.run("BEGIN");
    await engB.run("BEGIN");
    await engA.run("UPDATE p SET v = 11 WHERE id = 1");
    await engB.run("UPDATE p SET v = 22 WHERE id = 2");
    await engA.run("COMMIT");
    await engB.run("COMMIT");

    const after = await engA.run("SELECT id, v FROM p ORDER BY id");
    expect(after.rows.map((r) => r.map((v) => (v && v.tag === "int" ? Number(v.value) : null)))).toEqual([
      [1, 11],
      [2, 22],
    ]);
  });

  it("prevents Savepoint write-skew by preserving ReadSpans across rollbackToSavepoint", async () => {
    // ケース A: 明示 SAVEPOINT -> SELECT id=1 -> ROLLBACK TO s -> INSERT id=2 vs 並行 DELETE id=1
    {
      const client = new InMemTxnClient({
        regionSpans: VIRTUAL_REGION_SPANS,
        enforceSerializable: true,
      });
      const t1 = new SqlEngine(client);
      const t2 = new SqlEngine(client);
      await t1.run("CREATE TABLE kv (id INTEGER PRIMARY KEY, v INTEGER)");
      await t1.run("INSERT INTO kv VALUES (1, 100), (99, 999)");

      await t1.run("BEGIN");
      await t2.run("BEGIN");

      await t1.run("SAVEPOINT s");
      const observed = await t1.run("SELECT v FROM kv WHERE id = 1");
      expect(observed.rows.length).toBe(1);
      await t1.run("ROLLBACK TO s");
      await t1.run("RELEASE s");
      // T1 は別キー (id=2) だけを書く
      await t1.run("INSERT INTO kv VALUES (2, 200)");

      // T2 は T1 が savepoint 内で観測した id=1 を削除して先にコミットする
      await t2.run("DELETE FROM kv WHERE id = 1");
      await t2.run("COMMIT");

      // T1 の ReadSpan (id=1) は rollbackToSavepoint 後も保持されているため ConflictError で拒否される!
      await expect(t1.run("COMMIT")).rejects.toThrow(ConflictError);
    }

    // ケース B: INSERT 衝突 (ConstraintError + 文単位 savepoint ロールバック) 後に別キー書込 vs 並行 DELETE id=1
    {
      const client = new InMemTxnClient({
        regionSpans: VIRTUAL_REGION_SPANS,
        enforceSerializable: true,
      });
      const t1 = new SqlEngine(client);
      const t2 = new SqlEngine(client);
      await t1.run("CREATE TABLE kv (id INTEGER PRIMARY KEY, v INTEGER)");
      await t1.run("INSERT INTO kv VALUES (1, 100)");

      await t1.run("BEGIN");
      await t2.run("BEGIN");

      // T1 は id=1 への INSERT で ConstraintError を受け、文単位 savepoint が巻き戻る
      await expect(t1.run("INSERT INTO kv VALUES (1, 999)")).rejects.toThrow(ConstraintError);
      expect(t1.inTransaction()).toBe(true);
      // T1 はエラーを受けて別キー (id=3) を書き込む
      await t1.run("INSERT INTO kv VALUES (3, 300)");

      // T2 は id=1 を削除してコミット (T1 が「id=1 は存在する」と観測した前提を破壊!)
      await t2.run("DELETE FROM kv WHERE id = 1");
      await t2.run("COMMIT");

      // Serializable 保証: T1 は T2 と同時にコミットできてはならない!
      await expect(t1.run("COMMIT")).rejects.toThrow(ConflictError);
    }

    // ケース C (陽性対照): T1 が savepoint 内で id=1 を観測し id=2 を書き、T2 は無関係な id=99 を削除
    // -> ReadSpan は互いに素なので両方コミットできること!
    {
      const client = new InMemTxnClient({
        regionSpans: VIRTUAL_REGION_SPANS,
        enforceSerializable: true,
      });
      const t1 = new SqlEngine(client);
      const t2 = new SqlEngine(client);
      await t1.run("CREATE TABLE kv (id INTEGER PRIMARY KEY, v INTEGER)");
      await t1.run("INSERT INTO kv VALUES (1, 100), (99, 999)");

      await t1.run("BEGIN");
      await t2.run("BEGIN");

      await t1.run("SAVEPOINT s");
      await t1.run("SELECT v FROM kv WHERE id = 1");
      await t1.run("ROLLBACK TO s");
      await t1.run("INSERT INTO kv VALUES (2, 200)");

      await t2.run("DELETE FROM kv WHERE id = 99");
      await t2.run("COMMIT");
      await t1.run("COMMIT");

      const res = await t1.run("SELECT id FROM kv ORDER BY id");
      expect(res.rows.map((r) => Number((r[0] as { value: bigint }).value))).toEqual([1, 2]);
    }
  });

  it("keeps Coprocessor pushdown active on untouched table B while table A has staged writes (hasStagedWritesIn)", async () => {
    const client = new InMemTxnClient({ regionSpans: VIRTUAL_REGION_SPANS });
    const engine = new SqlEngine(client);
    await engine.run("CREATE TABLE ta (id INTEGER PRIMARY KEY, v INTEGER)");
    await engine.run("CREATE TABLE tb (id INTEGER PRIMARY KEY, v INTEGER)");
    await engine.run("INSERT INTO ta VALUES (1, 10), (2, 20)");
    await engine.run("INSERT INTO tb VALUES (1, 100), (2, 200), (3, 300)");

    await engine.run("BEGIN");
    // ta にだけ未確定書込を行う (tb の PK キー範囲とは互いに素)
    await engine.run("INSERT INTO ta VALUES (3, 30)");

    // 1. 無関係な tb の範囲の集約クエリは hasStagedWritesIn(spans) === false のため Coprocessor 押し下げが効く!
    //    (鍵を数個の点で読める `id IN (1, 2, 3)` は、書ける取引の中では Region に送らず点読取で読むので、ここでは範囲で確かめる)
    client.resetMetrics();
    const resB = await engine.run("SELECT count(*), sum(v) FROM tb WHERE id BETWEEN 1 AND 3");
    expect(resB.rows.map((r) => r.map((v) => (v && v.tag === "int" ? Number(v.value) : null)))).toEqual([
      [3, 600],
    ]);
    expect(client.metrics.coprocessorCalls).toBeGreaterThan(0);

    // 2. 未確定書込のある ta 自身へのクエリは RYOW フォールバックで staged write を正しく観測する!
    client.resetMetrics();
    const resA = await engine.run("SELECT count(*), sum(v) FROM ta WHERE id IN (1, 2, 3)");
    expect(resA.rows.map((r) => r.map((v) => (v && v.tag === "int" ? Number(v.value) : null)))).toEqual([
      [3, 60],
    ]);
    expect(client.metrics.coprocessorCalls).toBe(0);

    await engine.run("COMMIT");
  });

  it("verifies ReadSpan soundness for IndexLookupJoin, IN > 64, partial index, FTS5 Top-K, and UPSERT/DML paths (Audit 1 P3-2)", async () => {
    const baseClient = new InMemTxnClient({ regionSpans: VIRTUAL_REGION_SPANS, maxBatchRows: 3 });
    const setup = new SqlEngine(baseClient);
    for (const sql of [
      "CREATE TABLE a (id INTEGER PRIMARY KEY, x INTEGER, tag TEXT, grp INTEGER)",
      "CREATE INDEX a_grp ON a (grp)",
      "CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, u TEXT UNIQUE, v INTEGER, st TEXT)",
      "CREATE INDEX b_k ON b (k)",
      "CREATE INDEX b_part ON b (v) WHERE st = 'on'",
      "CREATE TABLE c (t TEXT NOT NULL, s INTEGER NOT NULL, lbl TEXT, PRIMARY KEY (t, s)) WITHOUT ROWID",
      "CREATE INDEX c_lbl ON c (t, lbl)",
      "CREATE TABLE h (a TEXT UNIQUE, b TEXT UNIQUE, c INTEGER)",
      "CREATE VIRTUAL TABLE f USING fts5(title, body, tag UNINDEXED)",
    ]) {
      await setup.run(sql);
    }
    const rowsA: string[] = [];
    const rowsB: string[] = [];
    const rowsC: string[] = [];
    const rowsF: string[] = [];
    const rowsH: string[] = [];
    for (let i = 1; i <= 40; i++) {
      rowsA.push(`(${i}, ${i % 12}, 'u${i % 15}', ${i % 5})`);
      rowsB.push(`(${i}, ${i % 10}, 'u${i}', ${i % 4}, '${i % 3 === 0 ? "on" : "off"}')`);
      rowsC.push(`('u${i % 8}', ${i}, 'l${i % 6}')`);
      rowsF.push(
        `(${i}, '${["alpha", "beta", "gamma"][i % 3]} doc', '${["alpha beta", "beta gamma delta", "alpha alpha", "delta"][i % 4]}', 'u${i % 15}')`,
      );
      rowsH.push(`('a${i}', 'b${i}', ${i})`);
    }
    await setup.run(`INSERT INTO a VALUES ${rowsA.join(",")}`);
    await setup.run(`INSERT INTO b VALUES ${rowsB.join(",")}`);
    await setup.run(`INSERT INTO c VALUES ${rowsC.join(",")}`);
    await setup.run(`INSERT INTO f (rowid, title, body, tag) VALUES ${rowsF.join(",")}`);
    await setup.run(`INSERT INTO h VALUES ${rowsH.join(",")}`);

    const stmts: string[] = [
      // IndexLookupJoin: PK 厳密点 / unique 厳密点 / global 接頭辞 / 複合 PK 接頭辞 / local 索引 / LEFT / 残余
      "SELECT a.id, b.v FROM a JOIN b ON b.id = a.x WHERE a.grp = 1 ORDER BY a.id",
      "SELECT a.id, b.v FROM a LEFT JOIN b ON b.id = a.x + 100 WHERE a.grp = 1 ORDER BY a.id",
      "SELECT a.id, b.id FROM a JOIN b ON b.u = a.tag WHERE a.grp = 2 ORDER BY a.id",
      "SELECT a.id, b.id FROM a LEFT JOIN b ON b.u = a.tag || 'zz' WHERE a.grp = 2 ORDER BY a.id",
      "SELECT a.id, b.id FROM a JOIN b ON b.k = a.x WHERE a.grp = 3 ORDER BY a.id, b.id",
      "SELECT a.id, b.id FROM a LEFT JOIN b ON b.k = a.x + 50 WHERE a.grp = 3 ORDER BY a.id, b.id",
      "SELECT a.id, c.s FROM a JOIN c ON c.t = a.tag WHERE a.grp = 4 ORDER BY a.id, c.s",
      "SELECT a.id, c.s FROM a JOIN c ON c.t = a.tag AND c.lbl = 'l1' WHERE a.grp = 4 ORDER BY a.id, c.s",
      "SELECT a.id, c.s FROM a LEFT JOIN c ON c.t = a.tag AND c.s = a.id WHERE a.id IN (3, 9, 27) ORDER BY a.id",
      "SELECT a.id, b.id FROM a JOIN b ON b.k = a.x AND b.v > a.grp WHERE a.id BETWEEN 5 AND 9 ORDER BY 1, 2",
      "SELECT a.id, b.v FROM a JOIN b ON b.v = a.grp AND b.st = 'on' WHERE a.id IN (1, 2) ORDER BY 1, 2",
      // IN > 64 / unique 点キー / 部分索引
      `SELECT id, v FROM b WHERE u IN (${Array.from({ length: 80 }, (_, i) => `'u${i * 3}'`).join(",")}) ORDER BY id`,
      `SELECT id FROM b WHERE k IN (${Array.from({ length: 70 }, (_, i) => i * 7).join(",")}) ORDER BY id`,
      `SELECT t, s FROM c WHERE t IN (${Array.from({ length: 66 }, (_, i) => `'u${i * 5}'`).join(",")}) AND s > 20 ORDER BY t, s`,
      "SELECT id, v FROM b WHERE st = 'on' AND v >= 2 ORDER BY id",
      "SELECT id FROM b WHERE st = 'on' ORDER BY id",
      // FTS5 Top-K
      "SELECT rowid, tag FROM f WHERE f MATCH 'alpha OR delta' ORDER BY rank, rowid LIMIT 3",
      "SELECT rowid, tag FROM f WHERE f MATCH 'beta' AND tag IN ('u1','u2','u3') ORDER BY bm25(f), rowid LIMIT 2 OFFSET 1",
      "SELECT f.rowid, a.id FROM f JOIN a ON a.id = f.rowid WHERE f MATCH 'gamma' ORDER BY rank, f.rowid LIMIT 4",
      "SELECT f.rowid, b.id FROM f LEFT JOIN b ON b.u = f.tag WHERE f MATCH 'alpha' ORDER BY rank, f.rowid LIMIT 5",
      // DML: 遅延採番 / DO NOTHING 行読取省略 / 短絡 / 未変更索引省略
      "INSERT INTO h (a, b, c) VALUES ('a3', 'zz', 0) ON CONFLICT (a) DO NOTHING",
      "INSERT INTO h (a, b, c) VALUES ('new', 'b7', 0) ON CONFLICT (b) DO NOTHING",
      "INSERT INTO h (a, b, c) VALUES ('new', 'new', 0) ON CONFLICT (a) DO NOTHING RETURNING a, b",
      "INSERT OR IGNORE INTO h (a, b, c) VALUES ('a3', 'b9', 0), ('q', 'q', 1)",
      "INSERT INTO h (a, b, c) VALUES ('a3', 'b9', 0) ON CONFLICT (a) DO UPDATE SET c = c + 1 RETURNING a, c",
      "INSERT INTO h (a, b, c) VALUES ('a3', 'b9', 0)",
      "INSERT INTO b (k, u, v, st) VALUES (1, 'u5', 1, 'on') ON CONFLICT (u) DO NOTHING",
      "INSERT INTO b (k, u, v, st) VALUES (1, 'u5', 1, 'on') ON CONFLICT (u) DO UPDATE SET v = excluded.v + b.id RETURNING id, v",
      "UPDATE b SET st = 'on' WHERE id = 4 RETURNING id, st",
      "UPDATE b SET k = k WHERE id = 4 RETURNING id",
      "UPDATE h SET c = c + 1 WHERE a = 'a5' RETURNING a, c",
      "UPDATE OR REPLACE h SET b = 'b6' WHERE a = 'a5'",
      "UPDATE OR IGNORE h SET b = 'b6' WHERE a IN ('a5','a7')",
    ];
    for (const sql of stmts) {
      await assertReadSpanSoundness(baseClient, sql, { sortMode: "rowsort" });
    }
  });
});
