// Q9 (明示的な取引の中の DDL、specs/q9_txn_staged_ddl.qnt) の再生。
//
// Drizzle は、SQLite で表の定義を変えるときに BEGIN; CREATE N; INSERT INTO N SELECT ... FROM T; DROP T; ALTER N RENAME TO T; COMMIT を
// 1 つの取引で流す。モデルが確かめた 7 つの条件を、破れる順序を作って 1 つずつ調べる。
//   1. 読んだ T の区間は、空の範囲も含めて確定時に検証する
//   2. 確定は非オンライン DDL とし、1 つ前の版を残さない
//   3. 旧表の掃除は、全 Region の適用後に始める
//   4. MetaDO の pending_ddl は最初の DDL から持ち続ける。TxDO への登録はそれより先に済ませる
//   5. tableId は採番した時点で永続化し、中止しても使い回さない
//   6. 中止は全 Region に記録してから pending_ddl を放して掃除する。記録した Region は遅れて届く書込を断る
//   7. TRIGGER を作った後に確定した書込は、TRIGGER の行を必ず伴う (条件 2 が守る)
// 続いて、途切れない読み書き・他の DDL・再起動・通信の障害の中で作り直し、確定済みの書込も読取も 1 つも壊れないことを確かめる。
//
// seed は STAGED_SEEDS=1,2,... で差し替えられる。`STATS=1` で計測値を表示する。

import { describe, expect, it } from "vitest";
import { encodeDataSlotPrefix } from "../src/codec/key";
import { ConflictError, ConstraintError, ResourceLimitError, StaleSchemaError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { header } from "../src/meta/ddl-kv";
import type { PrepareRequest, StagedBatch } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import { COMMIT_RETRY_BUDGET_MS } from "../src/region/region-kernel";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { indexDiff, strayEntries } from "./sim/ddl-oracles";
import { cluster, int, json, retry, retryable, worker, wrapped, type Cluster } from "./sim/ddl-workload";
import { InMemTxnClient } from "./sim/inmem-txn";
import type { Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.STAGED_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6, 7, 8];
/** 列を 1 つ足し、型を変える、Drizzle の表の作り直し。 */
const REBUILD = [
  "CREATE TABLE __new_u (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, tag TEXT NOT NULL DEFAULT 'old', extra TEXT DEFAULT 'x')",
  "INSERT INTO __new_u (id, v, tag) SELECT id, v, tag FROM u",
  "DROP TABLE u",
  "ALTER TABLE __new_u RENAME TO u",
];

async function seed(c: Cluster, rows = 8) {
  const e = worker(c);
  await e.run("CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT)");
  if (rows) await e.run(`INSERT INTO u VALUES ${Array.from({ length: rows }, (_, i) => `(${i + 1}, ${(i + 1) * 10}, 'r')`).join(", ")}`);
  return e;
}
const tables = (c: Cluster) => [...c.meta.getCatalog().tablesByFoldedName.keys()].sort();
const outcome = (run: Promise<unknown>) => run.then(() => "ok", (e: Error) => e.name);
async function runAll(e: SqlEngine, statements: readonly string[]) {
  for (const sql of statements) await e.run(sql);
}
const rowsOf = async (e: SqlEngine, sql: string) => json((await e.run(sql)).rows);
/** 予約も、掃除の残りも、どの表にも属さない行もないこと。 */
function assertSettled(c: Cluster) {
  expect(c.meta.pendingDdlTxId()).toBeNull();
  expect(c.meta.activeOnlineDdl()).toBeNull();
  expect(c.meta.nextTableSweep()).toBeNull();
  expect(strayEntries(c)).toBe(0);
  const { schemaEpoch } = c.meta.epochWindow();
  for (const r of c.meta.routes()) {
    expect(c.region(r.regionId).hasIntents()).toBe(false);
    expect(c.region(r.regionId).schemaEpoch).toBe(schemaEpoch);
  }
}
/** 実際に残っている行の tableId (墓標を除く)。 */
const storedTableIds = (c: Cluster) =>
  new Set(c.meta.routes().flatMap((r) => c.region(r.regionId).store.exportPage(null, Infinity).latest).filter((r) => r.value).map((r) => header(r.key)!.tableId));

// ---------------------------------------------------------------------------
// 故障スイッチ
// ---------------------------------------------------------------------------

describe("Q9 の故障スイッチ", () => {
  function replay(fault: keyof Faults, check: (c: Cluster) => Promise<Record<string, boolean>>) {
    for (const enabled of [false, true])
      it(`${fault}=${enabled}: ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
        const { c } = cluster({ faults: { [fault]: enabled } });
        try {
          const invariants = await c.run(check(c));
          expect(Object.keys(invariants).length).toBeGreaterThan(0);
          for (const [name, holds] of Object.entries(invariants)) expect(holds, name).toBe(!enabled);
          if (!enabled) assertSettled(c);
        } finally {
          c.close();
        }
      });
  }

  // 取引の DDL を 1 文ごとに公開すると、他の取引から T が消え、作りかけの表が見える。
  replay("leakUncommittedDdl", async (c) => {
    await seed(c);
    const m = worker(c);
    const seen = new Set<string>();
    const reads = new Set<string>();
    await m.run("BEGIN");
    for (const sql of REBUILD) {
      await m.run(sql).catch(() => {});
      for (const t of tables(c)) seen.add(t);
      reads.add(await rowsOf(worker(c), "SELECT count(*), sum(v) FROM u").catch((e: Error) => e.message));
    }
    await m.run("ROLLBACK");
    reads.add(await rowsOf(worker(c), "SELECT count(*), sum(v) FROM u").catch((e: Error) => e.message));
    return { noUncommittedVisibility: !seen.has("__new_u"), atomicSchemaAndData: reads.size === 1 };
  });

  // INSERT SELECT が読んだ後に確定した書込は、作り直した表に入らない。検証しなければ、応答済みの書込が消える。
  replay("lostConcurrentWrite", async (c) => {
    const e = await seed(c);
    const m = worker(c);
    await m.run("BEGIN");
    await runAll(m, REBUILD.slice(0, 2));
    // 読んだ行の更新と、空だった範囲への挿入。
    await e.run("UPDATE u SET v = 777 WHERE id = 3");
    await e.run("INSERT INTO u VALUES (100, 888, 'late')");
    await runAll(m, REBUILD.slice(2));
    await m.run("COMMIT").catch((err: unknown) => {
      if (!(err instanceof ConflictError)) throw err;
    });
    const { rows } = await worker(c).run("SELECT v FROM u WHERE id IN (3, 100) ORDER BY id");
    return { serializableMigration: json(rows) === json([[sqlInt(777n)], [sqlInt(888n)]]) };
  });

  // 取引の DDL が全 Region の予約を終えた後に、オンライン DDL の 1 段が同じ epoch を開いて公開する。後から公開する側が、
  // 先の変更を丸ごと消す。
  replay("concurrentDdlRace", async (c) => {
    const e = await seed(c);
    const contents = new Map<number, string>();
    let sameEpochSameCatalog = true;
    let finishedPartKept = true;
    const jobs = new Set<string>();
    // カタログが変わるたびに調べる。同じ epoch の中身は変わらず、オンライン DDL が終えた段の成果は消えない。
    const look = () => {
      const { schemaEpoch, tablesById, tablesByFoldedName } = c.meta.getCatalog();
      const now = json([...tablesById.values()]);
      if ((contents.get(schemaEpoch) ?? now) !== now) sameEpochSameCatalog = false;
      contents.set(schemaEpoch, now);
      // 消された表の変更は別のジョブを残し得る。どちらが先に見えるかは番号の順なので、見えた全てのジョブを調べる。
      const active = c.meta.activeOnlineDdl();
      if (active) jobs.add(active.jobId);
      const state = tablesByFoldedName.get("u")!.indexes.find((i) => i.name === "ua")?.state;
      for (const id of jobs) {
        const job = c.meta.onlineDdl(id);
        if (job && !job.done && job.state !== "absent" && state !== job.state) finishedPartKept = false;
      }
    };
    for (const method of ["finishDdl", "advanceOnlineDdl"] as const) {
      const original = (c.meta[method] as (...args: unknown[]) => void).bind(c.meta);
      Object.assign(c.meta, { [method]: (...args: unknown[]) => (original(...args), look()) });
    }
    let online: Promise<string> | undefined;
    let prepared = 0;
    const regions = c.meta.routes().length;
    const base = c.meta.epochWindow().schemaEpoch;
    const m = new SqlEngine(wrapped(c, async (method, _args, send) => {
      const result = await send();
      if (method === "prepare2pc" && ++prepared === regions) {
        online = outcome(worker(c).run("CREATE INDEX ua ON u (v)"));
        // 同じ epoch が公開されるまで、決定を遅らせる。排他が働いていれば、公開されないまま待ち終わる。
        for (let i = 0; i < 100 && c.meta.epochWindow().schemaEpoch === base; i++) await sleep(c.rt, 1);
      }
      return result;
    }));
    await m.run("BEGIN");
    await m.run("CREATE TABLE x (id INTEGER PRIMARY KEY)");
    await m.run("COMMIT");
    const result = await online!;
    if (result !== "ok") await e.run("CREATE INDEX ua ON u (v)");
    expect(tables(c)).toContain("x");
    return { schemaMonotonic: sameEpochSameCatalog, atomicSchemaAndData: finishedPartKept };
  });

  // TRIGGER を知らない版の Worker が、CREATE TRIGGER の確定より後に書く。受け付ければ、TRIGGER の行を伴わない行が残る。
  replay("ddlKeepsOldVersion", async (c) => {
    const old = await seed(c);
    await old.run("CREATE TABLE log (id INTEGER PRIMARY KEY, u INTEGER)");
    await old.run("INSERT INTO u VALUES (100, 1, 'before')");
    await worker(c).run("CREATE TRIGGER audit AFTER INSERT ON u BEGIN INSERT INTO log(u) VALUES (new.id); END");
    await old.run("INSERT INTO u VALUES (101, 1, 'after')");
    const logged = await rowsOf(worker(c), "SELECT u FROM log ORDER BY u");
    return { triggerComplete: logged === json([[sqlInt(101n)]]) };
  });
});

// ---------------------------------------------------------------------------
// 表の作り直し
// ---------------------------------------------------------------------------

describe("Drizzle の表の作り直し", () => {
  it("確定まで他の取引には見えず、取引の中では全ての文が手元の版で動き、確定と同時に切り替わる", async () => {
    const { c } = cluster({ regions: 4, splitTables: [1, 2, 3] });
    try {
      await c.run((async () => {
        const e = await seed(c);
        await e.run("CREATE INDEX uv ON u (v)");
        const base = c.meta.epochWindow().schemaEpoch;
        const m = worker(c);
        await m.run("BEGIN");
        await m.run(REBUILD[0]!);
        // 取引の中からは、空の新しい表と、まだある古い表の両方が見える。
        expect(await rowsOf(m, "SELECT count(*) FROM __new_u")).toBe(json([[sqlInt(0n)]]));
        await m.run(REBUILD[1]!);
        expect(await rowsOf(m, "SELECT count(*), sum(v), min(tag), max(extra) FROM __new_u")).toBe(json([[sqlInt(8n), sqlInt(360n), sqlText("r"), sqlText("x")]]));
        await m.run("UPDATE __new_u SET v = v + 1 WHERE id = 2");
        await expect(m.run("INSERT INTO __new_u (id, v) VALUES (1, 0)")).rejects.toThrow(ConstraintError);
        await m.run("INSERT INTO __new_u (v) VALUES (90)");
        await m.run(REBUILD[2]!);
        await expect(m.run("SELECT * FROM u")).rejects.toThrow("no such table: u");
        await m.run(REBUILD[3]!);
        await m.run("CREATE INDEX uv ON u (v)");
        await m.run("CREATE UNIQUE INDEX ut ON u (v, tag)");
        expect(await rowsOf(m, "SELECT id, v, extra FROM u WHERE v = 21")).toBe(json([[sqlInt(2n), sqlInt(21n), sqlText("x")]]));
        expect((await m.explain("SELECT id FROM u WHERE v = 21")).physical).toMatch(/idx:u[vt]/);
        await m.run("DELETE FROM u WHERE id = 1");
        const inside = await rowsOf(m, "SELECT id, v, tag, extra FROM u ORDER BY id");
        // 外からは、作り直す前の表だけが見え、版も変わっていない。
        expect(tables(c)).toEqual(["u"]);
        expect(c.meta.epochWindow().schemaEpoch).toBe(base);
        expect(await rowsOf(e, "SELECT count(*), sum(v) FROM u")).toBe(json([[sqlInt(8n), sqlInt(360n)]]));
        await expect(e.run("SELECT extra FROM u")).rejects.toThrow("no such column");
        await m.run("COMMIT");
        // どれだけ文があっても、版は 1 つだけ進み、1 つ前の版は残らない。
        expect(c.meta.epochWindow()).toEqual({ schemaEpoch: base + 1, minSchemaEpoch: base + 1 });
        expect(tables(c)).toEqual(["u"]);
        for (const reader of [m, e, worker(c)]) expect(await rowsOf(reader, "SELECT id, v, tag, extra FROM u ORDER BY id")).toBe(inside);
        for (const name of ["uv", "ut"]) expect(indexDiff(c, "u", name)).toMatchObject({ entries: 8, missing: 0, orphans: 0 });
        // 自動採番は、写した行の次から続く。
        await e.run("INSERT INTO u (v) VALUES (5)");
        expect(int((await e.run("SELECT max(id) FROM u")).rows[0]![0])).toBeGreaterThan(9n);
      })());
      assertSettled(c);
      expect(storedTableIds(c)).toEqual(new Set([2]));
    } finally {
      c.close();
    }
  });

  it("ROLLBACK すれば何も残らず、次の取引は別の tableId を受け取る", async () => {
    const { c } = cluster({ regions: 4 });
    try {
      await c.run((async () => {
        const e = await seed(c);
        const before = json([...c.meta.getCatalog().tablesById.values()]);
        const m = worker(c);
        for (let i = 0; i < 3; i++) {
          await m.run("BEGIN");
          await runAll(m, REBUILD);
          expect(c.meta.pendingDdlTxId()).not.toBeNull();
          await m.run("ROLLBACK");
          expect(c.meta.pendingDdlTxId()).toBeNull();
          expect(json([...c.meta.getCatalog().tablesById.values()])).toBe(before);
          assertSettled(c);
        }
        expect(await rowsOf(m, "SELECT count(*), sum(v) FROM u")).toBe(json([[sqlInt(8n), sqlInt(360n)]]));
        await e.run("INSERT INTO u VALUES (5000, 0, 'far')");
        await m.run("BEGIN");
        await runAll(m, REBUILD);
        await m.run("COMMIT");
        // 表 1 が u。中止した 3 回が 2, 3, 4 を使い切っている。
        expect([...c.meta.getCatalog().tablesById.keys()]).toEqual([5]);
        // 採番は表ごとなので、写した行の最大の id を、新しい表の番号として引き継ぐ。
        expect((await worker(c).run("INSERT INTO u (v) VALUES (1)")).lastInsertRowid).toBeGreaterThan(5_000n);
        await e.run("CREATE TABLE other (id INTEGER PRIMARY KEY)");
        expect([...c.meta.getCatalog().tablesById.keys()]).toEqual([5, 6]);
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });

  it("2 MB を超える表の作り直しも、公開前の表へ分けて書いて確定し、確定の直前で中止すれば書いた行を消し切る", async () => {
    const { c } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        const e = worker(c);
        await e.run("CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT)");
        const ROWS = 600;
        for (let at = 0; at < ROWS; at += 100)
          await e.run(`INSERT INTO u VALUES ${Array.from({ length: 100 }, (_, i) => `(${at + i}, ${at + i}, ?)`).join(", ")}`, Array.from({ length: 100 }, () => sqlText("t".repeat(12_000))));
        const sum = "SELECT count(*), sum(v), sum(length(tag)) FROM u";
        const expected = json([[sqlInt(600n), sqlInt(179_700n), sqlInt(7_200_000n)]]);
        const staged: { region: string; rows: number; bytes: number }[] = [];
        const prepared: number[] = [];
        const prepares = { left: Infinity };
        const during: string[] = [];
        const m = new SqlEngine(wrapped(c, async (method, args, send) => {
          if (method === "prepare2pc") {
            if (--prepares.left < 0) throw new ConflictError("the coordinator gives up");
            prepared.push((args[1] as PrepareRequest).writeOps.length);
          }
          const result = await send();
          if (method === "stageUnpublishedBatch") {
            const { writeOps } = args[1] as StagedBatch;
            staged.push({ region: args[0] as string, rows: writeOps.length, bytes: writeOps.reduce((n, op) => n + op.key.length + (op.kind === "put" ? op.value.length : 0), 0) });
            // 確定前に書いた行は、どの版からも引けない。
            if (staged.length === 2) during.push(await rowsOf(worker(c), sum), ...tables(c));
          }
          return result;
        }));

        // 1 回目は、行を書き終えた後の予約で失敗する。
        prepares.left = 1;
        await m.run("BEGIN");
        await runAll(m, REBUILD);
        await expect(m.run("COMMIT")).rejects.toThrow(ConflictError);
        await m.run("ROLLBACK");
        expect(staged.length).toBeGreaterThan(4);
        expect(during).toEqual([expected, "u"]);
        assertSettled(c);
        expect(storedTableIds(c)).toEqual(new Set([1]));
        expect(await rowsOf(e, sum)).toBe(expected);

        prepares.left = Infinity;
        prepared.length = staged.length = 0;
        await m.run("BEGIN");
        await m.run(REBUILD[0]!);
        // 空の新しい表を Region に尋ねても、その後に自分が書いた行と競合しない。
        expect(await rowsOf(m, "SELECT count(*) FROM __new_u")).toBe(json([[sqlInt(0n)]]));
        await runAll(m, REBUILD.slice(1));
        await m.run("COMMIT");
        expect(staged.reduce((n, s) => n + s.bytes, 0)).toBeGreaterThan(7e6);
        for (const s of staged) expect(s.bytes).toBeLessThanOrEqual(1.1 * 2 ** 20);
        expect(Math.max(...prepared)).toBe(0);
        expect(await rowsOf(e, sum)).toBe(expected);
        expect(storedTableIds(c)).toEqual(new Set([3]));
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  }, 60_000);

  it("IF NOT EXISTS だけの取引は版を進めず、DML は普通に確定する", async () => {
    const { c } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        await seed(c);
        const base = c.meta.epochWindow();
        const m = worker(c);
        await m.run("BEGIN");
        await m.run("CREATE TABLE IF NOT EXISTS u (id INTEGER PRIMARY KEY)");
        await m.run("DROP TABLE IF EXISTS nope");
        await m.run("INSERT INTO u VALUES (50, 1, 'n')");
        await m.run("COMMIT");
        expect(c.meta.epochWindow()).toEqual(base);
        expect(await rowsOf(m, "SELECT count(*) FROM u")).toBe(json([[sqlInt(9n)]]));
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });

  it("SAVEPOINT へ戻せば、その後の DDL も DML も取り消され、失敗した文は手元の版を変えない", async () => {
    const { c } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        await seed(c);
        const m = worker(c);
        await m.run("BEGIN");
        await m.run("CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)");
        await m.run("SAVEPOINT s1");
        await m.run("CREATE TABLE b (id INTEGER PRIMARY KEY)");
        await m.run("SAVEPOINT s2");
        await m.run("INSERT INTO b VALUES (1)");
        await m.run("ALTER TABLE a ADD COLUMN w INTEGER DEFAULT 3");
        await m.run("INSERT INTO a (id, v) VALUES (1, 'x')");
        await m.run("DROP TABLE u");
        await m.run("ROLLBACK TO s2");
        expect(await rowsOf(m, "SELECT count(*) FROM b")).toBe(json([[sqlInt(0n)]]));
        await expect(m.run("SELECT w FROM a")).rejects.toThrow("no such column");
        expect(await rowsOf(m, "SELECT count(*) FROM u")).toBe(json([[sqlInt(8n)]]));
        await m.run("ROLLBACK TO s1");
        await expect(m.run("SELECT * FROM b")).rejects.toThrow("no such table: b");
        // 失敗した DDL は何も残さず、取引は開いたまま続く。
        await expect(m.run("CREATE TABLE a (id INTEGER)")).rejects.toThrow(/already exists/);
        await m.run("INSERT INTO u VALUES (20, 10, 'dup')");
        await expect(m.run("CREATE UNIQUE INDEX uv ON u (v)")).rejects.toThrow("UNIQUE constraint failed: u.v");
        await m.run("DELETE FROM u WHERE id = 20");
        await m.run("CREATE UNIQUE INDEX uv ON u (v)");
        await expect(m.run("INSERT INTO u VALUES (21, 10, 'dup')")).rejects.toThrow(ConstraintError);
        await m.run("INSERT INTO a VALUES (2, 'kept')");
        await m.run("COMMIT");
        expect(tables(c)).toEqual(["a", "u"]);
        expect(await rowsOf(worker(c), "SELECT id, v FROM a")).toBe(json([[sqlInt(2n), sqlText("kept")]]));
        expect(indexDiff(c, "u", "uv")).toEqual({ entries: 8, missing: 0, orphans: 0 });
        // 戻して消えた表 b の番号 (3) も、使い回さない。
        await worker(c).run("CREATE TABLE next (id INTEGER PRIMARY KEY)");
        expect(c.meta.getCatalog().tablesByFoldedName.get("next")!.tableId).toBe(4);
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });

  it("SAVEPOINT へ戻して消した表の番号は、その後に DDL がないまま確定しても使い回さない", async () => {
    const { c } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        const m = worker(c);
        for (const sql of ["BEGIN", "CREATE TABLE a (id INTEGER PRIMARY KEY)", "SAVEPOINT s", "CREATE TABLE b (id INTEGER PRIMARY KEY)", "ROLLBACK TO s", "COMMIT", "CREATE TABLE d (id INTEGER PRIMARY KEY)"])
          await m.run(sql);
        expect([...c.meta.getCatalog().tablesById.values()].map((t) => [t.name, t.tableId])).toEqual([["a", 1], ["d", 3]]);
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });

  it("取引の中で外した索引と落とした表への書込は残らず、外した索引のエントリは確定の後に消える", async () => {
    const { c, watch } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        const e = await seed(c);
        await e.run("CREATE TABLE gone (id INTEGER PRIMARY KEY, v INTEGER)");
        await e.run("INSERT INTO gone VALUES (1, 1)");
        await e.run("CREATE INDEX uv ON u (v)");
        await e.run("CREATE UNIQUE INDEX ut ON u (v, tag)");
        const m = worker(c);
        await m.run("BEGIN");
        await m.run("INSERT INTO gone VALUES (2, 2)");
        await m.run("UPDATE u SET v = v + 1 WHERE id = 1");
        await m.run("DROP INDEX uv");
        await m.run("DROP TABLE gone");
        await m.run("DROP INDEX ut");
        await m.run("INSERT INTO u VALUES (30, 11, 'r')");
        await m.run("COMMIT");
        expect(c.meta.getCatalog().tablesByFoldedName.get("u")!.indexes).toEqual([]);
        expect(await rowsOf(e, "SELECT id FROM u WHERE v = 11 ORDER BY id")).toBe(json([[sqlInt(1n)], [sqlInt(30n)]]));
      })());
      assertSettled(c);
      expect(storedTableIds(c)).toEqual(new Set([1]));
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("公開済みの表への索引作成が 16 MiB コミット上限を超えれば資源の上限として断り、取引の外なら作れる", async () => {
    const { c } = cluster({ regions: 1 });
    try {
      await c.run((async () => {
        const e = worker(c);
        await e.run("CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT)");
        // 300 行 × 30 KB (索引キー+値で約 18 MiB > MAX_REGION_COMMIT_BYTES 16 MiB)
        for (let at = 0; at < 300; at += 50)
          await e.run(
            `INSERT INTO u VALUES ${Array.from({ length: 50 }, (_, i) => `(${at + i}, 0, ?)`).join(", ")}`,
            Array.from({ length: 50 }, (_, i) => sqlText(String(at + i).padStart(30_000, "t"))),
          );
        const m = worker(c);
        await m.run("BEGIN");
        await m.run("CREATE INDEX ut ON u (tag)");
        await expect(m.run("COMMIT")).rejects.toThrow(ResourceLimitError);
        assertSettled(c);
        await e.run("CREATE INDEX ut ON u (tag)");
        expect(indexDiff(c, "u", "ut")).toEqual({ entries: 300, missing: 0, orphans: 0 });
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// 排他・期限・消失
// ---------------------------------------------------------------------------

describe("他の DDL・Split との排他と、持ち主の消失", () => {
  it("条件 4: TxDO への登録を先に済ませ、確定か中止まで、他の DDL と Split を断り続ける", async () => {
    const { c } = cluster({ regions: 2, intentTtlMs: 60_000 });
    try {
      await c.run((async () => {
        const e = await seed(c);
        const from = c.trace.length;
        const m = worker(c);
        await m.run("BEGIN");
        await m.run("CREATE TABLE x (id INTEGER PRIMARY KEY)");
        const calls = c.trace.slice(from).map((l) => l.split(" ").slice(1, 3).join(" "));
        expect(calls.indexOf("tx register")).toBeGreaterThanOrEqual(0);
        expect(calls.indexOf("tx register")).toBeLessThan(calls.indexOf("meta holdDdl"));
        for (const sql of ["CREATE TABLE y (id INTEGER PRIMARY KEY)", "CREATE INDEX uv ON u (v)", "ALTER TABLE u ADD COLUMN z INTEGER"])
          await expect(e.run(sql), sql).rejects.toThrow(ConflictError);
        const other = worker(c);
        await other.run("BEGIN");
        await expect(other.run("CREATE TABLE y (id INTEGER PRIMARY KEY)")).rejects.toThrow(ConflictError);
        await other.run("ROLLBACK");
        await expect(c.splitter().splitRegion("r0", encodeDataSlotPrefix(1, 0x1000))).rejects.toThrow(ConflictError);
        expect(c.meta.pendingDdlTxId()).not.toBeNull();
        // 断られた側のどれも、この取引の予約を外していない。DML は止まらない。
        await e.run("INSERT INTO u VALUES (60, 1, 'n')");
        await m.run("INSERT INTO x VALUES (1)");
        await m.run("COMMIT");
        await e.run("CREATE TABLE y (id INTEGER PRIMARY KEY)");
        await e.run("CREATE INDEX uv ON u (v)");
        await c.splitter().splitRegion("r0", encodeDataSlotPrefix(1, 0x1000));
        expect(tables(c)).toEqual(["u", "x", "y"]);
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });

  it.each(["committed", "pending"] as const)("登録してから pending_ddl を取るまでに分割が %s になっても、全ての Region を参加者にし直して確定する", async (at) => {
    const { c } = cluster({ regions: 2, maxDelayMs: 2 });
    try {
      await c.run((async () => {
        await seed(c);
        let split: Promise<unknown> | undefined;
        const m = new SqlEngine(wrapped(c, async (method, _args, send) => {
          if (method === "holdDdl" && !split) {
            split = c.splitter().splitRegion("r0", encodeDataSlotPrefix(1, 0x1000));
            if (at === "committed") await split;
            else while (!c.meta.unfinishedSplits().length) await sleep(c.rt, 1);
          }
          return send();
        }));
        await m.run("BEGIN");
        await runAll(m, REBUILD);
        await split;
        expect(c.meta.routes()).toHaveLength(3);
        await m.run("COMMIT");
        expect(await rowsOf(worker(c), "SELECT count(extra), sum(v) FROM u")).toBe(json([[sqlInt(8n), sqlInt(360n)]]));
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });

  it("予約の期限より長い取引も、動いている間は延ばされて確定でき、放置すれば期限で中止されて次の DDL を妨げない", async () => {
    const { c } = cluster({ regions: 2, intentTtlMs: 1_000 });
    try {
      await c.run((async () => {
        const e = await seed(c);
        const m = worker(c);
        await m.run("BEGIN");
        for (const sql of REBUILD) {
          await m.run(sql);
          for (let i = 0; i < 3; i++) {
            await sleep(c.rt, 700);
            await m.run("SELECT count(*) FROM sqlite_free", []).catch(() => {});
            await m.run(tables(c).includes("u") && REBUILD.indexOf(sql) < 2 ? "SELECT count(*) FROM u WHERE v = 10" : "ALTER TABLE __gone RENAME TO z").catch(() => {});
          }
        }
        await m.run("COMMIT");
        expect(await rowsOf(e, "SELECT count(extra) FROM u")).toBe(json([[sqlInt(8n)]]));

        await m.run("BEGIN");
        await m.run("CREATE TABLE idle (id INTEGER PRIMARY KEY)");
        await m.run("INSERT INTO idle VALUES (1)");
        await sleep(c.rt, 1_100);
        expect(c.meta.pendingDdlTxId()).toBeNull();
        await e.run("CREATE TABLE idle (id INTEGER PRIMARY KEY, v TEXT)");
        await expect(m.run("COMMIT")).rejects.toThrow(ConflictError);
        await m.run("ROLLBACK");
        expect(await rowsOf(e, "SELECT count(*) FROM idle")).toBe(json([[sqlInt(0n)]]));
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });

  it("条件 6: 中止を記録した Region は、遅れて届いた先書きを断る。確定した後の再送も二重に適用しない", async () => {
    const { c } = cluster({ regions: 1 });
    try {
      const r = c.region("r0");
      const at = { routeEpoch: 1, schemaEpoch: 1 };
      const key = (n: number) => encodeDataSlotPrefix(9, n);
      const batch = (txId: string, n: number) => ({ ...at, txId, batch: n, writeOps: [{ kind: "put", key: key(n), value: Uint8Array.of(n) }] }) as const;
      const first = r.stageUnpublishedBatch(batch("m", 0));
      const { seq } = r.store;
      expect(r.stageUnpublishedBatch(batch("m", 0))).toEqual(first);
      expect(r.store.seq).toBe(seq);
      r.finalize2pc({ txId: "m", decision: "abort" });
      expect(() => r.stageUnpublishedBatch(batch("m", 1))).toThrow(ConflictError);
      expect(() => r.stageUnpublishedBatch(batch("m", 0))).toThrow(ConflictError);
      c.restartRegion("r0");
      expect(() => c.region("r0").stageUnpublishedBatch(batch("m", 1))).toThrow(ConflictError);
      expect(c.region("r0").store.seq).toBe(seq);
    } finally {
      c.close();
    }
  });

  // 協調側の n 回目の要求で消える (crash: 届く前 / reply: 届いた後)。期限が過ぎれば、確定か中止のどちらかに揃い、跡は残らない。
  it.each([["crash", 8], ["reply", 8], ["crash", 400], ["reply", 400]] as const)("取引のどの手順の境目で %s しても (%i 行)、全て切り替わるか、何も変わらないかのどちらかになる", async (mode, rows) => {
    let steps = 0;
    const results = { committed: 0, aborted: 0, swept: 0 };
    for (let n = 1; ; n++) {
      const { c } = cluster({ regions: 2, seed: n });
      let calls = 0;
      let reached = false;
      let vanish!: () => void;
      const vanished = new Promise<void>((done) => (vanish = done));
      try {
        await c.run((async () => {
          const e = await seed(c, 0);
          // 400 行は 1 つの Region あたり 1 MiB を超え、確定の前に分けて書かれる。
          const pad = rows > 100 ? "p".repeat(6_000) : "p";
          await e.run(`INSERT INTO u VALUES ${Array.from({ length: rows }, (_, i) => `(${i + 1}, ${i + 1}, ?)`).join(", ")}`, Array.from({ length: rows }, (): SqlValue => sqlText(pad)));
          const around = (method: string, _args: unknown[], send: () => Promise<unknown>) => {
            if (++calls !== n) return send();
            reached = true;
            vanish();
            return mode === "crash" || method === "" ? new Promise<never>(() => {}) : send().then(() => new Promise<never>(() => {}));
          };
          const m = new SqlEngine(wrapped(c, around));
          const running = (async () => {
            await m.run("BEGIN");
            await runAll(m, REBUILD);
            await m.run("COMMIT");
          })();
          await Promise.race([running, vanished.then(() => sleep(c.rt, 10))]);
          // wrapped の client は、既定の期限 30 秒を使う。
          await sleep(c.rt, 31_000);
          if (c.meta.nextTableSweep()) results.swept++;
          await c.newWorker().recoverOnlineDdl();
          const committed = await outcome(worker(c).run("SELECT extra FROM u"));
          if (committed === "ok") results.committed++;
          else results.aborted++;
          expect(tables(c)).toEqual(["u"]);
          expect(await rowsOf(worker(c), "SELECT count(*), sum(v) FROM u")).toBe(json([[sqlInt(BigInt(rows)), sqlInt(BigInt((rows * (rows + 1)) / 2))]]));
          // 次の DDL も DML も妨げられない。
          await e.run("ALTER TABLE u ADD COLUMN more INTEGER DEFAULT 4");
          await e.run("INSERT INTO u (id, v) VALUES (100000, 0)");
          assertSettled(c);
          expect(storedTableIds(c).size).toBe(1);
        })());
      } catch (e) {
        throw new Error(`${mode} at step ${n}: ${(e as Error).message}`, { cause: e });
      } finally {
        c.close();
      }
      if (!reached) break;
      steps = n;
    }
    if (process.env.STATS === "1") console.log(mode, rows, steps, JSON.stringify(results));
    expect(steps).toBeGreaterThan(10);
    expect(results.aborted).toBeGreaterThan(5);
    expect(results.committed).toBeGreaterThan(0);
    // 先に書いた行が残ったまま消えた場合が、実際に含まれている。
    if (rows > 100) expect(results.swept).toBeGreaterThan(2);
  }, 120_000);

  it("条件 5: 先書きした行が残っているうちに次の DDL が始まっても、同じ tableId は渡らない", async () => {
    const { c } = cluster({ regions: 1 });
    try {
      await c.run((async () => {
        const e = worker(c);
        await e.run("CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT)");
        await e.run(`INSERT INTO u VALUES ${Array.from({ length: 300 }, (_, i) => `(${i}, 1, ?)`).join(", ")}`, Array.from({ length: 300 }, () => sqlText("p".repeat(6_000))));
        // 自動確定の CREATE TABLE が候補を作った後で、取引内の DDL が同じ番号を採番し、行を書いて中止する。
        let raced = false;
        const slow = new SqlEngine(wrapped(c, async (method, _args, send) => {
          if (method !== "reserveDdl" || raced) return send();
          raced = true;
          const m = new SqlEngine(wrapped(c, (inner, _a, go) => (inner === "prepare2pc" ? Promise.reject(new ConflictError("gives up")) : go())));
          await m.run("BEGIN");
          await runAll(m, REBUILD);
          await expect(m.run("COMMIT")).rejects.toThrow(ConflictError);
          return send();
        }));
        await slow.run("CREATE TABLE fresh (id INTEGER PRIMARY KEY, w TEXT)");
        await slow.run("INSERT INTO fresh VALUES (1, 'only')");
        await c.newWorker().recoverOnlineDdl();
        expect(c.meta.getCatalog().tablesByFoldedName.get("fresh")!.tableId).toBe(3);
        expect(await rowsOf(worker(c), "SELECT id, w FROM fresh")).toBe(json([[sqlInt(1n), sqlText("only")]]));
      })());
      assertSettled(c);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// 途切れない読み書きの中の作り直し
// ---------------------------------------------------------------------------

const ACCOUNTS = 24;
const TOTAL = BigInt(ACCOUNTS) * 100n;

/**
 * 表 u を何度も作り直す間、書き手は u の行の間で値を移し (合計は変わらない) 、新しい行も足す。読み手は毎回、合計と件数が合い、
 * 作りかけの表が見えないことを確かめる。他の Worker の DDL と Split も割り込む。
 */
async function chaos(seedNo: number, faults?: Faults) {
  const { c } = cluster({
    seed: seedNo, regions: 4, splitTables: [1], skewMs: [0, 60, -45, 110], maxDelayMs: 3, duplicateRate: 0.06, dropRate: 0.06,
    restartRate: 0.004, metaRestartRate: 0.01, txRestartRate: 0.002, intentTtlMs: 400, maxBatchRows: 16, faults,
  });
  const rng = new SeededRng(seedNo * 911 + 3);
  const violations: string[] = [];
  const stats = { migrated: 0, rolledBack: 0, conflicts: 0, commits: 0, reads: 0, ddl: 0, stale: 0, splits: 0 };
  const inserted = new Set<number>();
  let stop = false;
  let quiet = false;
  const guard = async (name: string, run: () => Promise<void>) => {
    try {
      await run();
    } catch (e) {
      violations.push(`${name}: unexpected ${(e as Error).name}: ${(e as Error).message}`);
    }
  };
  const pace = async (ms: number) => {
    await sleep(c.rt, ms);
    while (quiet && !stop) await sleep(c.rt, 5);
  };
  let nextId = 1_000;
  try {
    await c.run((async () => {
      const admin = worker(c);
      await retry(c, rng, () => admin.run("CREATE TABLE IF NOT EXISTS u (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, tag TEXT NOT NULL DEFAULT 'old')"));
      await retry(c, rng, () => admin.run(`INSERT INTO u (id, v) VALUES ${Array.from({ length: ACCOUNTS }, (_, i) => `(${i + 1}, 100)`).join(", ")}`));
      const writer = (n: number) => guard("writer" + n, async () => {
        const e = worker(c);
        while (!stop) {
          const [from, to] = [rng.int(1, ACCOUNTS + 1), rng.int(1, ACCOUNTS + 1)];
          const fresh = nextId++;
          await retry(c, rng, async () => {
            try {
              await e.run("BEGIN");
              const read = async (id: number) => int((await e.run(`SELECT v FROM u WHERE id = ${id}`)).rows[0]![0]);
              const [a, b] = [await read(from), await read(to)];
              if (from !== to) {
                await e.run(`UPDATE u SET v = ${a - 1n} WHERE id = ${from}`);
                await e.run(`UPDATE u SET v = ${b + 1n} WHERE id = ${to}`);
              }
              await e.run(`INSERT INTO u (id, v) VALUES (${fresh}, 0)`);
              await e.run("COMMIT");
            } catch (err) {
              if (e.inTransaction()) await e.run("ROLLBACK");
              throw err;
            }
          }, () => stats.stale++);
          inserted.add(fresh);
          stats.commits++;
          await pace(rng.int(0, 12));
        }
      });
      const reader = () => guard("reader", async () => {
        const e = worker(c);
        while (!stop) {
          const known = inserted.size;
          const [sum, count] = (await retry(c, rng, () => e.run("SELECT sum(v), count(*) FROM u"))).rows[0]!.map(int);
          if (sum !== TOTAL || count! < BigInt(ACCOUNTS + known)) violations.push(`reader: sum=${sum} count=${count} of at least ${ACCOUNTS + known}`);
          stats.reads++;
          await sleep(c.rt, rng.int(0, 8));
        }
      });
      const observer = () => guard("observer", async () => {
        while (!stop) {
          const names = tables(c);
          if (names.includes("__new_u") || !names.includes("u")) violations.push("visible tables: " + names);
          await sleep(c.rt, 1);
        }
      });
      const others = () => guard("others", async () => {
        for (let n = 0; !stop; n++) {
          const e = worker(c);
          const sql = rng.pick([`CREATE TABLE IF NOT EXISTS s${n % 3} (id INTEGER PRIMARY KEY, w TEXT)`, `DROP TABLE IF EXISTS s${n % 3}`, "CREATE INDEX IF NOT EXISTS sw ON s0 (w)", "DROP INDEX IF EXISTS sw"]);
          await retry(c, rng, () => e.run(sql).catch((err: unknown) => {
            if (retryable(err) || !/no such table/.test((err as Error).message)) throw err;
          }));
          stats.ddl++;
          await pace(rng.int(20, 60));
        }
      });
      const splitter = () => guard("splitter", async () => {
        while (!stop && c.meta.routes().length < 9) {
          await sleep(c.rt, rng.int(20, 90));
          const { regionId, span } = rng.pick(c.meta.routes());
          const keys = c.storedKeys(regionId).filter((k) => Buffer.compare(k, span.startKey) > 0);
          if (stop || !keys.length) continue;
          await c.splitter().splitRegion(regionId, keys[keys.length >> 1]!).then(() => stats.splits++, async (e: unknown) => {
            if (!retryable(e)) throw e;
            await c.splitter().recover();
          });
        }
      });
      const migrator = () => guard("migrator", async () => {
        for (let n = 0; n < 4; n++) {
          await sleep(c.rt, rng.int(5, 40));
          const abandon = rng.bool(0.3);
          let failures = 0;
          await retry(c, rng, async () => {
            const m = worker(c);
            // 書込の途切れない表では、読んだ区間が必ず変わる。何度か負けたら、書き手に新しい取引の開始だけを控えさせる。
            if (failures++ > 2) quiet = true;
            try {
              await m.run("BEGIN");
              await m.run("CREATE TABLE __new_u (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, tag TEXT NOT NULL DEFAULT 'old')");
              await m.run("INSERT INTO __new_u SELECT id, v, tag FROM u");
              await m.run("DROP TABLE u");
              await m.run("ALTER TABLE __new_u RENAME TO u");
              if (rng.bool(0.5)) await m.run(`CREATE INDEX IF NOT EXISTS uv ON u (v)`);
              const [sum] = (await m.run("SELECT sum(v) FROM u")).rows[0]!.map(int);
              if (sum !== TOTAL) violations.push("migrator read " + sum);
              await m.run(abandon ? "ROLLBACK" : "COMMIT");
            } catch (e) {
              stats.conflicts++;
              if (m.inTransaction()) await m.run("ROLLBACK");
              throw e;
            }
          }).finally(() => (quiet = false));
          if (abandon) stats.rolledBack++;
          else stats.migrated++;
        }
      }).finally(() => (stop = true));
      await Promise.all([writer(0), writer(1), reader(), reader(), observer(), others(), splitter(), migrator()]);
      await c.splitter().recover();
    })());
    await c.rt.drain();
    await c.run(c.restartTx());
    let rows: SqlValue[][] = [];
    await c.run(guard("final", async () => {
      await c.newWorker().recoverOnlineDdl();
      rows = (await retry(c, rng, () => worker(c).run("SELECT id, v FROM u ORDER BY id"))).rows;
    }));
    const ids = new Set(rows.map((r) => Number(int(r[0]))));
    const lost = [...inserted].filter((id) => !ids.has(id));
    if (lost.length) violations.push("serializableMigration: lost " + lost);
    if (rows.reduce((n, r) => n + int(r[1]), 0n) !== TOTAL) violations.push("serializableMigration: the total changed");
    if (strayEntries(c)) violations.push("cleanRollback: stray entries " + strayEntries(c));
    if (c.meta.pendingDdlTxId()) violations.push("cleanRollback: pending_ddl is still held");
    if (c.meta.nextTableSweep()) violations.push("cleanRollback: a sweep remains");
    for (const i of c.meta.getCatalog().tablesByFoldedName.get("u")?.indexes ?? []) {
      const { missing, orphans } = indexDiff(c, "u", i.name);
      if (missing || orphans) violations.push(`index ${i.name}: missing=${missing} orphans=${orphans}`);
    }
    await c.rt.advanceBy(COMMIT_RETRY_BUDGET_MS + 31_000);
    c.tx.gcDecidedTxns(c.rt.now());
    if (c.storedTxRows().records) violations.push("transaction records leaked: " + c.storedTxRows().records);
    return { violations, stats, trace: c.trace };
  } finally {
    c.close();
  }
}

describe("読み書き・他の DDL・再起動・通信の障害の中の表の作り直し", () => {
  it.each(SEEDS)("seed %i: 確定済みの書込も読取も壊れず、作りかけの表は誰にも見えない", async (n) => {
    const { violations, stats } = await chaos(n);
    if (process.env.STATS === "1") console.log(n, JSON.stringify(stats));
    expect(violations.slice(0, 8)).toEqual([]);
    expect(stats.migrated + stats.rolledBack).toBe(4);
    expect(stats.commits).toBeGreaterThan(0);
    expect(stats.reads).toBeGreaterThan(10);
  }, 60_000);

  it("陰性対照: 検証を外すか途中で公開すれば、同じ検査器が違反を出す", async () => {
    for (const [fault, expected] of [["lostConcurrentWrite", /^serializableMigration|^reader|^migrator/], ["leakUncommittedDdl", /^visible tables/]] as const) {
      let caught = 0;
      for (let n = 1; n <= 6 && !caught; n++) if ((await chaos(n, { [fault]: true })).violations.some((v) => expected.test(v))) caught++;
      expect(caught, fault).toBeGreaterThan(0);
    }
  }, 120_000);

  it("同じ seed は RPC の順序まで同じになる", async () => {
    expect((await chaos(5)).trace).toEqual((await chaos(5)).trace);
  }, 60_000);
});

// ---------------------------------------------------------------------------
// インメモリの TxnClient でも同じ意味になること
// ---------------------------------------------------------------------------

it("インメモリの TxnClient でも、作り直し・ROLLBACK・SAVEPOINT が分散実装と同じ結果になる", async () => {
  const { c } = cluster({ regions: 2 });
  try {
    const script = async (e: SqlEngine) => {
      const out: string[] = [];
      const step = async (sql: string) => {
        try {
          const r = await e.run(sql);
          out.push(`${sql} => ${json(r.rows)} ${r.changes ?? ""} ${r.lastInsertRowid ?? ""}`);
        } catch (err) {
          out.push(`${sql} => ${(err as Error).name}`);
        }
      };
      for (const sql of [
        "CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT)", "INSERT INTO u VALUES (1, 10, 'r'), (2, 20, 'r')", "CREATE INDEX uv ON u (v)",
        "BEGIN", ...REBUILD.slice(0, 3), "SELECT * FROM u", "ROLLBACK", "SELECT * FROM u ORDER BY id",
        "BEGIN", ...REBUILD, "SAVEPOINT s", "CREATE UNIQUE INDEX uv ON u (v)", "INSERT INTO u (v) VALUES (20)", "INSERT INTO u (v) VALUES (30)", "ROLLBACK TO s",
        "INSERT INTO u (v) VALUES (20)", "CREATE UNIQUE INDEX uv ON u (v)", "DELETE FROM u WHERE id = 2", "CREATE UNIQUE INDEX uv ON u (v)",
        "SELECT * FROM u WHERE v = 20", "COMMIT", "SELECT * FROM u ORDER BY id", "INSERT INTO u (v) VALUES (20)", "SELECT tag, extra FROM u WHERE v = 10",
        "BEGIN", "DROP INDEX uv", "ALTER TABLE u ADD COLUMN w INTEGER DEFAULT 9", "INSERT INTO u (v) VALUES (20)", "COMMIT", "SELECT v, w FROM u ORDER BY id",
      ]) await step(sql);
      return out;
    };
    const distributed = await c.run(script(worker(c)));
    expect(await script(new SqlEngine(new InMemTxnClient()))).toEqual(distributed);
    expect(distributed.filter((l) => l.includes("ConstraintError"))).toHaveLength(3);
  } finally {
    c.close();
  }
});

// ---------------------------------------------------------------------------
// lastInsertRowid
// ---------------------------------------------------------------------------

it("INSERT は最後に入れた行の rowid を返し、入れた行がないか rowid のない表なら null を返す", async () => {
  const { c } = cluster({ regions: 2 });
  try {
    for (const e of [worker(c), new SqlEngine(new InMemTxnClient())]) {
      const run = (sql: string) => c.run(e.run(sql)).then((r) => r.lastInsertRowid);
      await run("CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT UNIQUE)");
      await run("CREATE TABLE h (v TEXT)");
      await run("CREATE TABLE w (k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID");
      expect(await run("INSERT INTO p (v) VALUES ('a'), ('b')")).toBe(2n);
      expect(await run("INSERT INTO p VALUES (-5, 'c')")).toBe(-5n);
      expect(await run("INSERT INTO p VALUES (9223372036854775807, 'd')")).toBe(9223372036854775807n);
      expect(await run("INSERT OR IGNORE INTO p (id, v) VALUES (70, 'a')")).toBeNull();
      expect(await run("INSERT INTO p (id, v) VALUES (70, 'a') ON CONFLICT (v) DO UPDATE SET v = 'z'")).toBeNull();
      expect(await run("INSERT OR REPLACE INTO p (id, v) VALUES (80, 'b')")).toBe(80n);
      expect(await run("INSERT INTO p (id, v) SELECT 90, 'q' WHERE 0")).toBeNull();
      expect(await run("INSERT INTO h VALUES ('a'), ('b'), ('c')")).toBe(3n);
      expect(await run("INSERT INTO h (rowid, v) VALUES (50, 'x')")).toBe(50n);
      expect(await run("INSERT INTO w VALUES ('k', 'v')")).toBeNull();
      expect(await run("UPDATE h SET v = 'y'")).toBeUndefined();
      expect(await run("DELETE FROM h")).toBeUndefined();
      expect(await run("SELECT 1")).toBeUndefined();
    }
  } finally {
    c.close();
  }
});

it("開いた取引が古い版で DDL を始めれば StaleSchemaError、まだ何も読み書きしていなければ最新の版から始める", async () => {
  const { c } = cluster({ regions: 2, catalogLeaseMs: 60_000 });
  try {
    await c.run((async () => {
      const e = await seed(c);
      const [touched, fresh] = [worker(c), worker(c)];
      for (const s of [touched, fresh]) await s.run("SELECT 1 FROM u");
      await touched.run("BEGIN");
      await touched.run("SELECT * FROM u");
      await fresh.run("BEGIN");
      await e.run("ALTER TABLE u ADD COLUMN z INTEGER");
      await expect(touched.run("CREATE TABLE a (id INTEGER PRIMARY KEY)")).rejects.toThrow(StaleSchemaError);
      await touched.run("ROLLBACK");
      await fresh.run("CREATE TABLE a (id INTEGER PRIMARY KEY)");
      await fresh.run("INSERT INTO u (id, z) VALUES (70, 7)");
      await fresh.run("COMMIT");
      expect(tables(c)).toEqual(["a", "u"]);
      expect(await rowsOf(touched, "SELECT z FROM u WHERE id = 70")).toBe(json([[sqlInt(7n)]]));
    })());
    assertSettled(c);
  } finally {
    c.close();
  }
});
