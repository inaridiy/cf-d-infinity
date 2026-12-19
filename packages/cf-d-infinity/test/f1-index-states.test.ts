// F1 式 4 段階オンライン DDL の索引状態 (Q4 `specs/q4_f1_online_ddl.qnt`) を Lane 1-B の DML / Optimizer で検証する。
//
// - 計画: `public` の索引だけが IndexScan / IndexLookup に使われる。
// - DML: `delete_only` は INSERT で索引を書かず、DELETE / UPDATE ではエントリが無くても墓標を積む。
//   `write_only` 以降は旧キーの墓標と新キーの書込を積む。UNIQUE 検査は `write_only` 以降だけ。
// - 隣接 2 epoch の Worker が並行に DML を確定し、時刻 S の backfill が S より新しい墓標に負けるとき、
//   `public` の索引が全表走査と過不足なく一致する (Q4 `publicIndexExact`)。
//   backfill の上書き (`clobber`) と `delete_only` の省略 (`skip`) を陰性対照として、同じ照合が破れることも確かめる。

import { describe, expect, it } from "vitest";
import type { CatalogDdlMutation, IndexKind, SchemaState, WriteOp } from "../src/contracts/phase1";
import { ConflictError, ConstraintError, SqlError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { InMemTxnClient, indexEntryForRow, isIndexEntryKey, type InMemF1Worker } from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";

// ローカル索引は主キー先頭列で始まる。単一列主キーでは主キー走査と区別がつかず計画に現れないので、
// 主キーを (g, id) とし、ローカル索引を (g, a)、グローバル索引を (a) にする。g = id % 2。
const TABLE_DDL = "CREATE TABLE t(g INTEGER, id INTEGER, a INTEGER, b TEXT, PRIMARY KEY(g, id)) WITHOUT ROWID";

/** global は (a)、local は (g, a)。 */
function indexOp(kind: Extract<IndexKind, "global" | "local">): Extract<CatalogDdlMutation, { kind: "create_index" }> {
  const cols = kind === "global" ? ["a"] : ["g", "a"];
  return {
    kind: "create_index",
    name: "ia",
    tableName: "t",
    ifNotExists: false,
    kind_: kind,
    columns: cols.map((columnName) => ({ columnName, dir: "ASC", collation: "BINARY" })),
  };
}

/** 索引を使う問い合わせ (global は a の等値で IndexLookup、local は g の等値と a の順で被覆走査)。 */
function probeSql(kind: "global" | "local"): string {
  return kind === "global" ? "SELECT g, id, a, b FROM t WHERE a = 30" : "SELECT g, a FROM t WHERE g = 1 ORDER BY a";
}

function hex(b: Uint8Array): string {
  return [...b].map((x) => x.toString(16).padStart(2, "0")).join("");
}

function rowsOf(res: { rows: SqlValue[][] }): string {
  return JSON.stringify(res.rows, (_k, v) => (typeof v === "bigint" ? v.toString() : v));
}

async function seed(engine: SqlEngine): Promise<void> {
  await engine.run(TABLE_DDL);
  for (let i = 1; i <= 6; i++) {
    await engine.run("INSERT INTO t VALUES (?, ?, ?, ?)", [
      sqlInt(BigInt(i % 2)),
      sqlInt(BigInt(i)),
      sqlInt(BigInt(i * 10)),
      sqlText(`r${i}`),
    ]);
  }
}

/** 確定順の書込のうち、索引 `ia` のキーへの書込だけを取り出す。 */
function indexOpsSince(client: InMemTxnClient, mark: number): WriteOp[] {
  const catalog = client.snapshotCatalog();
  const table = catalog.tablesByFoldedName.get("t")!;
  const index = table.indexes.find((i) => i.name === "ia")!;
  return client.committedOps.slice(mark).flatMap((c) => c.ops.filter((op) => isIndexEntryKey(op.key, table, index)));
}

/** 行 (id, a, b) に対する索引 `ia` のキー。 */
function keyFor(client: InMemTxnClient, id: number, a: number, b: string): string {
  const table = client.snapshotCatalog().tablesByFoldedName.get("t")!;
  const index = table.indexes.find((i) => i.name === "ia")!;
  const slots: SqlValue[] = [];
  const byName: Record<string, SqlValue> = {
    g: sqlInt(BigInt(id % 2)),
    id: sqlInt(BigInt(id)),
    a: sqlInt(BigInt(a)),
    b: sqlText(b),
  };
  for (const c of table.columns) slots[c.slotIndex] = byName[c.name]!;
  return hex(indexEntryForRow(table, index, slots)!.key);
}

function summarizeOps(ops: readonly WriteOp[]): string[] {
  return ops.map((op) => `${op.kind}:${hex(op.key)}`);
}

/** 索引を absent から public まで進める (reorg で S を取って backfill する)。 */
function buildToPublic(client: InMemTxnClient): void {
  client.publishIndexState("ia", "delete_only");
  client.publishIndexState("ia", "write_only");
  client.publishIndexState("ia", "reorg");
  client.takeIndexBackfillSnapshot("ia");
  client.runIndexBackfill("ia");
  client.publishIndexState("ia", "public");
}

describe("F1 索引状態: public の索引だけが計画に現れる", () => {
  for (const kind of ["global", "local"] as const) {
    it(`${kind}: absent → delete_only → write_only → reorg の間は全表走査、public で索引を使う`, async () => {
      const client = new InMemTxnClient({ maxBatchRows: 3 });
      const engine = new SqlEngine(client);
      const naive = new SqlEngine(client, { disableOptimizations: true });
      await seed(engine);
      const sql = probeSql(kind);
      const expected = rowsOf(await naive.run(sql));

      client.createIndexOnline(indexOp(kind));
      const seen: Record<string, string> = {};
      const states: SchemaState[] = ["absent", "delete_only", "write_only", "reorg", "public"];
      for (const st of states) {
        if (st !== "absent") {
          if (st === "public") {
            client.takeIndexBackfillSnapshot("ia");
            client.runIndexBackfill("ia");
          }
          client.publishIndexState("ia", st);
        }
        const plan = (await engine.explain(sql)).physical;
        seen[st] = plan;
        if (st === "public") {
          expect(plan, plan).toMatch(kind === "global" ? /IndexLookup\(t\.ia\[global\]/ : /CoprocessorScan\(idx:ia->/);
        } else {
          expect(plan, `${st}:\n${plan}`).not.toMatch(/t\.ia\[|idx:ia/);
        }
        // どの段階でも結果は全表走査と一致する。
        expect(rowsOf(await engine.run(sql)), `${st}`).toBe(expected);
      }
      // EXPLAIN QUERY PLAN 文でも同じ。
      const eqp = await engine.run(`EXPLAIN QUERY PLAN ${sql}`);
      expect(rowsOf(eqp)).toMatch(/t\.ia\[|idx:ia/);
    });
  }
});

describe("F1 索引状態: 段階ごとの索引書込 (delete_only の墓標・INSERT 省略)", () => {
  for (const kind of ["global", "local"] as const) {
    it(`${kind}: absent は何も書かず、delete_only は墓標だけ、write_only 以降は墓標と書込`, async () => {
      const client = new InMemTxnClient({ recordWriteOps: true });
      const engine = new SqlEngine(client);
      await seed(engine);
      client.createIndexOnline(indexOp(kind));

      const run = async (sql: string): Promise<string[]> => {
        const mark = client.committedOps.length;
        await engine.run(sql);
        return summarizeOps(indexOpsSince(client, mark));
      };

      // absent: 読みも書きもしない。
      expect(await run("INSERT INTO t VALUES (0, 100, 1000, 'x')")).toEqual([]);
      expect(await run("UPDATE t SET a = 1001 WHERE id = 100")).toEqual([]);
      expect(await run("DELETE FROM t WHERE id = 100")).toEqual([]);

      // delete_only: INSERT は索引を書かない。エントリが無い行でも DELETE / UPDATE は旧キーの墓標を積む。
      client.publishIndexState("ia", "delete_only");
      expect(await run("INSERT INTO t VALUES (1, 101, 1010, 'x')")).toEqual([]);
      expect(await run("UPDATE t SET a = 1011 WHERE id = 101")).toEqual([`delete:${keyFor(client, 101, 1010, "x")}`]);
      expect(await run("UPDATE t SET b = 'y' WHERE id = 101")).toEqual([`delete:${keyFor(client, 101, 1011, "x")}`]);
      expect(await run("DELETE FROM t WHERE id = 101")).toEqual([`delete:${keyFor(client, 101, 1011, "y")}`]);
      // 旧行のエントリは delete_only の間に一度も書かれていない (墓標は無から書かれた)。
      expect(client.checkIndexConsistency("ia").actual).toBe(0);
      // 主キーの変更も旧キーの墓標だけ。
      expect(await run("UPDATE t SET id = 106 WHERE id = 6")).toEqual([`delete:${keyFor(client, 6, 60, "r6")}`]);

      // write_only / reorg / public: 旧キーの墓標と新キーの書込。キーが変わらなければ書込だけ。
      for (const st of ["write_only", "reorg", "public"] as const) {
        if (st === "public") {
          client.takeIndexBackfillSnapshot("ia");
          client.runIndexBackfill("ia");
        }
        client.publishIndexState("ia", st);
        const id = { write_only: 200, reorg: 300, public: 400 }[st];
        expect(await run(`INSERT INTO t VALUES (0, ${id}, ${id * 10}, 'x')`), st).toEqual([
          `put:${keyFor(client, id, id * 10, "x")}`,
        ]);
        expect(await run(`UPDATE t SET a = ${id * 10 + 1} WHERE id = ${id}`), st).toEqual([
          `delete:${keyFor(client, id, id * 10, "x")}`,
          `put:${keyFor(client, id, id * 10 + 1, "x")}`,
        ]);
        // write_only / reorg は Q4 backfill との整合のためキー不変でも put を積む。
        // public は backfill 完了済みなのでキー・値とも不変なら冗長 put を省略する (DINF-R2A)。
        expect(await run(`UPDATE t SET b = 'z' WHERE id = ${id}`), st).toEqual(
          st === "public" ? [] : [`put:${keyFor(client, id, id * 10 + 1, "z")}`],
        );
        expect(await run(`DELETE FROM t WHERE id = ${id}`), st).toEqual([
          `delete:${keyFor(client, id, id * 10 + 1, "z")}`,
        ]);
      }
      const c = client.checkIndexConsistency("ia");
      expect(c.missing).toEqual([]);
      expect(c.orphan).toEqual([]);
    });
  }

  it("UNIQUE は write_only 以降だけ検査し、delete_only では検査しない。public 以外は ON CONFLICT の対象にならない", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    await seed(engine);
    await engine.run("CREATE UNIQUE INDEX ua ON t(a)");
    await expect(engine.run("INSERT INTO t VALUES (0, 50, 10, 'dup')")).rejects.toBeInstanceOf(ConstraintError);
    await engine.run("INSERT INTO t VALUES (0, 50, 10, 'dup') ON CONFLICT (a) DO NOTHING");
    expect((await engine.explain("SELECT id, b FROM t WHERE a = 10")).physical).toContain("t.ua[");

    // 撤去側の write_only: 書込と UNIQUE 検査を続ける。計画と ON CONFLICT 対象からは外れる。
    client.publishIndexState("ua", "write_only");
    await expect(engine.run("INSERT INTO t VALUES (1, 51, 10, 'dup')")).rejects.toBeInstanceOf(ConstraintError);
    await expect(engine.run("INSERT INTO t VALUES (1, 51, 10, 'dup') ON CONFLICT (a) DO NOTHING")).rejects.toBeInstanceOf(SqlError);
    expect((await engine.explain("SELECT id, b FROM t WHERE a = 10")).physical).not.toMatch(/t\.ua\[|idx:ua/);

    // delete_only: 投入途中とみなすので一意性を課さない。
    client.publishIndexState("ua", "delete_only");
    await engine.run("INSERT INTO t VALUES (0, 52, 10, 'dup')");
    const rows = await engine.run("SELECT id FROM t WHERE a = 10 ORDER BY id");
    expect(rows.rows).toEqual([[sqlInt(1n)], [sqlInt(52n)]]);
  });
});

/** 1 回の DML の種類。Worker ごとに書く行を分け、同じ行への並行書込 (失われた更新) を避ける。 */
type Dml = (engine: SqlEngine) => Promise<unknown>;

const ins = (id: number, a: number): Dml => (e) => e.run(`INSERT INTO t VALUES (${id % 2}, ${id}, ${a}, 'w')`);
/** 主キーの点アクセス。全表走査にすると他 Worker の行を読み、直列化検査で不要な競合になる。 */
const pk = (id: number): string => `g = ${id % 2} AND id = ${id}`;
const upd = (id: number, a: number): Dml => (e) => e.run(`UPDATE t SET a = ${a} WHERE ${pk(id)}`);
const mov = (id: number, to: number): Dml => (e) => e.run(`UPDATE t SET g = ${to % 2}, id = ${to} WHERE ${pk(id)}`);
const del = (id: number): Dml => (e) => e.run(`DELETE FROM t WHERE ${pk(id)}`);

interface Scenario {
  readonly client: InMemTxnClient;
  readonly admin: SqlEngine;
  readonly w1: InMemF1Worker;
  readonly w2: InMemF1Worker;
  readonly e1: SqlEngine;
  readonly e2: SqlEngine;
}

async function setupScenario(): Promise<Scenario> {
  const client = new InMemTxnClient({ maxBatchRows: 3, enforceSerializable: true, recordWriteOps: true });
  const admin = new SqlEngine(client);
  await admin.run(TABLE_DDL);
  for (let i = 1; i <= 8; i++) await admin.run(`INSERT INTO t VALUES (${i % 2}, ${i}, ${i * 10}, 'r')`);
  const w1 = client.f1Worker();
  const w2 = client.f1Worker();
  return { client, admin, w1, w2, e1: new SqlEngine(w1), e2: new SqlEngine(w2) };
}

/** 全行について、public の索引を使う計画と全表走査の結果が一致することを確かめる。 */
async function expectQueriesMatchFullScan(client: InMemTxnClient): Promise<void> {
  const engine = new SqlEngine(client);
  const naive = new SqlEngine(client, { disableOptimizations: true });
  const all = await naive.run("SELECT id, a FROM t ORDER BY id");
  for (const row of all.rows) {
    const sql = `SELECT id, a FROM t WHERE a = ${String((row[1] as { value: bigint }).value)} ORDER BY id`;
    expect(rowsOf(await engine.run(sql)), sql).toBe(rowsOf(await naive.run(sql)));
  }
  for (const g of [0, 1]) {
    const sql = `SELECT g, a FROM t WHERE g = ${g} ORDER BY a`;
    expect(rowsOf(await engine.run(sql)), sql).toBe(rowsOf(await naive.run(sql)));
  }
  const range = "SELECT count(*), sum(id) FROM t WHERE a BETWEEN 15 AND 75";
  expect(rowsOf(await engine.run(range))).toBe(rowsOf(await naive.run(range)));
}

describe("F1 索引状態: 隣接 2 epoch の並行 DML と backfill (Q4 publicIndexExact)", () => {
  for (const kind of ["global", "local"] as const) {
    it(`${kind}: absent+delete_only, delete_only+write_only, write_only+reorg+backfill, reorg+public の並行 DML の後、索引が全表走査と一致する`, async () => {
      const { client, w1, w2, e1, e2 } = await setupScenario();
      // epoch e0 (索引なし) → absent。両 Worker は absent を借りる。
      client.createIndexOnline(indexOp(kind));
      w1.renew();
      w2.renew();

      // (1) absent (w2) + delete_only (w1)。
      client.publishIndexState("ia", "delete_only");
      w1.renew();
      await ins(101, 1010)(e1); // delete_only: エントリなし
      await ins(201, 2010)(e2); // absent: エントリなし
      await del(101)(e2); // absent が delete_only の挿入行を消す (墓標なし、エントリもなし)
      await upd(1, 11)(e1); // delete_only: 墓標
      await del(2)(e1);
      await upd(3, 31)(e2);
      w2.renew();

      // (2) delete_only (w2) + write_only (w1)。w2 は明示取引で epoch を保持したまま公開を跨ぐ。
      await e2.run("BEGIN");
      await ins(202, 2020)(e2);
      client.publishIndexState("ia", "write_only");
      w1.renew();
      w2.renew(); // 借用は更新しても、開いた取引は delete_only の版を保持し続ける。
      await ins(102, 1020)(e1); // write_only: エントリを書く
      await ins(103, 1030)(e1);
      await upd(4, 41)(e1);
      await del(201)(e2); // delete_only の取引の中: 墓標のみ
      await upd(5, 51)(e2);
      expect(() => client.publishIndexState("ia", "reorg")).toThrow(/F1 window/);
      await e2.run("COMMIT");
      await del(103)(e2); // w2 は write_only を借り直した: 墓標
      await mov(102, 104)(e2); // 主キーの変更: 旧キー墓標 + 新キー書込

      // (3) write_only (w2) + reorg (w1) + backfill。S の後に S の行を更新・削除する。
      client.publishIndexState("ia", "reorg");
      w1.renew();
      client.takeIndexBackfillSnapshot("ia");
      await upd(6, 61)(e1); // reorg: S の行を S の後に更新
      await del(7)(e2); // write_only: S の行を S の後に削除 (索引エントリはまだ無い)
      await mov(8, 108)(e2);
      await ins(105, 1050)(e2);
      w2.renew();
      expect(() => client.publishIndexState("ia", "public")).toThrow(/backfill/);
      client.runIndexBackfill("ia");
      await upd(104, 1041)(e1);
      await del(6)(e2);

      // (4) reorg (w2) + public (w1)。
      client.publishIndexState("ia", "public");
      w1.renew();
      await ins(106, 1060)(e2); // reorg: 書く
      await del(105)(e2);
      await upd(108, 81)(e1); // public
      await ins(107, 1070)(e1);
      w2.renew();
      await upd(107, 1071)(e2);

      const c = client.checkIndexConsistency("ia");
      expect(c.missing, "missing").toEqual([]);
      expect(c.orphan, "orphan").toEqual([]);
      expect(c.expected).toBeGreaterThan(0);
      await expectQueriesMatchFullScan(client);
    });

    it(`${kind}: 陰性対照 — backfill が S より新しい墓標を上書きすると、消えた行のエントリが残る (Q4 clobber)`, async () => {
      const { client, w1, w2, e1, e2 } = await setupScenario();
      client.createIndexOnline(indexOp(kind));
      w1.renew();
      w2.renew();
      for (const st of ["delete_only", "write_only", "reorg"] as const) {
        client.publishIndexState("ia", st);
        w1.renew();
        w2.renew();
      }
      client.takeIndexBackfillSnapshot("ia");
      await del(7)(e1);
      await upd(6, 61)(e2);
      client.runIndexBackfill("ia", { clobber: true });
      client.publishIndexState("ia", "public");
      const c = client.checkIndexConsistency("ia");
      expect(c.orphan.length).toBe(2); // 行 7 のエントリと、行 6 の旧エントリ
    });

    it(`${kind}: 陰性対照 — delete_only を飛ばすと absent の Worker の削除が墓標を残さず、エントリが孤立する (Q4 skip)`, async () => {
      const { client, w1, w2, e1, e2 } = await setupScenario();
      client.createIndexOnline(indexOp(kind));
      w1.renew();
      w2.renew();
      client.publishIndexState("ia", "write_only", { allowSkip: true });
      w1.renew();
      await ins(101, 1010)(e1); // write_only: エントリを書く
      await del(101)(e2); // absent: 墓標を書かない
      w2.renew();
      client.publishIndexState("ia", "reorg");
      w1.renew();
      w2.renew();
      client.takeIndexBackfillSnapshot("ia");
      client.runIndexBackfill("ia");
      client.publishIndexState("ia", "public");
      const c = client.checkIndexConsistency("ia");
      expect(c.orphan.length).toBe(1);
    });
  }

  it("乱択: 2 Worker の DML・借り直し・明示取引・公開・backfill を混ぜても、public の索引が全表走査と一致する", async () => {
    const SEEDS = 24;
    let publishedInLoop = 0;
    let dmlOk = 0;
    for (let seed = 1; seed <= SEEDS; seed++) {
      const kind = seed % 2 === 0 ? "global" : "local";
      const rng = new SeededRng(seed);
      const { client, w1, w2, e1, e2 } = await setupScenario();
      client.createIndexOnline(indexOp(kind));
      w1.renew();
      w2.renew();
      const workers = [
        { w: w1, e: e1 },
        { w: w2, e: e2 },
      ];
      let nextId = 1000;
      const order: SchemaState[] = ["delete_only", "write_only", "reorg", "public"];
      let phase = 0;
      let snapshotTaken = false;
      let backfilled = false;
      const liveIds = async (): Promise<number[]> =>
        (await new SqlEngine(client).run("SELECT id FROM t")).rows.map((r) => Number((r[0] as { value: bigint }).value));

      for (let step = 0; step < 120 && phase < order.length; step++) {
        const pick = rng.int(0, 10);
        const wk = workers[rng.int(0, 2)]!;
        if (pick <= 5) {
          const ids = await liveIds();
          const target = ids.length > 0 ? ids[rng.int(0, ids.length)]! : 1;
          const kindOp = rng.int(0, 4);
          const op =
            kindOp === 0
              ? ins(nextId++, rng.int(0, 200))
              : kindOp === 1
                ? upd(target, rng.int(0, 200))
                : kindOp === 2
                  ? mov(target, nextId++)
                  : del(target);
          try {
            await op(wk.e);
            dmlOk++;
          } catch (err) {
            if (!(err instanceof ConflictError || err instanceof ConstraintError)) throw err;
          }
        } else if (pick === 6) {
          if (wk.e.inTransaction()) {
            try {
              await wk.e.run("COMMIT");
            } catch (err) {
              if (!(err instanceof ConflictError)) throw err;
            }
          } else {
            await wk.e.run("BEGIN");
          }
        } else if (pick === 7) {
          wk.w.renew();
        } else {
          // 公開できるときだけ次の段へ。reorg では S を取ってから backfill を済ませる。
          const cur = phase === 0 ? "absent" : order[phase - 1];
          if (cur === "reorg" && !snapshotTaken) {
            client.takeIndexBackfillSnapshot("ia");
            snapshotTaken = true;
          } else if (cur === "reorg" && !backfilled) {
            client.runIndexBackfill("ia");
            backfilled = true;
          } else if (client.canPublishEpoch()) {
            client.publishIndexState("ia", order[phase]!);
            phase++;
            publishedInLoop++;
          }
        }
      }
      // 残りの段を締めくくる: 取引を閉じ、借り直してから公開する。
      for (const wk of workers) {
        if (wk.e.inTransaction()) {
          try {
            await wk.e.run("COMMIT");
          } catch (err) {
            if (!(err instanceof ConflictError)) throw err;
          }
        }
      }
      while (phase < order.length) {
        w1.renew();
        w2.renew();
        const cur = phase === 0 ? "absent" : order[phase - 1];
        if (cur === "reorg") {
          if (!snapshotTaken) client.takeIndexBackfillSnapshot("ia");
          if (!backfilled) client.runIndexBackfill("ia");
          snapshotTaken = backfilled = true;
        }
        client.publishIndexState("ia", order[phase]!);
        phase++;
      }
      // public の後も旧版 (reorg) の Worker と並行に書く。
      await ins(nextId++, 77)(e1);
      w1.renew();
      w2.renew();
      await upd(1, 78)(e2);

      const c = client.checkIndexConsistency("ia");
      expect(c.missing, `seed ${seed} missing`).toEqual([]);
      expect(c.orphan, `seed ${seed} orphan`).toEqual([]);
      await expectQueriesMatchFullScan(client);
    }
    // 乱択が実際に段の公開と DML を混ぜていること (締めくくりの公開だけで終わっていない)。
    expect(publishedInLoop).toBeGreaterThan(SEEDS * 2);
  });
});
