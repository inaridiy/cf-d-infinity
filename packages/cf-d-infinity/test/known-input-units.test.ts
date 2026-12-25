// 入力が全て手元にある仕事 (D1 の batch・libSQL の batch と migrate・BEGIN から COMMIT までを含む 1 つの文面・自動確定の
// DML と DDL) は、同じ行を取り合っても SQLITE_BUSY で失敗しない (I2)。D1 と SQLite では書き手が並んで待つので、D1 向けに
// 書かれたアプリは再試行を持たない。
//
// 検査は、値が 1 ずつ増えるカウンタで行う。カウンタの値はその行の版の番号なので、各単位が読んだ番号と書いた番号だけから、
// 単位どうしの順序 (ww・wr・rw と、終わってから始まった順) が一意に決まる。
//   - 順序に閉路がない (直列化可能で、外から見た順序とも合う)。
//   - どの番号もちょうど 1 つの単位が書いている (失われた更新も二重の適用もない)。
//   - 各単位が記録に残した行は、成功なら 1 組、COMMIT_OUTCOME_UNKNOWN なら高々 1 組である。
//   - last_insert_rowid() は、やり直した後も、その単位自身が入れた行を指す。

import { createClient } from "@libsql/client/http";
import { afterEach, expect, it } from "vitest";
import { D1Database } from "../src/api/d1-api";
import { EngineExecutor } from "../src/api/executor";
import { handleHrana, LocalHranaHost } from "../src/api/hrana";
import { errorCode } from "../src/api/wire";
import type { TxnClient } from "../src/contracts/phase1";
import { CommitOutcomeUnknownError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import type { UnitFaults } from "../src/exec/unit-retry";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

type Cluster = SimCluster<V2CoprocessorPlan>;
const clusters: Cluster[] = [];
afterEach(() => {
  while (clusters.length) clusters.pop()!.close();
});

const COUNTERS = 4;
const CLIENTS = 8;
const ROUNDS = 6;

/** 確定の一部を、適用された後か、届く前に、成否の分からないまま失わせる。 */
function losingReplies(inner: TxnClient, rng: SeededRng): TxnClient {
  return new Proxy(inner, {
    get(target, prop) {
      const v: unknown = Reflect.get(target, prop, target);
      if (prop !== "begin") return typeof v === "function" ? v.bind(target) : v;
      return async (opts: Parameters<TxnClient["begin"]>[0]) => {
        const handle = await target.begin(opts);
        return new Proxy(handle, {
          get(tx, p) {
            const f: unknown = Reflect.get(tx, p, tx);
            if (p !== "commit" || opts?.readOnly) return typeof f === "function" ? f.bind(tx) : f;
            return async () => {
              if (rng.bool(0.04)) {
                await tx.rollback();
                throw new CommitOutcomeUnknownError();
              }
              const res = await tx.commit();
              if (rng.bool(0.08)) throw new CommitOutcomeUnknownError();
              return res;
            };
          },
        });
      };
    },
  });
}

/** 1 つの接続元。Worker ごとに経路・カタログ・ホットキーの写しを別に持つ。 */
function connect(c: Cluster, client: TxnClient, faults?: UnitFaults) {
  const executor = new EngineExecutor(client, { runtime: c.rt, ...(faults ? { faults } : {}) });
  const host = new LocalHranaHost({ runtime: c.rt, openSession: () => executor.openSession() });
  const libsql = createClient({
    url: "http://dinf.test",
    fetch: async (input: Request | string | URL, init?: RequestInit) =>
      (await handleHrana(input instanceof Request ? input : new Request(input, init), { local: host, route: () => host })) ??
      new Response("not found", { status: 404 }),
  });
  return { d1: new D1Database(executor), libsql };
}

const KINDS = ["d1-batch", "libsql-batch", "d1-exec", "libsql-sequence", "dml", "read-batch", "ddl", "libsql-migrate"] as const;
type Kind = (typeof KINDS)[number];

interface Unit {
  readonly id: number;
  readonly kind: Kind;
  readonly start: number;
  finish: number;
  outcome: "ok" | "unknown" | { readonly code: string; readonly message: string };
  /** この単位が 1 ずつ増やすカウンタ。 */
  readonly targets: readonly number[];
  /** カウンタごとに見た番号。増やしたカウンタでは、増やした後の番号。 */
  readonly saw: Map<number, number>;
}

/** 閉路があれば、通った単位の番号を返す。 */
function cycleOf(edges: Map<number, Set<number>>): number[] | null {
  const state = new Map<number, 1 | 2>();
  const path: number[] = [];
  const visit = (n: number): number[] | null => {
    state.set(n, 1);
    path.push(n);
    for (const m of edges.get(n) ?? []) {
      if (state.get(m) === 1) return [...path.slice(path.indexOf(m)), m];
      if (!state.has(m)) {
        const found = visit(m);
        if (found) return found;
      }
    }
    path.pop();
    state.set(n, 2);
    return null;
  };
  for (const n of edges.keys()) {
    const found = state.has(n) ? null : visit(n);
    if (found) return found;
  }
  return null;
}

async function scenario(seed: number, opts: { faulty: boolean; ddl: boolean; faults?: UnitFaults }) {
  const c: Cluster = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 4,
    splitTables: [1, 2, 3, 4, 5, 6],
    coprocessorRunner: runV2Coprocessor,
    maxDelayMs: 8,
    ...(opts.faulty ? { duplicateRate: 0.05, dropRate: 0.05, restartRate: 0.01, txRestartRate: 0.01, metaRestartRate: 0.01 } : {}),
  });
  clusters.push(c);
  const rng = new SeededRng(seed + 5000);
  const units: Unit[] = [];
  let order = 0;

  async function unit(client: ReturnType<typeof connect>, id: number, kind: Kind) {
    const a = rng.int(0, COUNTERS);
    const b = (a + rng.int(1, COUNTERS)) % COUNTERS;
    const r = rng.int(0, COUNTERS);
    const targets = kind === "ddl" || kind === "read-batch" ? [] : [a, b];
    const u: Unit = { id, kind, start: ++order, finish: 0, outcome: "ok", targets, saw: new Map() };
    units.push(u);
    // 2 つのカウンタを、単位ごとに違う順で増やす。増やした後の番号は記録の表にも残すので、結果を返さない入口でも調べられる。
    const writes = [
      `UPDATE counters SET v = v + 1 WHERE id = ${a}`,
      `UPDATE counters SET v = v + 1 WHERE id = ${b}`,
      `INSERT INTO log (unit) VALUES (${id})`,
      `INSERT INTO child VALUES (last_insert_rowid(), ${id})`,
      `INSERT INTO seen SELECT ${id}, id, v FROM counters WHERE id IN (${a}, ${b}, ${r})`,
    ];
    const note = (rows: readonly object[]) =>
      (rows as { id: unknown; v: unknown }[]).forEach((x) => u.saw.set(Number(x.id), Number(x.v)));
    try {
      switch (kind) {
        case "d1-batch":
          await client.d1.batch(writes.map((s) => client.d1.prepare(s)));
          break;
        case "libsql-batch":
          await client.libsql.batch(writes, "write");
          break;
        case "libsql-migrate":
          await client.libsql.migrate([...(opts.ddl ? [`CREATE TABLE m${id} (x)`] : []), ...writes]);
          break;
        case "d1-exec":
          await client.d1.exec(["BEGIN", ...writes, "COMMIT"].join(";\n"));
          break;
        case "libsql-sequence":
          await client.libsql.executeMultiple(["BEGIN IMMEDIATE", ...writes, "COMMIT"].join(";\n"));
          break;
        case "dml": {
          const sql = `UPDATE counters SET v = v + 1 WHERE id IN (${a}, ${b}) RETURNING id, v`;
          note((await client.d1.prepare(sql).all()).results);
          break;
        }
        case "read-batch": {
          const reads = [a, b].map((k) => `SELECT id, v FROM counters WHERE id = ${k}`);
          if (rng.bool()) for (const x of await client.d1.batch(reads.map((s) => client.d1.prepare(s)))) note(x.results);
          else for (const x of await client.libsql.batch(reads, "read")) note(x.rows);
          break;
        }
        case "ddl": {
          const how = id % 3;
          if (how === 0) await client.d1.prepare(`CREATE TABLE n${id} (x INTEGER)`).run();
          else if (how === 1) await client.d1.prepare(`CREATE INDEX i${id} ON log (unit)`).run();
          else await client.libsql.execute(`ALTER TABLE log ADD COLUMN c${id} INTEGER`);
          break;
        }
      }
    } catch (e) {
      const code = errorCode(e);
      u.outcome = code === "COMMIT_OUTCOME_UNKNOWN" ? "unknown" : { code, message: e instanceof Error ? e.message : String(e) };
    }
    u.finish = ++order;
  }

  await c.run(
    (async () => {
      const db = new D1Database(new EngineExecutor(c.client, { runtime: c.rt }));
      const setup = [
        "CREATE TABLE counters (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
        "CREATE TABLE log (id INTEGER PRIMARY KEY, unit INTEGER NOT NULL)",
        "CREATE TABLE child (log_id INTEGER, unit INTEGER)",
        "CREATE TABLE seen (unit INTEGER, counter INTEGER, v INTEGER)",
        `INSERT INTO counters VALUES ${Array.from({ length: COUNTERS }, (_, i) => `(${i}, 0)`).join(", ")}`,
      ];
      for (const s of setup) await db.prepare(s).run();
      const kinds = KINDS.filter((k) => opts.ddl || k !== "ddl");
      await Promise.all(
        Array.from({ length: CLIENTS }, async (_, n) => {
          const worker = c.newWorker();
          const client = connect(c, opts.faulty ? losingReplies(worker, new SeededRng(seed * 100 + n)) : worker, opts.faults);
          for (let round = 0; round < ROUNDS; round++) {
            await sleep(c.rt, rng.int(0, 6));
            await unit(client, round * CLIENTS + n + 1, kinds[(round * 3 + n) % kinds.length]!);
          }
        }),
      );
    })(),
  );

  // 失敗がないこと。成否の分からない COMMIT だけは、やり直してはならないので、そのまま返ってよい。
  expect(units.filter((u) => typeof u.outcome === "object").map((u) => `${u.kind} #${u.id}: ${JSON.stringify(u.outcome)}`)).toEqual([]);
  if (!opts.faulty) expect(units.filter((u) => u.outcome !== "ok")).toEqual([]);

  const db = new D1Database(new EngineExecutor(c.newWorker(), { runtime: c.rt }));
  const rows = <T>(sql: string) => c.run((async () => (await db.prepare(sql).all<T>()).results)());
  const log = await rows<{ id: number; unit: number }>("SELECT id, unit FROM log");
  const child = await rows<{ log_id: number; unit: number }>("SELECT * FROM child");
  const seen = await rows<{ unit: number; counter: number; v: number }>("SELECT * FROM seen");
  const final = new Map((await rows<{ id: number; v: number }>("SELECT id, v FROM counters")).map((x) => [x.id, x.v]));
  const names = new Set((await rows<{ name: string }>("SELECT name FROM sqlite_schema")).map((x) => x.name));
  const logColumns = new Set((await rows<{ name: string }>("SELECT name FROM pragma_table_info('log')")).map((x) => x.name));

  const logging = new Set<Kind>(["d1-batch", "libsql-batch", "d1-exec", "libsql-sequence", "libsql-migrate"]);
  for (const u of units) {
    const mine = log.filter((x) => x.unit === u.id);
    const label = `${u.kind} #${u.id}`;
    if (logging.has(u.kind)) {
      if (u.outcome === "ok") expect(mine.length, label).toBe(1);
      else expect(mine.length, label).toBeLessThanOrEqual(1);
    }
    const notes = seen.filter((x) => x.unit === u.id);
    expect(child.filter((x) => x.unit === u.id).map((x) => x.log_id), `last_insert_rowid of ${label}`).toEqual(mine.map((x) => x.id));
    if (u.kind === "ddl" && u.outcome === "ok")
      expect(u.id % 3 === 2 ? logColumns.has(`c${u.id}`) : names.has(`${u.id % 3 ? "i" : "n"}${u.id}`), label).toBe(true);
    if (u.kind === "libsql-migrate" && opts.ddl) expect(names.has(`m${u.id}`), label).toBe(mine.length === 1);
    for (const x of notes) u.saw.set(x.counter, x.v);
  }

  const edges = new Map<number, Set<number>>(units.map((u) => [u.id, new Set<number>()]));
  const link = (from: number | undefined, to: number | undefined) => {
    if (from !== undefined && to !== undefined && from !== to) edges.get(from)!.add(to);
  };
  for (let k = 0; k < COUNTERS; k++) {
    const writer = new Map<number, number>();
    for (const u of units) {
      const v = u.targets.includes(k) ? u.saw.get(k) : undefined;
      if (v === undefined) continue;
      expect(writer.get(v), `counter ${k} version ${v} has two writers`).toBeUndefined();
      writer.set(v, u.id);
    }
    // 書き手の見つからない番号は、返事を失った自動確定の DML のものだけである (記録を残さず、番号も受け取れていない)。
    const lost = units.filter((u) => u.kind === "dml" && u.outcome === "unknown" && u.targets.includes(k)).length;
    expect(Math.max(0, ...writer.keys())).toBeLessThanOrEqual(final.get(k)!);
    expect(final.get(k)! - writer.size, `versions of counter ${k} without a writer`).toBeLessThanOrEqual(lost);
    for (const u of units) {
      const v = u.saw.get(k);
      if (v === undefined) continue;
      if (u.targets.includes(k)) link(writer.get(v - 1), u.id);
      else {
        link(writer.get(v), u.id);
        link(u.id, writer.get(v + 1));
      }
    }
  }
  const known = units.filter((u) => u.outcome === "ok");
  for (const u of known) for (const w of known) if (u.finish < w.start) link(u.id, w.id);
  expect(cycleOf(edges)).toBeNull();
  return { units, trace: c.trace };
}

const seeds = process.env.UNIT_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4];

it.each(seeds)("行を取り合う batch・exec・DML が、どれも待って成功する seed %i", async (seed) => {
  await scenario(seed, { faulty: false, ddl: false });
}, 60_000);

it.each(seeds)("DDL と並んでも、どれも待って成功する seed %i", async (seed) => {
  await scenario(seed, { faulty: false, ddl: true });
}, 60_000);

it.each(seeds)("RPC の欠落・重複・再起動があっても、成否の分からない COMMIT のほかは失敗しない seed %i", async (seed) => {
  await scenario(seed, { faulty: true, ddl: true });
}, 60_000);

it("陰性対照: 成否の分からない COMMIT をやり直すと、2 度の適用が見つかる", async () => {
  for (let seed = 1; seed <= 20; seed++) {
    const error = await scenario(seed, { faulty: true, ddl: false, faults: { retryUnknownCommit: true } }).then(
      () => undefined,
      (e: Error) => e,
    );
    if (!error) continue;
    expect(error.message).toMatch(/toBe|to be/);
    return;
  }
  throw Error("not caught");
}, 60_000);

// 起動時に CREATE … IF NOT EXISTS を流すアプリは、新しい版を出した直後に、全ての isolate が同じ移行を同時に流す。
it.each(["batch", "exec", "1 文ずつ"])("全ての接続が起動時に同じ移行を同時に流しても、どれも成功する: %s", async (how) => {
  const c: Cluster = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 2, coprocessorRunner: runV2Coprocessor, maxDelayMs: 20 });
  clusters.push(c);
  const migration = [
    ...[1, 2, 3, 4].flatMap((i) => [
      `CREATE TABLE IF NOT EXISTS a${i} (id INTEGER PRIMARY KEY, k TEXT, v INT)`,
      `CREATE INDEX IF NOT EXISTS a${i}_k ON a${i} (k)`,
    ]),
    "INSERT OR IGNORE INTO a1 VALUES (1, 'x', 1)",
    "CREATE TABLE IF NOT EXISTS copy AS SELECT * FROM a1",
  ];
  const connect = () => new D1Database(new EngineExecutor(c.newWorker(), { runtime: c.rt }));
  await c.run(
    (async () => {
      const outcomes = await Promise.all(
        Array.from({ length: CLIENTS }, async () => {
          const db = connect();
          try {
            if (how === "batch") await db.batch(migration.map((sql) => db.prepare(sql)));
            else if (how === "exec") await db.exec(migration.join(";\n"));
            else for (const sql of migration) await db.prepare(sql).run();
            return "ok";
          } catch (e) {
            return errorCode(e);
          }
        }),
      );
      expect(outcomes).toEqual(outcomes.map(() => "ok"));
      const row = await connect().prepare("SELECT (SELECT count(*) FROM sqlite_master) AS objects, (SELECT count(*) FROM a1) AS n, (SELECT count(*) FROM copy) AS copied").first();
      expect(row).toEqual({ objects: 9, n: 1, copied: 1 });
    })(),
  );
}, 60_000);
