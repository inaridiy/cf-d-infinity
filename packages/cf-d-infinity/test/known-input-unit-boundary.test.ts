// やり直してよい範囲の境目 (Q2e)。競合は、取引の COMMIT の直前に別の接続が同じ行へ書くことで、決まった場所に起こす。
// 故障スイッチ (src/exec/unit-retry.ts の UnitFaults) を入れると、同じ照合がどれも違反を見つける。

import { afterEach, describe, expect, it } from "vitest";
import { D1Database } from "../src/api/d1-api";
import { EngineExecutor } from "../src/api/executor";
import { handleHrana, LocalHranaHost } from "../src/api/hrana";
import { errorCode } from "../src/api/wire";
import type { TxnClient, TxnHandle } from "../src/contracts/phase1";
import { CommitOutcomeUnknownError, ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { UnitFaults } from "../src/exec/unit-retry";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SimCluster } from "./sim/sim-cluster";

type Cluster = SimCluster<V2CoprocessorPlan>;
type OnCommit = (n: number, commit: () => ReturnType<TxnHandle["commit"]>) => ReturnType<TxnHandle["commit"]>;
const clusters: Cluster[] = [];
afterEach(() => {
  while (clusters.length) clusters.pop()!.close();
});

/** 書込のある取引の n 回目 (1 から) の確定に割り込む接続。lockKeys は、取引を始めるたびに渡されたロックのキーの数。 */
function intercepted(inner: TxnClient, onCommit: OnCommit) {
  let commits = 0;
  const lockKeys: number[] = [];
  const client = new Proxy(inner, {
    get(target, prop) {
      if (prop === "begin")
        return async (opts: Parameters<TxnClient["begin"]>[0]) => {
          const handle = await target.begin(opts);
          if (opts?.readOnly) return handle;
          lockKeys.push(opts?.lockKeys?.length ?? 0);
          return new Proxy(handle, {
            get(tx, p) {
              if (p === "commit") return () => onCommit(++commits, () => tx.commit());
              const v: unknown = Reflect.get(tx, p, tx);
              return typeof v === "function" ? v.bind(tx) : v;
            },
          });
        };
      const v: unknown = Reflect.get(target, prop, target);
      return typeof v === "function" ? v.bind(target) : v;
    },
  });
  return { client, lockKeys, commits: () => commits };
}

function setup(faults: UnitFaults = {}, simFaults = {}) {
  const c: Cluster = new SimCluster<V2CoprocessorPlan>({
    seed: 1,
    regions: 4,
    splitTables: [1, 2, 3],
    coprocessorRunner: runV2Coprocessor,
    ...simFaults,
  });
  clusters.push(c);
  const other = new SqlEngine(c.newWorker());
  const open = (onCommit: OnCommit = (_, commit) => commit()) => {
    const hooked = intercepted(c.newWorker(), onCommit);
    const executor = new EngineExecutor(hooked.client, { runtime: c.rt, faults });
    const host = new LocalHranaHost({ runtime: c.rt, openSession: () => executor.openSession() });
    const post = async (body: { baton?: string | null; requests: unknown[] }) => {
      const req = new Request("http://dinf.test/v3/pipeline", { method: "POST", body: JSON.stringify({ baton: null, ...body }) });
      return (await (await handleHrana(req, { local: host, route: () => host }))!.json()) as {
        baton: string | null;
        results: { type: string; error?: { code: string }; response?: { result: { step_results: unknown[]; step_errors: ({ code: string } | null)[] } } }[];
      };
    };
    return { ...hooked, d1: new D1Database(executor), post };
  };
  const rows = async (sql: string) => (await other.execute(sql)).rows.map((r) => r.map((v) => (v === null || v.tag === "blob" ? null : Number(v.value))));
  return { c, other, open, rows };
}
type World = ReturnType<typeof setup>;
const batch = (steps: { sql: string; condition?: unknown }[]) => ({
  type: "batch",
  batch: { steps: steps.map(({ sql, condition }) => ({ stmt: { sql }, condition: condition ?? null })) },
});
const ok = (step: number) => ({ type: "ok", step });
const close = { type: "close" };

/** 全ての入口。どれも n を 1 増やすだけの、2 度適用すると分かる単位を送る。 */
const INCREMENTS = ["UPDATE t SET n = n + 1 WHERE id = 1", "UPDATE t SET n = n + 1 WHERE id = 2"];
const ENTRIES: Record<string, (s: ReturnType<World["open"]>) => Promise<string | null>> = {
  "D1 batch": (s) => codeOf(() => s.d1.batch(INCREMENTS.map((x) => s.d1.prepare(x)))),
  "D1 exec": (s) => codeOf(() => s.d1.exec(["BEGIN", ...INCREMENTS, "COMMIT"].join(";"))),
  "自動確定の DML": (s) => codeOf(() => s.d1.prepare("UPDATE t SET n = n + 1").run()),
  "Hrana batch": async (s) => {
    const r = await s.post({
      requests: [
        batch([
          { sql: "BEGIN" },
          ...INCREMENTS.map((sql, i) => ({ sql, condition: ok(i) })),
          { sql: "COMMIT", condition: ok(2) },
          { sql: "ROLLBACK", condition: { type: "not", cond: ok(3) } },
        ]),
        close,
      ],
    });
    return r.results[0]!.response!.result.step_errors.find((e) => e)?.code ?? null;
  },
  "Hrana sequence": async (s) => {
    const r = await s.post({ requests: [{ type: "sequence", sql: ["BEGIN", ...INCREMENTS, "COMMIT"].join(";") }, close] });
    return r.results[0]!.error?.code ?? null;
  },
};
async function codeOf(run: () => Promise<unknown>) {
  try {
    await run();
    return null;
  } catch (e) {
    return errorCode(e);
  }
}

async function counters({ other }: World) {
  await other.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
  await other.execute("INSERT INTO t VALUES (1, 0), (2, 0)");
}

/** COMMIT が適用された後で返事だけが失われる。どの入口も成否不明を返し、適用は 1 回である。 */
async function lostReply(entry: string, faults: UnitFaults = {}) {
  const w = setup(faults);
  return w.c.run(
    (async () => {
      await counters(w);
      const s = w.open(async (n, commit) => {
        const res = await commit();
        if (n === 1) throw new CommitOutcomeUnknownError();
        return res;
      });
      const code = await ENTRIES[entry]!(s);
      expect(await w.rows("SELECT n FROM t ORDER BY id")).toEqual([[1], [1]]);
      expect(code).toBe("COMMIT_OUTCOME_UNKNOWN");
      expect(s.commits()).toBe(1);
    })(),
  );
}

/** 別の接続が 1 回目の COMMIT の直前に同じ行を書く。やり直しは新しい値を読み、両方の増分が残る。 */
async function conflictOnce(entry: string) {
  const w = setup();
  return w.c.run(
    (async () => {
      await counters(w);
      const s = w.open(async (n, commit) => {
        if (n === 1) await w.other.execute("UPDATE t SET n = n + 10");
        return commit();
      });
      expect(await ENTRIES[entry]!(s)).toBeNull();
      expect(await w.rows("SELECT n FROM t ORDER BY id")).toEqual([[11], [11]]);
      expect(s.commits()).toBe(2);
    })(),
  );
}

/** BEGIN のない Hrana の batch と sequence。確定した段は、後の段が競合しても 2 度実行しない。 */
async function committedPrefix(how: "batch" | "sequence", faults: UnitFaults = {}) {
  const w = setup(faults);
  return w.c.run(
    (async () => {
      await counters(w);
      const s = w.open(async (n, commit) => {
        // 1 回目は最初の段の自動確定。2 段目と、その後の取引に 1 度ずつ割り込む。
        if (n === 2) await w.other.execute("UPDATE t SET n = n + 10 WHERE id = 2");
        if (n === 4) await w.other.execute("UPDATE t SET n = n + 100 WHERE id = 2");
        return commit();
      });
      const steps = [...INCREMENTS, "BEGIN", INCREMENTS[1]!, "COMMIT"];
      const r = await s.post({ requests: [how === "batch" ? batch(steps.map((sql) => ({ sql }))) : { type: "sequence", sql: steps.join(";") }, close] });
      expect(await w.rows("SELECT n FROM t ORDER BY id")).toEqual([[1], [112]]);
      expect(r.results[0]!.type).toBe("ok");
      if (how === "batch") expect(r.results[0]!.response!.result.step_errors).toEqual(steps.map(() => null));
      expect(s.commits()).toBe(5);
    })(),
  );
}

/** baton で続く取引。前の要求が読んだ値を利用者が既に見ているので、後の要求はやり直さず SQLITE_BUSY を返す。 */
async function openTransaction(faults: UnitFaults = {}) {
  const w = setup(faults);
  return w.c.run(
    (async () => {
      await counters(w);
      const s = w.open(async (n, commit) => {
        if (n === 1) await w.other.execute("UPDATE t SET n = n + 10");
        return commit();
      });
      const first = await s.post({ requests: [batch([{ sql: "BEGIN" }, { sql: "SELECT n FROM t WHERE id = 1" }])] });
      const second = await s.post({ baton: first.baton, requests: [batch([{ sql: INCREMENTS[0]! }, { sql: "COMMIT" }]), close] });
      expect(second.results[0]!.response!.result.step_errors[1]?.code).toBe("SQLITE_BUSY");
      expect(await w.rows("SELECT n FROM t ORDER BY id")).toEqual([[10], [10]]);
    })(),
  );
}

/** 1 回目は成功した段が、やり直しでは一意制約に反する。後の段の条件は、やり直した後の失敗を見る。 */
async function lastRunConditions(faults: UnitFaults = {}) {
  const w = setup(faults);
  return w.c.run(
    (async () => {
      await counters(w);
      await w.other.execute("CREATE TABLE note (id INTEGER)");
      const s = w.open(async (n, commit) => {
        if (n === 1) await w.other.execute("INSERT INTO t VALUES (3, 30)");
        return commit();
      });
      const r = await s.post({
        requests: [
          batch([
            { sql: "BEGIN" },
            { sql: "INSERT INTO t VALUES (3, 3)" },
            { sql: "INSERT INTO note VALUES (1)", condition: ok(1) },
            { sql: "INSERT INTO note VALUES (2)", condition: { type: "error", step: 1 } },
            { sql: "COMMIT" },
          ]),
          close,
        ],
      });
      const { step_results, step_errors } = r.results[0]!.response!.result;
      expect(await w.rows("SELECT id FROM note")).toEqual([[2]]);
      expect(step_errors.map((e) => e?.code ?? null)).toEqual([null, "SQLITE_CONSTRAINT", null, null, null]);
      expect(step_results.map((x) => x !== null)).toEqual([true, false, false, true, true]);
    })(),
  );
}

/** 接続の last_insert_rowid() は、やり直した回でも、単位の始まる前の値から始まる。 */
async function connectionState(faults: UnitFaults = {}) {
  const w = setup(faults);
  return w.c.run(
    (async () => {
      await counters(w);
      await w.other.execute("CREATE TABLE note (id INTEGER PRIMARY KEY, seen INTEGER)");
      const s = w.open(async (n, commit) => {
        if (n === 1) await w.other.execute("UPDATE t SET n = n + 10");
        return commit();
      });
      await s.d1.batch(["INSERT INTO note VALUES (7, last_insert_rowid())", INCREMENTS[0]!].map((x) => s.d1.prepare(x)));
      expect(await w.rows("SELECT * FROM note")).toEqual([[7, 0]]);
    })(),
  );
}

/** 競合したキーは、回をまたいで足していく。1 と 2 で交互に負けた後の 3 回目は、両方のロックを取る。 */
async function learntKeys(faults: UnitFaults = {}) {
  const w = setup(faults);
  return w.c.run(
    (async () => {
      await counters(w);
      const s = w.open(async (n, commit) => {
        if (n <= 2) await w.other.execute(`UPDATE t SET n = n + 10 WHERE id = ${n}`);
        return commit();
      });
      await s.d1.batch(INCREMENTS.map((x) => s.d1.prepare(x)));
      expect(await w.rows("SELECT n FROM t ORDER BY id")).toEqual([[11], [11]]);
      expect(s.lockKeys).toEqual([0, 1, 2]);
    })(),
  );
}

/** 途中で競合したオンライン DDL の続きを別の協調側が終えても、やり直した文は自分の結果として成功する。 */
async function resumedDdl(sql: string, faults: UnitFaults = {}) {
  const w = setup(faults);
  return w.c.run(
    (async () => {
      await counters(w);
      await w.other.execute("CREATE INDEX t_old ON t (n)");
      const worker = w.c.newWorker();
      let failed = false;
      const flaky = new Proxy(worker, {
        get(target, prop) {
          const v: unknown = Reflect.get(target, prop, target);
          if (prop !== "executeDdl") return typeof v === "function" ? v.bind(target) : v;
          return async (...args: Parameters<TxnClient["executeDdl"]>) => {
            const res = await target.executeDdl(...args);
            // 段階は全て済んだが、呼び出し元には競合として見えた。
            if (!failed) {
              failed = true;
              throw new ConflictError("older catalog leases are still live");
            }
            return res;
          };
        },
      });
      await new SqlEngine(flaky, { faults }).execute(sql);
      expect(failed).toBe(true);
    })(),
  );
}

describe("入口ごと", () => {
  it.each(Object.keys(ENTRIES))("%s: 競合すれば始めからやり直し、両方の増分が残る", (entry) => conflictOnce(entry));
  it.each(Object.keys(ENTRIES))("%s: COMMIT の返事が失われても、やり直さない", (entry) => lostReply(entry));
  it.each(Object.keys(ENTRIES))("陰性対照: %s: retryUnknownCommit では 2 度適用される", async (entry) => {
    await expect(lostReply(entry, { retryUnknownCommit: true })).rejects.toThrow(/toEqual|equal/);
  });
});

describe("境目", () => {
  it.each(["batch", "sequence"] as const)("BEGIN のない %s の、確定した段は 2 度実行しない", (how) => committedPrefix(how));
  it("要求の前から開いていた取引はやり直さない", () => openTransaction());
  it("段の条件は、最後の回の結果だけを見る", () => lastRunConditions());
  it("接続の状態を戻してからやり直す", () => connectionState());
  it("競合したキーを足していく", () => learntKeys());
  it.each(["exec", "prepare"])("D1Database: %s の COMMIT が失敗した後の batch は 1 取引で、ROLLBACK も受け付ける", async (how) => {
    const w = setup();
    await w.c.run(
      (async () => {
        await counters(w);
        const s = w.open(async (n, commit) => {
          if (n % 2) throw new CommitOutcomeUnknownError();
          return commit();
        });
        const script = ["BEGIN", INCREMENTS[0]!, "COMMIT"];
        const fail = () =>
          codeOf(async () => {
            if (how === "exec") return s.d1.exec(script.join(";"));
            for (const x of script) await s.d1.prepare(x).run();
          });
        expect(await fail()).toBe("COMMIT_OUTCOME_UNKNOWN");
        // 2 文目が一意制約に反するので、1 文目も残らない。
        expect(await codeOf(() => s.d1.batch([INCREMENTS[0]!, "INSERT INTO t VALUES (1, 1)"].map((x) => s.d1.prepare(x))))).toBe("SQLITE_CONSTRAINT");
        expect(await w.rows("SELECT n FROM t ORDER BY id")).toEqual([[0], [0]]);
        await s.d1.batch(INCREMENTS.map((x) => s.d1.prepare(x)));
        expect(await fail()).toBe("COMMIT_OUTCOME_UNKNOWN");
        await s.d1.prepare("ROLLBACK").run();
        expect(await codeOf(() => s.d1.prepare("ROLLBACK").run())).toBe("SQLITE_ERROR");
      })(),
    );
  });
  it.each(["CREATE INDEX t_n ON t (n, id)", "DROP INDEX t_old"])("途中で競合したオンライン DDL の続きをする: %s", (sql) => resumedDdl(sql));

  it.each([
    ["restartRequest", () => committedPrefix("batch", { restartRequest: true })],
    ["restartRequest", () => committedPrefix("sequence", { restartRequest: true })],
    ["retryOpenTransaction", () => openTransaction({ retryOpenTransaction: true })],
    ["staleStepResults", () => lastRunConditions({ staleStepResults: true })],
    ["keepConnectionState", () => connectionState({ keepConnectionState: true })],
    ["forgetLearntKeys", () => learntKeys({ forgetLearntKeys: true })],
    ["freshDdlJobId", () => resumedDdl("CREATE INDEX t_n ON t (n, id)", { freshDdlJobId: true })],
  ] as const)("陰性対照: %s", async (_, run) => {
    await expect(run()).rejects.toThrow(/equal|already exists/);
  });
});

it("競合のない batch の RPC は、BEGIN から COMMIT までを手で流す取引より増えない", async () => {
  const counts: Record<string, number>[] = [];
  for (const how of ["by hand", "batch"]) {
    const delivered: Record<string, number> = {};
    const w = setup({}, { onDelivered: (id: string, method: string) => (delivered[`${id} ${method}`] = (delivered[`${id} ${method}`] ?? 0) + 1) });
    await w.c.run(counters(w));
    const client = w.c.newWorker();
    await w.c.run(new SqlEngine(client).execute("SELECT 1 FROM t"));
    for (const k of Object.keys(delivered)) delete delivered[k];
    await w.c.run(
      (async () => {
        if (how === "batch") {
          const db = new D1Database(new EngineExecutor(client, { runtime: w.c.rt }));
          await db.batch(INCREMENTS.map((x) => db.prepare(x)));
        } else {
          const engine = new SqlEngine(client);
          await engine.begin();
          for (const x of INCREMENTS) await engine.execute(x);
          await engine.commit();
        }
      })(),
    );
    counts.push(delivered);
  }
  // 束は、鍵の決まる文の鍵を先にまとめて読む (batch-prefetch.ts) ので、点読取は手で流すより少ない。ほかは同じ。
  expect(counts[1]).toEqual({ ...counts[0], "r1 batchGet": 1 });
  expect(counts[0]!["r1 batchGet"]).toBe(2);
  if (process.env.STATS === "1") console.log(counts[1]);
});
