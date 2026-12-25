// Q12 (バックアップと復元) の再生。
//
// 故障スイッチごとに、モデルの反例と同じ手順を 2 回流す。切れば不変条件が成り立ち、入れれば破れることを、観測値で確かめる。
// 観測値は、戻したデータベースから読んだ行、R2 にある目録と部品、MetaDO の採番である。例外が出たことは、違反の検出に数えない。
// 手順の境目への割り込みは、進行役に渡す RPC と R2 を包んで入れる。実装には、試験のための分岐を足していない。

import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { tilesKeySpace } from "../src/backup/backup";
import { decodeManifest, hexToBytes, manifestKey, type BackupManifest } from "../src/backup/format";
import type { RestoreServices } from "../src/backup/restore";
import { compareBytes, encodeDataRowKey, hashSlotOf } from "../src/codec/key";
import { DatabaseRestoringError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, type HlcBytes } from "../src/hlc";
import type { MetaRpc } from "../src/meta/meta-kernel";
import type { BackupBucket } from "../src/r2/r2-backend";
import type { RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { WorkerCache } from "../src/txn/worker-cache";
import { sqlInt, type SqlValue } from "../src/value";
import { SimCluster, type Faults } from "./sim/sim-cluster";

type Cluster = SimCluster<V2CoprocessorPlan>;
type Options = NonNullable<ConstructorParameters<typeof SimCluster<V2CoprocessorPlan>>[0]>;
const cluster = (opts: Options = {}): Cluster => new SimCluster<V2CoprocessorPlan>({ coprocessorRunner: runV2Coprocessor, catalogLeaseMs: 60, ...opts });
const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
const TABLE = "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, v TEXT)";
const ints = (rows: readonly (readonly SqlValue[])[]) => rows.map((r) => r.map((v) => (v?.tag === "int" ? Number(v.value) : v?.tag === "text" ? v.value : null)));

/** 表 t の行 id が置かれる Region。 */
function regionOf(c: Cluster, id: number): string {
  const t = c.meta.getCatalog().tablesByFoldedName.get("t")!;
  const v = sqlInt(BigInt(id));
  const key = encodeDataRowKey(t.tableId, hashSlotOf(v), [v]);
  return c.meta.routes().find((d) => compareBytes(key, d.span.startKey) >= 0 && compareBytes(key, d.span.endKey) < 0)!.regionId;
}
/** Region ごとに、そこへ置かれる行の id を 1 つずつ選ぶ。 */
function idPerRegion(c: Cluster): number[] {
  const found = new Map<string, number>();
  for (let id = 1; id < 500 && found.size < c.meta.routes().length; id++) if (!found.has(regionOf(c, id))) found.set(regionOf(c, id), id);
  return c.meta.routes().map((r) => found.get(r.regionId)!);
}
function manifestOf(c: Cluster, id: string): BackupManifest | "deleted" | null {
  const object = c.backups.objects.get(manifestKey(id));
  return object ? decodeManifest(object) : null;
}
/** 目録があれば、指す部品は全て R2 にあり、中身が目録と一致し、全キー空間をちょうど 1 度ずつ覆う (completeOnly)。 */
function completeOnly(c: Cluster, id: string): boolean {
  const m = manifestOf(c, id);
  if (!m || m === "deleted") return true;
  return tilesKeySpace(m.parts) && m.parts.every((p) => p.key === null || (c.backups.objects.has(p.key) && sha256(c.backups.objects.get(p.key)!) === p.sha256));
}
/** 戻す先のクラスタ。ahead が false なら、時計を取った側より遅らせたままにする。 */
async function emptyTarget(source: Cluster, opts: Options = {}, ahead = true) {
  const target = cluster({ regions: 1, backups: source.backups, prefix: "new", ...opts });
  if (ahead) await target.run(sleep(target.rt, source.rt.now() + 1_000));
  return target;
}
/** id を戻し、文の答えを返す。 */
async function restoredRows(source: Cluster, id: string, sql: string, opts: Options = {}): Promise<unknown[][]> {
  const target = await emptyTarget(source, opts);
  try {
    await target.run(target.restorer().restore(id));
    return ints((await target.run(new SqlEngine(target.newWorker()).run(sql))).rows);
  } finally {
    target.close();
  }
}
const gate = () => {
  let open!: () => void;
  const opened = new Promise<void>((resolve) => (open = resolve));
  return { open, opened };
};
/** 名前の付いた呼び出しの前後に割り込める形に、オブジェクトのメソッドを包む。 */
function around<T extends object>(target: T, hook: (method: string, args: unknown[], send: () => Promise<unknown>) => Promise<unknown>): T {
  return new Proxy(target, {
    get(obj, prop, receiver) {
      const value = Reflect.get(obj, prop, receiver) as unknown;
      if (typeof value !== "function") return value;
      return (...args: unknown[]) => hook(String(prop), args, () => (value as (...a: unknown[]) => Promise<unknown>).apply(obj, args));
    },
  });
}

/** fault を切った回と入れた回で check を流し、返した不変条件が、切れば全て成り立ち、入れれば全て破れることを確かめる。 */
function replay(fault: keyof Faults, title: string, check: (faults: Faults) => Promise<Record<string, boolean>>) {
  for (const enabled of [false, true])
    it(`${fault}=${enabled}: ${title} — ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
      const invariants = await check({ [fault]: enabled });
      expect(Object.keys(invariants).length).toBeGreaterThan(0);
      for (const [name, holds] of Object.entries(invariants)) expect(holds, name).toBe(!enabled);
    });
}

describe("Q12 backupCut の故障スイッチ", () => {
  // 両方の Region に予約がある 2PC を、決定の前で止める。バックアップは A を写した後に、取引が T 以前の時刻で確定する。
  replay("pinIgnoresIntent", "T より前の未決定の予約を待たずに写すと、取引の片方だけが写る", async (faults) => {
    const c = cluster({ regions: 2, faults });
    try {
      const sql = new SqlEngine(c.client);
      await sql.run(TABLE);
      const [a, b] = idPerRegion(c) as [number, number];
      await sql.run(`INSERT INTO t VALUES (${a}, 0, 'old'), (${b}, 0, 'old')`);
      // 決定を止める。予約は両方の Region に残る。
      const held = gate();
      const tx = c.txRpc as { commitAndFinalize: typeof c.txRpc.commitAndFinalize };
      const original = tx.commitAndFinalize;
      tx.commitAndFinalize = async (req) => {
        await held.opened;
        return original(req);
      };
      const writer = new SqlEngine(c.newWorker());
      const committed = (async () => {
        await writer.run("BEGIN");
        await writer.run(`UPDATE t SET v = 'new' WHERE id IN (${a}, ${b})`);
        await writer.run("COMMIT");
      })();
      const info = await c.run((async () => {
        // 予約が両方に入るまで待つ。
        while (!c.regionIds().every((id) => c.region(id).hasIntents())) await sleep(c.rt, 1);
        const services = c.backupServices();
        let exported = 0;
        const executor = around(services.executor, async (method, _, send) => {
          const result = await send();
          // 入れた回: A を写し終えたところで決定を通し、B を写す前に適用まで終える。
          if (method === "runBackup" && ++exported === 1) {
            held.open();
            await committed;
          }
          return result;
        });
        // 切った回: 固定が予約に阻まれ、進行役が決定を尋ねたところで決定を通す。
        const txRpc = around(services.tx, async (method, _, send) => {
          if (method === "inquireOrAbortExpired") held.open();
          return send();
        });
        return c.backup({ concurrency: 1 }, { executor, tx: txRpc }).backup("b");
      })());
      tx.commitAndFinalize = original;
      const commitTs = (writer as unknown as { lastCommitTs: HlcBytes }).lastCommitTs;
      expect(compareHlc(commitTs, hexToBytes(info.pinTs!) as HlcBytes)).toBeLessThanOrEqual(0);
      const rows = await restoredRows(c, "b", "SELECT v FROM t ORDER BY id");
      return { exactCut: JSON.stringify(rows) === JSON.stringify([["new"], ["new"]]) };
    } finally {
      c.close();
    }
  });

  // B の時計は A より進んでいる。B で確定して成功を返した後に、バックアップを始める。
  replay("ownClockOnly", "T を 1 つの Region の時計だけで決めると、始まる前に成功を返した確定が入らない", async (faults) => {
    const c = cluster({ regions: 2, skewMs: [0, 900], faults });
    try {
      const sql = new SqlEngine(c.client);
      await sql.run(TABLE);
      const [, b] = idPerRegion(c) as [number, number];
      await sql.run(`INSERT INTO t VALUES (${b}, 1, 'acked')`);
      // 進行役は、この確定を見ていない別の Worker である。見た Worker は、自分が見た時刻を下限として全 Region に渡す。
      const cache = new WorkerCache(c.metaRpc, c.rt, { workerId: "backup", catalogLeaseMs: 60 });
      await c.run(c.backup({}, { cache }).backup("b"));
      const rows = await restoredRows(c, "b", "SELECT v FROM t");
      return { ackedIncluded: JSON.stringify(rows) === JSON.stringify([["acked"]]) };
    } finally {
      c.close();
    }
  });

  // 採番を読んだ後、時刻を決める前に、別の Worker が rowid の範囲を受け取って行を確定する。
  replay("counterBeforePin", "採番を固定の前に写すと、T 以前の行の rowid が採番を超える", async (faults) => {
    const c = cluster({ regions: 2, faults });
    try {
      await new SqlEngine(c.client).run(TABLE);
      const services = c.backupServices();
      let inserted: Promise<unknown> | undefined;
      const rpc = (async (id: string, method: string, ...args: unknown[]) => {
        // どの Region に時刻を尋ねるよりも前に、行を確定させる。
        if (method === "probe") await (inserted ??= new SqlEngine(c.newWorker()).run("INSERT INTO t (n, v) VALUES (1, 'late')"));
        return (services.rpc as (...a: unknown[]) => Promise<unknown>)(id, method, ...args);
      }) as RegionRpc;
      await c.run(c.backup({}, { rpc }).backup("b"));
      const target = await emptyTarget(c);
      try {
        await target.run(target.restorer().restore("b"));
        const max = ints((await target.run(new SqlEngine(target.newWorker()).run("SELECT max(id) FROM t"))).rows)[0]![0] as number;
        const counter = Number(target.meta.exportRowids()[0]?.[1] ?? 0);
        return { counterCovers: max >= 1 && counter >= max };
      } finally {
        target.close();
      }
    } finally {
      c.close();
    }
  });

  // 索引の作成を backfill の前で止める。カタログには write_only か reorg の索引があり、元からある行のエントリは無い。
  replay("writeOnlyIndexAsPublic", "public でない索引を public として写すと、索引で引いた答えに行が欠ける", async (faults) => {
    const c = cluster({ regions: 2, faults });
    try {
      const sql = new SqlEngine(c.client);
      await sql.run(TABLE);
      await sql.run(`INSERT INTO t VALUES ${Array.from({ length: 12 }, (_, i) => `(${i + 1}, ${i % 3}, 'r')`).join(", ")}`);
      const stuck = (async (id: string, method: string, ...args: unknown[]) =>
        /Backfill/.test(method) ? new Promise(() => {}) : (c.rpc as (...a: unknown[]) => Promise<unknown>)(id, method, ...args)) as RegionRpc;
      const cache = new WorkerCache(c.metaRpc, c.rt, { workerId: "ddl", catalogLeaseMs: 60 });
      const ddl = new SqlEngine(new DistributedTxnClient({ runtime: c.rt, rpc: stuck, meta: c.metaRpc, tx: c.txRpc, cache }));
      void ddl.run("CREATE INDEX t_n ON t (n)").catch(() => {});
      await c.run((async () => {
        while (!["write_only", "reorg"].includes(c.meta.activeOnlineDdl()?.state ?? "")) await sleep(c.rt, 5);
        await c.backup().backup("b");
      })());
      const rows = await restoredRows(c, "b", "SELECT id FROM t WHERE n = 1 ORDER BY id");
      return { indexExact: JSON.stringify(rows) === JSON.stringify([[2], [5], [8], [11]]) };
    } finally {
      c.close();
    }
  });

  // 時刻を固定した後に、索引を作り終える。backfill のエントリの時刻は T より後になる。
  replay("catalogAfterPin", "カタログを固定の後に読むと、T より後に backfill された索引を public とみなす", async (faults) => {
    const c = cluster({ regions: 2, faults });
    try {
      const sql = new SqlEngine(c.client);
      await sql.run(TABLE);
      await sql.run(`INSERT INTO t VALUES ${Array.from({ length: 12 }, (_, i) => `(${i + 1}, ${i % 3}, 'r')`).join(", ")}`);
      const services = c.backupServices();
      const meta = around(services.meta, async (method, _, send) => {
        // 採番は、全 Region を固定した後に読む。そこで索引を作る。
        if (method === "exportRowids") await new SqlEngine(c.newWorker()).run("CREATE INDEX t_n ON t (n)");
        return send();
      }) as MetaRpc;
      await c.run(c.backup({}, { meta }).backup("b"));
      const rows = await restoredRows(c, "b", "SELECT id FROM t WHERE n = 1 ORDER BY id");
      return { indexExact: JSON.stringify(rows) === JSON.stringify([[2], [5], [8], [11]]) };
    } finally {
      c.close();
    }
  });

  // カタログを読んだ後に、索引を外して掃除まで終える。その後で時刻を決める。
  replay("pinSkipsEpochCheck", "固定のときに版を確かめないと、外して掃除まで済んだ索引を public とみなす", async (faults) => {
    const c = cluster({ regions: 2, faults });
    try {
      const sql = new SqlEngine(c.client);
      await sql.run(TABLE);
      await sql.run("CREATE INDEX t_n ON t (n)");
      await sql.run(`INSERT INTO t VALUES ${Array.from({ length: 12 }, (_, i) => `(${i + 1}, ${i % 3}, 'r')`).join(", ")}`);
      const services = c.backupServices();
      let dropped = false;
      const meta = around(services.meta, async (method, _, send) => {
        const result = await send();
        if (method === "exportCatalog" && !dropped) {
          dropped = true;
          await new SqlEngine(c.newWorker()).run("DROP INDEX t_n");
          await sleep(c.rt, 200);
        }
        return result;
      }) as MetaRpc;
      await c.run(c.backup({}, { meta }).backup("b"));
      const rows = await restoredRows(c, "b", "SELECT id FROM t WHERE n = 1 ORDER BY id");
      return { indexExact: JSON.stringify(rows) === JSON.stringify([[2], [5], [8], [11]]) };
    } finally {
      c.close();
    }
  });
});

describe("Q12 backupStore の故障スイッチ", () => {
  const seeded = async (faults: Faults, regions: 1 | 2 = 1) => {
    const c = cluster({ regions, faults });
    const sql = new SqlEngine(c.client);
    await sql.run(TABLE);
    await sql.run(`INSERT INTO t VALUES ${Array.from({ length: 40 }, (_, i) => `(${i + 1}, ${i % 3}, '${"x".repeat(200)}')`).join(", ")}`);
    return { c, sql };
  };
  /** 部品の PUT を、放すまで R2 に届かせない置き場。 */
  const holding = (c: Cluster) => {
    const pending: (() => void)[] = [];
    const bucket = around(c.backups, (method, args, send) =>
      method === "put" && !String(args[0]).endsWith(".manifest") ? new Promise((resolve) => pending.push(() => resolve(send()))) : send(),
    ) as BackupBucket;
    return { bucket, release: () => pending.splice(0).forEach((put) => put()) };
  };

  // 部品の PUT が届かない。待つ実行は答えず、進行役は諦める。待たない実行は、置かれていない部品を結果に載せる。
  replay("manifestBeforeParts", "部品の PUT の応答を待たずに目録を置くと、目録が無い部品を指す", async (faults) => {
    const { c } = await seeded(faults);
    try {
      const { bucket } = holding(c);
      const executor = { runBackup: (task) => c.executor({ backups: bucket }).runBackup(task), runRestore: c.backupExecutorRpc.runRestore } as RestoreServices["executor"];
      await c.run(c.backup({ taskTimeoutMs: 200, maxTaskAttempts: 2, pinTtlMs: 1_000 }, { executor }).backup("b").catch(() => {}));
      return { completeOnly: completeOnly(c, "b") };
    } finally {
      c.close();
    }
  });

  // 試行 1 は部品を送ったまま消える。行を書き換えた後、試行 2 が目録まで終える。その後で、試行 1 の PUT が届く。
  replay("unscopedPartPath", "部品のキーに試行を入れないと、別の試行の PUT が目録の指す部品を置き換える", async (faults) => {
    const { c, sql } = await seeded(faults);
    try {
      const { bucket, release } = holding(c);
      const executor = { runBackup: (task) => c.executor({ backups: bucket }).runBackup(task), runRestore: c.backupExecutorRpc.runRestore } as RestoreServices["executor"];
      await c.run(Promise.race([c.backup({}, { executor }).backup("b").catch(() => {}), sleep(c.rt, 50)]));
      await sql.run("UPDATE t SET v = 'changed'");
      await c.run(c.backup().backup("b"));
      release();
      await c.run(sleep(c.rt, 10));
      return { completeOnly: completeOnly(c, "b") };
    } finally {
      c.close();
    }
  });

  // 最初の実行は部品を送ったまま答えない。Region を分割した後、やり直した実行は、子の区間で切った部品を置く。その後で、
  // 最初の実行の PUT が届く。親の区間の部品と子の区間の部品は、先頭のキーが同じである。
  replay("partPathByStartKey", "部品のキーを区間の先頭だけで決めると、同じ試行の別の実行の部品が置き換える", async (faults) => {
    const { c } = await seeded(faults);
    try {
      const { bucket, release } = holding(c);
      let calls = 0;
      const executor = {
        runBackup: async (task) => {
          if (++calls > 1) return c.backupExecutorRpc.runBackup(task);
          void c.executor({ backups: bucket }).runBackup(task).catch(() => {});
          // 諦めた進行役がやり直す前に、Region を割る。
          const [region] = c.meta.routes();
          const rows = c.region(region!.regionId).store.exportPage(null, Infinity).latest;
          await c.splitter().splitRegion(region!.regionId, rows[rows.length >> 1]!.key);
          return new Promise<never>(() => {});
        },
        runRestore: c.backupExecutorRpc.runRestore,
      } as RestoreServices["executor"];
      await c.run(c.backup({ taskTimeoutMs: 300, pinTtlMs: 2_000 }, { executor }).backup("b"));
      release();
      await c.run(sleep(c.rt, 10));
      return { completeOnly: completeOnly(c, "b") };
    } finally {
      c.close();
    }
  });

  // 最初の実行は、進行役が諦めた後に答える。その間に Region が分割され、やり直した実行は子の区間で切った部品を返している。
  replay("manifestListsAllParts", "届いた結果を全て目録に載せると、親の区間と子の区間が重なる", async (faults) => {
    const { c } = await seeded(faults);
    try {
      let calls = 0;
      const late = gate();
      const executor = {
        runBackup: async (task) => {
          if (++calls > 1) {
            const result = await c.backupExecutorRpc.runBackup(task);
            if (!result.next) late.open();
            return result;
          }
          const first = await c.backupExecutorRpc.runBackup(task);
          const [region] = c.meta.routes();
          const rows = c.region(region!.regionId).store.exportPage(null, Infinity).latest;
          await c.splitter().splitRegion(region!.regionId, rows[rows.length >> 1]!.key);
          await late.opened;
          return first;
        },
        runRestore: c.backupExecutorRpc.runRestore,
      } as RestoreServices["executor"];
      const info = await c.run(c.backup({ taskTimeoutMs: 300, pinTtlMs: 2_000, concurrency: 1 }, { executor }).backup("b"));
      const rows = await restoredRows(c, "b", "SELECT count(*) FROM t");
      return { completeOnly: completeOnly(c, "b"), rowCount: info.rows === (manifestOf(c, "b") as BackupManifest).parts.reduce((n, p) => n + p.rows, 0) && rows[0]![0] === 40 && info.rows === 40 };
    } finally {
      c.close();
    }
  });

  // 進行役 2 は、目録が無いうちに始めて、部品を写す手前で止まる。行を書き換えた後、進行役 1 が目録まで終えて答えを返す。
  replay("unconditionalManifest", "目録を無条件の PUT で置くと、既に返した答えが別の時刻の目録に替わる", async (faults) => {
    const { c, sql } = await seeded(faults);
    try {
      const held = gate();
      const executor = around(c.backupExecutorRpc, async (_, __, send) => {
        await held.opened;
        return send();
      });
      const second = c.backup({}, { executor }).backup("b");
      const first = await c.run((async () => {
        await sleep(c.rt, 20);
        await sql.run("UPDATE t SET v = 'changed'");
        return c.backup().backup("b");
      })());
      held.open();
      const answer = await c.run(second);
      const stored = manifestOf(c, "b") as BackupManifest;
      return { oneManifest: stored.pinTs === first.pinTs && answer.pinTs === first.pinTs };
    } finally {
      c.close();
    }
  });

  // 部品が全て揃った試行を、目録を置く手前で止める。その間にバックアップを消す。
  replay("deleteWithoutTombstone", "消した印を残さないと、部品を消された試行が後から目録を置く", async (faults) => {
    const { c } = await seeded(faults);
    try {
      const reached = gate();
      const held = gate();
      const backups = around(c.backups, async (method, _, send) => {
        if (method === "putIfAbsent") {
          reached.open();
          await held.opened;
        }
        return send();
      }) as BackupBucket;
      const taking = c.backup({}, { backups }).backup("b").catch(() => null);
      await c.run((async () => {
        await reached.opened;
        await c.backup().delete("b");
      })());
      held.open();
      await c.run(taking);
      return { completeOnly: completeOnly(c, "b") };
    } finally {
      c.close();
    }
  });
});

describe("Q12 restoreInto の故障スイッチ", () => {
  const backedUp = async (faults: Faults, opts: Options = {}) => {
    const c = cluster({ regions: 2, faults, ...opts });
    const sql = new SqlEngine(c.client);
    await sql.run(TABLE);
    await sql.run(`INSERT INTO t VALUES ${Array.from({ length: 40 }, (_, i) => `(${i + 1}, ${i % 3}, '${"x".repeat(200)}')`).join(", ")}`);
    await c.run(c.backup({ partBytes: 1_000 }).backup("b"));
    return c;
  };
  /** 利用者の観測。使えないか、行の数。 */
  const observe = async (target: Cluster): Promise<"unavailable" | number> => {
    try {
      return ints((await new SqlEngine(target.newWorker()).run("SELECT count(*) FROM t")).rows)[0]![0] as number;
    } catch (e) {
      // 復元の前は表が無く、復元中は MetaDO が断る。どちらも、途中の表を見せてはいない。
      if (e instanceof DatabaseRestoringError || /no such table/.test((e as Error).message)) return "unavailable";
      throw e;
    }
  };
  const atomic = (seen: readonly ("unavailable" | number)[]) => seen.every((o) => o === "unavailable" || o === 40);

  // 部品を入れる実行のたびに、利用者が表を読む。
  replay("routesBeforeHydration", "経路を水和の前に公開すると、利用者が途中の表を読む", async (faults) => {
    const c = await backedUp(faults);
    const target = await emptyTarget(c, { faults });
    try {
      const seen: ("unavailable" | number)[] = [await target.run(observe(target))];
      const executor = around(target.backupExecutorRpc, async (_, __, send) => {
        seen.push(await observe(target));
        return send();
      });
      await target.run(target.restorer({ taskParts: 1 }, { executor }).restore("b", { regions: 2 }));
      seen.push(await target.run(observe(target)));
      return { restoreAtomic: atomic(seen) && seen.at(-1) === 40 && seen.includes("unavailable") };
    } finally {
      target.close();
      c.close();
    }
  });

  // 最初の部品を入れた後に、バックアップを消す。
  replay("restoreSkipsMissingPart", "無い部品を空として扱うと、消されている途中のバックアップから一部だけを公開する", async (faults) => {
    const c = await backedUp(faults);
    const target = await emptyTarget(c, { faults });
    try {
      let installed = 0;
      const executor = around(target.backupExecutorRpc, async (_, __, send) => {
        const result = await send();
        if (++installed === 1) await c.backup().delete("b");
        return result;
      });
      await target.run(target.restorer({ taskParts: 1 }, { executor }).restore("b").catch(() => {}));
      return { restoreAtomic: atomic([await target.run(observe(target))]) };
    } finally {
      target.close();
      c.close();
    }
  });

  // 戻す先には、既に表と行がある。
  replay("restoreIntoUsedPrefix", "使われたことのあるデータベースへの復元を断らないと、元からあった表が消える", async (faults) => {
    const c = await backedUp(faults);
    const target = await emptyTarget(c, { faults });
    try {
      const sql = new SqlEngine(target.client);
      await sql.run("CREATE TABLE mine (id INTEGER PRIMARY KEY, v TEXT)");
      await sql.run("INSERT INTO mine VALUES (1, 'keep')");
      await target.run(target.restorer().restore("b").catch(() => {}));
      const names = await target.run(new SqlEngine(target.newWorker()).run("SELECT name FROM sqlite_master WHERE type = 'table'"));
      return { restoreAtomic: JSON.stringify(ints(names.rows)) === JSON.stringify([["mine"]]) };
    } finally {
      target.close();
      c.close();
    }
  });

  // 取った側の時計は、戻す側より進んでいる。戻した Region が T を継がなければ、その時計は T より前から始まる。
  // 実装では、その時計で発行した時刻の読取を lowWater (= T) が断り、書込を確定時の検証が断るので、戻した行に隠れた書込が
  // 見えることはない。代わりに、壁時計が T を過ぎるまで、どの文もやり直し続ける。ここでは Region の時計そのものを見る。
  replay("noClockInherit", "時計の下限を継がないと、戻した Region の時計が T より前から始まる", async (faults) => {
    const c = cluster({ regions: 2 });
    try {
      const sql = new SqlEngine(c.client);
      await sql.run(TABLE);
      await c.run(sleep(c.rt, 5_000));
      await sql.run("INSERT INTO t VALUES (1, 0, 'restored')");
      await c.run(c.backup().backup("b"));
      const target = await emptyTarget(c, { faults }, false);
      try {
        const { pinTs } = await target.run(target.restorer().restore("b"));
        const floor = hexToBytes(pinTs) as HlcBytes;
        const clocks = target.meta.routes().map((r) => target.region(r.regionId).current());
        const before = target.rt.now();
        const back = new SqlEngine(target.newWorker());
        await target.run(back.run("UPDATE t SET v = 'written' WHERE id = 1"));
        const written = JSON.stringify(ints((await target.run(back.run("SELECT v FROM t"))).rows)) === JSON.stringify([["written"]]);
        expect(written).toBe(true);
        // 継いでいれば、最初の書込は待たずに確定する。
        return { afterRestore: clocks.every((ts) => compareHlc(ts, floor) >= 0) && target.rt.now() - before < 1_000 };
      } finally {
        target.close();
      }
    } finally {
      c.close();
    }
  });

  replay("restoreDropsCounter", "採番を戻さないと、新しい行が戻した行の rowid を受け取る", async (faults) => {
    const c = cluster({ regions: 2 });
    try {
      const sql = new SqlEngine(c.client);
      await sql.run(TABLE);
      for (let i = 0; i < 5; i++) await sql.run("INSERT INTO t (n, v) VALUES (1, 'auto')");
      await c.run(c.backup().backup("b"));
      const target = await emptyTarget(c, { faults });
      try {
        await target.run(target.restorer().restore("b"));
        const max = ints((await target.run(new SqlEngine(target.newWorker()).run("SELECT max(id) FROM t"))).rows)[0]![0] as number;
        return { afterRestore: Number(target.meta.exportRowids()[0]?.[1] ?? 0) >= max };
      } finally {
        target.close();
      }
    } finally {
      c.close();
    }
  });
});
