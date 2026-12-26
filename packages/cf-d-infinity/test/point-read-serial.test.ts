// 鍵で 1 行を読み書きする取引の、読取集合の検査 (規則 5: 取引は直列)。
//
// 取引は、点読取で読んだキーと値を覚え、同じキーの 2 回目からは RPC を送らずに答える (DistributedTxnHandle.pointCache)。
// 主キーか一意索引の全列を等値で決めた UPDATE / DELETE も、同じ点読取で行を探す (operators.ts の pointKeysOfScan)。1 行の INSERT は、
// 制約のキーを先に並べて読む。どれも往復を減らすためのもので、読取集合を減らしてはならない: 覚えた値で答えた読取も、先読みした
// キーを後で確かめた読取も、確定のときに検証される。足りなければ、失われた更新や、重複した一意の値になって現れる。
//
// アプリが書く形を、複数のクライアントから、Region の分割・RPC の喪失と重複・時計のずれ (不確実性窓の読み直し) を混ぜて流す:
// 読んでから書く (送金、条件付きの引き出し)、同じ行を 2 度読む、読んで消して入れ直す、なければ入れる、読まずに鍵で書き換える・
// 消す、UPSERT、同じ一意の値の取り合い、IN で数行。表は `TEXT PRIMARY KEY` (主キーは一意索引にあり、行は rowid にある) と
// `INTEGER PRIMARY KEY` の 2 つ。
//
// 同じ検査を、取引を 1 つの要求の束として流す形でも行う (D1 の batch と同じ段の並び: BEGIN、文、COMMIT)。束の文は最初から全部が
// 手元にあるので、エンジンは、鍵が引数だけで決まる文の鍵を先にまとめて読む (src/exec/batch-prefetch.ts)。先に読んだ値は、文が
// 使ったときに読取集合に載る。束の文は、前の文の答えを見て変えられないので、書込は行の今の値からの相対で書く。
//
// 判定: 確定した取引を確定の順 (commit-order.ts) に本物の SQLite で流し直し、各取引のどの文も同じ答えを返すことと、最後の表が同じことを比べる。
// 陰性対照: 点読取を読取集合に載せないスイッチと、覚えた値で答えた読取だけを載せないスイッチで、この検査が落ちること。
// `TEXT PRIMARY KEY` の表では、主キーの項目を読む点読取が、同じ Region にある行も一緒に読む (batchGet の follow)。その行のキーを
// 読取集合に載せないスイッチでも落ちること: 項目は変わらず、行だけが変わる書込 (残高の書き換え) を見落とす。
//
//   POINT_SEEDS=7 npx vitest run test/point-read-serial.test.ts
//   node scripts/sweep.mjs test/point-read-serial.test.ts 1 200 --procs 3

import { describe, expect, it } from "vitest";
import { compareBytes, encodeDataSlotPrefix } from "../src/codec/key";
import { ConflictError, ConstraintError, SnapshotTooOldError, StaleSchemaError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine, type SqlQueryResult } from "../src/exec/engine";
import type { HlcBytes } from "../src/hlc";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { SqlValue } from "../src/value";
import { inCommitOrder } from "./oracle/commit-order";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.POINT_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];

const DDL = [
  "CREATE TABLE acct (id TEXT PRIMARY KEY, tag TEXT NOT NULL, bal INT NOT NULL, ver INT NOT NULL)",
  "CREATE UNIQUE INDEX acct_tag ON acct (tag)",
  "CREATE TABLE box (id INTEGER PRIMARY KEY, bal INT NOT NULL, ver INT NOT NULL)",
  // 読むだけの取引が、読んだものを書く所。
  "CREATE TABLE seen (k INTEGER PRIMARY KEY, v TEXT)",
  // 口座ごとの明細。複合の主キーの先頭の列で引くと、項目の走査が行も一緒に読む (scan の follow)。
  "CREATE TABLE line (acct TEXT, n INT, amt INT NOT NULL, PRIMARY KEY (acct, n))",
];
/** 口座の鍵は a0〜a9。始めにあるのは偶数だけなので、「ない」から「ある」への変化も起きる。 */
const IDS = Array.from({ length: 10 }, (_, i) => `a${i}`);
const LOAD = [
  `INSERT INTO acct VALUES ${IDS.filter((_, i) => i % 2 === 0).map((id) => `('${id}', 't-${id}', 100, 0)`).join(", ")}`,
  `INSERT INTO box VALUES ${Array.from({ length: 5 }, (_, i) => `(${i * 2 + 1}, 100, 0)`).join(", ")}`,
  `INSERT INTO line VALUES ${IDS.filter((_, i) => i % 3 === 0).flatMap((id) => [0, 1].map((n) => `('${id}', ${n}, 10)`)).join(", ")}`,
];
const FINAL = [
  "SELECT id, tag, bal, ver FROM acct ORDER BY id",
  "SELECT id, bal, ver FROM box ORDER BY id",
  "SELECT k, v FROM seen ORDER BY k",
  "SELECT acct, n, amt FROM line ORDER BY acct, n",
];

interface Txn {
  readonly label: string;
  /** 流した文と、その答え (書込は、RETURNING がなければ空)。 */
  readonly statements: { readonly sql: string; readonly rows: string }[];
  commitTs?: HlcBytes;
  wrote: boolean;
}

/** 答えを文字にする。ORDER BY のない文は行の順が決まっていないので、並べ直す。 */
const text = (rows: readonly (readonly SqlValue[])[], sql = "ORDER BY") => {
  const lines = rows.map((r) => JSON.stringify(r.map((v) => (v === null ? null : String(v.value)))));
  return `[${(/ORDER BY/.test(sql) ? lines : lines.sort()).join(",")}]`;
};
const retryable = (e: unknown) => e instanceof ConflictError || e instanceof StaleSchemaError || e instanceof SnapshotTooOldError;

async function run(seed: number, faults?: Faults, batch = false) {
  const regions = ([1, 4, 8] as const)[seed % 3]!;
  const c = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions,
    splitTables: [1, 2],
    // 時計のずれは、ほかの Region に初めて触れた読取に、不確実性窓の読み直しを起こさせる。
    skewMs: [40, -30, 20, -10, 35, 0, -25, 15],
    maxDelayMs: 4,
    duplicateRate: 0.05,
    dropRate: 0.08,
    coprocessorRunner: runV2Coprocessor,
    ...(faults ? { faults } : {}),
  });
  const oracle = new SqliteOracle();
  const rng = new SeededRng(seed * 15_485_863 + 11);
  const committed: Txn[] = [];
  const stats = { commits: 0, conflicts: 0, constraints: 0, splits: 0 };
  try {
    const setup = new SqlEngine(c.client);
    for (const sql of [...DDL, ...LOAD]) {
      oracle.db.exec(sql);
      await c.run(setup.run(sql));
    }
    let seenKey = 1, tagSeq = 1;
    let busy = 0;

    const client = async (who: number) => {
      const engine = new SqlEngine(who % 2 ? c.newWorker() : c.newClient());
      /** 1 文を流し、文と答えを残す。答えを数にして返す。 */
      const exec = async (txn: Txn, sql: string) => {
        const { rows, changes = 0 } = await engine.run(sql);
        txn.statements.push({ sql, rows: text(rows, sql) });
        if (changes > 0) txn.wrote = true;
        return rows.map((r) => r.map((v) => (v === null ? null : v.value)));
      };
      const remember = (txn: Txn, what: unknown) =>
        exec(txn, `INSERT INTO seen VALUES (${seenKey++}, '${JSON.stringify(what, (_, v) => (typeof v === "bigint" ? String(v) : v)).replace(/'/g, "''")}')`);
      const id = () => rng.pick(IDS);
      /** ほかの取引と取り合う一意の値と、取り合わない値。 */
      const tag = () => (rng.bool(0.3) ? `shared-${rng.int(0, 3)}` : `t${who}-${tagSeq++}`);
      const boxId = () => rng.int(1, 11);
      const bodies: ((txn: Txn) => Promise<void>)[] = [
        // 送金: 2 行を鍵で読み、読んだ値から決めた残高を書く。
        async (txn) => {
          const [a, b] = [id(), id()];
          const [ra] = await exec(txn, `SELECT bal FROM acct WHERE id = '${a}'`);
          const [rb] = await exec(txn, `SELECT bal FROM acct WHERE id = '${b}'`);
          if (!ra || !rb || a === b) return void (await remember(txn, [a, ra, b, rb]));
          const x = BigInt(rng.int(1, 10));
          await exec(txn, `UPDATE acct SET bal = ${(ra[0] as bigint) - x}, ver = ver + 1 WHERE id = '${a}'`);
          await exec(txn, `UPDATE acct SET bal = ${(rb[0] as bigint) + x} WHERE id = '${b}'`);
        },
        // 明細: 口座の行を主キーの先頭の列で読み、読んだ値から決めた金額を 1 行に書く。なければ 1 行を入れる。
        async (txn) => {
          const a = id();
          const lines = await exec(txn, `SELECT n, amt FROM line WHERE acct = '${a}'`);
          if (lines.length === 0) return void (await exec(txn, `INSERT INTO line VALUES ('${a}', ${rng.int(0, 3)}, 10)`));
          const [n, amt] = rng.pick(lines);
          await exec(txn, `UPDATE line SET amt = ${(amt as bigint) + 1n} WHERE acct = '${a}' AND n = ${n}`);
        },
        // 条件付きの引き出し: 2 行の合計を見て、片方だけを書く (書かない方の行も、読取集合に要る)。
        async (txn) => {
          const [a, b] = [id(), id()];
          const [ra] = await exec(txn, `SELECT bal FROM acct WHERE id = '${a}'`);
          const [rb] = await exec(txn, `SELECT bal, ver FROM acct WHERE id = '${b}'`);
          if (!ra || !rb || (ra[0] as bigint) + (rb[0] as bigint) < 150n) return void (await remember(txn, [a, ra, b, rb]));
          await exec(txn, `UPDATE acct SET bal = ${(ra[0] as bigint) - 50n} WHERE id = '${a}' RETURNING bal`);
        },
        // 同じ行を 2 度読む。間にほかの行を読み、読んだものを別の表に書く。
        async (txn) => {
          const a = id();
          const first = await exec(txn, `SELECT tag, bal, ver FROM acct WHERE id = '${a}'`);
          await exec(txn, `SELECT bal FROM box WHERE id = ${boxId()}`);
          const second = await exec(txn, `SELECT tag, bal, ver FROM acct WHERE id = '${a}'`);
          expect(second).toEqual(first);
          await remember(txn, [a, first]);
        },
        // 読んで、消して、入れ直す (rowid が替わる)。なければ入れる。
        async (txn) => {
          const a = id();
          const [row] = await exec(txn, `SELECT tag, bal, ver FROM acct WHERE id = '${a}'`);
          if (!row) return void (await exec(txn, `INSERT INTO acct VALUES ('${a}', '${tag()}', 50, 0)`));
          await exec(txn, `DELETE FROM acct WHERE id = '${a}'`);
          await exec(txn, `INSERT INTO acct VALUES ('${a}', '${rng.bool(0.5) ? row[0] : tag()}', ${row[1]}, ${(row[2] as bigint) + 1n})`);
        },
        // 読まずに鍵で書き換える・消す。当たった行は RETURNING で分かる。
        async (txn) => {
          const a = id();
          const hit = await exec(txn, rng.bool(0.7) ? `UPDATE acct SET ver = ver + 1 WHERE id = '${a}' RETURNING bal, ver` : `DELETE FROM acct WHERE id = '${a}' RETURNING tag, bal`);
          if (hit.length === 0) await remember(txn, [a, "absent"]);
        },
        // 一意索引の鍵で読んでから、その行を書き換える。
        async (txn) => {
          const t = rng.bool(0.5) ? `t-${id()}` : `shared-${rng.int(0, 3)}`;
          const [row] = await exec(txn, `SELECT id, bal FROM acct WHERE tag = '${t}'`);
          if (!row) return void (await remember(txn, [t, "absent"]));
          await exec(txn, `UPDATE acct SET bal = ${(row[1] as bigint) + 1n} WHERE tag = '${t}'`);
        },
        // UPSERT と、同じ一意の値の取り合い (負ければ制約の誤り)。
        async (txn) => {
          const a = id();
          if (rng.bool(0.5)) await exec(txn, `INSERT INTO acct VALUES ('${a}', '${tag()}', 1, 0) ON CONFLICT (id) DO UPDATE SET bal = bal + 1 RETURNING bal, ver`);
          else await exec(txn, `INSERT OR REPLACE INTO acct VALUES ('${a}', '${tag()}', 7, 0)`);
        },
        // IN で数行: 読んでから、同じ行をまとめて書く。数行の INSERT は、制約のキーを先に並べて読む。
        async (txn) => {
          const ids = [id(), id(), id()];
          const list = ids.map((x) => `'${x}'`).join(", ");
          const rows = await exec(txn, `SELECT id, bal FROM acct WHERE id IN (${list}) ORDER BY id`);
          if (rows.length === 0) return void (await exec(txn, `INSERT OR IGNORE INTO acct VALUES ${[...new Set(ids)].map((x) => `('${x}', '${tag()}', 20, 0)`).join(", ")}`));
          await exec(txn, `UPDATE acct SET bal = bal + ${rows.length}, ver = ver + 1 WHERE id IN (${list})`);
        },
        // INTEGER PRIMARY KEY: 読んでから書く、なければ入れる、読まずに書く。
        async (txn) => {
          const [a, b] = [boxId(), boxId()];
          const [ra] = await exec(txn, `SELECT bal FROM box WHERE id = ${a}`);
          if (!ra) return void (await exec(txn, `INSERT INTO box VALUES (${a}, 30, 0)`));
          const [rb] = await exec(txn, `SELECT bal FROM box WHERE id = ${b}`);
          if (!rb || a === b) return void (await exec(txn, `DELETE FROM box WHERE id = ${a} RETURNING bal`));
          await exec(txn, `UPDATE box SET bal = ${(ra[0] as bigint) - 3n} WHERE id = ${a}`);
          await exec(txn, `UPDATE box SET bal = ${(rb[0] as bigint) + 3n}, ver = ver + 1 WHERE id = ${b}`);
        },
        async (txn) => {
          const hit = await exec(txn, `UPDATE box SET ver = ver + 1 WHERE id = ${boxId()} RETURNING bal, ver`);
          if (hit.length === 0) await remember(txn, "no box");
        },
      ];
      // 束の形: 文は先に全部決まっている。読んだ値は RETURNING と SELECT の答えに残り、流し直しと比べられる。
      const batches: (() => string[])[] = [
        // 送金: 2 行を今の値からの相対で書き換え、前後で読む。
        () => {
          const [a, b, x] = [id(), id(), rng.int(1, 10)];
          return [
            `SELECT bal FROM acct WHERE id = '${a}'`,
            `UPDATE acct SET bal = bal - ${x}, ver = ver + 1 WHERE id = '${a}' RETURNING bal`,
            `UPDATE acct SET bal = bal + ${x} WHERE id = '${b}' RETURNING bal`,
            `SELECT bal, ver FROM acct WHERE id = '${a}'`,
          ];
        },
        // なければ入れ、あれば増やす。続けて同じ行を読む。
        () => {
          const a = id();
          return [`INSERT INTO acct VALUES ('${a}', '${tag()}', 10, 0) ON CONFLICT (id) DO UPDATE SET bal = bal + 1, ver = ver + 1`, `SELECT bal, ver FROM acct WHERE id = '${a}'`];
        },
        // 消して、入れ直して、読む。
        () => {
          const a = id();
          return [`DELETE FROM acct WHERE id = '${a}' RETURNING bal`, `INSERT OR IGNORE INTO acct VALUES ('${a}', '${tag()}', 50, 0)`, `SELECT tag, bal FROM acct WHERE id = '${a}'`];
        },
        // 2 行を読むだけで、別の表の 1 行を書く (読んだ行は書かないが、読取集合には要る)。
        () => [`SELECT bal FROM acct WHERE id = '${id()}'`, `SELECT tag, ver FROM acct WHERE id = '${id()}'`, `UPDATE box SET bal = bal + 1 WHERE id = ${boxId()} RETURNING bal`],
        // 一意の値で読んで、書く。
        () => {
          const t = `t-${id()}`;
          return [`SELECT id, bal FROM acct WHERE tag = '${t}'`, `UPDATE acct SET bal = bal + 2 WHERE tag = '${t}' RETURNING id, bal`];
        },
        // 明細 (複合の主キー): なければ入れ、あれば増やし、点で読む。
        () => {
          const [a, n] = [id(), rng.int(0, 3)];
          return [`INSERT INTO line VALUES ('${a}', ${n}, 10) ON CONFLICT (acct, n) DO UPDATE SET amt = amt + 1`, `SELECT amt FROM line WHERE acct = '${a}' AND n = ${n}`, `UPDATE box SET ver = ver + 1 WHERE id = ${boxId()}`];
        },
        // INTEGER PRIMARY KEY。
        () => {
          const [a, b] = [boxId(), boxId()];
          return [`UPDATE box SET bal = bal - 3 WHERE id = ${a} RETURNING bal`, `INSERT INTO box VALUES (${b}, 30, 0) ON CONFLICT (id) DO UPDATE SET bal = bal + 3, ver = ver + 1`, `SELECT bal, ver FROM box WHERE id = ${b}`];
        },
        // 先読みされない束。鍵の決まる文が 1 つだけの束と、鍵の先頭の列で読む走査は、文が自分で読む: 主キーの項目を読む
        // 読取が、行も一緒に読む (follow)。先読みした文では、行は「覚えた値で答えた読取」として読取集合に載る。
        () => [`UPDATE acct SET bal = bal + 1, ver = ver + 1 WHERE id = '${id()}' RETURNING bal, ver`],
        () => {
          const a = id();
          return [`SELECT n, amt FROM line WHERE acct = '${a}' ORDER BY n`, `UPDATE line SET amt = amt + 1 WHERE acct = '${a}' AND n = 0 RETURNING amt`];
        },
      ];
      /** 1 つの取引を、1 つの要求の束として流す。競合すれば、エンジンが BEGIN からやり直す。 */
      const asBatch = async (txn: Txn, stmts: readonly string[]) => {
        const again = () => {
          if (txn.statements.length) stats.conflicts++;
          txn.statements.length = 0;
          txn.wrote = false;
        };
        const done = (sql: string, { rows, changes = 0 }: SqlQueryResult) => {
          txn.statements.push({ sql, rows: text(rows, sql) });
          if (changes > 0) txn.wrote = true;
        };
        await engine.runSteps([
          { statement: () => ({ sql: "BEGIN" }), restarted: again },
          ...stmts.map((sql) => ({ statement: () => ({ sql }), succeeded: (r: SqlQueryResult) => done(sql, r), restarted: again })),
          { statement: () => ({ sql: "COMMIT" }) },
        ]);
      };
      for (let i = 0; i < 16; i++) {
        const body = batch ? ((stmts) => (txn: Txn) => asBatch(txn, stmts))(rng.pick(batches)()) : rng.pick(bodies);
        for (let attempt = 0; attempt < 12; attempt++) {
          const txn: Txn = { label: `client ${who} txn ${i} attempt ${attempt}`, statements: [], wrote: false };
          try {
            if (batch) await body(txn);
            else {
              await engine.begin();
              await body(txn);
              await engine.commit();
            }
            txn.commitTs = (engine as unknown as { lastCommitTs: HlcBytes }).lastCommitTs;
            committed.push(txn);
            stats.commits++;
            break;
          } catch (e) {
            if (engine.inTransaction()) await engine.rollback().catch(() => {});
            // 一意の値の取り合いに負けた。取引を捨てて、次へ進む。
            if (e instanceof ConstraintError) {
              stats.constraints++;
              break;
            }
            if (!retryable(e)) throw e;
            stats.conflicts++;
            await sleep(c.rt, rng.int(1, 5 + attempt * 2));
          }
        }
        await sleep(c.rt, rng.int(0, 4));
      }
      busy--;
    };

    // Region を slot の境で分ける。
    const splitter = async () => {
      for (let attempt = 0; attempt < 6 && busy > 0; attempt++) {
        await sleep(c.rt, rng.int(10, 40));
        const key = encodeDataSlotPrefix(rng.pick([1, 2]), rng.int(1, 64));
        const parent = c.meta.routes().find((r) => compareBytes(r.span.startKey, key) < 0 && compareBytes(key, r.span.endKey) < 0);
        if (!parent) continue;
        try {
          await c.splitter().splitRegion(parent.regionId, key);
          stats.splits++;
        } catch (e) {
          if (!retryable(e)) throw e;
          await c.splitter().recover();
        }
      }
    };

    const clients = 6;
    busy = clients;
    await c.run(Promise.all([...Array.from({ length: clients }, (_, who) => client(who + 1)), splitter()]));

    // 確定の順に、本物の SQLite で流し直す。
    const violations: string[] = [];
    for (const txn of inCommitOrder(committed))
      for (const { sql, rows } of txn.statements) {
        let expected: string;
        try {
          expected = text(oracle.run(sql).rows, sql);
        } catch (e) {
          expected = `(誤り) ${(e as Error).message}`;
        }
        if (expected !== rows) violations.push(`${txn.label}: ${sql}\n  D∞ の答え: ${rows}\n  直列なら:  ${expected}`);
      }
    for (const sql of FINAL) {
      const got = text((await c.run(new SqlEngine(c.newClient()).run(sql))).rows);
      if (got !== text(oracle.run(sql).rows)) violations.push(`最後の中身が違う: ${sql}`);
    }
    return { violations, stats };
  } finally {
    oracle.close();
    c.close();
  }
}

for (const batch of [false, true])
 describe(`鍵で 1 行を読み書きする取引と直列性${batch ? " (取引を 1 つの束として流す)" : ""}`, () => {
  for (const seed of SEEDS)
    it(`seed ${seed}: 確定した取引を確定の順に流し直すと、どの文も同じ答えを返す`, async () => {
      const { violations, stats } = await run(seed, undefined, batch);
      if (process.env.STATS) console.log(`seed ${seed}:`, stats);
      expect(violations, violations.slice(0, 3).join("\n\n")).toEqual([]);
      // 競合が起きていなければ、何も確かめていない。
      expect(stats.commits).toBeGreaterThan(50);
      expect(stats.conflicts).toBeGreaterThan(0);
    }, 120_000);

  for (const fault of ["pointReadsUnrecorded", "cachedPointReadsUnrecorded", "followedRowsUnrecorded"] as const)
    it(`陰性対照 ${fault}: 読取集合が足りなければ、直列でない取引が見つかる`, async () => {
      let found = 0;
      for (let seed = 1; seed <= 30 && found === 0; seed++) {
        found += (await run(seed, { [fault]: true }, batch)).violations.length;
        if (found && process.env.STATS) console.log(`${fault}: seed ${seed}`);
      }
      expect(found).toBeGreaterThan(0);
    }, 300_000);
 });
