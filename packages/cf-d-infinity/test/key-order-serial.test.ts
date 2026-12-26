// 主キーの順に読んで上位 n 件で止まった読取の、狭めた読取集合の検査 (規則 5: 取引は直列)。
//
// その読取は、読んだ区間の全部ではなく「答えを決めた範囲」だけを読取集合に載せる (src/exec/operators.ts の decidedSpans)。
// 載せる範囲が足りなければ、競合を見落として、取引が直列でなくなる。決まった場合は test/pk-order.test.ts が確かめる。
// ここでは、アプリが実際に書く 2 つの形を、複数のクライアントから、Region の分割と RPC の喪失を混ぜて流す:
// - 次の番号を取る: いちばん大きい番号を読み、その次の番号の行を入れる。同じ番号の行が 2 つあっても誤りにならない表
//   (主キーが (番号, 書いた人)) なので、防ぐのは読取集合だけである。
// - 待ち行列: 主キーの順の先頭 (か末尾) の k 行を読み (条件付き・範囲付き・OFFSET 付きも)、その行を消すか印を付ける。ほかの
//   クライアントは、両方の端に行を足す。読むだけの取引 (max / min、範囲、先頭 k 行) は、読んだものを別の表に書く。
// - 書いてから読む: 待ち行列に行を足す・印を付ける・消す、の後で、同じ表を順に読む (先頭 k 行、max / min、件数、範囲付きの
//   ページ送り)。取引の確定していない書込は Region から見えないので、Region には書いた鍵を除かせ、Worker が自分の行を足す。
//
// 鍵は 2 通りで流す:
// - 行の鍵がそのまま主キーの表 (WITHOUT ROWID、INTEGER PRIMARY KEY)。行を slot ごとに併合して読む。
// - TEXT の主キーを宣言した rowid の表。主キーは索引の項目にあり (行と同じ slot に置く)、項目を slot ごとに併合して読んでから
//   行を引く。狭めた読取集合は項目の区間で、行を足すことも消すことも、必ずその区間の項目を書く。
//   鍵でない列の条件が付くと、項目を束で読み、行に条件を当てて止まる (plan.ts の ordered_filter)。束ごとに「束の最後の項目まで」を
//   載せ、次の束はその先から読む。
//
// 判定: 確定した取引を確定の時刻の順に本物の SQLite で流し直し、各取引が読んだものが同じかを比べる。
// 陰性対照: 読取集合に何も載せないスイッチと、1 行足りなく載せるスイッチで、この検査が落ちること (どちらの鍵でも)。
// 何も載せないスイッチでは、項目を束で読む読取の文でも落ちること。

import { describe, expect, it } from "vitest";
import { compareBytes, encodeDataSlotPrefix } from "../src/codec/key";
import { ConflictError, SnapshotTooOldError, StaleSchemaError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { HlcBytes } from "../src/hlc";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { SqlValue } from "../src/value";
import { inCommitOrder } from "./oracle/commit-order";
import { expectRareScenes } from "./sim/rare-scenes";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.KEYORDER_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];

/** 鍵の形。key は番号を SQL の値にし、num は読んだ値を番号に戻す。 */
interface Keys {
  readonly name: string;
  readonly ddl: readonly string[];
  readonly key: (n: number | bigint) => string;
  readonly num: (v: SqlValue) => bigint;
}
const SEEN = "CREATE TABLE seen (k INTEGER PRIMARY KEY, v TEXT)";
const ROW_KEYS: Keys = {
  name: "行の鍵が主キー",
  ddl: [
    // 次の番号を取る表。同じ n の行を、違う人が入れられる。
    "CREATE TABLE c (n INT, who INT, PRIMARY KEY (n, who)) WITHOUT ROWID",
    // 待ち行列。
    "CREATE TABLE q (id INTEGER PRIMARY KEY, st INT, who INT)",
    // 読むだけの取引が、読んだものを書く所。
    SEEN,
  ],
  key: (n) => String(n),
  num: (v) => (v as { value: bigint }).value,
};
/** 桁を揃えた文字にするので、文字の順が番号の順になる。 */
const TEXT_KEYS: Keys = {
  name: "TEXT の主キーを宣言した rowid の表",
  ddl: ["CREATE TABLE c (n TEXT, who INT, PRIMARY KEY (n, who))", "CREATE TABLE q (id TEXT PRIMARY KEY, st INT, who INT)", SEEN],
  key: (n) => `'k${String(n).padStart(6, "0")}'`,
  num: (v) => BigInt((v as { value: string }).value.slice(1)),
};
const load = (k: Keys) => [
  `INSERT INTO c VALUES (${k.key(1)}, 0)`,
  `INSERT INTO q VALUES ${Array.from({ length: 40 }, (_, i) => `(${k.key(1000 + i * 3)}, 0, NULL)`).join(", ")}`,
];

interface Txn {
  readonly label: string;
  /**
   * 取引が流した文を、流した順に。読取は答え (rows) を持ち、書込は持たない。afterWrite は、この取引が先に待ち行列の行を足したか
   * 消した後 (staged は、書込が足したか消した行があること) の、鍵の範囲のない読取: 読む区間に必ず自分の書込があり、それは
   * Region から見えないので、Region には書いた鍵を除かせ、Worker が自分の行を足して答える。
   */
  readonly steps: { readonly sql: string; readonly rows?: string; readonly afterWrite?: boolean; readonly staged?: boolean }[];
  commitTs?: HlcBytes;
  wrote: boolean;
}

/** 直列でなかった読取が、取引が同じ表に書いた後のものだったときに付ける印。 */
const AFTER_WRITE = " (取引が書いた後)";

/** 答えを文字にする。ORDER BY のない文は行の順が決まっていないので、並べ直す。 */
const text = (rows: readonly (readonly SqlValue[])[], sql = "ORDER BY") => {
  const lines = rows.map((r) => JSON.stringify(r.map((v) => (v === null ? null : String(v.value)))));
  return `[${(/ORDER BY/.test(sql) ? lines : lines.sort()).join(",")}]`;
};
const retryable = (e: unknown) => e instanceof ConflictError || e instanceof StaleSchemaError || e instanceof SnapshotTooOldError;

async function run(seed: number, faults?: Faults, keys: Keys = ROW_KEYS, maxReadSpans?: number) {
  const { key, num } = keys;
  const regions = ([1, 4, 8] as const)[seed % 3]!;
  const c = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions,
    splitTables: [1, 2],
    skewMs: [40, -30, 20, -10, 35, 0, -25, 15],
    maxDelayMs: 4,
    duplicateRate: 0.05,
    dropRate: 0.08,
    coprocessorRunner: runV2Coprocessor,
    ...(faults ? { faults } : {}),
    ...(maxReadSpans ? { maxReadSpans } : {}),
  });
  const oracle = new SqliteOracle();
  const rng = new SeededRng(seed * 104_729 + 7);
  const committed: Txn[] = [];
  const stats = { commits: 0, conflicts: 0, splits: 0, widened: 0 };
  try {
    const setup = new SqlEngine(c.client);
    for (const sql of [...keys.ddl, ...load(keys)]) {
      oracle.db.exec(sql);
      await c.run(setup.run(sql));
    }
    // 両方の端に足す行の番号と、seen の鍵。クライアントの間で重ならない。
    let tail = 5_000, head = 900, middle = 2_000, seenKey = 1;
    let busy = 0;

    const client = async (who: number) => {
      // 2 人は、項目を束で読む読み方の束を小さくする (最初の束は 2 件): 待ち行列の数十行でも束が 2 つ以上になり、束ごとに
      // 載せた範囲がつながっていなければ競合を見落とす。予算を超えれば、表を読む計画に切り替わる。
      const engine = new SqlEngine(who % 2 ? c.newWorker() : c.newClient(), who <= 2 ? { orderedFilter: { first: 2, budget: 24 } } : {});
      const read = async (txn: Txn, sql: string) => {
        const { rows } = await engine.run(sql);
        // 鍵の範囲のない読取は、表のどこに書いても、読む区間に自分の書込がある。
        const afterWrite = txn.steps.some((step) => step.staged) && !/\bid (>=|<=|<|>|BETWEEN)/.test(sql);
        txn.steps.push({ sql, rows: text(rows, sql), ...(afterWrite ? { afterWrite } : {}) });
        return rows;
      };
      const write = async (txn: Txn, sql: string) => {
        const { changes = 0 } = await engine.run(sql);
        if (changes > 0) txn.wrote = true;
        txn.steps.push({ sql, ...(/^(INSERT INTO|DELETE FROM) q /.test(sql) && changes > 0 ? { staged: true } : {}) });
      };
      const remember = (txn: Txn, what: string) => write(txn, `INSERT INTO seen VALUES (${seenKey++}, '${what.replace(/'/g, "''")}')`);
      const bodies: ((txn: Txn) => Promise<void>)[] = [
        // 次の番号を取る。
        async (txn) => {
          const sql = rng.pick(["SELECT n FROM c ORDER BY n DESC LIMIT 1", "SELECT max(n) FROM c", "SELECT n, who FROM c ORDER BY n DESC, who DESC LIMIT 1"]);
          const n = (await read(txn, sql))[0]![0]!;
          await write(txn, `INSERT INTO c VALUES (${key(num(n) + 1n)}, ${who})`);
        },
        // 待ち行列から取る: 先頭か末尾の k 行を読み、消すか印を付ける。
        async (txn) => {
          const k = rng.int(1, 4);
          const sql = rng.pick([
            `SELECT id FROM q ORDER BY id LIMIT ${k}`,
            `SELECT id FROM q WHERE st = 0 ORDER BY id LIMIT ${k}`,
            `SELECT id FROM q ORDER BY id DESC LIMIT ${k}`,
            `SELECT id FROM q WHERE st = 0 ORDER BY id DESC LIMIT ${k}`,
            `SELECT id FROM q ORDER BY id LIMIT ${k} OFFSET ${rng.int(1, 4)}`,
            `SELECT id FROM q WHERE id > ${key(rng.int(900, 1100))} ORDER BY id LIMIT ${k}`,
            // 鍵でない列の条件と、鍵の範囲と順 (続きから読むページ送り)。宣言した主キーの表では、項目を束で読み、行に条件を当てる。
            `SELECT id FROM q WHERE st = 0 AND id > ${key(rng.int(900, 1100))} ORDER BY id LIMIT ${k}`,
            `SELECT id FROM q WHERE st = 0 AND id < ${key(rng.int(1000, 1200))} ORDER BY id DESC LIMIT ${k}`,
            // 同じ形で、ほかのクライアントが行を足す端 (900 より前か、5000 より後ろ) から読む。足された行が答えの先頭に入る。
            `SELECT id FROM q WHERE st = 0 AND id > ${key(rng.int(900, 1100))} ORDER BY id DESC LIMIT ${k}`,
            `SELECT id FROM q WHERE st = 0 AND id < ${key(rng.int(1000, 1200))} ORDER BY id LIMIT ${k}`,
            `SELECT id FROM q WHERE st = 0 ORDER BY id LIMIT ${k} OFFSET ${rng.int(1, 3)}`,
          ]);
          const ids = (await read(txn, sql)).map((r) => key(num(r[0]!)));
          if (ids.length === 0) return remember(txn, "empty");
          await write(txn, rng.bool(0.5) ? `DELETE FROM q WHERE id IN (${ids.join(", ")})` : `UPDATE q SET st = 1, who = ${who} WHERE id IN (${ids.join(", ")})`);
        },
        // 両方の端に足す (読まない)。
        async (txn) => {
          const id = rng.bool(0.5) ? tail++ : head--;
          await write(txn, `INSERT INTO q VALUES (${key(id)}, 0, NULL)`);
        },
        // 待ち行列に書いてから、同じ表を順に読む (行を入れて、入れた行を含むページを読み直す形)。自分の書込は Region から見えない。
        // 読んだものは別の表に書く。ほかのクライアントが両方の端に行を足し、行を消すので、読取集合が足りなければ見落とす。
        async (txn) => {
          const k = rng.int(1, 4);
          const lo = rng.int(880, 1150);
          const row = key(1000 + 3 * rng.int(0, 39));
          await write(
            txn,
            rng.pick([
              () => `INSERT INTO q VALUES (${key(rng.bool(0.5) ? tail++ : head--)}, ${rng.int(0, 1)}, ${who})`,
              // 待ち行列の行と、後ろの端の間。
              () => `INSERT INTO q VALUES (${key(middle++)}, 0, ${who})`,
              () => `UPDATE q SET st = 1, who = ${who} WHERE id = ${row}`,
              () => `UPDATE q SET st = 0 WHERE id = ${row}`,
              () => `DELETE FROM q WHERE id = ${row}`,
            ])(),
          );
          const sql = rng.pick([
            `SELECT id FROM q ORDER BY id LIMIT ${k}`,
            `SELECT id FROM q ORDER BY id DESC LIMIT ${k}`,
            `SELECT id FROM q ORDER BY id LIMIT ${k} OFFSET ${rng.int(1, 3)}`,
            "SELECT max(id) FROM q",
            "SELECT min(id) FROM q",
            `SELECT min(id) FROM q WHERE id > ${key(lo)}`,
            `SELECT count(*) FROM q WHERE id >= ${key(lo)} AND id < ${key(lo + 40)}`,
            "SELECT count(*), max(id) FROM q WHERE st = 0",
            `SELECT id, st FROM q WHERE id BETWEEN ${key(lo)} AND ${key(lo + 20)}`,
            `SELECT id FROM q WHERE id > ${key(rng.int(900, 1100))} ORDER BY id LIMIT ${k}`,
            `SELECT id FROM q WHERE id < ${key(rng.int(1000, 1200))} ORDER BY id DESC LIMIT ${k}`,
            // 範囲付きのページ送り。行が足される端に開いたものと、閉じたもの。
            `SELECT id FROM q WHERE st = 0 AND id > ${key(lo)} ORDER BY id LIMIT ${k}`,
            `SELECT id FROM q WHERE st = 0 AND id > ${key(lo)} ORDER BY id DESC LIMIT ${k}`,
            `SELECT id FROM q WHERE st = 0 AND id < ${key(lo + 100)} ORDER BY id LIMIT ${k}`,
            `SELECT id FROM q WHERE st = 0 AND id < ${key(lo + 100)} ORDER BY id DESC LIMIT ${k}`,
          ]);
          await remember(txn, text(await read(txn, sql), sql));
        },
        // 読むだけ: 読んだものを別の表に書く。読んだ行そのものには書かない。
        async (txn) => {
          const lo = rng.int(880, 1150);
          const sql = rng.pick([
            "SELECT max(id) FROM q",
            "SELECT min(id) FROM q",
            `SELECT min(id) FROM q WHERE id > ${key(lo)}`,
            `SELECT id FROM q ORDER BY id LIMIT ${rng.int(1, 4)}`,
            `SELECT id FROM q ORDER BY id DESC LIMIT ${rng.int(1, 4)}`,
            `SELECT id, st FROM q WHERE id BETWEEN ${key(lo)} AND ${key(lo + 20)}`,
            `SELECT count(*) FROM q WHERE id >= ${key(lo)} AND id < ${key(lo + 40)}`,
            `SELECT id FROM q WHERE st = 1 ORDER BY id LIMIT 2`,
            `SELECT id, who FROM q WHERE st = 1 AND id > ${key(lo)} ORDER BY id LIMIT 3`,
            `SELECT id FROM q WHERE who IS NULL ORDER BY id DESC LIMIT ${rng.int(1, 4)}`,
            `SELECT id FROM q WHERE who IS NULL AND id > ${key(lo)} ORDER BY id DESC LIMIT ${rng.int(1, 4)}`,
            `SELECT id FROM q WHERE who IS NULL AND id < ${key(lo)} ORDER BY id LIMIT ${rng.int(1, 4)}`,
          ]);
          await remember(txn, text(await read(txn, sql), sql));
        },
      ];
      // 区間を広げる検査だけが流す形 (ほかの検査の文の並びを変えない): 両方の端と、その間の 2 つの範囲を読む。どの slot にも、
      // 離れた区間がいくつか載るので、広げると 1 つになる。読んだものは、最後にまとめて別の表に書く。
      if (maxReadSpans)
        bodies.push(async (txn) => {
          const lo = rng.int(900, 1100);
          const seen: string[] = [];
          for (const sql of [
            `SELECT id FROM q ORDER BY id LIMIT ${rng.int(1, 4)}`,
            `SELECT id FROM q WHERE id BETWEEN ${key(lo)} AND ${key(lo + 6)}`,
            `SELECT count(*) FROM q WHERE id >= ${key(lo + 30)} AND id < ${key(lo + 50)}`,
            `SELECT id FROM q ORDER BY id DESC LIMIT ${rng.int(1, 4)}`,
          ])
            seen.push(text(await read(txn, sql), sql));
          await remember(txn, seen.join(" / "));
        });
      for (let i = 0; i < 14; i++) {
        const body = rng.pick(bodies);
        for (let attempt = 0; attempt < 12; attempt++) {
          const txn: Txn = { label: `client ${who} txn ${i} attempt ${attempt}`, steps: [], wrote: false };
          try {
            await engine.begin();
            await body(txn);
            // 読んだ区間を広げた取引の数 (広げるのは、確定の前に区間をまとめるとき)。
            const reads = (engine as unknown as { activeTxn: { reads: { spans(): unknown; widened: number } } }).activeTxn.reads;
            reads.spans();
            if (reads.widened) stats.widened++;
            await engine.commit();
            txn.commitTs = (engine as unknown as { lastCommitTs: HlcBytes }).lastCommitTs;
            committed.push(txn);
            stats.commits++;
            break;
          } catch (e) {
            if (engine.inTransaction()) await engine.rollback().catch(() => {});
            if (!retryable(e)) throw e;
            stats.conflicts++;
            await sleep(c.rt, rng.int(1, 5 + attempt * 2));
          }
        }
        await sleep(c.rt, rng.int(0, 4));
      }
      busy--;
    };

    // Region を slot の境で分ける (slot の途中で分けた表は Coprocessor を使わないので、狭めた読取集合を通らない)。
    const splitter = async () => {
      for (let attempt = 0; attempt < 6 && busy > 0; attempt++) {
        await sleep(c.rt, rng.int(10, 40));
        const tableId = rng.pick([1, 2]);
        const routes = c.meta.routes();
        const slot = rng.int(1, 64);
        const key = encodeDataSlotPrefix(tableId, slot);
        const parent = routes.find((r) => compareBytes(r.span.startKey, key) < 0 && compareBytes(key, r.span.endKey) < 0);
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

    const clients = 5;
    busy = clients;
    await c.run(Promise.all([...Array.from({ length: clients }, (_, who) => client(who + 1)), splitter()]));

    // 確定の順に、本物の SQLite で流し直す。
    const violations: string[] = [];
    for (const txn of inCommitOrder(committed)) {
      for (const { sql, rows, afterWrite } of txn.steps) {
        if (rows === undefined) {
          oracle.db.exec(sql);
          continue;
        }
        const expected = text(oracle.run(sql).rows, sql);
        if (expected !== rows) violations.push(`${txn.label}${afterWrite ? AFTER_WRITE : ""}: ${sql}\n  読んだもの: ${rows}\n  直列なら:   ${expected}`);
      }
    }
    // 最後の中身も同じ。
    for (const sql of ["SELECT n, who FROM c ORDER BY n, who", "SELECT id, st, who FROM q ORDER BY id", "SELECT k, v FROM seen ORDER BY k"]) {
      const got = text((await c.run(new SqlEngine(c.newClient()).run(sql))).rows);
      if (got !== text(oracle.run(sql).rows)) violations.push(`最後の中身が違う: ${sql}`);
    }
    return { violations, stats };
  } finally {
    oracle.close();
    c.close();
  }
}

for (const keys of [ROW_KEYS, TEXT_KEYS])
  describe(`主キーの順の読取と直列性: ${keys.name}`, () => {
    for (const seed of SEEDS)
      it(`seed ${seed}: 確定した取引を確定の順に流し直すと、どの取引も同じものを読む`, async () => {
        const { violations, stats } = await run(seed, undefined, keys);
        expect(violations, violations.slice(0, 3).join("\n\n")).toEqual([]);
        // 競合も分割も起きていなければ、何も確かめていない。
        expect(stats.commits).toBeGreaterThan(40);
        expect(stats.conflicts).toBeGreaterThan(0);
      }, 120_000);

    // 1 行足りなく載せるスイッチは、行を読まずに項目だけで答える読取 (`SELECT id FROM q ORDER BY id LIMIT k`) でしか見えない:
    // 行を読む読取は、最後の項目の行のキーも読取集合に載せるので、項目の区間が 1 つ短くても競合を見落とさない。文の種類が
    // 増えた分、見つける seed は遠くなるので、30 まで探す。
    for (const fault of ["keyOrderReadsUnrecorded", "keyOrderReadsShort"] as const)
      it(`陰性対照 ${fault}: 読取集合が足りなければ、直列でない取引が見つかる`, async () => {
        let found = 0;
        for (let seed = 1; seed <= 30 && found === 0; seed++) found += (await run(seed, { [fault]: true }, keys)).violations.length;
        expect(found).toBeGreaterThan(0);
      }, 300_000);

    // 取引が持つ区間が上限を超えると、同じ (表, 索引, slot) の中の並んだ区間を、間の鍵も含む 1 つに広げる (src/txn/read-set.ts)。
    // 上限を 4 にして、ほとんどの取引で広げさせる。広げた区間は元の区間を全部覆うので、直列のままである (競合は増える)。
    for (const seed of SEEDS.slice(0, 3))
      it(`seed ${seed}: 読んだ区間を広げても、確定した取引は直列`, async () => {
        const { violations, stats } = await run(seed, undefined, keys, 4);
        expect(violations, violations.slice(0, 3).join("\n\n")).toEqual([]);
        expect(stats.commits).toBeGreaterThan(40);
        expectRareScenes("KEYORDER_SEEDS", () => expect(stats.widened).toBeGreaterThan(10));
      }, 120_000);

    // 陰性対照: 広げるときに端を落とす (広げた区間が、並びの最後の区間を覆わない)。その区間への書込を見落とす。
    it("陰性対照 widenedReadsShort: 広げた区間が元の区間を覆わなければ、直列でない取引が見つかる", async () => {
      let found = 0;
      for (let seed = 1; seed <= 30 && found === 0; seed++) found += (await run(seed, { widenedReadsShort: true }, keys, 4)).violations.length;
      expect(found).toBeGreaterThan(0);
    }, 300_000);

    // 取引が待ち行列の行を足したか消した後の読取も、Region に読ませて (書いた鍵は除かせて) 上位 n 件で止まるので、答えを
    // 決めた範囲だけを載せる。その範囲を載せなければ、ほかのクライアントが足した行を見落とす。書いた後の読取の文で、直列でない
    // 取引が見つかること (Worker が区間を読み切る読み方では、区間の全部が載るので、このスイッチでは見つからない)。
    it("陰性対照: 取引が書いた後の、主キーの順の読取も、読取集合に載せなければ直列でなくなる", async () => {
      let found = 0;
      for (let seed = 1; seed <= 30 && found === 0; seed++) {
        const { violations } = await run(seed, { keyOrderReadsUnrecorded: true }, keys);
        found += violations.filter((v) => v.includes(AFTER_WRITE)).length;
      }
      expect(found).toBeGreaterThan(0);
    }, 300_000);

    // 項目を束で読んで行に条件を当てる読取 (鍵でない列の条件と、鍵の範囲と順) も、束が答えを決めた範囲を載せなければ、足された
    // 行を見落とす。その形の文 (鍵の範囲がない文は、束で読まない) で、直列でない取引が見つかること。
    if (keys === TEXT_KEYS)
      it("陰性対照: 鍵でない列の条件と、鍵の範囲と順の読取も、読取集合に載せなければ直列でなくなる", async () => {
        let found = 0;
        for (let seed = 1; seed <= 12 && found === 0; seed++) {
          const { violations } = await run(seed, { keyOrderReadsUnrecorded: true }, keys);
          found += violations.filter((v) => / FROM q WHERE (st|who) .* AND id /.test(v)).length;
        }
        expect(found).toBeGreaterThan(0);
      }, 300_000);
  });
