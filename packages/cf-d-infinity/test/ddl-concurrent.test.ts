// 取引の実行中に表定義を変える (DDL)。乱択の並行実行と、そこから落とした台本の再現テストである。
//
// 構成
//   1. 乱択: 作業負荷 (ddl-harness.ts) と DDL を並行に流し、終了後と DDL の直後に不変条件を調べる。
//   2. 既知の欠陥: 乱択とコードの読解で見つけた欠陥を、決定的な台本に落とした。直るまで it.fails で記録する。
//   3. 検査が失敗し得ることの確認: 欠陥を注入した実行と、壊した状態に対する検査。
//
// 既知の欠陥 (どれも src/ の修正が要る。このファイルは記録するだけである)
//   BUG-1  CREATE UNIQUE INDEX の backfill が、同じ取引 (同じシャードの 100 行) の中の重複を上書きして見逃す。
//   BUG-2  backfill は表を読んだ後、別の取引で index へ書く。その間に更新か削除された行の古い項目が残る。
//   BUG-3  autocommit の書き込みは、表定義の版を入口でだけ確かめる。ロック待ちの間に DDL が終わると古い計画のまま書く。
//   BUG-4  2PC の途中の取引は、参加者が版を確かめた後は止められない。backfill の読みは押し出しただけで通り過ぎる。
//   BUG-5  確定済みで未適用の intent が、DROP TABLE と DROP INDEX の後で適用できなくなる。
//   BUG-6  backfill は DDL の時点の範囲表のシャードだけを読む。その後に分割で移った行を読まない。
//   BUG-7  index で引いた読み取りは、index が挙げた shard key だけを span に入れるのに、文はシャードの全行に当てる。
//          span の外の行の intent を決着させないので、確定済みで未適用の変更の前の行を返す。DDL とは無関係に起きる。
//   BUG-8  全シャードを読む文は、範囲表が古いと、分割で生まれたシャードを読まない。親は移動が終わると残りの行だけを答えるので、
//          子へ移った行が黙って欠ける。DDL とも index とも無関係に起きる。index が public になる前の読みは全シャードの走査なので、
//          index の作成と分割を並行させた乱択で見つかった。
//
// 乱択の検査は、既知の欠陥に当たる種類の違反だけを許し、それ以外は 1 件でも失敗にする。
// 許す種類は scenario ごとに KNOWN で列挙する。欠陥を直したら KNOWN から消す。
import { afterAll, describe, expect, it } from "vitest";
import { REFERENCE_ONLY, seedsOr, SimCluster } from "./sim";
import { Db } from "../src/client/db";
import type { Catalog } from "../src/meta";
import { split } from "../src/autoscaler";
import { ownerOf, shardsOf } from "../src/routing";
import { encode } from "../src/shard/rows";
import type { ShardCore } from "../src/shard/core";
import type { Faults } from "../src/types";
import {
  ACCT, SIDE, SIDE_GEN, SIDE_REORDERED, checkIndexReads, duplicates, extraViolations, hold, holdFinalize, indexAgreement, misplacedRows, rawRows,
  runScenario, schemaVersions, sideImages, stuckWork, tenantOn, touchAll, type Env, type Rec, type Report, type Scenario,
} from "./ddl-harness";
import { classOf, lockHoldersSeed, type LockRun, type SeedReport } from "./ddl-lock-holders";
import { oldReadAfterDdl, type OldReadDdl, type OldReadRun } from "./ddl-old-reads";
import { rebuildAcrossSplit, type RebuildRun } from "./rebuild-across-split";

// ---- 違反の分類 ----

type Kind =
  | "history" | "indexReadsMissing" | "indexReadsExtra" | "ackedNotApplied" | "errors" | "errorsDropped" | "stuck" | "schema" | "misplaced"
  | "missing" | "dangling" | "wrongRead" | "leftover" | "uniqueWithDuplicates" | "resurrected" | "lost" | "badExtra" | "splitRefusals"
  | "staleImage" | "mangled" | "ddlLost" | "schemaDrift" | "staleWrites";

/** DROP した表を、確定済みの取引の後始末が参照して出る誤り。BUG-5 の症状である。 */
const DROPPED = /no such table: (main\.)?(side|__gidx_)/;

function violations(r: Report): Record<Kind, string[]> {
  const points = [...r.checkpoints, { label: "final", ...r.index, duplicates: r.duplicates }];
  const at = (f: "missing" | "dangling" | "wrongRead") => points.flatMap((p) => p[f].map((x) => `${p.label}: ${x}`));
  return {
    history: r.history.map((v) => `${v.txn} read ${JSON.stringify(v.read)} expected ${JSON.stringify(v.expected)}`),
    indexReadsMissing: r.indexReads.missing,
    indexReadsExtra: r.indexReads.extra,
    ackedNotApplied: r.ackedNotApplied,
    errors: r.errors.filter((e) => !DROPPED.test(e)),
    splitRefusals: r.splitRefusals,
    errorsDropped: r.errors.filter((e) => DROPPED.test(e)),
    stuck: r.stuck,
    schema: Object.entries(r.schema.shards).filter(([, v]) => v !== r.schema.meta).map(([id, v]) => `${id} at ${v}, meta at ${r.schema.meta}`),
    misplaced: r.misplaced,
    missing: at("missing"),
    dangling: at("dangling"),
    wrongRead: at("wrongRead"),
    leftover: r.index.leftover,
    uniqueWithDuplicates: points.filter((p) => p.state === "public" && p.unique && p.duplicates.length > 0).flatMap((p) => p.duplicates.map((d) => `${p.label}: ${d}`)),
    resurrected: r.side.resurrected,
    lost: r.side.lost,
    badExtra: r.badExtra,
    staleImage: r.side.stale,
    mangled: r.side.mangled,
    ddlLost: r.ddlLost,
    schemaDrift: r.schemaDrift,
    staleWrites: r.staleWrites,
  };
}

/** known にない種類の違反が 1 件もないことを確かめる。 */
function expectOnly(r: Report, known: Kind[]): void {
  const v = violations(r);
  const unexpected = Object.fromEntries(
    (Object.keys(v) as Kind[]).filter((k) => !known.includes(k) && v[k].length > 0).map((k) => [k, v[k].slice(0, 3)]),
  );
  expect(unexpected, `ddl: ${r.ddlLog.join(" | ")}`).toEqual({});
}

// ---- scenario ----

const createIndex = (at = 0.3) => async (e: Env) => {
  await e.at(at);
  await e.ddl("CREATE INDEX acct_v ON acct(v)");
  await e.checkpoint("after CREATE INDEX");
};
/** 同じ列に名前の違う index を順に作る。DROP を挟まないので、BUG-5 を踏まずに backfill を何度も走らせられる。 */
const createIndexes = (unique = false) => async (e: Env) => {
  let i = 0;
  for (const at of [0.15, 0.4, 0.65, 0.85]) {
    await e.at(at);
    await e.ddl(`CREATE ${unique ? "UNIQUE " : ""}INDEX acct_v${++i} ON acct(v)`);
    await e.checkpoint(`after acct_v${i}`);
  }
};
const createUnique = async (e: Env) => {
  await e.at(0.3);
  const first = await e.ddl("CREATE UNIQUE INDEX acct_v ON acct(v)");
  await e.checkpoint("after first CREATE UNIQUE INDEX");
  if (first === "ok") return;
  await e.at(0.6);
  await e.ddl("CREATE UNIQUE INDEX acct_v ON acct(v)");
  await e.checkpoint("after second CREATE UNIQUE INDEX");
};

// ---- 遷移の途中で止まる進め手、重なる DDL、分割と並ぶ DDL (段 3 と段 4 の後に足した生成器) ----
//
// 段 3 から DDL は prepare と commit (か abort) の 2 相で、段 4 から移動は move-start と move-end で進む。上の場面は、DDL を 1 つの接続から
// 順に出し、進める側を最後まで走らせる。それでは、進める側が遷移の途中で止まる実行も、2 つの DDL が重なる実行も、移動を進める側が止まった
// 実行も作れず、乱択の検査は、欠陥のスイッチ commitWithoutAcks と overlappingTransitions を見つけず、noSchemaRecheck もほとんど見つけ
// なかった (docs/design-catalog-epoch.md の「段 3 の結果」)。ここの場面は、次を乱択で混ぜる。乱数は Env.pick の流れから引く。
//   - 進める側を、DDL の手の列の乱択の番号の前で止める (stopAt)。prepare の前、prepare の後、シャードの prepared の途中、commit の前、
//     commit の後の適用の前のどこでも止まる。止まった遷移は、期限 (leaseMs) で abort されるか、commit の後なら次の要求が適用させる。
//   - 2 つの接続から、同じ表と別の表への DDL を、ほぼ同時に出す。
//   - 1 つの残った行だけが反する CHECK を持つ列を足す (その行のシャードの試しだけが通らない)。
//   - DROP TABLE の前に古い表定義を読んだ接続を作り、DROP が完了を返した後に、消した表へ書かせる (Env.writeDropped)。
//   - 行ロックを長く持つ取引と、ロックを待つ autocommit の書き込みの間に、列を足す。
//   - 分割を進める側を、startMove の後で止める (splitStops)。
// 足した検査は、完了を返した DDL が効いていること (ddlLost)、catalog とシャードと Meta の SQLite の表が合うこと (schemaDrift)、消した表への
// 書き込みが成功しないこと (staleWrites) である。

/**
 * 進める側を止める手の番号。確率 p で止める (既定は半分)。止めるなら 0 から 13 の手の前 (DDL の手は 5 から 15 ほどなので、大きい番号は
 * 止まらない)。止めないなら null。
 */
const stopAt = (e: Env, p = 0.5): number | null => (e.pick() < p ? Math.floor(e.pick() * 14) : null);

/**
 * 表 acct への DDL の種類。unique は v への UNIQUE の index で、値に重複があれば作れない。uniqueN は n への UNIQUE の index で、n は書き込み
 * ごとに一意なので、いつも作れる (行のある表なら、書き込みを止めて既存の行から作る build)。作った後のどの書き込みも、項目を保守する。
 */
type Change = "column" | "check" | "index" | "unique" | "uniqueN";

/**
 * acct への DDL を 1 文作る。check は、最初に入れた行 (n が 100 より小さい) のうち、まだ残っている 1 行だけが反する CHECK を持つ列を
 * 足す。その行のシャードの試しだけが通らないので、文はどこでも効かない (その前に行が書き換わっていれば効く)。作業負荷が後で書く n は
 * 100 以上なので、足した後の書き込みは CHECK に反しない。残った行がなければ、ふつうの列を足す。
 */
async function change(e: Env, kind: Change, tag: string): Promise<string> {
  if (kind === "check") {
    const old = (await e.connect().query("SELECT n FROM acct WHERE n < 100")).rows.map((r) => Number(r.n));
    if (old.length > 0) return `ALTER TABLE acct ADD COLUMN c${tag} INTEGER DEFAULT 0 CHECK (n <> ${old[Math.floor(e.pick() * old.length)]})`;
  }
  if (kind === "index") return `CREATE INDEX acct_i${tag} ON acct(v)`;
  if (kind === "unique") return `CREATE UNIQUE INDEX acct_u${tag} ON acct(v)`;
  if (kind === "uniqueN") return `CREATE UNIQUE INDEX acct_n${tag} ON acct(n)`;
  return `ALTER TABLE acct ADD COLUMN x${tag} INTEGER DEFAULT 7`;
}

/** DDL を、進める側を確率 p で乱択の手で止めて出し、遷移が閉じるのを待つ。文が効いたかは、返る catalog で決まる。 */
async function changeOnce(e: Env, sql: string, db?: Db, p?: number): Promise<Catalog> {
  await e.ddl(sql, { db, stopAt: stopAt(e, p) });
  return e.closed();
}

/**
 * DROP TABLE side を、進める側を乱択の手で止めて出す。前に古い表定義の接続を作っておき、DROP が完了を返したら、消した表へ書かせる。
 * 効いたら、ときどき同じ名前の表を作り直す。side の印 (marks.dropIssued と recreated) は、文が効いたときだけ付ける。
 */
async function dropSide(e: Env): Promise<void> {
  const stale = await e.stale(6);
  const issued = e.tick();
  const out = await e.ddl("DROP TABLE side", { stopAt: stopAt(e) });
  if ((await e.closed()).tables.side) return;
  e.marks.dropIssued = issued;
  e.useSide = false;
  if (out === "ok") await e.writeDropped(stale);
  if (e.pick() < 0.5) return;
  if ((await changeOnce(e, SIDE)).tables.side) {
    e.marks.recreated = e.tick();
    e.useSide = true;
  }
}

/** acct への DDL を count 文、作業負荷の進みに散らして出す。dropAt の番号の文の代わりに、side を消す。 */
const changes = (o: { kinds: Change[]; count: number; dropAt?: number }) => async (e: Env) => {
  for (let i = 1; i <= o.count; i++) {
    await e.at(((i - 1 + e.pick()) / o.count) * 0.9);
    if (i === o.dropAt) {
      await dropSide(e);
      continue;
    }
    await changeOnce(e, await change(e, o.kinds[Math.floor(e.pick() * o.kinds.length)]!, String(i)));
  }
};

/** Meta が表定義の遷移を開くのを、ほかの遷移か移動が開いているという理由で断った回数を数える (Report.notes の busy)。 */
function countBusy(e: Env): void {
  const real = e.c.meta.prepare.bind(e.c.meta);
  e.c.meta.prepare = async (...a: Parameters<typeof real>) => {
    try {
      return await real(...a);
    } catch (err) {
      if (/schema busy/.test(String(err))) e.note("busy");
      throw err;
    }
  };
}

/**
 * 2 つの接続から、DDL を 5 文ずつ、ほぼ同時に出す。どちらも acct へ出すことが多く、b はときどき side へ出す。進める側は、ときどき止める。
 * Meta は、遷移を 1 つずつしか開かない (M21 の ONE_OPEN)。遅れた方は schema busy で待つ。文は、出す時点で作る (CHECK の列は、その前に
 * 行を読むので、出し手の間合いがずれる)。
 */
const overlapping = async (e: Env) => {
  countBusy(e);
  const actor = async (name: "a" | "b", db: Db) => {
    for (let i = 1; i <= 5; i++) {
      await e.at(i / 6);
      const kinds: Change[] = name === "a" ? ["column", "column", "unique", "check"] : ["column", "column", "index", "unique"];
      const sql = name === "b" && e.pick() < 0.25
        ? `ALTER TABLE side ADD COLUMN y${i} INTEGER DEFAULT 0`
        : await change(e, kinds[Math.floor(e.pick() * kinds.length)]!, `${name}${i}`);
      await e.c.sleep(e.pick() * 3);
      await changeOnce(e, sql, db, 0.2);
    }
  };
  await Promise.all([actor("a", e.connect()), actor("b", e.connect())]);
};

interface Case { s: Scenario; seeds: number[]; known: Kind[] }
/** index に行が欠ける違反。BUG-1、BUG-3、BUG-4、BUG-6 のどれかが当たると出る。 */
const INDEX_GAPS: Kind[] = ["missing", "wrongRead", "indexReadsMissing"];
/** index がある間はいつでも起こり得る違反。BUG-2 と BUG-7 である。 */
const INDEX_ALWAYS: Kind[] = ["dangling", "indexReadsExtra"];
const BUG5: Kind[] = ["stuck", "ackedNotApplied", "errorsDropped"];

const CASES = {
  // 1. グローバル index の作成と、挿入・更新・削除・シャードをまたぐ取引。
  // ロック待ちは数 ms でも DDL をまたぎ得るので、遅延を足さないこの scenario でも BUG-3 の欠落を許す (30 回の実行では 0 回)。
  createIndex: { s: { ddl: createIndex() }, seeds: [1, 2, 3, 4, 5, 6], known: [] },
  createIndexLockWaits: {
    s: { slowLocks: true, ops: 50, tenants: 10, ddl: createIndexes() }, seeds: [1, 2, 3, 4], known: [],
  },
  createIndexSlowPrepare: {
    s: { slowPrepare: true, ops: 50, tenants: 30, ddl: createIndexes() }, seeds: [1, 2, 3, 4], known: [],
  },
  // 2. UNIQUE のグローバル index と、重複を作る書き込み。
  uniqueIndex: {
    s: { shards: 2, values: "dup", ddl: createUnique }, seeds: [1, 2, 3, 4, 5],
    known: [],
  },
  uniqueIndexTenantDuplicates: {
    s: { shards: 2, values: "dupTenant", ddl: createUnique }, seeds: [1, 2, 3, 4, 5],
    known: [],
  },
  // 3. DROP TABLE、DROP INDEX、ALTER TABLE ADD COLUMN と、表を読み書きする取引。
  dropTable: {
    s: {
      side: true, slowPhase2: true,
      ddl: async (e: Env) => {
        await e.at(0.4);
        e.marks.dropIssued = e.tick();
        await e.ddl("DROP TABLE side");
        e.useSide = false;
      },
    },
    seeds: [1, 2, 3, 4, 5, 6], known: [],
  },
  dropAndRecreateTable: {
    s: {
      side: true, slowPhase2: true,
      ddl: async (e: Env) => {
        await e.at(0.3);
        e.marks.dropIssued = e.tick();
        await e.ddl("DROP TABLE side");
        await e.ddl(SIDE);
        e.marks.recreated = e.tick();
      },
    },
    seeds: [1, 2, 3, 4, 5, 6], known: [],
  },
  dropIndex: {
    s: {
      before: ["CREATE INDEX acct_v ON acct(v)"], slowPhase2: true,
      ddl: async (e: Env) => {
        await e.at(0.4);
        await e.ddl("DROP INDEX acct_v");
      },
    },
    seeds: [1, 2, 3, 4, 5, 6], known: [],
  },
  addColumn: {
    s: {
      slowPhase2: true,
      ddl: async (e: Env) => {
        await e.at(0.4);
        await e.ddl("ALTER TABLE acct ADD COLUMN extra INTEGER DEFAULT 5");
        e.useExtra = true;
      },
    },
    seeds: [1, 2, 3, 4, 5, 6], known: [],
  },
  // 4. シャードの分割と DDL。
  splitAndDdl: {
    s: {
      splits: true, ops: 60, replyJitter: true,
      ddl: async (e: Env) => {
        await e.at(0.2);
        await e.ddl("CREATE INDEX acct_v ON acct(v)");
        await e.checkpoint("after CREATE INDEX");
        await e.at(0.6);
        await e.ddl("ALTER TABLE acct ADD COLUMN extra INTEGER DEFAULT 5");
        e.useExtra = true;
      },
    },
    seeds: [1, 2, 3, 4, 5, 6, 901960], known: [], // 901960: extra を書かない UPDATE が後に届く順序 (2026-11-13 の一晩分の試験)
  },
  // シャードをまたぐ UNIQUE の index の作成 (書き込みを止めて作る) と、分割。値はほぼ一意で、ときどき重複する。
  uniqueIndexAndSplits: {
    s: {
      splits: true, ops: 60, replyJitter: true, values: "dup",
      ddl: async (e: Env) => {
        await createUnique(e);
        await e.at(0.7);
        await e.ddl("ALTER TABLE acct ADD COLUMN extra INTEGER DEFAULT 5");
        e.useExtra = true;
      },
    },
    seeds: [1, 2, 3, 4, 5, 6, 900541, 903321], known: [], // 900541: 上と同じ。903321: 分割の途中の表を checkpoint が読んだ
  },
  // 5. 同じ名前の表を、同じ数の列で、列の順序を変えて作り直す (docs/design-values.md の「列の順序と表定義の版」)。
  // 行イメージを位置で持つようにすると、古い表定義で作った行イメージが新しい表に入ったとき、値が黙って別の列に入る。
  // いまの行イメージは列名を持つので、値は正しい列に入る。それでも、古い表定義の行イメージが新しい表に入ったこと自体は、
  // gen の既定値で見える (ddl-harness.ts の SIDE_GEN と sideImages)。
  recreateReordered: {
    s: {
      side: true, sideDdl: SIDE_GEN, sideGen: 2, slowPhase2: true,
      ddl: async (e: Env) => {
        await e.at(0.3);
        e.marks.dropIssued = e.tick();
        await e.ddl("DROP TABLE side");
        await e.ddl(SIDE_REORDERED());
        e.marks.recreated = e.tick();
      },
    },
    seeds: [1, 2, 3, 4, 5, 6], known: [],
  },
  // 移行の道具 (drizzle-kit) が表を作り直すときの 4 文。古い表の行は、写した時点のものが新しい表へ移る。
  rebuildReordered: {
    s: {
      side: true, sideDdl: SIDE_GEN, sideGen: 2, slowPhase2: true,
      ddl: async (e: Env) => {
        await e.at(0.3);
        await e.ddl(SIDE_REORDERED("__new_side"));
        await e.ddl("INSERT INTO __new_side(tenant_id, id, n) SELECT tenant_id, id, n FROM side");
        await e.ddl("DROP TABLE side");
        await e.ddl("ALTER TABLE __new_side RENAME TO side");
        e.marks.recreated = e.tick();
      },
    },
    seeds: [1, 2, 3, 4, 5, 6], known: [],
  },
  // 6. 遷移の途中で止まる進め手、重なる DDL、分割と並ぶ DDL (上の「遷移の途中で止まる進め手」)。
  driverStops: {
    s: { side: true, slowPhase2: true, values: "dup", leaseMs: 1_000, ops: 50, ddl: changes({ kinds: ["column", "check", "index", "unique"], count: 6, dropAt: 4 }) },
    seeds: [1, 2], known: [],
  },
  overlapping: {
    s: { side: true, values: "dup", leaseMs: 1_000, ops: 50, ddl: overlapping },
    seeds: [1, 2], known: [],
  },
  // 行ロックを 60 から 260 ms 持つ取引の行へ、autocommit の UPDATE を当てる。ロックを待つ間に、表定義の遷移が prepare から commit まで
  // 進む。待ちの後で表定義の epoch を確かめ直さないと、作った index を保守しない古い計画の書き込みが通る (BUG-3、M21 の m21_red_no_recheck)。
  lockWaitsAcrossChanges: {
    s: { slowLocks: true, ops: 50, tenants: 10, leaseMs: 1_000, ddl: changes({ kinds: ["uniqueN", "uniqueN", "column", "check"], count: 5 }) },
    seeds: [1, 2], known: [],
  },
  splitStops: {
    s: {
      splits: true, splitStops: true, replyJitter: true, slowLocks: true, values: "dup", ops: 60, leaseMs: 1_000,
      ddl: changes({ kinds: ["column", "check", "index", "uniqueN"], count: 4 }),
    },
    seeds: [1, 2], known: [],
  },
} satisfies Record<string, Case>;

/** 同じ (scenario, seed) の実行は 1 回だけにする。seed ごとのテストと、seed をまたぐテストが共有する。 */
const memo = new Map<string, Promise<Report>>();
function run(name: keyof typeof CASES, seed: number): Promise<Report> {
  const key = `${name}/${seed}`;
  if (!memo.has(key)) memo.set(key, runScenario(seed, CASES[name].s));
  return memo.get(key)!;
}
/** 許した既知の欠陥が、何個の seed で実際に当たったか。最後に 1 行ずつ出す。 */
const hits = new Map<string, number>();
afterAll(() => {
  if (hits.size > 0) console.info(`known-bug violations tolerated (seeds hit):\n${[...hits].map(([k, n]) => `  ${k}: ${n}`).join("\n")}`);
});
function each(name: keyof typeof CASES, title: string, extra: (r: Report) => void = () => {}) {
  for (const seed of seedsOr(CASES[name].seeds)) {
    it(`${title} (seed ${seed})`, async () => {
      const r = await run(name, seed);
      const v = violations(r);
      for (const k of CASES[name].known as Kind[]) if (v[k].length > 0) hits.set(`${name} ${k}`, (hits.get(`${name} ${k}`) ?? 0) + 1);
      expect(r.commits).toBeGreaterThan(40);
      expectOnly(r, CASES[name].known as Kind[]);
      extra(r);
    }, 120_000);
  }
}
const all = (name: keyof typeof CASES) => Promise.all(CASES[name].seeds.map((seed) => run(name, seed)));

// 一意でない index は、各シャードの中の index になった。シャードをまたいで保守する index は UNIQUE だけで、
// その作成と書き込みの競合は 2 の場面が確かめる。ここは、index を作る DDL が書き込みと並行しても、検索の結果が変わらないことを見る。
describe("1. CREATE INDEX (a local index on every shard) while transactions write the table", () => {
  each("createIndex", "keeps every row readable by the indexed column", (r) => {
    expect(r.ddlLog).toEqual(["CREATE INDEX acct_v ON acct(v) => ok"]);
    expect(r.index.state).toBe(null);
  });
  // BUG-2 の乱択での姿。seed ごとの当たりは 16 回中 15 回だった。
  it("BUG-2 (randomized) (fixed): leaves no index entry without a matching row", async () => {
    for (const r of await all("createIndex")) expect(violations(r).dangling).toEqual([]);
  }, 120_000);

  // BUG-3 を狙う。ロックを 60 から 260 ms 持つ取引の行へ autocommit の UPDATE を当てる。
  // 欠落の当たりは 6 seed 中 1 回だった (index は 4 回作る)。当たれば KNOWN が受ける。
  each("createIndexLockWaits", "with autocommit writes waiting on row locks", (r) => {
    expect(r.ddlLog.every((l) => l.endsWith("=> ok"))).toBe(true);
  });
  // BUG-4 を狙う。prepare の応答の 4 回に 1 回を 30 から 120 ms 遅らせる。欠落の当たりは 6 seed 中 1 回だった。
  each("createIndexSlowPrepare", "with slow prepare acknowledgements", (r) => {
    expect(r.ddlLog.every((l) => l.endsWith("=> ok"))).toBe(true);
  });
});

describe("2. CREATE UNIQUE INDEX (global) racing with writes that create duplicates", () => {
  const settled = (r: Report) => {
    // 作成が失敗したなら index は catalog にも全シャードにも残らない。成功したなら public である。
    const ok = r.ddlLog.some((l) => l.endsWith("=> ok"));
    expect(r.index.state).toBe(ok ? "public" : null);
    for (const l of r.ddlLog) expect(l).toMatch(/=> (ok|UNIQUE constraint failed.*)$/);
  };
  each("uniqueIndex", "ends with either no index or a public one", settled);
  each("uniqueIndexTenantDuplicates", "ends with either no index or a public one when duplicates share a shard", settled);
});

describe("3. DROP TABLE, DROP INDEX and ADD COLUMN racing with transactions", () => {
  each("dropTable", "DROP TABLE of a table written by multi-table transactions", (r) => {
    expect(r.side.exists).toBe(false);
  });
  each("dropAndRecreateTable", "DROP TABLE then CREATE TABLE with the same name", (r) => {
    expect(r.side.exists).toBe(true);
    expect(r.side.lost).toEqual([]);
  });
  each("dropIndex", "DROP INDEX of a global index maintained by every write", (r) => {
    expect(r.index.state).toBe(null);
  });
  // BUG-5 の乱択での姿。phase 2 の配送を遅らせると 8 seed 中 8 回当たった。
  it("BUG-5 (randomized, fixed): leaves no committed intent unapplied after DROP INDEX", async () => {
    for (const r of await all("dropIndex")) expect(violations(r).stuck).toEqual([]);
  }, 120_000);
  each("addColumn", "ALTER TABLE ADD COLUMN", (r) => {
    expect(r.ddlLog).toEqual(["ALTER TABLE acct ADD COLUMN extra INTEGER DEFAULT 5 => ok"]);
  });
});

describe("4. DDL racing with shard splits", () => {
  each("splitAndDdl", "CREATE INDEX and ADD COLUMN while shards split", (r) => {
    expect(r.splits).toBeGreaterThan(0);
    expect(r.ddlLog.every((l) => l.endsWith("=> ok"))).toBe(true);
  });
  each("uniqueIndexAndSplits", "CREATE UNIQUE INDEX (global) and ADD COLUMN while shards split", (r) => {
    expect(r.splits).toBeGreaterThan(0);
    const ok = r.ddlLog.some((l) => /CREATE UNIQUE INDEX.*=> ok$/.test(l));
    expect(r.index.state).toBe(ok ? "public" : null);
    for (const l of r.ddlLog) expect(l).toMatch(/=> (ok|UNIQUE constraint failed.*)$/);
  });
});

describe("5. A table recreated with the same columns in another order, racing with transactions", () => {
  // 作り直した表に入る行は、新しい表定義で作った行イメージだけである。古い表定義で計画した書き込みは、版の違いで断られるか、
  // 取引ごと競合になる。expectOnly が、staleImage と mangled を含めて、どの種類の違反も許さない。
  const recreated = (r: Report) => {
    expect(r.ddlLog.every((l) => l.endsWith("=> ok")), r.ddlLog.join(" | ")).toBe(true);
    expect(r.side.exists).toBe(true);
    // 作り直した後の表に、行が書かれている。書かれていなければ、何も確かめていない。
    expect(r.side.rows).toBeGreaterThan(0);
  };
  each("recreateReordered", "DROP TABLE, then CREATE TABLE with the columns reversed", recreated);
  each("rebuildReordered", "CREATE, INSERT … SELECT, DROP and RENAME, as a migration tool rebuilds a table", recreated);
});

describe("6. Schema changes whose driver stops mid-transition, that overlap, or that race with stopped splits", () => {
  each("driverStops", "DDLs whose driver stops at a random step, DROP TABLE with stale writers", (r) => {
    expect(r.ddlLog.length).toBeGreaterThan(0);
  });
  each("overlapping", "two connections issue DDLs on the same and on different tables at the same moments");
  each("lockWaitsAcrossChanges", "UNIQUE indexes and columns added while autocommit writes wait on row locks");
  each("splitStops", "DDLs while the split driver stops after startMove", (r) => {
    expect(r.splits).toBeGreaterThan(0);
  });
  // 検査が何も確かめていない実行にならないこと。進める側は、遷移のいろいろな手の前で止まり、2 つの出し手は重なり、DROP の後の古い接続の
  // 書き込みは試される。
  it("stops drivers at many steps, makes DDLs collide, and tries writes to a dropped table", async () => {
    const runs = [...(await all("driverStops")), ...(await all("overlapping")), ...(await all("lockWaitsAcrossChanges")), ...(await all("splitStops"))];
    // 止まった手の名前 (シャードの名前は除く)。期限を延ばす手 (renew) の前で止まると、続く prepared の手が、止まった手として返る。
    // commit の後の適用 (syncSchema) の前で止まっても、その失敗は捨てられ、DDL は完了を返す。
    const stopped = new Set(runs.flatMap((r) => r.ddlLog.flatMap((l) => /driver stopped before (?:s\d+\.)?(\w+)/.exec(l)?.[1] ?? [])));
    const busy = (await all("overlapping")).reduce((a, r) => a + (r.notes.busy ?? 0), 0);
    const tried = (await all("driverStops")).reduce((a, r) => a + r.staleTried, 0);
    expect({ stopped: ["prepare", "prepared", "commit"].filter((x) => !stopped.has(x)), busy: busy > 0, tried: tried > 0 })
      .toEqual({ stopped: [], busy: true, tried: true });
  }, 240_000);
});

// ---- 既知の欠陥の台本 ----

const T = `CREATE TABLE t(
  tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, v INTEGER, n INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, id))`;
const U = `CREATE TABLE u(
  tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, v INTEGER,
  PRIMARY KEY (tenant_id, id))`;

async function two(faults?: Faults) {
  const c = new SimCluster({ shards: 2, faults });
  const db = new Db(c);
  await db.ddl(T);
  const A = await tenantOn(c, "s0");
  const B = await tenantOn(c, "s1");
  return { c, db, A, B };
}
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e) => (e instanceof Error ? e.message : String(e)));
const byIndex = async (c: SimCluster, v: number) =>
  (await new Db(c).query("SELECT tenant_id, id FROM t WHERE v = ?", [v])).rows.map((r) => `${r.tenant_id}/${r.id}`).sort();
const tableRows = async (c: SimCluster, table = "t") =>
  (await rawRows(c, table)).map(({ row }) => `${row.tenant_id}/${row.id} v=${row.v}`).sort();

describe("known bugs, as deterministic interleavings", () => {
  /**
   * BUG-1。並行性は要らない。
   * 台本: 同じ tenant (同じシャード) に v = 7 の行を 2 つ入れ、CREATE UNIQUE INDEX u ON t(v) を実行する。
   * 観測: DDL は成功し、index は public になる。__gidx_u には (7 -> 1/2) の 1 項目だけが入り、表には v = 7 が 2 行ある。
   * 原因: Db.backfill (src/client/db.ts:761-770) は 1 シャードの 100 行を 1 つの取引で書く。UNIQUE の index 表の
   *   主キーは k だけなので、2 行目の indexWrite は Txn.buffer (db.ts:514-522) の同じキー `__gidx_u\0[7]` を上書きする。
   *   直前の確認 (db.ts:767) は `"k" = ? AND "pk" = ?` で自分の行しか見ないので、別の行が同じ k を持つことに気付かない。
   *   シャードが違えば commit の検証 (src/shard/core.ts:1088 の `unique:`) が止めるので、既存のテストは通っている。
   */
  it("BUG-1 (fixed): CREATE UNIQUE INDEX fails when two rows on one shard share the value", async () => {
    const { c, db, A } = await two();
    await db.query("INSERT INTO t VALUES (?, 1, 7, 0), (?, 2, 7, 0)", [A, A]);
    const ddl = await outcome(db.ddl("CREATE UNIQUE INDEX u ON t(v)"));
    const ix = await indexAgreement(c, "t", "u");
    expect({ ddl: /UNIQUE/.test(ddl), state: ix.state, duplicates: await duplicates(c, "t") })
      .toEqual({ ddl: true, state: null, duplicates: [`v=7: ${A}/1,${A}/2`] });
  });

  /**
   * BUG-2 と BUG-2b。index を、書き込みを受けながら作っていたときの欠陥である。
   * 台本: 同じシャードに行 A/1 (v = 7) と A2/1 (v = 8) がある。CREATE UNIQUE INDEX ix ON t(v) が表を読み終え、index の表へ
   *   項目を書く直前で止める。別の Worker が A/1 を v = 9 に更新し、A2/1 を削除する。作成を再開する。
   * 以前の観測: 書き込みはすぐに通り、作成は読んだ時点の値で項目を足した。__gidx_ix に (7 -> A/1) と (8 -> A2/1) が残り、
   *   表には v = 7 も v = 8 もないのに、どちらの INSERT も `UNIQUE constraint failed: t.v` で拒否された。
   * いま: index を作っている間、表への書き込みは待つ (specs/m12_unique_index_build.qnt)。読んだ後で行が変わることがない。
   */
  const writesDuringBuild = async () => {
    const { c, db, A } = await two();
    const A2 = await tenantOn(c, "s0", 1);
    await db.query("INSERT INTO t VALUES (?, 1, 7, 0)", [A]);
    await db.query("INSERT INTO t VALUES (?, 1, 8, 0)", [A2]);
    const h = hold(c, "gate", (m) => m.from === "client" && m.method === "exec" && /FROM "__gidx_ix" WHERE "k" IN \(/.test((m.req as { sql: string }).sql));
    const ddl = outcome(db.ddl("CREATE UNIQUE INDEX ix ON t(v)"));
    await h.reached;
    const w = new Db(c);
    const writes = outcome((async () => {
      await w.query("UPDATE t SET v = 9 WHERE tenant_id = ? AND id = 1", [A]);
      await w.query("DELETE FROM t WHERE tenant_id = ? AND id = 1", [A2]);
    })());
    const waiting = await Promise.race([writes, c.sleep(500).then(() => "waiting")]);
    h.release();
    return { c, A, A2, waiting, ddl: await ddl, writes: await writes };
  };
  it("BUG-2b (fixed): writes wait while a UNIQUE index is built, and the index then accepts values that no row holds", async () => {
    const { c, waiting, ddl, writes } = await writesDuringBuild();
    const insert7 = await outcome(new Db(c).query("INSERT INTO t VALUES (101, 1, 7, 0)"));
    const insert8 = await outcome(new Db(c).query("INSERT INTO t VALUES (102, 1, 8, 0)"));
    expect({ waiting, ddl, writes, insert7, insert8 }).toEqual({ waiting: "waiting", ddl: "ok", writes: "ok", insert7: "ok", insert8: "ok" });
    const ix = await indexAgreement(c, "t", "ix");
    expect({ state: ix.state, missing: ix.missing, dangling: ix.dangling }).toEqual({ state: "public", missing: [], dangling: [] });
  });

  /**
   * BUG-3。
   * 台本: 行 A/1 (v = 7)。取引 H が BEGIN して A/1 を UPDATE し、行ロックを持ったままにする。
   *   古い catalog (index なし) の Worker が autocommit で `UPDATE t SET v = 99 WHERE tenant_id = A AND id = 1` を送る。
   *   シャードは版を確かめ (この時点では一致)、ロック待ちに入る。別の Worker が CREATE INDEX ix ON t(v) を最後まで実行する。
   *   H が ROLLBACK する。待っていた UPDATE が実行される。
   * 観測: UPDATE は成功を返す。表は v = 99、__gidx_ix は (7 -> A/1) のまま。`WHERE v = 99` は 0 行を返す。
   * 原因: ShardCore.execAuto (src/shard/core.ts:929-971) と execDirect (core.ts:1016-1047) は ensureSchema を入口の
   *   1 回 (core.ts:930) しか呼ばない。waitForRow (core.ts:955, 1039) と settleIntents (core.ts:935) の await の間に
   *   syncSchema が版を進めても、起きた後は版を確かめ直さずに書く。Worker は index のない計画 (db.ts:938-940 の高速経路)
   *   で送ったので、index の項目は誰も書かない。
   */
  /**
   * BUG-3 の台本。古い catalog の autocommit の UPDATE が、シャードの中で待っている間に index が作られる。
   * 2026-11-17 から、表 t の行ロックを持つ取引がいる間は、t の DDL のほうが待つ (docs/design-catalog-epoch.md の「触った表の DDL と
   * SQLite」)。だから、UPDATE が t の行ロックを待つ間に、t の index が出来上がることはない。待ちの間に index が出来上がるのは、UPDATE が、
   * 読む別の表 u の intent の決着を待つときである (t の記録の適用は、u の intent を待たない)。u の s0 の行に、確定済みで未適用の intent を
   * 残し、s0 からの決着の問い合わせを止めておく。
   */
  const lockWaitAcrossIndex = async (faults?: Faults) => {
    const { c, db, A, B } = await two(faults);
    await db.ddl("CREATE TABLE u(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, n INTEGER, PRIMARY KEY (tenant_id, id))");
    await db.query("INSERT INTO t VALUES (?, 1, 7, 0)", [A]);
    await db.query("INSERT INTO u VALUES (?, 1, 0)", [A]);
    await db.query("INSERT INTO u VALUES (?, 1, 0), (?, 2, 0)", [B, B]);
    // s0 への finalize と、s0 から出る最初の queryTxn を止める。
    let releaseFinalize!: () => void;
    const finalizeHeld = new Promise<void>((r) => (releaseFinalize = r));
    let releaseAsk!: () => void;
    const askHeld = new Promise<void>((r) => (releaseAsk = r));
    let asked!: () => void;
    const askReached = new Promise<void>((r) => (asked = r));
    let asks = 0;
    c.net.gate = (m) => {
      if (m.method === "finalize" && m.to === "s0") return finalizeHeld;
      if (m.method === "queryTxn" && m.from === "s0" && asks++ === 0) {
        asked();
        return askHeld;
      }
      return undefined;
    };
    // 2 つのシャードの u に書く取引。s1 で 1 行余分に読むので、anchor は s1 になる。確定の後、s0 には u の intent が残る。
    await db.transaction(async (tx) => {
      await tx.query("SELECT n FROM u WHERE tenant_id = ? AND id = 2", [B]);
      await tx.query("UPDATE u SET n = 1 WHERE tenant_id = ? AND id = 1", [A]);
      await tx.query("UPDATE u SET n = 1 WHERE tenant_id = ? AND id = 1", [B]);
    });
    const stale = new Db(c);
    await stale.query("SELECT 1 FROM t WHERE tenant_id = ?", [A]); // index のない catalog を持たせる
    // t の行を書き、u を読む。シャードは版を確かめ (この時点では一致)、u の intent の決着を待つ。
    const update = outcome(stale.query("UPDATE t SET v = 99 WHERE tenant_id = ? AND id = 1 AND EXISTS (SELECT 1 FROM u WHERE tenant_id = ?)", [A, A]));
    await askReached;
    expect(await outcome(db.ddl("CREATE UNIQUE INDEX ix ON t(v)"))).toBe("ok");
    releaseAsk();
    releaseFinalize();
    expect(await update).toBe("ok");
    c.net.gate = () => undefined;
    await c.settle();
    const ix = await indexAgreement(c, "t", "ix");
    return { table: await tableRows(c), read: await byIndex(c, 99), missing: ix.missing, dangling: ix.dangling, A };
  };
  it("BUG-3 (fixed): an autocommit write that waited on a lock across CREATE UNIQUE INDEX is in the index", async () => {
    const r = await lockWaitAcrossIndex();
    expect(r).toEqual({ table: [`${r.A}/1 v=99`], read: [`${r.A}/1`], missing: [], dangling: [], A: r.A });
  });
  // 待ちの後の確かめ直しを外すと、index を保守しない古い計画の書き込みが通る。index の照合がそれを見つけることを確かめる。
  // 欠陥が現れるのは、autocommit の書き込みがシャードで行ロックを待つ経路 (execAuto) である。基準経路だけの実行では、書き込みは
  // Worker の SQLite で実行して取引として確定するので、シャードの行ロックの待ちを通らず、守りを外しても反例にならない
  // (値の作り直しの段 2 の前から、基準経路だけの実行ではこの試験は落ちていた。2026-11-14 に確かめた)。
  it.skipIf(REFERENCE_ONLY)("BUG-3 put back: the index agreement check reports the entry that the stale write did not maintain", async () => {
    const r = await lockWaitAcrossIndex({ noSchemaRecheck: true });
    expect(r.table).toEqual([`${r.A}/1 v=99`]);
    expect([...r.missing, ...r.dangling].length).toBeGreaterThan(0);
  });

  /**
   * BUG-4。
   * 台本: 行 A/1 (s0, v = 7) と B/1 (s1, v = 8)。古い catalog (index なし) の取引 X が両方の v を更新して COMMIT する。
   *   anchor は参加者へ prepare を送り、参加者は版を確かめて intent を置く。その応答が anchor に届く前に、
   *   別の Worker が CREATE INDEX ix ON t(v) を最後まで実行する (全シャードへ適用、backfill、public)。
   *   応答が届き、anchor は自分の prepare を済ませて commit を確定する。
   * 観測: COMMIT は成功する。表は v = 70 と v = 80、__gidx_ix は (7 -> A/1) と (8 -> B/1)。
   *   `WHERE v = 70` と `WHERE v = 80` は 0 行を返す。
   * 原因: (a) anchor の ShardCore.commit は入口 (core.ts:1226) でしか版を確かめず、prepare の応答を待った後の
   *   prepareSync (core.ts:1269) は確かめ直さない。(b) 参加者は intent を置いた後に DDL を適用しても intent を残す。
   *   (c) backfill の読み (db.ts:754) は intent の持ち主に問い合わせ、未決なら押し出して intent を無視する
   *   (settleIntents, core.ts:807-812)。この取引は backfill の読みより後の時刻で確定するが、index を知らない。
   *   「シャードが古い版を拒否する」規則は、拒否の時点より前に受理した取引を止めない。
   */
  it("BUG-4 (fixed): a cross-shard commit in flight across CREATE INDEX stays visible through the index", async () => {
    const { c, db, A, B } = await two();
    await db.query("INSERT INTO t VALUES (?, 1, 7, 0)", [A]);
    await db.query("INSERT INTO t VALUES (?, 1, 8, 0)", [B]);
    const tx = await new Db(c).begin();
    await tx.query("UPDATE t SET v = 70 WHERE tenant_id = ? AND id = 1", [A]);
    await tx.query("UPDATE t SET v = 80 WHERE tenant_id = ? AND id = 1", [B]);
    const ack = hold(c, "reply", (m) => m.method === "prepare");
    const commit = outcome(tx.commit());
    await ack.reached;
    // 修正後は、intent を持つ参加者が DDL の適用を待たせる。応答が届いて取引が決着してから、DDL が進む。
    const ddl = outcome(db.ddl("CREATE UNIQUE INDEX ix ON t(v)"));
    await c.sleep(30);
    ack.release();
    expect(await ddl).toBe("ok");
    const committed = await commit;
    await c.settle();
    // 取引が拒否されるなら表は元のままで、index もそれに合う。受理されるなら index から見えなければならない。
    const want = committed === "ok" ? { r70: [`${A}/1`], r80: [`${B}/1`] } : { r70: [], r80: [] };
    expect({ r70: await byIndex(c, 70), r80: await byIndex(c, 80) }).toEqual(want);
    expect((await indexAgreement(c, "t", "ix")).missing).toEqual([]);
  });

  /**
   * BUG-5。phase 2 (finalize) は COMMIT の応答の後に非同期で送られる。届く前に DROP が適用されると適用できなくなる。
   * 台本: 取引 X が s0 と s1 の両方で、表 t と表 u に 1 行ずつ挿入して COMMIT する (成功が返る)。
   *   anchor は自分の分を適用する。もう一方のシャードへの finalize が届く前に、DROP TABLE t を実行する。finalize が届く。
   * 観測: 参加者の finalize は `no such table: t` で失敗し、同じ取引の u の行も適用されない。
   *   u は DROP していないのに、anchor 側の行だけが見え、参加者側の行は見えない (取引の半分だけが適用された)。
   *   以後、そのシャードの u のその範囲を読む要求は `no such table: t` で失敗し続ける。redrive も失敗し続け、
   *   intent が残るので変更ログの GC も止まる。
   * 原因: ShardCore.finalize (core.ts:1336-1351) は取引の intent をまとめて applyAndLog (core.ts:1124-1131) に渡す。
   *   this.def(table) (core.ts:274-278) が DROP 済みの表で例外を投げ、b.tx が全体を巻き戻す。
   *   ensureSchema (core.ts:284-301) は DROP TABLE を適用するとき、その表の intent を調べない。
   */
  const dropWithPendingFinalize = async () => {
    const { c, db, A, B } = await two();
    await db.ddl(U);
    const release = holdFinalize(c);
    const tx = await new Db(c).begin();
    for (const t of [A, B]) {
      await tx.query("INSERT INTO t VALUES (?, 1, 7, 0)", [t]);
      await tx.query("INSERT INTO u VALUES (?, 1, 7)", [t]);
    }
    await tx.commit(); // ここで利用者には成功が返っている
    await db.ddl("DROP TABLE t");
    release();
    return { c, db, A, B };
  };
  it("BUG-5 (fixed): DROP TABLE does not lose a committed write to another table in the same transaction", async () => {
    const { c, A, B } = await dropWithPendingFinalize();
    const stuck = await stuckWork(c);
    const read = await outcome(new Db(c).query("SELECT count(*) FROM u"));
    expect({ u: await tableRows(c, "u"), read, stuck }).toEqual({ u: [`${A}/1 v=7`, `${B}/1 v=7`].sort(), read: "ok", stuck: [] });
  });
  /**
   * 観測: 同じ名前で表を作り直すと、残っていた intent が新しい表へ適用される。DROP の前に確定した行のうち、
   *   finalize が遅れていたシャードの 1 行だけが新しい表に現れる。
   */
  it("BUG-5b (fixed): a table recreated after DROP TABLE starts empty", async () => {
    const { c, db } = await dropWithPendingFinalize();
    await db.ddl(T);
    await stuckWork(c);
    expect(await tableRows(c)).toEqual([]);
  });
  /**
   * 台本: public な index ix ON t(v) がある。取引 X が s0 と s1 に 2 行ずつ挿入して COMMIT する (成功が返る)。
   *   参加者への finalize が届く前に DROP INDEX ix を実行する。finalize が届く。
   * 観測: 参加者の intent には t の行と __gidx_ix の項目が混ざっている。finalize は `no such table: __gidx_ix` で失敗し、
   *   t の行も適用されない。確定した 4 行のうち参加者側の行が表に現れず、そのシャードの t の読みは失敗し続ける。
   * 原因: BUG-5 と同じ。DROP INDEX は index の表を DROP TABLE するだけである (src/sql/ddl.ts:244)。
   *   backfill が失敗したときの DROP INDEX (db.ts:774) でも同じことが起きる (乱択の uniqueIndex で観測)。
   */
  it("BUG-5c (fixed): DROP INDEX does not lose committed rows of the indexed table", async () => {
    const { c, db, A, B } = await two();
    await db.ddl("CREATE UNIQUE INDEX ix ON t(v)");
    const release = holdFinalize(c);
    const tx = await new Db(c).begin();
    let v = 100;
    for (const t of [A, B]) for (const id of [1, 2]) await tx.query("INSERT INTO t VALUES (?, ?, ?, 0)", [t, id, v++]);
    await tx.commit();
    await db.ddl("DROP INDEX ix");
    release();
    const stuck = await stuckWork(c);
    const read = await outcome(new Db(c).query("SELECT count(*) FROM t"));
    expect({ rows: (await tableRows(c)).length, read, stuck }).toEqual({ rows: 4, read: "ok", stuck: [] });
  });

  /**
   * BUG-6。
   * 台本: 30 個の tenant に 1 行ずつある。CREATE UNIQUE INDEX ix ON t(v) が既存の行を読み始めたところで止め、s0 を分割する。
   * 以前の観測: 分割は通り、DDL も成功して index は public になった。s2 へ移った行の項目が index になかった。
   * いま: index を作っている間は、分割が保守の操作の枠を取れない (specs/m15_maintenance_slot.qnt)。分割は、作り終えてから進む。
   */
  it("BUG-6 (fixed): a split waits while a global index is built, and the index covers the rows after it moves them", async () => {
    const { c, db } = await two();
    for (let t = 1; t <= 30; t++) await db.query("INSERT INTO t VALUES (?, 1, ?, 0)", [t, 100 + t]);
    // 既存の行を読む最初の要求を止める。
    const scan = hold(c, "gate", (m) => m.from === "client" && m.method === "exec" && /FROM "t"\s+ORDER BY/.test((m.req as { sql: string }).sql));
    const ddl = outcome(db.ddl("CREATE UNIQUE INDEX ix ON t(v)"));
    await scan.reached;
    expect(await outcome(split(c, "s0", "s2"))).toMatch(/^split busy: schema busy: CREATE INDEX ix is in progress/);
    scan.release();
    expect(await ddl).toBe("ok");
    expect(await outcome(split(c, "s0", "s2"))).toBe("ok");
    await c.settle();
    const ix = await indexAgreement(c, "t", "ix");
    expect({ state: ix.state, missing: ix.missing, dangling: ix.dangling }).toEqual({ state: "public", missing: [], dangling: [] });
  });
});

describe("a bug in index-routed reads that the same workload found (not specific to DDL)", () => {
  /**
   * BUG-7。index は public で、DDL は動いていない。
   * 台本: tenant P と Q は同じシャード s1 にあり、どちらも v = V の行を持つ。V の index 項目は s0 に載る。
   *   取引 X が Q の行を v = 1 に更新して COMMIT する (成功が返る)。anchor は s0 で、s0 は自分の分
   *   (index 項目 (V -> Q) の削除) を適用する。s1 への finalize はまだ届いていない。
   *   その後で別の Worker が `SELECT ... WHERE v = V` を実行する。
   * 観測: 読み取りは P と Q の 2 行を返す。Q の行は COMMIT の前の値 (v = V) である。X の index の削除は見えていて、
   *   X の行の更新は見えていない。読み取りの開始前に確定した書き込みが見えず、取引の半分だけが見えている。
   * 原因: index の検索は s0 で X の intent を決着させ、shard key の一覧 [P] を返す。Worker は s1 へ文をそのまま
   *   (`WHERE v = ?` だけで) 送り、span には P だけを入れる (src/client/db.ts:208-211 の fallback と
   *   db.ts:149-164 の scanSpans と scan、対象が 1 シャードのときは db.ts:134-136 の shardRead)。
   *   シャードは span に掛かる intent しか決着させない (src/shard/core.ts:738-741 の overlapping) ので、
   *   Q の行の intent は残り、文は適用前の Q の行も拾う。文を一覧の shard key に絞るか、span を表全体にすれば起きない。
   * 既存の history.test.ts は主キーと tenant の読みだけを検査するので、この経路を通らない。
   */
  it("BUG-7 (fixed): a read routed by a global index sees a committed update of a row outside the listed shard keys", async () => {
    const { c, db, A } = await two();
    await db.ddl("CREATE INDEX ix ON t(v)");
    const { routing } = await c.catalog();
    const P = await tenantOn(c, "s1");
    const Q = await tenantOn(c, "s1", 1);
    let V = 100;
    while (ownerOf(routing, encode([encode([V])])) !== "s0") V++;
    await db.query("INSERT INTO t VALUES (?, 1, ?, 0)", [P, V]);
    await db.query("INSERT INTO t VALUES (?, 1, ?, 0)", [Q, V]);
    await c.settle();
    const release = holdFinalize(c);
    const tx = await new Db(c).begin();
    await tx.query("SELECT count(*) FROM t WHERE tenant_id = ?", [A]); // s0 に保護されない span を持たせ、anchor を s0 にする
    await tx.query("UPDATE t SET v = 1 WHERE tenant_id = ? AND id = 1", [Q]);
    await tx.commit();
    const read = await byIndex(c, V);
    release();
    await c.settle();
    expect(read).toEqual([`${P}/1`]);
  });
});

describe("a bug in whole-table reads that the same workload found (not specific to DDL or to indexes)", () => {
  /**
   * BUG-8。index も DDL も要らない。乱択では `WHERE v = ?` の読みが 1 行か 2 行を取りこぼす形で現れた (分割だけを流しても 8 seed 中 4 回)。
   * index を作っている最中は、index がまだ public でないので、この読みは全シャードの走査である。
   * 台本: 30 個の tenant に v = 7 の行が 1 行ずつある。Worker W が範囲表を取る (s0 と s1)。s0 の半分を s2 へ分割し、完了させる。
   *   W が `SELECT ... WHERE v = 7` を実行する。
   * 観測: W は s0 と s1 だけを読み、s2 へ移った行を返さない。誤りも返らないので、W は範囲表を取り直さない。
   * 原因: 全表の span は shard key を持たないので、fence した範囲の検査 (ShardCore.assertOwned の NotOwner) に掛からない。
   *   親が全表の読みを断るのは移動の途中だけで (Migrating)、finishMove の後は自分に残った行を答える。
   *   子は W の範囲表にないので、誰にも読まれない。
   * 修正: 全表の span に、読み手の範囲表で宛先のシャードが持つ範囲 (claim。token の区間) を付ける (db.ts の withClaims)。
   *   親は、その範囲が手放した範囲と重なれば、移動の完了後も NotOwner を返す。
   */
  const staleScatter = async (faults: Faults) => {
    const { c, db, A } = await two(faults);
    for (let t = 1; t <= 30; t++) await db.query("INSERT INTO t VALUES (?, 1, 7, 0)", [t]);
    const stale = new Db(c);
    await stale.query("SELECT 1 FROM t WHERE tenant_id = ?", [A]); // 分割の前の範囲表を持たせる
    await split(c, "s0", "s2");
    const moved = (await rawRows(c, "t")).filter(({ shard }) => shard === "s2").length;
    const seen = (await stale.query("SELECT tenant_id FROM t WHERE v = 7")).rows.length;
    return { moved, seen };
  };
  it("BUG-8 (fixed): a whole-table read planned with the range table from before a split returns the rows that moved", async () => {
    const r = await staleScatter({});
    expect(r.moved).toBeGreaterThan(0);
    expect(r.seen).toBe(30);
  });
  it("BUG-8: a parent that answers whole-table reads after the move hides the moved rows (the bug)", async () => {
    const r = await staleScatter({ staleWideRead: true });
    expect(r.moved).toBeGreaterThan(0);
    expect(r.seen).toBe(30 - r.moved);
  });

  /**
   * 同じ欠陥の、commit の検証での姿。
   * 台本: 取引 X が表全体を数える (s0 と s1 を読む)。s0 の半分を s2 へ分割し、完了させる。別の Worker が s2 へ移った tenant に 1 行足す。
   *   X が、数えた結果を s0 に残った行へ書いて COMMIT する。
   * 観測: COMMIT は成功する。X が読んだ範囲には X の commit より前に確定した挿入があるのに、s0 と s1 の検証はそれを見ない。
   *   同じことを 2 つの取引が互いにすれば、どちらも相手の挿入を見ないまま確定する (write skew)。
   * 修正後は、s0 が X の全表の span を NotOwner で断るので、X は競合になり、範囲表を取り直してやり直す。
   * 2026-11-17 から、断られた確定は、範囲表を取り直し、読んだ範囲をいまの持ち主 (s0 と s2) へ分け直して、やり直す
   * (src/client/db.ts の Txn.rehome)。s2 は、X の T が、範囲を受け持ち始めた時刻より前なので、窓のその部分を前の持ち主 s0 に尋ね
   * (未解決の問題 37 の不変条件 D)、自分の記録を窓の下限から確かめて、自分の記録にある挿入で、競合にする。2026-11-17 に不変条件 D が
   * 入るまでは、s2 は `read too old` で断っていた。
   */
  const staleValidation = async (faults: Faults) => {
    const { c, db } = await two(faults);
    for (let t = 1; t <= 30; t++) await db.query("INSERT INTO t VALUES (?, 1, 7, 0)", [t]);
    const tx = await new Db(c).begin();
    const n = (await tx.query("SELECT count(*) c FROM t")).rows[0]!.c as number;
    await split(c, "s0", "s2");
    const kept = await tenantOn(c, "s0");
    const moved = await tenantOn(c, "s2");
    await new Db(c).query("INSERT INTO t VALUES (?, 2, 7, 0)", [moved]);
    // 基準経路だけの実行では、UPDATE も行を集めて実行するので、古い範囲表の読みが、COMMIT より前に、この文で断られる。
    // この文で `not owner` になるのは、取引が分割をまたげないこと (計画書の未解決の問題 37) と同じ形である。37 を直したら、ここを
    // COMMIT で断られる形に戻せるかを確かめる。
    const update = await outcome(tx.query("UPDATE t SET n = ? WHERE tenant_id = ? AND id = 1", [n, kept]));
    return { n, inRange: kept <= 30 && moved <= 30, commit: update === "ok" ? await outcome(tx.commit()) : update };
  };
  it("BUG-8b (fixed): a transaction that read the whole table before a split cannot commit against the parent alone", async () => {
    const r = await staleValidation({});
    expect({ n: r.n, inRange: r.inRange }).toEqual({ n: 30, inRange: true });
    expect(r.commit).toMatch(/^conflict: span changed after T$/);
  });
  it("BUG-8b: without the check, the commit validates only the rows the parent kept (the bug)", async () => {
    const r = await staleValidation({ staleWideRead: true });
    expect({ n: r.n, inRange: r.inRange, commit: r.commit }).toEqual({ n: 30, inRange: true, commit: "ok" });
  });
});

// ---- 検査が失敗し得ることの確認 ----

/** シャードの private な実装を差し替える。欠陥の注入にだけ使う。 */
type Inner = { prepared(req: { epoch: number }): Promise<{ ok: boolean }>; syncSchema(req: { schema: number }): Promise<{ moving: boolean }> };
const inner = (core: ShardCore) => core as unknown as Inner;

describe("the simulator is deterministic for this workload", () => {
  // 失敗した seed を再現できるのは、同じ seed が同じ実行になるからである。分割も、DDL も、応答の遅れも、seed から決まる。
  it("the same scenario and seed give the same run, alone or next to another run", async () => {
    const unique = CASES.uniqueIndex.s;
    const a = await runScenario(1, unique);
    const [b, other] = await Promise.all([runScenario(1, unique), runScenario(2, unique)]);
    expect(b.fingerprint).toBe(a.fingerprint);
    expect(other.fingerprint).not.toBe(a.fingerprint);
    const splits = CASES.splitAndDdl.s;
    expect((await runScenario(1, splits)).fingerprint).toBe((await runScenario(1, splits)).fingerprint);
  }, 120_000);
});

describe("the checks are not vacuous", () => {
  const detects = async (s: Scenario, hit: (r: Report) => boolean, seeds = [201, 202, 203, 204, 205, 206]) => {
    for (const seed of seeds) if (hit(await runScenario(seed, s))) return true;
    return false;
  };

  it("history check: detects a reader that passes pending intents", async () => {
    const s: Scenario = { ...CASES.addColumn.s, faults: { readerTimeoutPass: true } };
    expect(await detects(s, (r) => r.history.length > 0)).toBe(true);
  }, 120_000);

  it("lost-write check: detects a DDL that returns before every shard applied it", async () => {
    // specs/m11_schema_change.qnt の red_noSync、M21 の m21_red_drop_missing_ack に当たる。migration.test.ts の「DROP and CREATE」の
    // 消失と同じ欠陥である。段 3 から、DROP は全シャードの prepared の ok を待ってから commit するので、どのシャードも prepare を適用せずに
    // ok と答え、確定の後の適用もしないようにする (段 3 より前は、確定の後の syncSchema を空にして戻していた)。1 つのシャードだけを
    // 待たない欠陥のスイッチ commitWithoutAcks では、この作業負荷は 60 seed で 1 度も当たらなかった (2026-11-16)。その欠陥は、
    // test/m21-two-phase.test.ts の場面が決まった順で再生する。
    const s: Scenario = {
      ...CASES.dropAndRecreateTable.s,
      slowPhase2: false,
      inject: (c) => {
        for (const core of c.cores.values()) {
          inner(core).prepared = async () => ({ ok: true });
          inner(core).syncSchema = async () => ({ moving: false });
        }
      },
    };
    // 当たるかどうかは実行の間合いで変わる。seed を多めに取る。
    expect(await detects(s, (r) => r.side.lost.length > 0, [201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 211, 212])).toBe(true);
  }, 120_000);

  it("index agreement: reports a missing entry, a dangling entry, a wrong index read and a leftover table", async () => {
    const { c, db, A, B } = await two();
    await db.query("INSERT INTO t VALUES (?, 1, 7, 0)", [A]);
    await db.query("INSERT INTO t VALUES (?, 1, 8, 0)", [B]);
    await db.ddl("CREATE UNIQUE INDEX ix ON t(v)");
    const clean = await indexAgreement(c, "t", "ix");
    expect(clean).toEqual({ state: "public", unique: true, missing: [], dangling: [], wrongRead: [], leftover: [] });
    const { routing } = await c.catalog();
    const home = (v: number) => c.backends.get(ownerOf(routing, encode([encode([v])])))!;
    home(7).exec(`DELETE FROM "__gidx_ix" WHERE k = '[7]'`);
    home(5).exec(`INSERT INTO "__gidx_ix"(k, pk, sk) VALUES ('[5]', '[9,9]', '[9]')`);
    const broken = await indexAgreement(c, "t", "ix");
    expect(broken.missing).toEqual([`[7] -> [${A},1]`]);
    expect(broken.dangling).toEqual([`[5] -> [9,9]`]);
    // index の列で引く読みは index を使わず、全シャードの表を条件で読む。index が壊れていても、読みの結果は変わらない。
    expect(broken.wrongRead).toEqual([]);
    // catalog から index を消しても、シャードに表が残っていれば報告する。
    await c.applyDdl("DROP INDEX ix");
    expect((await indexAgreement(c, "t", "ix")).leftover).toEqual(["s0", "s1"]);
    await touchAll(c);
    expect((await indexAgreement(c, "t", "ix")).leftover).toEqual([]);
  });

  it("duplicates, misplaced rows and the ADD COLUMN check report corrupted rows", async () => {
    const c = new SimCluster({ shards: 2 });
    const db = new Db(c);
    await db.ddl(ACCT);
    const A = await tenantOn(c, "s0");
    const B = await tenantOn(c, "s1");
    await db.query("INSERT INTO acct(tenant_id, id, v, n) VALUES (?, 1, 7, 10)", [A]);
    await db.query("INSERT INTO acct(tenant_id, id, v, n) VALUES (?, 1, 8, 20)", [B]);
    await db.query("ALTER TABLE acct ADD COLUMN extra INTEGER DEFAULT 5");
    expect([await duplicates(c), await misplacedRows(c), await extraViolations(c)]).toEqual([[], [], []]);
    c.backends.get("s1")!.exec(`UPDATE acct SET v = 7, extra = 77`);
    c.backends.get("s1")!.exec(`INSERT INTO acct(tenant_id, id, v, n) VALUES (?, 2, 9, 30)`, A);
    expect(await duplicates(c)).toEqual([`v=7: ${A}/1,${B}/1`]);
    expect(await misplacedRows(c)).toEqual([`${A}/2 on s1`]);
    expect(await extraViolations(c)).toEqual([`${B}/1 extra=77 n=20`]);
  });

  it("side images check: detects an intent made under the old table definition that is applied to the recreated table", async () => {
    // 表定義の版を適用する前に intent を決着させる守りを外す。古い表定義の行イメージが、作り直した表に入る。
    // 行イメージが列名を持つ間は、値は正しい列に入るので、ほかの検査には掛からないことがある (確定の応答が DROP の後なら、
    // resurrected にも掛からない)。gen の既定値で見分ける検査だけが、いつも気付く。
    const s: Scenario = { ...CASES.recreateReordered.s, faults: { ddlIgnoresIntents: true } };
    expect(await detects(s, (r) => r.side.stale.length > 0)).toBe(true);
  }, 120_000);

  it("side images: reports a row made under the old table definition, and a row whose values sit in the wrong columns", async () => {
    const c = new SimCluster({ shards: 1 });
    const db = new Db(c);
    await db.ddl(SIDE_REORDERED());
    await db.query("INSERT INTO side(tenant_id, id, n) VALUES (3, 1, 500)");
    const attempted = new Set(["3/1/500", "4/2/600", "5/3/700"]);
    expect(await sideImages(c, attempted, 2)).toEqual({ stale: [], mangled: [] });
    // 古い表定義 (gen の既定値が 1) で作った行イメージが、列名で入った行。値は正しい列にある。
    c.backends.get("s0")!.exec("INSERT INTO side(tenant_id, id, n, gen) VALUES (4, 2, 600, 1)");
    expect(await sideImages(c, attempted, 2)).toEqual({ stale: ["4/2 n=600 gen=1"], mangled: [] });
    // 古い列の順序 (tenant_id, id, n, gen) の値を、新しい列の順序 (gen, n, id, tenant_id) に位置で入れた行。値が別の列に入る。
    c.backends.get("s0")!.exec("INSERT INTO side VALUES (5, 3, 700, 1)");
    expect(await sideImages(c, attempted, 2)).toEqual({ stale: ["1/700 n=3 gen=5", "4/2 n=600 gen=1"], mangled: ["1/700 n=3 gen=5"] });
  });

  it("schema check: shards lag behind a version that was only recorded, and converge once a current request reaches them", async () => {
    // Meta に版を記録するだけで、シャードへは押し出さない。期限切れで取り消された index の版が、こうなる。乱択の検査は touchAll の後で比べる。
    const { c } = await two();
    await c.applyDdl("CREATE TABLE lagging(id INTEGER PRIMARY KEY)");
    const lagging = await schemaVersions(c);
    // シャードは prepare までを適用している。表定義の epoch は commit でだけ進むので、シャードの epoch は、まだ前の commit のものである。
    expect(Object.values(lagging.shards).every((v) => v < lagging.meta)).toBe(true);
    await touchAll(c);
    const done = await schemaVersions(c);
    expect(Object.values(done.shards).every((v) => v === done.meta)).toBe(true);
    expect(shardsOf((await c.catalog()).routing)).toEqual(Object.keys(done.shards));
  });

  it("index-read check: flags a read that misses a row or returns an extra one, and accepts the correct one", () => {
    const base = { readOnly: false, reads: [], vreads: [] };
    const h: Rec[] = [
      { ...base, name: "r0", ts: 5, readOnly: true, writes: [], wv: [], vreads: [{ v: 5, keys: ["9/9"] }] },
      { ...base, name: "w1", ts: 10, writes: [{ key: "1/1", value: 1 }], wv: [5] },
      { ...base, name: "w2", ts: 20, writes: [{ key: "2/1", value: 2 }], wv: [5] },
      { ...base, name: "r1", ts: 15, readOnly: true, writes: [], wv: [], vreads: [{ v: 5, keys: ["1/1"] }] },
      { ...base, name: "r2", ts: 25, readOnly: true, writes: [], wv: [], vreads: [{ v: 5, keys: ["1/1"] }] },
    ];
    expect(checkIndexReads(h, new Map())).toEqual({
      missing: [`r2 at 25: WHERE v = 5 returned ["1/1"], expected ["1/1","2/1"]`],
      extra: [`r0 at 5: WHERE v = 5 returned ["9/9"], expected []`],
    });
  });
});

// ---- 7 と 7b. 移動の前に T を決めた読みが、移動と表定義の変更の後に届く (生成器 7。test/ddl-old-reads.ts) ----
//
// 7: 前の持ち主が、渡した行を古い読みのために持ち続けると、M21 の排他が終わった後 (move-end の後) の ADD COLUMN が、その行に当たる。
// 7b: docs/design-refresh-across-move.md の「乱択の検査に足す生成器」の 7。前の持ち主が残した行 (と残した版) は、表定義の変更の前の形の
// ままかもしれない (M23j)。RENAME TO の後の名前の読みは、T の時点の行を全部返し、作り直した表の読みは、前の表の行を 1 つも返さない。
// 行を 1 つのシャードの範囲にだけ入れる実行 (確定を持たないシャードは、表定義の変更の床を置かない) も混ぜる。
// 古い読みの答えを、T の時点の表と比べる。読みは、答えたなら正しくなければならず、断るなら、範囲の床か表定義の変更の床の誤りである。
//
// 表ごとの epoch (5808b08) からは、t の DDL は、o だけを読んだ取引を古くしない。読み手の最初の文が DDL の前のスナップショットで答えれば、
// 取引はそのスナップショットのまま続き、RENAME TO の後の名前 u を知らない (`no such table: u`。docs/sql-language.md の「取引の中の DDL」)。
// 取引のスナップショットに u がなく、o の DDL のない実行でだけ、その誤りを受け入れる (kept its snapshot)。
// 5808b08 の生成器は、T を決めた後にいつも移動し、範囲の床が T を断ったので、seed 1 から 600 のどの実行も、決めた T のまま答えず、
// DDL の後の計画の読みを DDL の前の T で決める表の床 (M23j の m23j_exact_*) に届かなかった。いまの生成器は、T の後に移動しない実行、
// 読み手の最初の文を o の DDL で DDL の後の表定義へ移す実行、その後に o を書いて T を進めさせない実行 (pinned) を混ぜる
// (test/ddl-old-reads.ts の「読み手の形」)。pinned の読みは、表の床だけで決まるので、答えか断りかを厳密に比べる。
// 最後の試験が、既定の seed で、決めた T のまま答えた実行、表の床が断った実行、T の後に移動した実行が、どの種類にもあることを確かめる。
const oldReadKinds = ["add column", "rename", "recreate"] as const;
const oldReadSeeds = Array.from({ length: 32 }, (_v, i) => i + 1);
const oldReadRuns = new Map<string, Promise<OldReadRun>>();
const oldRead = (kind: OldReadDdl, seed: number) => {
  const k = `${kind}/${seed}`;
  if (!oldReadRuns.has(k)) oldReadRuns.set(k, oldReadAfterDdl(seed, { kind }));
  return oldReadRuns.get(k)!;
};
for (const kind of oldReadKinds) {
  const title = kind === "add column"
    ? "7. A read whose T was picked before a move, answered after the move and an ADD COLUMN"
    : `7b. A read whose T was picked before a move, answered after the move and ${kind === "rename" ? "a RENAME TO" : "a table re-created"} (generator 7)`;
  describe(title, () => {
    for (const seed of seedsOr(oldReadSeeds)) {
      it(`answers the table at its T or refuses (seed ${seed})`, async () => {
        const r = await oldRead(kind, seed);
        expect(r.wrong, r.shape).toEqual([]);
      });
    }
    it("answers at the T picked before the DDL, has the table's floor refuse it, and still moves ranges after T", async () => {
      const all = await Promise.all(oldReadSeeds.map((seed) => oldRead(kind, seed)));
      const count = (f: (r: OldReadRun) => boolean) => all.filter(f).length;
      const outcomes: Record<string, number> = {};
      for (const r of all) outcomes[r.outcome] = (outcomes[r.outcome] ?? 0) + 1;
      console.info(
        `generator 7, ${kind}: ${JSON.stringify(outcomes)}; planned after the DDL and sent at the old T ${count((r) => r.plannedAfterDdl)}, ` +
          `moved after T ${count((r) => !r.counts.quiet)}, rebased at T ${count((r) => r.counts.rebased)}, pinned ${count((r) => r.counts.pinned)}, ` +
          `refused by the table's floor ${count((r) => r.counts.floorRefused)} (of which, waiting for invariant E ${count((r) => r.counts.awaitsE)})`,
      );
      expect({
        ownT: count((r) => r.outcome === "answered at its T") > 0,
        floorRefused: count((r) => r.counts.floorRefused) > 0,
        movedAfterT: count((r) => !r.counts.quiet) > 0,
        kept: kind !== "rename" || count((r) => r.outcome.startsWith("kept its snapshot")) > 0,
      }).toEqual({ ownT: true, floorRefused: true, movedAfterT: true, kept: true });
    });
  });
}

// ---- 8. 表の作り直しと、範囲の分割 (生成器 6。test/rebuild-across-split.ts) ----
//
// 作り直す取引の、写す文が古い表を読んだ後、DROP の前に、読んだ範囲を分割する。別の接続は、分割の前か後に古い表へ書くか、書かない。
// DROP は、書き込みがあれば断られ (古い表に書き込みが残る)、なければ通らなければならない。foundation-4 (517b674) のコードは、書き込みの
// ない DROP も、写した区切りの確定の検証と DROP の前の確かめを、読んだときのシャードへ送るので断る (未解決の問題 37、M23i の
// m23i_red_no_rehome。test/open/rebuild-across-split.test.ts)。既定の実行は、その断りを数えて許し、最後の試験が、断りがまだ起きることを
// 確かめる (起きなくなったら、直ったので、許すのをやめる)。OPEN=1 では許さない。
describe("8. A table rebuilt in a transaction while the range its copy read splits (generator 6)", () => {
  const OPEN = Boolean(process.env.OPEN);
  const defaults = Array.from({ length: 16 }, (_v, i) => i + 1);
  const runs = new Map<number, Promise<RebuildRun>>();
  const once = (seed: number) => {
    if (!runs.has(seed)) runs.set(seed, rebuildAcrossSplit(seed, { strict: OPEN }));
    return runs.get(seed)!;
  };
  for (const seed of seedsOr(defaults)) {
    it(`refuses the DROP after another connection wrote the old table, and keeps the write (seed ${seed})`, async () => {
      const r = await once(seed);
      expect(r.wrong, r.shape).toEqual([]);
    });
  }
  it("moves the range the copy read before the DROP, with and without writes, and still meets the known refusal", async () => {
    const all = await Promise.all(defaults.map(once));
    const count = (f: (r: RebuildRun) => boolean) => all.filter(f).length;
    const wrote = (r: RebuildRun) => r.writes.before + r.writes.after > 0;
    console.info(
      `generator 6: ${count((r) => r.moved)} of ${all.length} runs moved the copied range; with writes ${count((r) => r.moved && wrote(r))} ` +
        `(refused ${count((r) => r.moved && wrote(r) && r.drop !== "ok")}), without writes ${count((r) => r.moved && !wrote(r))} ` +
        `(passed ${count((r) => r.moved && !wrote(r) && r.drop === "ok")}, refused ${count((r) => r.refusedWithoutWrites)}); ` +
        `DROP: ${JSON.stringify(Object.fromEntries([...new Set(all.map((r) => r.drop.replace(/\d+/g, "#").slice(0, 50)))].map((k) => [k, all.filter((r) => r.drop.replace(/\d+/g, "#").slice(0, 50) === k).length])))}`,
    );
    expect({ moved: count((r) => r.moved && wrote(r)) > 0, quiet: count((r) => r.moved && !wrote(r)) > 0 }).toEqual({ moved: true, quiet: true });
    if (!OPEN) expect(count((r) => r.refusedWithoutWrites), "the known refusal (test/open/rebuild-across-split.test.ts) no longer happens; stop tolerating it").toBeGreaterThan(0);
  });
});

// ---- 9. 主キーで読んでから書く取引と、同じ表の index の DDL と ADD COLUMN (生成器 9。test/ddl-lock-holders.ts) ----
//
// BEGIN IMMEDIATE と素の BEGIN の取引が、主キーで読んでから書く。DDL を始める前にロックを取った取引 (holder)、全シャードが prepare を
// 適用した後に始めた取引 (late)、DDL の前に読んで後で書く取引 (reader。半分は 5 秒の期限の後まで取引を開けておく) を混ぜ、一意でない
// CREATE INDEX、DROP INDEX、CREATE UNIQUE INDEX (build と trial)、ADD COLUMN を同じ表へ出す。同じ台本を、1 シャードと 2 シャード、通常の
// 経路と基準経路で流し、SQLite の答え (M24 の asSqlite と holderSurvives、M24c の lockSafe) と比べ、4 つの実行の間でも比べる。不変条件 16
// (DDL が待つ表の集合と、ロックを与える 1 つの判断) は、シャードの状態でも直に確かめる。答えの決め方は test/ddl-lock-holders.ts の初めに
// 書いた。2026-11-17 までは、既知の欠陥 3 つ (D1、D2、D3) の印のある違反を伏せていた。直ったので、伏せるものはない。
describe("9. Transactions that read by primary key and then write, against index DDLs and ADD COLUMN on their table (generator 9, M24 asSqlite and holderSurvives, M24c lockSafe)", () => {
  const defaults = Array.from({ length: 96 }, (_v, i) => i + 1);
  const runs = new Map<number, Promise<SeedReport>>();
  const once = (seed: number) => {
    if (!runs.has(seed)) runs.set(seed, lockHoldersSeed(seed));
    return runs.get(seed)!;
  };
  for (const seed of seedsOr(defaults)) {
    it(`answers as SQLite does, on one shard and two, on the default path and the reference path (seed ${seed})`, async () => {
      const r = await once(seed);
      const txns = r.script.txns.map((t) => `${t.name} ${t.role} ${t.immediate ? "BEGIN IMMEDIATE" : "BEGIN"}${t.readOnlyBefore ? " reads first" : ""} ends at ${t.endAt}`).join(", ");
      expect(r.findings.map((f) => `${f.kind}: ${f.detail}`), `${r.script.ddl}: ${txns}`).toEqual([]);
    });
  }
  it("mixes the roles and DDLs, waits for holders and is busy at 5 s, and makes newcomers wait behind the DDL", async () => {
    const all = await Promise.all(defaults.map(once));
    const flat = all.flatMap((r) => r.runs);
    const outcomeOf = (x: LockRun, name: string) => x.txns.find((o) => o.name === name)!;
    const holderEnds = (x: LockRun) => x.script.txns.filter((t) => t.role === "holder").map((t) => outcomeOf(x, t.name).endSentAt ?? 0);
    /** DDL が終わった時刻 (commit を記録した時刻。確定しなければ、DDL の文が返った時刻)。 */
    const closedAt = (x: LockRun) => x.committedAt ?? x.ddlMs;
    /** DDL を始めた後に最初のロックを求めた取引の文が、DDL が終わるまで待った。 */
    const waitedBehind = (x: LockRun, roles: string[]) => x.script.txns.some((t) => roles.includes(t.role)
      && outcomeOf(x, t.name).stmts.some((s) => s.sentAt >= 100 && s.sentAt < closedAt(x) - 50 && s.at >= closedAt(x)));
    const coverage = {
      busyAt5s: flat.filter((x) => classOf(x.ddl) === "busy" && holderEnds(x).some((e) => e > 5_000)).length,
      waitedForHolder: flat.filter((x) => classOf(x.ddl) === "ok" && holderEnds(x).some((e) => e > 0 && x.ddlMs >= e)).length,
      retriedAfterHolderWound: flat.filter((x) => x.wounds > 0 && x.woundsAfterSignal === 0 && classOf(x.ddl) === "ok").length,
      lateDuringTheChange: flat.filter((x) => x.signalAt !== null && x.script.txns.some((t) => t.role === "late" && outcomeOf(x, t.name).startedAt < x.ddlMs)).length,
      deferredBusyAfterTheChange: flat.filter((x) => x.script.txns.some((t) => !t.immediate && t.role !== "holder" && outcomeOf(x, t.name).stmts.some((s) => classOf(s.outcome) === "busy"))).length,
      // D3 の形: holder が DDL を待たせている間に reader が書こうとして、DDL の後ろで待つ。その reader が期限の後まで取引を開けておく台本。
      readerWaitedBehindTheDdl: flat.filter((x) => holderEnds(x).some((e) => e > 0) && waitedBehind(x, ["reader"])).length,
      readerOpenPastTheDeadline: flat.filter((x) => holderEnds(x).some((e) => e > 0) && x.script.txns.some((t) => t.role === "reader" && t.endAt > 5_000)).length,
      // D1 の形: 全シャードが prepare を適用した後に始めた BEGIN IMMEDIATE の取引が、DDL の後ろで待って、確定する。
      lateImmediateWaitedBehindTheDdl: flat.filter((x) => x.script.txns.some((t) => t.role === "late" && t.immediate && outcomeOf(x, t.name).committed) && waitedBehind(x, ["late"])).length,
      // D2 の形: 一意でない CREATE INDEX か DROP INDEX が、holder を待って確定する。
      plainIndexDdlWaited: flat.filter((x) => /index$/.test(x.script.ddl) && !/unique/.test(x.script.ddl) && classOf(x.ddl) === "ok" && holderEnds(x).some((e) => e > 300 && x.ddlMs >= e)).length,
    };
    const kinds = new Set(all.map((r) => r.script.ddl));
    console.info(`generator 9: ${flat.length} runs; ${JSON.stringify(coverage)}`);
    expect({ kinds: kinds.size, ...Object.fromEntries(Object.entries(coverage).map(([k, n]) => [k, n > 0])) }).toEqual({
      kinds: 6, busyAt5s: true, waitedForHolder: true, retriedAfterHolderWound: true, lateDuringTheChange: true, deferredBusyAfterTheChange: true,
      readerWaitedBehindTheDdl: true, readerOpenPastTheDeadline: true, lateImmediateWaitedBehindTheDdl: true, plainIndexDdlWaited: true,
    });
  });
});
