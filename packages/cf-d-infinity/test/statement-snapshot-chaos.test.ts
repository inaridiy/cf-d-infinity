// 文のスナップショットの規則 (docs/design-refresh-across-move.md の不変条件 A、モデル M23f) の乱択の検査。
//
// 1 つの文の試み (Attempt) が生きている間に取引の範囲表が取り替わり、その後に全表の要求を送る形を乱択で作る。
//   - claimAtSend         全表の読みの途中で T を進める refresh が範囲表を取り替え、送り直す要求が古い宛先に狭い claim を送る
//                         (動いた行が落ち、件数や和が直列実行と食い違う)。
//   - recheckResendsOnly  計画の途中で副問い合わせを読む INSERT (ctx.read) が範囲の移動で範囲表を取り替えた後、RETURNING の
//                         全表の読み (wasmWrite の collect) が最初の送信をそのまま送り、動いた行を落とす (overlapStatements は使わない)。
//   - keepAnswersOnReplan 予算超過や範囲表の取り替えで計画し直した全表の読みが、前の試みの答えを残して新しい試みの答えと混ぜる
//                         (集約では動いた行を二重に数え、行を集める読みでは SELECT が UNIQUE 制約違反で失敗する)。
//
// 判定は意味的な性質だけで行う (直列化可能性 checkHistory、SELECT や一意主キー INSERT が UNIQUE で失敗しないこと、
// not owner / migrating が利用者に返らないこと)。区間の検査 (test/setup.ts の checkTiling) にも依存せず、
// 意味的な判定だけで欠陥を捕まえることを確かめる。
// 省いた形はない (未解決の問題による伏せはない)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { readEpochs } from "../src/meta";
import { planSplit, shardsOf } from "../src/routing";
import { SqlError } from "../src/types";
import { checkHistory, internalError, type Read, type TxRecord } from "./history";
import { expectQuiescent } from "./invariants";
import { prng, seedsOr, SimCluster, USERS } from "./sim";

const TENANTS = 12;
const IDS = 2;
const NOTES_DDL = "CREATE TABLE notes(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, n INTEGER NOT NULL, PRIMARY KEY(tenant_id, id))";
const TAGS_DDL = "CREATE TABLE tags(tenant_id INTEGER PRIMARY KEY)";

export interface SnapshotChaosResult {
  c: SimCluster;
  history: TxRecord[];
  violations: ReturnType<typeof checkHistory>;
  /** 意味的な失敗 (SELECT の UNIQUE 違反、利用者に返った not owner / migrating、予期しない内部エラー)。 */
  semanticErrors: string[];
  splits: number;
  wideReads: number;
  returningSubqueries: number;
}

export async function runSnapshotChaos(seed: number): Promise<SnapshotChaosResult> {
  const rnd = prng(seed);
  const rNet = prng(seed ^ 0x243f6a88);
  const rMove = prng(seed ^ 0x85a308d3);
  const initialShards = seed % 2 === 1 ? 1 : 2;
  const skew = new Map<string, number>();
  const c = new SimCluster({
    shards: initialShards,
    seed,
    skewMs: (id) => {
      if (!skew.has(id)) skew.set(id, Math.floor(rnd() * 15));
      return skew.get(id)!;
    },
  });
  c.net.jitter = () => (rNet() < 0.5 ? 0 : rNet() * 3);

  const admin = c.client();
  await admin.ddl(USERS);
  await admin.ddl(NOTES_DDL);
  await admin.ddl(TAGS_DDL);

  const initial = new Map<string, number>();
  const padOf = (t: number) => (t === 1 || t === 2 ? "x".repeat(900) : "");
  // 初期行を入れておく。tenant 1, 2 は大きい行にし、予算付きの全表読みが 2 回目の送信を起こしやすくする。
  for (let t = 1; t <= TENANTS; t++) {
    const v = t * 10 + 1;
    await admin.query("INSERT INTO users(tenant_id, id, n, name) VALUES (?, 1, ?, ?)", [BigInt(t), BigInt(v), padOf(t)]);
    initial.set(`${t}/1`, v);
  }
  await admin.query(`INSERT INTO tags VALUES ${Array.from({ length: TENANTS }, (_v, i) => `(${i + 1})`).join(", ")}`);

  // Worker の exec と refresh の要求と応答を乱択で遅らせ、文の途中で分割や refresh の範囲表取り替えが起きやすくする。
  c.net.gate = (m) => {
    if (m.from === "client" && (m.method === "exec" || m.method === "refresh") && rNet() < 0.35) {
      return c.sleep(5 + rNet() * 40);
    }
    return undefined;
  };
  c.net.reply = (m) => {
    if (m.from === "client" && m.method === "exec" && rNet() < 0.25) {
      return c.sleep(5 + rNet() * 40);
    }
    return undefined;
  };

  const history: TxRecord[] = [];
  const semanticErrors: string[] = [];
  let seq = 0;
  let noteSeq = 0;
  let wideReads = 0;
  let returningSubqueries = 0;

  const pick = (n: number) => 1 + Math.floor(rnd() * n);
  const key = () => ({ t: pick(TENANTS), i: pick(IDS) });
  const kStr = (x: { t: number; i: number }) => `${x.t}/${x.i}`;

  let stop = false;
  let splits = 0;
  const maxSplits = 6;
  const mover = (async () => {
    let next = initialShards;
    while (!stop && splits < maxSplits) {
      await c.sleep(15 + rMove() * 45);
      if (stop) break;
      const { routing } = await c.catalog();
      const owners = shardsOf(routing);
      const parent = owners[Math.floor(rMove() * owners.length)]!;
      const range = planSplit(routing, parent);
      if (!range) continue;
      const child = `s${next++}`;
      try {
        await split(c, parent, child, { range });
        splits++;
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        if (!/split busy:|schema busy:|already handing|still receiving|unfinished move|already owns|fenced|dropped/.test(msg)) {
          semanticErrors.push(`split failed unexpectedly: ${msg.slice(0, 160)}`);
        }
      }
    }
  })();

  const checkErr = (where: string, e: unknown, allowUnique: boolean) => {
    const msg = e instanceof Error ? e.message : String(e);
    if (internalError(msg)) {
      semanticErrors.push(`${where} internal error: ${msg.slice(0, 160)}`);
      return;
    }
    if (/not owner(?!: stale schema)|(^|: )migrating/.test(msg)) {
      semanticErrors.push(`${where} route refusal reached user: ${msg.slice(0, 160)}`);
      return;
    }
    if (e instanceof SqlError && /UNIQUE/.test(msg)) {
      if (!allowUnique) semanticErrors.push(`${where} unexpected UNIQUE error: ${msg.slice(0, 160)}`);
      return;
    }
    if (/^(conflict|read too old)/.test(msg) || /fenced|rpc dropped/.test(msg)) return;
    semanticErrors.push(`${where} unexpected error: ${msg.slice(0, 160)}`);
  };

  const oneTxn = async () => {
    const name = `tx${++seq}`;
    const useBudget = rnd() < 0.5;
    const db = useBudget ? new Db(c, { limits: { bytes: 12_000 } }) : c.client();
    const tx = await db.begin();
    const reads: Read[] = [];
    const writes: TxRecord["writes"] = [];
    const kind = rnd();
    const v = seq * 10 + 3;

    try {
      if (kind < 0.38) {
        // 先に 1 行読んで T と範囲表を固定し、待ってから全表を読む (claimAtSend と keepAnswersOnReplan の形)。
        const first = key();
        const r0 = await tx.query("SELECT n FROM users WHERE tenant_id = ? AND id = ?", [BigInt(first.t), BigInt(first.i)]);
        reads.push({ key: kStr(first), value: (r0.rows[0]?.n as number | undefined) ?? null });
        await c.sleep(rnd() * 30);
        const shape = rnd();
        wideReads++;
        if (shape < 0.4) {
          const r = await tx.query("SELECT count(*) c, coalesce(sum(n), 0) s FROM users");
          reads.push({ all: "agg", value: { count: Number(r.rows[0]!.c), sum: Number(r.rows[0]!.s) } });
        } else if (shape < 0.75) {
          const r = await tx.query("SELECT tenant_id, id, n, name FROM users WHERE n > ? ORDER BY tenant_id, id", [0n]);
          reads.push({ all: "rows", value: r.rows.map((x) => [Number(x.tenant_id), Number(x.id), Number(x.n)]) });
        } else {
          const r = await tx.query(
            "SELECT count(*) c, coalesce(sum(u.n), 0) s FROM users u JOIN tags g ON g.tenant_id = u.tenant_id WHERE u.n > ?",
            [0n],
          );
          reads.push({ all: "agg", value: { count: Number(r.rows[0]!.c), sum: Number(r.rows[0]!.s) } });
        }
        if (rnd() < 0.25) {
          const w = key();
          await tx.query("DELETE FROM users WHERE tenant_id = ? AND id = ?", [BigInt(w.t), BigInt(w.i)]);
          await tx.query("INSERT INTO users(tenant_id, id, n, name) VALUES (?, ?, ?, ?)", [BigInt(w.t), BigInt(w.i), BigInt(v), padOf(w.t)]);
          writes.push({ key: kStr(w), value: v });
        }
      } else if (kind < 0.72) {
        // 計画の途中で副問い合わせを読み (ctx.read)、続いて RETURNING の副問い合わせが全表を読む INSERT (recheckResendsOnly の形)。
        // notes は users と別の表で、主キー (tenant_id, noteId) は一意なので、UNIQUE 違反は本来起きない。
        if (rnd() < 0.6) {
          const first = key();
          const r0 = await tx.query("SELECT n FROM users WHERE tenant_id = ? AND id = ?", [BigInt(first.t), BigInt(first.i)]);
          reads.push({ key: kStr(first), value: (r0.rows[0]?.n as number | undefined) ?? null });
        }
        await c.sleep(rnd() * 30);
        const nt = pick(TENANTS);
        const nid = ++noteSeq;
        returningSubqueries++;
        const r = await tx.query(
          "INSERT INTO notes(tenant_id, id, n) VALUES (?, ?, (SELECT ? + 0 * count(*) FROM users)) " +
            "RETURNING (SELECT count(*) FROM users) AS c, (SELECT coalesce(sum(n), 0) FROM users) AS s",
          [BigInt(nt), BigInt(nid), BigInt(v)],
        );
        reads.push({ all: "agg", value: { count: Number(r.rows[0]!.c), sum: Number(r.rows[0]!.s) } });
      } else {
        // 並行する書き手。シャードの時計と行を進め、読み手に moved at (refresh) を起こさせる。
        const w = key();
        const r0 = await tx.query("SELECT n FROM users WHERE tenant_id = ? AND id = ?", [BigInt(w.t), BigInt(w.i)]);
        reads.push({ key: kStr(w), value: (r0.rows[0]?.n as number | undefined) ?? null });
        await tx.query("DELETE FROM users WHERE tenant_id = ? AND id = ?", [BigInt(w.t), BigInt(w.i)]);
        await tx.query("INSERT INTO users(tenant_id, id, n, name) VALUES (?, ?, ?, ?)", [BigInt(w.t), BigInt(w.i), BigInt(v), padOf(w.t)]);
        writes.push({ key: kStr(w), value: v });
      }

      await tx.commit();
      // users に書いていなければ、users の読みは取引の T で成立する (notes への書き込みの検証も T..commitTs の users 不変を確かめる)。
      const ts = writes.length > 0 ? tx.commitTs! : tx.T;
      if (ts !== undefined) {
        history.push({ name, ts, readOnly: writes.length === 0, reads, writes });
      }
    } catch (e) {
      await tx.unlockAll().catch(() => undefined);
      // SELECT と一意主キーの notes INSERT は UNIQUE で失敗してはならない。users への INSERT を含む場合だけ UNIQUE を許す。
      checkErr(name, e, kind >= 0.72 || (kind < 0.38 && writes.length > 0));
    }
  };

  const client = async () => {
    for (let i = 0; i < 14; i++) {
      await oneTxn();
    }
  };

  await Promise.all(Array.from({ length: 4 }, client));
  stop = true;
  await mover;
  // 開いている移動があれば閉じるのを待つ。
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
  await c.settle();

  // 最後の全表読みを履歴に足し、失われた書き込みがないことも確かめる。
  const finalRows = (await c.client().query("SELECT tenant_id, id, n FROM users ORDER BY tenant_id, id")).rows;
  history.push({
    name: "final",
    ts: Number.MAX_SAFE_INTEGER,
    readOnly: true,
    reads: [{ all: "rows", value: finalRows.map((r) => [Number(r.tenant_id), Number(r.id), Number(r.n)]) }],
    writes: [],
  });
  // 欠陥を入れていない実行では後始末も確かめる。
  if (readEpochs(c.metaBackend).length > 0 && !process.env.FAULT) await expectQuiescent(c);

  const violations = checkHistory(history, initial);
  return { c, history, violations, semanticErrors, splits, wideReads, returningSubqueries };
}

describe("statement snapshot chaos across live splits (M23f: claimAtSend, recheckResendsOnly, keepAnswersOnReplan)", () => {
  const defaults = [1, 2, 3, 4, 5, 6];
  const memo = new Map<number, Promise<SnapshotChaosResult>>();
  const once = (seed: number) => {
    if (!memo.has(seed)) memo.set(seed, runSnapshotChaos(seed));
    return memo.get(seed)!;
  };

  for (const seed of seedsOr(defaults)) {
    it(`stays serializable and never fails a SELECT with UNIQUE or a route error (seed ${seed})`, async () => {
      const r = await once(seed);
      expect(r.splits).toBeGreaterThan(0);
      expect(r.semanticErrors.slice(0, 5)).toEqual([]);
      expect(r.violations.slice(0, 3)).toEqual([]);
    }, 60_000);
  }

  it("reaches splits, wide reads and plan-time subquery RETURNING statements", async () => {
    const all = await Promise.all(defaults.map(once));
    const sum = (f: (r: SnapshotChaosResult) => number) => all.reduce((a, r) => a + f(r), 0);
    expect({
      splits: sum((r) => r.splits) > 0,
      wideReads: sum((r) => r.wideReads) > 0,
      returningSubqueries: sum((r) => r.returningSubqueries) > 0,
    }).toEqual({ splits: true, wideReads: true, returningSubqueries: true });
  }, 60_000);

  it("is deterministic for the same seed", async () => {
    const a = await runSnapshotChaos(3);
    const b = await runSnapshotChaos(3);
    expect(b.c.fingerprint()).toBe(a.c.fingerprint());
    expect(b.history.length).toBe(a.history.length);
  }, 60_000);
});
