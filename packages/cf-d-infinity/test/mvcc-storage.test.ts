import { expect, it, vi } from "vitest";
import type { KeySpan } from "../src/contracts/phase1";
import { ConflictError, SnapshotTooOldError } from "../src/errors";
import { compareHlc, encodeHlc, hlcMax } from "../src/hlc";
import { decodeSstPage, decodeWalObject, encodeSstPage, encodeWalObject } from "../src/r2/wal-sst";
import { MvccStore, decodeBatch, inSpan, type StorePage, type WalEntry } from "../src/storage/mvcc-store";
import { SqliteBackend } from "./sim/sqlite-backend";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const t = (n: number) => encodeHlc(1_700_000_000_000, n);
const k = (n: number) => Uint8Array.of(n);
const put = (n: number, v = n) => ({ kind: "put", key: k(n), value: k(v) }) as const;
const span = { startKey: k(1), endKey: k(3) };
/** 水和の乱択の seed。STORE_SEEDS=1,2,... で差し替えられる。 */
const STORE_SEEDS = process.env.STORE_SEEDS?.split(",").map(Number) ?? Array.from({ length: 40 }, (_, i) => i + 1);

it("DO の束縛制約と DDL を含む同期ロールバック", () => {
  const db = new SqliteBackend();
  expect(() => db.exec("SELECT ?", 1n as never)).toThrow(/bigint/i);
  expect(() =>
    db.transactionSync(() => {
      db.exec("CREATE TABLE rolled_back(x)");
      throw Error("crash");
    }),
  ).toThrow("crash");
  expect(() => db.exec("SELECT * FROM rolled_back")).toThrow();
  db.close();
});

it("遅着した別キーの WAL と PUT 応答喪失を seq で再送し、旧版の終了時刻で世代を落とす", () => {
  const db = new SqliteBackend();
  const opts = { genMaxBatches: 2 };
  let s = new MvccStore(db, opts);
  s.applyCommitBatch(t(2), [put(1)]);
  const receipt = s.readUnflushedWal(0, 1);
  s = new MvccStore(db.crashRestart(), opts);
  expect(s.readUnflushedWal(0, 1)).toEqual(receipt);
  s.markWalFlushed(1);
  s.applyCommitBatch(t(1), [put(2)]);
  expect(s.gcOldestGeneration(hlcMax, null)).toBe(false);
  s.applyCommitBatch(t(3), [{ kind: "delete", key: k(1) }]);
  s.applyCommitBatch(t(4), [put(1, 4), put(2, 4), put(3)]);
  const wal = s.readUnflushedWal(0, 10);
  expect(wal.map((w) => [w.seq, w.commitTs])).toEqual([
    [2, t(1)],
    [3, t(3)],
    [4, t(4)],
  ]);
  expect(decodeBatch(wal[1]!.batch)).toEqual([{ kind: "delete", key: k(1) }]);
  expect(() => s.markWalFlushed(5)).toThrow();
  s.markWalFlushed(4);
  s.markWalFlushed(2);
  expect(s.gcOldestGeneration(t(4), t(2))).toBe(true);
  expect(s.gcOldestGeneration(t(3), null)).toBe(false);
  expect(s.gcOldestGeneration(t(4), t(3))).toBe(false);
  for (const reverse of [false, true]) {
    const c = s.openCursor(span, t(2), reverse);
    expect([c.next()?.value, c.next()?.value, c.next()]).toEqual(
      reverse ? [k(2), k(1), null] : [k(1), k(2), null],
    );
    c.close();
  }
  expect(s.openCursor(span, t(3)).next()?.key).toEqual(k(2));
  expect(s.get(k(1), t(3))).toBeNull();
  expect(s.gcOldestGeneration(t(4), t(4))).toBe(true);
  s = new MvccStore(db.crashRestart(), opts);
  expect(() => s.openCursor(span, t(3))).toThrow(SnapshotTooOldError);
  expect(() => s.get(k(1), t(3))).toThrow(SnapshotTooOldError);
  expect(s.get(k(1), t(4))).toEqual(k(4));
  expect(db.exec("SELECT name FROM sqlite_master WHERE name IN ('wal_2','undo_2')")).toEqual([]);
  db.close();
});

it("同一キーの時刻逆転でバッチ全体を撤回し、連続する同一キーは最後の値で確定する", () => {
  const db = new SqliteBackend();
  const s = new MvccStore(db);
  s.applyCommitBatch(t(3), [put(1), put(1, 3)]);
  expect(() => s.applyCommitBatch(t(2), [put(2), put(1)])).toThrow();
  expect(s.get(k(2), hlcMax)).toBeNull();
  expect(s.get(k(1), hlcMax)).toEqual(k(3));
  expect(s.readUnflushedWal(0, 10)).toHaveLength(1);
  db.close();
});

it("Q1 の参照履歴と GC 境界以上の全時刻を照合する", () => {
  // 1 は別キーの遅着。2→3→4 は上書き・削除・再挿入。キー 1 の初期版も履歴に残す。
  for (const order of [
    [1, 2, 3, 4],
    [2, 1, 3, 4],
    [2, 3, 1, 4],
  ]) {
    const db = new SqliteBackend();
    const s = new MvccStore(db, { genMaxBatches: 2 });
    const history = new Map<number, Map<number, number | null>>();
    function apply(c: number, writes: [number, number | null][]) {
      history.set(c, new Map(writes));
      s.applyCommitBatch(
        t(c),
        writes.map(([i, v]) => (v === null ? { kind: "delete", key: k(i) } : put(i, v))),
      );
    }
    const verify = () => {
      for (let ts = 0; ts <= 4; ts++) {
        if (compareHlc(t(ts), s.lowWater) < 0) continue;
        const visible = [];
        for (const i of [1, 2]) {
          let v = null;
          for (let c = ts; c >= 0; c--) {
            if (history.get(c)?.has(i)) {
              v = history.get(c)!.get(i)!;
              break;
            }
          }
          expect(s.get(k(i), t(ts))).toEqual(v === null ? null : k(v));
          if (v !== null) visible.push(k(v));
        }
        const cur = s.openCursor(span, t(ts));
        const scanned = [];
        for (let row = cur.next(); row; row = cur.next()) scanned.push(row.value);
        cur.close();
        expect(scanned).toEqual(visible);
      }
    };
    apply(0, [[1, 10]]);
    for (const c of order) {
      if (c === 4)
        apply(c, [
          [1, 14],
          [2, 14],
        ]);
      else apply(c, [[c === 1 ? 2 : 1, c === 3 ? null : 10 + c]]);
      verify();
    }
    s.markWalFlushed(s.seq);
    while (s.gcOldestGeneration(t(4), null)) verify();
    db.close();
  }
});

it("DO SQLite の束縛数・SQL 文長・TEXT/BLOB 長の境界はバイト単位", () => {
  const db = new SqliteBackend();
  const query = (n: number) => db.exec("SELECT " + Array(n).fill("?").join(","), ...Array(n).fill(0));
  expect(query(100)).toHaveLength(1);
  expect(() => query(101)).toThrow(/100/);
  const sql = "SELECT 1 --".padEnd(100_000);
  expect(db.exec(sql)).toHaveLength(1);
  expect(() => db.exec(sql.slice(0, -1) + "あ")).toThrow(/100000/);
  expect(db.exec("SELECT length(?) AS n", new Uint8Array(2_200_000))[0]?.n).toBe(2_200_000);
  expect(() => db.exec("SELECT ?", new Uint8Array(2_200_001))).toThrow(/too big/);
  expect(() => db.exec("SELECT ?", "あ".repeat(733_334))).toThrow(/too big/);
  db.close();
});

it("meta_state はメモリの写しから読み、トランザクションの撤回で古い値を残さない", () => {
  const db = new SqliteBackend();
  const s = new MvccStore(db, { genMaxBatches: 2 });
  s.applyCommitBatch(t(1), [put(1)]);
  const exec = vi.spyOn(db, "exec");
  expect(s.get(k(1), t(1))).toEqual(k(1));
  expect(s.seq + s.flushedSeq).toBe(1);
  expect(exec.mock.calls.filter(([sql]) => sql.includes("meta_state"))).toEqual([]);
  exec.mockRestore();
  // 世代の切替まで進めてから全体を撤回する。seq・active_gen・gen_start の写しも戻らなければならない。
  expect(() =>
    s.transact(() => {
      s.installInTransaction(t(2), [put(2)]);
      expect(s.seq).toBe(2);
      throw Error("rolled back");
    }),
  ).toThrow("rolled back");
  expect(s.seq).toBe(1);
  // 内側だけの撤回でも、外側は内側の前の値から続けられる。
  s.transact(() => {
    s.installInTransaction(t(2), [put(1, 2)]);
    expect(() => s.applyCommitBatch(t(1), [put(1)])).toThrow(/non-monotone/);
    expect(s.seq).toBe(2);
    s.installInTransaction(t(3), [put(1, 3)]);
  });
  expect(s.readUnflushedWal(0, 10).map((e) => e.seq)).toEqual([1, 2, 3]);
  expect([1, 2, 3].map((n) => s.get(k(1), t(n))?.[0])).toEqual([1, 2, 3]);
  db.close();
});

// 乱択の親を任意の時点から .sst に書き出し、残りを WAL で再生した L と R が、親と同じ読取・検証結果を返すか調べる。
// ページの間にも親は確定・フラッシュ・世代と墓標の GC を続ける。子をさらに割った孫も同じでなければならない。
it.each(STORE_SEEDS)("水和と追従の後の子は、墓標と旧版を含めて親と一致する seed %i", (seed) => {
  const rng = new SeededRng(seed);
  const open = () => new SqliteBackend();
  const p = new MvccStore(open(), { genMaxBatches: 3 });
  const cut = rng.int(2, 9);
  const whole = { startKey: k(0), endKey: k(10) };
  const spans = [
    { startKey: k(0), endKey: k(cut) },
    { startKey: k(cut), endKey: k(10) },
  ];
  // 親にだけ非単調に見える別キーの遅着を混ぜる。同じキーの中では単調に保つ。
  const lastTs = new Map<number, number>();
  // GC に影響されない、キーごとの全ての確定時刻。
  const history = new Map<number, number[]>(Array.from({ length: 10 }, (_, n) => [n, []]));
  let clock = 10;
  const step = () => {
    clock += 2;
    const ts = clock - (rng.bool(0.3) ? 3 : 0);
    const ops = Array.from({ length: rng.int(1, 4) }, () => rng.int(0, 10))
      .filter((n, i, all) => all.indexOf(n) === i && (lastTs.get(n) ?? 0) < ts)
      .map((n) => {
        lastTs.set(n, ts);
        history.get(n)!.push(ts);
        return rng.bool(0.35) ? ({ kind: "delete", key: k(n) } as const) : put(n, ts & 255);
      });
    p.transact(() => p.installInTransaction(t(ts), ops, "tx" + p.seq));
    const entry = p.readUnflushedWal(p.seq - 1, 1)[0]!;
    if (rng.bool(0.5)) p.markWalFlushed(rng.int(p.flushedSeq, p.seq + 1));
    if (rng.bool(0.4)) p.gcOldestGeneration(t(clock - 8), null);
    if (rng.bool(0.2)) p.gcTombstones();
    return entry;
  };
  for (let i = rng.int(1, 14); i > 0; i--) step();
  // 親の世代 GC が手元の WAL を落とした後でも、R2 に流れた分から再生できる。
  const tail: WalEntry[] = [];
  const exportFrom = (store: MvccStore, between: () => void) => {
    const maxBytes = rng.pick([1, 60, 150, 400, Infinity]);
    const pages: StorePage[] = [];
    const seq = store.seq;
    for (let at: StorePage["next"] = null; ; between()) {
      // 1 行ずつのページより書込の方が速くても、必ず終わる (10 キーの最新版と、高々数世代の旧版)。
      expect(pages.length).toBeLessThan(200);
      const page = store.exportPage(at, maxBytes);
      expect(page.latest.length + page.undo.length <= 1 || page.bytes <= maxBytes).toBe(true);
      pages.push(page);
      if (!(at = page.next)) return { seq, through: store.seq, lowWater: store.lowWater, pages };
    }
  };
  const hydrate = (db: SqliteBackend, from: ReturnType<typeof exportFrom>, span: KeySpan) => {
    let s = new MvccStore(db, opts);
    const { pages, ...state } = from;
    for (const [index, { latest, undo }] of pages.entries()) {
      const outcomes = [{ txId: "a", commitTs: t(1), endedAtMs: 1_700_000_000_000 }];
      const rows = decodeSstPage(encodeSstPage({ latest, undo, outcomes }));
      expect(rows).toEqual({ latest, undo, outcomes });
      const step = { ...state, snapshotId: "x", index, last: index === pages.length - 1, ...rows };
      if (!step.last) expect(() => s.installHydratedPage({ ...step, index: index + 1 }, span)).toThrow(/page gap/);
      expect(s.installHydratedPage(step, span)).toBe(true);
      s = new MvccStore(db.crashRestart(), opts);
      expect(s.installHydratedPage(step, span)).toBe(false);
      if (!step.last)
        expect(() => s.installHydratedPage({ ...step, snapshotId: "y" }, span)).toThrow(ConflictError);
    }
    expect([s.seq, s.flushedSeq]).toEqual([from.seq, from.seq]);
    return s;
  };
  const opts = { genMaxBatches: 3 };
  const exported = exportFrom(p, () => {
    while (rng.bool(0.5)) tail.push(step());
  });
  const floor = exported.lowWater;
  for (let i = rng.int(0, 10); i > 0; i--) tail.push(step());
  const children = spans.map((span) => {
    const db = open();
    let s = hydrate(db, exported, span);
    for (const e of tail) {
      const [object] = decodeWalObject(encodeWalObject([e])) as [WalEntry];
      expect(object).toEqual({ ...e });
      const apply = () => s.applyReplayWalEntry(object.seq, object.commitTs, decodeBatch(object.batch), span, object.txId);
      expect(apply()).toBe(true);
      s = new MvccStore(db.crashRestart(), opts);
      expect(apply()).toBe(false);
    }
    expect(s.seq).toBe(p.seq);
    if (tail.length) expect(() => s.applyReplayWalEntry(p.seq + 2, t(clock), [], span)).toThrow(/WAL gap/);
    // 再生で重なった版も、子の WAL には全て残る。
    const wal = s.readUnflushedWal(exported.seq, 1_000).map((e) => [e.seq, decodeBatch(e.batch).length]);
    expect(wal).toEqual(tail.map((e) => [e.seq, decodeBatch(e.batch).filter((op) => inSpan(span, op.key)).length]));
    return s;
  });
  // 子が引き継ぐ下限は .sst の時点のもの。親がその後に進めた下限以上の全時刻で比べる。
  expect(children.map((s) => s.lowWater)).toEqual([floor, floor]);
  const grandchildren = spans.map((span, i) => hydrate(open(), exportFrom(children[i]!, () => {}), span));
  for (let ts = clock + 1; ts >= 0 && compareHlc(t(ts), p.lowWater) >= 0; ts--) {
    for (const { span, s } of [children, grandchildren].flatMap((stores) => stores.map((s, i) => ({ s, span: spans[i]! })))) {
      for (const reverse of [false, true]) {
        const rows = (store: MvccStore) => {
          const cur = store.openCursor(span, t(ts), reverse);
          const out = [];
          for (let row; (row = cur.next()); ) out.push([row.key[0], row.value[0]]);
          return out;
        };
        expect(rows(s)).toEqual(rows(p));
      }
      for (let n = span.startKey[0]!; n < span.endKey[0]!; n++) {
        expect(s.get(k(n), t(ts))).toEqual(p.get(k(n), t(ts)));
        const point = { startKey: k(n), endKey: Uint8Array.of(n, 0) };
        expect(s.changedSince(point, t(ts))).toBe(p.changedSince(point, t(ts)));
        // 窓の判定は、旧版・墓標・GC・水和に依らず、全履歴から求めた答えと一致する。
        for (const upTo of [ts, ts + 1, ts + 4, clock + 1]) {
          const newest = history.get(n)!.filter((c) => c > ts && c <= upTo).at(-1);
          const expected = newest === undefined ? null : t(newest);
          for (const store of [s, p]) expect(store.uncertaintyConflict(point, t(ts), t(upTo))).toEqual(expected);
        }
      }
    }
  }
});

it("回収できる墓標は lowWater 以前かつ WAL が R2 に届いたものだけで、再挿入後も消えた版を読ませない", () => {
  const db = new SqliteBackend();
  const s = new MvccStore(db, { genMaxBatches: 2 });
  const keys = (store: MvccStore) => store.exportPage(null, Infinity).latest.map((r) => r.key);
  s.applyCommitBatch(t(1), [put(1), put(2)]);
  s.applyCommitBatch(t(2), [put(1, 2)]);
  s.applyCommitBatch(t(3), [{ kind: "delete", key: k(1) }]);
  s.applyCommitBatch(t(4), [{ kind: "delete", key: k(2) }]);
  s.applyCommitBatch(t(5), [put(3)]);
  s.markWalFlushed(5);
  expect(s.gcTombstones()).toBe(0); // lowWater はまだ 0
  expect(s.gcOldestGeneration(t(5), null)).toBe(true);
  expect(s.lowWater).toEqual(t(2));
  expect(s.gcTombstones()).toBe(0); // 墓標は t3 と t4。t2 以降の読取にはまだ要る
  expect([s.get(k(1), t(2)), s.get(k(2), t(3))]).toEqual([k(2), k(2)]);
  expect(s.gcOldestGeneration(t(5), null)).toBe(true);
  expect(s.lowWater).toEqual(t(4));
  expect(s.gcTombstones(1)).toBe(1); // 1 回の量を限れる。古い削除から順に消す
  expect(keys(s)).toEqual([k(2), k(3)]);
  expect(s.gcTombstones()).toBe(1);
  expect(keys(s)).toEqual([k(3)]);
  db.close();

  // 時刻は下限以前でも、WAL がまだ R2 に届いていない墓標は残す。行が無いキーの削除 (Q4) も同じ条件に従う。
  const db3 = new SqliteBackend();
  const late = new MvccStore(db3, { genMaxBatches: 2 });
  for (const n of [1, 3, 5, 7]) late.applyCommitBatch(t(n), [put(1, n)]);
  late.applyCommitBatch(t(4), [{ kind: "delete", key: k(2) }]);
  late.markWalFlushed(5);
  while (late.gcOldestGeneration(hlcMax, null));
  late.applyCommitBatch(t(6), [{ kind: "delete", key: k(3) }]);
  expect(late.lowWater).toEqual(t(7));
  expect(late.gcTombstones()).toBe(1);
  expect(keys(late)).toEqual([k(1), k(3)]);
  late.markWalFlushed(6);
  expect(late.gcTombstones()).toBe(1);
  db3.close();

  // Q1 の survivorTest: 墓標が隠していた旧版が undo に残っていても、再挿入の前も後も生き返らない。
  const db2 = new SqliteBackend();
  const c = new MvccStore(db2);
  c.installHydratedPage(
    {
      snapshotId: "x", index: 0, last: true, seq: 3, through: 3, lowWater: t(3),
      latest: [{ key: k(1), commitTs: t(3), bornTs: t(1), value: null }],
      undo: [{ key: k(1), commitTs: t(1), untilTs: t(3), value: k(1) }],
    },
    span,
  );
  expect(c.gcTombstones()).toBe(1);
  expect(c.get(k(1), t(5))).toBeNull();
  c.applyCommitBatch(t(9), [put(1, 9)]);
  expect(c.exportPage(null, Infinity).latest[0]?.bornTs).toEqual(t(9));
  expect(c.get(k(1), t(5))).toBeNull();
  expect(c.get(k(1), t(9))).toEqual(k(9));
  db2.close();
});

it("born_ts は更新と削除で引き継がれ、生まれる前の時刻の読取と窓の検査は undo を 1 度も引かない", () => {
  const probe = new StorageProbe();
  const db = new SqliteBackend();
  const s = new MvccStore(probe.wrap("r0", db), { genMaxBatches: 2 });
  // キー 1 は t1 で生まれて更新と削除を重ねる。キー 2 は t20 で生まれ、その後 5 世代にわたって更新される。
  s.applyCommitBatch(t(1), [put(1)]);
  s.applyCommitBatch(t(2), [{ kind: "delete", key: k(1) }]);
  s.applyCommitBatch(t(20), [put(2)]);
  for (let n = 21; n <= 32; n++) s.applyCommitBatch(t(n), [put(1, n), put(2, n)]);
  const born = () => Object.fromEntries(s.exportPage(null, Infinity).latest.map((r) => [r.key[0]!, r.bornTs]));
  expect(born()).toEqual({ 1: t(1), 2: t(20) });
  const generations = db.exec("SELECT name FROM sqlite_master WHERE name GLOB 'undo_*'").length;
  expect(generations).toBeGreaterThanOrEqual(6);

  const undoReads = (run: () => unknown) => {
    probe.reset();
    run();
    return probe.accesses.filter((a) => a.table.startsWith("undo_")).length;
  };
  const two = { startKey: k(2), endKey: k(3) };
  expect(undoReads(() => expect(s.get(k(2), t(19))).toBeNull())).toBe(0);
  expect(undoReads(() => expect(s.openCursor(two, t(19)).next()).toBeNull())).toBe(0);
  expect(undoReads(() => expect(s.uncertaintyConflict(two, t(10), t(19))).toBeNull())).toBe(0);
  // 窓の上端が born_ts に届けば、readTs < born_ts でも見落とさない (Q2 の条件 2)。最新版 (t32) は窓より後にある。
  expect(s.uncertaintyConflict(two, t(10), t(20))).toEqual(t(20));
  expect(s.uncertaintyConflict(two, t(10), t(25))).toEqual(t(25));
  expect(s.uncertaintyConflict(two, t(10), t(40))).toEqual(t(32));
  // 生まれた後の時刻の読取だけが undo に降りる。
  expect(undoReads(() => expect(s.get(k(2), t(20))).toEqual(k(2)))).toBeGreaterThan(0);
  expect(s.get(k(1), t(2))).toBeNull();
  db.close();
});
