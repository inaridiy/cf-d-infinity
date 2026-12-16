import { expect, it, vi } from "vitest";
import { SnapshotTooOldError } from "../src/errors";
import { compareHlc, encodeHlc, hlcMax } from "../src/hlc";
import { decodeSstSnapshot, decodeWalObject, encodeSstSnapshot, encodeWalObject } from "../src/r2/wal-sst";
import { MvccStore, decodeBatch, type WalEntry } from "../src/storage/mvcc-store";
import { SqliteBackend } from "./sim/sqlite-backend";
import { SeededRng } from "./sim/virtual-runtime";

const t = (n: number) => encodeHlc(1_700_000_000_000, n);
const k = (n: number) => Uint8Array.of(n);
const put = (n: number, v = n) => ({ kind: "put", key: k(n), value: k(v) }) as const;
const span = { startKey: k(1), endKey: k(3) };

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

// 乱択の親を任意の時点で .sst に書き出し、残りを WAL で再生した L と R が、親と同じ読取・検証結果を返すか調べる。
it.each(Array.from({ length: 20 }, (_, i) => i + 1))("水和と追従の後の子は、墓標と旧版を含めて親と一致する seed %i", (seed) => {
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
  let clock = 10;
  const step = () => {
    clock += 2;
    const ts = clock - (rng.bool(0.3) ? 3 : 0);
    const ops = Array.from({ length: rng.int(1, 4) }, () => rng.int(0, 10))
      .filter((n, i, all) => all.indexOf(n) === i && (lastTs.get(n) ?? 0) < ts)
      .map((n) => {
        lastTs.set(n, ts);
        return rng.bool(0.35) ? ({ kind: "delete", key: k(n) } as const) : put(n, ts & 255);
      });
    p.transact(() => p.installInTransaction(t(ts), ops, "tx" + p.seq));
    const entry = p.readUnflushedWal(p.seq - 1, 1)[0]!;
    if (rng.bool(0.5)) p.markWalFlushed(rng.int(p.flushedSeq, p.seq + 1));
    if (rng.bool(0.4)) p.gcOldestGeneration(t(clock - 8), null);
    if (rng.bool(0.2)) p.gcObsoleteTombstones(rng.int(0, p.seq + 1), p.lowWater);
    return entry;
  };
  for (let i = rng.int(1, 14); i > 0; i--) step();
  const region = { regionId: "p", span: whole, clockFloor: t(clock), schemaEpoch: 3, outcomes: [{ txId: "a", commitTs: t(1) }] };
  const snapshot = { ...p.exportSnapshot(), ...region };
  const decoded = decodeSstSnapshot(encodeSstSnapshot(snapshot));
  expect(decoded).toEqual(snapshot);
  const floor = p.lowWater;
  // 親の世代 GC が手元の WAL を落とした後でも、R2 に流れた分から再生できる。
  const tail: WalEntry[] = Array.from({ length: rng.int(0, 10) }, step);
  const children = spans.map((span) => {
    const db = open();
    const opts = { genMaxBatches: 3 };
    let s = new MvccStore(db, opts);
    expect(s.installHydratedSnapshot(decoded, span)).toBe(true);
    expect(s.installHydratedSnapshot(decoded, span)).toBe(false);
    expect([s.seq, s.flushedSeq]).toEqual([snapshot.seq, snapshot.seq]);
    for (const e of tail) {
      const object = decodeWalObject(encodeWalObject(e));
      expect(object).toEqual({ ...e });
      const apply = () => s.applyReplayWalEntry(object.seq, object.commitTs, decodeBatch(object.batch), span, object.txId);
      expect(apply()).toBe(true);
      s = new MvccStore(db.crashRestart(), opts);
      expect(apply()).toBe(false);
    }
    expect(s.seq).toBe(p.seq);
    if (tail.length) expect(() => s.applyReplayWalEntry(p.seq + 2, t(clock), [], span)).toThrow(/WAL gap/);
    return s;
  });
  // 子が引き継ぐ下限は .sst の時点のもの。親がその後に進めた下限以上の全時刻で比べる。
  expect(children.map((s) => s.lowWater)).toEqual([floor, floor]);
  for (let ts = clock + 1; ts >= 0 && compareHlc(t(ts), p.lowWater) >= 0; ts--) {
    for (const [i, span] of spans.entries()) {
      const s = children[i]!;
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
      }
    }
  }
});

it("回収できる墓標は lowWater 以前かつ .sst に反映済みのものだけで、再挿入後も消えた版を読ませない", () => {
  const db = new SqliteBackend();
  const s = new MvccStore(db, { genMaxBatches: 2 });
  s.applyCommitBatch(t(1), [put(1), put(2)]);
  s.applyCommitBatch(t(2), [put(1, 2)]);
  s.applyCommitBatch(t(3), [{ kind: "delete", key: k(1) }]);
  s.applyCommitBatch(t(4), [{ kind: "delete", key: k(2) }]);
  s.applyCommitBatch(t(5), [put(3)]);
  s.markWalFlushed(5);
  expect(s.gcObsoleteTombstones(5, hlcMax)).toBe(0); // lowWater はまだ 0
  while (s.gcOldestGeneration(t(5), null));
  expect(s.lowWater).toEqual(t(4));
  expect(s.gcObsoleteTombstones(2, hlcMax)).toBe(0); // seq 3 以降の WAL は落ちており、区別できない
  expect(s.gcObsoleteTombstones(4, t(3))).toBe(1); // 呼び出し側の下限 (t3) までに限る
  expect(s.gcObsoleteTombstones(4, hlcMax)).toBe(1);
  expect(s.exportSnapshot().latest.map((r) => r.key)).toEqual([k(3)]);
  db.close();

  // 時刻は下限以前でも、.sst の後に遅着した墓標 (seq 6) は残す。
  const db3 = new SqliteBackend();
  const late = new MvccStore(db3, { genMaxBatches: 2 });
  for (const n of [1, 3, 5, 7]) late.applyCommitBatch(t(n), [put(1, n)]);
  late.applyCommitBatch(t(4), [{ kind: "delete", key: k(2) }]);
  late.markWalFlushed(5);
  while (late.gcOldestGeneration(hlcMax, null));
  late.applyCommitBatch(t(6), [{ kind: "delete", key: k(3) }]);
  expect(late.lowWater).toEqual(t(7));
  expect(late.gcObsoleteTombstones(5, hlcMax)).toBe(1);
  expect(late.exportSnapshot().latest.map((r) => r.key)).toEqual([k(1), k(3)]);
  expect(late.gcObsoleteTombstones(6, hlcMax)).toBe(1);
  db3.close();

  // 世代を落とす前に下限だけが進んだ形 (子の水和後など) でも、墓標の前の版が生き返らない。
  const db2 = new SqliteBackend();
  const c = new MvccStore(db2);
  c.installHydratedSnapshot(
    {
      seq: 3, lowWater: t(3),
      latest: [{ key: k(1), commitTs: t(3), value: null }],
      undo: [{ key: k(1), commitTs: t(1), untilTs: t(3), value: k(1) }],
    },
    span,
  );
  expect(c.gcObsoleteTombstones(3, t(3))).toBe(1);
  c.applyCommitBatch(t(9), [put(1, 9)]);
  expect(c.get(k(1), t(5))).toBeNull();
  expect(c.get(k(1), t(9))).toEqual(k(9));
  db2.close();
});
