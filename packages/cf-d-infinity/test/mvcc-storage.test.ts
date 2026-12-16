import { expect, it } from "vitest";
import { SnapshotTooOldError } from "../src/errors";
import { compareHlc, encodeHlc, hlcMax } from "../src/hlc";
import { MvccStore, decodeBatch } from "../src/storage/mvcc-store";
import { SqliteBackend } from "./sim/sqlite-backend";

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
