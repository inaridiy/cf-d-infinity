// Region の SQLite 境界で MVCC 表 (latest / undo_<gen>) への読取を記録する試験用の観測器 (規則 2 の I/O 予算オラクル用)。
//
// MvccStore の内部を知らずに、SQLite に実際に渡った区間条件と、返ってきた行のキーを記録する。
// - 区間条件: `key>=? AND key<?` は [lo, hi)、`key=?` は点、どちらもない文は表全体 (range = null)。
//   changedSince のように行を返さずに範囲を走査する文も、区間条件として捕まえる。
// - 返った行: `key` 列を持つ行はそのキー、持たない行 (undo の版の検索) は点のキーを記録する。
// 包むだけで挙動は変えない。書込文 (INSERT/DELETE) の内部の読取も区間として記録する。

import { compareBytes, nextKeyAfter } from "../../src/codec/key";
import type { KeySpan } from "../../src/contracts/phase1";
import type { SqlBinding, SqliteKvBackend, SqlRow } from "../../src/storage/backend";

export interface StorageAccess {
  readonly regionId: string;
  /** `latest` または `undo_<gen>`。 */
  readonly table: string;
  /** SQLite に渡した区間条件。null は区間条件のない表全体の読取。 */
  readonly range: KeySpan | null;
  /** 返った行のキー (undo の版の検索では、行が返ったときの点のキー)。 */
  readonly rows: readonly Uint8Array[];
}

const MVCC_TABLE = /\bFROM\s+((?:overflow_)?(?:latest|undo_\d+))\b/i;
const KEY_BOUND = /\bkey\s*(>=|<|=)\s*$/i;

/** 文中の各 `?` が key のどの境界に当たるかを数える (それ以外の束縛は null)。 */
function keyBounds(sql: string): ((">=" | "<" | "=") | null)[] {
  const out: ((">=" | "<" | "=") | null)[] = [];
  for (let i = 0; i < sql.length; i++) {
    if (sql[i] !== "?") continue;
    const m = KEY_BOUND.exec(sql.slice(0, i));
    out.push(m ? (m[1] as ">=" | "<" | "=") : null);
  }
  return out;
}

export function spanOverlaps(a: KeySpan, b: KeySpan): boolean {
  return compareBytes(a.startKey, b.endKey) < 0 && compareBytes(b.startKey, a.endKey) < 0;
}

export function keyIn(span: KeySpan, key: Uint8Array): boolean {
  return compareBytes(key, span.startKey) >= 0 && compareBytes(key, span.endKey) < 0;
}

export class StorageProbe {
  readonly accesses: StorageAccess[] = [];
  /**
   * 行の外に置いた大きい値 (TOAST のチャンク) の表 (overflow_latest / overflow_undo_<gen>) への読取。行の数を数える検査が
   * チャンクで変わらないように、accesses とは別に持つ。
   */
  readonly overflow: StorageAccess[] = [];
  private readonly boundsCache = new Map<string, ((">=" | "<" | "=") | null)[]>();

  reset() {
    this.accesses.length = 0;
    this.overflow.length = 0;
  }

  /** Region の SQLite を包む。RegionKernel を作り直すたびに呼んでよい (状態は持たない)。 */
  wrap(regionId: string, db: SqliteKvBackend): SqliteKvBackend {
    return {
      transactionSync: (fn) => db.transactionSync(fn),
      exec: (sql: string, ...bindings: readonly SqlBinding[]): SqlRow[] => {
        const rows = db.exec(sql, ...bindings);
        const m = MVCC_TABLE.exec(sql);
        if (m) this.record(regionId, m[1]!, sql, bindings, rows);
        return rows;
      },
    };
  }

  private record(regionId: string, table: string, sql: string, bindings: readonly SqlBinding[], rows: SqlRow[]) {
    let bounds = this.boundsCache.get(sql);
    if (!bounds) this.boundsCache.set(sql, (bounds = keyBounds(sql)));
    let lo: Uint8Array | undefined, hi: Uint8Array | undefined, eq: Uint8Array | undefined;
    bounds.forEach((b, i) => {
      const v = bindings[i];
      if (!(v instanceof Uint8Array)) return;
      if (b === ">=") lo = v;
      else if (b === "<") hi = v;
      else if (b === "=") eq = v;
    });
    const range: KeySpan | null = eq
      ? { startKey: eq, endKey: nextKeyAfter(eq) }
      : lo && hi
        ? { startKey: lo, endKey: hi }
        : null;
    const keys: Uint8Array[] = [];
    for (const row of rows) {
      if (row.key instanceof Uint8Array) keys.push(row.key);
      else if (eq) keys.push(eq);
    }
    (table.startsWith("overflow_") ? this.overflow : this.accesses).push({ regionId, table, range, rows: keys });
  }

  /** span と交わる区間条件、表全体の読取、または span 内の行を返した記録。 */
  touching(span: KeySpan): StorageAccess[] {
    return this.accesses.filter(
      (a) => a.range === null || spanOverlaps(a.range, span) || a.rows.some((k) => keyIn(span, k)),
    );
  }
}
