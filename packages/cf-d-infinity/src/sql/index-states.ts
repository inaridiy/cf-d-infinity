// F1 式 4 段階オンライン DDL における索引状態ごとの役割 (Q4 `specs/q4_f1_online_ddl.qnt` の `commit` / `stage`)。
//
// 状態ごとの振る舞いをこの 1 か所に集め、Optimizer (読取)・DML (書込・一意性)・Binder (ON CONFLICT 対象) が
// 同じ判定を使う (規則 1: 同じ不変条件を複数の場所で別々に書かない)。
//
// | 状態        | 読取 (計画) | 旧キーの削除 (墓標) | 新キーの書込 | UNIQUE 検査 |
// |-------------|-------------|---------------------|--------------|-------------|
// | absent      | ×           | ×                   | ×            | ×           |
// | delete_only | ×           | ○ (エントリが無くても) | ×         | ×           |
// | write_only  | ×           | ○                   | ○            | ○           |
// | reorg       | ×           | ○                   | ○            | ○           |
// | public      | ○           | ○                   | ○            | ○           |
//
// Q4 の `publicIndexExact` が要る条件: 削除は索引エントリがまだ無くても墓標を書く。backfill (時刻 S の版) が
// S より新しい墓標に負けることで、backfill 適用前に消えた行のエントリが書き戻されない。

import type { ConflictAction, IndexSchema } from "../contracts/phase1";

/** 索引を問い合わせ計画 (IndexScan / IndexLookup) と ON CONFLICT 対象の解決に使えるか。`public` のときだけ。 */
export function indexVisibleToQueries(index: IndexSchema): boolean {
  return index.state === "public";
}

/** 行の削除・更新で旧索引キーの削除 (墓標) を積むか。`absent` 以外は、エントリの有無に依らず常に積む。 */
export function indexMaintainsDeletes(index: IndexSchema): boolean {
  return index.state !== "absent";
}

/** 行の挿入・更新で新索引キーを書くか。`write_only` 以降。 */
export function indexMaintainsPuts(index: IndexSchema): boolean {
  return index.state === "write_only" || index.state === "reorg" || index.state === "public";
}

/** 一意索引の衝突検査を行うか。エントリを書く段階 (`write_only` 以降) だけ。`delete_only` は未投入なので検査しない。 */
export function indexEnforcesUnique(index: IndexSchema): boolean {
  return index.kind === "unique" && indexMaintainsPuts(index);
}

/**
 * 作った順に並んだ一意性の制約を、SQLite の索引リストの順にする: 作った順の逆で、`ON CONFLICT REPLACE` を持つものは最後
 * (sqlite3CreateIndex)。検査の順も PRAGMA index_list の順もこれになる。
 */
export function constraintListOrder<T extends { readonly onConflict?: ConflictAction }>(created: readonly T[]): T[] {
  const newestFirst = [...created].reverse();
  return [...newestFirst.filter((c) => c.onConflict !== "REPLACE"), ...newestFirst.filter((c) => c.onConflict === "REPLACE")];
}
