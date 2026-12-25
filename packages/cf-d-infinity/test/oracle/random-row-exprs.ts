// 1 行の値だけから決まる式と、行を書き換える文を乱択で作る。CHECK・式索引・部分索引・生成列の差分試験が共有する。

import type { SeededRng } from "../sim/virtual-runtime";

/** 流す種の並び。環境変数は数 (`300` なら 1〜300) か範囲 (`301-600`。分けて同時に流すとき)。 */
export function seedRange(env: string | undefined, defaultCount: number): number[] {
  const [a, b] = (env ?? String(defaultCount)).split("-").map(Number) as [number, number?];
  const [from, to] = b === undefined ? [1, a] : [a, b];
  return Array.from({ length: to - from + 1 }, (_, i) => from + i);
}

export interface RowExprGen {
  pick<T>(xs: readonly T[]): T;
  /** 型違い・NULL・大文字小文字の違いを混ぜた値。少ない種類から選び、重なりと衝突を起こす。 */
  value(): string;
  col(): string;
  /** 値を返す式。列か、列から計算する式。 */
  term(): string;
  /** 必ず列を含み、列そのものではない式。 */
  computed(): string;
  /** 真偽を返す式。 */
  cond(depth?: number): string;
  type(): string;
}

export function rowExprGen(rng: SeededRng, columns: readonly string[]): RowExprGen {
  const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
  const value = () => pick(["NULL", "0", "1", "2", "3", "-1", "1.5", "'1'", "'2.0'", "'a'", "'B'", "'b'", "x'61'", "''"]);
  const col = () => pick(columns);
  const computed = (): string =>
    pick([
      () => `${col()} + ${value()}`,
      () => `coalesce(${col()}, ${value()})`,
      () => `length(${col()})`,
      () => `typeof(${col()})`,
      () => `lower(${col()})`,
      () => `${col()} || ${pick([col, value])()}`,
      () => `CAST(${col()} AS ${pick(["INT", "TEXT", "REAL"])})`,
      () => `CASE WHEN ${col()} > ${value()} THEN ${col()} ELSE ${value()} END`,
      () => `substr(${col()}, 1, 1)`,
      () => `+${col()}`,
    ])();
  const term = (): string => pick([col, value, computed, computed])();
  const cond = (depth = 0): string =>
    pick([
      () => `${term()} ${pick(["<", ">", "=", "<>", "<=", ">=", "IS", "IS NOT"])} ${term()}`,
      () => `${term()} ${pick(["IN", "NOT IN"])} (${value()}, ${value()}, ${value()})`,
      () => `${term()} BETWEEN ${value()} AND ${value()}`,
      () => `${term()} IS ${pick(["", "NOT "])}NULL`,
      () => `${col()} LIKE ${pick(["'a%'", "'%b'", "'1%'", "'_'"])}`,
      () => (depth > 1 ? term() : `(${cond(depth + 1)}) ${pick(["AND", "OR", "OR"])} (${cond(depth + 1)})`),
      () => (depth > 1 ? term() : `NOT (${cond(depth + 1)})`),
    ])();
  const type = () => pick(["", "INT", "TEXT", "REAL", "NUMERIC", "TEXT COLLATE NOCASE"]);
  return { pick, value, col, term, computed, cond, type };
}

/** 表 t (先頭の列が 1〜maxId (既定 6) の id、残りが columns) の行を書き換える文を 1 つ作る。named なら INSERT に列の名前を書く。 */
export function randomWrite(
  rng: SeededRng,
  g: RowExprGen,
  columns: readonly string[],
  opts: { readonly excluded?: boolean; readonly named?: boolean; readonly maxId?: number } = {},
): string {
  const id = () => rng.int(1, (opts.maxId ?? 6) + 1);
  const into = opts.named ? `t (${["id", ...columns].join(", ")})` : "t";
  const or = () => g.pick(["", "", "OR IGNORE ", "OR REPLACE "]);
  const row = () => `(${[id(), ...columns.map(() => g.value())].join(", ")})`;
  return g.pick([
    () => `INSERT ${or()}INTO ${into} VALUES ${Array.from({ length: rng.int(1, 4) }, row).join(", ")}`,
    () => `INSERT ${or()}INTO ${into} VALUES ${row()}`,
    () => {
      // 別の列に入れる `SET c = excluded.a` は書かない。rowid で衝突したとき、SQLite の excluded.a には親和性がまだ掛かっていない。
      const c = g.pick(columns);
      return `INSERT INTO ${into} VALUES ${row()} ON CONFLICT DO ${g.pick(["NOTHING", `UPDATE SET ${c} = ${g.pick([opts.excluded === false ? g.value() : `excluded.${c}`, g.value()])}`])}`;
    },
    () => `UPDATE ${or()}t SET ${g.pick(columns)} = ${g.term()} WHERE id = ${id()}`,
    () => `DELETE FROM t WHERE id = ${id()}`,
  ])();
}
