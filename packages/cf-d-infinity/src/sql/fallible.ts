// 行の値によって誤りになる式 (JSON でない文字列の json_extract など) の分類と、それを表の側へ下ろすための規則。
//
// 誤りにならない条件は、結合の手前へも表の走査へも、そのまま移せる。誤りになりうる条件をそのまま移すと、結合の相手の条件で落ちる
// はずだった行まで評価して、SQLite なら答える文を落とす。そこで下では `$narrow(条件)` にして、値の分かった行だけを落とす。
// 元の条件は元の場所に残り、行が本当にそこまで届いたときに誤りを投げる。
//
// `$` で始まる名前は SQL からは書けない。書く行の式 (CHECK・索引・生成列) には現れない。

import { ConflictError, ConstraintError, ResourceLimitError, SnapshotTooOldError, SqlError, UnsupportedError } from "../errors";
import { forEachChildExpr, type BoundExpr } from "./expr-ir";

/** 条件が偽か NULL と分かった行だけを落とす。真のときと、評価が誤りになったときは真。 */
export const NARROW_FUNC = "$narrow";
export const narrowing = (condition: BoundExpr): BoundExpr => ({ kind: "func", name: NARROW_FUNC, args: [condition] });

/** `$narrow` の中で起きたとき、行を残してよい誤りか。競合・資源の上限などは、行の値の誤りではないので必ず投げる。 */
export const isEvalError = (e: unknown): boolean =>
  e instanceof SqlError &&
  ![ConflictError, ConstraintError, SnapshotTooOldError, ResourceLimitError, UnsupportedError].some((c) => e instanceof c);

/** JSON のほかに、引数の値によって誤りになるスカラー関数。test/fallible.test.ts が、ここに無い関数の誤らないことを確かめる。 */
const FALLIBLE_FUNCS: ReadonlySet<string> = new Set(["raise", "abs", "zeroblob", "randomblob", "unistr", "printf", "format"]);

function funcCanFail({ name, args }: Extract<BoundExpr, { kind: "func" }>): boolean {
  if (name === "json_valid" || name === "like") return args.length !== (name === "like" ? 2 : 1);
  return FALLIBLE_FUNCS.has(name) || name.startsWith("json");
}

/** 式の評価が、行の値によって誤りになりうるか。CASE などの守りは見ない。known の部分式は、誤りにならないと分かっているもの。 */
export function canFail(expr: BoundExpr, known: (e: BoundExpr) => boolean = () => false): boolean {
  if (known(expr) || (expr.kind === "func" && expr.name === NARROW_FUNC)) return false;
  switch (expr.kind) {
    case "func":
      if (funcCanFail(expr)) return true;
      break;
    case "binary":
      if (expr.op === "->" || expr.op === "->>") return true;
      break;
    case "like":
      if (expr.escape && !(expr.escape.kind === "literal" && expr.escape.value?.tag === "text" && [...expr.escape.value.value].length === 1)) return true;
      break;
    case "scalar_subquery":
    case "exists_subquery":
    case "in_subquery":
      return true;
  }
  let found = false;
  forEachChildExpr(expr, (c) => (found ||= canFail(c, known)));
  return found;
}
