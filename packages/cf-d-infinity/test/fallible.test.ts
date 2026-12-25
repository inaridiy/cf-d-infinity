// 誤りになりうる式の分類 (canFail) が、誤りになる関数を漏らさないこと。漏れると、条件や出力の式を早く評価したときに、SQLite なら
// 答える文が誤りになる。関数の一覧は D∞ 自身から取るので、関数を足せばここで試される。

import { describe, expect, it } from "vitest";
import { evalExprSync, type BoundExpr } from "../src/sql/expr";
import { canFail } from "../src/sql/fallible";
import { KNOWN_SCALAR_FUNCS, acceptsArgCount } from "../src/sql/functions";
import { sqlBlob, sqlInt, sqlReal, sqlText, type SqlValue } from "../src/value";
import { SeededRng } from "./sim/virtual-runtime";

const VALUES: readonly SqlValue[] = [
  null, sqlInt(0n), sqlInt(-1n), sqlInt(3n), sqlInt(9223372036854775807n), sqlInt(-9223372036854775808n), sqlReal(0.5), sqlReal(-2.5), sqlReal(1e300),
  sqlText(""), sqlText("abc"), sqlText("12"), sqlText(" 3x"), sqlText("\\zz"), sqlText("%99999999d"), sqlText("2024-02-29"), sqlText("+1 day"),
  sqlText('{"a":[1,2]}'), sqlText("[1,2"), sqlText("$.a"), sqlText("$["), sqlBlob(new Uint8Array()), sqlBlob(new Uint8Array([0xff, 0x61])),
];
/** 行の値ではなく、接続から決まる関数。 */
const NEEDS_CONNECTION = new Set(["random", "randomblob", "changes", "total_changes", "last_insert_rowid"]);
const lit = (value: SqlValue): BoundExpr => ({ kind: "literal", value });
const col = (index: number): BoundExpr => ({ kind: "col", index, affinity: null, collation: "BINARY" });
const ctx = { params: [], nowMs: 1_766_620_800_000 };

describe("canFail", () => {
  it("誤りにならないと分けた関数は、どの値でも誤りにならない", () => {
    const rng = new SeededRng(7);
    const pick = () => VALUES[Math.floor(rng.nextFloat() * VALUES.length)]!;
    const wrong: string[] = [];
    let sure = 0;
    for (const name of KNOWN_SCALAR_FUNCS)
      for (let n = 0; n <= 4; n++) {
        if (!acceptsArgCount(name, n)) continue;
        const e: BoundExpr = { kind: "func", name, args: Array.from({ length: n }, (_, i) => col(i)) };
        if (NEEDS_CONNECTION.has(name) || canFail(e)) continue;
        sure++;
        for (let k = 0; k < (n === 0 ? 1 : 400); k++) {
          const row = Array.from({ length: n }, pick);
          try {
            evalExprSync(e, row, ctx);
          } catch (err) {
            wrong.push(`${name}(${row.map((v) => (v ? String(v.value) : "NULL")).join(", ")}): ${(err as Error).message}`);
            break;
          }
        }
      }
    expect(wrong).toEqual([]);
    expect(sure).toBeGreaterThan(50);
  });

  it("ふつうの列の条件は誤りにならないので、今までと同じ計画になる", () => {
    const text = lit(sqlText("%a%"));
    const sure: BoundExpr[] = [
      { kind: "binary", op: "=", left: col(0), right: lit(sqlInt(1n)) },
      { kind: "like", op: "LIKE", expr: { kind: "func", name: "lower", args: [col(0)] }, pattern: text, negated: false },
      { kind: "like", op: "LIKE", expr: col(0), pattern: text, escape: lit(sqlText("\\")), negated: false },
      { kind: "func", name: "coalesce", args: [col(0), { kind: "cast", expr: col(1), targetType: "INTEGER", targetAffinity: "INTEGER" }] },
      { kind: "func", name: "json_valid", args: [col(0)] },
    ];
    expect(sure.map((e) => canFail(e))).toEqual(sure.map(() => false));
    const risky: BoundExpr[] = [
      { kind: "func", name: "json_extract", args: [col(0), lit(sqlText("$.a"))] },
      { kind: "like", op: "LIKE", expr: col(0), pattern: text, escape: col(1), negated: false },
      { kind: "func", name: "coalesce", args: [col(0), { kind: "func", name: "abs", args: [col(1)] }] },
    ];
    expect(risky.map((e) => canFail(e))).toEqual(risky.map(() => true));
  });
});
