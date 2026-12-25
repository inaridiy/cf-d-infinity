// MATCH の問い合わせの文法を、SQLite と比べる。文法どおりに作った問い合わせと、字句をでたらめに並べた問い合わせの両方で、
// 受け取るかどうかと、一致する行が同じになることを見る (誤りの文面は比べない)。文法は置き場所に依らないので、量は 1 つの
// エンジンで稼ぐ。

import { describe, expect, it } from "vitest";
import { SqlError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { sqlText, type SqlValue } from "../src/value";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { SeededRng } from "./sim/virtual-runtime";

const WORDS = ["one", "two", "three", "twofold", "é", "near", "x1"];
const COLUMNS = ["a", "b", "B", '"c d"', "a"];

/** 文法どおりの問い合わせ。空白の有無、引用符、演算子の優先順位、入れ子を混ぜる。 */
function wellFormed(rng: SeededRng): string {
  const gap = () => rng.pick(["", " ", " ", "\n", "\t "]);
  const word = () => (rng.bool(0.25) ? rng.pick(['""', '"one two"', '"three-one"', '"AND"', '"-"', '"tw" ', '"o""ne"', "NEAR"]) : rng.pick(WORDS));
  const string = () => word() + (rng.bool(0.15) ? `${gap()}*` : "");
  const phrase = () => Array.from({ length: rng.bool(0.8) ? 1 : 2 + rng.int(0, 2) }, string).join(`${gap()}+${gap()}`);
  const columns = () => {
    const list = rng.bool(0.6) ? rng.pick(COLUMNS) : `{${gap()}${Array.from({ length: 1 + rng.int(0, 3) }, () => rng.pick(COLUMNS)).join(" ")}${gap()}}`;
    return `${rng.bool(0.25) ? `-${gap()}` : ""}${list}${gap()}:${gap()}`;
  };
  const nearset = () => {
    const r = rng.int(0, 10);
    if (r === 0) return `^${gap()}${phrase()}`;
    if (r > 2) return phrase();
    const distance = rng.bool(0.6) ? `${gap()},${gap()}${rng.pick(["0", "1", "2", "007", "99999999999"])}` : "";
    return `NEAR${gap()}(${gap()}${Array.from({ length: 1 + rng.int(0, 3) }, phrase).join(" ")}${distance}${gap()})`;
  };
  const expr = (depth: number): string => {
    const r = rng.int(0, 10);
    if (depth > 0 && r < 5) return `${expr(depth - 1)} ${rng.pick(["AND", "OR", "NOT"])} ${expr(depth - 1)}`;
    if (depth > 0 && r < 7) return `${rng.bool(0.4) ? columns() : ""}(${gap()}${expr(depth - 1)}${gap()})`;
    return Array.from({ length: 1 + (rng.bool(0.4) ? rng.int(1, 3) : 0) }, () => (rng.bool(0.25) ? columns() : "") + nearset()).join(" ");
  };
  return gap() + expr(rng.int(0, 4)) + gap();
}

const SOUP = [
  ...WORDS, ...COLUMNS, "AND", "OR", "NOT", "NEAR", "and", "NEAR(", "nosuch", '"one two"', '""', '"', "'", "(", ")", "(", ")", "{", "}", ":", ":", ",", "+", "*", "-", "^", "2", ".", "%", "\0", "\f", "\u00a0", "\\", "AND", "OR", "NOT",
];

/** 文法に合わない問い合わせ。正しいものを 1 か所壊すか、字句を並べる。 */
function malformed(rng: SeededRng): string {
  if (rng.bool(0.5)) return Array.from({ length: 1 + rng.int(0, 8) }, () => rng.pick(SOUP)).join(rng.pick(["", " ", " "]));
  const q = wellFormed(rng);
  const at = rng.int(0, q.length + 1);
  return rng.pick([() => q.slice(0, at) + rng.pick(SOUP) + q.slice(at), () => q.slice(0, at) + q.slice(at + 1 + rng.int(0, 3)), () => q.slice(0, at)])();
}

const DOCS = Array.from({ length: 40 }, (_, i) => {
  const rng = new SeededRng(1000 + i);
  return Array.from({ length: 3 }, () => Array.from({ length: rng.int(0, 5) }, () => rng.pick([...WORDS, "and", "ne", "o"])).join(" "));
});

describe("MATCH の文法", { timeout: 60_000 }, () => {
  const seeds = process.env.FTS_QUERY_SEEDS?.split(",").map(Number) ?? [1];
  it.each(seeds)("生成した問い合わせを受け取るかどうかと、一致する行が SQLite と同じ: seed %i", async (seed) => {
    const rng = new SeededRng(seed);
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient());
    try {
      for (const sql of [
        'CREATE VIRTUAL TABLE f USING fts5(a, b, "c d")',
        `INSERT INTO f(a, b, "c d") VALUES ${DOCS.map((d) => `(${d.map((t) => `'${t}'`).join(", ")})`).join(", ")}`,
      ]) {
        oracle.exec(sql);
        await engine.run(sql);
      }
      const idsOf = (rows: readonly (readonly SqlValue[])[]) => rows.map((r) => (r[0] as { value: bigint }).value).join(",");
      const wrong: string[] = [];
      let answered = 0;
      for (let i = 0; i < 1500; i++) {
        const q = rng.bool(0.5) ? wellFormed(rng) : malformed(rng);
        const sql = `SELECT rowid FROM f WHERE ${rng.bool(0.15) ? "b" : "f"} MATCH ?1 ORDER BY rowid`;
        let expected = "誤り";
        try {
          expected = idsOf(oracle.runPlain(sql, [sqlText(q)]).rows);
          if (expected) answered++;
        } catch {}
        const actual = await engine.run(sql, [sqlText(q)]).then((r) => idsOf(r.rows), (e) => (e instanceof SqlError ? "誤り" : `${e}`));
        if (actual !== expected) wrong.push(`${sql} ${JSON.stringify(q)}: SQLite は ${expected}、D∞ は ${actual}`);
      }
      expect(wrong).toEqual([]);
      expect(answered).toBeGreaterThan(400);
    } finally {
      oracle.close();
    }
  });
});
