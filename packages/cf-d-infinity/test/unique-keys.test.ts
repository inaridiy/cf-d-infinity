// 照合順序のキーの検査 (docs/design-unique-keys.md の段 0 の (a))。node:sqlite (シミュレータのシャードの SQLite) と sql.js (Worker の
// SQLite) で流す。手元の workerd の DO の SQLite では test/unique-keys-workerd.test.ts が流す。部品と比べ方は test/unique-keys.ts にある。
//
// 段 1 で、キーの関数 (src/unique-keys.ts の uniqueKey) が入った。参照の実装 (referenceKey) と並べて比べる。参照の実装は残し、わざと
// 壊した実装 (BROKEN) が落ちることも、比べ方の確かめとして残す。本物の関数を 3 通りに壊したもの (BROKEN_LIVE) も落ちること
// (検査が本物の関数のその部分を見ていること) を確かめる。
import initSqlJs from "sql.js";
import { beforeAll, describe, expect, it } from "vitest";
import { uniqueKeys } from "../src/unique-keys";
import { BROKEN, BROKEN_LIVE, collect, corpus, engineDifferences, judgeAll, liveKey, nodeEngine, referenceKey, setups, sqljsEngine } from "./unique-keys";

describe("the collation key oracle, on node:sqlite and sql.js", () => {
  const values = corpus();
  const results = new Map<string, Awaited<ReturnType<typeof collect>>>();
  beforeAll(async () => {
    const SQL = await initSqlJs();
    for (const e of [nodeEngine(), sqljsEngine(SQL)]) results.set(e.name, await collect(e, values));
  });

  it("stores every value as it was written", () => {
    for (const r of results.values()) expect(r.loaded).toEqual([]);
  });

  it("sees the UNIQUE index and = agree on each engine", () => {
    for (const r of results.values()) expect(r.self).toEqual([]);
  });

  it("sees the same classes on both engines", () => {
    const [a, b] = [...results.entries()];
    expect(setups(values).flatMap((s) => engineDifferences(a![0], a![1].classes.get(s.name)!, b![0], b![1].classes.get(s.name)!, s))).toEqual([]);
  });

  it("passes the reference key function", () => {
    for (const [name, r] of results) expect(judgeAll(referenceKey, name, r.classes, values)).toEqual([]);
  });

  it("passes the key function of src/unique-keys.ts", () => {
    for (const [name, r] of results) expect(judgeAll(liveKey, name, r.classes, values)).toEqual([]);
  });

  for (const [how, key] of Object.entries(BROKEN)) {
    it(`rejects a key function broken by ${how}`, () => {
      for (const [name, r] of results) {
        const problems = judgeAll(key, name, r.classes, values);
        console.log(`UNIQUE-KEYS ${name} rejects "${how}": ${problems.length} findings, first: ${problems[0]}`);
        expect(problems.length, `${how} on ${name}`).toBeGreaterThan(0);
      }
    });
  }

  for (const [how, key] of Object.entries(BROKEN_LIVE)) {
    it(`rejects the key function of src/unique-keys.ts broken by ${how}`, () => {
      for (const [name, r] of results) {
        const problems = judgeAll(key, name, r.classes, values);
        console.log(`UNIQUE-KEYS ${name} rejects the live key broken by "${how}": ${problems.length} findings, first: ${problems[0]}`);
        expect(problems.length, `${how} on ${name}`).toBeGreaterThan(0);
      }
    });
  }

  it("reports the size of each setup", () => {
    for (const [name, r] of results) {
      for (const s of setups(values)) {
        const c = r.classes.get(s.name)!;
        console.log(`UNIQUE-KEYS ${name} ${s.name}: ${c.tuples.length} values, ${c.survivors.size} kept by the UNIQUE index, ${c.pairs.size} equal pairs under =`);
      }
    }
  });
});

describe("the key change of one captured row (uniqueKeys)", () => {
  const nocase = { collations: ["NOCASE" as const] };
  const binary = { collations: ["BINARY" as const] };

  it("takes the new key and releases the old one when the normal form changes", () => {
    expect(uniqueKeys(binary, ["a"], ["A"])).toEqual({ take: '["A"]', release: '["a"]' });
    expect(uniqueKeys(nocase, ["a"], ["b"])).toEqual({ take: '["b"]', release: '["a"]' });
  });

  it("changes nothing when the normal form stays the same", () => {
    expect(uniqueKeys(nocase, ["a"], ["A"])).toEqual({ take: null, release: null });
    // INTEGER の 1 と REAL の 1.0 は、同じ値である。
    expect(uniqueKeys(binary, [1n], [1])).toEqual({ take: null, release: null });
  });

  it("has no key for an absent row, a row outside a partial index, or a tuple with NULL", () => {
    expect(uniqueKeys(binary, null, ["a"])).toEqual({ take: '["a"]', release: null });
    expect(uniqueKeys(binary, ["a"], null)).toEqual({ take: null, release: '["a"]' });
    expect(uniqueKeys({ collations: ["BINARY", "BINARY"] }, ["a", null], ["a", "b"])).toEqual({ take: '["a","b"]', release: null });
    expect(uniqueKeys(binary, [null], [null])).toEqual({ take: null, release: null });
  });
});
