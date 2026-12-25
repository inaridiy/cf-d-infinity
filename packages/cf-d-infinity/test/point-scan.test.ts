// キーを 1 つしか持てない区間の走査を、点読取で読む (src/codec/index-entry.ts の solePointKey、src/exec/operators.ts の pointKeysOfScan)。
//
// 主キーか一意索引の全列を等値で決めた文は、書ける取引の中では Region に計画を送らず、取引のクライアントの点読取で読む。
// 読んだ値は取引が覚えるので、同じ行を読んでから書く文は、行を探し直さない。ここで確かめること:
// - どの区間が「キー 1 つ」か (NULL を含む一意索引の値、途中までの等値、範囲は、そうではない)
// - 主キーの書き方 (INTEGER / TEXT / 複合 / WITHOUT ROWID / DESC / NOCASE) と一意索引の種類ごとに、答えが SQLite と同じ
// - 読んだ行の UPDATE / DELETE は RPC を送らない。書かない取引 (autocommit の SELECT) と、点が多い文は Coprocessor のまま
// - 64 KiB を超える値を持つ行も読める

import { afterEach, describe, expect, it } from "vitest";
import { solePointKey } from "../src/codec/index-entry";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX, bytesToHex, encodeKeyTuple, encodeUniqueIndexPrefix, concatBytes, nextKeyAfter, prefixEnd, prefixSpan } from "../src/codec/key";
import { encodeDataKeyForPk } from "../src/codec/index-entry";
import type { TableSchema } from "../src/contracts/phase1";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";

const DDL = [
  "CREATE TABLE ipk (id INTEGER PRIMARY KEY, v TEXT)",
  "CREATE TABLE txt (id TEXT PRIMARY KEY, email TEXT, name TEXT COLLATE NOCASE, v TEXT, w TEXT)",
  "CREATE UNIQUE INDEX txt_email ON txt (email)",
  "CREATE UNIQUE INDEX txt_name ON txt (name)",
  "CREATE UNIQUE INDEX txt_lower ON txt (lower(v))",
  "CREATE UNIQUE INDEX txt_part ON txt (v) WHERE email IS NOT NULL",
  "CREATE TABLE pair (a TEXT NOT NULL, b INTEGER NOT NULL, v TEXT, PRIMARY KEY (a, b))",
  "CREATE TABLE wr (a TEXT NOT NULL, b INTEGER NOT NULL, v TEXT, PRIMARY KEY (a, b DESC)) WITHOUT ROWID",
  "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)",
];
const LOAD = [
  `INSERT INTO ipk VALUES ${Array.from({ length: 400 }, (_, i) => `(${i + 1}, 'v${i + 1}')`).join(", ")}`,
  "INSERT INTO txt VALUES ('k1', 'e1@x', 'Ann', 'One', 'w'), ('k2', NULL, 'bob', 'Two', 'w'), ('k3', NULL, 'CID', 'Three', 'w'), ('k4', 'e4@x', 'dan', 'Four', 'w')",
  "INSERT INTO pair VALUES ('x', 1, 'x1'), ('x', 2, 'x2'), ('y', 1, 'y1')",
  "INSERT INTO wr VALUES ('x', 1, 'x1'), ('x', 2, 'x2'), ('y', 1, 'y1')",
  `INSERT INTO docs VALUES (1, '${"z".repeat(100_000)}'), (2, 'small')`,
];

const clusters: SimCluster<V2CoprocessorPlan>[] = [];
afterEach(() => {
  while (clusters.length) clusters.pop()!.close();
});

async function bed() {
  const c = new SimCluster<V2CoprocessorPlan>({
    seed: 5,
    regionSpans: spansFromCuts([...tableSlotCuts([1, 2], 2), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)]),
    coprocessorRunner: runV2Coprocessor,
  });
  clusters.push(c);
  const oracle = new SqliteOracle();
  const loader = new SqlEngine(c.client);
  for (const sql of [...DDL, ...LOAD]) {
    oracle.db.exec(sql);
    await c.run(loader.run(sql));
  }
  const engine = new SqlEngine(c.newClient());
  /** 両方で流して答えを比べ、D∞ が送った RPC を種類ごとに返す。 */
  const both = async (sql: string, params: readonly SqlValue[] = []) => {
    c.resetRpcStats();
    const got = await c.run(engine.run(sql, params));
    const cmp = compareStrictResults(oracle.run(sql, params), got, { sortMode: /ORDER BY/.test(sql) ? "nosort" : "rowsort" });
    expect(cmp, `${sql}\n${cmp.diff ?? ""}`).toMatchObject({ ok: true });
    return Object.fromEntries(c.regionRpcCounts);
  };
  const table = async (name: string): Promise<TableSchema> => [...(await c.client.getCatalog()).tablesById.values()].find((t) => t.name === name)!;
  return { c, engine, oracle, both, table };
}

describe("キーを 1 つしか持てない区間", () => {
  it("主キーの全列の等値と、NULL のない一意索引の全列の等値だけが当たる", async () => {
    const { table } = await bed();
    const ipk = await table("ipk");
    const row = encodeDataKeyForPk(ipk, [sqlInt(7)]);
    expect(bytesToHex(solePointKey(ipk, undefined, prefixSpan(row))!)).toBe(bytesToHex(row));
    // 区間の終わりが接頭辞の終わりでない (範囲)、表が違う、列が足りない。
    expect(solePointKey(ipk, undefined, { startKey: row, endKey: encodeDataKeyForPk(ipk, [sqlInt(9)]) })).toBeNull();
    expect(solePointKey(await table("docs"), undefined, prefixSpan(row))).toBeNull();
    const wr = await table("wr");
    const full = encodeDataKeyForPk(wr, [sqlText("x"), sqlInt(2)]);
    expect(bytesToHex(solePointKey(wr, undefined, prefixSpan(full))!)).toBe(bytesToHex(full));
    const firstColumnOnly = full.subarray(0, full.length - encodeKeyTuple([sqlInt(2)], ["DESC"]).length);
    expect(solePointKey(wr, undefined, prefixSpan(firstColumnOnly))).toBeNull();

    const txt = await table("txt");
    const email = txt.indexes.find((i) => i.name === "txt_email")!;
    const prefix = (values: SqlValue[]) => concatBytes([encodeUniqueIndexPrefix(txt.tableId, email.indexId), encodeKeyTuple(values)]);
    // 一意索引のキーは、値の後ろに 0x00 が付く。
    expect(bytesToHex(solePointKey(txt, email, prefixSpan(prefix([sqlText("e1@x")])))!)).toBe(bytesToHex(nextKeyAfter(prefix([sqlText("e1@x")]))));
    // NULL を含む値は、行ごとに別のキーを持つ。
    expect(solePointKey(txt, email, prefixSpan(prefix([null])))).toBeNull();
    expect(solePointKey(txt, email, prefixSpan(prefix([])))).toBeNull();
    expect(solePointKey(txt, email, { startKey: prefix([sqlText("a")]), endKey: prefixEnd(prefix([sqlText("b")]))! })).toBeNull();
    // 一意でない索引と、別の索引の区間。
    const name = txt.indexes.find((i) => i.name === "txt_name")!;
    expect(solePointKey(txt, name, prefixSpan(prefix([sqlText("e1@x")])))).toBeNull();
    expect(solePointKey(txt, { ...email, kind: "global" }, prefixSpan(prefix([sqlText("e1@x")])))).toBeNull();
  });
});

describe("鍵の等値の文を、書ける取引の中では点読取で読む", () => {
  it("主キーと一意索引の種類ごとに、読む・書き換える・消すの答えが SQLite と同じで、読んだ行の書込は RPC を送らない", async () => {
    const { both, oracle } = await bed();
    const shapes: [table: string, where: string, missing: string][] = [
      ["ipk", "id = 7", "id = 4000"],
      ["ipk", "rowid = 8", "rowid = -1"],
      ["txt", "id = 'k1'", "id = 'nope'"],
      ["txt", "email = 'e4@x'", "email = 'nope'"],
      // NOCASE の列は、大文字小文字の違う値でも同じ行に当たる。
      ["txt", "name = 'ANN'", "name = 'zed'"],
      // 式の一意索引と、部分一意索引 (条件に合わない行は索引にない)。
      ["txt", "lower(v) = 'four'", "lower(v) = 'five'"],
      ["txt", "v = 'One' AND email IS NOT NULL", "v = 'Two' AND email IS NOT NULL"],
      ["pair", "a = 'x' AND b = 2", "a = 'x' AND b = 9"],
      ["wr", "a = 'x' AND b = 2", "a = 'z' AND b = 1"],
      // 条件が余っている文と、鍵を IN で並べた文。
      ["ipk", "id = 9 AND v = 'v9'", "id = 9 AND v = 'other'"],
      ["ipk", "id IN (11, 12, 13, 4001)", "id IN (4002, 4003)"],
      ["txt", "id IN ('k1', 'k3', 'zz')", "id IN ('zz')"],
    ];
    await both("BEGIN");
    for (const [name, where, missing] of shapes) {
      const label = `${name} WHERE ${where}`;
      await both(`SELECT * FROM ${name} WHERE ${where}`);
      // 読んだ行を、探し直さずに書き換える (索引のない列。索引の列を変えれば、新しい値の一意性を確かめる読取が要る)。
      expect(await both(`UPDATE ${name} SET ${name === "txt" ? "w" : "v"} = 'changed' WHERE ${where} RETURNING *`), label).toEqual({});
      expect(await both(`SELECT * FROM ${name} WHERE ${where}`), label).toEqual({});
      expect(await both(`DELETE FROM ${name} WHERE ${where} RETURNING *`), label).toEqual({});
      expect(await both(`SELECT count(*) FROM ${name} WHERE ${where}`), label).toEqual({});
      // 当たらない鍵。読んだ後は、もう一度尋ねない。
      await both(`UPDATE ${name} SET ${name === "txt" ? "w" : "v"} = 'x' WHERE ${missing} RETURNING *`);
      expect(await both(`DELETE FROM ${name} WHERE ${missing} RETURNING *`), label).toEqual({});
    }
    // NULL の値は 1 つのキーに決まらない: 当たる行が複数ある。
    await both("SELECT id FROM txt WHERE email IS NULL ORDER BY id");
    await both("UPDATE txt SET w = 'n' WHERE email IS NULL RETURNING id");
    await both("COMMIT");
    for (const name of ["ipk", "txt", "pair", "wr"]) await both(`SELECT * FROM ${name} ORDER BY 1, 2`);
    oracle.close();
  });

  it("書かない取引と、鍵が 256 個を超える文は Region に任せ、書ける取引の中の数個の鍵は点読取で読む", async () => {
    const { both } = await bed();
    const many = (n: number) => Array.from({ length: n }, (_, i) => i + 1).join(", ");
    // autocommit の SELECT は書かない取引。
    expect(await both("SELECT * FROM ipk WHERE id = 7")).toEqual({ execCoprocessor: 1 });
    await both("BEGIN");
    expect(await both("SELECT * FROM ipk WHERE id = 7")).toEqual({ batchGet: 1 });
    expect(Object.keys(await both(`SELECT count(*), max(v) FROM ipk WHERE id IN (${many(256)})`))).toEqual(["batchGet"]);
    expect(Object.keys(await both(`SELECT count(*), max(v) FROM ipk WHERE id IN (${many(300)})`))).toEqual(["execCoprocessor"]);
    // 鍵で読んだ行は、その後の集約や結合の中の点読取でも答えになる。
    expect(await both("SELECT count(*) FROM ipk WHERE id IN (3, 5, 7)")).toEqual({});
    await both("ROLLBACK");
    // autocommit の UPDATE は、行を探すのと行を読むのが同じ点読取なので 1 回で済む (確定は別)。
    expect(await both("UPDATE ipk SET v = 'w' WHERE id = 7")).toMatchObject({ batchGet: 1 });
    expect(await both("SELECT * FROM ipk WHERE id = 7")).toEqual({ execCoprocessor: 1 });
  });

  it("64 KiB を超える値を持つ行も、取引の中から鍵で読み書きできる", async () => {
    const { both } = await bed();
    // 書かない取引では、Region が値を組み立てて 1 回で返す。
    expect(await both("SELECT length(body), substr(body, 1, 3) FROM docs WHERE id = 1")).toEqual({ execCoprocessor: 1 });
    await both("BEGIN");
    // 取引の中では、行を点で読んでから値を取りに行く。
    expect(await both("SELECT length(body), substr(body, 1, 3) FROM docs WHERE id = 1")).toEqual({ batchGet: 2 });
    await both("UPDATE docs SET body = body || 'tail' WHERE id = 1");
    await both("SELECT length(body), substr(body, -4) FROM docs WHERE id = 1");
    await both("DELETE FROM docs WHERE id = 2");
    await both("COMMIT");
    await both("SELECT id, length(body) FROM docs ORDER BY id");
  });
});
