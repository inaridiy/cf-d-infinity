// SQLite 5 記憶クラス・比較・親和性・Memcomparable キー符号化・統一キー空間・行バイナリ符号化の
// 境界試験および 20,000+ ペアの厳密 SQLite (`node:sqlite`) 差分試験。

import { describe, expect, it } from "vitest";
import {
  KEY_PREFIX_DATA,
  KEY_PREFIX_GLOBAL_INDEX,
  KEY_PREFIX_UNIQUE_INDEX,
  bytesEqual,
  compareBytes,
  decodeDataKeyHeader,
  decodeIndexKeyHeader,
  decodeKeyTuple,
  decodeKeyValue,
  encodeDataRowKey,
  encodeDataSlotPrefix,
  encodeDataTableSpan,
  encodeGlobalIndexKey,
  encodeIndexTableSpan,
  encodeGlobalIndexPrefix,
  encodeKeyTuple,
  encodeKeyValue,
  encodeLocalIndexKey,
  encodeLocalIndexPrefix,
  encodeOverflowChunkKey,
  encodeUniqueIndexKey,
  encodeUniqueIndexPrefix,
  nextKeyAfter,
  prefixEnd,
  HASH_SLOTS,
  hashSlotOf,
  type SortDirection,
} from "../src/codec/key";
import { decodeRow, encodeRow } from "../src/codec/row";
import {
  INT64_MAX,
  INT64_MIN,
  applyAffinity,
  asciiFold,
  columnAffinity,
  compareValues,
  sqlBlob,
  sqlInt,
  sqlNull,
  sqlReal,
  sqlText,
  storageClassOf,
  typeofValue,
  type Affinity,
  type SqlValue,
} from "../src/value";
import { SqliteOracle, strictValueEqual } from "./oracle/sqlite-oracle";
import { SeededRng } from "./sim/virtual-runtime";

/** 境界値と広範な乱数から SQLite 比較・キー符号化のテスト用プールを作る。 */
function buildDifferentialValuePool(seed: number, randomCount: number): SqlValue[] {
  const rng = new SeededRng(seed);
  const pool: SqlValue[] = [
    sqlNull(),
    // 整数境界値
    sqlInt(INT64_MIN),
    sqlInt(INT64_MIN + 1n),
    sqlInt(-9223372036854774784n), // -2^63 + 1024 (最大の負 int64 と隣接する float64)
    sqlInt(-9007199254740993n), // -(2^53 + 1)
    sqlInt(-9007199254740992n), // -2^53
    sqlInt(-9007199254740991n), // -(2^53 - 1)
    sqlInt(-2147483649n),
    sqlInt(-2147483648n),
    sqlInt(-32768n),
    sqlInt(-128n),
    sqlInt(-2n),
    sqlInt(-1n),
    sqlInt(0n),
    sqlInt(1n),
    sqlInt(2n),
    sqlInt(5n),
    sqlInt(127n),
    sqlInt(32767n),
    sqlInt(2147483647n),
    sqlInt(9007199254740991n), // 2^53 - 1
    sqlInt(9007199254740992n), // 2^53
    sqlInt(9007199254740993n), // 2^53 + 1
    sqlInt(9007199254740994n), // 2^53 + 2
    sqlInt(9223372036854774784n), // 2^63 - 1024
    sqlInt(9223372036854774785n), // 2^63 - 1023
    sqlInt(INT64_MAX - 1n),
    sqlInt(INT64_MAX),
    // REAL 境界値 (±Inf, ±0, subnormal, 2^53 / 2^63 周辺, MAX_VALUE)
    sqlReal(-Infinity),
    sqlReal(-Number.MAX_VALUE),
    sqlReal(-1e308),
    sqlReal(-9223372036854777856.0), // -2^63 - 2048
    sqlReal(-9223372036854775808.0), // -2^63 (exact)
    sqlReal(-9223372036854774784.0), // -2^63 + 1024
    sqlReal(-9007199254740994.0),
    sqlReal(-9007199254740992.0),
    sqlReal(-1.5),
    sqlReal(-1.0),
    sqlReal(-0.5),
    sqlReal(-2.2250738585072014e-308), // -min normal
    sqlReal(-2.225073858507201e-308), // -max subnormal
    sqlReal(-Number.MIN_VALUE), // -5e-324
    sqlReal(-0.0),
    sqlReal(0.0),
    sqlReal(Number.MIN_VALUE), // 5e-324
    sqlReal(2.225073858507201e-308), // max subnormal
    sqlReal(2.2250738585072014e-308), // min normal
    sqlReal(0.5),
    sqlReal(1.0),
    sqlReal(1.0 + 2 ** -15), // 中間バイト 0x00 を含む小数
    sqlReal(1.0 + 2 ** -52),
    sqlReal(1.5),
    sqlReal(5.0),
    sqlReal(9007199254740992.0), // 2^53
    sqlReal(9007199254740994.0), // 2^53 + 2
    sqlReal(9223372036854774784.0), // 2^63 - 1024
    sqlReal(9223372036854775808.0), // 2^63
    sqlReal(1e308),
    sqlReal(Number.MAX_VALUE),
    sqlReal(Infinity),
    // TEXT 境界値 (空文字、NUL、ASCII、私用領域 vs 補助面 Unicode)
    sqlText(""),
    sqlText("\0"),
    sqlText("\0\0"),
    sqlText("\0a"),
    sqlText("\x01"),
    sqlText("a"),
    sqlText("a\0"),
    sqlText("a\0\0"),
    sqlText("a\0\x01"),
    sqlText("a\0b"),
    sqlText("a\0c"),
    sqlText("a "),
    sqlText("a   "),
    sqlText("A"),
    sqlText("Z"),
    sqlText("z"),
    sqlText("Ä"),
    sqlText("ä"),
    sqlText("日本語"),
    sqlText("\uE000"), // BMP 私用領域: UTF-8 は EF 80 80
    sqlText("\uFFFF"), // UTF-8 は EF BF BF
    sqlText("\u{10000}"), // 補助面: UTF-16 では 0xD800 < 0xE000 だが UTF-8 は F0 90 80 80 > EF BF BF!
    sqlText("🚀"),
    // BLOB 境界値
    sqlBlob(new Uint8Array([])),
    sqlBlob(new Uint8Array([0])),
    sqlBlob(new Uint8Array([0, 0])),
    sqlBlob(new Uint8Array([0, 255])),
    sqlBlob(new Uint8Array([1])),
    sqlBlob(new Uint8Array([0x61, 0x00, 0x62])),
    sqlBlob(new Uint8Array([0xff, 0xff])),
  ];

  const scratch = new ArrayBuffer(8);
  const dv = new DataView(scratch);

  for (let i = 0; i < randomCount; i++) {
    const kind = rng.int(0, 5);
    if (kind === 0) {
      // 広範な int64 (境界付近と一様乱数を混ぜる)
      const sub = rng.int(0, 4);
      if (sub === 0) pool.push(sqlInt(rng.bigint64()));
      else if (sub === 1) pool.push(sqlInt(9007199254740992n + BigInt(rng.int(-32, 33))));
      else if (sub === 2) pool.push(sqlInt(INT64_MAX - BigInt(rng.int(0, 2048))));
      else pool.push(sqlInt(INT64_MIN + BigInt(rng.int(0, 2048))));
    } else if (kind === 1) {
      // ランダム float64 ビット列 (非正規化数・極大値・通常値すべて含む)
      dv.setUint32(0, rng.nextUint32(), false);
      dv.setUint32(4, rng.nextUint32(), false);
      const f = dv.getFloat64(0, false);
      if (!Number.isNaN(f)) pool.push(sqlReal(f));
    } else if (kind === 2) {
      // ランダム整数に近い float64
      const base = rng.int(-10000, 10000);
      pool.push(sqlReal(base + (rng.bool(0.5) ? 0 : rng.nextFloat())));
    } else if (kind === 3) {
      // NUL と補助面文字を混ぜたランダム TEXT
      const alphabet = ["\0", "\x01", " ", "A", "a", "Z", "z", "Ä", "ä", "\uE000", "\u{10000}", "あ"];
      const len = rng.int(0, 6);
      let s = "";
      for (let j = 0; j < len; j++) s += rng.pick(alphabet);
      pool.push(sqlText(s));
    } else {
      // 0x00 / 0xFF を高確率で含むランダム BLOB
      const len = rng.int(0, 8);
      const bytes = new Uint8Array(len);
      for (let j = 0; j < len; j++) {
        const r = rng.int(0, 4);
        bytes[j] = r === 0 ? 0x00 : r === 1 ? 0xff : rng.int(0, 256);
      }
      pool.push(sqlBlob(bytes));
    }
  }

  return pool;
}

describe("SqlValue storage classes, comparison, collations, and affinity", () => {
  it("normalizes NaN to null and preserves all 5 storage classes", () => {
    expect(sqlNull()).toBeNull();
    expect(sqlReal(Number.NaN)).toBeNull();
    expect(storageClassOf(sqlNull())).toBe("null");
    expect(typeofValue(sqlNull())).toBe("null");
    expect(storageClassOf(sqlInt(42n))).toBe("int");
    expect(typeofValue(sqlInt(42n))).toBe("integer");

    const negZero = sqlReal(-0.0);
    expect(negZero).not.toBeNull();
    expect(Object.is((negZero as { value: number }).value, -0)).toBe(true);
    expect(typeofValue(negZero)).toBe("real");

    expect(typeofValue(sqlText("a\0b"))).toBe("text");
    expect(typeofValue(sqlBlob(new Uint8Array([1, 2])))).toBe("blob");

    expect(() => sqlInt(INT64_MAX + 1n)).toThrow(RangeError);
    expect(() => sqlInt(INT64_MIN - 1n)).toThrow(RangeError);
    expect(() => sqlInt(1.5)).toThrow(RangeError);
  });

  it("handles exact cross-type int64/float64, UTF-8 BINARY, ASCII NOCASE, and RTRIM", () => {
    // 2^53 / 2^63 周辺の厳密比較
    expect(compareValues(sqlInt(9007199254740993n), sqlReal(9007199254740992.0))).toBe(1);
    expect(compareValues(sqlInt(9007199254740993n), sqlReal(9007199254740994.0))).toBe(-1);
    expect(compareValues(sqlInt(INT64_MAX), sqlReal(9223372036854775808.0))).toBe(-1);
    expect(compareValues(sqlInt(INT64_MAX), sqlReal(9223372036854774784.0))).toBe(1);
    expect(compareValues(sqlInt(INT64_MIN), sqlReal(-9223372036854775808.0))).toBe(0);
    expect(compareValues(sqlInt(0n), sqlReal(-0.0))).toBe(0);

    // UTF-8 バイト順: U+10000 (F0 90 80 80) > U+E000 (EE 80 80)
    expect(compareValues(sqlText("\u{10000}"), sqlText("\uE000"), "BINARY")).toBe(1);
    expect(compareValues(sqlText("a\0b"), sqlText("a\0c"), "BINARY")).toBe(-1);

    // NOCASE は ASCII 限定
    expect(compareValues(sqlText("AbC"), sqlText("aBc"), "NOCASE")).toBe(0);
    expect(compareValues(sqlText("Ä"), sqlText("ä"), "NOCASE")).not.toBe(0);
    expect(asciiFold("User_ID_Ä")).toBe("user_id_Ä");

    // RTRIM は末尾の ASCII 空白 0x20 のみ無視
    expect(compareValues(sqlText("abc   "), sqlText("abc"), "RTRIM")).toBe(0);
    expect(compareValues(sqlText("abc\t"), sqlText("abc"), "RTRIM")).toBe(1);
    expect(compareValues(sqlText("abc\0 "), sqlText("abc\0"), "RTRIM")).toBe(0);
  });

  it("matches SQLite Section 3.1 columnAffinity rules", () => {
    expect(columnAffinity("INT")).toBe("INTEGER");
    expect(columnAffinity("INTEGER")).toBe("INTEGER");
    expect(columnAffinity("TINYINT")).toBe("INTEGER");
    expect(columnAffinity("BIGINT")).toBe("INTEGER");
    expect(columnAffinity("UNSIGNED BIG INT")).toBe("INTEGER");
    expect(columnAffinity("POINT")).toBe("INTEGER"); // "INT" を含む
    expect(columnAffinity("FLOATING POINT")).toBe("INTEGER"); // INT が FLOA より優先
    expect(columnAffinity("CHARACTER(20)")).toBe("TEXT");
    expect(columnAffinity("VARCHAR(255)")).toBe("TEXT");
    expect(columnAffinity("NVARCHAR(100)")).toBe("TEXT");
    expect(columnAffinity("TEXT")).toBe("TEXT");
    expect(columnAffinity("CLOB")).toBe("TEXT");
    expect(columnAffinity("BLOB")).toBe("BLOB");
    expect(columnAffinity("")).toBe("BLOB");
    expect(columnAffinity("REAL")).toBe("REAL");
    expect(columnAffinity("DOUBLE")).toBe("REAL");
    expect(columnAffinity("DOUBLE PRECISION")).toBe("REAL");
    expect(columnAffinity("FLOAT")).toBe("REAL");
    expect(columnAffinity("NUMERIC")).toBe("NUMERIC");
    expect(columnAffinity("DECIMAL(10,5)")).toBe("NUMERIC");
    expect(columnAffinity("BOOLEAN")).toBe("NUMERIC");
    expect(columnAffinity("DATETIME")).toBe("NUMERIC");
    expect(columnAffinity("STRING")).toBe("NUMERIC");
  });

  it("matches real SQLite applyAffinity across all 5 affinities and boundary inputs", () => {
    const oracle = new SqliteOracle();
    try {
      oracle.exec("CREATE TABLE aff_t (i INTEGER, n NUMERIC, r REAL, t TEXT, b BLOB)");
      const affinities: Affinity[] = ["INTEGER", "NUMERIC", "REAL", "TEXT", "BLOB"];
      const inputs: SqlValue[] = [
        sqlNull(),
        sqlText("123"),
        sqlText("123.0"),
        sqlText("123.5"),
        sqlText("05"),
        sqlText("-0"),
        sqlText("+5"),
        sqlText(" 42 "),
        sqlText("\t\n\r\f\v42 "),
        sqlText(".5"),
        sqlText("+.5"),
        sqlText("-.5"),
        sqlText("5."),
        sqlText("+5."),
        sqlText("-5."),
        sqlText(".e5"),
        sqlText("1.e2"),
        sqlText(".5e2"),
        sqlText("1e+002"),
        sqlText("1e-002"),
        sqlText("1e+0"),
        sqlText("-0e+0"),
        sqlText("+0.0"),
        sqlText("-0.00"),
        sqlText("1e2"),
        sqlText("1e0"),
        sqlText("1.5e1"),
        sqlText("1.5e0"),
        sqlText("1e20"),
        sqlText("1e-2"),
        sqlText("1e500"),
        sqlText("-1e500"),
        sqlText("1e-400"),
        sqlText("0x10"),
        sqlText("9223372036854775807"),
        sqlText("9223372036854775808"),
        sqlText("-9223372036854775808"),
        sqlText("-9223372036854775809"),
        sqlText("9223372036854775807.0"),
        sqlText("9223372036854774784.0"),
        sqlText("-9223372036854775808.0"),
        sqlText("-9223372036854774784.0"),
        sqlText("00000000000000000000000000123"),
        sqlText("1" + "0".repeat(350)),
        sqlText("123abc"),
        sqlText("123\0"),
        sqlText(""),
        sqlText("   "),
        sqlText("."),
        sqlText("+"),
        sqlText("-"),
        sqlText("1e"),
        sqlText("1_000"),
        sqlText("\u00a0123"),
        sqlText("Inf"),
        sqlText("NaN"),
        sqlText("-0.0"),
        sqlText("0.0"),
        sqlInt(0n),
        sqlInt(123n),
        sqlInt(INT64_MAX),
        sqlInt(INT64_MIN),
        sqlReal(0.0),
        sqlReal(-0.0),
        sqlReal(123.0),
        sqlReal(123.5),
        sqlReal(9007199254740992.0),
        sqlReal(9223372036854774784.0),
        sqlReal(9223372036854775808.0),
        sqlReal(-9223372036854774784.0),
        sqlReal(-9223372036854775808.0),
        sqlReal(Infinity),
        sqlReal(-Infinity),
        sqlBlob(new Uint8Array([49, 50, 51])),
      ];

      for (const v of inputs) {
        oracle.exec("DELETE FROM aff_t");
        oracle.run("INSERT INTO aff_t VALUES (?, ?, ?, ?, ?)", [v, v, v, v, v]);
        const row = oracle.query("SELECT i, n, r, t, b FROM aff_t").rows[0]!;
        for (let col = 0; col < affinities.length; col++) {
          const aff = affinities[col]!;
          const expected = row[col]!;
          const actual = applyAffinity(v, aff);
          expect(
            strictValueEqual(expected, actual, { distinguishNegZero: true }),
            `applyAffinity(${JSON.stringify(v, (_, x) => (typeof x === "bigint" ? `${x}n` : x))}, ${aff}): expected ${JSON.stringify(expected, (_, x) => (typeof x === "bigint" ? `${x}n` : x))}, got ${JSON.stringify(actual, (_, x) => (typeof x === "bigint" ? `${x}n` : x))}`,
          ).toBe(true);
        }
      }
    } finally {
      oracle.close();
    }
  });
});

describe("Memcomparable Key Codec differential verification against real SQLite", () => {
  it("produces bit-for-bit identical encodings for mathematically equal int64 and float64", () => {
    const equalPairs: [SqlValue, SqlValue][] = [
      [sqlInt(0n), sqlReal(0.0)],
      [sqlInt(0n), sqlReal(-0.0)],
      [sqlReal(0.0), sqlReal(-0.0)],
      [sqlInt(1n), sqlReal(1.0)],
      [sqlInt(-1n), sqlReal(-1.0)],
      [sqlInt(5n), sqlReal(5.0)],
      [sqlInt(-42n), sqlReal(-42.0)],
      [sqlInt(9007199254740992n), sqlReal(9007199254740992.0)],
      [sqlInt(-9007199254740992n), sqlReal(-9007199254740992.0)],
      [sqlInt(9223372036854774784n), sqlReal(9223372036854774784.0)],
      [sqlInt(-9223372036854774784n), sqlReal(-9223372036854774784.0)],
      [sqlInt(INT64_MIN), sqlReal(-9223372036854775808.0)],
    ];
    for (const [a, b] of equalPairs) {
      expect(bytesEqual(encodeKeyValue(a, "ASC"), encodeKeyValue(b, "ASC"))).toBe(true);
      expect(bytesEqual(encodeKeyValue(a, "DESC"), encodeKeyValue(b, "DESC"))).toBe(true);
    }
  });

  it("matches SQLite total order across 20,000+ boundary and random value pairs (ASC and DESC)", () => {
    const pool = buildDifferentialValuePool(20261215, 220);
    // 280+ 値 -> 280 * 280 = 78,400 ペアの全数検証、かつ SQLite ORDER BY の完全一致を確認する!
    const oracle = new SqliteOracle();
    try {
      oracle.exec("CREATE TABLE vals (id INTEGER PRIMARY KEY, v BLOB)");
      for (let i = 0; i < pool.length; i++) {
        oracle.run("INSERT INTO vals VALUES (?, ?)", [sqlInt(BigInt(i)), pool[i]!]);
      }

      // 1. SQLite の ORDER BY v ASC から各要素の厳密な同値類ランク (0, 1, 2, ...) を取得する
      //    (同じ数値 5n と 5.0 は同じランクになる)。
      const ordered = oracle.query(
        "SELECT id, DENSE_RANK() OVER (ORDER BY v ASC) AS rnk FROM vals ORDER BY id ASC",
      ).rows;
      const sqliteRank = new Array<bigint>(pool.length);
      for (const row of ordered) {
        const id = Number((row[0] as { value: bigint }).value);
        sqliteRank[id] = (row[1] as { value: bigint }).value;
      }

      // 事前に ASC / DESC バイト列と復号結果を計算
      const ascKeys = pool.map((v) => encodeKeyValue(v, "ASC", "BINARY"));
      const descKeys = pool.map((v) => encodeKeyValue(v, "DESC", "BINARY"));

      // 各値のデコード往復検査 (ASC & DESC)
      for (let i = 0; i < pool.length; i++) {
        const v = pool[i]!;
        const decAsc = decodeKeyValue(ascKeys[i]!, 0, "ASC");
        expect(decAsc.nextOffset).toBe(ascKeys[i]!.length);
        expect(compareValues(decAsc.value, v, "BINARY")).toBe(0);

        const decDesc = decodeKeyValue(descKeys[i]!, 0, "DESC");
        expect(decDesc.nextOffset).toBe(descKeys[i]!.length);
        expect(compareValues(decDesc.value, v, "BINARY")).toBe(0);
      }

      // 全ペア (pool.length^2 > 70,000 ペア) で SQLite ランク・compareValues・ASC/DESC キー順が完全一致することを確認
      let checkedPairs = 0;
      for (let i = 0; i < pool.length; i++) {
        const ri = sqliteRank[i]!;
        const vi = pool[i]!;
        const ai = ascKeys[i]!;
        const di = descKeys[i]!;
        for (let j = 0; j < pool.length; j++) {
          const rj = sqliteRank[j]!;
          const expectedCmp: -1 | 0 | 1 = ri < rj ? -1 : ri > rj ? 1 : 0;

          const valCmp = compareValues(vi, pool[j]!, "BINARY");
          if (valCmp !== expectedCmp) {
            throw new Error(`compareValues mismatch at (${i}, ${j}): expected ${expectedCmp}, got ${valCmp}`);
          }
          const ascCmp = compareBytes(ai, ascKeys[j]!);
          if (ascCmp !== expectedCmp) {
            throw new Error(`ASC key order mismatch at (${i}, ${j}): expected ${expectedCmp}, got ${ascCmp}`);
          }
          const descCmp = compareBytes(di, descKeys[j]!);
          if (descCmp !== -expectedCmp) {
            throw new Error(`DESC key order mismatch at (${i}, ${j}): expected ${-expectedCmp}, got ${descCmp}`);
          }
          checkedPairs++;
        }
      }
      expect(checkedPairs).toBeGreaterThan(20_000);
    } finally {
      oracle.close();
    }
  });

  it("matches SQLite NOCASE and RTRIM collation ordering", () => {
    const oracle = new SqliteOracle();
    try {
      const texts = [
        "",
        " ",
        "  ",
        "a",
        "A",
        "a ",
        "A  ",
        "a\t",
        "a\0",
        "a\0 ",
        "ab",
        "AB",
        "Ä",
        "ä",
        "\uE000",
        "\u{10000}",
        "\u{10000}A",
        "\u{10000}a",
      ];
      oracle.exec("CREATE TABLE txts (id INTEGER PRIMARY KEY, s TEXT)");
      for (let i = 0; i < texts.length; i++) {
        oracle.run("INSERT INTO txts VALUES (?, ?)", [sqlInt(BigInt(i)), sqlText(texts[i]!)]);
      }

      for (const coll of ["NOCASE", "RTRIM"] as const) {
        const rows = oracle.query(
          `SELECT id, DENSE_RANK() OVER (ORDER BY s COLLATE ${coll} ASC) FROM txts ORDER BY id ASC`,
        ).rows;
        const ranks = rows.map((r) => (r[1] as { value: bigint }).value);
        const keys = texts.map((s) => encodeKeyValue(sqlText(s), "ASC", coll));
        for (let i = 0; i < texts.length; i++) {
          for (let j = 0; j < texts.length; j++) {
            const exp = ranks[i]! < ranks[j]! ? -1 : ranks[i]! > ranks[j]! ? 1 : 0;
            expect(compareValues(sqlText(texts[i]!), sqlText(texts[j]!), coll)).toBe(exp);
            expect(compareBytes(keys[i]!, keys[j]!)).toBe(exp);
          }
        }
      }
    } finally {
      oracle.close();
    }
  });

  it("preserves exact prefix-free tuple order with mixed ASC/DESC columns and embedded NULs", () => {
    const rng = new SeededRng(9999);
    const trickyCol1: SqlValue[] = [
      sqlNull(),
      sqlInt(0n),
      sqlReal(1.0),
      sqlReal(1.0 + 2 ** -15),
      sqlInt(9007199254740993n),
      sqlReal(9007199254740992.0),
      sqlText(""),
      sqlText("\0"),
      sqlText("a"),
      sqlText("a\0"),
      sqlText("a\0\0"),
      sqlText("a\x01"),
      sqlBlob(new Uint8Array([0])),
      sqlBlob(new Uint8Array([0, 0])),
    ];
    const dirs: SortDirection[] = ["ASC", "DESC", "ASC"];
    const tuples: SqlValue[][] = [];
    for (let i = 0; i < 200; i++) {
      tuples.push([rng.pick(trickyCol1), rng.pick(trickyCol1), rng.pick(trickyCol1)]);
    }

    const encoded = tuples.map((t) => encodeKeyTuple(t, dirs));
    for (let i = 0; i < tuples.length; i++) {
      const dec = decodeKeyTuple(encoded[i]!, 3, 0, dirs);
      expect(dec.nextOffset).toBe(encoded[i]!.length);
      for (let c = 0; c < 3; c++) {
        expect(compareValues(dec.values[c]!, tuples[i]![c]!, "BINARY")).toBe(0);
      }
    }

    for (let i = 0; i < tuples.length; i++) {
      for (let j = 0; j < tuples.length; j++) {
        let exp = 0;
        for (let c = 0; c < 3; c++) {
          const cmp = compareValues(tuples[i]![c]!, tuples[j]![c]!, "BINARY");
          if (cmp !== 0) {
            exp = dirs[c] === "DESC" ? -cmp : cmp;
            break;
          }
        }
        expect(compareBytes(encoded[i]!, encoded[j]!)).toBe(exp);
      }
    }
  });
});

describe("Unified v2 keyspace builders (d/, g/, u/)", () => {
  it("hashes mathematically equal values to the same slot and distributes sequential keys", () => {
    expect(hashSlotOf(sqlInt(5n))).toBe(hashSlotOf(sqlReal(5.0)));
    expect(hashSlotOf(sqlInt(0n))).toBe(hashSlotOf(sqlReal(-0.0)));
    expect(hashSlotOf(sqlInt(INT64_MIN))).toBe(hashSlotOf(sqlReal(-9223372036854775808.0)));

    const seen = new Map<number, number>();
    for (let i = 0; i < 10_000; i++) {
      const s = hashSlotOf(sqlInt(BigInt(i)));
      expect(s).toBeGreaterThanOrEqual(0);
      expect(s).toBeLessThan(HASH_SLOTS);
      seen.set(s, (seen.get(s) ?? 0) + 1);
    }
    // 10,000 個の連番は 64 個の slot の全てに、ほぼ均等 (平均 156) に入る。
    expect(seen.size).toBe(HASH_SLOTS);
    expect(Math.min(...seen.values())).toBeGreaterThan(110);
    expect(Math.max(...seen.values())).toBeLessThan(210);
  });

  it("constructs non-overlapping d/, g/, u/ keyspaces and accurate half-open prefixEnd ranges", () => {
    const slot = hashSlotOf(sqlInt(1n));
    const tableId = 7;
    const dataPrefix = encodeDataSlotPrefix(tableId, slot);
    const localIdxPrefix = encodeLocalIndexPrefix(tableId, slot, 1);
    const globalIdxPrefix = encodeGlobalIndexPrefix(tableId, 2);
    const uniqueIdxPrefix = encodeUniqueIndexPrefix(tableId, 3);

    expect(dataPrefix[0]).toBe(KEY_PREFIX_DATA);
    expect(localIdxPrefix[0]).toBe(KEY_PREFIX_DATA);
    expect(globalIdxPrefix[0]).toBe(KEY_PREFIX_GLOBAL_INDEX);
    expect(uniqueIdxPrefix[0]).toBe(KEY_PREFIX_UNIQUE_INDEX);

    const rowKey = encodeDataRowKey(tableId, slot, [sqlInt(1n)]);
    const localKey = encodeLocalIndexKey(tableId, slot, 1, [sqlText("alice")], [sqlInt(1n)]);
    const globalKey = encodeGlobalIndexKey(tableId, 2, [sqlInt(42n)], [sqlInt(1n)]);
    const dataEnd = prefixEnd(dataPrefix)!;

    // rowKey は [dataPrefix, dataEnd) に収まり、localKey は範囲外
    expect(compareBytes(dataPrefix, rowKey)).toBe(-1);
    expect(compareBytes(rowKey, dataEnd)).toBe(-1);
    expect(compareBytes(dataEnd, localKey)).toBeLessThanOrEqual(0);

    // localKey は [localIdxPrefix, prefixEnd(localIdxPrefix)) に収まり、globalKey は別名前空間
    expect(compareBytes(localIdxPrefix, localKey)).toBe(-1);
    expect(compareBytes(localKey, prefixEnd(localIdxPrefix)!)).toBe(-1);
    expect(compareBytes(localKey, globalKey)).toBe(-1);

    expect(() => encodeLocalIndexPrefix(tableId, slot, 0)).toThrow(RangeError);
    expect(prefixEnd(new Uint8Array([]))).toBeNull();
    expect(prefixEnd(new Uint8Array([0xff, 0xff]))).toBeNull();
    expect(bytesEqual(prefixEnd(new Uint8Array([0x64, 0xff]))!, new Uint8Array([0x65]))).toBe(true);
    expect(compareBytes(rowKey, nextKeyAfter(rowKey))).toBe(-1);
  });

  it("軸 B: d/ キーは `d | tableId(4B) | slot(1B) | kind(4B)` で、表ごとの全キーが 1 つの区間に収まる", () => {
    const tableId = 0x01020304;
    const slot = 0x2b;
    const row = encodeDataRowKey(tableId, slot, [sqlInt(1n)]);
    const local = encodeLocalIndexKey(tableId, slot, 9, [sqlText("x")], [sqlInt(1n)]);
    expect(Array.from(row.subarray(0, 10))).toEqual([0x64, 0x01, 0x02, 0x03, 0x04, 0x2b, 0, 0, 0, 0]);
    expect(Array.from(local.subarray(0, 10))).toEqual([0x64, 0x01, 0x02, 0x03, 0x04, 0x2b, 0, 0, 0, 9]);
    expect(decodeDataKeyHeader(row)).toEqual({ tableId, slot, kind: 0, tupleOffset: 10 });
    expect(decodeDataKeyHeader(local)).toEqual({ tableId, slot, kind: 9, tupleOffset: 10 });
    expect(decodeDataKeyHeader(encodeGlobalIndexKey(tableId, 2, [sqlInt(1n)], [sqlInt(1n)]))).toBeUndefined();
    expect(decodeDataKeyHeader(row.subarray(0, 9))).toBeUndefined();
    expect(decodeIndexKeyHeader(encodeUniqueIndexKey(tableId, 3, [sqlInt(1n)], [sqlInt(1n)]))).toEqual({
      prefix: KEY_PREFIX_UNIQUE_INDEX,
      tableId,
      indexId: 3,
      tupleOffset: 9,
    });

    // 表 T の全 slot16 の行とローカル索引は [d|T, d|T+1) に収まり、隣の表の区間とは交わらない。
    const span = encodeDataTableSpan(tableId);
    expect(Array.from(span.startKey)).toEqual([0x64, 0x01, 0x02, 0x03, 0x04]);
    expect(Array.from(span.endKey)).toEqual([0x64, 0x01, 0x02, 0x03, 0x05]);
    const inSpan = (s: { startKey: Uint8Array; endKey: Uint8Array }, k: Uint8Array) =>
      compareBytes(s.startKey, k) <= 0 && compareBytes(k, s.endKey) < 0;
    const sampleBlob = new Uint8Array(16).fill(0xab);
    for (const s16 of [0, 1, 0x3f, 0xff]) {
      expect(inSpan(span, encodeDataRowKey(tableId, s16, [sqlInt(-5n)]))).toBe(true);
      expect(inSpan(span, encodeLocalIndexKey(tableId, s16, 0xffff_fffe, [null], [sqlText("z")]))).toBe(true);
      expect(() => encodeLocalIndexKey(tableId, s16, 0, [null], [sqlText("z")])).toThrow(RangeError);
      expect(inSpan(span, encodeOverflowChunkKey(encodeDataRowKey(tableId, s16, [sqlInt(-5n)]), sampleBlob, 0))).toBe(true);
      expect(inSpan(encodeDataTableSpan(tableId + 1), encodeDataRowKey(tableId, s16, [sqlInt(1n)]))).toBe(false);
      expect(inSpan(encodeDataTableSpan(tableId - 1), encodeDataRowKey(tableId, s16, [sqlInt(1n)]))).toBe(false);
    }
    expect(bytesEqual(encodeDataTableSpan(tableId).endKey, encodeDataTableSpan(tableId + 1).startKey)).toBe(true);
    expect(Array.from(encodeDataTableSpan(0xffff_ffff).endKey)).toEqual([0x65]);
    // g/・u/ の表区間も表ごとに閉じる。
    const g = encodeIndexTableSpan("global", tableId);
    expect(inSpan(g, encodeGlobalIndexKey(tableId, 0xffff_ffff, [sqlText("a")], [sqlInt(1n)]))).toBe(true);
    expect(inSpan(g, encodeGlobalIndexKey(tableId + 1, 1, [sqlText("a")], [sqlInt(1n)]))).toBe(false);
    expect(inSpan(encodeIndexTableSpan("unique", tableId), encodeUniqueIndexKey(tableId, 1, [null], [sqlInt(1n)]))).toBe(true);
    // slot の接頭辞は表の区間の中で slot の順に並ぶ。
    expect(compareBytes(encodeDataSlotPrefix(tableId, 1), encodeDataSlotPrefix(tableId, 2))).toBe(-1);
    expect(compareBytes(encodeDataSlotPrefix(tableId, 0xff, 7), span.endKey)).toBe(-1);
    expect(() => encodeDataSlotPrefix(tableId, 0x100)).toThrow(RangeError);
  });

  it("enforces SQLite UNIQUE semantics (non-NULL keys collide; NULLs stay distinct per PK)", () => {
    // 非 NULL 一意キー: 異なる PK でも (5n, "x") と (5.0, "x") は完全に同一キーへ写像される
    const u1 = encodeUniqueIndexKey(10, 1, [sqlInt(5n), sqlText("x")], [sqlInt(1n)]);
    const u2 = encodeUniqueIndexKey(10, 1, [sqlReal(5.0), sqlText("x")], [sqlInt(2n)]);
    expect(bytesEqual(u1, u2)).toBe(true);

    // 1 つでも NULL を含む場合: 異なる PK ごとに別キーとなり複数 NULL 挿入を許容する
    const un1 = encodeUniqueIndexKey(10, 1, [sqlNull(), sqlText("x")], [sqlInt(1n)]);
    const un2 = encodeUniqueIndexKey(10, 1, [sqlNull(), sqlText("x")], [sqlInt(2n)]);
    expect(bytesEqual(un1, un2)).toBe(false);
    expect(compareBytes(un1, un2)).toBe(-1);

    const un3 = encodeUniqueIndexKey(10, 1, [sqlInt(5n), sqlNull()], [sqlInt(1n)]);
    const un4 = encodeUniqueIndexKey(10, 1, [sqlInt(5n), sqlNull()], [sqlInt(2n)]);
    expect(bytesEqual(un3, un4)).toBe(false);
  });
});

describe("Lossless binary row codec (encodeRow / decodeRow)", () => {
  it("roundtrips all storage classes, edge values, and 2,000 randomized rows verbatim", () => {
    const boundaryRow: SqlValue[] = [
      sqlNull(),
      sqlInt(0n),
      sqlInt(1n),
      sqlInt(-1n),
      sqlInt(-128n),
      sqlInt(127n),
      sqlInt(-129n),
      sqlInt(128n),
      sqlInt(-32768n),
      sqlInt(32767n),
      sqlInt(-32769n),
      sqlInt(32768n),
      sqlInt(-2147483648n),
      sqlInt(2147483647n),
      sqlInt(-2147483649n),
      sqlInt(2147483648n),
      sqlInt(INT64_MIN),
      sqlInt(INT64_MAX),
      sqlReal(-0.0),
      sqlReal(0.0),
      sqlReal(Infinity),
      sqlReal(-Infinity),
      sqlReal(Number.MIN_VALUE),
      sqlReal(Number.MAX_VALUE),
      sqlReal(Math.PI),
      sqlText(""),
      sqlText("a\0b\0c"),
      sqlText("日本語🚀\uE000\u{10000}"),
      sqlBlob(new Uint8Array([])),
      sqlBlob(new Uint8Array([0, 1, 127, 128, 255])),
    ];
    const encoded = encodeRow(boundaryRow);
    const decoded = decodeRow(encoded);
    expect(decoded.length).toBe(boundaryRow.length);
    for (let i = 0; i < boundaryRow.length; i++) {
      expect(strictValueEqual(boundaryRow[i]!, decoded[i]!, { distinguishNegZero: true })).toBe(true);
    }

    // 空行・多列行 (200 列)・NaN 正規化
    expect(decodeRow(encodeRow([]))).toEqual([]);
    const wide = Array.from({ length: 200 }, (_, i) => sqlInt(BigInt(i)));
    expect(decodeRow(encodeRow(wide))).toEqual(wide);
    expect(decodeRow(encodeRow([{ tag: "real", value: Number.NaN }]))).toEqual([null]);

    // 2,000 行のランダム行ラウンドトリップ
    const pool = buildDifferentialValuePool(7777, 150);
    const rng = new SeededRng(8888);
    for (let r = 0; r < 2000; r++) {
      const cols = rng.int(0, 10);
      const row = Array.from({ length: cols }, () => rng.pick(pool));
      const dec = decodeRow(encodeRow(row));
      expect(dec.length).toBe(row.length);
      for (let c = 0; c < row.length; c++) {
        expect(strictValueEqual(row[c]!, dec[c]!, { distinguishNegZero: true })).toBe(true);
      }
    }
  });

  it("rejects corrupted, truncated, or trailing-byte row payloads", () => {
    const valid = encodeRow([sqlInt(1000n), sqlText("hello"), sqlBlob(new Uint8Array([1, 2, 3]))]);
    expect(() => decodeRow(valid.subarray(0, valid.length - 1))).toThrow();
    expect(() => decodeRow(new Uint8Array([...valid, 0x00]))).toThrow();
    expect(() => decodeRow(new Uint8Array([1, 0xfe]))).toThrow();
  });

  it("hashes hashSlotOf consistently under NOCASE and RTRIM collations and guards out-of-range int64", () => {
    expect(hashSlotOf(sqlText("Alice"), "NOCASE")).toBe(hashSlotOf(sqlText("alice"), "NOCASE"));
    expect(hashSlotOf(sqlText("ALICE"), "NOCASE")).toBe(hashSlotOf(sqlText("alice"), "NOCASE"));
    expect(hashSlotOf(sqlText("foo   "), "RTRIM")).toBe(hashSlotOf(sqlText("foo"), "RTRIM"));
    // 非 ASCII 文字は SQLite 準拠の ASCII-only NOCASE のため畳み込まない
    expect(encodeKeyValue(sqlText("É"), "ASC", "NOCASE")).not.toEqual(encodeKeyValue(sqlText("é"), "ASC", "NOCASE"));
    // 範囲外 int64 生オブジェクトを encodeKeyValue が安全に拒否する
    expect(() => encodeKeyValue({ tag: "int", value: INT64_MAX + 1n })).toThrow(RangeError);
    expect(() => encodeKeyValue({ tag: "int", value: INT64_MIN - 1n })).toThrow(RangeError);
  });

  it("preserves leading UTF-8 BOM (U+FEFF) in row and key codecs", () => {
    const bom = sqlText("\ufeffabc");
    expect(decodeRow(encodeRow([bom]))).toEqual([bom]);
    const enc = encodeKeyTuple([bom], ["ASC"], ["BINARY"]);
    expect(decodeKeyTuple(enc, 1, 0, ["ASC"]).values).toEqual([bom]);
  });
});
