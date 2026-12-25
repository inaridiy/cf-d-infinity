// 行と索引エントリの符号化規約 (`src/codec/index-entry.ts`) の試験。規則 1 / 不変条件 I5。
//
// DML (行の書込・一意性検査)・Coprocessor (行の復号・索引からの行キー復元)・DDL の backfill (`src/meta/ddl-kv.ts`) は
// すべてこの単一規約 (`src/codec/index-entry.ts`) を共有する。
// 期待値は `codec/key.ts` の素の関数で別に組み立てる (実装に依らない)。

import { describe, expect, it } from "vitest";
import {
  decodeFullTableRow,
  encodeDataKeyForRow,
  encodeDataKeyForUniquePayload,
  encodeIndexKeyAndPayload,
} from "../src/codec/index-entry";
import {
  encodeDataRowKey,
  encodeGlobalIndexKey,
  encodeLocalIndexKey,
  encodeUniqueIndexKey,
  hashSlotOf,
} from "../src/codec/key";
import { encodeRow } from "../src/codec/row";
import type { ColumnSchema, IndexSchema, IndexKind, RowidMode, TableSchema } from "../src/contracts/phase1";
import { indexEntry } from "../src/meta/ddl-kv";
import { sqlInt, sqlReal, sqlText, type Collation, type SqlValue } from "../src/value";

type ColSpec = { name: string; collation?: Collation; defaultValue?: SqlValue };

/** 表を組み立てる。最後の列は `ADD COLUMN` で足した列として既定値を持つ。 */
function makeTable(rowidMode: RowidMode, pk: { slot: number; dir: "ASC" | "DESC" }[]): TableSchema {
  const cols: ColSpec[] = [
    { name: "k", collation: "NOCASE" },
    { name: "a" },
    { name: "b", collation: "RTRIM" },
    { name: "added", defaultValue: sqlText("dflt") },
  ];
  const base = rowidMode === "hidden_rowid" ? 1 : 0;
  const columns: ColumnSchema[] = cols.map((c, i) => ({
    columnId: i + 1,
    name: c.name,
    slotIndex: base + i,
    declaredType: "",
    affinity: "BLOB",
    collation: c.collation ?? "BINARY",
    notNull: false,
    defaultValue: c.defaultValue ?? null,
  }));
  const physicalSlots = [
    ...(base ? [{ slotIndex: 0, columnId: 0, dropped: false, defaultValue: null }] : []),
    ...columns.map((c) => ({ slotIndex: c.slotIndex, columnId: c.columnId, dropped: false, defaultValue: c.defaultValue })),
  ];
  const spec = (slot: number, dir: "ASC" | "DESC" = "ASC") => {
    const c = columns.find((x) => x.slotIndex === slot);
    return { columnId: c?.columnId ?? 0, slotIndex: slot, dir, collation: c?.collation ?? "BINARY" };
  };
  const index = (indexId: number, kind: IndexKind, slots: [number, "ASC" | "DESC"][]): IndexSchema => ({
    indexId,
    tableId: 7,
    name: `i${indexId}`,
    kind,
    state: "public",
    keyColumns: slots.map(([s, d]) => spec(s, d)),
  });
  return {
    tableId: 7,
    name: "t",
    rowidMode,
    pkColumns: pk.map((p) => spec(p.slot, p.dir)),
    columns,
    physicalSlots,
    indexes: [
      index(11, "local", [[base + 1, "DESC"], [base + 2, "ASC"]]),
      index(12, "global", [[base + 2, "ASC"], [base + 3, "DESC"]]),
      index(13, "unique", [[base + 1, "ASC"], [base + 3, "ASC"]]),
      index(14, "unique", [[base + 0, "DESC"]]),
    ],
  };
}

const tables: Record<string, TableSchema> = {
  hidden_rowid: makeTable("hidden_rowid", [{ slot: 0, dir: "ASC" }]),
  without_rowid: makeTable("without_rowid", [{ slot: 0, dir: "DESC" }, { slot: 2, dir: "ASC" }]),
  ipk: makeTable("ipk", [{ slot: 1, dir: "ASC" }]),
};

/** `codec/key.ts` の素の関数で組み立てた期待値。 */
function expected(table: TableSchema, index: IndexSchema, slots: readonly SqlValue[]) {
  const iv = index.keyColumns.map((c) => slots[c.slotIndex]!);
  const pv = table.pkColumns.map((c) => slots[c.slotIndex]!);
  const tail = [
    iv,
    pv,
    index.keyColumns.map((c) => c.dir),
    table.pkColumns.map((c) => c.dir),
    index.keyColumns.map((c) => c.collation),
    table.pkColumns.map((c) => c.collation),
  ] as const;
  if (index.kind === "local") {
    const slot = hashSlotOf(pv[0]!, table.pkColumns[0]!.collation);
    return { key: encodeLocalIndexKey(7, slot, index.indexId, ...tail), value: encodeRow(iv) };
  }
  if (index.kind === "global") return { key: encodeGlobalIndexKey(7, index.indexId, ...tail), value: encodeRow(iv) };
  return { key: encodeUniqueIndexKey(7, index.indexId, ...tail), value: encodeRow([...iv, ...pv]) };
}

const rows: SqlValue[][] = [
  [sqlInt(1), sqlText("Key"), sqlInt(5), sqlText("x  ")],
  [sqlInt(-9), sqlText("key"), null, sqlReal(2.5)],
  [sqlInt(3), null, sqlText("b"), null],
];

describe.each(Object.entries(tables))("%s", (_name, table) => {
  const width = table.physicalSlots.length;
  // 最後の物理スロット (ADD COLUMN の列) を持たない旧い行と、全スロットを持つ行の両方を試す。
  const encodedRows = rows.flatMap((r) => {
    const full = r.slice(0, width - 1);
    return [encodeRow(full), encodeRow([...full, sqlText("explicit")])];
  });

  it("decodeFullTableRow は欠けた末尾スロットを既定値で補う", () => {
    const short = decodeFullTableRow(table, encodeRow(rows[0]!.slice(0, width - 1)));
    expect(short).toHaveLength(width);
    expect(short[width - 1]).toEqual(sqlText("dflt"));
    const full = decodeFullTableRow(table, encodeRow([...rows[0]!.slice(0, width - 1), sqlInt(9)]));
    expect(full[width - 1]).toEqual(sqlInt(9));
  });

  it.each(table.indexes.map((i) => [i.kind, i] as const))(
    "%s 索引: 素の符号化・DDL の backfill と同じバイト列になる",
    (_kind, index) => {
      for (const encoded of encodedRows) {
        const slots = decodeFullTableRow(table, encoded);
        const want = expected(table, index, slots);
        const got = encodeIndexKeyAndPayload(table, index, slots);
        expect(got).not.toBeNull();
        expect(got!.key).toEqual(want.key);
        expect(got!.value).toEqual(want.value);
        const ddl = indexEntry(table, index, encoded);
        expect(ddl).not.toBeNull();
        expect(ddl!.key).toEqual(want.key);
        expect(ddl!.value).toEqual(want.value);
      }
    },
  );

  it("一意索引の値から復元した行キーは行から作った行キーと同じ", () => {
    for (const encoded of encodedRows) {
      const slots = decodeFullTableRow(table, encoded);
      const pv = table.pkColumns.map((c) => slots[c.slotIndex]!);
      const dataKey = encodeDataRowKey(
        7,
        hashSlotOf(pv[0]!, table.pkColumns[0]!.collation),
        pv,
        table.pkColumns.map((c) => c.dir),
        table.pkColumns.map((c) => c.collation),
      );
      expect(encodeDataKeyForRow(table, slots)).toEqual(dataKey);
      for (const index of table.indexes.filter((i) => i.kind === "unique")) {
        const ent = encodeIndexKeyAndPayload(table, index, slots);
        expect(ent).not.toBeNull();
        expect(encodeDataKeyForUniquePayload(table, index, ent!.value)).toEqual(dataKey);
        expect(ent!.hasNull).toBe(index.keyColumns.some((c) => slots[c.slotIndex] === null));
      }
    }
  });

  it("部分索引: 述語を満たさない行では encodeIndexKeyAndPayload / indexEntry が null を返す", () => {
    const base = table.indexes[0]!;
    const partial = {
      ...base,
      whereExpr: {
        kind: "binary" as const,
        op: "=" as const,
        left: { kind: "col" as const, index: 1, affinity: "INTEGER" as const, collation: "BINARY" as const },
        right: { kind: "literal" as const, value: sqlInt(1) },
      },
    };
    const [r0, r1] = encodedRows;
    const s0 = decodeFullTableRow(table, r0!);
    const s1 = decodeFullTableRow(table, r1!);
    const match0 = s0[1]?.tag === "int" && s0[1].value === 1n;
    const match1 = s1[1]?.tag === "int" && s1[1].value === 1n;
    expect(encodeIndexKeyAndPayload(table, partial, s0) !== null).toBe(match0);
    expect(indexEntry(table, partial, r0!) !== null).toBe(match0);
    expect(encodeIndexKeyAndPayload(table, partial, s1) !== null).toBe(match1);
    expect(indexEntry(table, partial, r1!) !== null).toBe(match1);
  });
});
