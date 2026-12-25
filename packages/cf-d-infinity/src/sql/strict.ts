// STRICT 表の列の型。受け付ける型の名前と、値がその型に合うかの規則を 1 か所に置く (sqlite3EndTable と OP_TypeCheck)。

import { columnAffinity, type Affinity, type SqlValue } from "../value";

/** 型の名前 (大文字) ごとの、入れてよい値の種類。ANY は何でも入る。 */
const STRICT_TYPES: ReadonlyMap<string, NonNullable<SqlValue>["tag"] | "any"> = new Map([
  ["INT", "int"], ["INTEGER", "int"], ["REAL", "real"], ["TEXT", "text"], ["BLOB", "blob"], ["ANY", "any"],
]);
const VALUE_NAMES = { int: "INT", real: "REAL", text: "TEXT", blob: "BLOB" } as const;

/** STRICT 表に書けない型なら、その誤りの文言。 */
export function strictTypeProblem(tableName: string, column: { readonly name: string; readonly declaredType: string }): string | undefined {
  if (column.declaredType === "") return `missing datatype for ${tableName}.${column.name}`;
  if (STRICT_TYPES.has(column.declaredType.toUpperCase())) return undefined;
  return `unknown datatype for ${tableName}.${column.name}: "${column.declaredType}"`;
}

/** 列の親和性。STRICT 表の ANY は値を変えない (STRICT でない表では、型の名前の規則どおり NUMERIC になる)。 */
export function declaredAffinity(declaredType: string, strict: boolean): Affinity {
  return strict && declaredType.toUpperCase() === "ANY" ? "BLOB" : columnAffinity(declaredType);
}

/** 親和性を当てた後の値が、STRICT 表の列の型に合うか。NULL はどの型にも合う (断るのは NOT NULL の仕事)。 */
export function fitsStrictType(declaredType: string, value: SqlValue): boolean {
  const want = STRICT_TYPES.get(declaredType.toUpperCase());
  return value === null || want === "any" || value.tag === want;
}

export function strictValueError(tableName: string, column: { readonly name: string; readonly declaredType: string }, value: NonNullable<SqlValue>): string {
  return `cannot store ${VALUE_NAMES[value.tag]} value in ${column.declaredType.toUpperCase()} column ${tableName}.${column.name}`;
}
