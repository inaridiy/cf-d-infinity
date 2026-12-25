// ANALYZE・REINDEX・VACUUM。どれも、問い合わせの答えを変えない保守の文で、D∞ ではすることがない。
// - ANALYZE: 計画器は統計を使わない。sqlite_stat1 も作らない
// - REINDEX: 索引は行と同じ取引で保たれ、作り直しの要る状態にならない
// - VACUUM: 消した行の場所は、背景の掃除が返す
// 断ると、決まり文句として実行する道具 (マイグレーション・ORM) が動かなくなるだけなので、受けて何もしない。名前の誤りは SQLite と
// 同じに返す。ファイルを書く VACUUM INTO だけは、黙って受けると写しができたと誤解されるので断る。

import type { CatalogSnapshot } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold } from "../value";
import { unwrapSchemaObject } from "./binder-scope";
import type { Node } from "./parser";
import type { BoundStatement } from "./plan";
import { isSchemaTable } from "./pragma";

const COLLATIONS = new Set(["binary", "nocase", "rtrim"]);

export function bindMaintenance(ast: Node, catalog: CatalogSnapshot): BoundStatement {
  const known = (name: string): boolean => {
    const folded = asciiFold(name);
    if (isSchemaTable(name) || catalog.tablesByFoldedName.has(folded) || catalog.viewsByFoldedName?.has(folded)) return true;
    return [...catalog.tablesById.values()].some((t) => t.indexes.some((i) => asciiFold(i.name) === folded));
  };
  switch (ast.type) {
    case "analyze_stmt": {
      const target = ast.tables.items?.[0] as Node | undefined;
      const { schema, name } = target ? unwrapSchemaObject(target) : { schema: undefined, name: "main" };
      if (!known(name) && (schema !== undefined || asciiFold(name) !== "main")) throw new SqlError(`no such table: ${schema ? `${schema}.` : ""}${name}`);
      return { kind: "maintenance", vacuum: false };
    }
    case "reindex_stmt": {
      const target = ast.name && unwrapSchemaObject(ast.name);
      if (target && !known(target.name) && (target.schema !== undefined || !COLLATIONS.has(asciiFold(target.name))))
        throw new SqlError("unable to identify the object to be reindexed");
      return { kind: "maintenance", vacuum: false };
    }
    default: {
      if (ast.intoKw) throw new UnsupportedError("VACUUM INTO");
      if (ast.schema && asciiFold(ast.schema.name) !== "main") throw new SqlError(`unknown database ${ast.schema.name}`);
      return { kind: "maintenance", vacuum: true };
    }
  }
}
