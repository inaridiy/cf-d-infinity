// 関係代数 LogicalPlan IR・物理実行 PhysicalPlan IR・BoundStatement・V2CoprocessorPlan 定義。
//
// 設計:
// - すべての論理/物理ノードは不変の出力スキーマ (`schema: OutputColumn[]`) を保持する。
// - `V2CoprocessorPlan` は `contracts/phase1.ts` の `CoprocessorPlanBase` を実装し、
//   RegionDO 上で Filter / Project / PartialAgg / TopN を同期押し下げ実行できる。
// - `formatLogicalPlan` / `formatPhysicalPlan` は `EXPLAIN` / `EXPLAIN QUERY PLAN` およびテスト診断に使う。

import type { ColumnType } from "../batch";
import type { SortDirection } from "../codec/key";
import type {
  CatalogDdlMutation,
  ColumnSchema,
  CoprocessorPlanBase,
  IndexSchema,
  KeySpan,
  TableSchema,
} from "../contracts/phase1";
import type { Affinity, Collation, SqlValue } from "../value";
import type { BoundAggCall, BoundExpr } from "./expr";

// ---- 1. 共通スキーマ・ソート・射影メタデータ ----

export interface OutputColumn {
  readonly name: string;
  readonly tableName?: string;
  readonly affinity: Affinity;
  readonly collation: Collation;
  /** 列参照や明示 COLLATE に由来する照合順序を持つ場合 true (複合クエリ照合解決用)。 */
  readonly hasCollation?: boolean;
}

export interface OrderByItem {
  readonly expr: BoundExpr;
  readonly dir: SortDirection;
  readonly collation: Collation;
  readonly nulls?: "FIRST" | "LAST";
}

export interface ScanColumnSpec {
  readonly slotIndex: number;
  readonly columnId: number;
  readonly name: string;
  readonly affinity: Affinity;
  readonly collation: Collation;
  readonly isRowid: boolean;
}

export type CompoundOp = "UNION" | "UNION ALL" | "INTERSECT" | "EXCEPT";
export type JoinType = "INNER" | "LEFT" | "CROSS";
export type ConflictAction = "ABORT" | "IGNORE" | "REPLACE";

// ---- 2. 論理計画 IR (LogicalPlan) ----

export type LogicalPlan =
  | {
      readonly kind: "scan";
      readonly tableId: number;
      readonly tableName: string;
      readonly alias: string;
      readonly table: TableSchema;
      readonly columns: readonly ScanColumnSpec[];
      /** 述語押し下げパスにより付与される単一テーブル条件 (すべて AND 結合)。 */
      readonly predicates: readonly BoundExpr[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "values";
      readonly rows: readonly (readonly BoundExpr[])[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "empty";
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "filter";
      readonly input: LogicalPlan;
      readonly predicate: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "project";
      readonly input: LogicalPlan;
      readonly exprs: readonly BoundExpr[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "join";
      readonly joinType: JoinType;
      readonly left: LogicalPlan;
      readonly right: LogicalPlan;
      readonly condition?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "aggregate";
      readonly input: LogicalPlan;
      readonly groupBy: readonly BoundExpr[];
      readonly groupCollations: readonly Collation[];
      readonly aggregates: readonly BoundAggCall[];
      /** SQLite 互換: GROUP BY に含まれない裸の列式 (グループ先頭行または min/max 行から取得)。 */
      readonly bareExprs: readonly BoundExpr[];
      readonly hasGroupBy: boolean;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "sort";
      readonly input: LogicalPlan;
      readonly orderBy: readonly OrderByItem[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "limit";
      readonly input: LogicalPlan;
      readonly limit: BoundExpr;
      readonly offset?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "distinct";
      readonly input: LogicalPlan;
      /** 重複排除キーとする先頭列数 (未指定時は schema.length 全列)。SELECT DISTINCT ... ORDER BY 非選択列用。 */
      readonly keyCount?: number;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "compound";
      readonly op: CompoundOp;
      readonly left: LogicalPlan;
      readonly right: LogicalPlan;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "subquery_scan";
      readonly input: LogicalPlan;
      readonly alias: string;
      readonly schema: readonly OutputColumn[];
    };

// ---- 3. 索引カバーリング射影・Coprocessor 計画 ----

export interface IndexOutputSource {
  readonly source: "index_value" | "pk_value";
  /** index_value なら index.keyColumns 内の位置、pk_value なら table.pkColumns 内の位置。 */
  readonly index: number;
}

export interface CoprocessorPartialAggSpec {
  readonly groupBy: readonly BoundExpr[];
  readonly groupCollations: readonly Collation[];
  readonly aggregates: readonly BoundAggCall[];
  /** 単一 MIN/MAX 等に伴う裸列式 (2 段階 Partial/Final 間で勝者行の値を伝播)。 */
  readonly bareExprs?: readonly BoundExpr[];
  readonly hasGroupBy: boolean;
}

export interface CoprocessorTopNSpec {
  readonly orderBy: readonly OrderByItem[];
  readonly limit: number;
}

/** RegionDO の `runV2Coprocessor` が同期実行する押し下げ計画。 */
export interface V2CoprocessorPlan extends CoprocessorPlanBase {
  readonly kind: "v2_scan";
  readonly outputTypes: readonly ColumnType[];
  readonly scanKind: "table" | "index_covering";
  readonly table: TableSchema;
  readonly index?: IndexSchema;
  readonly exactHeaderMatched: boolean;
  readonly outputSlots: readonly number[];
  readonly indexOutputMap?: readonly IndexOutputSource[];
  readonly reverse?: boolean;
  readonly filter?: BoundExpr;
  readonly project?: readonly BoundExpr[];
  readonly partialAgg?: CoprocessorPartialAggSpec;
  readonly topN?: CoprocessorTopNSpec;
  readonly limit?: number;
  readonly maxMemoryBytes?: number;
  readonly params: readonly SqlValue[];
  readonly nowMs?: number;
}

// ---- 4. 物理計画 IR (PhysicalPlan) ----

export type PhysicalPlan =
  | {
      readonly kind: "table_scan";
      readonly table: TableSchema;
      readonly spans: readonly KeySpan[];
      /** spans が `d|slot16|tableId|0` まで固定済みなら true、広域 `d/` 走査なら false。 */
      readonly exactHeaderMatched: boolean;
      readonly outputSlots: readonly number[];
      readonly residualFilter?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "index_scan";
      readonly table: TableSchema;
      readonly index: IndexSchema;
      readonly spans: readonly KeySpan[];
      readonly reverse: boolean;
      readonly exactHeaderMatched: boolean;
      readonly outputMap: readonly IndexOutputSource[];
      readonly residualFilter?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "index_lookup";
      readonly table: TableSchema;
      readonly index: IndexSchema;
      readonly spans: readonly KeySpan[];
      readonly reverse: boolean;
      readonly exactHeaderMatched: boolean;
      readonly outputSlots: readonly number[];
      readonly residualFilter?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "coprocessor_scan";
      readonly spans: readonly KeySpan[];
      readonly coprocessorPlan: V2CoprocessorPlan;
      /** 取引内に未確定書込バッファがある場合 (RYOW) に自動切替する等価フォールバック計画。 */
      readonly fallbackPlan: PhysicalPlan;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "values";
      readonly rows: readonly (readonly BoundExpr[])[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "empty";
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "filter";
      readonly input: PhysicalPlan;
      readonly predicate: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "project";
      readonly input: PhysicalPlan;
      readonly exprs: readonly BoundExpr[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "hash_join";
      readonly joinType: "INNER" | "LEFT";
      readonly left: PhysicalPlan;
      readonly right: PhysicalPlan;
      readonly leftKeys: readonly BoundExpr[];
      readonly rightKeys: readonly BoundExpr[];
      readonly keyCollations: readonly Collation[];
      readonly keyAffinities: readonly { readonly left: Affinity | null; readonly right: Affinity | null }[];
      readonly residualCondition?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "nested_loop_join";
      readonly joinType: JoinType;
      readonly left: PhysicalPlan;
      readonly right: PhysicalPlan;
      readonly condition?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "hash_agg";
      readonly input: PhysicalPlan;
      readonly groupBy: readonly BoundExpr[];
      readonly groupCollations: readonly Collation[];
      readonly aggregates: readonly BoundAggCall[];
      readonly bareExprs: readonly BoundExpr[];
      readonly hasGroupBy: boolean;
      /** "full": 入力行から直接集約。"final": Coprocessor 部分集約の出力を最終マージ。 */
      readonly mode: "full" | "final";
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "sort";
      readonly input: PhysicalPlan;
      readonly orderBy: readonly OrderByItem[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "top_n";
      readonly input: PhysicalPlan;
      readonly orderBy: readonly OrderByItem[];
      readonly limit: number;
      readonly offset: number;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "limit";
      readonly input: PhysicalPlan;
      readonly limit: BoundExpr;
      readonly offset?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "distinct";
      readonly input: PhysicalPlan;
      readonly keyCount?: number;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "compound";
      readonly op: CompoundOp;
      readonly left: PhysicalPlan;
      readonly right: PhysicalPlan;
      readonly schema: readonly OutputColumn[];
    };

// ---- 5. DML / DDL / 取引制御のバインド済み文 IR (BoundStatement) ----

export interface BoundAssignment {
  readonly column: ColumnSchema;
  readonly expr: BoundExpr;
}

export interface BoundUpsertClause {
  /** ON CONFLICT (cols...) の対象スロット位置 (省略時は任意の一意/PK 衝突に一致)。 */
  readonly targetSlotIndexes?: readonly number[];
  readonly action: "NOTHING" | "UPDATE";
  /** DO UPDATE 時の代入式。列インデックス 0..S-1 が既存行、S..2S-1 が excluded 行。 */
  readonly assignments?: readonly BoundAssignment[];
  readonly where?: BoundExpr;
}

export interface BoundReturningSpec {
  readonly exprs: readonly BoundExpr[];
  readonly schema: readonly OutputColumn[];
}

export interface BoundInsertStmt {
  readonly kind: "insert";
  readonly table: TableSchema;
  readonly targetColumns: readonly ColumnSchema[];
  /** true のときは `INSERT INTO t DEFAULT VALUES`。 */
  readonly defaultValues: boolean;
  /** defaultValues=false のときの供給元クエリ (VALUES または SELECT)。 */
  readonly source?: LogicalPlan;
  readonly conflictAction: ConflictAction;
  readonly upserts: readonly BoundUpsertClause[];
  readonly returning?: BoundReturningSpec;
}

export interface BoundUpdateStmt {
  readonly kind: "update";
  readonly table: TableSchema;
  readonly alias: string;
  readonly conflictAction: ConflictAction;
  readonly assignments: readonly BoundAssignment[];
  readonly where?: BoundExpr;
  readonly orderBy?: readonly OrderByItem[];
  readonly limit?: BoundExpr;
  readonly offset?: BoundExpr;
  readonly returning?: BoundReturningSpec;
}

export interface BoundDeleteStmt {
  readonly kind: "delete";
  readonly table: TableSchema;
  readonly alias: string;
  readonly where?: BoundExpr;
  readonly orderBy?: readonly OrderByItem[];
  readonly limit?: BoundExpr;
  readonly offset?: BoundExpr;
  readonly returning?: BoundReturningSpec;
}

export type BoundStatement =
  | { readonly kind: "query"; readonly plan: LogicalPlan }
  | { readonly kind: "ddl"; readonly mutation: CatalogDdlMutation }
  | BoundInsertStmt
  | BoundUpdateStmt
  | BoundDeleteStmt
  | { readonly kind: "begin"; readonly behavior: "DEFERRED" | "IMMEDIATE" | "EXCLUSIVE" }
  | { readonly kind: "commit" }
  | { readonly kind: "rollback"; readonly savepoint?: string }
  | { readonly kind: "savepoint"; readonly name: string }
  | { readonly kind: "release"; readonly name: string }
  | { readonly kind: "explain"; readonly queryPlan: boolean; readonly inner: BoundStatement };

// ---- 6. 計画の可読整形 (EXPLAIN / デバッグ用) ----

export function formatLogicalPlan(plan: LogicalPlan, indent = 0): string {
  const pad = "  ".repeat(indent);
  switch (plan.kind) {
    case "scan":
      return `${pad}LogicalScan(${plan.tableName}${plan.alias !== plan.tableName ? ` AS ${plan.alias}` : ""}, cols=[${plan.columns.map((c) => c.name).join(",")}], preds=${plan.predicates.length})`;
    case "values":
      return `${pad}LogicalValues(rows=${plan.rows.length}, cols=${plan.schema.length})`;
    case "empty":
      return `${pad}LogicalEmpty(cols=${plan.schema.length})`;
    case "filter":
      return `${pad}LogicalFilter\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "project":
      return `${pad}LogicalProject(cols=[${plan.schema.map((c) => c.name).join(",")}])\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "join":
      return `${pad}LogicalJoin(${plan.joinType})\n${formatLogicalPlan(plan.left, indent + 1)}\n${formatLogicalPlan(plan.right, indent + 1)}`;
    case "aggregate":
      return `${pad}LogicalAggregate(groups=${plan.groupBy.length}, aggs=${plan.aggregates.length})\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "sort":
      return `${pad}LogicalSort(keys=${plan.orderBy.length})\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "limit":
      return `${pad}LogicalLimit\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "distinct":
      return `${pad}LogicalDistinct\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "compound":
      return `${pad}LogicalCompound(${plan.op})\n${formatLogicalPlan(plan.left, indent + 1)}\n${formatLogicalPlan(plan.right, indent + 1)}`;
    case "subquery_scan":
      return `${pad}LogicalSubqueryScan(${plan.alias})\n${formatLogicalPlan(plan.input, indent + 1)}`;
  }
}

export function formatPhysicalPlan(plan: PhysicalPlan, indent = 0): string {
  const pad = "  ".repeat(indent);
  switch (plan.kind) {
    case "table_scan":
      return `${pad}TableScan(${plan.table.name}, spans=${plan.spans.length}, exact=${plan.exactHeaderMatched}, slots=[${plan.outputSlots.join(",")}]${plan.residualFilter ? ", filter" : ""})`;
    case "index_scan":
      return `${pad}CoveringIndexScan(${plan.table.name}.${plan.index.name}[${plan.index.kind}], spans=${plan.spans.length}, rev=${plan.reverse}${plan.residualFilter ? ", filter" : ""})`;
    case "index_lookup":
      return `${pad}IndexLookup(${plan.table.name}.${plan.index.name}[${plan.index.kind}], spans=${plan.spans.length}, rev=${plan.reverse}${plan.residualFilter ? ", filter" : ""})`;
    case "coprocessor_scan": {
      const cp = plan.coprocessorPlan;
      const stages = [cp.scanKind === "index_covering" ? `idx:${cp.index?.name}` : `tbl:${cp.table.name}`];
      if (cp.filter) stages.push("filter");
      if (cp.project) stages.push("project");
      if (cp.partialAgg) stages.push("partialAgg");
      if (cp.topN) stages.push(`topN(${cp.topN.limit})`);
      if (cp.limit !== undefined) stages.push(`limit(${cp.limit})`);
      return `${pad}CoprocessorScan(${stages.join("->")}, spans=${plan.spans.length})`;
    }
    case "values":
      return `${pad}Values(rows=${plan.rows.length})`;
    case "empty":
      return `${pad}Empty`;
    case "filter":
      return `${pad}Filter\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "project":
      return `${pad}Project(cols=${plan.exprs.length})\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "hash_join":
      return `${pad}HashJoin(${plan.joinType}, keys=${plan.leftKeys.length})\n${formatPhysicalPlan(plan.left, indent + 1)}\n${formatPhysicalPlan(plan.right, indent + 1)}`;
    case "nested_loop_join":
      return `${pad}NestedLoopJoin(${plan.joinType})\n${formatPhysicalPlan(plan.left, indent + 1)}\n${formatPhysicalPlan(plan.right, indent + 1)}`;
    case "hash_agg":
      return `${pad}HashAgg(mode=${plan.mode}, groups=${plan.groupBy.length}, aggs=${plan.aggregates.length})\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "sort":
      return `${pad}Sort(keys=${plan.orderBy.length})\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "top_n":
      return `${pad}TopN(limit=${plan.limit}, offset=${plan.offset})\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "limit":
      return `${pad}Limit\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "distinct":
      return `${pad}Distinct\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "compound":
      return `${pad}Compound(${plan.op})\n${formatPhysicalPlan(plan.left, indent + 1)}\n${formatPhysicalPlan(plan.right, indent + 1)}`;
  }
}
