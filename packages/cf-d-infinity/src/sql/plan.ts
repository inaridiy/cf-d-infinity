// 関係代数 LogicalPlan IR・物理実行 PhysicalPlan IR・BoundStatement・V2CoprocessorPlan 定義。
//
// 設計:
// - すべての論理/物理ノードは不変の出力スキーマ (`schema: OutputColumn[]`) を保持する。
// - `V2CoprocessorPlan` は `contracts/phase1.ts` の `CoprocessorPlanBase` を実装し、
//   RegionDO 上で Filter / Project / PartialAgg / TopN を同期押し下げ実行できる。
// - `formatLogicalPlan` / `formatPhysicalPlan` は `EXPLAIN` / `EXPLAIN QUERY PLAN` およびテスト診断に使う。

import { asciiFold } from "../value";
import type { ColumnType } from "../batch";
import type {
  ConflictAction,
  CatalogDdlMutation,
  ColumnSchema,
  CoprocessorPlanBase,
  IndexSchema,
  KeySpan,
  TableSchema,
} from "../contracts/phase1";
import type { Affinity, Collation, SortKeySpec, SqlValue } from "../value";
import type { BoundAggCall, BoundExpr } from "./expr";
import {
  compoundColumnAffinity,
  exprAffinity,
  exprCollationInfo,
  exprEquals,
  exprTypeMask,
  mapAggCallExprs,
  typeMaskOfAffinity,
  type CollationInfo,
  type CompoundArmColumn,
} from "./expr-ir";

// ---- 1. 共通スキーマ・ソート・射影メタデータ ----

/**
 * 出力列。親和性と照合は「この列を出す式」の性質 (SQLite の sqlite3ExprAffinity / sqlite3ExprCollSeq) を持つ。
 * 導出表・CTE の列として外から見たときの性質は `derivedTableColumns`、スカラー副問い合わせ・IN の右辺として
 * 見たときの性質は `subqueryResultColumn` で決める (SQLite ではこの 2 つが違う)。
 */
export interface OutputColumn {
  readonly name: string;
  readonly tableName?: string;
  /** null は親和性なし (式・集約の結果)。BLOB 親和性 (型なしの列) とは別物。 */
  readonly affinity: Affinity | null;
  readonly collation: Collation;
  /** 列参照や明示 COLLATE に由来する照合順序を持つ場合 true (複合クエリ照合解決用)。 */
  readonly hasCollation?: boolean;
  /** 照合が明示 COLLATE に由来する場合 true (IN の右辺の照合解決用)。 */
  readonly collationExplicit?: boolean;
  /** 式が返しうる型のビット集合 (`exprTypeMask`)。未指定なら親和性から決める (`typeMaskOfAffinity`)。 */
  readonly typeMask?: number;
  /** 導出表の列としての名前。`name` と違うときだけ持つ。 */
  readonly derivedName?: string;
}

export interface OrderByItem extends SortKeySpec {
  readonly expr: BoundExpr;
}

export interface BoundFtsMatch {
  /** null のときは表全体 (`docs MATCH q`)、非負整数のときは `TableSchema.columns[columnIndex]` 限定。 */
  readonly columnIndex: number | null;
  readonly query: BoundExpr;
}

/**
 * 外部コンテンツ表 (`content='t'`) の行の読み方。`plan` の出力は、元の表の rowid 列と、FTS5 表の宣言順の列。
 * 元の表や列が無いことは、SQLite と同じく列を読むまで誤りにしないので、束縛の誤りを持ち回る。
 */
export type FtsContentSource =
  | {
      readonly kind: "rows";
      readonly plan: LogicalPlan;
      /** rowid 列が本当の rowid (必ず整数) か、INTEGER 親和性の列か、それ以外か。 */
      readonly rowid: "key" | "integer" | "other";
    }
  | { readonly kind: "unreadable"; readonly error: Error };

export interface BoundFtsScore {
  readonly isRank: boolean;
  readonly weights: readonly BoundExpr[];
}

/** FTS5 スコア順ストリーム化ヒント (`ORDER BY bm25()/rank ... LIMIT K` 押し下げ用)。 */
export interface FtsScoreOrderSpec {
  /** `columns` 内の `ftsScore` 列インデックス。 */
  readonly scoreColIdx: number;
  readonly dir: SortKeySpec["dir"];
  readonly collation: Collation;
  readonly nulls?: "FIRST" | "LAST";
  /** 上位 Top-K (`limit + offset`) の目安件数。初回 `d/` 遅延取得チャンク幅の調整に使う。 */
  readonly topKHint: number;
}

export interface ScanColumnSpec {
  readonly slotIndex: number;
  readonly columnId: number;
  readonly name: string;
  readonly affinity: Affinity;
  readonly collation: Collation;
  readonly isRowid: boolean;
  /** FTS5 スコア疑似列 (`bm25()` / `rank`)。設定時は `slotIndex = -1`。 */
  readonly ftsScore?: BoundFtsScore;
  /**
   * 並べ替えの比較にだけ使う主キーの列 (`tie-order.ts` が足す)。条件や出力からは指さない。比較の結果が同じなら、値の表現は
   * 元の行と違ってよい (索引の項目の鍵から復元した値は、1 と 1.0、'a' と 'A' を区別しない) ので、索引だけで答えられる。
   */
  readonly orderOnly?: true;
}

// ---- 1b. ウィンドウ関数 ----

/** 窓専用関数 (順位・位置) と、窓として使える集約関数。 */
export type WindowFuncName =
  | "row_number"
  | "rank"
  | "dense_rank"
  | "percent_rank"
  | "cume_dist"
  | "ntile"
  | "lag"
  | "lead"
  | "first_value"
  | "last_value"
  | "nth_value"
  | "count"
  | "sum"
  | "total"
  | "avg"
  | "min"
  | "max"
  | "group_concat"
  | "json_group_array"
  | "json_group_object"
  | "jsonb_group_array"
  | "jsonb_group_object";

/**
 * 枠の端。`offset` はバインド時に定数へ評価済みの値 (ROWS は非負整数、RANGE は非負の数値)。
 * UNBOUNDED FOLLOWING を始端、UNBOUNDED PRECEDING を終端に置く枠はバインダが拒否する。
 */
export type WindowFrameBound =
  | { readonly kind: "unbounded_preceding" }
  | { readonly kind: "preceding"; readonly offset: BoundExpr }
  | { readonly kind: "current_row" }
  | { readonly kind: "following"; readonly offset: BoundExpr }
  | { readonly kind: "unbounded_following" };

/** 枠指定。`offset` は列を参照しない式で、値の検査は行があるときだけ実行時にする (SQLite と同じ)。 */
export interface WindowFrame {
  readonly units: "ROWS" | "RANGE" | "GROUPS";
  readonly start: WindowFrameBound;
  readonly end: WindowFrameBound;
  /**
   * 枠から除く行: いまの行、同順位の全部、同順位のうちいまの行以外。書いてあれば何も除かない "NO OTHERS" も持つ。SQLite は
   * EXCLUDE の書かれた枠を行ごとに数え直すので、sum() が整数か実数かが変わる (src/exec/window.ts の computeAggregate)。
   */
  readonly exclude?: "NO OTHERS" | "CURRENT ROW" | "GROUP" | "TIES";
}

/** 区分・順序・枠。式は窓ノードの入力行を指す。 */
export interface WindowSpec {
  readonly partitionBy: readonly BoundExpr[];
  readonly partitionCollations: readonly Collation[];
  readonly orderBy: readonly OrderByItem[];
  readonly frame: WindowFrame;
}

/** 1 つの窓関数呼出し。出力は窓ノードの入力列の後ろに呼出し順に並ぶ。 */
export interface WindowCall {
  readonly func: WindowFuncName;
  readonly isStar: boolean;
  readonly args: readonly BoundExpr[];
  /** 集約の FILTER (WHERE ...)。窓専用関数には付かない。 */
  readonly filter?: BoundExpr;
  /** min / max / group_concat が値の比較に使う照合 (第 1 引数の照合)。 */
  readonly collation: Collation;
  readonly spec: WindowSpec;
}

export type CompoundOp = "UNION" | "UNION ALL" | "INTERSECT" | "EXCEPT";
/** RIGHT は左右を入れ替えた LEFT になる (binder-join.ts)。 */
export type JoinType = "INNER" | "LEFT" | "CROSS" | "FULL";
/**
 * 準結合の種類 (相関副問い合わせの非相関化で作る)。出力は左の行だけ。
 * - SEMI: 鍵の一致する右の行が 1 つでもあれば左の行を 1 回出す (EXISTS / IN)。
 * - ANTI: 一致する右の行が無ければ出す (NOT EXISTS)。鍵が NULL の左の行は一致しないので出す。
 * - ANTI_NULL_AWARE: NOT IN。最後の鍵が IN の値で、それ以外は相関の鍵。相関の鍵で一致する右の行の集合を S として、
 *   S が空なら出す。左の IN 値が NULL・S に一致する値がある・S に NULL がある、のどれかなら出さない (SQLite と同じ 3 値論理)。
 */
export type SemiJoinType = "SEMI" | "ANTI" | "ANTI_NULL_AWARE";

export interface HashKeyAffinity {
  readonly left: Affinity | null;
  readonly right: Affinity | null;
}
export type { ConflictAction };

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
      /** FTS5 `WHERE ... MATCH` 条件 (AND 結合)。 */
      readonly ftsMatches?: readonly BoundFtsMatch[];
      /** バインド中に FTS5 スキャンを識別する一時 ID。 */
      readonly ftsSourceId?: number;
      /** 外部コンテンツ表を MATCH で引くときの、列の値の読み方。 */
      readonly ftsContent?: FtsContentSource;
      /**
       * 外部コンテンツ表の列のうち、文が値を読むもの (宣言順の位置。束縛の間に埋まる)。索引にある行が元の表に無いことは、
       * 列を読んだときだけ誤りになるので、列の刈込の結果ではなく文に書かれた参照で決める。
       */
      readonly ftsReadColumns?: Set<number>;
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
      /** 非相関化で作った結合。左に行が無ければ右を作らない (入れ子評価と同じく内側を評価しない)。 */
      readonly lazyBuild?: boolean;
      /** `CROSS JOIN` と書かれた結合。SQLite では書いた人が表の順を決める手段なので、読み始める表を選び直さない (join-start.ts)。 */
      readonly orderPinned?: boolean;
      readonly schema: readonly OutputColumn[];
    }
  | {
      /** 準結合 (EXISTS / NOT EXISTS / IN / NOT IN の非相関化)。鍵の比較は SQLite の `=` と同じ照合・親和性。 */
      readonly kind: "semi_join";
      readonly joinType: SemiJoinType;
      readonly left: LogicalPlan;
      readonly right: LogicalPlan;
      readonly leftKeys: readonly BoundExpr[];
      readonly rightKeys: readonly BoundExpr[];
      readonly keyCollations: readonly Collation[];
      readonly keyAffinities: readonly HashKeyAffinity[];
      /** 鍵以外の相関条件。左の行 ++ 右の行の上で評価する (ANTI_NULL_AWARE では使わない)。 */
      readonly residual?: BoundExpr;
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
      /** 並びの等しい行のどれが先でも、結果が変わらない (1 つの min / max を先頭の 1 行にしたもの)。 */
      readonly anyOrderAmongTies?: boolean;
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
      /** CTE を読む項なら、その CTE。同じ CTE を読む項は、同じ物を持つ。 */
      readonly cte?: CteUse;
      /** RETURNING の中にある、CTE を読む項。 */
      readonly inReturning?: true;
      readonly schema: readonly OutputColumn[];
    }
  | Shared<LogicalPlan>
  | {
      /**
       * 表値関数 (json_each / json_tree)。入力の 1 行ごとに引数を評価し、その行に関数の行をつなぐ。引数は入力の列を指せるので、
       * `FROM t, json_each(t.tags)` が 1 つの節になる。引数が左の表に依らなければ、入力は列のない 1 行である。
       * LEFT は、condition (出力の列の上の式) を満たす行がない入力の行を、NULL で補って残す。
       */
      readonly kind: "table_func";
      readonly input: LogicalPlan;
      readonly func: string;
      readonly args: readonly BoundExpr[];
      readonly joinType: "INNER" | "LEFT";
      readonly condition?: BoundExpr;
      /** 入力の列の後ろに出す、関数の列の番号 (JSON_EACH_COLUMNS)。使わない列は列の刈り込みで落ちる。 */
      readonly columns: readonly number[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      /** 窓関数。出力は入力の全列に続けて `calls` の結果列を並べる。入力行の並びと行数は変えない。 */
      readonly kind: "window";
      readonly input: LogicalPlan;
      readonly calls: readonly WindowCall[];
      readonly schema: readonly OutputColumn[];
    }
  | ({ readonly kind: "recursive" } & RecursiveSpec<LogicalPlan>)
  | WorkingScan;

/**
 * 再帰する CTE。`input` の行を待ち行列に入れ、1 行ずつ取り出して出力しながら `arms` で展開し、生まれた行を待ち行列に
 * 加える。`arms` は `working_scan` を 1 つ含む計画で、出力の最後に作業表の番号の列を持つ (`binder-cte.ts`)。
 */
interface RecursiveSpec<P> {
  readonly workId: number;
  readonly op: "UNION" | "UNION ALL";
  readonly input: P;
  readonly arms: readonly P[];
  /** 何行かをまとめて展開した答えが、1 行ずつ展開した答えを合わせたものになるか。 */
  readonly linear: boolean;
  /** 待ち行列から取り出す順 (省けば入れた順)。 */
  readonly orderBy?: readonly OrderByItem[];
  readonly limit?: BoundExpr;
  readonly offset?: BoundExpr;
  readonly schema: readonly OutputColumn[];
}

/**
 * 文の中で 1 度だけ実行する CTE の中身。`key` の同じ節 (同じ CTE の別の参照) は、覚えた行を読む。SQLite も、2 度以上読まれる
 * CTE は一時表に書く。参照ごとに実行すると、別々の行を見てしまう CTE に挟む:
 * - 乱数を含む CTE: `WITH pick AS (SELECT id FROM t ORDER BY random() LIMIT 1)` を 2 か所で読む文
 * - 読む順で行が変わりうる中身 (残す行の決まらない LIMIT、同じ順位の行の順で値が変わる窓関数。cte-rows.ts) を持ち、
 *   2 か所以上で読まれる CTE (`uses`): 参照ごとに読む列が違うと別の索引を読み、違う行を選ぶ
 * 何度実行しても同じ行になる CTE には挟まず、条件を中へ下ろせるままにする。
 */
export interface Shared<P> {
  readonly kind: "shared";
  readonly key: number;
  readonly input: P;
  /**
   * この CTE を読む場所の数 (束縛が進むと増える。同じ CTE の節が 1 つの数え役を分け合う)。1 か所だけなら、参照ごとの
   * 食い違いは起きないので、flatten がこの節を外す (`always` の節は外さない)。論理計画だけが持つ。
   */
  readonly uses?: { count: number };
  /** この節が、その CTE の何番目の参照か (1 から)。列の刈り込みが、全部の参照が 1 つの計画に揃っているかを確かめる。 */
  readonly ref?: number;
  /** 乱数を含む CTE。1 か所でしか読まれなくても、1 度だけ実行する。 */
  readonly always?: true;
  /**
   * 行を書きながら評価する式が読む、1 度だけ作る導出表 (dml-subqueries.ts)。作る時で中身が変わるので、読まれるのを待たずに、この節を
   * FROM に持つ副問い合わせを初めて評価する時に作る (exec/operators.ts の buildEager)。結合に直した副問い合わせでも同じ。
   */
  readonly eager?: true | undefined;
  /**
   * 列の刈り込みが決めた、覚える列 (中身の出力の位置。この節の出力の順)。どの参照も読まない列は、覚える行に入れない。
   * 同じ CTE の節は、全部が同じ中身と同じ列を持つ (optimizer-logical.ts の prunePlan)。決めていない節は、全部の列を覚える。
   */
  readonly columns?: readonly number[];
  readonly schema: readonly OutputColumn[];
}

/** 文の中の 1 つの CTE の使われ方。 */
export interface CteUse {
  /** `AS MATERIALIZED` か `AS NOT MATERIALIZED`。 */
  readonly hint?: "MATERIALIZED" | "NOT MATERIALIZED";
  /** 読む場所の数。束縛が進むと増える。 */
  refs: number;
  /** そのうち RETURNING の中にあるもの。 */
  returningRefs: number;
}

/** 再帰する CTE の腕の中で、展開する行を読む。最後の列は、待ち行列のどの行かを表す番号。 */
interface WorkingScan {
  readonly kind: "working_scan";
  readonly workId: number;
  readonly schema: readonly OutputColumn[];
}

// ---- 3. 索引カバーリング射影・Coprocessor 計画 ----

export interface IndexOutputSource {
  /**
   * index_value: 項目の値にある索引の列。pk_value: 一意索引の項目の値にある主キーの列。
   * pk_key: 一意でない索引の項目の鍵の後ろにある主キーの列。鍵からの復元は比較の結果しか保たないので、`orderOnly` の列だけに使う。
   */
  readonly source: "index_value" | "pk_value" | "pk_key";
  /** index_value なら index.keyColumns 内の位置、pk_value と pk_key なら table.pkColumns 内の位置。 */
  readonly index: number;
}

/**
 * 主キーの順に読んで上位 n 件で止まった走査の、読取集合の決め方。
 *
 * 答えは「区間の中で、主キーの順に先頭から (limit + offset) 番目の行まで」で決まる。その行より後ろに行が増えても減っても
 * 答えは変わらないので、読取集合には、どの区間も「区間の頭から、その行の主キーまで」だけを載せる。その範囲への書込は
 * 全て競合になり、その外への書込は競合にならない。行が (limit + offset) に満たなければ、区間の全体を載せる。
 */
export interface KeyOrderReadBound {
  readonly table: TableSchema;
  /**
   * 宣言した主キーの索引の項目を読んだなら、その索引。以下の「鍵」は、その索引の列になる (なければ表の主キー)。
   * 項目のキーは `鍵の符号 | 0x00`、NULL を含む鍵では `鍵の符号 | 0x01 | rowid`。
   */
  readonly index?: IndexSchema;
  /** 走査の区間。どれも 1 つの slot の行 (索引なら項目) の中にある。 */
  readonly spans: readonly KeySpan[];
  /** 1 つの値で固定された、鍵の先頭からの列の数 (どの区間の鍵も、その値の符号で始まる)。 */
  readonly fixedCols: number;
  /**
   * 鍵の各列の値を持つ ORDER BY の項の番号。固定された列より後ろに、項にない列 (-1) があれば、範囲を決められないので
   * 区間の全体を載せる。
   */
  readonly pkTerms: readonly number[];
  /** 索引の項目を読んだときの、rowid の値を持つ ORDER BY の項の番号 (なければ -1)。NULL を含む鍵の項目のキーを作るのに要る。 */
  readonly rowidTerm?: number;
  /** 主キーの大きい方から読んだ。 */
  readonly reverse: boolean;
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
  /** 入力が `orderBy[0]` に関して単調非減少であるとき true (Region 内カーソルを早期打切り可能)。 */
  readonly primaryKeyPresorted?: boolean;
  /** 入力が既に満たしている `orderBy` の先頭からの項の数 (省けば 1)。多いほど早く打ち切れる。 */
  readonly presortedKeys?: number;
}

/** IndexLookupJoin の探索先 (PK または公開済み索引。部分索引は静的述語含意時のみ) の先頭キー列への束縛元。 */
export type LookupKeySource =
  | { readonly kind: "join_key"; readonly joinKeyIdx: number }
  | { readonly kind: "const"; readonly value: SqlValue };

/** IndexLookupJoin の右側探索計画。 */
export interface JoinLookupTarget {
  readonly table: TableSchema;
  /** 未指定なら主キー (`d/`)、指定時は公開済み索引 (`local` / `global` / `unique`。部分索引は静的述語含意時のみ)。 */
  readonly index?: IndexSchema;
  /** 索引または PK の先頭から連続するキー列の束縛元 (最低 1 つは `join_key`)。 */
  readonly keySources: readonly LookupKeySource[];
  /** PK 全列または unique 索引全列が非 NULL で一意に決まるか (点 `batchGet` 可)。 */
  readonly isExactPoint: boolean;
  /** カバーリング索引時の無損失出力マップ。非カバーリングまたは PK 時は未指定。 */
  readonly coveringMap?: readonly IndexOutputSource[];
  readonly outputSlots: readonly number[];
  readonly schema: readonly OutputColumn[];
}

/** RegionDO の `runV2Coprocessor` が同期実行する押し下げ計画。 */
export interface V2CoprocessorPlan extends CoprocessorPlanBase {
  readonly kind: "v2_scan";
  readonly outputTypes: readonly ColumnType[];
  /** `index_keys` は索引エントリから復元した本体行キー (`d/...`) を 1 列の BLOB として返す。 */
  readonly scanKind: "table" | "index_covering" | "index_keys";
  /**
   * `index_keys` の走査が、2 列目に項目のキーも返す。取引が同じ区間に項目を書いているとき、Worker が、書いた項目を索引の順の
   * どこに挟むかを決めるのに使う (operators.ts の streamIndexDataKeys)。
   */
  readonly withEntryKey?: boolean;
  readonly table: TableSchema;
  readonly index?: IndexSchema;
  readonly exactHeaderMatched: boolean;
  readonly outputSlots: readonly number[];
  readonly indexOutputMap?: readonly IndexOutputSource[];
  readonly reverse?: boolean;
  /**
   * 走査の区間を、鍵の順に併合して読む (topN と一緒に使う)。区間はどれも 1 つの slot の、行 (kind = 0) か、宣言した主キーの
   * 索引の項目 (kind = indexId) の中にあり、その中は鍵の順に並んでいる。区間ごとに頭出しし、鍵のヘッダの後ろ (鍵の符号) の
   * 小さい順 (reverse なら大きい順) に取り出すので、上位 n 件は「区間の数 + n 行」で決まる。Region をまたぐ分は、Worker の
   * 上位 n 件が併合する。
   */
  readonly slotMerge?: boolean;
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
      readonly kind: "fts_scan";
      readonly table: TableSchema;
      readonly columns: readonly ScanColumnSpec[];
      readonly matches: readonly BoundFtsMatch[];
      readonly content?: { readonly source: FtsContentSource; readonly read: ReadonlySet<number> };
      readonly residualFilter?: BoundExpr;
      /** 上位 TopN から押し下げたスコア順出力指定 (`d/` を上位小チャンクから遅延取得する)。 */
      readonly scoreOrder?: FtsScoreOrderSpec;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "table_scan";
      readonly table: TableSchema;
      readonly spans: readonly KeySpan[];
      /** spans が `d|tableId|slot|0` まで固定済みなら true、広域 `d/` 走査なら false。 */
      readonly exactHeaderMatched: boolean;
      /** 先頭から等値か IN で決まっている主キーの列の数 (範囲の列は数えない)。 */
      readonly eqCols?: number;
      /** 主キー述語で範囲を絞り込んだ走査なら true (全表走査は false)。 */
      readonly narrowed?: boolean;
      /** 先頭から連続して単一定数等値で固定された主キーの列の数 (その後ろの列の順に行が並ぶ)。 */
      readonly singleValuePrefixCols?: number;
      /**
       * 主キーの先頭の列の範囲 (`id > ?`) を、slot ごとの区間にしたもの。Coprocessor にはこれを渡し、当たる行だけを読む。
       * Worker が自分で読むとき (確定していない書込と重なる、条件を Region で評価できない) は、区間ごとに RPC が要るので
       * 使わず、`spans` (表の全体) を読んで条件で落とす。
       */
      readonly slotSpans?: readonly KeySpan[];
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
      /** 先頭から連続して単一定数等値 (`=` / `IS NULL`) で固定された索引キー列数。 */
      readonly singleValuePrefixCols?: number;
      /** 上位 `TopN` が第 1 ORDER BY キー単調順を利用できるときの読取バッチ縮小ヒント (`limit + offset`)。 */
      readonly topKHint?: number;
      /** 索引キー述語または部分索引で範囲を絞り込んだ走査なら true (全件カバーリング走査は false)。 */
      readonly narrowed?: boolean;
      /** 索引の列への条件で区間が絞れている。部分索引を条件なしで読み切るときは false。 */
      readonly keyConstrained?: boolean;
      /** 先頭から等値か IN で決まっている索引の列の数 (範囲の列は数えない)。 */
      readonly eqCols?: number;
      readonly outputMap: readonly IndexOutputSource[];
      readonly residualFilter?: BoundExpr;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "index_lookup";
      readonly table: TableSchema;
      readonly index: IndexSchema;
      readonly spans: readonly KeySpan[];
      /** unique 索引の全列非 NULL 等値/IN 時の厳密点キー列 (`encodeUniqueIndexKey` 済み)。 */
      readonly pointKeys?: readonly Uint8Array[];
      /** 先頭から連続して単一定数等値 (`=` / `IS NULL`) で固定された索引キー列数。 */
      readonly singleValuePrefixCols?: number;
      /** 上位 `TopN` が第 1 ORDER BY キー単調順を利用できるときの読取バッチ縮小ヒント (`limit + offset`)。 */
      readonly topKHint?: number;
      /** 残差フィルタがなく単一 ORDER BY キー順と完全一致するときの厳密読取上限 (`limit + offset`)。 */
      readonly exactLimit?: number;
      /** 索引の列への条件で区間が絞れている。部分索引を条件なしで読み切るときは false。 */
      readonly keyConstrained?: boolean;
      /** 先頭から等値か IN で決まっている索引の列の数 (範囲の列は数えない)。 */
      readonly eqCols?: number;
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
      /**
       * 読んだ区間を、読取集合に載せない。すぐ上の上位 n 件の節 (`top_n.readBound`) が、答えを決めた範囲だけを載せる。
       * フォールバック計画に切り替わったときは、その走査が自分で全部を載せる。
       */
      readonly unrecordedReads?: boolean;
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
      readonly joinType: "INNER" | "LEFT" | "FULL" | SemiJoinType;
      /** true なら左の最初の行を読んでから右を作る (左が空なら右を評価しない)。 */
      readonly lazyBuild?: boolean;
      readonly left: PhysicalPlan;
      readonly right: PhysicalPlan;
      readonly leftKeys: readonly BoundExpr[];
      readonly rightKeys: readonly BoundExpr[];
      readonly keyCollations: readonly Collation[];
      readonly keyAffinities: readonly { readonly left: Affinity | null; readonly right: Affinity | null }[];
      readonly residualCondition?: BoundExpr;
      /** 再帰の腕の中で、右が作業表に依らない。右の表は最初の展開で 1 度だけ作る。 */
      readonly buildOnce?: boolean;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "index_lookup_join";
      /** SEMI / ANTI は左の行だけを出す (`schema` は左と同じ)。NULL を数える ANTI_NULL_AWARE は索引で引けない。 */
      readonly joinType: "INNER" | "LEFT" | Exclude<SemiJoinType, "ANTI_NULL_AWARE">;
      readonly left: PhysicalPlan;
      readonly target: JoinLookupTarget;
      /** 右側スキャン単体の残差述語 (列番号は `target.schema` 基準)。 */
      readonly rightResidualFilter?: BoundExpr;
      /** MPP (Tier 2) 変換用の右側元の物理計画。 */
      readonly rightFallback: PhysicalPlan;
      readonly leftKeys: readonly BoundExpr[];
      readonly rightKeys: readonly BoundExpr[];
      readonly keyCollations: readonly Collation[];
      readonly keyAffinities: readonly { readonly left: Affinity | null; readonly right: Affinity | null }[];
      readonly residualCondition?: BoundExpr;
      /** true のとき外側 (`left`) の行順を保って小バッチごとに即 yield する (上位 presorted TopN 用)。 */
      readonly preserveOuterOrder?: boolean;
      /** true のとき、上の演算子は、外側 (`left`) の行を必ず全部使う (外側が、上の TopN と同じ上位 n 件のとき)。 */
      readonly outerAllRead?: boolean;
      /** 再帰の腕の中なら、MPP で HashJoin に戻したときの `buildOnce`。 */
      readonly buildOnce?: boolean;
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "nested_loop_join";
      readonly joinType: JoinType;
      readonly left: PhysicalPlan;
      readonly right: PhysicalPlan;
      readonly condition?: BoundExpr;
      readonly buildOnce?: boolean;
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
      /** true なら入力が `orderBy[0]` に関して単調非減少であり、満杯かつ第 1 キーが真に悪化したら即打切りできる。 */
      readonly primaryKeyPresorted?: boolean;
      /** 入力が既に満たしている `orderBy` の先頭からの項の数 (省けば 1)。 */
      readonly presortedKeys?: number;
      /** 入力の走査が主キーの順に併合して読むとき、読取集合に載せる範囲の決め方。 */
      readonly readBound?: KeyOrderReadBound;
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
    }
  | {
      readonly kind: "table_func";
      readonly input: PhysicalPlan;
      readonly func: string;
      readonly args: readonly BoundExpr[];
      readonly joinType: "INNER" | "LEFT";
      readonly condition?: BoundExpr;
      readonly columns: readonly number[];
      readonly schema: readonly OutputColumn[];
    }
  | {
      readonly kind: "window";
      readonly input: PhysicalPlan;
      readonly calls: readonly WindowCall[];
      readonly schema: readonly OutputColumn[];
    }
  | ({ readonly kind: "recursive" } & RecursiveSpec<PhysicalPlan>)
  | WorkingScan
  | Shared<PhysicalPlan>
  | {
      /** 再帰の腕の中で作業表に依らない部分。最初の 1 回だけ読み、以後の展開では覚えた行を返す。 */
      readonly kind: "step_cache";
      readonly input: PhysicalPlan;
      readonly schema: readonly OutputColumn[];
    }
  | {
      /**
       * 並びを持つ項目の列を順に読み、行を引き、条件に当たる行を並びの順に `need` 件まで返す (OrderedFilterOperator)。
       *
       * `WHERE removed_at IS NULL AND id > ? ORDER BY id LIMIT 20` のように、並びは項目で決まるが、条件は行を読むまで分からない
       * 文に使う。項目を束で取り (最初の束は `first` 件)、その行に条件を当て、`need` 件当たれば止まる。当たりが薄くて、
       * 読む項目が `budget` を超える見込みになったら、束で読むのをやめて、`once` で答えを最初から作り直す。
       * 読む行は「当たるまでに調べる行の定数倍」か「表を 1 度 + 予算」で、往復は表の大きさに比例しない。
       *
       * 読取集合には、束を 1 つ読むたびに、その束が答えを決めた範囲 (束の上位 n 件の readBound) と、読んだ行のキーが載る。
       */
      readonly kind: "ordered_filter";
      readonly source: OrderedSource;
      /** `source` の項目の出力の、rowid の列。 */
      readonly entryRowidAt: number;
      /** 返す行の上限 (LIMIT + OFFSET)。 */
      readonly need: number;
      /** 最初の束の項目の数。 */
      readonly first: number;
      /** 束で読む項目の総数の上限。 */
      readonly budget: number;
      /**
       * 表を 1 度読んで、条件に当たる行のうち、並びの順の上位 `need` 件を返す計画 (Region も自分の上位 `need` 件だけを返す)。
       * 束の行を読むときは、この計画の読む区間を、その束の行のキー (点) に差し替える。予算を超える見込みのときは、そのまま流す。
       */
      readonly once: PhysicalPlan;
      /** 取引が、読む項目の区間に未確定の書込を持つときの計画 (束で読む前の読み方)。並びの順の上位 `need` 件を返す。 */
      readonly written: PhysicalPlan;
      readonly schema: readonly OutputColumn[];
    };

/**
 * `ordered_filter` が項目を読む出どころ。出どころが違っても、束で読む・行を引く・条件に当てる・止まる・やり直す、は同じ。
 * - key_entries: 宣言した主キーの索引の項目。slot に分かれているので、Region が slot を併合して自分の上位を返し、Worker の
 *   上位 n 件が Region をまたいで選ぶ (`top_n.readBound` と同じ読み方)。次の束は、最後の項目の鍵の先から読む。
 */
export type OrderedSource = {
  readonly kind: "key_entries";
  /** 項目の走査。束ごとに、読む区間 (spans) と件数 (topN.limit) を差し替える。 */
  readonly entries: Extract<PhysicalPlan, { kind: "coprocessor_scan" }>;
  /** 項目の並び (`entries` の出力の列で書いた ORDER BY)。行を 1 つに決める。 */
  readonly orderBy: readonly OrderByItem[];
  /** 束が答えを決めた範囲と、次の束の読み始めを決める。spans は最初の束が読む区間。 */
  readonly readBound: KeyOrderReadBound;
};

// ---- 5. DML / DDL / 取引制御のバインド済み文 IR (BoundStatement) ----

export interface BoundAssignment {
  readonly column: ColumnSchema;
  readonly expr: BoundExpr;
}

/** 束縛時に解決済みの `ON CONFLICT` 対象制約 (実行層は ID のみ比較し `WHERE` 式を持たない、規則 1)。 */
export type BoundUpsertTarget =
  | { readonly kind: "pk" }
  | { readonly kind: "index"; readonly indexId: number };

/** 行の OLD か NEW の列 1 つ (物理スロットの位置)。 */
export interface TriggerValueRef {
  readonly row: "old" | "new";
  readonly slot: number;
}

/** TRIGGER の本体の文 1 つ。refs の値を、この順に文の引数として渡す。 */
export interface BoundTriggerStep {
  readonly stmt: { readonly kind: "query"; readonly plan: LogicalPlan } | BoundInsertStmt | BoundUpdateStmt | BoundDeleteStmt;
  readonly refs: readonly TriggerValueRef[];
}

export interface BoundTrigger {
  readonly name: string;
  readonly when?: { readonly expr: BoundExpr; readonly refs: readonly TriggerValueRef[] };
  readonly steps: readonly BoundTriggerStep[];
}

/** 1 つの文が 1 行を書くたびに動かす TRIGGER。動かす順に並ぶ。 */
export interface RowTriggers {
  readonly before: readonly BoundTrigger[];
  readonly after: readonly BoundTrigger[];
}

export interface BoundUpsertClause {
  /** DO UPDATE が動かす UPDATE の TRIGGER。 */
  readonly triggers?: RowTriggers;
  /** 解決済みの対象制約 (省略時は任意の一意/PK 衝突に一致する catch-all)。 */
  readonly targetConstraint?: BoundUpsertTarget;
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
  /** 文の OR 句。書かなければ undefined で、制約ごとの ON CONFLICT 句 (なければ ABORT) に従う。 */
  readonly conflictAction?: ConflictAction;
  readonly upserts: readonly BoundUpsertClause[];
  readonly returning?: BoundReturningSpec;
  readonly triggers?: RowTriggers;
  /** FTS5 表の隠し列 (表名の列 = 命令、`rank` = その引数) の、供給元の行の中での位置。 */
  readonly ftsHidden?: { readonly command?: number; readonly rank?: number };
  readonly ftsContent?: FtsContentSource;
}

export interface BoundUpdateStmt {
  readonly kind: "update";
  readonly table: TableSchema;
  readonly alias: string;
  /** 文の OR 句。書かなければ undefined で、制約ごとの ON CONFLICT 句 (なければ ABORT) に従う。 */
  readonly conflictAction?: ConflictAction;
  /**
   * `UPDATE … FROM` の相手の表 (結合・副問い合わせを含む 1 つの計画)。あるとき、代入式と WHERE の列は
   * [対象の物理スロット 0..S-1, 相手の列 S..] の順に並ぶ。RETURNING は対象の物理スロットだけを見る。
   */
  readonly from?: LogicalPlan;
  readonly assignments: readonly BoundAssignment[];
  readonly where?: BoundExpr;
  readonly orderBy?: readonly OrderByItem[];
  readonly limit?: BoundExpr;
  readonly offset?: BoundExpr;
  readonly returning?: BoundReturningSpec;
  readonly triggers?: RowTriggers;
  /** FTS5 表の対象行の rowid を出す問い合わせ。あれば where / orderBy / limit / offset は使わない (MATCH を書けるため)。 */
  readonly targetPlan?: LogicalPlan;
  readonly ftsContent?: FtsContentSource;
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
  readonly triggers?: RowTriggers;
  /** `BoundUpdateStmt.targetPlan` と同じ。 */
  readonly targetPlan?: LogicalPlan;
  readonly ftsContent?: FtsContentSource;
}

/** 表を作り、SELECT の行を入れる。source がないのは、束縛した版に同じ名前がある時。mutation を適用すれば、断るか何もしないかになる。 */
export interface BoundCreateTableAsStmt {
  readonly kind: "create_table_as";
  readonly mutation: Extract<CatalogDdlMutation, { readonly kind: "create_table" }>;
  readonly source?: LogicalPlan;
  /** 列ごとに、値を親和性で変えずに入れるか。SQLite が型を NUM と書きながら、REAL を整数に直さずに入れる列。 */
  readonly verbatim?: readonly boolean[];
}

export type BoundStatement =
  | { readonly kind: "query"; readonly plan: LogicalPlan }
  | { readonly kind: "ddl"; readonly mutation: CatalogDdlMutation }
  /** 受けるだけの保守の文 (maintenance-statements.ts)。vacuum は取引の中で誤りになる。 */
  | { readonly kind: "maintenance"; readonly vacuum: boolean }
  | BoundCreateTableAsStmt
  | BoundInsertStmt
  | BoundUpdateStmt
  | BoundDeleteStmt
  | { readonly kind: "begin"; readonly behavior: "DEFERRED" | "IMMEDIATE" | "EXCLUSIVE" }
  | { readonly kind: "commit" }
  | { readonly kind: "rollback"; readonly savepoint?: string }
  | { readonly kind: "savepoint"; readonly name: string }
  | { readonly kind: "release"; readonly name: string }
  | { readonly kind: "explain"; readonly queryPlan: boolean; readonly inner: BoundStatement };

/**
 * `f/` の索引から読む走査か。普通の FTS5 表は、MATCH もスコアも無ければ `d/` の行をそのまま走査できる。
 * contentless 表には `d/` の行が無いので、いつも索引から読む。
 */
export function readsFtsIndex(scan: Extract<LogicalPlan, { kind: "scan" }>): boolean {
  return (
    (scan.ftsMatches?.length ?? 0) > 0 ||
    scan.columns.some((c) => c.ftsScore !== undefined) ||
    scan.table.fts?.content !== undefined
  );
}

// ---- 6. 計画の可読整形 (EXPLAIN / デバッグ用) ----

export function formatLogicalPlan(plan: LogicalPlan, indent = 0): string {
  const pad = "  ".repeat(indent);
  switch (plan.kind) {
    case "scan":
      return `${pad}LogicalScan(${plan.tableName}${plan.alias !== plan.tableName ? ` AS ${plan.alias}` : ""}, cols=[${plan.columns.map((c) => c.name).join(",")}], preds=${plan.predicates.length}${plan.ftsMatches?.length ? `, fts=${plan.ftsMatches.length}` : ""})`;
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
    case "shared":
      return `${pad}LogicalShared\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "semi_join":
      return `${pad}LogicalSemiJoin(${plan.joinType}, keys=${plan.leftKeys.length})\n${formatLogicalPlan(plan.left, indent + 1)}\n${formatLogicalPlan(plan.right, indent + 1)}`;
    case "table_func":
      return `${pad}LogicalTableFunc(${plan.func}, ${plan.joinType})\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "window":
      return `${pad}LogicalWindow(funcs=[${plan.calls.map((c) => c.func).join(",")}])\n${formatLogicalPlan(plan.input, indent + 1)}`;
    case "recursive":
      return [`${pad}LogicalRecursive(${plan.op})`, ...[plan.input, ...plan.arms].map((p) => formatLogicalPlan(p, indent + 1))].join("\n");
    case "working_scan":
      return `${pad}LogicalWorkingScan(${plan.workId})`;
  }
}

export function formatPhysicalPlan(plan: PhysicalPlan, indent = 0): string {
  const pad = "  ".repeat(indent);
  switch (plan.kind) {
    case "fts_scan":
      return `${pad}FtsScan(${plan.table.name}, matches=${plan.matches.length}, cols=[${plan.columns.map((c) => c.name).join(",")}]${plan.scoreOrder ? `, scoreOrder=${plan.scoreOrder.dir}` : ""}${plan.residualFilter ? ", filter" : ""})`;
    case "table_scan":
      return `${pad}TableScan(${plan.table.name}, spans=${plan.spans.length}, exact=${plan.exactHeaderMatched}, slots=[${plan.outputSlots.join(",")}]${plan.residualFilter ? ", filter" : ""})`;
    case "index_scan":
      return `${pad}CoveringIndexScan(${plan.table.name}.${plan.index.name}[${plan.index.kind}], spans=${plan.spans.length}, rev=${plan.reverse}${plan.residualFilter ? ", filter" : ""})`;
    case "index_lookup":
      return `${pad}IndexLookup(${plan.table.name}.${plan.index.name}[${plan.index.kind}], spans=${plan.spans.length}, rev=${plan.reverse}${plan.residualFilter ? ", filter" : ""})`;
    case "coprocessor_scan": {
      const cp = plan.coprocessorPlan;
      const stages = [
        cp.scanKind === "index_covering"
          ? `idx:${cp.index?.name}`
          : cp.scanKind === "index_keys"
            ? `idxkeys:${cp.index?.name}`
            : `tbl:${cp.table.name}`,
      ];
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
      if (plan.joinType === "SEMI" || plan.joinType === "ANTI" || plan.joinType === "ANTI_NULL_AWARE") {
        const name = plan.joinType === "SEMI" ? "HashSemiJoin" : "HashAntiJoin";
        const na = plan.joinType === "ANTI_NULL_AWARE" ? "null-aware, " : "";
        return `${pad}${name}(${na}keys=${plan.leftKeys.length}${plan.residualCondition ? ", residual" : ""})\n${formatPhysicalPlan(plan.left, indent + 1)}\n${formatPhysicalPlan(plan.right, indent + 1)}`;
      }
      return `${pad}HashJoin(${plan.joinType}, keys=${plan.leftKeys.length})\n${formatPhysicalPlan(plan.left, indent + 1)}\n${formatPhysicalPlan(plan.right, indent + 1)}`;
    case "index_lookup_join": {
      const via = plan.target.index
        ? `${plan.target.table.name}.${plan.target.index.name}[${plan.target.index.kind}]`
        : `${plan.target.table.name}[pk]`;
      const mode = plan.target.isExactPoint ? "point" : `prefix=${plan.target.keySources.length}`;
      const cov = plan.target.coveringMap ? ", covering" : "";
      const ord = plan.preserveOuterOrder ? ", ordered" : "";
      const filt = plan.rightResidualFilter || plan.residualCondition ? ", filter" : "";
      return `${pad}IndexLookupJoin(${plan.joinType}, via=${via}, ${mode}${cov}${ord}${filt})\n${formatPhysicalPlan(plan.left, indent + 1)}`;
    }
    case "nested_loop_join":
      return `${pad}NestedLoopJoin(${plan.joinType})\n${formatPhysicalPlan(plan.left, indent + 1)}\n${formatPhysicalPlan(plan.right, indent + 1)}`;
    case "hash_agg":
      return `${pad}HashAgg(mode=${plan.mode}, groups=${plan.groupBy.length}, aggs=${plan.aggregates.length})\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "sort":
      return `${pad}Sort(keys=${plan.orderBy.length})\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "top_n":
      return `${pad}TopN(limit=${plan.limit}, offset=${plan.offset}${plan.primaryKeyPresorted ? ", presorted" : ""})\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "limit":
      return `${pad}Limit\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "distinct":
      return `${pad}Distinct\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "compound":
      return `${pad}Compound(${plan.op})\n${formatPhysicalPlan(plan.left, indent + 1)}\n${formatPhysicalPlan(plan.right, indent + 1)}`;
    case "table_func":
      return `${pad}TableFunc(${plan.func}, ${plan.joinType}${plan.condition ? ", filter" : ""})\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "window":
      return `${pad}Window(specs=${countDistinctWindowSpecs(plan.calls)}, funcs=[${plan.calls.map((c) => c.func).join(",")}])\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "recursive":
      return [
        `${pad}Recursive(${plan.op}${plan.orderBy ? `, orderBy=${plan.orderBy.length}` : ""}${plan.limit ? ", limit" : ""})`,
        ...[plan.input, ...plan.arms].map((p) => formatPhysicalPlan(p, indent + 1)),
      ].join("\n");
    case "working_scan":
      return `${pad}WorkingScan`;
    case "shared":
      return `${pad}Shared\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "step_cache":
      return `${pad}StepCache\n${formatPhysicalPlan(plan.input, indent + 1)}`;
    case "ordered_filter":
      return `${pad}OrderedFilter(need=${plan.need}, first=${plan.first}, budget=${plan.budget})\n${formatPhysicalPlan(plan.source.entries, indent + 1)}`;
  }
}

/** 区分と順序が同じ呼出しは 1 回の並べ替えを共有する。その並べ替えの数。 */
export function countDistinctWindowSpecs(calls: readonly WindowCall[]): number {
  const reps: WindowSpec[] = [];
  for (const c of calls) {
    if (!reps.some((r) => sameWindowOrder(r, c.spec))) reps.push(c.spec);
  }
  return reps.length;
}

/** 区分と順序 (枠を除く) が構造的に同じなら true。同じなら同じ行順で計算できる。 */
export function sameWindowOrder(a: WindowSpec, b: WindowSpec): boolean {
  if (a.partitionBy.length !== b.partitionBy.length || a.orderBy.length !== b.orderBy.length) return false;
  for (let i = 0; i < a.partitionBy.length; i++) {
    if (a.partitionCollations[i] !== b.partitionCollations[i]) return false;
    if (!exprEquals(a.partitionBy[i]!, b.partitionBy[i]!)) return false;
  }
  for (let i = 0; i < a.orderBy.length; i++) {
    const x = a.orderBy[i]!;
    const y = b.orderBy[i]!;
    if (x.dir !== y.dir || x.collation !== y.collation || x.nulls !== y.nulls) return false;
    if (!exprEquals(x.expr, y.expr)) return false;
  }
  return true;
}

/** 窓呼出しの全式に `fn` を当てる (集約出力への書換え・列の付け替え・最適化パス用)。 */
export function mapWindowCallExprs(call: WindowCall, fn: (e: BoundExpr) => BoundExpr): WindowCall {
  return {
    ...call,
    args: call.args.map(fn),
    ...(call.filter ? { filter: fn(call.filter) } : {}),
    spec: {
      ...call.spec,
      partitionBy: call.spec.partitionBy.map(fn),
      orderBy: call.spec.orderBy.map((o) => ({ ...o, expr: fn(o.expr) })),
    },
  };
}

/** 窓呼出しの全式を列挙する。 */
export function windowCallExprs(call: WindowCall): BoundExpr[] {
  return [
    ...call.args,
    ...(call.filter ? [call.filter] : []),
    ...call.spec.partitionBy,
    ...call.spec.orderBy.map((o) => o.expr),
  ];
}

/** 式 `expr` を出す出力列 (親和性・照合・明示かどうか・型ビット集合を式から取る)。 */
export function outputColumnOf(name: string, expr: BoundExpr, tableName?: string): OutputColumn {
  const info = exprCollationInfo(expr);
  return {
    name,
    ...(tableName !== undefined ? { tableName } : {}),
    affinity: exprAffinity(expr),
    collation: info?.collation ?? "BINARY",
    hasCollation: info !== null,
    ...(info?.explicit ? { collationExplicit: true } : {}),
    typeMask: exprTypeMask(expr),
  };
}

/** 出力列 `c` (位置 `index`) を読む列参照。照合を持たない列は照合を持たない参照になる。 */
export function colRefOfOutput(index: number, c: OutputColumn): BoundExpr {
  return {
    kind: "col",
    index,
    affinity: c.affinity,
    collation: c.collation,
    name: c.name,
    ...(c.hasCollation === false ? { noCollation: true } : c.collationExplicit ? { collationExplicit: true } : {}),
  };
}

// ---- 6. 副問い合わせの出力列の見え方 (導出表・スカラー副問い合わせ・IN の右辺) ----

/** 腕の 1 列 (式の性質)。VALUES の行は 1 行が 1 つの腕 (SQLite の複数行 VALUES は複合問い合わせ)。 */
interface ArmColumn extends CompoundArmColumn {
  readonly collation: CollationInfo | null;
}

function armColumnOfOutput(c: OutputColumn): ArmColumn {
  return {
    affinity: c.affinity,
    typeMask: c.typeMask ?? typeMaskOfAffinity(c.affinity),
    collation: c.hasCollation ? { collation: c.collation, explicit: c.collationExplicit === true } : null,
  };
}

function armColumnOfExpr(e: BoundExpr): ArmColumn {
  return { affinity: exprAffinity(e), typeMask: exprTypeMask(e), collation: exprCollationInfo(e), isCast: e.kind === "cast" };
}

/** ORDER BY / LIMIT (行を選ぶだけで列を変えない) を剥がす。 */
function unwrapRowSelection(plan: LogicalPlan): LogicalPlan {
  let cur = plan;
  while (cur.kind === "sort" || cur.kind === "limit") cur = cur.input;
  return cur;
}

/** 副問い合わせの腕 (左から順) ごとの列の性質。複合問い合わせでなければ腕は 1 つ。 */
function subqueryArms(plan: LogicalPlan): ArmColumn[][] {
  const top = unwrapRowSelection(plan);
  if (top.kind === "compound") return [...subqueryArms(top.left), ...subqueryArms(top.right)];
  if (top.kind === "recursive") return [top.input, ...top.arms].flatMap(subqueryArms);
  if (top.kind === "values" && top.rows.length > 0) return top.rows.map((r) => r.map(armColumnOfExpr));
  const result = top.kind === "distinct" ? top.input : top;
  return [plan.schema.map((c, i) => ({ ...armColumnOfOutput(c), isCast: result.kind === "project" && result.exprs[i]?.kind === "cast" }))];
}

/** 最左の腕が CAST の複合問い合わせの、数値の列か (SQLITE_AFF_FLEXNUM)。この列に入る REAL は、整数の値でも REAL のまま残る。 */
export function isFlexNum(plan: LogicalPlan, index: number): boolean {
  const arms = subqueryArms(plan).map((arm) => arm[index]!);
  return arms.length > 1 && arms[0]!.isCast === true && compoundColumnAffinity(arms) === "NUMERIC";
}

/**
 * 表の列になる名前の並び。大文字小文字を区別せずに重なるものへ番号を付け、true と false は `column番号` に替える
 * (SQLite の sqlite3ColumnsFromExprList)。同じ名前が 5 つ以上あると SQLite は番号を乱数で選ぶが、ここは続きの番号にする。
 */
export function uniqueColumnNames(names: readonly string[]): string[] {
  const used = new Set<string>();
  return names.map((name, i) => {
    let unique = /^(true|false)$/i.test(name) ? `column${i + 1}` : name;
    for (let n = 1; used.has(asciiFold(unique)); n++) unique = `${unique.replace(/:\d*$/, "")}:${n}`;
    used.add(asciiFold(unique));
    return unique;
  });
}

/** 式から作る列に SQLite が付ける、型の名前 (sqlite3StdType)。 */
export const AFFINITY_NAMES: Readonly<Record<Affinity, string>> = { INTEGER: "INT", REAL: "REAL", NUMERIC: "NUM", TEXT: "TEXT", BLOB: "BLOB" };

/**
 * 導出表 (FROM の副問い合わせ・CTE) の列として外から見た出力列 (SQLite の sqlite3SubqueryColumnTypes)。
 * 親和性は腕をまたいで決め (`compoundColumnAffinity`)、照合は最左の腕の式の照合、無ければ BINARY を
 * 「列の照合」として持つ (集約や式の列でも外からは BINARY の列に見える)。同じ名前の 2 つ目からは `id:1`、`id:2` になる。
 */
export function derivedTableColumns(plan: LogicalPlan, alias: string | undefined): OutputColumn[] {
  const arms = subqueryArms(plan);
  const names = uniqueColumnNames(plan.schema.map((c) => c.derivedName ?? c.name));
  return plan.schema.map((c, i) => {
    const affinity = compoundColumnAffinity(arms.map((arm) => arm[i]!));
    const leftColl = arms[0]![i]!.collation;
    return {
      name: names[i]!,
      ...(alias ? { tableName: alias } : c.tableName !== undefined ? { tableName: c.tableName } : {}),
      affinity,
      collation: leftColl?.collation ?? "BINARY",
      hasCollation: true,
      typeMask: typeMaskOfAffinity(affinity),
    };
  });
}

/**
 * スカラー副問い合わせ・IN (副問い合わせ) の右辺・行値の副問い合わせとして見た第 i 列 (SQLite では最右の腕の結果式
 * `pSelect->pEList->a[i].pExpr` の親和性と照合)。
 */
export function subqueryResultColumn(
  plan: LogicalPlan,
  i = 0,
): { affinity: Affinity | null; collation: CollationInfo | null } {
  const arms = subqueryArms(plan);
  const last = arms[arms.length - 1]![i]!;
  return { affinity: last.affinity, collation: last.collation };
}

// ---- 7. 論理計画の全式への写像 (相関の深さを数える) ----

/**
 * 論理計画が持つすべての式に `fn(expr, depth)` を当てた計画を返す。`depth` は計画の最上位で `base`、式の中の
 * 副問い合わせへ 1 段入るごとに 1 増える (その段の外側参照 `outerDepth === depth` が、計画を持つ側の行を指す)。
 * `fn` は副問い合わせの中には入らない式 1 つを受け取り、子は呼び出し側 (`mapExprAtDepth`) が辿る。
 */
export function mapPlanExprsAtDepth(
  plan: LogicalPlan,
  depth: number,
  fn: (e: BoundExpr, depth: number) => BoundExpr,
): LogicalPlan {
  const m = (e: BoundExpr) => fn(e, depth);
  const sub = (p: LogicalPlan) => mapPlanExprsAtDepth(p, depth, fn);
  switch (plan.kind) {
    case "scan":
      return { ...plan, predicates: plan.predicates.map(m) };
    case "values":
      return { ...plan, rows: plan.rows.map((r) => r.map(m)) };
    case "empty":
      return plan;
    case "filter":
      return { ...plan, input: sub(plan.input), predicate: m(plan.predicate) };
    case "project":
      return { ...plan, input: sub(plan.input), exprs: plan.exprs.map(m) };
    case "join":
      return {
        ...plan,
        left: sub(plan.left),
        right: sub(plan.right),
        ...(plan.condition ? { condition: m(plan.condition) } : {}),
      };
    case "semi_join":
      return {
        ...plan,
        left: sub(plan.left),
        right: sub(plan.right),
        leftKeys: plan.leftKeys.map(m),
        rightKeys: plan.rightKeys.map(m),
        ...(plan.residual ? { residual: m(plan.residual) } : {}),
      };
    case "aggregate":
      return {
        ...plan,
        input: sub(plan.input),
        groupBy: plan.groupBy.map(m),
        aggregates: plan.aggregates.map((a) => mapAggCallExprs(a, m)),
        bareExprs: plan.bareExprs.map(m),
      };
    case "sort":
      return { ...plan, input: sub(plan.input), orderBy: plan.orderBy.map((o) => ({ ...o, expr: m(o.expr) })) };
    case "limit":
      return {
        ...plan,
        input: sub(plan.input),
        limit: m(plan.limit),
        ...(plan.offset ? { offset: m(plan.offset) } : {}),
      };
    case "distinct":
    case "subquery_scan":
    case "shared":
      return { ...plan, input: sub(plan.input) };
    case "compound":
      return { ...plan, left: sub(plan.left), right: sub(plan.right) };
    case "table_func":
      return { ...plan, input: sub(plan.input), args: plan.args.map(m), ...(plan.condition ? { condition: m(plan.condition) } : {}) };
    case "window":
      return { ...plan, input: sub(plan.input), calls: plan.calls.map((c) => mapWindowCallExprs(c, m)) };
    case "recursive":
      return mapRecursive(plan, sub, m);
    case "working_scan":
      return plan;
  }
}

/** 再帰 CTE の計画と式を写す (各最適化パスで共通)。 */
export function mapRecursive<P>(
  plan: { readonly kind: "recursive" } & RecursiveSpec<P>,
  onPlan: (p: P) => P,
  onExpr: (e: BoundExpr) => BoundExpr,
): { readonly kind: "recursive" } & RecursiveSpec<P> {
  return {
    ...plan,
    input: onPlan(plan.input),
    arms: plan.arms.map(onPlan),
    ...(plan.orderBy ? { orderBy: plan.orderBy.map((o) => ({ ...o, expr: onExpr(o.expr) })) } : {}),
    ...(plan.limit ? { limit: onExpr(plan.limit) } : {}),
    ...(plan.offset ? { offset: onExpr(plan.offset) } : {}),
  };
}
