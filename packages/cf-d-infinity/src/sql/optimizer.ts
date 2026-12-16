// モジュール式ルールベース最適化器 & 物理プランナ。
//
// 5 つの独立な純粋変換パスで構成する:
//   1. 定数畳み込み & 簡約 (Constant Folding & Simplification)
//   2. 述語押し下げ (Predicate Pushdown — LEFT JOIN の NULL 補完意味論を厳密保存)
//   3. 列プルーニング (Column Pruning — 相関サブクエリの外側参照を破壊しない)
//   4. Memcomparable 索引選択 & 厳密 KeySpan 範囲抽出 (Carbon Gate ASC/DESC NULL・接頭辞上限規則準拠)
//   5. Coprocessor 押し下げ・2 段階 Partial/Final 集約分割・HashJoin 選択・TopN 融合
//
// `disableOptimizations: true` を渡すと全パスを無効化し、全表走査 + NestedLoopJoin の
// 素朴な物理計画を出力する (最適化等価性テストでオラクル突合に使う)。
//
// 実装は 3 つのモジュールに分ける。外からはこのファイルだけを import する。
//   - `optimizer-logical.ts`: Pass 1-3 (論理書換え) と `optimizeLogicalPlan`
//   - `optimizer-spans.ts`: Pass 4 (索引選択と KeySpan 抽出)
//   - `optimizer-physical.ts`: Pass 5 (物理化) と `optimizeAndPlan`

export {
  optimizeLogicalPlan,
  passColumnPruning,
  passConstantFold,
  passPredicatePushdown,
  type OptimizeOptions,
} from "./optimizer-logical";
export { optimizeAndPlan } from "./optimizer-physical";
