// Tier 2 の分散問い合わせ (I7)。R2 のスナップショットを Map が読み、R2 Exchange を通して Reduce が 1 つの答えにまとめる。
export { MppEngine, type MppOptions, type MppResult, type MppRunOptions, type MppServices } from "./mpp-planner";
export { MppExecutor, type ExecutorRpc, type MapTask, type MppExecutorServices } from "./mpp-executor";
export { QueryDO, QUERY_RETENTION_MS, type QueryAnswer, type QueryProgress, type QueryRpc } from "./query-do";
export type { MppFaults } from "./exchange";
export type { SnapshotOptions } from "./r2-snapshot";
