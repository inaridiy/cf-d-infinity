// `cf-d-infinity/cloudflare`: D∞ を自分の Worker に載せるための入口。
//
//   // worker.ts
//   export { DinfRegion, DinfTx, DinfMeta, DinfSession, DinfQuery, DinfMppExecutor, DinfDatabase } from "cf-d-infinity/cloudflare";
//   import { handleDinfRequest } from "cf-d-infinity/cloudflare";
//   export default { fetch: (req, env) => handleDinfRequest(req, env) };
//
// 束縛の名前は DinfEnv (DINF_REGION・DINF_TX・DINF_META・DINF_SESSION・DINF_R2・DINF_AUTH_TOKEN) を見る。分散問い合わせ
// (Tier 2) の DO は DinfMppEnv (DINF_QUERY・DINF_MPP_EXECUTOR) の束縛で引く。
// 同じ isolate で D1 互換の API を使うなら connectLocal(env)、R2 のスナップショットの上の分散問い合わせなら connectMpp(env)。
// どちらも isolate に 1 つの写し (WorkerCache) を共有するので、connectLocal で確定した行は connectMpp からすぐ見える。
export * from "./cloudflare/index";
export { D1Database, D1DatabaseSession, D1PreparedStatement, DinfError } from "./api/index";
export type { D1ExecResult, D1Meta, D1Options, D1Result, D1SessionConstraint, IntMode, JsValue } from "./api/index";
export { MppEngine } from "./mpp/mpp-planner";
export type { MppOptions, MppResult, MppRunOptions } from "./mpp/mpp-planner";

import { D1Database, type D1Options } from "./api/d1-api";
import { isolateFor } from "./cloudflare/database";
import { mppServicesFromEnv } from "./cloudflare/mpp-executor-do";
import type { DinfMppEnv } from "./cloudflare/query-do";
import type { DinfEnv } from "./cloudflare/worker-rpc";
import { MppEngine, type MppOptions } from "./mpp/mpp-planner";

/** 同じ isolate の実行者の上の D1Database (Service Binding を挟まない)。 */
export function connectLocal(env: DinfEnv, opts: D1Options = {}): D1Database {
  return new D1Database(isolateFor(env).executor, opts);
}

/**
 * 同じ isolate の分散問い合わせ (Tier 2) の入口。SELECT 1 つを R2 のスナップショットから Map / Reduce で実行する
 * (`await connectMpp(env).run(sql, params)`)。DO への RPC と写し (WorkerCache) は connectLocal と同じものを使うので、
 * この isolate で確定した書込の時刻が読取の下限になり、答えの時刻もこの isolate の後の取引の下限になる。
 */
export function connectMpp(env: DinfMppEnv, opts: MppOptions = {}): MppEngine {
  const { services, cache } = isolateFor(env);
  return new MppEngine(mppServicesFromEnv(env, services, cache), opts);
}
