// `cf-d-infinity/cloudflare`: D∞ を自分の Worker に載せるための入口。
//
//   // worker.ts
//   export { DinfRegion, DinfTx, DinfMeta, DinfSession, DinfQuery, DinfMppExecutor, DinfDatabase } from "cf-d-infinity/cloudflare";
//   import { handleDinfRequest } from "cf-d-infinity/cloudflare";
//   export default { fetch: (req, env) => handleDinfRequest(req, env) };
//
// 束縛の名前は DinfEnv (DINF_REGION・DINF_TX・DINF_META・DINF_SESSION・DINF_R2・DINF_AUTH_TOKEN) を見る。分散問い合わせ
// (Tier 2) の DO は DinfMppEnv (DINF_QUERY・DINF_MPP_EXECUTOR) の束縛で引く。
// 同じ isolate で D1 互換の API を使うなら connectLocal(env)。
export * from "./cloudflare/index";
export { D1Database, D1DatabaseSession, D1PreparedStatement, DinfError } from "./api/index";
export type { D1ExecResult, D1Meta, D1Options, D1Result, D1SessionConstraint, IntMode, JsValue } from "./api/index";

import { D1Database, type D1Options } from "./api/d1-api";
import { isolateFor } from "./cloudflare/database";
import type { DinfEnv } from "./cloudflare/worker-rpc";

/** 同じ isolate の実行者の上の D1Database (Service Binding を挟まない)。 */
export function connectLocal(env: DinfEnv, opts: D1Options = {}): D1Database {
  return new D1Database(isolateFor(env).executor, opts);
}
