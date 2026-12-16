// 単体で動かす D∞ の Worker: DO のクラス (分散問い合わせの DinfQuery・DinfMppExecutor を含む) と Service Binding の入口を
// 書き出し、HTTP では Hrana (@libsql/client) を話す。
import { handleDinfRequest } from "./cloudflare/database";
import type { DinfEnv } from "./cloudflare/worker-rpc";

export { DinfDatabase } from "./cloudflare/database";
export { DinfMeta } from "./cloudflare/meta-do";
export { DinfMppExecutor } from "./cloudflare/mpp-executor-do";
export { DinfQuery } from "./cloudflare/query-do";
export { DinfRegion } from "./cloudflare/region-do";
export { DinfSession } from "./cloudflare/session-do";
export { DinfTx } from "./cloudflare/tx-do";

export default {
  fetch: (request, env) => handleDinfRequest(request, env),
} satisfies ExportedHandler<DinfEnv>;
