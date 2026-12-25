// @libsql/client の差し替え。本物の HTTP のクライアントを、同じプロセスの Hrana の入口 (src/api/hrana.ts) へ繋ぐ。
import { createClient as createHttpClient, type Client, type Config } from "@libsql/client/http";
import type { EngineSession } from "../../../src/api/executor";
import { handleHrana, LocalHranaHost } from "../../../src/api/hrana";
import { openDatabase, type HostDatabase } from "./host";

const hosts = new WeakMap<HostDatabase, LocalHranaHost>();

export function createClient(config: Config): Client {
  const db = openDatabase(String(config.url));
  let host = hosts.get(db);
  if (!host) {
    // 置き場所は接続の公開面だけを使う。
    host = new LocalHranaHost({ runtime: db.runtime, openSession: async () => (await db.openSession()) as unknown as EngineSession });
    hosts.set(db, host);
  }
  const local = host;
  return createHttpClient({
    url: "http://dinf.test",
    ...(config.intMode ? { intMode: config.intMode } : {}),
    fetch: async (input: Request | string | URL, init?: RequestInit) =>
      (await handleHrana(input instanceof Request ? input : new Request(input, init), { local, route: () => local })) ??
      new Response("not found", { status: 404 }),
  });
}

export * from "@libsql/core/api";
