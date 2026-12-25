// better-sqlite3 の差し替えの相手。D∞ (または SQLite) の接続を持ち、要求を 1 つずつ実行して応答を返す。
import { workerData, type MessagePort } from "node:worker_threads";
import { enveloped, type Envelope, type WireStatement } from "../../../src/api/wire";
import { openDatabase, type HostSession } from "./host";

export interface HostRequest {
  /** 要求の番号。待ち切れずに諦めた要求の応答が後から届いても、次の要求の応答と取り違えないように、応答に付けて返す。 */
  readonly id: number;
  readonly op: "open" | "execute" | "sequence" | "describe" | "inTransaction" | "close";
  readonly test: string;
  readonly conn?: number;
  readonly name?: string;
  readonly sql?: string;
  readonly stmt?: WireStatement;
}
export type HostResponse = Envelope<unknown> & { readonly id: number };

const { port, flag } = workerData as { port: MessagePort; flag: Int32Array };
const sessions: HostSession[] = [];

async function handle(r: HostRequest): Promise<unknown> {
  if (r.op === "open") return sessions.push(await openDatabase(r.name!).openSession()) - 1;
  const session = sessions[r.conn!]!;
  switch (r.op) {
    case "execute":
      return session.execute(r.stmt!);
    case "sequence":
      return session.sequence(r.sql!);
    case "describe":
      return session.describe(r.sql!);
    case "inTransaction":
      return session.inTransaction();
    case "close":
      return session.close();
  }
}

port.on("message", async (r: HostRequest) => {
  (globalThis as { __ormSuiteTest?: string }).__ormSuiteTest = r.test;
  port.postMessage({ ...(await enveloped(() => handle(r))), id: r.id } satisfies HostResponse);
  Atomics.store(flag, 0, r.id);
  Atomics.notify(flag, 0);
});
