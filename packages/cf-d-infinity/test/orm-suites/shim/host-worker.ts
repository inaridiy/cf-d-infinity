// better-sqlite3 の差し替えの相手。D∞ (または SQLite) の接続を持ち、要求を 1 つずつ実行して応答を返す。
import { workerData, type MessagePort } from "node:worker_threads";
import { enveloped, type Envelope, type WireStatement } from "../../../src/api/wire";
import { openDatabase, type HostSession } from "./host";

export interface HostRequest {
  readonly op: "open" | "execute" | "sequence" | "describe" | "inTransaction" | "close";
  readonly test: string;
  readonly conn?: number;
  readonly name?: string;
  readonly sql?: string;
  readonly stmt?: WireStatement;
}
export type HostResponse = Envelope<unknown>;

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
  port.postMessage(await enveloped(() => handle(r)));
  Atomics.store(flag, 0, 1);
  Atomics.notify(flag, 0);
});
