// baton が運ぶ取引の書き出し (TxnDump) の形式の版 (src/client/db.ts の BATON_FORMAT)。2026-11-18 に、溜めた書き込みの形を、シャードごとの
// 集まりから行ごとの集まりにした (M23k)。baton には版がなく、配備をまたいで続く取引の前の形の baton を、新しい Worker は読み違えた
// (docs/design-refresh-across-move.md の「Worker 側の残りの実装 (2026-11-18)」)。公開の前なので古い形は読まず、取引を、やり直せる競合で
// 失敗させる。文と COMMIT は、その誤りで失敗し、ROLLBACK は通り、表は変わらない。
import { describe, expect, it } from "vitest";
import { BATON_FORMAT, Db, type TxnDump } from "../src/client/db";
import { handlePipeline } from "../src/client/hrana";
import { encode } from "../src/shard/rows";
import { SimCluster } from "./sim";

const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

async function open() {
  const c = new SimCluster({ shards: 1 });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query("INSERT INTO t VALUES (1, 1)");
  const tx = new Db(c);
  await tx.query("BEGIN");
  await tx.query("UPDATE t SET v = v + 1 WHERE id = 1");
  const dump = tx.dump();
  await tx.abandon();
  return { c, dump: dump as { token: number; tx: TxnDump } };
}

describe("the format version of a transaction carried in a baton", () => {
  it("continues a transaction written in this format", async () => {
    const { c, dump } = await open();
    expect(dump.tx.format).toBe(BATON_FORMAT);
    const db = new Db(c);
    await db.restore(dump);
    expect(await outcome(db.query("COMMIT"))).toBe("ok");
    expect((await new Db(c).query("SELECT v FROM t WHERE id = 1")).values).toEqual([[2n]]);
  });

  for (const [what, tx] of [
    ["an older format", (d: TxnDump) => ({ ...d, format: BATON_FORMAT - 1 })],
    ["no format (written before the version existed)", (d: TxnDump) => { const { format: _f, ...rest } = d; return rest as TxnDump; }],
  ] as const) {
    it(`refuses a transaction written in ${what} with a retryable conflict, lets ROLLBACK through, and changes nothing`, async () => {
      const { c, dump } = await open();
      const db = new Db(c);
      await db.restore({ ...dump, tx: tx(dump.tx) });
      expect(await outcome(db.query("SELECT v FROM t WHERE id = 1"))).toMatch(/^conflict: the transaction in this baton was written by a Worker of another version \(baton format \d+, this Worker reads \d+\); roll back and run the transaction again$/);
      // 次の要求 (baton の次の往復) でも、同じ誤りで失敗する (この版の空の取引として書き出さない)。
      const again = new Db(c);
      await again.restore(db.dump() as { token: number; tx: TxnDump });
      expect(await outcome(again.query("UPDATE t SET v = v + 10 WHERE id = 1"))).toMatch(/^conflict: the transaction in this baton was written by a Worker of another version/);
      const third = new Db(c);
      await third.restore(again.dump() as { token: number; tx: TxnDump });
      expect(await outcome(third.query("COMMIT"))).toMatch(/^conflict: the transaction in this baton was written by a Worker of another version/);
      expect(await outcome(db.query("COMMIT"))).toMatch(/^conflict: the transaction in this baton was written by a Worker of another version/);
      expect(await outcome(db.query("ROLLBACK"))).toMatch(/^(ok|cannot rollback - no transaction is active)$/);
      expect((await new Db(c).query("SELECT v FROM t WHERE id = 1")).values).toEqual([[1n]]);
    });
  }

  it("answers SQLITE_BUSY through Hrana, so that the client runs the transaction again", async () => {
    const { c, dump } = await open();
    const baton = btoa(String.fromCharCode(...new TextEncoder().encode(encode({ session: { ...dump, tx: { ...dump.tx, format: BATON_FORMAT - 1 } }, stored: [] }))));
    const out = await handlePipeline({ baton, requests: [{ type: "execute", stmt: { sql: "SELECT v FROM t WHERE id = 1" } }, { type: "execute", stmt: { sql: "ROLLBACK" } }] } as never, async () => new Db(c));
    const [read] = out.results as { type: string; error?: { message: string; code: string } }[];
    expect(read!.type).toBe("error");
    expect(read!.error!.code).toBe("SQLITE_BUSY");
    expect(read!.error!.message).toMatch(/another version/);
  });
});
