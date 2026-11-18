// Meta が記録する CREATE INDEX の表と列は、Meta の SQLite (確定した DDL をシャードの形で再生した写し、replayShadow) で文を実行して
// PRAGMA から読む (UNIQUE の段 1、src/sql/resolve.ts、docs/design-unique-keys.md の「段 1 の結果」)。
//
// Worker の確かめ (Db.assertReplays) は、まだ構文木の読みで名前を引くので、`ON T` と `(EMAIL)` の文は Worker で断られ、Meta まで届かない
// (未解決の問題 44、test/open/create-index-table-case.test.ts)。ここでは Meta だけを動かし、Meta の読みが、シャードの形の写し (シャードを
// またぐ UNIQUE と外部キーを外した表) の上でも、定義の綴りの表と列を記録することを確かめる。列の解決の検査 (test/unique-columns.ts) は、
// 利用者の形の表の上で同じ読みを確かめている。
import { describe, expect, it } from "vitest";
import { MetaCore } from "../src/meta";
import { SqliteBackend, VirtualRuntime } from "./sim";

const SHARDS = ["s0", "s1"];

/** Meta だけで、DDL を prepare から commit まで進める (どのシャードも ok と答えたものとする)。prepare の記録を返す。 */
async function ddl(meta: MetaCore, sql: string) {
  const p = await meta.prepare(sql, {}, (await meta.catalog()).schema);
  if (p.epoch !== null) await meta.commit(p.epoch, SHARDS, p.mode === "build" ? 1 : undefined);
  return p;
}

describe("the table definitions Meta records for CREATE INDEX", () => {
  it("name the table and the columns as defined, whatever case the statement spells them in", async () => {
    const meta = new MetaCore(new SqliteBackend(), SHARDS, { runtime: new VirtualRuntime(1) });
    // u の UNIQUE (EMAIL) は shard key を含まないので、外部キーと一緒に、Meta の写しの表からは外れている。
    await ddl(meta, "CREATE TABLE u (id INTEGER PRIMARY KEY, Email TEXT, n INTEGER REFERENCES m (id), UNIQUE (EMAIL))");
    await ddl(meta, "CREATE TABLE m (Tenant TEXT, id INTEGER, Code TEXT, PRIMARY KEY (TENANT, ID))");

    const plain = await ddl(meta, "CREATE INDEX u_n ON U (N)");
    expect(plain.ddl!.indexes).toEqual({ u_n: { table: "u", global: false } });

    const global = await ddl(meta, "CREATE UNIQUE INDEX u_email ON U (email)");
    expect(global.mode).toBe("build");
    expect(global.ddl!.indexes).toEqual({ u_email: { table: "u", global: true } });
    expect(global.ddl!.defs[0]!.globalIndexes.at(-1)).toEqual({ name: "u_email", table: "__gidx_u_email", columns: ["Email"] });

    const local = await ddl(meta, "CREATE UNIQUE INDEX m_code ON M (TENANT, code)");
    expect(local.ddl!.indexes).toEqual({ m_code: { table: "m", global: false } });
    expect(local.ddl!.defs[0]!.uniques.at(-1)).toEqual(["Tenant", "Code"]);

    const cat = await meta.catalog();
    expect({ u: cat.indexes.u_email, m: cat.tables.m!.pk, sk: cat.tables.m!.shardKey }).toEqual({ u: { table: "u", global: true }, m: ["Tenant", "id"], sk: ["Tenant"] });
  });
});
