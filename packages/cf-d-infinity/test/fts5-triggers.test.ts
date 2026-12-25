// TRIGGER の本体が FTS5 表に書く組を、SQLite と比べる。公開されている応用の多くは、元の表の INSERT / UPDATE / DELETE の TRIGGER で
// 索引を保つ。1 つの文で複数の行、OR REPLACE、UPSERT、主キーの変更、取引と SAVEPOINT の巻き戻しを、生成した文で混ぜる。

import { describe, expect, it } from "vitest";
import { UnsupportedError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { Fts5Diff, type Param } from "./sim/fts5-diff";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";

const T = "CREATE TABLE t(id INTEGER PRIMARY KEY, slug TEXT UNIQUE, a TEXT, b, n INT DEFAULT 0)";
const DELETE_OLD = "INSERT INTO f(f, rowid, a, b) VALUES ('delete', old.id, old.a, old.b);";
const INSERT_NEW = "INSERT INTO f(rowid, a, b) VALUES (new.id, new.a, new.b);";

/** 応用で見る、索引の保ち方。 */
const PATTERNS: Record<string, readonly string[]> = {
  "外部コンテンツと 'delete' 命令": [
    "CREATE VIRTUAL TABLE f USING fts5(a, b, content='t', content_rowid='id')",
    `CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN ${INSERT_NEW} END`,
    `CREATE TRIGGER t_ad AFTER DELETE ON t BEGIN ${DELETE_OLD} END`,
    `CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN ${DELETE_OLD} ${INSERT_NEW} END`,
  ],
  "外部コンテンツ、変わった列だけ": [
    "CREATE VIRTUAL TABLE f USING fts5(a, b, content=t, content_rowid=id, tokenize='porter unicode61')",
    `CREATE TRIGGER t_ai AFTER INSERT ON t WHEN new.a IS NOT NULL BEGIN ${INSERT_NEW} END`,
    `CREATE TRIGGER t_ad AFTER DELETE ON t WHEN old.a IS NOT NULL BEGIN ${DELETE_OLD} END`,
    // 同じ出来事の TRIGGER は、後に作ったものから動く。先に消し、後で入れる。
    `CREATE TRIGGER t_au1 AFTER UPDATE OF id, a, b ON t WHEN new.a IS NOT NULL BEGIN ${INSERT_NEW} END`,
    `CREATE TRIGGER t_au2 AFTER UPDATE OF id, a, b ON t WHEN old.a IS NOT NULL BEGIN ${DELETE_OLD} END`,
  ],
  "BEFORE で消し、AFTER で入れる": [
    "CREATE VIRTUAL TABLE f USING fts5(a, b, content='t', content_rowid='id')",
    `CREATE TRIGGER t_bu BEFORE UPDATE ON t BEGIN ${DELETE_OLD} END`,
    `CREATE TRIGGER t_bd BEFORE DELETE ON t BEGIN ${DELETE_OLD} END`,
    `CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN ${INSERT_NEW} END`,
    `CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN ${INSERT_NEW} END`,
  ],
  "値を持つ表を rowid で書き換える": [
    "CREATE VIRTUAL TABLE f USING fts5(a, b)",
    "CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN INSERT INTO f(rowid, a, b) SELECT id, a, b FROM t WHERE id = new.id; END",
    "CREATE TRIGGER t_ad AFTER DELETE ON t BEGIN DELETE FROM f WHERE rowid = old.id; END",
    "CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN UPDATE f SET rowid = new.id, a = new.a, b = coalesce(new.b, '') WHERE rowid = old.id; END",
  ],
  "索引しない列を鍵にする": [
    "CREATE VIRTUAL TABLE f USING fts5(slug UNINDEXED, a, b)",
    "CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN INSERT INTO f(slug, a, b) VALUES (new.slug, new.a, new.b); END",
    "CREATE TRIGGER t_ad AFTER DELETE ON t BEGIN DELETE FROM f WHERE slug = old.slug; END",
    "CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN DELETE FROM f WHERE slug = old.slug; INSERT INTO f(slug, a, b) VALUES (new.slug, new.a, new.b); END",
  ],
  contentless_delete: [
    "CREATE VIRTUAL TABLE f USING fts5(a, b, content='', contentless_delete=1)",
    // 元の表の主キーの変更と OR REPLACE は、古い行を索引に残す。番号の重なる行を足さないように、INSERT の前にも消す。
    // OR REPLACE では足りない: UPSERT から動く TRIGGER では ABORT になり、この表は番号の重なりを検査しないので、行が重なる。
    `CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN DELETE FROM f WHERE rowid = new.id; ${INSERT_NEW} END`,
    "CREATE TRIGGER t_ad AFTER DELETE ON t BEGIN DELETE FROM f WHERE rowid = old.id; END",
    `CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN DELETE FROM f WHERE rowid IN (old.id, new.id); ${INSERT_NEW} END`,
  ],
};

const WORDS = ["apple", "running", "runs", "red", "x", "日本"];

describe("TRIGGER が FTS5 表に書く", { timeout: 120_000 }, () => {
  const seeds = process.env.FTS_TRIGGER_SEEDS?.split(",").map(Number) ?? [1];
  for (const [name, schema] of Object.entries(PATTERNS))
    for (const seed of seeds)
      it(`${name} seed ${seed}`, async () => {
        const rng = new SeededRng(seed);
        const s = new Fts5Diff({ seed, tableIds: [1, 2] });
        const needsOldValues = schema.some((sql) => sql.includes("'delete'"));
        const keyed = schema[0]!.includes("slug");
        const text = (): Param => Array.from({ length: rng.int(0, 5) }, () => rng.pick(WORDS)).join(" ");
        const id = () => rng.int(1, 12);
        const row = (): Param[] => [id(), `s${rng.int(0, 12)}`, rng.bool(0.1) ? null : text(), rng.bool(0.1) ? 7.5 : text()];
        const writes: (() => [string, ...Param[]])[] = [
          () => {
            const rows = Array.from({ length: rng.int(1, 4) }, row);
            // REPLACE で消える行の DELETE の TRIGGER は、SQLite の既定 (recursive_triggers = OFF) では動かず、元の値の要る索引は壊れる。
            const or = rng.pick(["", "", "OR IGNORE ", needsOldValues ? "" : "OR REPLACE "]);
            return [`INSERT ${or}INTO t(id, slug, a, b) VALUES ${rows.map(() => "(?, ?, ?, ?)").join(", ")}`, ...rows.flat()];
          },
          () => ["INSERT INTO t(id, slug, a, b) VALUES (?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET a = excluded.a, n = n + 1", ...row()],
          () => ["INSERT INTO t(id, slug, a, b) VALUES (?, ?, ?, ?) ON CONFLICT DO UPDATE SET b = excluded.b RETURNING id, a", ...row()],
          () => ["UPDATE t SET a = ? WHERE id = ?", text(), id()],
          () => ["UPDATE t SET a = ? || ' ' || id, n = n + 1 WHERE id > ?", text(), id()],
          () => ["UPDATE t SET n = n + 1 WHERE id < ?", id()],
          // BEFORE の TRIGGER で消す索引は、OR IGNORE で変わらずに残った行を失う (SQLite も同じで、以後の答えは壊れ方による)。
          () => [`UPDATE ${schema.some((sql) => sql.includes("BEFORE UPDATE")) ? "" : "OR IGNORE "}t SET id = ? WHERE id = ?`, id(), id()],
          () => ["UPDATE t SET b = u.a FROM t AS u WHERE u.id = t.n AND t.id < ?", id()],
          () => ["DELETE FROM t WHERE id = ?", id()],
          () => ["DELETE FROM t WHERE id BETWEEN ? AND ? RETURNING id", id(), id()],
        ];
        try {
          await s.exec(T);
          for (const sql of schema) await s.exec(sql);
          const check = async () => {
            const wrong: string[] = [];
            for (const q of ["apple", "running", "a : red NOT x", "日本*"])
              wrong.push(...(await s.differences(`SELECT ${keyed ? "slug" : "rowid"}, rank FROM f WHERE f MATCH ? ORDER BY 1, 2`, [q], true)));
            if (!name.startsWith("contentless")) wrong.push(...(await s.differences(`SELECT t.id, f.a, t.b FROM f JOIN t ON ${keyed ? "t.slug = f.slug" : "t.id = f.rowid"} WHERE f MATCH 'apple OR runs' ORDER BY t.id`, [], true)));
            wrong.push(...(await s.differences("SELECT * FROM t ORDER BY id", [], true)));
            expect(wrong).toEqual([]);
            await s.exec("INSERT INTO f(f, rank) VALUES ('integrity-check', 1)");
          };
          for (let round = 0; round < 10; round++) {
            const inTxn = rng.bool(0.6);
            if (inTxn) await s.exec("BEGIN");
            for (let i = 0; i < 4; i++) {
              const savepoint = inTxn && rng.bool(0.3);
              if (savepoint) await s.exec("SAVEPOINT p");
              await s.exec(...rng.pick(writes)());
              if (savepoint) await s.exec(rng.bool(0.5) ? "RELEASE p" : "ROLLBACK TO p");
              if (inTxn && i === 2) await check();
            }
            if (inTxn) await s.exec(rng.bool(0.75) ? "COMMIT" : "ROLLBACK");
            await check();
          }
        } finally {
          s.close();
        }
      });
});

// `rebuild` と `delete-all` は表を新しい tableId に替える。動いている文と TRIGGER の残りの文は古い tableId を指したままなので、
// TRIGGER の中では、索引の書込が黙って消えるか、文の途中で版の誤りになる。
describe("索引を作り直す命令は、TRIGGER の中では断る", () => {
  const start = async () => {
    const e = new SqlEngine(new InMemTxnClient());
    await e.run("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT)");
    await e.run("CREATE VIRTUAL TABLE f USING fts5(a, content='t', content_rowid='id')");
    await e.run("CREATE VIRTUAL TABLE own USING fts5(a)");
    return e;
  };
  const refused = async (p: Promise<unknown>, command: string) => {
    const err = await p.then(() => undefined, (e) => e);
    expect(err).toBeInstanceOf(UnsupportedError);
    expect(String(err)).toContain(`FTS5 '${command}' inside a trigger`);
  };

  it("命令が定数なら、作る文で断る", async () => {
    const e = await start();
    for (const [i, step] of [
      "INSERT INTO f(f) VALUES ('rebuild')",
      "INSERT INTO f(f) VALUES ('optimize'), ('Rebuild')",
      "INSERT INTO f(rank, f) SELECT 1, 'rebuild' FROM t WHERE id = new.id",
      "INSERT INTO f(f) SELECT 'optimize' UNION ALL SELECT 'rebuild'",
    ].entries())
      await refused(e.run(`CREATE TRIGGER x${i} AFTER INSERT ON t BEGIN INSERT INTO f(rowid, a) VALUES (new.id, new.a); ${step}; END`), "rebuild");
    await refused(e.run("CREATE TRIGGER x AFTER INSERT ON t BEGIN INSERT INTO f(f) VALUES ('delete-all'); END"), "delete-all");
    // 表を替えない命令は通る。
    await e.run("CREATE TRIGGER ok AFTER INSERT ON t BEGIN INSERT INTO f(rowid, a) VALUES (new.id, new.a); INSERT INTO f(f) VALUES ('optimize'); INSERT INTO own(own) VALUES ('rebuild'); END");
    await e.run("INSERT INTO t VALUES (1, 'x'), (2, 'y')");
    expect((await e.run("SELECT rowid FROM f WHERE f MATCH 'x OR y'")).rows).toHaveLength(2);
  });

  it("命令が実行時に決まるか、後から作った表への命令なら、書く文を同じ誤りで断り、何も残さない", async () => {
    const e = await start();
    await e.run("CREATE TRIGGER x AFTER INSERT ON t BEGIN INSERT INTO f(rowid, a) VALUES (new.id, new.a); INSERT INTO f(f) VALUES (new.a); END");
    await e.run("INSERT INTO t VALUES (1, 'optimize')");
    await refused(e.run("INSERT INTO t VALUES (2, 'optimize'), (3, 'rebuild')"), "rebuild");
    await refused(e.run("INSERT INTO t VALUES (2, 'delete-all')"), "delete-all");
    expect((await e.run("SELECT id FROM t")).rows).toHaveLength(1);
    await e.run("INSERT INTO f(f, rank) VALUES ('integrity-check', 1)");

    await e.run("CREATE TABLE u(id INTEGER PRIMARY KEY, a TEXT)");
    await e.run("CREATE TRIGGER y AFTER INSERT ON u BEGIN INSERT INTO later(later) VALUES ('rebuild'); END");
    await e.run("CREATE VIRTUAL TABLE later USING fts5(a, content='u', content_rowid='id')");
    await refused(e.run("INSERT INTO u VALUES (1, 'x')"), "rebuild");
    expect((await e.run("SELECT id FROM u")).rows).toHaveLength(0);
  });
});
