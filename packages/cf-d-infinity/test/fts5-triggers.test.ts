// 外部コンテンツの FTS5 を、FTS5 の文書にある 3 つの TRIGGER で保つ形の差分試験。本体の 'delete' は、索引を作ったときと同じ
// 値を渡さないと索引を壊すので、OLD と NEW の値・動く順・文の失敗と取消しの全てが合っていないと、検索の結果がずれる。
//
// seed は FUZZ_SEEDS=1,2,... で差し替えられる。

import { describe, expect, it } from "vitest";
import { Fts5Diff } from "./sim/fts5-diff";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.FUZZ_SEEDS?.split(",").map(Number) ?? Array.from({ length: 8 }, (_, i) => i + 1);
const WORDS = ["apple", "fox", "banana", "red", "Kiwi", "x"];
const REMOVE = "INSERT INTO f(f, rowid, a, b) VALUES ('delete', old.id, old.a, old.b)";
const ADD = "INSERT INTO f(rowid, a, b) VALUES (new.id, new.a, new.b)";
const TRIGGERS = [
  `CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN ${ADD}; END`,
  `CREATE TRIGGER t_ad AFTER DELETE ON t BEGIN ${REMOVE}; END`,
  `CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN ${REMOVE}; ${ADD}; END`,
];

const run = async (seed: number, body: (s: Fts5Diff) => Promise<void>) => {
  const s = new Fts5Diff({ seed, tableIds: [1, 2, 3] });
  try {
    await body(s);
  } finally {
    s.close();
  }
};
const look = async (s: Fts5Diff) => {
  for (const w of ["apple", "fox", "kiwi", "red OR x"]) await s.query(`SELECT rowid, a, b, bm25(f) FROM f WHERE f MATCH '${w}' ORDER BY rowid`);
  await s.query("SELECT id, a, b, n FROM t ORDER BY id");
};

describe("TRIGGER で保つ外部コンテンツの FTS5", { timeout: 60_000 }, () => {
  it.each(SEEDS)("seed %i: 乱数の書込の後も、検索の結果と索引の検査が合う", (seed) =>
    run(seed, async (s) => {
      const rng = new SeededRng(seed * 6151 + 5);
      const text = () => (rng.bool(0.1) ? "NULL" : `'${Array.from({ length: rng.int(0, 4) }, () => rng.pick(WORDS)).join(" ")}'`);
      const id = () => rng.int(1, 9);
      const where = () => rng.pick([`id = ${id()}`, `id IN (${id()}, ${id()})`, `n < ${rng.int(0, 5)}`]);
      const or = () => rng.pick(["", "", " OR IGNORE", " OR REPLACE"]);
      const write = () =>
        rng.pick([
          () => `INSERT${or()} INTO t(id, a, b, n) VALUES ${Array.from({ length: rng.int(1, 3) }, () => `(${id()}, ${text()}, ${text()}, ${rng.int(0, 5)})`).join(", ")}`,
          () => `INSERT INTO t(id, a, b, n) VALUES (${id()}, ${text()}, ${text()}, 1) ON CONFLICT(id) DO UPDATE SET a = excluded.a, n = n + 1`,
          () => `UPDATE t SET a = ${text()} WHERE ${where()}`,
          () => `UPDATE t SET b = a, n = n + 1 WHERE ${where()}`,
          () => `UPDATE${or()} t SET id = ${id()}, a = ${text()} WHERE id = ${id()}`,
          () => `DELETE FROM t WHERE ${where()}`,
        ])();
      await s.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER CHECK (n < 8))");
      await s.exec("CREATE VIRTUAL TABLE f USING fts5(a, b, content='t', content_rowid='id')");
      for (const sql of TRIGGERS) await s.exec(sql);
      let open = false;
      for (let i = 0; i < 30; i++) {
        if (rng.bool(0.15)) {
          await s.exec(open ? rng.pick(["COMMIT", "ROLLBACK"]) : "BEGIN");
          open = !open;
        }
        await s.exec(write());
        if (i % 5 === 4) await look(s);
      }
      if (open) await s.exec("COMMIT");
      await look(s);
      await s.exec("INSERT INTO f(f, rank) VALUES ('integrity-check', 1)");
    }));

  it("contentless の表・WHEN と UPDATE OF で絞った形", () =>
    run(77, async (s) => {
      await s.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER)");
      await s.exec("CREATE VIRTUAL TABLE f USING fts5(a, b, content='')");
      await s.exec(`CREATE TRIGGER t_ai AFTER INSERT ON t WHEN new.n = 1 BEGIN ${ADD}; END`);
      await s.exec(`CREATE TRIGGER t_bu BEFORE UPDATE OF id, a, b, n ON t WHEN old.n = 1 BEGIN ${REMOVE}; END`);
      await s.exec(`CREATE TRIGGER t_au AFTER UPDATE OF id, a, b, n ON t WHEN new.n = 1 BEGIN ${ADD}; END`);
      const see = () => s.query("SELECT rowid, bm25(f) FROM f WHERE f MATCH 'apple OR fox' ORDER BY rowid");
      for (const sql of [
        "INSERT INTO t VALUES (1, 'apple', 'fox', 1), (2, 'apple', 'red', 0), (3, 'x', 'fox', 1)",
        "UPDATE t SET n = 1 WHERE id = 2",
        "UPDATE t SET n = 0 WHERE id = 1",
        "UPDATE t SET id = id + 10",
        "UPDATE t SET a = 'fox ' || a, b = 'fox' WHERE n = 1",
      ]) {
        await s.exec(sql);
        await see();
      }
    }));

  it("試験は、'delete' に違う値を渡した索引のずれを見つける", () =>
    run(78, async (s) => {
      await s.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER)");
      await s.exec("CREATE VIRTUAL TABLE f USING fts5(a, b, content='t', content_rowid='id')");
      await s.exec(TRIGGERS[0]!);
      await s.exec("CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN INSERT INTO f(f, rowid, a, b) VALUES ('delete', old.id, new.a, old.b); END");
      await s.exec("INSERT INTO t VALUES (1, 'apple', 'fox', 1)");
      await s.exec("UPDATE t SET a = 'red'");
      await expect(s.engines[0]!.run("INSERT INTO f(f, rank) VALUES ('integrity-check', 1)")).rejects.toThrow();
    }));
});
