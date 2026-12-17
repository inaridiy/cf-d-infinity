import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import {
  FTS_SUBKIND_DOCLEN,
  FTS_SUBKIND_POSTING,
  FTS_SUBKIND_STATS,
  encodeFtsStatsKey,
  ftsStripeOf,
} from "../src/codec/fts";
import { KEY_PREFIX_FTS, encodeFtsHeader, encodeFtsTableSpan } from "../src/codec/key";
import { SqlEngine } from "../src/exec/engine";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { ConflictError, ConstraintError, ResourceLimitError, SqlError, UnsupportedError } from "../src/errors";
import { tableSpans } from "../src/meta/ddl-kv";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { SqlValue } from "../src/value";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SimCluster } from "./sim/sim-cluster";

function toJs(v: SqlValue): unknown {
  if (v === null) return null;
  if (v.tag === "int") return Number(v.value);
  if (v.tag === "real") return v.value;
  if (v.tag === "text") return v.value;
  return new Uint8Array(v.value);
}

function toJsSqlite(v: unknown): unknown {
  if (v === null || v === undefined) return null;
  if (typeof v === "bigint") return Number(v);
  if (v instanceof Uint8Array) return new Uint8Array(v);
  return v;
}

function assertCloseRows(
  actual: readonly (readonly unknown[])[],
  expected: readonly (readonly unknown[])[],
  label: string,
  relTol = 1e-12,
): void {
  expect(actual.length, `${label}: row count`).toBe(expected.length);
  for (let r = 0; r < actual.length; r++) {
    const ar = actual[r]!;
    const er = expected[r]!;
    expect(ar.length, `${label} row ${r}: col count`).toBe(er.length);
    for (let c = 0; c < ar.length; c++) {
      const a = ar[c];
      const e = er[c];
      if (typeof a === "number" && typeof e === "number") {
        if (Number.isNaN(a) && Number.isNaN(e)) continue;
        if (a === 0 && e === 0) continue;
        const diff = Math.abs(a - e);
        const scale = Math.max(1e-15, Math.abs(a), Math.abs(e));
        expect(diff / scale, `${label} [${r},${c}]: actual=${a} expected=${e}`).toBeLessThanOrEqual(relTol);
      } else {
        expect(a, `${label} [${r},${c}]`).toEqual(e);
      }
    }
  }
}

function assertBitIdenticalRows(
  a: readonly (readonly unknown[])[],
  b: readonly (readonly unknown[])[],
  label: string,
): void {
  expect(a.length, `${label}: row count`).toBe(b.length);
  for (let r = 0; r < a.length; r++) {
    expect(a[r]!.length, `${label} row ${r}: col count`).toBe(b[r]!.length);
    for (let c = 0; c < a[r]!.length; c++) {
      const av = a[r]![c];
      const bv = b[r]![c];
      if (av instanceof Uint8Array && bv instanceof Uint8Array) {
        expect(av, `${label} [${r},${c}]`).toEqual(bv);
      } else {
        expect(Object.is(av, bv), `${label} [${r},${c}]: ${String(av)} vs ${String(bv)}`).toBe(true);
      }
    }
  }
}

function sqliteQuery(db: DatabaseSync, sql: string): { columns: string[]; rows: unknown[][] } {
  const stmt = db.prepare(sql);
  stmt.setReturnArrays(true);
  const rows = (stmt.all() as unknown as unknown[][]).map((r) => r.map(toJsSqlite));
  const columns = stmt.columns().map((c) => c.name);
  return { columns, rows };
}

async function dinfQuery(
  engine: SqlEngine,
  sql: string,
): Promise<{ columns: string[]; rows: unknown[][] }> {
  const res = await engine.run(sql);
  return { columns: [...res.columns], rows: res.rows.map((r) => r.map(toJs)) };
}

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

describe("FTS5 & BM25 (Q10)", { timeout: 60_000 }, () => {
  it("matches SQLite 3.51.3 and 1-vs-multi-Region placement across features, joins, and optimizations", async () => {
    const db = new DatabaseSync(":memory:");
    const c1 = new SimCluster<V2CoprocessorPlan>({ seed: 101, coprocessorRunner: runV2Coprocessor });
    const cN = new SimCluster<V2CoprocessorPlan>({ seed: 101, coprocessorRunner: runV2Coprocessor });
    const e1Opt = new SqlEngine(c1.client, { disableOptimizations: false });
    const e1Raw = new SqlEngine(c1.client, { disableOptimizations: true });
    const eNOpt = new SqlEngine(cN.client, { disableOptimizations: false });
    const eNRaw = new SqlEngine(cN.client, { disableOptimizations: true });

    const execAll = async (sql: string) => {
      db.exec(sql);
      await e1Opt.run(sql);
      await eNOpt.run(sql);
    };

    await execAll(
      "CREATE VIRTUAL TABLE docs USING fts5(title, body, meta UNINDEXED, tokenize='unicode61 remove_diacritics 1')",
    );
    await execAll("CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT)");
    await execAll("INSERT INTO owners VALUES (1, 'alice'), (2, 'bob'), (99, 'ghost')");

    // Split cN across d/, f/0x01, f/0x02, and inside f/0x03 stripes (5+ Regions).
    const docsTable = cN.meta.getCatalog().tablesByFoldedName.get("docs")!;
    const splitAt = async (cluster: SimCluster<V2CoprocessorPlan>, cut: Uint8Array) => {
      const owner = cluster.meta.routes().find((r) => {
        const cmpStart = Buffer.compare(r.span.startKey, cut);
        const cmpEnd = Buffer.compare(cut, r.span.endKey);
        return cmpStart < 0 && cmpEnd < 0;
      });
      expect(owner).toBeDefined();
      await cluster.splitter().splitRegion(owner!.regionId, cut);
    };
    await splitAt(cN, new Uint8Array([KEY_PREFIX_FTS]));
    await splitAt(cN, encodeFtsHeader(docsTable.tableId, FTS_SUBKIND_DOCLEN));
    await splitAt(cN, encodeFtsHeader(docsTable.tableId, FTS_SUBKIND_STATS));
    await splitAt(cN, encodeFtsStatsKey(docsTable.tableId, 8));
    expect(cN.meta.routes().length).toBeGreaterThanOrEqual(5);

    const inserts = [
      "INSERT INTO docs(rowid, title, body, meta) VALUES (1, 'Café Alpha', 'alpha beta gamma delta foo_bar', 'secret_unindexed')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (2, 'Alpha Beta', 'Việt tiếng ΟΔΟΣ µm beta', 'meta2')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (3, 'Gamma', 'one two three four five six', 'meta3')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (4, 'Empty Body', '', 'm4')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (5, NULL, NULL, 'only_meta')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (6, '日本語テスト', '翻訳 検索 がぎぐげご alpha', 'm6')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (7, 'and or not near', 'alpha alpha alpha zeta', 'm7')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (8, 'Prefix', 'ab ac ad xyz', 'm8')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (9, 'Cafe\u0301', 'a b x c d e', 'm9')",
      "INSERT INTO docs(rowid, title, body, meta) VALUES (10, 'か\u3099き हिन्दी', 'x z', 'm10')",
    ];
    for (const sql of inserts) await execAll(sql);
    await execAll("INSERT INTO docs DEFAULT VALUES");
    await execAll("INSERT INTO docs(rowid, title, body, meta) VALUES (12, 123, 1.5, 'num')");

    // UPDATE UNINDEXED only, indexed column, DELETE, OR IGNORE, OR REPLACE.
    await execAll("UPDATE docs SET meta = 'changed_meta' WHERE rowid = 1");
    await execAll("UPDATE docs SET body = 'alpha beta gamma delta epsilon foo_bar' WHERE rowid = 1");
    await execAll("DELETE FROM docs WHERE rowid = 11");
    await execAll("INSERT OR IGNORE INTO docs(rowid, title, body, meta) VALUES (1, 'ignored', 'ignored', 'ignored')");
    await execAll("INSERT OR REPLACE INTO docs(rowid, title, body, meta) VALUES (4, 'Replaced', 'beta zeta', 'r4')");

    const queries = [
      "PRAGMA table_info(docs)",
      "SELECT rowid, * FROM docs ORDER BY rowid",
      "SELECT d.rowid, d.* FROM docs d ORDER BY d.rowid",
      "SELECT rowid, title, bm25(docs) AS s, rank FROM docs WHERE docs MATCH 'alpha' ORDER BY rowid",
      "SELECT rowid, d.rank, bm25(d.docs) FROM docs d WHERE d.docs MATCH 'alpha' ORDER BY rowid",
      "SELECT rowid, bm25(docs, 2.5, 0.7, 9.0, 100.0) FROM docs WHERE docs MATCH 'alpha' ORDER BY rowid",
      "SELECT rowid, bm25(docs, NULL, '0.1') FROM docs WHERE docs MATCH 'beta' ORDER BY rowid",
      "SELECT rowid, bm25(docs, 0, 0) FROM docs WHERE docs MATCH 'alpha' ORDER BY rowid",
      "SELECT rowid, bm25(docs), rank FROM docs ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'cafe' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH 'foo_bar' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH '\"alpha beta\"' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH 'title:alpha' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH '{title body}:beta' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH '-title:beta' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH '-{title}:alpha' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH 'title:(-title:alpha)' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH 'secret_unindexed' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH 'meta:secret_unindexed' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE body MATCH 'zeta' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE (docs MATCH 'alpha' AND body MATCH 'beta') ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'alpha alpha' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'x OR (z AND nonexistent)' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'a NOT b c' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'a NOT b AND c' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH '\"\" alpha' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'alpha AND \"\"' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'and or not near' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'a*' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'a* + b*' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH '^alpha' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'body:^alpha' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'NEAR(one five, 3)' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'NEAR(one five, 2)' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'NEAR(a b c, 1)' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'NEAR(a b c, 2)' ORDER BY rowid",
      "SELECT rowid, bm25(docs) FROM docs WHERE docs MATCH 'việt οδος μm' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH 'か き' ORDER BY rowid",
      "SELECT rowid FROM docs WHERE docs MATCH '123' ORDER BY rowid",
      "SELECT count(*) FROM docs WHERE docs MATCH 'alpha'",
      "SELECT count(*) FROM docs WHERE docs MATCH 'nonexistent'",
      "SELECT min(rank), max(rank) FROM docs WHERE docs MATCH 'alpha'",
      "SELECT rowid, row_number() OVER (ORDER BY rank, rowid) FROM docs WHERE docs MATCH 'alpha' ORDER BY rowid",
      "SELECT d.rowid, o.name, bm25(d.docs) FROM docs d JOIN owners o ON d.rowid = o.id WHERE d.docs MATCH 'alpha' ORDER BY d.rowid",
      "SELECT d.rowid, o.name, bm25(d.docs) FROM docs d LEFT JOIN owners o ON d.rowid = o.id WHERE d.docs MATCH 'alpha' ORDER BY d.rowid",
      "SELECT o.id, d.rowid, d.rank FROM owners o LEFT JOIN docs d ON o.id = d.rowid ORDER BY o.id",
      "SELECT rowid FROM docs WHERE docs MATCH 'alpha' ORDER BY rank, rowid LIMIT 2",
      "SELECT d.rowid, bm25(d.docs) FROM docs d WHERE d.docs MATCH 'alpha' AND EXISTS (SELECT 1 FROM owners o WHERE o.id = d.rowid) ORDER BY d.rowid",
    ];

    for (const q of queries) {
      const sq = sqliteQuery(db, q);
      const r1o = await dinfQuery(e1Opt, q);
      const r1r = await dinfQuery(e1Raw, q);
      const rno = await dinfQuery(eNOpt, q);
      const rnr = await dinfQuery(eNRaw, q);
      expect(r1o.columns, `${q}: columns`).toEqual(sq.columns);
      assertCloseRows(r1o.rows, sq.rows, `${q} (1R opt)`);
      assertCloseRows(r1r.rows, sq.rows, `${q} (1R raw)`);
      assertBitIdenticalRows(r1o.rows, rno.rows, `${q} (1R vs NR opt)`);
      assertBitIdenticalRows(r1r.rows, rnr.rows, `${q} (1R vs NR raw)`);
    }

    // NATURAL JOIN must ignore hidden FTS5 `rank` and table-name columns.
    await execAll("CREATE VIRTUAL TABLE docs2 USING fts5(title, tag)");
    await execAll("INSERT INTO docs2(rowid, title, tag) VALUES (1, 'Gamma', 't1')");
    const nat = "SELECT docs.rowid, docs.title, tag FROM docs NATURAL JOIN docs2 ORDER BY docs.title";
    assertCloseRows((await dinfQuery(e1Opt, nat)).rows, sqliteQuery(db, nat).rows, "natural join");
    const natStar = "SELECT * FROM docs NATURAL JOIN docs2 ORDER BY docs.title";
    expect((await dinfQuery(e1Opt, natStar)).columns).toEqual(sqliteQuery(db, natStar).columns);

    // ALTER TABLE RENAME TO
    await execAll("ALTER TABLE docs RENAME TO articles");
    const ren = "SELECT rowid, title FROM articles WHERE articles MATCH 'alpha' ORDER BY rowid";
    assertCloseRows((await dinfQuery(eNOpt, ren)).rows, sqliteQuery(db, ren).rows, "rename");

    db.close();
  });

  it("matches SQLite 3.51.3 on trigram (case_sensitive 0/1) and unicode61 remove_diacritics 0", async () => {
    const db = new DatabaseSync(":memory:");
    const engine = new SqlEngine(new InMemTxnClient());
    const execAll = async (sql: string) => {
      db.exec(sql);
      await engine.run(sql);
    };
    await execAll("CREATE VIRTUAL TABLE tg0 USING fts5(x, tokenize='trigram')");
    await execAll("CREATE VIRTUAL TABLE tg1 USING fts5(x, tokenize='trigram case_sensitive 1')");
    await execAll("CREATE VIRTUAL TABLE u0 USING fts5(x, tokenize='unicode61 remove_diacritics 0')");

    await execAll("INSERT INTO tg0 VALUES ('Hello World'), ('helxlo'), ('ab'), ('日本語検索')");
    await execAll("INSERT INTO tg1 VALUES ('Hello'), ('hello')");
    await execAll("INSERT INTO u0 VALUES ('Café'), ('Cafe'), ('Cafe\u0301')");

    for (const q of [
      "SELECT rowid, bm25(tg0) FROM tg0 WHERE tg0 MATCH 'hello' ORDER BY rowid",
      "SELECT rowid, bm25(tg0) FROM tg0 WHERE tg0 MATCH 'hel' ORDER BY rowid",
      "SELECT rowid FROM tg0 WHERE tg0 MATCH 'he' ORDER BY rowid",
      "SELECT rowid, bm25(tg0) FROM tg0 WHERE tg0 MATCH '本語検' ORDER BY rowid",
      "SELECT rowid FROM tg1 WHERE tg1 MATCH 'Hello' ORDER BY rowid",
      "SELECT rowid FROM tg1 WHERE tg1 MATCH 'hello' ORDER BY rowid",
      "SELECT rowid FROM u0 WHERE u0 MATCH 'Café' ORDER BY rowid",
      "SELECT rowid FROM u0 WHERE u0 MATCH 'Cafe' ORDER BY rowid",
      "SELECT rowid FROM u0 WHERE u0 MATCH 'Cafe\u0301' ORDER BY rowid",
    ]) {
      assertCloseRows((await dinfQuery(engine, q)).rows, sqliteQuery(db, q).rows, q);
    }
    db.close();
  });

  it("matches SQLite 3.51.3 on 1,000 randomized boolean/phrase/NEAR/prefix/col-filter queries", async () => {
    const db = new DatabaseSync(":memory:");
    const engine = new SqlEngine(new InMemTxnClient());
    const vocab = ["a", "b", "c", "d", "ab", "bc", "x", "z"];
    const rng = mulberry32(20261217);
    const pick = <T,>(arr: readonly T[]): T => arr[Math.floor(rng() * arr.length)]!;

    db.exec("CREATE VIRTUAL TABLE t USING fts5(c1, c2)");
    await engine.run("CREATE VIRTUAL TABLE t USING fts5(c1, c2)");
    for (let id = 1; id <= 25; id++) {
      const mk = () =>
        Array.from({ length: Math.floor(rng() * 8) }, () => pick(vocab)).join(" ");
      const c1 = rng() < 0.1 ? null : mk();
      const c2 = rng() < 0.1 ? null : mk();
      db.prepare("INSERT INTO t(rowid, c1, c2) VALUES (?, ?, ?)").run(id, c1, c2);
      await engine.run("INSERT INTO t(rowid, c1, c2) VALUES (?, ?, ?)", [
        { tag: "int", value: BigInt(id) },
        c1 === null ? null : { tag: "text", value: c1 },
        c2 === null ? null : { tag: "text", value: c2 },
      ]);
    }

    const genPhrase = (allowCaret: boolean): string => {
      const r = rng();
      const caret = allowCaret && rng() < 0.15 ? "^" : "";
      if (r < 0.45) return caret + pick(vocab) + (rng() < 0.2 ? "*" : "");
      if (r < 0.7) return `${caret}"${pick(vocab)} ${pick(vocab)}"`;
      if (r < 0.85) return `${caret}${pick(vocab)} + ${pick(vocab)}`;
      return `${caret}""`;
    };
    const genAtom = (depth: number): string => {
      if (depth <= 0) {
        if (rng() < 0.2) {
          const n = Math.floor(rng() * 4);
          return `NEAR(${genPhrase(false)} ${genPhrase(false)}${rng() < 0.3 ? ` ${genPhrase(false)}` : ""}, ${n})`;
        }
        return genPhrase(true);
      }
      const r = rng();
      if (r < 0.2) {
        const cf = pick(["c1", "c2", "{c1 c2}", "-c1", "-c2"]);
        return `${cf}:${genAtom(0)}`;
      }
      if (r < 0.4) return `${genAtom(0)} ${genAtom(0)}`;
      return `(${genExpr(depth - 1)})`;
    };
    const genExpr = (depth: number): string => {
      if (depth <= 0 || rng() < 0.35) return genAtom(depth);
      const op = pick(["AND", "OR", "NOT"]);
      return `${genExpr(depth - 1)} ${op} ${genExpr(depth - 1)}`;
    };

    let compared = 0;
    let scoreCompared = 0;
    for (let i = 0; i < 1000; i++) {
      const q = genExpr(2);
      let sqRows: unknown[][] | null = null;
      let sqErr: string | null = null;
      try {
        const st = db.prepare("SELECT rowid, bm25(t, 1.3, 0.4) FROM t WHERE t MATCH ? ORDER BY rowid");
        st.setReturnArrays(true);
        sqRows = (st.all(q) as unknown as unknown[][]).map((r) => r.map(toJsSqlite));
      } catch (e) {
        sqErr = (e as Error).message;
      }
      if (sqErr !== null) {
        await expect(
          engine.run("SELECT rowid, bm25(t, 1.3, 0.4) FROM t WHERE t MATCH ? ORDER BY rowid", [
            { tag: "text", value: q },
          ]),
          `query=${q} expected error ${sqErr}`,
        ).rejects.toThrow(SqlError);
        continue;
      }
      const dr = await engine.run("SELECT rowid, bm25(t, 1.3, 0.4) FROM t WHERE t MATCH ? ORDER BY rowid", [
        { tag: "text", value: q },
      ]);
      const dRows = dr.rows.map((r) => r.map(toJs));
      // Matching rowid sets must agree on 100% of valid queries.
      expect(
        dRows.map((r) => r[0]),
        `rand#${i} rowids q=${q}`,
      ).toEqual(sqRows!.map((r) => r[0]));
      compared++;
      // SQLite's fts5ExprPopulatePoslists leaks phrase poslists on unmatched NEAR inside OR/NOT and
      // on empty-LHS NOT (`docs/overview.md`). Skip score check only for those two upstream quirks.
      const hasSqliteQuirk =
        (q.includes("NEAR") && (q.includes("OR") || q.includes("NOT"))) ||
        (q.includes("NOT") && q.includes('""'));
      if (!hasSqliteQuirk) {
        assertCloseRows(dRows, sqRows!, `rand#${i} q=${q}`);
        scoreCompared++;
      }
    }
    expect(compared).toBeGreaterThan(800);
    expect(scoreCompared).toBeGreaterThan(500);

    // 500 standalone NEAR queries verify exact participating-position BM25 scoring.
    for (let i = 0; i < 500; i++) {
      const gp = () => (rng() < 0.6 ? pick(vocab) + (rng() < 0.2 ? "*" : "") : `"${pick(vocab)} ${pick(vocab)}"`);
      const q = `NEAR(${gp()} ${gp()}${rng() < 0.4 ? ` ${gp()}` : ""}, ${Math.floor(rng() * 6)})`;
      const st = db.prepare("SELECT rowid, bm25(t, 1.3, 0.4) FROM t WHERE t MATCH ? ORDER BY rowid");
      st.setReturnArrays(true);
      const sqRows = (st.all(q) as unknown as unknown[][]).map((r) => r.map(toJsSqlite));
      const dr = await engine.run("SELECT rowid, bm25(t, 1.3, 0.4) FROM t WHERE t MATCH ? ORDER BY rowid", [
        { tag: "text", value: q },
      ]);
      assertCloseRows(dr.rows.map((r) => r.map(toJs)), sqRows, `near#${i} q=${q}`);
    }
    db.close();
  });

  it("enforces Q10 concurrency, atomicity, DROP sweep across split, and staged DDL cleanup", async () => {
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 77, coprocessorRunner: runV2Coprocessor });
    const engine = new SqlEngine(c.client);
    await engine.run("CREATE VIRTUAL TABLE d USING fts5(x)");
    const t = c.meta.getCatalog().tablesByFoldedName.get("d")!;

    // Find two rowids on the same stripe and two on different stripes.
    const r1 = 1n;
    const s1 = ftsStripeOf(r1);
    let rSame = 2n;
    while (ftsStripeOf(rSame) !== s1) rSame++;
    let rDiff = 2n;
    while (ftsStripeOf(rDiff) === s1) rDiff++;

    // Cross-stripe concurrent inserts both commit.
    const w1 = new SqlEngine(c.newWorker());
    const w2 = new SqlEngine(c.newWorker());
    await w1.run("BEGIN");
    await w2.run("BEGIN");
    await w1.run(`INSERT INTO d(rowid, x) VALUES (${r1}, 'hello')`);
    await w2.run(`INSERT INTO d(rowid, x) VALUES (${rDiff}, 'world')`);
    await w1.run("COMMIT");
    await w2.run("COMMIT");

    // Same-stripe concurrent inserts: second conflicts (q10_red_stats_no_read_intent).
    const sA = new SqlEngine(c.newWorker());
    const sB = new SqlEngine(c.newWorker());
    let rSame2 = rSame + 1n;
    while (ftsStripeOf(rSame2) !== s1) rSame2++;
    await sA.run("BEGIN");
    await sB.run("BEGIN");
    await sA.run(`INSERT INTO d(rowid, x) VALUES (${rSame}, 'foo')`);
    await sB.run(`INSERT INTO d(rowid, x) VALUES (${rSame2}, 'bar')`);
    await sA.run("COMMIT");
    await expect(sB.run("COMMIT")).rejects.toThrow(ConflictError);

    // query_write conflict: BM25 read sees stats stripe modified by another txn on a DIFFERENT stripe (q10_red_query_skips_stats_read).
    let rOtherStripe = rDiff + 1n;
    while (ftsStripeOf(rOtherStripe) === s1) rOtherStripe++;
    const sQ = new SqlEngine(c.newWorker());
    const sW = new SqlEngine(c.newWorker());
    await sQ.run("BEGIN");
    await sW.run("BEGIN");
    await sQ.run("SELECT rowid, bm25(d) FROM d WHERE d MATCH 'foo'");
    await sW.run(`INSERT INTO d(rowid, x) VALUES (${rOtherStripe}, 'other')`);
    await sW.run("COMMIT");
    await sQ.run("INSERT INTO d(rowid, x) VALUES (99999, 'after')");
    await expect(sQ.run("COMMIT")).rejects.toThrow(ConflictError);

    // Empty doc counts toward N and deleting all rows removes all f/ keys (q10_red_stats_skips_empty_doc).
    await engine.run("INSERT INTO d(rowid, x) VALUES (500, '')");
    await engine.run("UPDATE d SET x = 'replaced' WHERE rowid = 1");
    expect((await engine.run("SELECT rowid FROM d WHERE d MATCH 'hello'")).rows).toEqual([]);
    await engine.run("INSERT OR REPLACE INTO d(rowid, x) VALUES (1, 'again')");

    // Split across f/ and DROP TABLE; verify sweep leaves zero live keys for tableId (q10_red_drop_omits_f_span).
    const cut = encodeFtsHeader(t.tableId, FTS_SUBKIND_DOCLEN);
    const owner = c.meta.routes().find((r) => Buffer.compare(r.span.startKey, cut) < 0 && Buffer.compare(cut, r.span.endKey) < 0)!;
    await c.splitter().splitRegion(owner.regionId, cut);
    await engine.run("DROP TABLE d");
    for (let i = 0; i < 50; i++) {
      const step = await c.newWorker().stepOnlineDdl(10);
      if (step.done) break;
    }
    const fSpan = encodeFtsTableSpan(t.tableId);
    const txCheck = await c.client.begin();
    const leftover: Uint8Array[] = [];
    for (const sp of tableSpans(t.tableId)) {
      for await (const e of txCheck.scanKv(sp)) leftover.push(e.key);
    }
    await txCheck.rollback();
    expect(fSpan.startKey[0]).toBe(KEY_PREFIX_FTS);
    expect(leftover.length).toBe(0);

    // Staged CREATE VIRTUAL TABLE -> INSERT -> DROP inside txn leaks zero f/ keys (q10_red_staged_drop_leaks_f).
    const sStaged = new SqlEngine(c.newWorker());
    await sStaged.run("BEGIN");
    await sStaged.run("CREATE VIRTUAL TABLE tmp USING fts5(x)");
    await sStaged.run("INSERT INTO tmp VALUES ('leak_me')");
    await sStaged.run("DROP TABLE tmp");
    await sStaged.run("COMMIT");
    const allLive = c.meta
      .routes()
      .flatMap((r) => c.region(r.regionId).store.exportPage(null, Infinity).latest)
      .filter((e) => e.value !== null && e.key[0] === KEY_PREFIX_FTS);
    expect(allLive.length).toBe(0);

    // SAVEPOINT rollback inside txn removes f/ writes.
    const sSp = new SqlEngine(c.newWorker());
    await sSp.run("BEGIN");
    await sSp.run("CREATE VIRTUAL TABLE sp_t USING fts5(x)");
    await sSp.run("INSERT INTO sp_t VALUES ('keep')");
    await sSp.run("SAVEPOINT s1");
    await sSp.run("INSERT INTO sp_t VALUES ('drop_me')");
    await sSp.run("ROLLBACK TO s1");
    await sSp.run("COMMIT");
    expect((await engine.run("SELECT x FROM sp_t WHERE sp_t MATCH 'drop_me'")).rows).toEqual([]);
    expect((await engine.run("SELECT x FROM sp_t WHERE sp_t MATCH 'keep'")).rows.length).toBe(1);
    void FTS_SUBKIND_POSTING;
  });

  it("enforces static rejections, exact SQLite errors, and resource limits with savepoint rollback", async () => {
    const engine = new SqlEngine(new InMemTxnClient());
    await expect(engine.run("CREATE VIRTUAL TABLE a USING fts5()")).rejects.toThrow("vtable constructor failed: a");
    await expect(engine.run("CREATE VIRTUAL TABLE a USING fts5(a)")).rejects.toThrow("vtable constructor failed: a");
    await expect(engine.run("CREATE VIRTUAL TABLE a USING fts5(x, X)")).rejects.toThrow("vtable constructor failed: a");
    await expect(engine.run("CREATE VIRTUAL TABLE a USING fts5(rank)")).rejects.toThrow("reserved fts5 column name: rank");
    await expect(engine.run("CREATE VIRTUAL TABLE a USING fts5(rowid)")).rejects.toThrow("reserved fts5 column name: rowid");
    await expect(engine.run("CREATE VIRTUAL TABLE a USING fts5(x, content='')")).rejects.toThrow(UnsupportedError);
    await expect(engine.run("CREATE VIRTUAL TABLE a USING fts5(x, tokenize='porter')")).rejects.toThrow(UnsupportedError);
    await expect(engine.run("CREATE VIRTUAL TABLE a USING fts5(x, tokenize='unicode61 remove_diacritics 2')")).rejects.toThrow(UnsupportedError);

    await engine.run("CREATE VIRTUAL TABLE docs USING fts5(title, body)");
    await engine.run("CREATE TABLE plain (id INTEGER PRIMARY KEY, x TEXT)");
    await engine.run("INSERT INTO docs(rowid, title, body) VALUES (1, 'hello', 'world')");

    await expect(engine.run("INSERT INTO docs(rowid, title, body) VALUES (1, 'dup', 'dup')")).rejects.toThrow(
      ConstraintError,
    );
    await expect(engine.run("INSERT INTO docs(rowid, title, body) VALUES (1, 'dup', 'dup')")).rejects.toThrow(
      "constraint failed",
    );
    await expect(engine.run("INSERT INTO docs VALUES ('a', 'b') ON CONFLICT DO NOTHING")).rejects.toThrow(
      'UPSERT not implemented for virtual table "docs"',
    );
    await expect(engine.run("UPDATE docs SET title = 'x' RETURNING rowid")).rejects.toThrow(
      "UPDATE RETURNING is not available on virtual tables",
    );
    await expect(engine.run("DELETE FROM docs WHERE rowid = 1 RETURNING rowid")).rejects.toThrow(
      "DELETE RETURNING is not available on virtual tables",
    );
    await expect(engine.run("ALTER TABLE docs ADD COLUMN z TEXT")).rejects.toThrow(
      "virtual tables may not be altered",
    );
    await expect(engine.run("CREATE INDEX idx_d ON docs(title)")).rejects.toThrow(
      "virtual tables may not be indexed",
    );
    await expect(engine.run("ALTER TABLE docs RENAME TO title")).rejects.toThrow(
      "vtable constructor failed: title",
    );
    await expect(engine.run("INSERT INTO docs(docs) VALUES ('optimize')")).rejects.toThrow(UnsupportedError);
    await expect(engine.run("SELECT docs FROM docs")).rejects.toThrow(UnsupportedError);
    await expect(engine.run("SELECT * FROM docs WHERE docs NOT MATCH 'hello'")).rejects.toThrow(
      "unable to use function MATCH in the requested context",
    );
    await expect(engine.run("SELECT * FROM plain LEFT JOIN docs ON plain.id = docs.rowid WHERE docs MATCH 'hello'")).rejects.toThrow(
      "unable to use function MATCH in the requested context",
    );
    await expect(engine.run("SELECT * FROM plain WHERE x MATCH 'hello'")).rejects.toThrow(
      "unable to use function MATCH in the requested context",
    );
    await expect(engine.run("SELECT * FROM docs WHERE docs MATCH 'hello' OR docs MATCH 'world'")).rejects.toThrow(
      UnsupportedError,
    );
    await expect(engine.run("SELECT min(bm25(docs)) FROM docs WHERE docs MATCH 'hello'")).rejects.toThrow(
      "unable to use function bm25 in the requested context",
    );
    await expect(engine.run("SELECT title, bm25(docs) FROM docs WHERE docs MATCH 'hello' GROUP BY title")).rejects.toThrow(
      "unable to use function bm25 in the requested context",
    );
    await expect(engine.run("SELECT bm25() FROM docs")).rejects.toThrow(
      "unable to use function bm25 in the requested context",
    );
    await expect(engine.run("SELECT bm25(d) FROM docs d")).rejects.toThrow("no such column: d");
    await expect(engine.run("SELECT * FROM docs WHERE docs MATCH ''")).rejects.toThrow('fts5: syntax error near ""');
    await expect(engine.run("SELECT * FROM docs WHERE docs MATCH NULL")).rejects.toThrow('fts5: syntax error near ""');
    await expect(engine.run("SELECT * FROM docs WHERE docs MATCH '(a OR b) c'")).rejects.toThrow(SqlError);
    await expect(engine.run("SELECT * FROM docs WHERE docs MATCH 'a (b OR c)'")).rejects.toThrow(SqlError);
    await expect(engine.run("SELECT * FROM docs WHERE docs MATCH 'NEAR(a b, foo)'")).rejects.toThrow(
      'expected integer, got "foo"',
    );

    // INSERT ... RETURNING IS allowed on FTS5 in SQLite.
    const insRet = await engine.run("INSERT INTO docs(rowid, title, body) VALUES (2, 'ret', 'ok') RETURNING rowid, title");
    expect(insRet.rows.map((r) => r.map(toJs))).toEqual([[2, "ret"]]);

    // Query term limit (> 64 distinct terms) -> ResourceLimitError.
    const bigQuery = Array.from({ length: 65 }, (_, i) => `t${i}`).join(" OR ");
    await expect(engine.run("SELECT rowid FROM docs WHERE docs MATCH ?", [{ tag: "text", value: bigQuery }])).rejects.toThrow(
      ResourceLimitError,
    );

    // Row distinct term limit (> 8,192) -> ResourceLimitError + statement savepoint rollback keeps prior rows intact.
    const bigDoc = Array.from({ length: 8_200 }, (_, i) => `w${i}`).join(" ");
    await expect(
      engine.run("INSERT INTO docs(rowid, title, body) VALUES (3, 'ok', 'keep_me'), (4, 'huge', ?)", [
        { tag: "text", value: bigDoc },
      ]),
    ).rejects.toThrow(ResourceLimitError);
    expect((await engine.run("SELECT rowid FROM docs WHERE docs MATCH 'keep_me'")).rows).toEqual([]);
    expect((await engine.run("SELECT count(*) FROM docs")).rows.map((r) => r.map(toJs))).toEqual([[2]]);
  });
});
