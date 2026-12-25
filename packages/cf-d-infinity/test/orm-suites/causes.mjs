// 記録した文から、テストの失敗を原因ごとにまとめる。
//
// 同じテストを、本物の SQLite の後ろと D∞ で流した 2 つの記録を、文ごとに突き合わせる。失敗したテストの原因は、
// そのテストの中で SQLite と最初に食い違った文にある。食い違いは 3 種類ある。
//   - 誤り (refused / error)。原因は誤りの文面。
//   - 行の順だけが違う。
//   - 値・列の名前・変更した行の数が違う。
// 食い違う文がないテストは、入口の層か差し替えが返す形の違いで、テストの誤りの文面を原因にする。
import { existsSync, readFileSync } from "node:fs";

export function readCorpus(file) {
  if (!existsSync(file)) return [];
  return readFileSync(file, "utf8").split("\n").filter(Boolean).map((l) => JSON.parse(l));
}

/** 文面の中の名前・数・文字列を落とし、同じ原因の誤りを 1 つにまとめる。 */
export function normalizeReason(reason) {
  return reason
    .replace(/no such (table|index): (sqlite_\w+)/, "no such $1: <$2>")
    .replace(/no such (table|column|index): [^<].*/, "no such $1")
    .replace(/(near ")[^"]*(")/, "$1…$2")
    .replace(/(constraint failed): .*/, "$1")
    .replace(/"[^"]{0,80}"/g, '"…"')
    .replace(/\b\d+\b/g, "N");
}

const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);

/** 文 1 つの食い違い。なければ null。 */
export function differenceOf(sqlite, dinf) {
  if (sqlite.outcome !== "ok") return dinf.outcome === "ok" ? "SQLite fails and D∞ accepts" : null;
  if (dinf.outcome !== "ok") return normalizeReason(dinf.reason);
  if (sqlite.digest === undefined) return null;
  if (!same(sqlite.columns, dinf.columns)) return "different column names";
  if (sqlite.digest !== dinf.digest)
    return sqlite.sortedDigest === dinf.sortedDigest
      ? `row order (${/\border\s+by\b/i.test(dinf.sql) ? "with" : "no"} ORDER BY in the text)`
      : /\blimit\b/i.test(dinf.sql) && sqlite.rows === dinf.rows
        ? "row order: LIMIT picks other rows"
        : "different values";
  if (sqlite.changes !== dinf.changes) return "different number of changed rows";
  return null;
}

/** D∞ の記録の各文に、SQLite の記録の同じ文 (同じテストの、同じ文面と引数の、同じ回) を付ける。 */
function paired(dinf, sqlite) {
  const keyed = (rows) => {
    const seen = new Map();
    return rows.map((r) => {
      const k = `${r.test}\0${r.sql}\0${JSON.stringify([r.parameters, r.named])}`;
      const n = seen.get(k) ?? 0;
      seen.set(k, n + 1);
      return [`${k}\0${n}`, r];
    });
  };
  const other = new Map(keyed(sqlite));
  return keyed(dinf).flatMap(([k, r]) => (other.has(k) ? [[other.get(k), r]] : []));
}

export function causesOf(failures, dinf, sqlite) {
  const byTest = new Map();
  const statements = new Map();
  for (const [s, d] of paired(dinf, sqlite)) {
    const cause = differenceOf(s, d);
    if (!cause) continue;
    if (!statements.has(cause)) statements.set(cause, new Set());
    statements.get(cause).add(d.sql);
    if (!byTest.has(d.test)) byTest.set(d.test, { cause, sqlite: s, dinf: d });
  }
  const causes = new Map();
  for (const f of failures) {
    const first = byTest.get(f.test);
    const key = first ? first.cause : `(no differing statement, ${f.layer}) ${f.message.replace(/\d+/g, "N").slice(0, 160)}`;
    const c = causes.get(key) ?? { cause: key, tests: [], example: null, statements: statements.get(key)?.size ?? 0 };
    c.tests.push(f.test);
    if (first && (c.example === null || first.dinf.sql.length < c.example.sql.length))
      c.example = { sql: first.dinf.sql, parameters: first.dinf.parameters, sqlite: first.sqlite.sample, dinf: first.dinf.sample };
    causes.set(key, c);
  }
  return [...causes.values()].sort((a, b) => b.tests.length - a.tests.length);
}
