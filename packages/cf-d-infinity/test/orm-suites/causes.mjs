// 記録した文から、テストの失敗を原因ごとにまとめる。
//
// 同じテストを、本物の SQLite の後ろと D∞ で流した 2 つの記録を、文ごとに突き合わせ、食い違った文から原因を 1 つ選ぶ。
// 食い違いは次の順に強い証拠とみなす。
//   1. D∞ だけが失敗した文 (refused / error) で、その誤りの文面がテストの失敗の文面に出ているもの。
//   2. D∞ だけが失敗した最初の文。
//   3. 行の順・値・列の名前・変更した行の数の、最初の食い違い。
//   4. 新しい行の rowid の違い。後ろの全ての値を変えるので、ほかに証拠がないときだけ原因とする。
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

const NO_ORDER_BY = "row order (no ORDER BY in the text)";
const ROWID = "different rowids chosen for new rows";
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);

/** 文 1 つの食い違い。なければ null。 */
export function differenceOf(sqlite, dinf) {
  if (sqlite.outcome !== "ok") {
    if (dinf.outcome === "ok") return `D∞ accepts what SQLite rejects (${normalizeReason(sqlite.reason)})`;
    return dinf.outcome === "refused" ? normalizeReason(dinf.reason) : null;
  }
  if (dinf.outcome !== "ok") return normalizeReason(dinf.reason);
  if (sqlite.digest === undefined) return null;
  if (!same(sqlite.columns, dinf.columns)) return "different column names";
  if (sqlite.digest !== dinf.digest && sqlite.rows === dinf.rows && /^\s*(insert|replace)\b/i.test(dinf.sql)) return ROWID;
  if (sqlite.digest !== dinf.digest)
    return sqlite.sortedDigest === dinf.sortedDigest
      ? /\border\s+by\b/i.test(dinf.sql)
        ? "row order (with ORDER BY in the text)"
        : NO_ORDER_BY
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

function strongest(differences, message) {
  const errors = differences.filter((d) => d.dinf.reason);
  return (
    errors.find((d) => message.includes(d.dinf.reason.replace(/^[A-Z_]+: /, ""))) ??
    errors[0] ??
    differences.find((d) => d.cause !== ROWID) ??
    differences[0]
  );
}

/**
 * まとめる演算 (GROUP BY・DISTINCT・UNION など) の結果の順だけが違うテスト。SQLite はまとめるために並べ替えるので、順は決まって
 * 見えるが、約束ではない。reverse_unordered_selects はこの順を変えないので、記録から見分ける。食い違いがほかに 1 つでも
 * あれば含めない。
 */
export function groupingOrderTests(dinf, sqlite) {
  const only = new Map();
  for (const [s, d] of paired(dinf, sqlite)) {
    const cause = differenceOf(s, d);
    if (!cause) continue;
    const grouping = cause === NO_ORDER_BY && /\b(group\s+by|distinct|union|intersect|except)\b/i.test(d.sql);
    only.set(d.test, grouping && (only.get(d.test) ?? true));
  }
  return new Set([...only].filter(([, yes]) => yes).map(([test]) => test));
}

export function causesOf(failures, dinf, sqlite) {
  const byTest = new Map();
  const statements = new Map();
  for (const [s, d] of paired(dinf, sqlite)) {
    const cause = differenceOf(s, d);
    if (!cause) continue;
    if (!statements.has(cause)) statements.set(cause, new Set());
    statements.get(cause).add(d.sql);
    if (!byTest.has(d.test)) byTest.set(d.test, []);
    byTest.get(d.test).push({ cause, sqlite: s, dinf: d });
  }
  const causes = new Map();
  for (const f of failures) {
    const first = byTest.has(f.test) ? strongest(byTest.get(f.test), f.message) : undefined;
    const key = first ? first.cause : `(no differing statement, ${f.layer}) ${f.message.replace(/\d+/g, "N").slice(0, 160)}`;
    const c = causes.get(key) ?? { cause: key, error: Boolean(first?.dinf.reason), tests: [], example: null, statements: statements.get(key)?.size ?? 0 };
    c.tests.push(f.test);
    if (first && (c.example === null || first.dinf.sql.length < c.example.sql.length))
      c.example = { sql: first.dinf.sql, parameters: first.dinf.parameters, sqlite: first.sqlite.sample, dinf: first.dinf.sample };
    causes.set(key, c);
  }
  return [...causes.values()].sort((a, b) => b.tests.length - a.tests.length);
}
