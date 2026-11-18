// 生成器 12 (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の「まだない生成器」)。1 つの取引の文を並べて流す。
//
// ORM は、1 つの取引の文を `Promise.all` で並べて流すことがある。Service Binding の取引 (src/entrypoint.ts の RemoteTx) は、文を並べて
// 受け付け、受けた文を、そのまま 1 つの接続 (Db) の query に渡す。Worker の中の取引 (Db.begin() の Txn) も、Txn.query を並べて呼べる。
// SQLite は、1 つの接続の文を 1 つずつ実行するので、並べた文も、送った順に 1 つずつ実行したのと同じ結果になる。
//
// seed から、1 つの取引の台本を作る。台本は文の組の列で、組の中の文は並べて送り (Promise.all)、組と組の間は前の組が終わるのを待つ。
// 最後は COMMIT か ROLLBACK で、ときどき、最後の組と並べて送る。同じ文を、送った順に 1 つずつ、node:sqlite で実行し、文ごとの答え
// (行、変えた行の数、誤りの種類) と、最後の表の中身を比べる。ほかの接続はなく、範囲も動かさない (置き場所だけを seed で変える)。
//
// 取引の出し方は 2 つである。
//   sql     1 つの Db で SQL の BEGIN (か BEGIN IMMEDIATE) を実行し、文と COMMIT を Db.query に、ROLLBACK を RemoteTx.rollback と同じ手順に
//           渡す。Service Binding の取引と同じ道である (src/entrypoint.ts は cloudflare:workers を読むので、シミュレータからは呼べない)。
//   object  Db.begin() の Txn に、文を Txn.query で、確定を Txn.commit で渡す。ROLLBACK は、Txn を捨てて行ロックを放す (Txn に
//           ROLLBACK の手はない)。SAVEPOINT は sql の出し方だけが使う。
//
// 組の大きさを 1 に固めた台本 (serial) も流す。並べない実行が合うことは、比べる側 (node:sqlite の答え、誤りの種類の読み方) が正しい
// ことの確かめである。
import { DatabaseSync } from "node:sqlite";
import { Db } from "../src/client/db";
import { asNumbers, prng, SimCluster } from "./sim";

export type OverlapMode = "sql" | "object";

interface Stmt {
  sql: string;
  params: number[];
}

interface Script {
  mode: OverlapMode;
  begin: "BEGIN" | "BEGIN IMMEDIATE";
  /** 文の組。組の中は並べて送る。 */
  groups: Stmt[][];
  /** 終わり方と、最後の組と並べて送るか。 */
  end: "COMMIT" | "ROLLBACK";
  endWithLast: boolean;
  shards: number;
}

/** 文ごとの答え。行は数にして比べる (INTEGER は JS の数に収まる)。 */
type Answer = { rows: unknown[][]; changes: number } | { error: string };

export interface OverlapRun {
  script: string;
  /** 並べて送った組の数 (2 つ以上の文の組)。 */
  overlapped: number;
  /** 食い違い (文の答え、終わりの成否、最後の表)。 */
  wrong: string[];
}

const INITIAL = 20;

/** 誤りを、SQLite と比べられる種類にする。 */
function kindOf(message: string): string {
  if (/UNIQUE constraint failed/i.test(message)) return "unique";
  if (/NOT NULL constraint failed/i.test(message)) return "not null";
  if (/no such savepoint/i.test(message)) return "no such savepoint";
  if (/cannot (commit|rollback) - no transaction is active/i.test(message)) return "no transaction";
  return `other: ${message.slice(0, 120)}`;
}

function script(seed: number, mode: OverlapMode, serial: boolean): Script {
  const rnd = prng(seed * 7919 + (mode === "sql" ? 1 : 2));
  const pick = (n: number) => Math.floor(rnd() * n);
  const shapes: (() => Stmt)[] = [
    () => ({ sql: "SELECT id, v FROM t WHERE id = ?", params: [1 + pick(24)] }),
    () => ({ sql: "SELECT count(*) AS c, coalesce(sum(v), 0) AS s FROM t", params: [] }),
    () => ({ sql: "SELECT id, v FROM t WHERE g = ? ORDER BY id", params: [pick(4)] }),
    () => ({ sql: "UPDATE t SET v = v + ? WHERE id = ? RETURNING v", params: [1 + pick(9), 1 + pick(12)] }),
    () => ({ sql: "UPDATE t SET v = v + 1 WHERE g = ?", params: [pick(4)] }),
    () => ({ sql: "INSERT INTO t(id, g, v) VALUES (?, ?, ?)", params: [15 + pick(16), pick(4), 7] }),
    () => ({ sql: "INSERT INTO t(id, g, v) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET v = v + 1000 RETURNING v", params: [1 + pick(30), pick(4), 3] }),
    () => ({ sql: "DELETE FROM t WHERE id = ?", params: [1 + pick(24)] }),
    () => ({ sql: "INSERT INTO t(id, g, v) SELECT id + 100, g, v FROM t WHERE g = ?", params: [pick(4)] }),
    () => ({ sql: "INSERT INTO t(id, g, v) VALUES (?, ?, ?), (?, ?, ?)", params: [40 + pick(10), pick(4), 1, 50 + pick(10), pick(4), 2] }),
    // 同じ行を何度も書く。並べると、2 つの文が同じ取引の書き込みを重ねずに読む。
    () => ({ sql: "UPDATE t SET v = v * 2 WHERE id = ? RETURNING v", params: [1 + pick(4)] }),
  ];
  // savepoint は 1 つだけ開く (同じ名前を重ねない)。D∞ の savepoint は名前ごとに 1 つで、SQLite の入れ子の同じ名前とは違う
  // (この生成器の確かめることではない)。送る順は作った順なので、開いているかは、ここで数えればよい。
  let open = false;
  const savepoint = (): Stmt => {
    if (!open) {
      open = true;
      return { sql: "SAVEPOINT a", params: [] };
    }
    if (rnd() < 0.6) return { sql: "ROLLBACK TO a", params: [] };
    open = false;
    return { sql: "RELEASE a", params: [] };
  };
  const groups: Stmt[][] = [];
  const total = 6 + pick(8);
  let n = 0;
  while (n < total) {
    const size = serial ? 1 : 1 + pick(4);
    const group: Stmt[] = [];
    for (let i = 0; i < size && n < total; i++, n++) {
      const sp = mode === "sql" && rnd() < 0.2;
      group.push(sp ? savepoint() : shapes[pick(shapes.length)]!());
    }
    groups.push(group);
  }
  return {
    mode, begin: rnd() < 0.5 ? "BEGIN" : "BEGIN IMMEDIATE", groups,
    end: rnd() < 0.7 ? "COMMIT" : "ROLLBACK", endWithLast: !serial && rnd() < 0.5, shards: 1 + pick(3),
  };
}

const SCHEMA = "CREATE TABLE t(id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL)";
const SEED = `INSERT INTO t(id, g, v) VALUES ${Array.from({ length: INITIAL }, (_v, i) => `(${i + 1}, ${(i + 1) % 4}, ${(i + 1) * 10})`).join(", ")}`;

/** 送った順に 1 つずつ実行した SQLite の答え。 */
function serialAnswers(s: Script): { answers: Answer[]; end: string; table: unknown[][] } {
  const lite = new DatabaseSync(":memory:");
  lite.exec(SCHEMA);
  lite.exec(SEED);
  lite.exec(s.begin);
  const answers: Answer[] = [];
  for (const st of s.groups.flat()) {
    try {
      const prep = lite.prepare(st.sql);
      if (/^\s*(SELECT|INSERT|UPDATE|DELETE)/i.test(st.sql) && (/RETURNING|^\s*SELECT/i.test(st.sql))) {
        const rows = prep.all(...st.params).map((r) => Object.values(r));
        answers.push({ rows, changes: /^\s*SELECT/i.test(st.sql) ? 0 : rows.length });
      } else {
        const r = prep.run(...st.params);
        answers.push({ rows: [], changes: /^\s*(INSERT|UPDATE|DELETE)/i.test(st.sql) ? Number(r.changes) : 0 });
      }
    } catch (e) {
      answers.push({ error: kindOf((e as Error).message) });
    }
  }
  let end = "ok";
  try {
    lite.exec(s.end);
  } catch (e) {
    end = kindOf((e as Error).message);
  }
  const table = lite.prepare("SELECT id, g, v FROM t ORDER BY id").all().map((r) => Object.values(r));
  return { answers, end, table };
}

/** RemoteTx.rollback と同じ手順 (src/entrypoint.ts)。前の文の後に並び、番が来たときに取引が開いていれば ROLLBACK を実行する。 */
function rollbackLikeRemoteTx(db: Db): Promise<unknown> {
  return db.rollbackIfOpen();
}

const answerOf = (p: Promise<{ values: unknown[][]; changes: number }>): Promise<Answer> =>
  p.then((r) => ({ rows: asNumbers(r.values as never[][]), changes: r.changes }), (e: Error) => ({ error: kindOf(e.message) }));

export async function runOverlap(seed: number, mode: OverlapMode, o: { serial?: boolean } = {}): Promise<OverlapRun> {
  const s = script(seed, mode, o.serial === true);
  const c = new SimCluster({ shards: s.shards, seed });
  const admin = new Db(c);
  await admin.ddl(SCHEMA);
  await admin.query(SEED);
  const want = serialAnswers(s);
  const got: Answer[] = [];
  let end = "ok";
  const bind = (st: Stmt) => st.params.map(BigInt);
  if (mode === "sql") {
    const db = new Db(c, { retries: 0 });
    await db.query(s.begin);
    const finish = () => (s.end === "COMMIT" ? db.query("COMMIT") : rollbackLikeRemoteTx(db));
    for (const [i, group] of s.groups.entries()) {
      const last = i === s.groups.length - 1;
      const sent = group.map((st) => answerOf(db.query(st.sql, bind(st))));
      const ending = last && s.endWithLast ? finish().then(() => "ok", (e: Error) => kindOf(e.message)) : null;
      got.push(...(await Promise.all(sent)));
      if (ending) end = await ending;
    }
    if (!s.endWithLast) end = await finish().then(() => "ok", (e: Error) => kindOf(e.message));
  } else {
    // Db.begin() の取引は楽観の取引である (行ロックを取らず、COMMIT で確かめる)。ほかの接続がないので、確定は通る。
    const tx = await new Db(c, { retries: 0 }).begin();
    const finish = () => (s.end === "COMMIT" ? tx.commit() : tx.unlockAll());
    for (const [i, group] of s.groups.entries()) {
      const last = i === s.groups.length - 1;
      const sent = group.map((st) => answerOf(tx.query(st.sql, bind(st))));
      const ending = last && s.endWithLast ? finish().then(() => "ok", (e: Error) => kindOf(e.message)) : null;
      got.push(...(await Promise.all(sent)));
      if (ending) end = await ending;
    }
    if (!s.endWithLast) end = await finish().then(() => "ok", (e: Error) => kindOf(e.message));
  }
  await c.settle();
  const wrong: string[] = [];
  const flat = s.groups.flat();
  flat.forEach((st, i) => {
    if (JSON.stringify(got[i]) !== JSON.stringify(want.answers[i])) {
      wrong.push(`statement ${i + 1} (${st.sql} ${JSON.stringify(st.params)}) answered ${JSON.stringify(got[i]).slice(0, 160)}, serial SQLite ${JSON.stringify(want.answers[i]).slice(0, 160)}`);
    }
  });
  if (end !== want.end) wrong.push(`${s.end} ended with ${end}, serial SQLite with ${want.end}`);
  const table = asNumbers((await new Db(c).query("SELECT id, g, v FROM t ORDER BY id")).values as unknown[][]);
  if (JSON.stringify(table) !== JSON.stringify(want.table)) {
    const have = new Map<unknown, string>(table.map((r) => [r[0], JSON.stringify(r)]));
    const need = new Map<unknown, string>(want.table.map((r) => [r[0], JSON.stringify(r)]));
    const diff = [...new Set([...have.keys(), ...need.keys()])].filter((k) => have.get(k) !== need.get(k)).slice(0, 4);
    wrong.push(`the table after ${s.end} differs from serial SQLite at rows ${diff.map((k) => `${String(k)}: ${have.get(k) ?? "missing"} vs ${need.get(k) ?? "missing"}`).join("; ")}`);
  }
  const text = `${mode}, ${s.shards} shards, ${s.begin}: ${s.groups.map((g) => `[${g.map((x) => x.sql.slice(0, 28)).join(" | ")}]`).join(" ")} ${s.endWithLast ? "with" : "then"} ${s.end}`;
  return { script: text, overlapped: s.groups.filter((g) => g.length > 1).length + (s.endWithLast ? 1 : 0), wrong };
}
