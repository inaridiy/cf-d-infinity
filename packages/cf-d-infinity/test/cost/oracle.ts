// 費用オラクル (規則 2, I6): SQLite が索引で引く文は、D∞ でも読む行と往復が表の大きさに依らない。
//
// seed ごとに表定義を 1 つ作り、同じ熱い行に詰め物を N 行と 4N 行足した 2 つのデータで、生成した文を 1 つずつ測る。
// 当たる行は 2 つのデータで同じなので、SQLite の計画が「読む行は詰め物の数に依らない」形なら、D∞ の読む行と RPC も
// 増えてはならない。増え方を見るのは、絶対値の上限より強い: ページの先読みのような一定の余分は通し、表を読み切る計画だけを
// 捕まえる。絶対値の上限も併せて見る (熱い行を何度も読み直す計画は、増え方には出ない)。
//
// 答えも毎回 SQLite と比べる。最後に、費用の増えなかった文を 1 つの取引で続けて流し、未確定の書込が積み重なった中でも
// 答えが合い、費用が単独のときから膨らまないことを確かめる。

import { MERGE_PAGE_BYTES, runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import { UnsupportedError } from "../../src/errors";
import { SqliteOracle } from "../oracle/sqlite-oracle";
import { InMemTxnClient, buildRandomRegionSpans } from "../sim/inmem-txn";
import { SeededRng } from "../sim/virtual-runtime";
import { Draws, ddlOf, generateCteTwiceStatement, generateKeyRangeStatement, generateNestedOnceStatement, generateNestedOnceUpdate, generateOrderedFilterStatement, generatePerRowStatement, generateSchema, generateStatement, loadStatements, type Schema, type Stmt } from "./generator";
import { CostBed, answerDiff, sqliteVerdict, tableRegions, type Layout, type Measure, type Mode, type Outcome } from "./harness";

export interface Options {
  /** 文の数。 */
  statements: number;
  /** 小さい方のデータの詰め物の数。大きい方は 4 倍。 */
  rows: number;
  /** 取引で続けて流す文の数の上限。 */
  txnStatements: number;
  /** 落ちた文を小さくする。 */
  shrink: boolean;
  /** 最適化を止めた D∞ で測る (オラクルが、索引を使わない計画を見つけることの確認用)。 */
  disableOptimizations?: boolean;
  /** Region の分け方。省けば seed で決める。 */
  layout?: Layout;
}

export const DEFAULTS: Options = { statements: 60, rows: 300, txnStatements: 100, shrink: true };

export type Kind = "answer" | "refused" | "rows-grow" | "rpcs-grow" | "rows-over" | "held-over" | "columns-over" | "once-over" | "examined-over" | "trips-over" | "txn-answer" | "txn-cost";

export interface Finding {
  kind: Kind;
  /** 原因の分類。既知のものは KNOWN に名前がある。 */
  cause: string;
  seed: number;
  index: number;
  sql: string;
  tags: string[];
  detail: string;
}

export interface StatementCost {
  index: number;
  sql: string;
  tags: string[];
  bounded: boolean;
  small: Pick<Measure, "rows" | "rpcs" | "trips" | "methods">;
  large?: Pick<Measure, "rows" | "rpcs" | "trips" | "methods">;
}

export interface TxnCost {
  statements: number;
  rpcs: number;
  trips: number;
  rows: number;
  /** 同じ文を単独で流したときの合計。 */
  aloneRpcs: number;
  aloneTrips: number;
  commit: { rpcs: number; trips: number };
}

export interface SeedReport {
  seed: number;
  layout: Layout;
  ddl: string[];
  findings: Finding[];
  costs: StatementCost[];
  txn: TxnCost[];
  /** 落ちた文を小さくした再現。 */
  repro: string[];
}

/** 読む行の増え方: 詰め物を 4 倍にしたとき、1.5 倍と少しを超えたら、表の大きさに比例している。 */
const rowsGrow = (small: number, large: number) => large > small * 1.5 + 32;
/** RPC の増え方: ページが 1 つ増える分は通す。 */
const rpcsGrow = (small: number, large: number) => large > small + 2;
/** 読む行の上限。熱い行は全部で百数十行で、索引の項目と本体を別に数えても、1 文がこれを超えて読む理由はない。 */
const ROWS_BUDGET = 2_000;
/** 1 つの Region のカーソルが同時に持つページの大きさの上限 (併合の予算。Region の記憶は 128 MiB)。 */
const HELD_BUDGET = MERGE_PAGE_BYTES;

/**
 * 原因の分類。文の形と SQLite の計画から決める。上にあるものを先に当てる。
 * 1 つの文が複数の原因を持つことがあるので、分類は入口の目安である。
 */
export function causeOf(stmt: Stmt, plan: readonly string[]): string {
  const text = plan.join(" / ");
  // 高々 1 行に決まる文の ORDER BY を、SQLite は評価しない (計画に、並べ替えも、その中の副問い合わせも出ない)。
  if (stmt.tags.includes("sub-in-order") && !/CORRELATED|SCALAR SUBQUERY|TEMP B-TREE/.test(text)) return "order-by-one-row";
  if (/\(n>\? AND n<\?\)/.test(text) && / LIKE '/.test(stmt.sql)) return "like-prefix";
  if (/LIST SUBQUERY/.test(text)) return "in-subquery-driver";
  if (stmt.tags.includes("derived-agg")) return "derived-aggregate";
  // 主キーを書いていない ORDER BY ... LIMIT。同じ順位の行の順は主キーで決まる (tie-order.ts) ので、索引の順に読める。
  if ((stmt.tags.includes("latest") || stmt.tags.includes("paging")) && /ORDER BY a\.c( DESC)? LIMIT/.test(stmt.sql)) return "order-ties";
  // 書換えが直す原因 (PENDING)。
  if (/MULTI-INDEX OR/.test(text)) return "or-across-columns";
  if (stmt.tags.includes("corr-range-only") || stmt.tags.includes("corr-range")) return "correlated-range";
  // 1 列の主キーを、範囲か順序で読んでいる。slot ごとの区間とその併合で読める (test/pk-order.test.ts) ので、これだけが
  // 原因の文は、もう増えない。副問い合わせを持つ文は、その評価が原因でありうるので、下の形の分類に回す。
  // SQLite は、結合の相手の列 (`b.p = a.id`) にもその範囲を移して使う。
  if (stmt.tags.includes("minmax") && /^SEARCH \S+( USING (COVERING INDEX sqlite_autoindex_t\d_1|INTEGER PRIMARY KEY))?$/m.test(plan.join("\n"))) return "pk-order";
  if (!stmt.tags.includes("subquery")) {
    if (/PRIMARY KEY \((\w+=\? AND )*(rowid|id)[<>]\?/.test(text) || /sqlite_autoindex_t\d_1 \(id[<>]\?/.test(text)) return "pk-order";
    if (/\((p|q)>\? AND (p|q)<\?\)/.test(text) && /\.id (BETWEEN|>=|<=|<|>) /.test(stmt.sql)) return "pk-order";
    if (/USING INDEX \w+ \(\w+=\? AND rowid[<>]\?/.test(text)) return "pk-order";
  }
  if (stmt.tags.includes("minmax")) return "min-max";
  if (stmt.tags.includes("latest")) return "ordered-limit";
  // 形からは原因を決められないもの。文のいちばん特徴のある形を名前にする。
  const shape = ["paging", "derived", "cte", "sub-in-having", "sub-in-order", "sub-in-set", "sub-in-select", "subquery", "union", "group-join", "join", "group", "distinct", "count", "update", "delete", "insert-select", "upsert", "insert"].find((t) => stmt.tags.includes(t));
  return `other:${shape ?? "single"}`;
}

/**
 * 直していない原因。再現は test/open/cost-index-access.test.ts。ここにある分類の、費用の検出は落とさない。
 * 答えの違いと拒否は、常に落とす。
 */
export const KNOWN: Record<string, string> = {
  "like-prefix": "NOCASE の列への `LIKE 'abc%'` を、索引の範囲にしない",
  "or-across-columns":
    "列をまたぐ OR は、今より多く読みうる形では和にしない (範囲だけの項がある、別の条件の索引で絞れていて点読みでない項がある、5 項以上)。残りの多くは、OR の外の相関副問い合わせが原因",
  "in-subquery-driver": "IN (副問い合わせ) の結果から外側を索引で引かない",
  "ordered-filter:no-range":
    "主キーを宣言した rowid の表を、鍵の範囲なしで鍵の順に読み、ほかの列の条件で絞る文は、表を 1 度読む (往復は増えない)。項目を束で読めば条件が濃いときに止まれるが、" +
    "薄いときと小さい表では往復が増え、どちらかは統計がなければ分からない",
  "order-by-one-row": "高々 1 行に決まる文でも、ORDER BY の中の副問い合わせを評価する (SQLite は並べ替えごと省く)",
  "derived-aggregate": "集約したビューとの結合で、外側の等値をビューの中へ伝えない",
};
/**
 * まだ入れていない計画の書換えが直す原因。書換えを入れたコミットが、ここから外す。`other:*` は、形から原因を
 * 決められない検出で、下の書換えのどれかが直す。全部の書換えが入れば、ここは空になる。
 */
export const PENDING: Record<string, string> = {
  "other:*":
    "表の統計がないので、まだ入れていない選び方。2 つの索引が使えるときの選び方 (当たりの多い列の等値より、ORDER BY の順に読めて範囲で " +
    "絞れる索引。再現は test/open/cost-index-access.test.ts) と、形からは決まらない内部結合の順序: 先頭の表も索引で絞れていて、SQLite が " +
    "行数の見積もりで別の表から読み始める文、WHERE が NULL を落とす LEFT JOIN を SQLite が内部結合として読み始める文。" +
    "先頭の表が読み切る形で、後ろの表に等値か IN がある内部結合は、その表から読み始める (src/sql/join-start.ts)",
};
const known = (cause: string) => cause in KNOWN || cause in PENDING || ("other:*" in PENDING && cause.startsWith("other:"));
/** D∞ の計画が、表の行か、宣言した主キーの項目を、slot ごとの区間 (slot の数である 64 以上の区間) で読むか。 */
const readsSlotRuns = (plan: string) => /CoprocessorScan\((tbl|idx):.*spans=(6[4-9]|[7-9]\d|\d{3,})\)/.test(plan);

const cost = (m: Measure) => ({ rows: m.rows, rpcs: m.rpcs, trips: m.trips, methods: m.methods });
const modeOf = (stmt: Stmt): Mode => (stmt.kind === "select" ? "auto" : "rollback");
const statementAt = (schema: Schema, seed: number, index: number) => generateStatement(new Draws(new SeededRng(seed * 100_003 + index)), schema, index);
/** 返す行が決まっていない導出表の上の、行ごとの値の文。ほかの文の乱数と混ぜないので、足しても元の文の並びは変わらない。 */
const perRowAt = (schema: Schema, seed: number, index: number) => generatePerRowStatement(new Draws(new SeededRng(seed * 100_019 + index + 5_000_000)), schema, index);
/** 同じく、どの行を返すかが決まっていない CTE を何か所かで読む文。 */
const cteTwiceAt = (schema: Schema, seed: number, index: number) => generateCteTwiceStatement(new Draws(new SeededRng(seed * 100_043 + index + 9_000_000)), schema, index);
/** 外側の行に依らない副問い合わせの中に、相関副問い合わせを持つ文。 */
const nestedOnceAt = (schema: Schema, seed: number, index: number) => generateNestedOnceStatement(new Draws(new SeededRng(seed * 100_057 + index + 13_000_000)), schema, index);
const nestedOnceUpdateAt = (schema: Schema, seed: number, index: number) => generateNestedOnceUpdate(new Draws(new SeededRng(seed * 100_069 + index + 17_000_000)), schema, index);
/** 主キーの順に読んで、ほかの列の条件に当たる行を n 件取る文。 */
const orderedFilterAt = (schema: Schema, seed: number, index: number) => generateOrderedFilterStatement(new Draws(new SeededRng(seed * 100_103 + index + 21_000_000)), schema, index);
/** 主キーの範囲と、索引の列の範囲の両方を持つ文 (カーソルでのページ送り)。 */
const keyRangeAt = (schema: Schema, seed: number, index: number) => generateKeyRangeStatement(new Draws(new SeededRng(seed * 100_129 + index + 25_000_000)), schema, index);
/**
 * 鍵の順に読んで条件に当たる行を n 件取る文の上限。SQLite は鍵の順に行を調べて、n 件当たれば止まる。D∞ も、調べる行は
 * その定数倍までで、往復は表の大きさに依らない。
 * - 読む行: EXAMINED_FACTOR × (SQLite が調べた行 + Region ごとの取り分) + slot の頭出し。Region は、それぞれ自分の上位 n 件を
 *   選ぶので、Region 1 つにつき「n 件当たるまでの行」(n ÷ 当たる割合) を余分に調べうる。Region 1 つにつき SLOT_SEEKS 行は、
 *   slot の頭出し (束ごとに、slot 1 つにつき 1 行) と、最初の束 (当たりの割合を知る前に読む 64 件ほどの項目と行)。
 * - 直列の往復: ORDERED_TRIPS まで。
 */
const EXAMINED_FACTOR = 4;
const SLOT_SEEKS = 256;
const ORDERED_TRIPS = 10;
/** seed ごとに流す、行ごとの値の文と、CTE を何か所かで読む文の数 (それぞれ)。 */
const PER_ROW_STATEMENTS = 12;

interface Beds {
  small: CostBed;
  large: CostBed;
}

async function buildBeds(schema: Schema, opts: Options, layout: Layout, seed: number): Promise<Beds> {
  const engine = { disableOptimizations: Boolean(opts.disableOptimizations) };
  return { small: await CostBed.build(schema, opts.rows, layout, seed, engine), large: await CostBed.build(schema, opts.rows * 4, layout, seed, engine) };
}

interface Checked {
  bounded: boolean;
  plan: string[];
  small: Measure;
  large?: Measure;
  problems: { kind: Kind; detail: string }[];
}

/** 1 文を 2 つのデータで測り、答えと費用を確かめる。 */
async function check(beds: Beds, stmt: Stmt, schema: Schema): Promise<Checked> {
  const mode = modeOf(stmt);
  // SQLite が受け付けない文は生成器の誤り。
  const plan = beds.small.queryPlan(stmt.sql);
  const verdict = sqliteVerdict(plan, stmt, schema);
  const problems: Checked["problems"] = [];
  const small = await beds.small.measure(stmt.sql, mode);
  if ("error" in small.outcome && small.outcome.unsupported) problems.push({ kind: "refused", detail: small.outcome.error });
  const diff = answerDiff(stmt, beds.small.sqlite(stmt.sql, mode), small.outcome);
  if (diff) problems.push({ kind: "answer", detail: `詰め物 ${beds.small.n} 行: ${diff}` });
  // SQLite も表の大きさに比例して読む文は、大きい方では流さない (相関のある文は 2 乗で遅くなる)。
  if (!verdict.bounded) return { bounded: false, plan, small, problems };
  const large = await beds.large.measure(stmt.sql, mode);
  const diffLarge = answerDiff(stmt, beds.large.sqlite(stmt.sql, mode), large.outcome);
  if (diffLarge) problems.push({ kind: "answer", detail: `詰め物 ${beds.large.n} 行: ${diffLarge}` });
  // 読む行と違って、既知の原因でも通さない (Region の記憶を超えれば、Region が止まる)。
  const held = Math.max(small.held, large.held);
  if (held > HELD_BUDGET) problems.push({ kind: "held-over", detail: `カーソルが同時に持つページ ${(held / 2 ** 20).toFixed(1)} MiB` });
  const numbers = `読む行 ${small.rows} → ${large.rows}、RPC ${small.rpcs} → ${large.rpcs} (${large.methods})、直列の往復 ${small.trips} → ${large.trips}`;
  if (rowsGrow(small.rows, large.rows)) problems.push({ kind: "rows-grow", detail: numbers });
  else if (rpcsGrow(small.rpcs, large.rpcs)) problems.push({ kind: "rpcs-grow", detail: numbers });
  else if (small.rows > ROWS_BUDGET) problems.push({ kind: "rows-over", detail: numbers });
  return { bounded: true, plan, small, large, problems };
}

/**
 * 落ちる文を作る乱数の列を小さくする。列の一部を 0 にする・削る・値を減らす、を、同じ種類の落ち方が残る限り続ける。
 * 0 はどの選択でもいちばん単純な形なので、列が小さくなるほど文も短くなる。
 */
async function shrinkDraws(schema: Schema, serial: number, draws: readonly number[], fails: (stmt: Stmt) => Promise<boolean>): Promise<Stmt> {
  let best = [...draws];
  let bestStmt = generateStatement(new Draws(best), schema, serial);
  let budget = 250;
  const attempt = async (candidate: number[]): Promise<boolean> => {
    if (budget-- <= 0) return false;
    let stmt: Stmt;
    try {
      stmt = generateStatement(new Draws(candidate), schema, serial);
    } catch {
      return false;
    }
    // 使われた分だけを残す。文が同じか、長くなるものは試さない。
    const used = stmt.draws;
    if (stmt.sql === bestStmt.sql || stmt.sql.length > bestStmt.sql.length) return false;
    if (!(await fails(stmt))) return false;
    best = used;
    bestStmt = stmt;
    return true;
  };
  for (let improved = true; improved && budget > 0; ) {
    improved = false;
    for (let size = Math.max(1, best.length >> 1); size >= 1; size >>= 1) {
      for (let at = 0; at + size <= best.length; ) {
        const zeroed = best.map((v, i) => (i >= at && i < at + size ? 0 : v));
        const removed = [...best.slice(0, at), ...best.slice(at + size)];
        if ((best.slice(at, at + size).some((v) => v !== 0) && (await attempt(zeroed))) || (await attempt(removed))) improved = true;
        else at += size;
      }
    }
    for (let at = 0; at < best.length; at++) {
      const v = best[at]!;
      if (v > 1 && (await attempt(best.map((x, i) => (i === at ? v >> 1 : x))))) improved = true;
      else if (v > 0 && (await attempt(best.map((x, i) => (i === at ? v - 1 : x))))) improved = true;
    }
  }
  return bestStmt;
}

/** 文が触れない表と、なくても落ちる索引を落とす。 */
async function shrinkSchema(schema: Schema, stmt: Stmt, opts: Options, layout: Layout, seed: number, kind: Kind): Promise<Schema> {
  const mentioned = new Set([...stmt.sql.matchAll(/\bt[1-9]\b/g)].map((m) => m[0]));
  // 親の表は、子の鍵の型を決めるので残す。
  const keep = new Set<string>();
  const visit = (name: string) => {
    if (keep.has(name)) return;
    keep.add(name);
    const t = schema.tables.find((x) => x.name === name)!;
    for (const p of [t.parent, t.parent2]) if (p) visit(p);
  };
  for (const name of mentioned) visit(name);
  let best: Schema = { tables: schema.tables.filter((t) => keep.has(t.name)) };
  const stillFails = async (candidate: Schema) => {
    const beds = await buildBeds(candidate, opts, layout, seed);
    try {
      return (await check(beds, stmt, candidate)).problems.some((p) => p.kind === kind);
    } catch {
      return false;
    } finally {
      beds.small.close();
      beds.large.close();
    }
  };
  if (!(await stillFails(best))) return schema;
  for (const t of best.tables)
    for (const ix of t.indexes) {
      const candidate: Schema = { tables: best.tables.map((x) => (x === best.tables.find((y) => y.name === t.name) ? { ...x, indexes: x.indexes.filter((i) => i.name !== ix.name) } : x)) };
      if (await stillFails(candidate)) best = candidate;
    }
  return best;
}

export async function runSeed(seed: number, options: Partial<Options> = {}): Promise<SeedReport> {
  const opts = { ...DEFAULTS, ...options };
  const schema = generateSchema(new Draws(new SeededRng(seed)));
  const layout: Layout = opts.layout ?? (["dgu", "1R", "split"] as const)[seed % 3]!;
  const report: SeedReport = { seed, layout, ddl: ddlOf(schema), findings: [], costs: [], txn: [], repro: [] };
  const beds = await buildBeds(schema, opts, layout, seed);
  try {
    // 行ごとの値の文。費用は数えず、答えの性質だけを、小さい表と大きい表で確かめる。
    for (let index = 0; index < PER_ROW_STATEMENTS * 2; index++) {
      const stmt = index % 2 ? cteTwiceAt(schema, seed, index) : perRowAt(schema, seed, index);
      for (const bed of [beds.small, beds.large]) {
        const got = await bed.measure(stmt.sql, "auto");
        const diff = answerDiff(stmt, bed.sqlite(stmt.sql, "auto"), got.outcome, (sql, params) => bed.oracle.run(sql, params).rows);
        if (diff) report.findings.push({ kind: "answer", cause: stmt.perRow ? "per-row" : "cte-twice", seed, index, sql: stmt.sql, tags: stmt.tags, detail: `詰め物 ${bed.n} 行: ${diff}` });
        // 何か所かで読む CTE は、どの参照も読まない列を Region から受け取らない (中身に読む列だけを書いた文と同じ)。
        if (!stmt.sameColumns || "error" in got.outcome) continue;
        const narrow = await bed.measure(stmt.sameColumns.narrow, "auto");
        if (got.received > narrow.received)
          report.findings.push({ kind: "columns-over", cause: "cte-twice", seed, index, sql: stmt.sql, tags: stmt.tags, detail: `詰め物 ${bed.n} 行: 受け取った値 ${got.received} バイト、読む列だけを書いた文は ${narrow.received} バイト\n  ${stmt.sameColumns.narrow}` });
      }
    }
    // 外側の行に依らない副問い合わせは、中に相関副問い合わせがあっても、1 度だけ評価する。文の読む行と RPC は、
    // 副問い合わせを除いた文と、副問い合わせだけの文の和を超えない。
    for (let index = 0; index < PER_ROW_STATEMENTS; index++) {
      const stmt = nestedOnceAt(schema, seed, index);
      const bed = beds.small;
      const got = await bed.measure(stmt.sql, "auto");
      const at = { cause: "nested-once", seed, index, sql: stmt.sql, tags: stmt.tags };
      const diff = answerDiff(stmt, bed.sqlite(stmt.sql, "auto"), got.outcome);
      if (diff) report.findings.push({ kind: "answer", ...at, detail: `詰め物 ${bed.n} 行: ${diff}` });
      if ("error" in got.outcome) continue;
      const outer = await bed.measure(stmt.once!.outer, "auto");
      const inner = await bed.measure(stmt.once!.inner, "auto");
      if (got.rows > outer.rows + inner.rows || got.rpcs > outer.rpcs + inner.rpcs)
        report.findings.push({
          kind: "once-over",
          ...at,
          detail: `読む行 ${got.rows} (外側 ${outer.rows} + 副問い合わせ ${inner.rows})、RPC ${got.rpcs} (外側 ${outer.rpcs} + 副問い合わせ ${inner.rpcs})\n  ${got.methods}`,
        });
    }
    // 鍵の順に読んで、ほかの列の条件に当たる行を n 件取る文。SQLite が実際に調べた行と比べる。
    for (let index = 0; index < PER_ROW_STATEMENTS * 2; index++) {
      const stmt = orderedFilterAt(schema, seed, index);
      const at = { cause: stmt.keyOrder!.whole ? "ordered-filter:no-range" : `ordered-filter:${stmt.keyOrder!.density}`, seed, index, sql: stmt.sql, tags: stmt.tags };
      for (const bed of [beds.small, beds.large]) {
        const got = await bed.measure(stmt.sql, "auto");
        const diff = answerDiff(stmt, bed.sqlite(stmt.sql, "auto"), got.outcome);
        if (diff) report.findings.push({ kind: "answer", ...at, detail: `詰め物 ${bed.n} 行: ${diff}` });
        const examined = bed.examined(stmt.sql, stmt.keyOrder!.counted);
        if (examined === null || "error" in got.outcome) continue;
        const numbers = `詰め物 ${bed.n} 行: SQLite が調べた行 ${examined}、D∞ の読む行 ${got.rows}、RPC ${got.rpcs} (${got.methods})、直列の往復 ${got.trips}`;
        const { rate, need } = stmt.keyOrder!;
        const regions = tableRegions(layout);
        const allowed = EXAMINED_FACTOR * (examined + regions * (rate > 0 ? Math.ceil(need / rate) : 0)) + regions * SLOT_SEEKS;
        if (got.rows > allowed) report.findings.push({ kind: "examined-over", ...at, detail: `${numbers}、上限 ${allowed}` });
        if (got.trips > ORDERED_TRIPS) report.findings.push({ kind: "trips-over", ...at, cause: `ordered-filter:${stmt.keyOrder!.density}`, detail: numbers });
      }
    }
    // 主キーの範囲と、索引の列の範囲の両方を持つ文。SQLite が主キーの範囲で数行を読むなら、D∞ の読む行も表の大きさに依らない
    // (範囲だけで絞る読み方どうしの順: optimizer-spans.ts)。既知の原因には数えない。
    for (let index = 0; index < PER_ROW_STATEMENTS; index++) {
      const stmt = keyRangeAt(schema, seed, index);
      const res = await check(beds, stmt, schema);
      for (const p of res.problems)
        report.findings.push({ kind: p.kind, cause: "key-range", seed, index, sql: stmt.sql, tags: stmt.tags, detail: `${p.detail}\n  SQLite: ${res.plan.join(" / ")}` });
    }
    const clean: { stmt: Stmt; alone: Measure }[] = [];
    const shrunk = new Set<string>();
    for (let index = 0; index < opts.statements; index++) {
      const stmt = statementAt(schema, seed, index);
      const res = await check(beds, stmt, schema);
      report.costs.push({ index, sql: stmt.sql, tags: stmt.tags, bounded: res.bounded, small: cost(res.small), ...(res.large ? { large: cost(res.large) } : {}) });
      let cause = causeOf(stmt, res.plan);
      // 相関の範囲を定数に替えても費用が増えるなら、原因は相関の範囲ではない。文の形の分類 (other:*) に回す。
      if (cause === "correlated-range" && stmt.withoutRange && res.problems.some((p) => p.kind === "rows-grow" || p.kind === "rpcs-grow")) {
        const [small, large] = [await beds.small.measure(stmt.withoutRange, modeOf(stmt)), await beds.large.measure(stmt.withoutRange, modeOf(stmt))];
        if (rowsGrow(small.rows, large.rows) || rpcsGrow(small.rpcs, large.rpcs)) cause = causeOf({ ...stmt, tags: stmt.tags.filter((t) => !t.startsWith("corr-range")) }, res.plan);
      }
      for (const p of res.problems) {
        report.findings.push({ kind: p.kind, cause, seed, index, sql: stmt.sql, tags: stmt.tags, detail: `${p.detail}\n  SQLite: ${res.plan.join(" / ")}` });
        // 同じ種類・同じ原因の落ち方は、seed ごとに最初の 1 つだけを小さくする。
        const tolerated = p.kind !== "answer" && p.kind !== "refused" && known(cause);
        if (!opts.shrink || tolerated || shrunk.has(`${p.kind}/${cause}`)) continue;
        shrunk.add(`${p.kind}/${cause}`);
        const small = await shrinkDraws(schema, index, stmt.draws, async (s) => {
          try {
            return (await check(beds, s, schema)).problems.some((q) => q.kind === p.kind);
          } catch {
            return false;
          }
        });
        const less = await shrinkSchema(schema, small, opts, layout, seed, p.kind);
        const again = await buildBeds(less, opts, layout, seed);
        try {
          const final = await check(again, small, less);
          report.repro.push(
            [
              `${p.kind} (${cause}) seed ${seed} の ${index} 番目の文を小さくしたもの:`,
              ...ddlOf(less).map((s) => `  ${s};`),
              `  ${small.sql};`,
              ...final.problems.map((q) => `  ${q.kind}: ${q.detail}`),
              `  SQLite: ${final.plan.join(" / ")}`,
              `  D∞:\n${(await again.small.explain(small.sql)).replace(/^/gm, "    ")}`,
            ].join("\n"),
          );
        } finally {
          again.small.close();
          again.large.close();
        }
      }
      if (res.bounded && res.problems.length === 0 && !("error" in res.small.outcome)) clean.push({ stmt, alone: res.small });
    }

    // 対話の取引: 費用の増えなかった文を、1 つの取引で続けて流す。
    const picked = clean.slice(0, opts.txnStatements);
    if (picked.length >= 5)
      for (const bed of [beds.small, beds.large]) {
        const total: TxnCost = { statements: picked.length, rpcs: 0, trips: 0, rows: 0, aloneRpcs: 0, aloneTrips: 0, commit: { rpcs: 0, trips: 0 } };
        await bed.begin();
        const suspects = new Map<number, Measure>();
        for (const [k, { stmt, alone }] of picked.entries()) {
          const got = await bed.measure(stmt.sql, "txn");
          const diff = answerDiff(stmt, bed.sqlite(stmt.sql, "txn"), got.outcome);
          const where = { cause: causeOf(stmt, []), seed, index: k, sql: stmt.sql, tags: stmt.tags };
          if (diff) report.findings.push({ kind: "txn-answer", ...where, detail: `取引の ${k} 文目 (詰め物 ${bed.n} 行): ${diff}` });
          if (costsMoreInTxn(got, alone, bed.n)) suspects.set(k, got);
          total.rpcs += got.rpcs;
          total.trips += got.trips;
          total.rows += got.rows;
          total.aloneRpcs += alone.rpcs;
          total.aloneTrips += alone.trips;
        }
        const commit = await bed.end("COMMIT");
        total.commit = { rpcs: commit.rpcs, trips: commit.trips };
        report.txn.push(total);
        if (suspects.size === 0) continue;
        // alone は、取引の前の文が何も書いていないデータで測った。前の文が、範囲の端になる値を書き換えれば、当たる行は正しく増える。
        // 同じ文を同じ順に、1 文ずつ確定しながら別の写しへ流し、その文の番のデータでの単独の費用と比べ直す。
        const twin = await CostBed.build(schema, bed.n, layout, seed, { disableOptimizations: Boolean(opts.disableOptimizations) });
        try {
          for (const [k, { stmt }] of picked.slice(0, Math.max(...suspects.keys()) + 1).entries()) {
            const alone = await twin.measure(stmt.sql, "auto");
            const got = suspects.get(k);
            if (!got || !costsMoreInTxn(got, alone, bed.n)) continue;
            report.findings.push({
              kind: "txn-cost",
              cause: readsSlotRuns(await twin.explain(stmt.sql)) ? "key-order-own-writes" : causeOf(stmt, []),
              seed, index: k, sql: stmt.sql, tags: stmt.tags,
              detail: `取引の ${k} 文目 (詰め物 ${bed.n} 行): 読む行 単独 ${alone.rows} → 取引 ${got.rows}、RPC ${alone.rpcs} → ${got.rpcs} (${got.methods})、直列の往復 ${alone.trips} → ${got.trips}`,
            });
          }
        } finally {
          twin.close();
        }
      }
  } finally {
    beds.small.close();
    beds.large.close();
  }
  return report;
}

/** 取引の中では、自分の書込を重ねて読む分だけ余分が要る。単独のときの数倍を超えたら、読み方が変わっている。 */
const costsMoreInTxn = (got: Measure, alone: Measure, n: number) => got.rows > alone.rows * 3 + 64 + n / 4 || got.rpcs > alone.rpcs * 2 + 4;

/** 落とす検出: 答えの違い・拒否と、既知でない原因の費用。 */
export function failures(report: SeedReport): Finding[] {
  return report.findings.filter(
    // 取引の中でだけ費用が増える形は、原因が既知でも落とす: 取引が書いた後の読取は、書いた鍵を Region に除かせて読む。
    (f) => f.kind === "answer" || f.kind === "refused" || f.kind === "held-over" || f.kind === "txn-answer" || f.kind === "txn-cost" || !known(f.cause),
  );
}

export function formatFinding(f: Finding): string {
  return `${f.kind} (${f.cause}) seed ${f.seed} #${f.index} [${f.tags.join(",")}]\n  ${f.sql}\n  ${f.detail}`;
}

/**
 * 答えのオラクル: 同じ生成器の文を、書込を実際に積み重ねながら流し、1 文ごとに SQLite と比べる。
 * 表は乱数で切った複数の Region に分かれ、1 ページは 3 行。前半は単独の文、後半は 1 つの取引の中で流す
 * (未確定の書込が、後の文の読取に重なる)。書込の後は、表の中身も丸ごと比べる。
 */
export async function runAnswers(seed: number, statements: number): Promise<string[]> {
  const schema = generateSchema(new Draws(new SeededRng(seed)));
  const client = new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 4 + (seed % 5)), maxBatchRows: 3, coprocessorRunner: runV2Coprocessor });
  // 奇数の seed では、項目を束で読む読み方の束を小さくする: 数十行の表でも、束を重ね、予算を超えて表を読む計画に切り替わる。
  const engine = new SqlEngine(client, seed % 2 ? { orderedFilter: { first: 2, budget: 16 } } : {});
  const oracle = new SqliteOracle();
  const problems: string[] = [];
  const both = async (stmt: Pick<Stmt, "sql" | "ordered" | "perRow" | "sameColumns">, label: string) => {
    let want: Outcome;
    let got: Outcome;
    try {
      want = { rows: oracle.run(stmt.sql).rows };
    } catch (e) {
      want = { error: (e as Error).message, unsupported: false };
    }
    try {
      got = { rows: (await engine.run(stmt.sql)).rows };
    } catch (e) {
      got = { error: (e as Error).message, unsupported: e instanceof UnsupportedError };
    }
    if ("error" in got && got.unsupported) problems.push(`${label}: 拒否 ${got.error}\n  ${stmt.sql}`);
    const diff = answerDiff(stmt as Stmt, want, got, (sql, params) => oracle.run(sql, params).rows);
    if (diff) problems.push(`${label}: ${diff}\n  ${stmt.sql}`);
  };
  try {
    for (const sql of [...ddlOf(schema), ...loadStatements(schema, 0, 40)]) {
      oracle.db.exec(sql);
      await engine.run(sql);
    }
    const order = (name: string) => schema.tables.find((t) => t.name === name)!.pkCols.join(", ");
    for (let index = 0; index < statements && problems.length < 5; index++) {
      if (index === statements >> 1) await both({ sql: "BEGIN", ordered: false }, "BEGIN");
      const stmt = statementAt(schema, seed + 7_000_000, index);
      const label = `seed ${seed} の ${index} 番目 (${index >= statements >> 1 ? "取引の中" : "単独"})`;
      // 5 文に 1 度、返す行が決まっていない導出表の上の、行ごとの値の文も流す。
      if (index % 5 === 4) await both(perRowAt(schema, seed, index), `${label} の行ごとの値`);
      if (index % 5 === 2) await both(cteTwiceAt(schema, seed, index), `${label} の、何か所かで読む CTE`);
      if (index % 5 === 3) await both(nestedOnceAt(schema, seed, index), `${label} の、相関を中に持つ副問い合わせ`);
      if (index % 5 === 0) await both(orderedFilterAt(schema, seed, index), `${label} の、鍵の順に読んで条件に当てる文`);
      await both(stmt, label);
      // 20 文に 1 度、行に依らない副問い合わせ (中に相関を持つ) を SET に置いた UPDATE。副問い合わせは、書き換える表を読む。
      const writes = index % 20 === 9 ? [stmt, nestedOnceUpdateAt(schema, seed, index)] : [stmt];
      if (writes.length > 1) await both(writes[1]!, `${label} の、相関を中に持つ副問い合わせの UPDATE`);
      for (const w of writes) {
        if (w.kind === "select") continue;
        const table = /\b(?:INTO|UPDATE|FROM) (t[1-9])\b/.exec(w.sql)![1]!;
        await both({ sql: `SELECT * FROM ${table} ORDER BY ${order(table)}`, ordered: true }, `${label} の後の ${table}`);
      }
    }
    await both({ sql: seed % 2 ? "COMMIT" : "ROLLBACK", ordered: false }, "取引の終わり");
    for (const t of schema.tables) await both({ sql: `SELECT * FROM ${t.name} ORDER BY ${order(t.name)}`, ordered: true }, `最後の ${t.name}`);
  } finally {
    oracle.close();
  }
  return problems;
}

// ---- 自分の書込の後の読取 ----

/** 取引の中の 1 文の検出。 */
export interface OwnWriteFinding {
  /** answer: SQLite と答えが違う。rows / rpcs: 単独のときより読む行・RPC が増える。exclude: 読み飛ばす鍵の一覧が大き過ぎる。 */
  kind: "answer" | "rows" | "rpcs" | "exclude";
  cause: string;
  sql: string;
  detail: string;
}

/** Coprocessor の 1 回の要求に載せてよい、読み飛ばす鍵の大きさ。超えるなら、今の読み方 (Worker が読んで重ねる) に戻る。 */
export const EXCLUDE_BYTES_CAP = 256 << 10;

/**
 * 取引が書いた後の読取の、費用と答え。
 *
 * 取引の確定していない書込は、Region からは見えない。Region は書いた鍵を読み飛ばして答え、Worker が自分の行を足す。だから取引の中の
 * 文の費用は、書いた鍵を除いたデータに流したときの費用になる。同じ文を、確定した後のデータと、そこから書いた鍵を消したデータとに
 * 単独で流し直して、比べる:
 * - 読む行は、2 つの大きい方に、取引が書いた鍵の数を足した分まで (読み飛ばした分だけ、先へ読み進む)
 * - RPC は、2 つの大きい方を超えない (自分の行は手元にあるので、減ることはある)
 * - 読み飛ばす鍵の一覧は、1 回の要求で EXCLUDE_BYTES_CAP まで、取引が書いた鍵の大きさまで
 * 答えは、同じ取引を流した SQLite と比べる。
 *
 * 確定した後のデータだけと比べるのでは足りない。途中で止まる文は、先頭の行が全部この取引の書いた行だと、取引の中だけ先へ読む:
 * `ORDER BY g, c DESC LIMIT 1` の先頭の g を全部書き換えた後、Region は次の g の組を読む (その組が 160 行なら 160 行)。
 * 書いた行だけが当たる EXISTS は、Region では最後まで当たらない。どちらも、書いた鍵を除いたデータに流したときの費用と同じ。
 *
 * 単独の費用を取引の前に測ってはならない: 書込で当たる行が増えた文は、取引の中で正しく多く読む。
 *
 * 流し方: 生成した文のうち、単独で SQLite と同じ答えを返す SELECT を集める。取引を開き、生成した INSERT・UPDATE・DELETE を
 * それぞれ 2 つまで流してから、集めた SELECT を順に流して測る。確定し、同じ SELECT を単独で流して測る。
 * 書いた鍵を消し、もう 1 度流して測る。
 */
/**
 * 取引が書いた後の読取で、単独のときより費用が増える、直していない形。答えは同じ。再現は test/open/own-writes-early-stop.test.ts。
 * 取引の書いた行は、Region の答えの後に足す。集約と上位 n 件は、それで費用が変わらない。途中で止まる走査では、足す位置で変わる。
 */
export const KNOWN_OWN_WRITES: Record<string, string> = {
  "stream-order":
    "索引の順に流して Worker が上位 n 件で止める走査 (上位 n 件を Region に任せていない) は、取引が索引の項目を書いた後、Worker が索引を自分で読む",
};
/** D∞ の計画が、並んだ入力を当てにする上位 n 件の下で、上位 n 件を任せていない Coprocessor の走査を流すか。 */
const streamsInOrder = (plan: string) => {
  const scan = /TopN\([^)]*presorted\)[\s\S]*?CoprocessorScan\(([^\n]*)\)/.exec(plan);
  return scan !== null && !scan[1]!.includes("topN(");
};

export async function runOwnWrites(seed: number, options: { statements?: number; rows?: number } = {}): Promise<{ findings: OwnWriteFinding[]; selects: number; staged: number }> {
  const statements = options.statements ?? 80;
  const schema = generateSchema(new Draws(new SeededRng(seed)));
  const layout: Layout = (["dgu", "1R", "split"] as const)[seed % 3]!;
  const bed = await CostBed.build(schema, options.rows ?? 300, layout, seed);
  const findings: OwnWriteFinding[] = [];
  try {
    const selects: { stmt: Stmt; plan: string[] }[] = [];
    const writes: Stmt[] = [];
    for (let index = 0; index < statements; index++) {
      const stmt = statementAt(schema, seed + 3_000_000, index);
      const mode = modeOf(stmt);
      const alone = await bed.measure(stmt.sql, mode);
      if ("error" in alone.outcome || answerDiff(stmt, bed.sqlite(stmt.sql, mode), alone.outcome)) continue;
      if (stmt.kind === "select") selects.push({ stmt, plan: bed.queryPlan(stmt.sql) });
      else writes.push(stmt);
    }
    await bed.begin();
    // INSERT・UPDATE・DELETE を、それぞれ 2 つまで。1 行も当たらなかった文は数えない。
    const done = { insert: 0, update: 0, delete: 0 };
    for (const stmt of writes) {
      const kind = stmt.kind as keyof typeof done;
      if (done[kind] >= 2) continue;
      const held = bed.staged().keys.length;
      const got = await bed.measure(stmt.sql, "txn");
      const diff = answerDiff(stmt, bed.sqlite(stmt.sql, "txn"), got.outcome);
      if (diff) findings.push({ kind: "answer", cause: "write", sql: stmt.sql, detail: diff });
      if (bed.staged().keys.length > held) done[kind]++;
    }
    const staged = bed.staged();
    const inside: Measure[] = [];
    for (const { stmt, plan } of selects) {
      const got = await bed.measure(stmt.sql, "txn");
      inside.push(got);
      const diff = answerDiff(stmt, bed.sqlite(stmt.sql, "txn"), got.outcome);
      if (diff) findings.push({ kind: "answer", cause: causeOf(stmt, plan), sql: stmt.sql, detail: diff });
    }
    // 確定した後の同じデータで、単独に流す。次に、書いた鍵を消したデータで、同じ文を流す。
    await bed.end("COMMIT");
    const after: Measure[] = [];
    const explained: string[] = [];
    for (const { stmt } of selects) {
      after.push(await bed.measure(stmt.sql, "auto"));
      explained.push(await bed.explain(stmt.sql));
    }
    await bed.erase(staged.keys);
    for (const [i, { stmt, plan }] of selects.entries()) {
      const got = inside[i]!;
      const alone = after[i]!;
      const rest = await bed.measure(stmt.sql, "auto");
      if ("error" in alone.outcome || "error" in rest.outcome || "error" in got.outcome) continue;
      const cause = /\bscan×/.test(got.methods) && streamsInOrder(explained[i]!) ? "stream-order" : readsSlotRuns(explained[i]!) ? "key-order-own-writes" : causeOf(stmt, plan);
      const where = { cause, sql: stmt.sql };
      const numbers = `読む行 単独 ${alone.rows}、書いた鍵を除いて ${rest.rows} → 取引 ${got.rows}、RPC ${alone.rpcs} (${alone.methods})、${rest.rpcs} (${rest.methods}) → ${got.rpcs} (${got.methods})、書いた鍵 ${staged.keys.length}`;
      if (got.rows > Math.max(alone.rows, rest.rows) + staged.keys.length) findings.push({ kind: "rows", ...where, detail: numbers });
      if (got.rpcs > Math.max(alone.rpcs, rest.rpcs)) findings.push({ kind: "rpcs", ...where, detail: numbers });
      if (got.excludeBytes > Math.min(EXCLUDE_BYTES_CAP, staged.bytes)) findings.push({ kind: "exclude", ...where, detail: `読み飛ばす鍵 ${got.excludeBytes} バイト、書いた鍵 ${staged.bytes} バイト` });
    }
    return { findings, selects: selects.length, staged: staged.keys.length };
  } finally {
    bed.close();
  }
}
