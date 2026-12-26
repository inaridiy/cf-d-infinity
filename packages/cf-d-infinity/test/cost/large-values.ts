// 費用オラクル (規則 2, I6) の、大きい値の部: 行の外に置く値 (TOAST。64 KiB を超える列の値を、512 KiB ずつのチャンクにして行の
// 隣に置く) と、行の中に置いたままの大きい値を持つ表で、文が読む量を確かめる。
//
// test/cost/oracle.ts の生成器の行は小さく、値の大きさに比例する費用を見ていない: チャンクを読む往復、Worker が受け取る量、
// Region が手元に持つ量。ここでは seed ごとに表 (鍵の形と Region の分け方を変える) と文を作り、文ごとに次を確かめる。
// 上限は、同じ文を流した SQLite の答えから決める。
//
// - 答えが SQLite と同じ。
// - 大きい列を読まない文は、チャンクを 1 つも読まない (chunks-unselected)。
// - 大きい列を読む文が読むチャンクは、読む必要のある値のチャンクの数まで (chunks-over)。読む必要のある値は、文ごとに
//   「その値の大きさを返す SQL」で決めてあり、SQLite で数える。同じチャンクを 2 度読めば、これを超える。
// - 表が分かれていて、Region ごとに上位 n 件を選ぶ文では、行の置き場所から数えた、Region ごとの上位 n 行のチャンクの数まで
//   (chunks-over-regions)。
// - 直列の往復は、値の数に比例しない: 形ごとの定数 + 読む必要のあるバイト / 2 MiB まで (trips-over)。Region の 1 回の応答は
//   1 MiB までで、Worker は 1 つの Region へ 4 つまで同時に送るので、1 往復で 4 MiB まで運べる。
// - Worker が受け取る量は、答えの大きさの定数倍まで (received-over)。
// - Region のカーソルが同時に持つ量は、併合の予算 (8 MiB) まで (held-over)。
//
// 文は、単独 (auto) と、書ける取引の中 (txn。開いて流して取り消す) の両方で測る。取引の中では、鍵で読む文を Worker が点読取で
// 読むので、チャンクも Worker が読む (codec/toast.ts の水和)。単独の文は Region が組み立てる。

import { DEFAULT_TOAST_HYDRATION_BATCH_BYTES, TOAST_CHUNK_BYTES, TOAST_COL_THRESHOLD_BYTES } from "../../src/codec/toast";
import { encodeDataKeyForPk } from "../../src/codec/index-entry";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX, compareBytes, concatBytes, encodeDataSlotPrefix } from "../../src/codec/key";
import type { CoprocessorRunner, KeySpan, TxnClient, TxnHandle } from "../../src/contracts/phase1";
import { MERGE_PAGE_BYTES, runV2Coprocessor, v2CoprocessorWithFaults } from "../../src/exec/coprocessor";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import type { SqlValue } from "../../src/value";
import { compareStrictResults } from "../oracle/sqlite-oracle";
import { spansFromCuts, tableSlotCuts } from "../sim/region-cuts";
import { SeededRng } from "../sim/virtual-runtime";
import { CostBed, type BedHooks, type Measure, type Outcome } from "./harness";
import { resetWorkerHeld, workerHeld } from "./worker-held";

/** 測る相手に掛ける変異 (陰性対照)。 */
export type Mutation =
  /** 大きさの分かっている値を、応答に載る分ずつに分けて並べて読むのをやめる (batchGet の sizes を渡さない)。 */
  | "no-sizes"
  /** Region が、文の読まない列も行から取り出す (列を刈らない)。答えは同じ。 */
  | "no-prune"
  /** Region の上位 n 件が、候補の全部の行の大きい値を読んでから選ぶ。答えは同じ。 */
  | "eager-top-n";

export type LargeKind = "answer" | "chunks-unselected" | "chunks-over" | "chunks-over-regions" | "trips-over" | "received-over" | "held-over" | "worker-held-over";
export type Mode = "auto" | "txn";

export interface LargeFinding {
  kind: LargeKind;
  /** 原因の分類 (文の形から決める)。直していないものは KNOWN_LARGE に名前がある。 */
  cause: string;
  seed: number;
  index: number;
  mode: Mode;
  sql: string;
  detail: string;
}

export interface LargeCost {
  index: number;
  mode: Mode;
  shape: string;
  sql: string;
  /** 読む必要のある大きい値の、チャンクの数とバイト。 */
  needChunks: number;
  needBytes: number;
  answerBytes: number;
  cost: Pick<Measure, "rows" | "chunks" | "rpcs" | "trips" | "received" | "held" | "methods">;
  /** Worker が 1 回の水和で持った、生の行と水和した行のバイト (いちばん大きい 1 行を除く。worker-held.ts)。 */
  worker: { input: number; output: number };
}

export interface LargeReport {
  seed: number;
  layout: string;
  key: string;
  ddl: string[];
  findings: LargeFinding[];
  costs: LargeCost[];
}

/** 鍵の形: 行そのものが鍵、主キーを宣言した rowid の表 (項目と行が別)、WITHOUT ROWID。 */
type KeyForm = "ipk" | "text" | "without-rowid";

interface LargeStmt {
  /** 形の名前 (原因の分類に使う)。 */
  shape: string;
  sql: string;
  /** 読む必要のある大きい値の大きさを 1 行ずつ返す SQL。なければ、大きい列を読まない文。 */
  need?: string;
  ordered?: boolean;
  /**
   * Region が上位 n 件まで行う文の、候補の全部を並びの順に返す SQL (id と、大きくなりうる値の大きさ) と n (LIMIT)。表がいくつかの
   * Region に分かれていれば、Region ごとに自分の上位 n 行の値を読むので、読んでよいチャンクの数を、これと行の置き場所から数える。
   */
  topN?: { readonly pool: string; readonly n: number };
  /** 書く文。取引の中でだけ流し、取り消す。 */
  write?: boolean;
  /** 書く文が書き直す行の大きさを 1 行ずつ返す SQL (行の中に置いた大きい値を持つ行。書き直すには、行を 1 度は読む)。 */
  rewrites?: string;
}

const KIB = 1024;
/** n バイトの文字列を作る式 (D∞ と SQLite が同じ値を作る)。頭に行の印を付けて、行ごとに違う値にする。 */
const text = (mark: string, bytes: number) => `'${mark}:' || substr(replace(hex(zeroblob(${Math.ceil(bytes / 2)})), '00', 'ab'), 1, ${bytes - mark.length - 1})`;
const blob = (bytes: number) => `CAST(replace(hex(zeroblob(${Math.ceil(bytes / 2)})), '00', 'q7') AS BLOB)`;

/** 表 wide の 1 行の、値の大きさの合計を返す式。 */
const WIDE_BYTES = "length(small) + length(m1) + length(m2) + length(m3) + length(m4) + length(m5) + length(m6) + length(m7)";

/** 表 doc の 1 行。body と extra が大きい値になりうる列。 */
interface DocRow {
  n: number;
  g: number;
  body: number;
  extra: number | null;
}

/**
 * 群 g ごとに、値の大きさの違う行を置く。
 * - g = 1: 中くらいの値がたくさん (1 チャンクの値が 24 個、合わせて約 2.4 MiB)。値の数に比例する往復が出る所。
 * - g = 2: 大きい値が少し (1.2〜1.8 MiB の値が 5 個、合わせて約 7.5 MiB と、300 KiB の extra)。応答の上限で切れる所。
 * - g = 3: 行の中の値と外の値の混在 (1 KiB と 70〜90 KiB)。extra は一部だけ。
 * - g = 4: 小さい値だけ。
 * - g >= 10: 詰め物。
 */
function docRows(rng: SeededRng): DocRow[] {
  const rows: DocRow[] = [];
  let n = 0;
  for (let i = 0; i < 24; i++) rows.push({ n: ++n, g: 1, body: rng.int(80, 121) * KIB, extra: null });
  for (let i = 0; i < 5; i++) rows.push({ n: ++n, g: 2, body: rng.int(1200, 1801) * KIB, extra: 300 * KIB });
  for (let i = 0; i < 12; i++) rows.push({ n: ++n, g: 3, body: i % 2 ? rng.int(70, 91) * KIB : KIB, extra: i % 4 === 3 ? 200 * KIB : i % 4 === 1 ? 100 : null });
  for (let i = 0; i < 30; i++) rows.push({ n: ++n, g: 4, body: rng.int(50, 400), extra: null });
  for (let i = 0; i < 160; i++) rows.push({ n: ++n, g: 10 + (i % 8), body: rng.int(20, 200), extra: null });
  return rows;
}

function schema(seed: number) {
  const rng = new SeededRng(seed * 7_368_787 + 3);
  const key = rng.pick<KeyForm>(["ipk", "text", "without-rowid"]);
  const layout = rng.pick(["1R", "dgu", "split", "mid"] as const);
  const idType = key === "ipk" ? "INTEGER PRIMARY KEY" : "TEXT PRIMARY KEY";
  const id = (n: number) => (key === "ipk" ? String(n) : `'d${String(n).padStart(4, "0")}'`);
  const docs = docRows(rng);
  const ddl = [
    `CREATE TABLE doc (id ${idType}, g INTEGER NOT NULL, title TEXT, body TEXT, extra BLOB, note TEXT)${key === "without-rowid" ? " WITHOUT ROWID" : ""}`,
    "CREATE INDEX doc_g ON doc (g)",
    ...(rng.bool(0.5) ? ["CREATE UNIQUE INDEX doc_title ON doc (title)"] : ["CREATE INDEX doc_title ON doc (title)"]),
    // 行の中に置いたままの大きい値: 60 KiB の列が 7 つで、1 行が約 420 KiB (行の外に出るのは、列が 64 KiB を超えるか、行が 512 KiB を
    // 超えるとき)。
    "CREATE TABLE wide (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, small TEXT, m1 TEXT, m2 TEXT, m3 TEXT, m4 TEXT, m5 TEXT, m6 TEXT, m7 TEXT)",
    "CREATE INDEX wide_g ON wide (g)",
    // doc を鍵で引く結合の、外側の表。
    `CREATE TABLE ref (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, doc ${key === "ipk" ? "INTEGER" : "TEXT"})`,
    "CREATE INDEX ref_g ON ref (g)",
    // 計算する列 (VIRTUAL) を持つ表。その列を出す文は、元の列を全部取り出してから計算する。
    "CREATE TABLE vdoc (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, title TEXT, body TEXT, tl INTEGER GENERATED ALWAYS AS (length(title) + g) VIRTUAL)",
    "CREATE INDEX vdoc_g ON vdoc (g)",
  ];
  const load = [
    ...docs.map((d) => `INSERT INTO doc VALUES (${id(d.n)}, ${d.g}, 't${d.n}', ${text(`b${d.n}`, d.body)}, ${d.extra === null ? "NULL" : blob(d.extra)}, 'note ${d.n}')`),
    ...Array.from({ length: 6 }, (_, i) => `INSERT INTO wide VALUES (${i + 1}, 1, 's${i + 1}', ${Array.from({ length: 7 }, (_, m) => text(`w${i + 1}m${m + 1}`, 60 * KIB)).join(", ")})`),
    ...Array.from({ length: 40 }, (_, i) => `INSERT INTO wide VALUES (${i + 7}, ${2 + (i % 4)}, 's${i + 7}', 'a', 'b', 'c', 'd', 'e', 'f', 'g')`),
    // 行の中の大きい値の行を、合わせて水和の予算 (4 MiB) を超えるだけ: 420 KiB が 12 行で約 5 MiB (g = 9)。
    ...Array.from({ length: 12 }, (_, i) => `INSERT INTO wide VALUES (${i + 101}, 9, 's${(i * 7) % 12}', ${Array.from({ length: 7 }, (_, m) => text(`x${i}m${m}`, 60 * KIB)).join(", ")})`),
    // VIRTUAL 列を持つ表。500 KiB の値が 10 行で約 5 MiB。
    ...Array.from({ length: 10 }, (_, i) => `INSERT INTO vdoc (id, g, title, body) VALUES (${i + 1}, 1, 'v${(i * 7) % 10}', ${text(`v${i}`, 500 * KIB)})`),
    ...docs.filter((d) => d.g <= 4).map((d, i) => `INSERT INTO ref VALUES (${i + 1}, ${d.g}, ${id(d.n)})`),
  ];
  return { rng, key, layout, ddl, load, docs, id };
}

function spansOf(layout: "1R" | "dgu" | "split" | "mid"): KeySpan[] {
  if (layout === "1R") return spansFromCuts([]);
  const index = [Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)];
  if (layout === "dgu") return spansFromCuts(index);
  const ids = [1, 2, 3];
  // mid は、どの表にも slot の途中の境目を 2 つ足す (1 つの slot が Region より大きくなった表の形)。行とそのチャンクは分かれない。
  const inside = layout === "mid" ? ids.flatMap((t) => [16, 48].map((slot) => concatBytes([encodeDataSlotPrefix(t, slot), Uint8Array.of(0x04, 0x04)]))) : [];
  return spansFromCuts([...tableSlotCuts(ids, 2), ...inside, ...index]);
}

/** 文を作る。鍵と群は、値の大きさの分かっている行から選ぶ。 */
function statements(s: ReturnType<typeof schema>, count: number): LargeStmt[] {
  const { rng, docs, id } = s;
  const of = (g: number) => docs.filter((d) => d.g === g);
  const one = (g: number) => id(rng.pick(of(g)).n);
  const some = (g: number, n: number) => Array.from({ length: n }, () => one(g)).join(", ");
  const big = () => rng.pick([1, 2, 3]);
  const any = () => rng.pick([1, 2, 3, 4]);
  const shapes: (() => LargeStmt)[] = [
    // 大きい列を読まない文。
    () => ({ shape: "point-small", sql: `SELECT id, title, note FROM doc WHERE id = ${one(big())}` }),
    () => ({ shape: "group-small", sql: `SELECT id, title FROM doc WHERE g = ${big()} ORDER BY id`, ordered: true }),
    () => ({ shape: "agg-small", sql: `SELECT count(*), max(title), min(note) FROM doc WHERE g = ${big()}` }),
    () => ({ shape: "in-small", sql: `SELECT id, g, note FROM doc WHERE id IN (${some(big(), 4)})` }),
    () => ({ shape: "title-small", sql: `SELECT id, g FROM doc WHERE title = 't${rng.pick(of(big())).n}'` }),
    () => ({ shape: "scan-small", sql: "SELECT count(*), sum(g) FROM doc WHERE note LIKE 'note 1%'" }),
    () => ({ shape: "join-small", sql: `SELECT r.id, d.title FROM ref r JOIN doc d ON d.id = r.doc WHERE r.g = ${big()} ORDER BY r.id`, ordered: true }),
    () => ({ shape: "null-check", sql: `SELECT id, extra IS NULL FROM doc WHERE g = ${big()} ORDER BY id`, ordered: true, need: undefined }),
    // 大きい列が NULL かどうかだけを見る文。値は読まない (行の中の印で決まる)。
    () => ({ shape: "null-order", sql: `SELECT id FROM doc WHERE g = ${rng.pick([2, 3])} ORDER BY extra IS NULL, id`, ordered: true }),
    () => ({ shape: "null-scan", sql: "SELECT id, extra IS NOT NULL FROM doc WHERE note LIKE 'note 2%' ORDER BY id", ordered: true }),
    () => {
      const g = rng.pick([2, 3]);
      // 片方の大きい列は NULL かどうかだけ、もう片方は値を読む。
      return { shape: "null-filter-body", sql: `SELECT id, body FROM doc WHERE g = ${g} AND extra IS NOT NULL ORDER BY id`, ordered: true, need: `SELECT length(body) FROM doc WHERE g = ${g} AND extra IS NOT NULL` };
    },
    () => {
      const g = rng.pick([2, 3]);
      // NULL かどうかと、値の両方を見る。値を読む。
      return {
        shape: "null-and-value",
        sql: `SELECT id, extra IS NULL, CASE WHEN extra IS NULL THEN -1 ELSE length(extra) END, length(coalesce(extra, x'00')) FROM doc WHERE g = ${g} ORDER BY id`,
        ordered: true,
        need: `SELECT length(extra) FROM doc WHERE g = ${g}`,
      };
    },
    () => {
      const g = rng.pick([2, 3]);
      // 大きい列そのものに条件があり、別の大きい列を答えに出す。条件の列を先に読み、合った行だけ、答えの列を読む。
      return {
        shape: "filter-large-select-large",
        sql: `SELECT id, body FROM doc WHERE g = ${g} AND length(extra) > ${150 * KIB} ORDER BY id`,
        ordered: true,
        need: `SELECT length(extra) FROM doc WHERE g = ${g} UNION ALL SELECT length(body) FROM doc WHERE g = ${g} AND length(extra) > ${150 * KIB}`,
      };
    },
    // 大きい列を読む文。
    () => {
      const key = one(any());
      return { shape: "point-body", sql: `SELECT body FROM doc WHERE id = ${key}`, need: `SELECT length(body) FROM doc WHERE id = ${key}` };
    },
    () => {
      const key = one(any());
      return { shape: "point-star", sql: `SELECT * FROM doc WHERE id = ${key}`, need: `SELECT length(body) FROM doc WHERE id = ${key} UNION ALL SELECT length(extra) FROM doc WHERE id = ${key}` };
    },
    () => {
      const key = one(rng.pick([2, 3]));
      // 2 つある大きい列の片方だけを読む。もう片方のチャンクは読まない。
      return { shape: "point-extra", sql: `SELECT id, length(extra) FROM doc WHERE id = ${key}`, need: `SELECT length(extra) FROM doc WHERE id = ${key}` };
    },
    () => {
      const g = any();
      return { shape: "group-body", sql: `SELECT id, body FROM doc WHERE g = ${g} ORDER BY id`, ordered: true, need: `SELECT length(body) FROM doc WHERE g = ${g}` };
    },
    () => {
      const g = any();
      return { shape: "group-length", sql: `SELECT id, length(body) FROM doc WHERE g = ${g} ORDER BY id`, ordered: true, need: `SELECT length(body) FROM doc WHERE g = ${g}` };
    },
    () => {
      const keys = some(big(), 5);
      return { shape: "in-body", sql: `SELECT id, body FROM doc WHERE id IN (${keys})`, need: `SELECT length(body) FROM doc WHERE id IN (${keys})` };
    },
    () => {
      const [g, d] = [big(), rng.int(0, 10)];
      // 小さい列の条件で絞ってから、大きい列を読む。落ちた行のチャンクは読まない。
      return { shape: "filter-small-body", sql: `SELECT id, body FROM doc WHERE g = ${g} AND note LIKE '%${d}' ORDER BY id`, ordered: true, need: `SELECT length(body) FROM doc WHERE g = ${g} AND note LIKE '%${d}'` };
    },
    () => {
      const g = big();
      // 大きい列そのものに条件がある。群の全部の値を読む。
      return { shape: "filter-on-body", sql: `SELECT id, title FROM doc WHERE g = ${g} AND length(body) > ${90 * KIB} ORDER BY id`, ordered: true, need: `SELECT length(body) FROM doc WHERE g = ${g}` };
    },
    () => {
      const n = rng.int(1, 4);
      // 索引のない列の順で、表の全部から上位 n 件。Region が表を走査して選ぶ。読む必要があるのは、その n 行の値だけ。
      return {
        shape: "top-scan-body",
        sql: `SELECT id, body FROM doc ORDER BY note DESC LIMIT ${n}`,
        ordered: true,
        need: `SELECT length(body) FROM (SELECT body FROM doc ORDER BY note DESC LIMIT ${n})`,
        topN: { pool: "SELECT id, length(body) FROM doc ORDER BY note DESC", n },
      };
    },
    () => {
      const [from, n] = [id(rng.pick(docs.filter((d) => d.g <= 3)).n), rng.int(1, 4)];
      // 主キーの範囲から、索引のない列の順で上位 n 件。全部の列を出す。
      return {
        shape: "top-range-star",
        sql: `SELECT * FROM doc WHERE id >= ${from} ORDER BY note LIMIT ${n}`,
        ordered: true,
        need: `SELECT length(body) FROM (SELECT body FROM doc WHERE id >= ${from} ORDER BY note LIMIT ${n}) UNION ALL SELECT length(extra) FROM (SELECT extra FROM doc WHERE id >= ${from} ORDER BY note LIMIT ${n})`,
        topN: { pool: `SELECT id, length(body), length(extra) FROM doc WHERE id >= ${from} ORDER BY note`, n },
      };
    },
    () => {
      const [keys, n] = [some(big(), 6), rng.int(1, 3)];
      // 鍵の一覧から、小さい列の順で上位 n 件。単独の文は Region が上位 n 件まで行い、取引の中では Worker が鍵で読む。
      return {
        shape: "top-keys-body",
        sql: `SELECT id, body FROM doc WHERE id IN (${keys}) ORDER BY title DESC LIMIT ${n}`,
        ordered: true,
        need: `SELECT length(body) FROM (SELECT body FROM doc WHERE id IN (${keys}) ORDER BY title DESC LIMIT ${n})`,
        topN: { pool: `SELECT id, length(body) FROM doc WHERE id IN (${keys}) ORDER BY title DESC`, n },
      };
    },
    // Worker が 1 度に持つ量を見る形: 上位 n 件の下の走査が、行を落とせない (か、残る行が多い) とき。
    () => {
      const g = rng.pick([1, 2]);
      // 並びが大きい列を読む。候補の全部の値が要る。
      return { shape: "top-order-large", sql: `SELECT id, title FROM doc WHERE g = ${g} ORDER BY length(body), title LIMIT 1`, ordered: true, need: `SELECT length(body) FROM doc WHERE g = ${g}` };
    },
    () => {
      const g = rng.pick([1, 2]);
      // 上位 n 件に残る行の合計が、水和の予算を超える。
      return { shape: "top-many-body", sql: `SELECT id, body FROM doc WHERE g = ${g} ORDER BY title LIMIT 30`, ordered: true, need: `SELECT length(body) FROM doc WHERE g = ${g}` };
    },
    () => ({
      // VIRTUAL 列も出す。元の列を取り出してから計算するので、走査は行を先に落とせない。
      shape: "top-virtual",
      sql: `SELECT id, tl, body FROM vdoc WHERE g = 1 ORDER BY title LIMIT ${rng.int(1, 3)}`,
      ordered: true,
      need: "SELECT length(body) FROM vdoc WHERE g = 1",
    }),
    // 行の中の大きい値の行を、鍵の一覧から読んで上位 1 件。チャンクはないが、生の行が大きい。
    () => ({ shape: "top-keys-wide", sql: `SELECT id, small FROM wide WHERE id IN (${Array.from({ length: 12 }, (_, i) => i + 101).join(", ")}) ORDER BY small, id LIMIT 1`, ordered: true }),
    () => {
      const [g, n, m] = [big(), rng.int(1, 4), rng.int(0, 3)];
      // OFFSET のある上位 n 件。読む必要があるのは、LIMIT + OFFSET 行の値 (OFFSET の分は、上位 n 件が捨てるまで持つ)。
      return {
        shape: "top-offset-body",
        sql: `SELECT id, body FROM doc WHERE g = ${g} ORDER BY title LIMIT ${n} OFFSET ${m}`,
        ordered: true,
        need: `SELECT length(body) FROM (SELECT body FROM doc WHERE g = ${g} ORDER BY title LIMIT ${n + m})`,
      };
    },
    () => {
      const [g, n] = [big(), rng.int(1, 4)];
      // 小さい列の順で上位 n 件。読む必要があるのは、その n 行の値だけ。
      return {
        shape: "top-small-body",
        sql: `SELECT id, body FROM doc WHERE g = ${g} ORDER BY title DESC LIMIT ${n}`,
        ordered: true,
        need: `SELECT length(body) FROM (SELECT body FROM doc WHERE g = ${g} ORDER BY title DESC LIMIT ${n})`,
      };
    },
    () => {
      const g = big();
      return { shape: "join-body", sql: `SELECT r.id, d.body FROM ref r JOIN doc d ON d.id = r.doc WHERE r.g = ${g} ORDER BY r.id`, ordered: true, need: `SELECT length(body) FROM doc WHERE g = ${g}` };
    },
    () => {
      const g = big();
      return { shape: "agg-body", sql: `SELECT count(*), sum(length(body)), max(length(extra)) FROM doc WHERE g = ${g}`, need: `SELECT length(body) FROM doc WHERE g = ${g} UNION ALL SELECT length(extra) FROM doc WHERE g = ${g}` };
    },
    // 行の中に置いた大きい値。チャンクはない。受け取る量を見る。
    () => ({ shape: "wide-small", sql: `SELECT id, small FROM wide WHERE id = ${rng.int(1, 7)}` }),
    () => ({ shape: "wide-group-small", sql: "SELECT id, small FROM wide WHERE g = 1 ORDER BY id", ordered: true }),
    () => ({ shape: "wide-one-column", sql: `SELECT id, m${rng.int(1, 8)} FROM wide WHERE id = ${rng.int(1, 7)}` }),
    () => ({ shape: "wide-star", sql: "SELECT * FROM wide WHERE g = 1 ORDER BY id", ordered: true }),
    // 書く文 (取引の中で流して取り消す)。大きい列に触らない書込は、チャンクを読まない。
    () => ({ shape: "update-small", sql: `UPDATE doc SET note = 'changed' WHERE id = ${one(big())}`, write: true }),
    () => ({ shape: "update-small-group", sql: `UPDATE doc SET g = g + 100 WHERE g = ${big()}`, write: true }),
    () => ({ shape: "update-body", sql: `UPDATE doc SET body = 'short' WHERE id = ${one(big())}`, write: true }),
    () => ({ shape: "delete-point", sql: `DELETE FROM doc WHERE id = ${one(big())}`, write: true }),
    () => ({ shape: "delete-group", sql: `DELETE FROM doc WHERE g = ${big()}`, write: true }),
    () => {
      const key = rng.int(1, 7);
      return { shape: "update-wide-small", sql: `UPDATE wide SET small = 'changed' WHERE id = ${key}`, write: true, rewrites: `SELECT ${WIDE_BYTES} FROM wide WHERE id = ${key}` };
    },
    () => {
      const key = one(rng.pick([1, 3]));
      return { shape: "update-returning-body", sql: `UPDATE doc SET note = 'r' WHERE id = ${key} RETURNING id, length(body)`, write: true, need: `SELECT length(body) FROM doc WHERE id = ${key}` };
    },
  ];
  // どの形も 1 度は出す。残りは乱数で選ぶ。
  const out = shapes.map((make) => make());
  while (out.length < count) out.push(rng.pick(shapes)());
  return out.slice(0, Math.max(count, shapes.length));
}

/** 値の大きさ (バイト) から、行の外に置いたチャンクの数。 */
const chunksOf = (bytes: number) => (bytes > TOAST_COL_THRESHOLD_BYTES ? Math.ceil(bytes / TOAST_CHUNK_BYTES) : 0);
const bytesOf = (v: SqlValue): number => (v === null ? 0 : v.tag === "text" ? v.value.length : v.tag === "blob" ? v.value.byteLength : 8);

/** 1 往復で運べるバイトの見積り: 1 回の応答は 1 MiB まで、同時に 4 つまで。余裕を見て半分にする。 */
const TRIP_BYTES = 2 * KIB * KIB;
/**
 * 値を読まないときの直列の往復の上限。単独の文は、索引の項目と行で 2 段、最初の読取が Region をまたぐと 1 段、行とは別の Region の
 * 索引から引くと 1 段。取引の中は、項目・行・チャンクを順に読むので 1 段多い。
 */
const BASE_TRIPS: Record<Mode, number> = { auto: 4, txn: 5 };
/** 受け取る量の上限: 答え (書く文では、書き直す行) の大きさの 1.5 倍と、小さい行や応答の枠の分。同じ値を 2 度受け取れば超える。 */
const receivedBudget = (answer: number) => Math.floor(answer * 1.5) + 64 * KIB;

/** Worker が 1 回の水和で持つ量の上限: 水和の予算 (と、1 行分)。 */
const WORKER_HELD_BUDGET = DEFAULT_TOAST_HYDRATION_BATCH_BYTES;

/** 文の形から、費用の原因の分類。 */
const ROOT_CAUSE: Record<string, string> = {
  "top-offset-body": "offset-values-read",
  "null-and-value": "value-evaluated-on-worker",
  "filter-large-select-large": "large-filter-one-wave",
  "group-length": "value-evaluated-on-worker",
  "agg-body": "value-evaluated-on-worker",
  "filter-on-body": "value-evaluated-on-worker",
  "update-returning-body": "value-evaluated-on-worker",
  "point-extra": "value-evaluated-on-worker",
  "top-keys-wide": "whole-row-on-worker",
  "top-order-large": "value-evaluated-on-worker",
  "top-virtual": "virtual-columns-read-first",
  "wide-small": "whole-row-on-worker",
  "wide-one-column": "whole-row-on-worker",
  "wide-group-small": "whole-row-on-worker",
  "update-wide-small": "row-read-twice",
};
/** 検出の原因。regionTopN は、いくつかの Region に分かれた表から、Region ごとに上位 n 件を選ぶ文か。 */
const causeOf = (shape: string, regionTopN: boolean) => (regionTopN ? "top-n-per-region" : (ROOT_CAUSE[shape] ?? `other:${shape}`));
/** 表 doc が、いくつかの Region に分かれている配置か。 */
const splitsDoc = (layout: string) => layout === "split" || layout === "mid";

/**
 * 直していない原因と、その原因で出る検出の種類。再現は test/open/large-value-costs.test.ts。ここにある (原因, 種類) の検出は、
 * 試験を落とさない。同じ形でも、ここにない種類の検出 (たとえば往復) と、答えの違いは、いつも落とす。
 *
 * 上の 3 つは「索引で行のキーを引いてから、Worker が行を点読取で読む」道 (索引引き、書ける取引の中の鍵の読取) で起きる。Region が
 * 表を走査する道では起きない: Region は、答えに要る列だけを返す。
 *
 * 直したもの (再現は test/large-value-reads.test.ts): 小さい列の条件で落ちる行の大きい値を読まない (条件の読む列を先に取り出す)、
 * `大きい列 IS NULL` のために値を読まない (行の中の印で決める)、Region の走査が、応答のページに収まらなかった行の大きい値を
 * 読み直さない (収まるかを、行の中の印にある大きさで、読む前に決める)、Worker が行を鍵で引く走査が、上の上位 n 件に残らない行の
 * 大きい値を読まない (operators.ts の topNBelow)。
 */
export const KNOWN_LARGE: Record<string, { readonly kinds: readonly LargeKind[]; readonly what: string }> = {
  "large-filter-one-wave": {
    kinds: ["chunks-over", "received-over"],
    what: "大きい列そのものに条件があり、別の大きい列を答えに出す文は、条件で落ちる行の答えの列も読む。分けて読めば減るが、行の束ごとに往復が 1 つ増えるので、往復を増やさないほうを選んだ (codec/toast.ts の decodeMatchingTableRowsAsync)",
  },
  "offset-values-read": {
    kinds: ["received-over"],
    what: "OFFSET のある上位 n 件は、OFFSET の分の行の大きい値も読む。走査が持つ上位 n 件は LIMIT + OFFSET 行で、どの行が OFFSET の側かは、走査が終わるまで決まらない",
  },
  "virtual-columns-read-first": {
    kinds: ["received-over"],
    what: "計算する列 (VIRTUAL) を出す文は、元の列を全部取り出してから計算するので、上位 n 件に残らない行の大きい値も読む",
  },
  "top-n-per-region": {
    kinds: ["chunks-over", "received-over"],
    what: "表がいくつかの Region に分かれていると、Region ごとに、自分の上位 n 行の大きい値を読んで返す (Region の数 × n 行)。全体の上位 n 行を決めてから値を読むには、Region に鍵と並びの値だけを返させる操作が要る",
  },
  "value-evaluated-on-worker": {
    kinds: ["received-over"],
    what: "大きい値の式 (length、集約、条件) を Worker が評価するので、答えが小さくても、値を全部受け取る",
  },
  "whole-row-on-worker": {
    kinds: ["received-over"],
    what: "行の中に置いた大きい値を持つ行を、小さい列しか読まない文でも、丸ごと受け取る",
  },
  "row-read-twice": {
    kinds: ["received-over"],
    what: "64 KiB を超える行を、UPDATE が探すときと書くときに 1 度ずつ読む (取引は、その大きさの値を覚えない)",
  },
};

/** 陰性対照の変異を、測る相手に掛ける。 */
function hooksOf(mutation: Mutation | undefined): BedHooks {
  if (mutation === "no-sizes") {
    const strip = (txn: TxnHandle): TxnHandle =>
      new Proxy(txn, {
        get(target, prop) {
          if (prop === "batchGet")
            return (keys: readonly Uint8Array[], opts?: Parameters<TxnHandle["batchGet"]>[1]) => {
              const { sizes: _, ...rest } = opts ?? {};
              return target.batchGet(keys, rest);
            };
          const value: unknown = Reflect.get(target, prop, target);
          return typeof value === "function" ? (value as (...args: unknown[]) => unknown).bind(target) : value;
        },
      });
    return {
      wrapClient: (client: TxnClient): TxnClient => ({
        runtime: client.runtime,
        getCatalog: (opts) => client.getCatalog(opts),
        executeDdl: (op, opts) => client.executeDdl(op, opts),
        begin: async (opts) => strip(await client.begin(opts)),
      }),
    };
  }
  if (mutation === "eager-top-n") return { coprocessorRunner: v2CoprocessorWithFaults({ topNReadsCandidates: true }) };
  if (mutation === "no-prune") {
    // 表の走査が取り出す列に、文の読まない列を後ろに足す (前の列の位置は変わらないので、条件も射影も同じ答えになる)。
    // 列をそのまま返す計画では、足した列を答えから落とす。
    const runner: CoprocessorRunner<V2CoprocessorPlan> = (store, spans, readTs, plan, ...rest) => {
      if (plan.scanKind !== "table") return runV2Coprocessor(store, spans, readTs, plan, ...rest);
      const rest2 = plan.table.physicalSlots.map((_, i) => i).filter((i) => !plan.outputSlots.includes(i));
      const res = runV2Coprocessor(store, spans, readTs, { ...plan, outputSlots: [...plan.outputSlots, ...rest2] }, ...rest);
      if (plan.project || plan.partialAgg || plan.topN) return res;
      return { ...res, batch: { ...res.batch, columns: res.batch.columns.slice(0, plan.outputSlots.length) } };
    };
    return { coprocessorRunner: runner };
  }
  return {};
}

/** 表 doc の行の id → 行を持つ Region (経路の中の位置)。 */
async function regionsOfDocs(bed: CostBed, key: KeyForm): Promise<Map<string, number>> {
  const table = bed.cluster.meta.getCatalog().tablesByFoldedName.get("doc")!;
  // 主キーを TEXT で宣言した rowid の表では、行の鍵は隠し rowid。
  const { outcome } = await bed.measure(`SELECT id, ${key === "text" ? "rowid" : "id"} FROM doc`, "auto");
  if ("error" in outcome) throw new Error(outcome.error);
  const routes = bed.cluster.meta.routes();
  return new Map(
    outcome.rows.map(([id, pk]) => {
      const rowKey = encodeDataKeyForPk(table, [pk!]);
      return [String(id!.value), routes.findIndex(({ span }) => compareBytes(span.startKey, rowKey) <= 0 && compareBytes(rowKey, span.endKey) < 0)];
    }),
  );
}

/** 候補 pool (並びの順) のうち、Region ごとの上位 n 行が持つチャンクの数の合計。 */
function chunksPerRegion(bed: CostBed, regions: ReadonlyMap<string, number>, { pool, n }: NonNullable<LargeStmt["topN"]>): number {
  const taken = new Map<number, number>();
  let chunks = 0;
  for (const [id, ...sizes] of bed.oracle.run(pool).rows) {
    const region = regions.get(String(id!.value))!;
    const rank = taken.get(region) ?? 0;
    if (rank >= n) continue;
    taken.set(region, rank + 1);
    for (const size of sizes) chunks += chunksOf(Number(size?.value ?? 0));
  }
  return chunks;
}

export async function runLargeSeed(seed: number, opts: { statements?: number; mutation?: Mutation } = {}): Promise<LargeReport> {
  const s = schema(seed);
  const bed = await CostBed.of([...s.ddl, ...s.load], spansOf(s.layout), seed, {}, hooksOf(opts.mutation));
  const findings: LargeFinding[] = [];
  const costs: LargeCost[] = [];
  let regions: Map<string, number> | undefined;
  try {
    const stmts = statements(s, opts.statements ?? 48);
    for (const [index, stmt] of stmts.entries()) {
      // 読む必要のある大きい値。
      const sizes = stmt.need ? bed.oracle.run(stmt.need).rows.map((r) => Number(r[0]?.value ?? 0)) : [];
      const needChunks = sizes.reduce((n, b) => n + chunksOf(b), 0);
      const needBytes = sizes.reduce((n, b) => n + (chunksOf(b) ? b : 0), 0);
      // Region ごとに上位 n 件を選ぶ文が、読んでよいチャンクの数。
      const perRegion = stmt.topN && splitsDoc(s.layout) ? chunksPerRegion(bed, (regions ??= await regionsOfDocs(bed, s.key)), stmt.topN) : undefined;
      const rewriteBytes = stmt.rewrites ? bed.oracle.run(stmt.rewrites).rows.reduce((n, r) => n + Number(r[0]?.value ?? 0), 0) : 0;
      for (const mode of stmt.write ? (["txn"] as const) : (["auto", "txn"] as const)) {
        const how = mode === "auto" ? "auto" : "rollback";
        const want = bed.sqlite(stmt.sql, how);
        resetWorkerHeld();
        const m = await bed.measure(stmt.sql, how);
        const worker = { input: workerHeld.input, output: workerHeld.output };
        const got: Outcome = m.outcome;
        const add = (kind: LargeKind, detail: string) => findings.push({ kind, cause: causeOf(stmt.shape, perRegion !== undefined), seed, index, mode, sql: stmt.sql, detail });
        if ("error" in want || "error" in got) {
          if (!("error" in want && "error" in got)) add("answer", `SQLite: ${"error" in want ? want.error : "ok"}, D∞: ${"error" in got ? got.error : "ok"}`);
          continue;
        }
        const cmp = compareStrictResults({ columns: [], rows: want.rows }, { columns: [], rows: got.rows }, { sortMode: stmt.ordered ? "nosort" : "rowsort" });
        if (!cmp.ok) add("answer", (cmp.diff ?? "differs").slice(0, 400));
        const answerBytes = got.rows.reduce((n, row) => n + row.reduce((k, v) => k + bytesOf(v), 0), 0);
        costs.push({ index, mode, shape: stmt.shape, sql: stmt.sql, needChunks, needBytes, answerBytes, cost: { rows: m.rows, chunks: m.chunks, rpcs: m.rpcs, trips: m.trips, received: m.received, held: m.held, methods: m.methods }, worker });
        const cost = `読む行 ${m.rows} (チャンク ${m.chunks}、要るのは ${needChunks} 個・${needBytes} バイト)、RPC ${m.rpcs} (${m.methods})、直列の往復 ${m.trips}、受け取った量 ${m.received} (答え ${answerBytes})、Region が持った量 ${m.held}`;
        if (Math.max(worker.input, worker.output) > WORKER_HELD_BUDGET) add("worker-held-over", `${cost}。Worker が 1 回の水和で持った量: 生の行 ${worker.input}、水和した行 ${worker.output} (どちらも、いちばん大きい 1 行を除く)。上限 ${WORKER_HELD_BUDGET}`);
        if (stmt.need === undefined && m.chunks > 0) add("chunks-unselected", cost);
        else if (perRegion !== undefined && m.chunks > perRegion) add("chunks-over-regions", `${cost}。Region ごとの上位 n 行のチャンクは ${perRegion} 個`);
        else if (m.chunks > needChunks) add("chunks-over", cost);
        // 運ぶ必要のあるバイト: 読む必要のある大きい値、答え (行の中の大きい値はここに入る)、書き直す行。
        const moved = Math.max(needBytes, answerBytes) + rewriteBytes;
        const trips = BASE_TRIPS[mode] + Math.ceil(moved / TRIP_BYTES);
        if (m.trips > trips) add("trips-over", `${cost}。上限 ${trips} 段`);
        const received = receivedBudget(answerBytes + rewriteBytes);
        if (m.received > received) add("received-over", `${cost}。上限 ${received}`);
        if (m.held > MERGE_PAGE_BYTES) add("held-over", cost);
      }
    }
  } finally {
    bed.close();
  }
  return { seed, layout: s.layout, key: s.key, ddl: s.ddl, findings, costs };
}

/** 試験を落とす検出。直していない原因 (KNOWN_LARGE) の、そこに挙げた種類の検出は落とさない。 */
export const largeFailures = (report: LargeReport): LargeFinding[] => report.findings.filter((f) => !KNOWN_LARGE[f.cause]?.kinds.includes(f.kind));

export function formatLargeFinding(f: LargeFinding): string {
  return `${f.kind} (${f.cause}) seed ${f.seed} #${f.index} ${f.mode}\n  ${f.sql}\n  ${f.detail}`;
}
