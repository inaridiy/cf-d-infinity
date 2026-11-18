// 主キー以外の UNIQUE のキー (docs/design-unique-keys.md の「キーの形」と「正規形」。UNIQUE の段 1)。
//
// 制約ごとに、値の正規形を主キーにしたキーの表 (`__ukey_<n>`) を持ち、その値を持つ行の主キーを 1 行に書く。ここにあるのは、
// 制約の列の値 (SQLite が格納した要素。式の index では SQLite が計算した式の値) から、キーの行の主キー k を作る関数だけである。
// 段 1 では、どこからも呼ばない。段 2 (シャードをまたぐ UNIQUE) と段 3 (シャードの中の UNIQUE) が、シャードの手元の確かめと、Worker の
// 2PC の経路の両方から、この 1 つの関数を呼ぶ。
//
// 正規形は、照合順序ごとに、SQLite が等しいと見なす値の類に 1 つである。TEXT だけを照合順序で正規化し、ほかの型の値は
// キー文字列 (src/keys.ts の keyString) の規則のままにする (INTEGER と REAL は値で比べ、TEXT と BLOB は決して等しくない)。
// 正しさは、照合順序のキーの検査 (test/unique-keys.test.ts と test/unique-keys-workerd.test.ts。設計の段 0 の (a)) が、
// node:sqlite、sql.js、手元の workerd の DO の SQLite の UNIQUE と突き合わせて確かめる。キーの表の行は残るので、公開の後は
// 正規形を変えられない (設計の「危険」)。
import { keyString } from "./keys";
import type { Value } from "./types";

/** 組み込みの照合順序。D∞ の利用者は照合順序を足せない (DO の SQLite に関数を足す入口がない。docs/platform-facts.md)。 */
export type Collation = "BINARY" | "NOCASE" | "RTRIM";

/**
 * 照合順序の名前 (PRAGMA index_xinfo の coll、列の定義の COLLATE) を、組み込みの 3 つのどれかにする。SQLite は名前の大文字と小文字を
 * 区別しない (`collate nocase` の coll は `nocase` と返る)。ほかの名前は、SQLite 自身が CREATE の時点で
 * `no such collation sequence` で断るので、ここに来れば誤りである。
 */
export function collationOf(name: string): Collation {
  const c = name.toUpperCase();
  if (c === "BINARY" || c === "NOCASE" || c === "RTRIM") return c;
  throw new Error(`unknown collation ${name}; SQLite has only BINARY, NOCASE and RTRIM here`);
}

/**
 * UNIQUE の 1 つ (段 2 と段 3 で表定義に足す。段 1 では表定義に入れないので、カタログの形式は変わらない)。
 * 今の uniques (シャードの中) と globalIndexes (シャードをまたぐ) の 2 つを置き換える。
 */
export interface UniqueKeyDef {
  /** 制約の番号。キーの表は `__ukey_<id>`。表と index の名前は使わない (RENAME TO と、同じ名前での作り直しで、キーを書き直さない)。 */
  id: number;
  /** index の列。式の列は null で、式は exprs にある。 */
  columns: (string | null)[];
  /** 列ごとの照合順序 (PRAGMA index_xinfo の coll)。列の定義から引き継いだものも、index に書いたものも、ここに出る。 */
  collations: Collation[];
  /** 式の index の式と、部分 index の条件 (SQL の文面)。 */
  exprs?: (string | null)[];
  where?: string;
  /** 同居の制約か。shard key の列を BINARY で含む。 */
  colocated: boolean;
  /** 誤りの文言に使う、SQLite が報告する名前 (列の並びか、index の名前)。 */
  name: string;
}

const utf8 = new TextEncoder();

/**
 * TEXT の正規形 (設計の「正規形」の表)。
 *   BINARY  そのまま。SQLite は memcmp と長さで比べる。
 *   NOCASE  最初の NUL の手前を、ASCII の A から Z だけ小文字にする。NUL を含めば、その後ろを捨て、NUL と全体の UTF-8 のバイト数を
 *           足す。SQLite の NOCASE (sqlite3StrNICmp) は ASCII の 26 文字だけを畳み、左の文字列の NUL で止まり、等しければ長さを比べる。
 *           だから NUL を含む 2 つの値は、最初の NUL の手前 (畳んだもの) と、NUL の位置と、全体のバイト数が同じときに等しい
 *           (`'a' || char(0) || 'x'` と `'A' || char(0) || 'y'`)。NUL を含まない値の正規形は NUL を含まないので、2 つの形は混ざらない。
 *   RTRIM   末尾の U+0020 を全部落とす。タブ、改行、U+00A0、U+3000 は落とさない。
 */
export function normalText(s: string, c: Collation): string {
  switch (c) {
    case "BINARY":
      return s;
    case "RTRIM": {
      // 正規表現 (`/ +$/`) は、途中に長い空白の並びがある値で、並びの位置ごとに末尾まで試すので、長さの 2 乗になる。後ろから数える。
      let end = s.length;
      while (end > 0 && s.charCodeAt(end - 1) === 0x20) end--;
      return end === s.length ? s : s.slice(0, end);
    }
    case "NOCASE": {
      const nul = s.indexOf("\u0000");
      const head = (nul < 0 ? s : s.slice(0, nul)).replace(/[A-Z]+/g, (m) => m.toLowerCase());
      return nul < 0 ? head : `${head}\u0000${utf8.encode(s).length}`;
    }
  }
}

/** TEXT の正規化を引数に取るキーの関数。試験が、正規化をわざと壊した関数を作るのに使う (検査が検査になっていることの確かめ)。 */
export function uniqueKeyWith(text: (s: string, c: Collation) => string) {
  return (values: readonly Value[], collations: readonly Collation[]): string | null => {
    // どれかの列が NULL の組は、キーの行を持たない。SQLite の UNIQUE は、NULL を含む組をどれも別の値と見なす。
    if (values.some((v) => v === null)) return null;
    if (values.length !== collations.length) throw new Error(`a unique key of ${values.length} values with ${collations.length} collations`);
    return keyString(values.map((v, i) => (typeof v === "string" ? text(v, collations[i]!) : v)));
  };
}

/**
 * キーの行の主キー k。values は制約の列の値 (SQLite が格納した要素) で、collations は列ごとの照合順序である。
 * キーの行を持たない組 (どれかの列が NULL) は null を返す。Worker が文の引数から作るのではない。型の親和性の変換は、格納した時点で
 * 済んでいるので、ここでは写さない。
 */
export const uniqueKey = uniqueKeyWith(normalText);

/** 1 つの行の、1 つの制約のキーの変更。take は値を取るキー、release は手放すキー。どちらもなければ、キーの行は変わらない。 */
export interface KeyChange {
  take: string | null;
  release: string | null;
}

/**
 * 捕捉した 1 行の変更から、1 つの制約のキーの変更を作る (設計の「部分 index と式の index」の uniqueKeys)。
 * before と after は、同じ主キーの行の、変更前と変更後のキーの要素である。行がないか、部分 index の条件に合わない側は null。
 * 正規形が同じなら (NOCASE の列の 'a' から 'A' への UPDATE など)、キーの行は変わらない。主キーの変わる UPDATE は、捕捉では
 * 2 つの主キーの変更 (消す行と入れる行) なので、ここには別々に来る。
 */
export function uniqueKeys(def: Pick<UniqueKeyDef, "collations">, before: readonly Value[] | null, after: readonly Value[] | null): KeyChange {
  const was = before === null ? null : uniqueKey(before, def.collations);
  const now = after === null ? null : uniqueKey(after, def.collations);
  return was === now ? { take: null, release: null } : { take: now, release: was };
}
