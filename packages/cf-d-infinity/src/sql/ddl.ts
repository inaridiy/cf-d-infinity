import type { Affinity, GlobalIndexDef, TableDef } from "../types";
import { SqlError } from "../types";
import { captureDdl, dropCaptureDdl, q } from "../shard/rows";
import { affinityOf, ident, parseStatements, text, walk, type Node } from "./cst";
import { findObject, indexParts, keySignature, resolveConstraints, resolveIndex, sameName, trialRead, type DdlScratch, type SchemaObject } from "./resolve";

export interface IndexInfo {
  table: string;
  global: boolean;
}

export interface SchemaView {
  tables: Record<string, TableDef>;
  views: Record<string, string>;
  indexes: Record<string, IndexInfo>;
}

/**
 * 表定義の遷移の進め方 (docs/design-catalog-epoch.md の「表定義の遷移」)。どの DDL も prepare から commit か abort へ進む。
 *   plain  シャードは prepare を適用したことだけを答える。行で失敗しない DDL。
 *   trial  シャードは、prepare を適用した後で、書き込みを止めた表に文を試して巻き戻し、SQLite が通したかを答える。行で失敗し得る DDL
 *          (シャード内の UNIQUE index、式か WHERE のある index、ADD COLUMN)。
 *   build  行のある表に、シャードをまたぐ UNIQUE の index を作る。進める側が、止まった行を読んで index の表へ項目を書いてから commit する。
 *   guard  取引が読んだ表の DROP。進める側が、取引が読んだ範囲が読んだ後に変わっていないことを各シャードに確かめてから commit する。
 */
export type DdlMode = "plain" | "trial" | "build" | "guard";

export interface ParsedDdl {
  /** シャードで実行する文。commit を適用するときに実行する (trial では、prepare の後に試して巻き戻す)。 */
  sql: string[];
  defs: TableDef[];
  drops: string[];
  /** Worker の SQLite で再生する文。利用者が書いた形に近い。 */
  user: string | null;
  views?: Record<string, string>;
  dropViews?: string[];
  indexes?: Record<string, IndexInfo>;
  dropIndexes?: string[];
  /** IF NOT EXISTS などで何もしない。 */
  noop?: boolean;
  /** 進め方。ないものは plain である。 */
  mode?: DdlMode;
  /**
   * prepare を適用したシャードが作る内部の表 (build の __gidx_<index>)。進める側は、commit の前に、この表へ項目を書く。
   * abort を適用したシャードは、defs の名前で表を消す。利用者の表には触らない。
   */
  staging?: { sql: string[]; defs: TableDef[] };
  /**
   * この DDL が、確定したときに変えるもの (docs/design-catalog-epoch.md の「表ごとの epoch」の「規則」)。畳み込み (src/catalog.ts の fold) が、
   * commit の記録で、挙げたものの epoch を進める。要求は、頼るものの epoch を運び、シャードは、それを自分の epoch と比べる。
   *   read   読みの epoch と書き込みの epoch が進む表。その表の読みが返すもの (列、行の形、表があるか) か、シャードが古い時刻の行を
   *          その表に読み戻せるかを変える DDL が挙げる。作る表、消す表、名前を変える表 (古い名前と新しい名前)、列を足す表、行で失敗し得る
   *          index (シャード内の UNIQUE、式か WHERE のある index) を作る表、消える内部の表 (__gidx_<index>)。
   *   write  書き込みの epoch だけが進む表。index を作るか消すだけの DDL が、その表を挙げる (index の名前ではない)。その表を読むだけの
   *          計画は、古いままでよい。読みの経路は index と UNIQUE の情報を使わないからである。
   *   views  epoch が進む view。作る view と消す view。
   * 何もしない DDL にはない。
   * DDL が待つ表の集合 (prepare の記録の fence) は、ここから導く (src/catalog.ts の fenceOf)。DDL の種類ごとには並べない。
   */
  changes?: DdlChanges;
}

export interface DdlChanges {
  read: string[];
  write: string[];
  views: string[];
}

/** 内部の表は `__` で始まる。利用者の表と名前が衝突すると、内部の状態を利用者の SQL で書き換えられる。 */
const INTERNAL_NAMES = new Set([
  "__arrived", "__cap", "__cap_on", "__carried", "__ddl", "__epoch", "__fenced", "__handed", "__incoming", "__intents", "__kept", "__meta", "__moved", "__moved_txn",
  "__p", "__raw", "__routing", "__seq", "__slow", "__txn",
]);
/**
 * 内部で使う名前か。`__` で始まる名前を全部は取らない。移行の道具が `__new_<表名>` のような名前を使うからである。
 * 利用者の文が内部の表を名指しできないことは、名前の検査ではなく、Worker の SQLite でのコンパイルが守る
 * (そこには利用者の表しかない。Db.tablesOf)。ここで断るのは、内部の表と物理的に衝突する名前を作ることである。
 */
export const isInternalName = (name: string): boolean =>
  INTERNAL_NAMES.has(name.toLowerCase()) || /^(sqlite_|__gidx_|__cap_|__log_g)/i.test(name);

// 列の名前は予約しない。段 2 までは、`$` (列名つきの JSON の行イメージで、`$b` という名前の列が BLOB の印 `{"$b": ...}` と見分け
// られなかった。2026-11-13 の Codex の指摘 C2) と `__dinf_` (Worker やシャードが文に足す列の別名 `__dinf_typeof_<i>` が、同じ名前の
// 利用者の列を上書きした。指摘 C3) を予約していた。行イメージは列名を持たないタプルになり (段 2)、文に足す別名もなくなった (段 3。
// 型つきの読みの CTE の列 `"c0"` は位置で付けるので、利用者の列名とぶつからない)。docs/design-values.md の「消すものと、残す予約」。

/** 対応していない機能は、黙って通さずに断る。エラーは必ず `unsupported:` で始める。 */
const unsupported = (what: string): never => {
  throw new SqlError(`unsupported: ${what}`);
};

function userName(name: string, what: string): string {
  // `__dinf_` で始まる表の名前は、D∞ が文に足す CTE の名前 (型つきの読みの `__dinf_r`) と取り違えないように、作らせない。
  if (isInternalName(name) || /^__dinf_/i.test(name)) throw new SqlError(`${what} name ${name} is reserved for internal use`);
  return name;
}

// ---- 名前 (段 1 の続き。未解決の問題 44 と 68。docs/design-unique-keys.md の「段 1 の続き」) ----

/**
 * 欠陥を戻すスイッチ。試験だけが入れる (test/setup.ts が FAULT=ddlNamesAsWritten で入れる)。本番のコードは触らない。
 * namesAsWritten: DDL が名指すものと schema の名前を、SQLite に比べさせず、書いてある綴りのまま表定義から引く (2026-11-18 までの形。
 * ただし `main.` の名前で落ちはしない)。
 */
export const ddlFaults = { namesAsWritten: false };

/** 名前を書いた節。`名前` か `schema.名前` である。schema は、書いてなければ null。shown は、誤りの文に書く形である。 */
function written(node: Node): { schema: string | null; name: string; shown: string } {
  if (node?.type === "member_expr") {
    const schema = ident(node.object);
    const name = ident(node.property);
    return { schema, name, shown: `${schema}.${name}` };
  }
  const name = ident(node);
  return { schema: null, name, shown: name };
}

/**
 * DDL が名指すもの (表、view、index) と schema の名前を引く。候補は表定義の、利用者から見えるもの (内部の表は除く) で、比べるのは
 * scratch の SQLite である (src/sql/resolve.ts の findObject)。表と view と index は 1 つの名前空間にある。引いたものは、定義の綴りで
 * 使う (シャードへ送る文、記録する表と index の名前、捕捉の trigger の名前)。書いてある綴りのまま使うと、表定義の鍵を外す。
 * 前は、名指すものを書いてある綴りのまま引き、作る名前の衝突だけを JS の toLowerCase で比べていた (`té` と `tÉ` も衝突にした)。
 * scratch のない呼び出し (構文木の読み。試験だけが使う。本番の呼び出しは、Worker も Meta も scratch を渡す) は、書いてある綴りのまま引く。
 */
class Names {
  private objects: SchemaObject[];
  private asWritten: boolean;
  constructor(schema: SchemaView, private scratch?: DdlScratch) {
    this.objects = [
      ...Object.keys(schema.tables).filter((n) => !isInternalName(n)).map((name) => ({ kind: "table" as const, name })),
      ...Object.keys(schema.views).map((name) => ({ kind: "view" as const, name })),
      ...Object.keys(schema.indexes).map((name) => ({ kind: "index" as const, name })),
    ];
    this.asWritten = !scratch || ddlFaults.namesAsWritten;
  }

  /** 名前が名指すもの。 */
  find(name: string): SchemaObject | null {
    if (this.asWritten) return this.objects.find((o) => o.name === name) ?? null;
    return findObject(this.scratch!, this.objects, name);
  }

  /**
   * schema の名前。書いてないか main なら main、temp なら temp、ほかの名前なら other である。D∞ は TEMP の表と view を作らせないので、
   * temp にあるものはない。
   */
  schemaOf(schema: string | null): "main" | "temp" | "other" {
    if (schema === null) return "main";
    const same = (x: string) => (this.asWritten ? schema === x : sameName(this.scratch!, schema, x));
    return same("main") ? "main" : same("temp") ? "temp" : "other";
  }

  /** 既にあるものを名指す名前 (DROP、ALTER TABLE)。main の外を名指す名前は、何も名指さない (SQLite と同じく、ないものとして断る)。 */
  existing(node: Node): { hit: SchemaObject | null; shown: string } {
    const w = written(node);
    return { hit: this.schemaOf(w.schema) === "main" ? this.find(w.name) : null, shown: w.shown };
  }

  /**
   * 作るものの名前 (CREATE TABLE、CREATE INDEX、CREATE VIEW)。schema が main でも temp でもなければ、SQLite と同じく unknown database で
   * 断る。temp の扱いは呼ぶ側が決める。
   */
  created(node: Node, what: string): { name: string; schema: string | null; temp: boolean } {
    const w = written(node);
    const where = this.schemaOf(w.schema);
    if (where === "other") throw new SqlError(`unknown database ${w.schema}`);
    return { name: where === "temp" ? w.name : userName(w.name, what), schema: w.schema, temp: where === "temp" };
  }

  /**
   * 作る表か view の名前が、もうあるものとぶつかるか。表か view にぶつかれば、IF NOT EXISTS なら false (何もしない) を返し、なければ
   * 断る。index の名前にぶつかるのは、SQLite と同じく、IF NOT EXISTS でも誤りである。
   */
  free(name: string, ifNotExists: boolean): boolean {
    const hit = this.find(name);
    if (!hit) {
      this.assertNoTwin(name);
      return true;
    }
    if (hit.kind === "index") throw new SqlError(`there is already an index named ${name}`);
    if (ifNotExists) return false;
    throw new SqlError(`${hit.kind} ${name} already exists`);
  }

  /**
   * 新しい名前 (作るもの、RENAME TO の名前) が、もうあるものの名前と、ASCII でない文字の大文字と小文字だけが違うなら、形で断る
   * (`tÉ` があるときの `Té`)。SQLite では別の名前だが、D∞ のほかの層は名前を JS の toLowerCase で畳んで引く (プランナの findTable、
   * カタログの epoch と fence の鍵 objectKey)。2 つを作らせると、行を別の表に読み書きし、DDL が別の表を止める。断るのは表定義で
   * 決まり、毎回同じに断る。前は、名前の衝突として `there is already a table named Té` で断っていた。プランナとカタログの鍵が
   * SQLite の畳み方になれば外す (test/open/dml-name-unicode-case.test.ts)。
   */
  assertNoTwin(name: string): void {
    // ASCII の大文字だけを小文字にする畳み方 (SQLite の畳み方)。これで同じ名前は、SQLite でも同じ名前で、find が引く。
    const ascii = (s: string) => s.replace(/[A-Z]/g, (ch) => ch.toLowerCase());
    const twin = this.objects.find((o) => o.name.toLowerCase() === name.toLowerCase() && ascii(o.name) !== ascii(name));
    if (twin) {
      unsupported(`the name ${name} differs from the ${twin.kind} ${twin.name} only in the case of letters outside ASCII; SQLite treats them as two names, D∞ does not yet`);
    }
  }
}

const NOOP: ParsedDdl = { sql: [], defs: [], drops: [], user: null, noop: true };

/** 1 回の DDL に、文が 1 つでないときの誤り。 */
export const ONE_STATEMENT = "a schema change must be exactly one statement";

export function globalIndexTable(ix: Pick<GlobalIndexDef, "name">): { def: TableDef; sql: string } {
  const table = `__gidx_${ix.name}`;
  // 1 つの値に 1 つの項目。主キーが、同じ値の 2 つ目の項目を断る。
  const pk = ["k"];
  return {
    def: {
      name: table, columns: ["k", "pk", "sk"], pk, shardKey: ["k"], uniques: [], globalIndexes: [],
      implicitRowid: false, rowidAlias: null, skAffinity: ["TEXT"],
      affinity: { k: "TEXT", pk: "TEXT", sk: "TEXT" }, collated: [], collation: {},
    },
    sql: `CREATE TABLE ${q(table)} ("k" TEXT NOT NULL, "pk" TEXT NOT NULL, "sk" TEXT NOT NULL, PRIMARY KEY (${pk.map(q).join(", ")}))`,
  };
}

/**
 * シャードをまたぐ UNIQUE の列には、各シャードの表にも同じ列の (一意でない) index を作る。
 * 一意性は index の表 (`__gidx_*`) が守る。こちらは、行のシャードがその列で行を引くための、ただの索引である。
 */
const rowIndexName = (ix: Pick<GlobalIndexDef, "name">): string => `__gidx_${ix.name}__rows`;
const rowIndexSql = (ix: Pick<GlobalIndexDef, "name" | "columns">, table: string): string =>
  `CREATE INDEX ${q(rowIndexName(ix))} ON ${q(table)} (${ix.columns.map(q).join(", ")})`;

const isFk = (c: Node) => c.type === "references_specification" || c.type === "constraint_foreign_key";
const inner = (item: Node) => (item.type === "constraint" ? item.constraint : item);

/**
 * 表の制約の PRIMARY KEY と UNIQUE の 1 列。SQLite の文法では `式 [COLLATE 名前] [ASC | DESC]` で、式は列の名前でなければならない
 * (括弧で包んでも、文字列の literal で書いてもよい)。列の名前 (書いてある綴り) と、書いてある照合順序を返す。
 * 節の形を確かめずに名前を取り出すと、`PRIMARY KEY (a COLLATE NOCASE)` で名前が undefined になり、TypeError で落ちていた。
 */
function keyColumn(spec: Node): { name: string; collations: string[] } {
  const collations: string[] = [];
  let e: Node = spec.type === "index_specification" ? spec.expr : spec;
  for (;;) {
    if (e.type === "binary_expr" && e.operator?.name === "COLLATE") {
      collations.push(ident(e.right).toUpperCase());
      e = e.left;
    } else if (e.type === "paren_expr" && e.expr?.type !== "list_expr") e = e.expr;
    else break;
  }
  if (e.type === "string_literal") return { name: e.value, collations };
  // SQLite の文言。列でない式 (`a + 1`、`lower(a)`) は、主キーにできない。
  if (e.type !== "identifier") throw new SqlError("expressions prohibited in PRIMARY KEY and UNIQUE constraints");
  return { name: ident(e), collations };
}

/**
 * CREATE TABLE のうち、文の形だけで断るもの。表があるかどうかや IF NOT EXISTS より先に確かめるので、同じ文はいつも断られる。
 * 計画 (plan.ts の planStatement) と DDL の解釈 (createTable) の両方がここを通す。`Db.query` に渡しても `Db.ddl` に渡しても、
 * 同じ文言になる。前は計画だけが断り、`Db.ddl` に渡した文は、列の並びがないので TypeError で落ちていた。
 */
export function assertPlainCreateTable(stmt: Node): void {
  // 仮想表 (FTS5、rtree など)。モジュールは Worker の SQLite に含まれず、行を主キーでシャードに分ける表でもない。
  if (stmt.kind?.kindKw?.name === "VIRTUAL") unsupported("CREATE VIRTUAL TABLE; virtual table modules such as FTS5 are not available");
  // 表の作成と行の挿入を 1 文で行うと、途中で失敗したときの後始末が要る。CREATE TABLE と INSERT ... SELECT に分けて書ける。
  if ((stmt.clauses ?? []).some((c: Node) => c.type === "as_clause")) unsupported("CREATE TABLE ... AS SELECT; create the table, then INSERT ... SELECT");
}

/**
 * 衝突の処理は、文の意味である。SQLite だけが決め、D∞ は SQLite が実行した結果を捕捉して運ぶ (計画書の不変条件 14)。
 * それを確かめきるまで、次の 2 つは形で断る (2026-11-15、UNIQUE の段 0 の差分の検査が、どちらも SQLite と違う答えを見つけた)。
 * - 制約に書いた衝突の処理 (`UNIQUE ... ON CONFLICT REPLACE` など。既定の ABORT は書いても同じなので受け付ける)。D∞ は記録せず、
 *   文の既定として効かせていなかった (test/open/unique-constraint-on-conflict の再現は、これで断る形になった)。
 * - 文の `OR FAIL` と `OR ROLLBACK` (planStatement)。
 * 文に書く衝突の処理 (OR IGNORE、OR REPLACE、REPLACE、ON CONFLICT DO) は使える。
 */
export function assertNoConstraintConflictAction(stmt: Node): void {
  let found: string | undefined;
  walk(stmt, (n) => {
    const action = n.type === "on_conflict_clause" ? (n.resolutionKw?.name as string | undefined) : undefined;
    if (action && action !== "ABORT") found ??= action;
  });
  if (found) {
    unsupported(`ON CONFLICT ${found} on a constraint; write the conflict handling in the statement instead (INSERT OR IGNORE, INSERT OR REPLACE, or INSERT ... ON CONFLICT DO)`);
  }
}

/** 列の定義 1 つの、名前に関わらない読み (構文木から)。 */
interface ColumnItem {
  /** 書いてある綴り。PRAGMA の読みでは、名前は PRAGMA table_xinfo の同じ位置の列から取る。 */
  name: string;
  type: string | null;
  /** 列の定義の COLLATE (大文字)。 */
  collation?: string;
  /** DEFAULT の数。 */
  defaults: number;
}

/** 表の UNIQUE 1 つ (列の定義の UNIQUE か、表の制約の UNIQUE)。column は、列の定義の UNIQUE の列の位置で、表の制約では null。 */
interface UniqueItem {
  node: Node;
  column: number | null;
}

/** 表の主キーと UNIQUE の、名前に関わる読み。scratch があれば PRAGMA から (pragmaConstraints)、なければ構文木から (treeConstraints) 読む。 */
interface Constraints {
  /** 列の名前 (定義の順)。 */
  columns: string[];
  /** 主キーの列。主キーのない表は空。 */
  pk: string[];
  /**
   * 主キーの列ごとの照合順序 (大文字)。BINARY 以外は断る。列の定義の照合順序が BINARY 以外ならそれ、でなければ主キーの比べ方の
   * 照合順序である。列の定義の照合順序は、主キーの index が BINARY で比べても (`PRIMARY KEY (a COLLATE BINARY)`)、その列の `=` の
   * 比べ方を変える。`WHERE a = ?` は、主キーで 1 行を名指す文として送れない。
   */
  pkCollations: string[];
  rowidAlias: string | null;
  /**
   * 表の UNIQUE の、構文木の順の読み。列と、列ごとの照合順序 (大文字。シャードをまたぐ UNIQUE の BINARY 以外を断るのに使う)。merged は、
   * SQLite がほかの index と 1 つにまとめる UNIQUE の行き先 (主キーの index なら "pk"、前の UNIQUE ならその番号) で、まとめないものは
   * null である。
   */
  uniques: { columns: string[]; collations: string[]; merged: "pk" | number | null }[];
}

/**
 * 構文木の読み。制約に書いてある綴りのまま、列の名前として取る。scratch を渡さない呼び出し (試験だけ) が使う。本番の呼び出しは、
 * Worker の確かめ (Db.assertReplays) も、表定義を記録する Meta も、scratch を渡して PRAGMA の読みを使う (2026-11-18 から)。
 * 残すのは、PRAGMA の読みと突き合わせる別の読みとしてである (test/unique-columns.ts の compareReadings。段 1 の「ずれ」の 3 を見つけた)。
 * 列を定義と違う大文字と小文字で書いた制約では、PRAGMA の読みと食い違う (未解決の問題 31 の形。列の解決の検査の caseVariants が見つける)。
 */
function treeConstraints(items: Node[], cols: ColumnItem[], uniques: UniqueItem[], withoutRowid: boolean): Constraints {
  let pk: string[] = [];
  /** 表の制約の PRIMARY KEY に書いてある照合順序 (`PRIMARY KEY (a COLLATE NOCASE)`)。列ごと。 */
  const keyCollations: Record<string, string[]> = {};
  let at = 0;
  for (const item of items) {
    if (item.type === "column_definition") {
      const col = cols[at++]!;
      for (const raw of item.constraints ?? []) if (inner(raw).type === "constraint_primary_key") pk = [col.name];
      continue;
    }
    const c = inner(item);
    if (c.type !== "constraint_primary_key") continue;
    const keys: { name: string; collations: string[] }[] = c.columns.expr.items.map(keyColumn);
    pk = keys.map((k) => k.name);
    for (const k of keys) keyCollations[k.name] = [...(keyCollations[k.name] ?? []), ...k.collations];
  }
  const byName = new Map(cols.map((c) => [c.name, c]));
  const collationOf = (c: string) => byName.get(c)?.collation;
  const single = pk.length === 1 ? pk[0]! : null;
  return {
    columns: cols.map((c) => c.name),
    pk,
    pkCollations: pk.map((c) => [collationOf(c), ...(keyCollations[c] ?? [])].find((n) => n !== undefined && n !== "BINARY") ?? "BINARY"),
    rowidAlias: !withoutRowid && single && /^INTEGER$/i.test((byName.get(single)?.type ?? "").trim()) ? single : null,
    uniques: uniques.map((u) => {
      const names = u.column === null ? inner(u.node).columns.expr.items.map((s: Node) => keyColumn(s).name) : [cols[u.column]!.name];
      return { columns: names, collations: names.map((c: string) => collationOf(c) ?? "BINARY"), merged: null };
    }),
  };
}

/**
 * PRAGMA の読み (docs/design-unique-keys.md の「未解決の問題 31」の resolveConstraints)。利用者の CREATE TABLE を scratch で実行し、
 * PRAGMA で列、主キー、rowid の別名、index を読み、巻き戻す。表の UNIQUE は 1 つずつ、同じ列の並びの一意の index を作らせて
 * (`CREATE UNIQUE INDEX ... ON 表 (書いてある列の並び)`)、SQLite が解いた列と照合順序を PRAGMA index_xinfo で読む。どの構文木の UNIQUE が
 * どの index になったかは、列と照合順序の並び (SQLite が同じ index にまとめる印) で、SQLite が作った index と突き合わせる。
 */
function pragmaConstraints(scratch: DdlScratch, source: string, name: string, items: Node[], cols: ColumnItem[], uniques: UniqueItem[]): Constraints {
  // 表の制約の PRIMARY KEY に書いてある照合順序。書いた順が主キーの中の順なので、位置で主キーの列に当たる。SQLite は、rowid の別名に
  // なる主キー (INTEGER の 1 列) では書いた照合順序を捨て、PRAGMA にも出さない。今は、書いてあれば断る (段 1 は断る形を変えない)。
  const written: string[][] = [];
  for (const item of items) {
    const c = inner(item);
    if (item.type !== "column_definition" && c.type === "constraint_primary_key") {
      written.splice(0, written.length, ...c.columns.expr.items.map((s: Node) => keyColumn(s).collations));
    }
  }
  return trialRead(scratch, source, () => {
    const r = resolveConstraints(scratch, name);
    if (r.columns.length !== cols.length) throw new Error(`the table ${name} has ${r.columns.length} columns in SQLite and ${cols.length} in the statement; please report this`);
    const pkKey = r.keys.find((k) => k.origin === "pk");
    const owners = new Map<string, number>();
    const read = uniques.map((u, k) => {
      const list = u.column === null ? text(inner(u.node).columns) : `(${q(r.columns[u.column]!.name)})`;
      const probe = `__dinf_probe_${k}`;
      scratch.exec(`CREATE UNIQUE INDEX ${q(probe)} ON ${q(r.name)} ${list}`);
      const parts = indexParts(scratch, probe);
      const sig = keySignature(parts);
      let merged: "pk" | number | null = null;
      if (pkKey && keySignature(pkKey.parts) === sig) merged = "pk";
      else if (owners.has(sig)) merged = owners.get(sig)!;
      else owners.set(sig, k);
      // 照合順序は、主キーと同じく、列の定義の照合順序が BINARY 以外ならそれ (その列の `=` の比べ方を変える)、でなければ UNIQUE の
      // 比べ方の照合順序である。構文木の読みは、列の定義の照合順序を見る。
      const collations = parts.map((p) => [cols[p.cid]?.collation, p.coll].find((n) => n !== undefined && n !== "BINARY") ?? "BINARY");
      return { columns: parts.map((p) => p.name!), collations, merged };
    });
    // SQLite が作った表の UNIQUE の index (origin = 'u') は、構文木の UNIQUE の行き先とちょうど同じである。違えば、構文木が制約を
    // 読み落としたか、読みすぎた。黙って進めると、シャードに送る文から外す UNIQUE を取り違える。
    const made = new Set(r.keys.filter((k) => k.origin === "u").map((k) => keySignature(k.parts)));
    if (made.size !== owners.size || [...owners.keys()].some((s) => !made.has(s))) {
      throw new Error(`the UNIQUE constraints of ${name} read from the statement are not the indexes SQLite made; please report this`);
    }
    return {
      columns: r.columns.map((c) => c.name),
      pk: r.pk,
      // rowid の別名の主キーには index がない。そのときは列の定義の照合順序だけを見る (別名の列には整数しか入らないが、今は断る形を
      // 変えない)。
      pkCollations: r.pk.map((c, i) => {
        const column = cols[r.columns.findIndex((x) => x.name === c)]?.collation;
        return [column, ...(written[i] ?? []), pkKey?.parts[i]!.coll].find((n) => n !== undefined && n !== "BINARY") ?? "BINARY";
      }),
      rowidAlias: r.rowidAlias,
      uniques: read,
    };
  });
}

function createTable(source: string, stmt: Node, names: Names, scratch?: DdlScratch): ParsedDdl {
  assertPlainCreateTable(stmt);
  assertNoConstraintConflictAction(stmt);
  // TEMP の表は接続ごとのもので、シャードにも、Worker の SQLite にも置き場がない。普通の表として作ってしまうと、消えない。
  // `main.` を付けた名前は、付けない名前と同じである (SQLite と同じ)。
  const kind = stmt.kind?.kindKw?.name;
  if (kind === "TEMP" || kind === "TEMPORARY") unsupported("TEMP tables");
  const { name, temp } = names.created(stmt.name, "table");
  if (temp) unsupported("TEMP tables");
  if (!names.free(name, !!stmt.ifNotExistsKw)) return NOOP;
  const items: Node[] = stmt.columns.expr.items;
  // 列の定義 (位置の順) と、表の UNIQUE (構文木の順。シャードに送る文から外すときも、同じ順に数える)。
  const cols: ColumnItem[] = [];
  const uniqueItems: UniqueItem[] = [];
  for (const item of items) {
    if (item.type !== "column_definition") {
      const c = inner(item);
      if (c.type === "constraint_unique") {
        // 表の UNIQUE の列の並びに書いた照合順序は、BINARY も含めて、UNIQUE の段 2 まで断る。表定義の UNIQUE (uniques、globalIndexes) は
        // 照合順序を持たず、シャードの中の UNIQUE の衝突し得る行を集める問い (Worker の基準経路) は、列の定義の照合順序の `=` で比べる。
        // 列と違う照合順序の UNIQUE では、衝突する行を集めない。断るのは文の形だけで決まる。ASC、DESC、文字列の literal、括弧は、
        // 一意性を変えないので受け付ける (列の名前は SQLite が解く。2026-11-18 まで、パーサが構文の誤りにしていた)。
        for (const s of c.columns.expr.items) {
          const k = keyColumn(s);
          if (k.collations.length > 0) unsupported(`COLLATE ${k.collations[0]} on column ${k.name} in the column list of a UNIQUE constraint`);
        }
        uniqueItems.push({ node: item, column: null });
      }
      continue;
    }
    const col: ColumnItem = { name: ident(item.name), type: item.dataType ? text(item.dataType) : null, defaults: 0 };
    for (const raw of item.constraints ?? []) {
      const c = inner(raw);
      if (c.type === "constraint_unique") uniqueItems.push({ node: raw, column: cols.length });
      if (c.type === "constraint_collate") col.collation = ident(c.collation).toUpperCase();
      if (c.type === "constraint_generated") unsupported("generated columns");
      if (c.type === "constraint_default") col.defaults++;
    }
    cols.push(col);
  }
  const withoutRowid = (stmt.options?.items ?? stmt.options?.options?.items ?? []).some((o: Node) => /WITHOUT/i.test(text(o)));
  const c = scratch ? pragmaConstraints(scratch, source, name, items, cols, uniqueItems) : treeConstraints(items, cols, uniqueItems, withoutRowid);
  const columns = c.columns;
  const implicitRowid = c.pk.length === 0;
  const pk = implicitRowid ? ["rowid"] : c.pk;
  const rowidAlias = c.rowidAlias;
  // shard key は主キーの先頭の列で決まる (主キーのない表では rowid)。同じ先頭の値の行は同じシャードに載る
  // (`PRIMARY KEY (tenant_id, id)` ならテナントごと)。2026-11-14 に、別の列を選ぶ `SHARD KEY (...)` の句を消した
  // (持ち主の決定)。使っていた所はどれも主キーの先頭の列を選んでいて、Drizzle などの道具は句を出せず、パーサも読めなかった。
  const sk = [pk[0]!];
  // 行と shard key の同一性は、値をそのまま比べて決める。照合順序で等しい値 ('abc' と 'ABC') を同じ行として扱うには、
  // 経路、分割、ロック、検証のすべてで同じ規則が要る。その規則を確かめきるまで、キーの列の照合順序は受け付けない。
  // 列の定義に書いた照合順序 (`a TEXT COLLATE NOCASE PRIMARY KEY`) も、表の制約に書いた照合順序 (`PRIMARY KEY (a COLLATE NOCASE)`) も、
  // 主キーの一意性の比べ方を変えるので、同じに断る。BINARY と書いたものは、書かないのと同じである。shard key は主キーの先頭の列である。
  c.pk.forEach((col, i) => {
    const coll = c.pkCollations[i]!;
    if (coll !== "BINARY") unsupported(`COLLATE ${coll} on the primary key or shard key column ${col}`);
  });
  // 外部キーは SQLite の既定どおり強制しない。親の行が別のシャードにあるからである。
  // 全行に対する UNIQUE は 1 シャードでは検査できないので、グローバル index へ移す。SQLite が 1 つにまとめる UNIQUE (同じ列と照合順序の
  // UNIQUE と、主キーと同じ UNIQUE) は、まとめた先の 1 つとして扱う。
  const isGlobal = (u: { columns: string[] }) => !sk.every((col) => u.columns.includes(col));
  const globalAt = c.uniques.map((u) => (u.merged === "pk" ? false : isGlobal(u.merged === null ? u : c.uniques[u.merged]!)));
  for (const u of c.uniques) {
    if (u.merged !== null || !isGlobal(u)) continue;
    const bad = u.collations.findIndex((x) => x !== "BINARY");
    if (bad >= 0) unsupported(`COLLATE ${u.collations[bad]} on column ${u.columns[bad]} of a UNIQUE constraint that does not include the shard key`);
  }

  const uniqueIndex = new Map(uniqueItems.map((u, k) => [u.node, k]));
  const kept: Node[] = [];
  for (const item of items) {
    if (item.type === "column_definition") {
      item.constraints = (item.constraints ?? []).filter((raw: Node) => !isFk(inner(raw)) && !globalAt[uniqueIndex.get(raw) ?? -1]);
      kept.push(item);
      continue;
    }
    if (isFk(inner(item)) || globalAt[uniqueIndex.get(item) ?? -1]) continue;
    kept.push(item);
  }
  stmt.columns.expr.items = kept;

  // 列ごとの読み (型、照合順序、既定値) は構文木から取り、名前は同じ位置の列の名前にする。
  const typeOf = new Map(columns.map((col, i) => [col, cols[i]!.type]));
  const collation: Record<string, string> = {};
  const collated: string[] = [];
  const defaults: string[] = [];
  columns.forEach((col, i) => {
    if (cols[i]!.collation !== undefined) {
      collation[col] = cols[i]!.collation!;
      collated.push(col);
    }
    for (let n = 0; n < cols[i]!.defaults; n++) defaults.push(col);
  });
  const def: TableDef = {
    name, columns, pk, shardKey: sk, uniques: [], globalIndexes: [], implicitRowid, rowidAlias,
    skAffinity: sk.map((col): Affinity => (col === "rowid" ? "INTEGER" : affinityOf(typeOf.get(col) ?? null))),
    affinity: Object.fromEntries(columns.map((col) => [col, affinityOf(typeOf.get(col) ?? null)])),
    collated,
    collation,
    defaults,
  };
  const sql = [text(stmt), ...captureDdl(def)];
  const defs: TableDef[] = [];
  const indexes: Record<string, IndexInfo> = {};
  c.uniques.forEach((u, i) => {
    if (u.merged !== null) return;
    if (isGlobal(u)) {
      const ix: GlobalIndexDef = { name: `${name}_${i}_key`, table: `__gidx_${name}_${i}_key`, columns: u.columns };
      const t = globalIndexTable(ix);
      def.globalIndexes.push(ix);
      sql.push(t.sql, rowIndexSql(ix, name));
      defs.push(t.def);
    } else def.uniques.push(u.columns);
  });
  return {
    sql, defs: [def, ...defs], drops: [], user: source, indexes, mode: "plain",
    changes: { read: [name, ...defs.map((d) => d.name)], write: [], views: [] },
  };
}

function createIndex(source: string, stmt: Node, schema: SchemaView, names: Names, scratch?: DdlScratch): ParsedDdl {
  const { name, schema: written, temp } = names.created(stmt.name, "index");
  // SQLite と同じ順に確かめる。先に表を引き (ON の表には schema を書けない。index の schema の表である)、次に index の名前の衝突を見る。
  // D∞ には TEMP の表がないので、temp の index の表もない。
  const on = ident(stmt.table);
  const target = temp ? null : names.find(on);
  if (target?.kind === "view") throw new SqlError("views may not be indexed");
  if (target?.kind !== "table") throw new SqlError(`no such table: ${temp ? written : "main"}.${on}`);
  const taken = names.find(name);
  if (taken?.kind === "index") {
    if (stmt.ifNotExistsKw) return NOOP;
    throw new SqlError(`index ${name} already exists`);
  }
  if (taken) throw new SqlError(`there is already a table named ${name}`);
  names.assertNoTwin(name);
  const unique = stmt.indexTypeKw?.name === "UNIQUE";
  const specs: Node[] = stmt.columns.expr.items;
  // 列が名前だけの index か (方向は付いてよい)。照合順序、式、文字列の literal の列は、形で式の index と同じに扱う。
  const plain = specs.every((s) => s.expr.type === "identifier");
  const partial = !!(stmt.clauses ?? []).some((c: Node) => c.type === "where_clause");
  // 表と列の名前。scratch があれば、文を実行して SQLite が解いた名前 (定義の綴り) を PRAGMA から読む。なければ、表は引いた表の名前、
  // 列は書いてある綴りのまま取る。
  let table = target.name;
  let cols = plain ? specs.map((s) => ident(s.expr)) : [];
  /** 列ごとの照合順序 (大文字)。なければ、列の定義の照合順序を引く。 */
  let colls: string[] | null = null;
  if (scratch) {
    const r = trialRead(scratch, source, () => resolveIndex(scratch, name));
    table = r.table;
    if (plain) {
      cols = r.key.parts.map((p) => (p.cid === -1 ? "rowid" : p.name!));
      colls = r.key.parts.map((p) => p.coll);
    }
  }
  // SQLite が index を置いた表は、引いた表である。違えば、表定義の名前と SQLite の名前が食い違っている。
  if (table !== target.name) throw new Error(`CREATE INDEX ${name}: SQLite put the index on ${table}, but the name resolves to ${target.name}; please report this`);
  const def = structuredClone(schema.tables[table]!);
  for (const c of cols) if (!def.columns.includes(c) && c !== "rowid") throw new SqlError(`no such column: ${c}`);
  colls ??= cols.map((c) => (def.collation[c] ?? "BINARY").toUpperCase());
  // 一意でない index は、shard key を含まなくても、各シャードの中の index にする。行の置き場所を変えず、書き込みの費用も増やさない。
  // shard key で絞れない検索は全シャードへ送られるが、各シャードはこの index で引ける。
  // シャードをまたいで保守する index は、一意性の保証に必要な UNIQUE だけにする。
  const local = (plain && def.shardKey.every((c) => cols.includes(c))) || !plain || partial || !unique;
  if (local) {
    if (unique && !(plain && def.shardKey.every((c) => cols.includes(c)))) {
      throw new SqlError("unsupported: a UNIQUE partial or expression index that does not include the shard key");
    }
    // 部分 index も記録する。記録しないと、書き込みの UNIQUE の検査がこの表を飛ばし、確定した後の適用で初めて違反になる。
    if (unique) def.uniques.push(cols);
    if (unique && partial) def.partialUnique = true;
    // 行で失敗し得る index (UNIQUE、式、WHERE) は、各シャードで試してから確定する。列だけの一意でない index は、どの行でも作れるので、
    // 試さない。どちらも、表の書き込みの epoch を進めるので、表の行ロックを待ち、確定まで表への書き込みを止める (src/catalog.ts の fenceOf)。
    const trial = unique || !plain || partial;
    // 行で失敗し得る index は、表の読みの epoch も進める。古い時刻の読みが前の行を読み戻すと、新しい UNIQUE や式で失敗し得るからである。
    // 列だけの一意でない index は、書き込みの epoch だけを進める。
    return {
      sql: [text(stmt)], defs: [def], drops: [], user: source, indexes: { [name]: { table, global: false } },
      mode: trial ? "trial" : "plain",
      changes: trial ? { read: [def.name], write: [], views: [] } : { read: [], write: [def.name], views: [] },
    };
  }
  const collatedAt = unique ? colls.findIndex((c) => c !== "BINARY") : -1;
  if (collatedAt >= 0) unsupported(`COLLATE ${colls[collatedAt]} on column ${cols[collatedAt]} of a UNIQUE index that does not include the shard key`);
  // 既存の行から作る (mode build)。prepare は、index の表 (staging) を作って、元の表への書き込みを止めるだけである。進める側が、
  // 止まった行を読んで項目を書き、commit が index を表定義と Worker の SQLite に入れる。commit までは、計画から見えない。
  // 行の側の index (一意でない) は、どの行でも作れるので、commit の文にする。作れなければ abort し、abort を適用したシャードが
  // index の表を名前で消す。
  const ix: GlobalIndexDef = { name, table: `__gidx_${name}`, columns: cols };
  const t = globalIndexTable(ix);
  def.globalIndexes.push(ix);
  // シャードをまたぐ UNIQUE は、読みの経路に使わない。表の書き込みの epoch だけを進める。index の表 (staging) は、prepare の epoch で生まれる。
  return {
    sql: [rowIndexSql(ix, table)], defs: [def, t.def], drops: [], user: source, indexes: { [name]: { table, global: true } },
    mode: "build", staging: { sql: [t.sql], defs: [t.def] },
    changes: { read: [], write: [def.name], views: [] },
  };
}

function dropTable(source: string, stmt: Node, schema: SchemaView, names: Names): ParsedDdl {
  const out: ParsedDdl = { sql: [], defs: [], drops: [], user: source, dropIndexes: [], mode: "plain", changes: { read: [], write: [], views: [] } };
  for (const t of stmt.tables.items) {
    const { hit, shown } = names.existing(t);
    // view を DROP TABLE で消すのは、IF EXISTS でも誤りである (SQLite と同じ)。index の名前は、表の名前ではない。
    if (hit?.kind === "view") throw new SqlError(`use DROP VIEW to delete view ${hit.name}`);
    if (hit?.kind !== "table") {
      if (stmt.ifExistsKw) continue;
      throw new SqlError(`no such table: ${shown}`);
    }
    const name = hit.name;
    const def = schema.tables[name]!;
    out.sql.push(...dropCaptureDdl(name), `DROP TABLE ${q(name)}`);
    for (const ix of def.globalIndexes) {
      out.sql.push(`DROP TABLE IF EXISTS ${q(ix.table)}`);
      out.drops.push(ix.table);
    }
    out.drops.push(name);
    // 表を消す DDL は、prepare から書き込みを止める (消す表は、読みの epoch が進む表なので、fence に入る)。全シャードが prepare を
    // 適用してから commit するので、DDL が完了を返した後に消えた表へ書き込みが届くことはない (M21 の m21_red_drop_missing_ack、
    // M11 の m11_red_no_sync)。
    for (const [i, info] of Object.entries(schema.indexes)) if (info.table === name) out.dropIndexes!.push(i);
  }
  // 消した表と、一緒に消える index の表。消した名前も、消した epoch を持ち続ける。
  out.changes!.read.push(...out.drops);
  return out.drops.length ? out : NOOP;
}

function dropIndex(source: string, stmt: Node, schema: SchemaView, names: Names): ParsedDdl {
  const { hit, shown } = names.existing(stmt.indexes.items[0]);
  if (hit?.kind !== "index") {
    if (stmt.ifExistsKw) return NOOP;
    throw new SqlError(`no such index: ${shown}`);
  }
  const name = hit.name;
  const info = schema.indexes[name]!;
  if (!info.global) {
    return { sql: [text(stmt)], defs: [], drops: [], user: source, dropIndexes: [name], mode: "plain", changes: { read: [], write: [info.table], views: [] } };
  }
  const def = structuredClone(schema.tables[info.table]!);
  const ix = def.globalIndexes.find((g) => g.name === name)!;
  def.globalIndexes = def.globalIndexes.filter((g) => g.name !== name);
  return {
    sql: [`DROP TABLE IF EXISTS ${q(ix.table)}`, `DROP INDEX IF EXISTS ${q(rowIndexName(ix))}`], defs: [def], drops: [ix.table], user: source, dropIndexes: [name],
    mode: "plain", changes: { read: [ix.table], write: [info.table], views: [] },
  };
}

function alterTable(source: string, stmt: Node, schema: SchemaView, names: Names): ParsedDdl {
  if (stmt.actions.items.length !== 1) throw new SqlError("ALTER TABLE takes one action per statement");
  const action = stmt.actions.items[0];
  // 形で断る ALTER TABLE は、表があるかどうかより先に断る (同じ文は、いつも同じに断られる)。
  // 列の名前や数を変える DDL は、未決着の intent と変更ログの行イメージの形を変える。分割と重なる場合も含めて
  // 確かめきるまで、受け付けない。表を作り直して移す (CREATE、INSERT ... SELECT、DROP、RENAME TO) ことはできる。
  if (action.type === "alter_action_rename_column") unsupported("ALTER TABLE ... RENAME COLUMN");
  if (action.type === "alter_action_drop_column") unsupported("ALTER TABLE ... DROP COLUMN");
  const { hit, shown } = names.existing(stmt.table);
  if (hit?.kind === "view") throw new SqlError(action.type === "alter_action_add_column" ? "Cannot add a column to a view" : `view ${hit.name} may not be altered`);
  if (hit?.kind !== "table") throw new SqlError(`no such table: ${shown}`);
  const name = hit.name;
  const def = structuredClone(schema.tables[name]!);
  const sql: string[] = dropCaptureDdl(name);
  switch (action.type) {
    case "alter_action_rename": {
      const to = userName(ident(action.newName), "table");
      // 新しい名前が、表、view、index のどれかとぶつかれば断る。自分の名前の大文字と小文字を変えるだけの名前 (`t` から `T`) も、
      // SQLite と同じく、ぶつかる。
      if (names.find(to)) throw new SqlError(`there is already another table or index with this name: ${to}`);
      names.assertNoTwin(to);
      sql.push(`ALTER TABLE ${q(name)} RENAME TO ${q(to)}`);
      def.name = to;
      sql.push(...captureDdl(def));
      const indexes: Record<string, IndexInfo> = {};
      for (const [i, info] of Object.entries(schema.indexes)) if (info.table === name) indexes[i] = { ...info, table: to };
      return { sql, defs: [def], drops: [name], user: source, indexes, mode: "plain", changes: { read: [name, to], write: [], views: [] } };
    }
    case "alter_action_add_column": {
      const col = action.column;
      col.constraints = (col.constraints ?? []).filter((c: Node) => !isFk(inner(c)));
      sql.push(`ALTER TABLE ${q(name)} ADD COLUMN ${text(col)}`);
      const added = ident(col.name);
      def.columns.push(added);
      // 型親和性と照合順序も記録する。無いと、この列の index を引くときに値を正規化できず、行を見つけられない。
      def.affinity[added] = affinityOf(col.dataType ? text(col.dataType) : null);
      for (const raw of col.constraints ?? []) {
        const c = inner(raw);
        if (c.type === "constraint_generated") unsupported("generated columns");
        if (c.type === "constraint_default" && def.defaults) def.defaults.push(added);
        if (c.type !== "constraint_collate") continue;
        def.collated.push(added);
        def.collation[added] = ident(c.collation).toUpperCase();
      }
      // CHECK や NOT NULL、STRICT の表の型は既存の行で検査されるので、行のあるシャードでだけ失敗し得る。どの ADD COLUMN も、表への
      // 書き込みを止めて、各シャードで試してから確定する (SQLite の ADD COLUMN は表の形を書き換えるだけで、試すのは安い)。
      sql.push(...captureDdl(def));
      return { sql, defs: [def], drops: [], user: source, mode: "trial", changes: { read: [name], write: [], views: [] } };
    }
    case "alter_action_rename_column": {
      // 上で断る。下は、受け付けるときの形である。
      unsupported("ALTER TABLE ... RENAME COLUMN");
      const from = ident(action.oldName);
      const to = ident(action.newName);
      if (!def.columns.includes(from)) throw new SqlError(`no such column: "${from}"`);
      sql.push(`ALTER TABLE ${q(name)} RENAME COLUMN ${q(from)} TO ${q(to)}`);
      const ren = (c: string) => (c === from ? to : c);
      def.columns = def.columns.map(ren);
      def.pk = def.pk.map(ren);
      def.shardKey = def.shardKey.map(ren);
      def.uniques = def.uniques.map((u) => u.map(ren));
      if (def.rowidAlias === from) def.rowidAlias = to;
      for (const g of def.globalIndexes) g.columns = g.columns.map(ren);
      def.affinity = Object.fromEntries(Object.entries(def.affinity).map(([c, a]) => [ren(c), a]));
      def.collation = Object.fromEntries(Object.entries(def.collation).map(([c, a]) => [ren(c), a]));
      def.collated = def.collated.map(ren);
      break;
    }
    case "alter_action_drop_column": {
      unsupported("ALTER TABLE ... DROP COLUMN");
      const col = ident(action.column);
      if (!def.columns.includes(col)) throw new SqlError(`no such column: "${col}"`);
      if (def.pk.includes(col)) throw new SqlError(`cannot drop PRIMARY KEY column: "${col}"`);
      if (def.globalIndexes.some((g) => g.columns.includes(col))) throw new SqlError(`cannot drop indexed column: "${col}"`);
      sql.push(`ALTER TABLE ${q(name)} DROP COLUMN ${q(col)}`);
      def.columns = def.columns.filter((c) => c !== col);
      delete def.affinity[col];
      delete def.collation[col];
      def.collated = def.collated.filter((c) => c !== col);
      break;
    }
    default:
      throw new SqlError(`unsupported ALTER TABLE action: ${action.type}`);
  }
  sql.push(...captureDdl(def));
  return { sql, defs: [def], drops: [], user: source, mode: "trial", changes: { read: [name], write: [], views: [] } };
}

/**
 * DDL の文を解釈する。scratch は、今の表定義を再生した SQLite である。渡せば、文が名指す表、view、index を、SQLite の名前の比べ方で
 * 表定義から引き (Names)、CREATE TABLE と CREATE INDEX の主キー、rowid の別名、UNIQUE の列と照合順序、index の表を、文を scratch で実行
 * して PRAGMA から読む (src/sql/resolve.ts。実行は巻き戻す)。本番の呼び出しは、どれも渡す。表定義を記録する Meta は自分の SQLite を、
 * 記録の前に確かめる Worker (Db.assertReplays) は履歴を再生した SQLite を渡す。渡さなければ、構文木から読み、名前は書いてある綴りのまま
 * 取る (構文木の読み。treeConstraints。試験が、表定義だけを用意して呼ぶ)。
 */
export function parseDdl(source: string, schema: SchemaView, scratch?: DdlScratch): ParsedDdl {
  const clean = source.trim().replace(/;$/, "");
  // 1 回の DDL は 1 文だけにする。先頭の文しか調べないので、後ろに文が続いていると、調べていない SQL が
  // Meta と全シャードの SQLite でそのまま実行され、履歴にも残る。
  const stmts = parseStatements(clean);
  if (stmts.length !== 1) throw new SqlError(ONE_STATEMENT);
  const stmt = stmts[0];
  const names = new Names(schema, scratch);
  switch (stmt.type) {
    case "create_table_stmt": return createTable(clean, stmt, names, scratch);
    case "create_index_stmt": return createIndex(clean, stmt, schema, names, scratch);
    case "drop_table_stmt": return dropTable(clean, stmt, schema, names);
    case "drop_index_stmt": return dropIndex(clean, stmt, schema, names);
    case "alter_table_stmt":
      assertNoConstraintConflictAction(stmt);
      return alterTable(clean, stmt, schema, names);
    // trigger は受け付けない。本体が他の表を読み書きするので、1 シャードでは発火できない。
    case "create_trigger_stmt": return unsupported("CREATE TRIGGER");
    case "drop_trigger_stmt": {
      // trigger は作れないので、消すものもない。
      if (stmt.ifExistsKw) return NOOP;
      throw new SqlError(`no such trigger: ${written(stmt.trigger).shown}`);
    }
    case "create_view_stmt": {
      // TEMP の view も、TEMP の表と同じく置き場がない。普通の view として履歴に入れると、どの接続からも見え、消えない。
      const kind = stmt.kinds?.[0]?.kindKw?.name;
      if (kind === "TEMP" || kind === "TEMPORARY") unsupported("TEMP views");
      const { name, temp } = names.created(stmt.name, "view");
      if (temp) unsupported("TEMP views");
      if (!names.free(name, !!stmt.ifNotExistsKw)) return NOOP;
      return { sql: [], defs: [], drops: [], user: clean, views: { [name]: clean }, mode: "plain", changes: { read: [], write: [], views: [name] } };
    }
    case "drop_view_stmt": {
      const { hit, shown } = names.existing(stmt.views.items[0]);
      // 表を DROP VIEW で消すのは、IF EXISTS でも誤りである (SQLite と同じ)。index の名前は、view の名前ではない。
      if (hit?.kind === "table") throw new SqlError(`use DROP TABLE to delete table ${hit.name}`);
      if (hit?.kind !== "view") {
        if (stmt.ifExistsKw) return NOOP;
        throw new SqlError(`no such view: ${shown}`);
      }
      return { sql: [], defs: [], drops: [], user: clean, dropViews: [hit.name], mode: "plain", changes: { read: [], write: [], views: [hit.name] } };
    }
    default:
      throw new SqlError(`unsupported statement: ${stmt.type}`);
  }
}
