// 分散プロトコルの共有型。docs/design.md の用語に対応する。
export type Ts = number;
import type { Interval } from "./routing";
import type { Tuple } from "./value";

/**
 * SQLite の値。JS の型が SQLite の格納の型である (docs/design-values.md の「値の型と符号」)。bigint は INTEGER (-2^63 から 2^63 - 1)、
 * number は REAL (整数の値でも REAL)、string は TEXT、Uint8Array は BLOB、null は NULL。
 */
export type Value = null | bigint | number | string | Uint8Array;
/**
 * ドライバが返す値と、内部の表の値。数は number である。DO の SQLite のドライバは INTEGER と REAL を区別せずに JS の数で返す
 * (2^53 を超える INTEGER は丸める)。内部の表 (`__meta`、`__intents` など) の整数は 2^53 に収まるので、number で持つ。
 */
export type Plain = null | number | string | Uint8Array;
export type Row = Record<string, Value>;
/** 内部の表の 1 行。 */
export type PlainRow = Record<string, Plain>;

/** シャードをまたぐ UNIQUE を守る index。一意でない index は、各シャードのローカル index になるので、ここには入らない。 */
export interface GlobalIndexDef {
  name: string;
  table: string; // 内部表 __gidx_<name>
  columns: string[];
}

export interface TableDef {
  name: string;
  columns: string[];
  /** PRIMARY KEY がない表は ["rowid"] になる。 */
  pk: string[];
  shardKey: string[];
  /** PRIMARY KEY がなく、行の識別に暗黙の rowid を使う。 */
  implicitRowid: boolean;
  /** INTEGER PRIMARY KEY の列。値を省略すると Worker が採番する。 */
  rowidAlias: string | null;
  /** shard key の列の型親和性。同じ値が同じシャードへ行くように経路の計算で値を揃える。 */
  skAffinity: Affinity[];
  /** 列の型親和性。 */
  affinity: Record<string, Affinity>;
  /** 照合順序を宣言した列。 */
  collated: string[];
  /** 列の照合順序。 */
  collation: Record<string, string>;
  /** シャード内の UNIQUE (shard key を含むもの)。部分 index (WHERE 付き) の列も含む。 */
  uniques: string[][];
  /**
   * 条件付きの UNIQUE index (WHERE 付き) がある。条件の列を書き換えると、UNIQUE の列に触らなくても、行が index に入り、
   * UNIQUE の検査が別の行を読む。どの列が条件に関わるかは追わないので、UPDATE は別の行を読み得るものとして扱う。
   */
  partialUnique?: boolean;
  /**
   * DEFAULT のある列。INSERT で値を省いた列に何が入るかを知るのに使う。ここにない列は、省くと NULL になる。
   * この項目のない古い表定義では、省いた列の値は分からないものとして扱う。
   */
  defaults?: string[];
  /**
   * 出来上がった index だけが入る。既存の行から作っている最中の index は、その遷移の prepare の ddl にあり、commit までは表定義に
   * 入らないので、計画からは見えない。作っている間の書き込みの禁止は、表定義の印ではなく、スナップショットの開いている遷移
   * (src/catalog.ts の Snapshot.open の fence) である。
   */
  globalIndexes: GlobalIndexDef[];
}

export type Affinity = "INTEGER" | "REAL" | "NUMERIC" | "TEXT" | "BLOB";

/**
 * 1 行の変更。before/after はその行全体のイメージで、null は不在を表す。イメージは、表定義の列の順に並べた要素のタプル
 * (src/value.ts) で、列名は持たない。PRIMARY KEY のない表は、先頭に rowid を置く (src/shard/rows.ts の imageColumns)。
 */
export interface Change {
  table: string;
  pk: string; // pk 値のキー文字列
  sk: string; // shard key 値のキー文字列
  before: Tuple | null;
  after: Tuple | null;
  /** 悲観的な DML がこの行を読んだ時刻 F。検証はここから c までを見る。 */
  since?: Ts;
}

/** table が "*" の span は全表を覆う。パースできない文の保守的な読み取り範囲に使う。 */
export type Span = (
  | { kind: "pk"; table: string; pk: string; sk: string }
  | { kind: "sk"; table: string; sk: string }
  | { kind: "table"; table: string }
  /**
   * 押し下げた条件で読んだ範囲。行イメージが条件を満たす変更だけが競合になる。
   * 条件を押し下げられない読みは表単位になり、関係のない行の書き込みでも衝突する。
   */
  | { kind: "pred"; table: string; alias: string; where: string; params: Value[]; sk?: string }
) & {
  /** 悲観的な DML の読み。T ではなくこの時刻から検証する。 */
  since?: Ts;
  /**
   * 読み手の範囲表で、宛先のシャードが持つ範囲である。token の区間の組で表す (src/routing.ts の Interval)。
   * いまは、shard key を絞らない span に付ける。
   * span が覆うのは、表のうちこの範囲に載る行である。
   * 範囲表が古いと、その一部はすでに別のシャードへ移っている。
   * シャードは手放した範囲と重なれば NotOwner を返し、読み手に範囲表を取り直させる。
   * 区間の境目を shard key のブロックの中に置くようになると、shard key で絞る span にも付ける
   * (docs/design-subslots.md の「宛先と claim」)。
   */
  claim?: Interval[];
};

/** shard key を絞らない span。そのシャードの表全体を覆う。 */
export const isWideSpan = (s: Span): boolean => s.kind === "table" || (s.kind === "pred" && !s.sk);

export function spanCovers(span: Span, table: string, pk: string, sk: string): boolean {
  if (span.table !== table && span.table !== "*") return false;
  if (span.kind === "pk") return span.pk === pk;
  if (span.kind === "sk") return span.sk === sk;
  if (span.kind === "pred" && span.sk !== undefined) return span.sk === sk;
  return true;
}

/** pk 等値で読み同じ pk に書く span だけが intent で守られる。phantom は intent では防げない。 */
export function unprotectedSpans(spans: Span[], writes: Pick<Change, "table" | "pk">[]): Span[] {
  return spans.filter(
    (s) => !(s.kind === "pk" && writes.some((w) => w.table === s.table && w.pk === s.pk)),
  );
}

/** 書き込み文の実行指示。行の変更は trigger が捕捉するので、文の中身は解析しない。 */
export interface WritePlan {
  /** 変更行が属すべき shard key。null ならシャードを検査しない (Worker が行ごとに振り分け済み)。 */
  sk: string | null;
  /**
   * autocommit で、trigger を使わず RETURNING で変更行を捕捉できる文の形。
   * 下書きの実行と ROLLBACK が要らなくなり、課金される行が減る。
   * update は主キーで 1 行に絞れる文に限る。変更前の行を主キーで読むからである。
   */
  capture?: "insert" | "update" | "delete";
}

/**
 * 要求が頼る、表定義のもの 1 つ (docs/design-catalog-epoch.md の「表ごとの epoch」、モデル M24)。name は表か view の名前 (小文字。
 * src/catalog.ts の objectKey)、epoch は、要求を計画したスナップショットでの、そのものの epoch である。write なら、書き込みの epoch
 * (書く表と、文が INDEXED BY で index を名指す表)。なければ、読みの epoch。
 * シャードは、運ばれたものだけを、自分のスナップショットと比べる。要求のほうが新しければ、Meta の列をその epoch まで適用してから
 * 比べ直す。古ければ `not owner: stale schema` で断る。等しければ通す。運ばれなかった表の DDL は、要求を古くしない。
 */
export interface Dep {
  name: string;
  epoch: number;
  write?: true;
}

export interface ExecReq {
  /** 読み取り時刻。未指定ならシャードが発行する。 */
  T?: Ts;
  /** セッションの因果トークン。 */
  minTs?: Ts;
  sql: string;
  params: Value[];
  /**
   * 結果の列名。Worker が、文を自分の SQLite でコンパイルして取る (Db.compiled)。シャードは、読みの文を、この数の列の型つきの読みに
   * 包み (src/value.ts の typedReadSql)、応答の列名にもこれを使う。書き込みの文では、利用者の RETURNING の列名である (Worker が
   * RETURNING の項を要素の式に書き換えて送るので、書き換える前の文から取る)。RETURNING のない書き込みは空である。
   */
  columns: string[];
  spans: Span[];
  /** Txn が buffer している、このシャード宛の未 commit 変更。 */
  overlay?: Change[];
  /** 書き込み文の dry-run。指定時は rows に加えて changes を返す。 */
  write?: WritePlan;
  /** T より後の commit があれば読まずに ReadTooOld を返す。取引が T を進めて読み直すためである。 */
  fresh?: boolean;
  /**
   * autocommit の読み取り。開始前に確定した書き込みを必ず見せる必要がある。
   * T を指定した読みで、決着させた取引の commit 時刻が T を超えていたら、T を取り直させる。
   */
  realtime?: boolean;
  /**
   * この要求が返してよい行数とバイト数の上限。超えたら、送り返す前にシャードが拒否する。
   * 未指定ならシャードの既定の上限だけが効く。
   */
  maxRows?: number;
  maxBytes?: number;
  /**
   * maxBytes を超えたときに、拒否せずに over を返す。Worker は、集める予算の合計を、溢れたシャードへ配り直して読み直す
   * (ReadScope.scan、計画書の不変条件 13)。
   */
  budgeted?: boolean;
  /** 悲観的な DML。最新の状態で実行し、変更行のロックを取る。 */
  lock?: LockOwner;
  /** 読み取りでロックを取る行。BEGIN IMMEDIATE の主キー読みに使う。 */
  lockRows?: { table: string; pk: string }[];
  /**
   * 要求が頼る表定義のもの (Dep)。要求の範囲と書き込みが名指す表と、文が名指す view である。Worker が、要求を計画したスナップショットから
   * 集める (src/client/db.ts の depsOf)。
   */
  deps: Dep[];
  /**
   * 要求を計画した Worker のスナップショットの epoch (Catalog.epoch)。シャードは、これが自分の epoch より大きく、要求の行が自分の
   * スナップショットでは自分のものでないときに、Meta の列を適用してから所有を確かめ直す。等しいことは求めない。範囲表だけが進んだ
   * epoch は、動いていない行の要求を古くしない (M21 の pinnedSurvives)。
   * 書く表が、自分のスナップショットで書き込み禁止 (開いている遷移の fence) のときも、これが自分の epoch より大きければ、列を適用してから
   * 進む。commit だけが epoch を進める形では、abort の後に、要求が頼るものの epoch が進まない。禁止を解く abort を、禁止を掛けられた
   * シャードに適用させるのは、遷移が閉じたと知った Worker の要求である。
   */
  epoch: number;
  /**
   * 少なくともこの epoch まで、Meta の列を適用してから答える。表定義の遷移の仕事の要求 (index の作成の行の走査) が、prepare の epoch を
   * 運ぶ (M21 の CHECK_AT_EPOCH)。prepare は、どのものの epoch も進めないので、deps では運べない。
   */
  atLeast?: number;
  /**
   * 悲観の取引の、ロックを取らない要求 (読み、行を集める経路の読み) が運ぶ、取引の lease。ロックを取る要求は lock の中に運ぶ。
   * 取引のどの文も、どのシャードに行く文でも、取引の全部の行ロックを延ばす (M25 の TXN_LEASE)。
   */
  lease?: TxnLease & { txn: string };
  /** 文の期限までの残り (StatementLeft。版 20 から)。 */
  left?: StatementLeft;
}

/**
 * 文の期限までの残り (ms。版 20 から。docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」の 2、モデル M23p の CUT = 2)。
 * Worker が、要求を送るときに、その要求を出した文の期限 (src/client/db.ts の STATEMENT_DEADLINE_MS) から、いまの時刻を引いたものである。
 * 時刻そのものではなく残りを運ぶのは、Worker とシャードの時計を比べないためである (TxnLease.ms と同じ)。シャードは、受けた時刻に残りを
 * 足して、要求の期限にする。期限が来たら、範囲の移動の待ち (受け取り中の子の待ち、グループの到着の待ち、前の持ち主への尋ね、尋ね直し) を
 * 終えて、移動の断り (`migrating`) で答える。待たずに済む要求は、期限の後でも答える。Worker は、どの要求の答えも待ち、期限の後の断りを
 * SQLITE_BUSY にする。行ロックの待ちは、この期限では切らない (LOCK_WAIT_MS)。運ばない要求 (表定義の変更の仕事、試験が直に送る要求) には、
 * 期限がない。
 * anchor は、参加者への prepare と確かめ (refresh) に、自分の期限の残りを運ぶ。
 */
export type StatementLeft = number;

/**
 * 行ロックの TTL (ms)。取引の行ロックは、取引が最後の文を実行してから、この時間の間は切れない (docs/design-lock-lease.md)。Worker が
 * 落ちたときのためにある。SQLite の busy_timeout に相当する、行ロックの待ちの上限と同じ 5 秒である。
 */
export const LOCK_TTL_MS = 5000;
/**
 * 取引の lease の余裕 R (ms)。lease の長さは L = TTL + R (7.5 秒) で、行ロックは、最後の文から L の後には残らない。Worker が lease を
 * 延ばすのは、残りが TTL を切った文 (前に延ばしてから R より後の文) だけである。R のうちに終わる取引は、延長を 1 つも送らない。
 */
export const LOCK_LEASE_SLACK_MS = LOCK_TTL_MS / 2;

/**
 * 取引の lease (docs/design-lock-lease.md、モデル M25)。取引の行ロックは、シャードごとではなく、取引の lease で切れる。epoch は lease の
 * 版で、Worker が延ばすたびに 1 つ進める。ms は lease の残り (Worker の時計で、lease の終わりから、要求を送った時刻を引いたもの)。
 * 時刻そのものではなく残りを運ぶのは、Worker とシャードの時計を比べないためである。シャードは、受けた時刻に残りを足す。
 * シャードは、持っている版より大きい版でだけ延ばす。同じ版の延長が、ランタイムの再試行で何度届いても、延びない (EPOCH_CHECK)。
 */
export interface TxnLease {
  epoch: number;
  ms: number;
}

export interface LockOwner {
  txn: string;
  /** 開始時刻。古い取引が優先される (wound-wait)。 */
  start: Ts;
  /**
   * 取引の lease。ロックを取る要求は、ここに運ぶ。シャードは、取引の lease を、この版が新しければ延ばし、新しく与えるロックを、その lease に
   * 加える (自分の時刻 + TTL を付けない)。ない要求 (試験が直に送る) のロックは、シャードの時計の TTL で切れる。
   */
  lease?: TxnLease;
  /**
   * 取引が行ロックを持つ表 (小文字の名前)。Worker が、取引の文に付ける。この文が、挙げた表の書き込み禁止 (表定義の遷移の fence) に
   * 当たったら、シャードは、文を TableLocked で断るときに、文が書こうとした行のロックを取引に与える (書かずに。M24 の HOLD)。やり直しの
   * prepare は、ほかの行ロックと同じく、そのロックを待つ。与えないと、やり直しの prepare が、取引の書き込みより先に適用され得て、取引は、
   * また禁止に当たる (docs/design-catalog-epoch.md の「触った表の DDL と SQLite」)。
   */
  holds?: string[];
  /**
   * autocommit の書き込みの待ち手である。シャードが自分で付け、値はその書き込みに発行した時刻である。Worker は付けない。
   * 同じ開始時刻なら、autocommit はどの取引よりも若い (src/shard/kernel.ts の older)。
   */
  auto?: Ts;
}

export interface ExecRes {
  /** 悲観的な DML が読んだ時刻 F。 */
  F?: Ts;
  columns: string[];
  values: Value[][];
  changes: Change[];
  /**
   * 書き込みの文が変更した行の数。SQLite の changes() の値である。
   * changes の長さとは違うことがある。REPLACE が消した行は、変更としては捕捉するが、SQLite は数えない。
   * 無ければ、changes の長さと同じである。
   */
  count?: number;
  /**
   * 書き込みの文が入れた行 (表と主キーのキー文字列)。SQLite が入れた順である。捕捉が記録する (src/shard/rows.ts の capturedChanges)。
   * REPLACE が消してから入れた行を含み、UPSERT の DO UPDATE で更新しただけの行と、OR IGNORE が入れなかった行は含まない。
   * Worker は、文の結果の lastInsertRowid をこれだけから決める (src/client/db.ts の lastInsertRowid)。読みにはない。
   */
  inserted?: Pick<Change, "table" | "pk">[];
  T: Ts;
  hlc: Ts;
  epoch: number;
  /** 読みの結果のバイト数 (src/shard/core.ts の sizeOf で数える)。maxBytes を指定した読みで返す。 */
  bytes?: number;
  /** budgeted の読みが maxBytes を超えた。values は空である。 */
  over?: boolean;
  /**
   * 文が SQLite のエラーで失敗した (制約の違反など)。例外にせず、読んだ時刻と一緒に結果として返す。
   * 失敗した文も、状態を読んでいる (「同じ主キーの行がある」など)。取引は、その読みも commit で検証しなければならない。
   * 例外にすると、呼び出し側は読んだ時刻を知れず、読んだ範囲を記録できない。
   */
  error?: string;
}

export interface PrepareReq {
  txn: string;
  T: Ts;
  writes: Change[];
  spans: Span[];
  anchor: string;
  /** このシャードの書き込みと確かめる範囲が頼るものと、取引のスナップショットの epoch (ExecReq と同じ)。 */
  deps: Dep[];
  epoch: number;
  /** 悲観の取引の lease (いまの版と残り)。COMMIT は lease を延ばさないが、延長が届かなかったシャードが、同じ期限に揃う。 */
  lease?: TxnLease;
  /**
   * 悲観の取引の行ロックの持ち主 (取引の ID、開始時刻、lease、行ロックを持つ表。版 18 から。M24d)。COMMIT を、その表の行ロックを持つ
   * 取引の文として、書き込みの文と同じに扱うために運ぶ。シャードは、表の prepare の適用を待っている間も、holds の表の行ロックを持つ
   * 取引の COMMIT を通し (M24c の「持つ」はどのシャードでもよい)、開いている試みの書き込み禁止に当たった COMMIT の行のロックを、確かめて
   * から与え (HOLD_COMMIT、VALIDATE_FIRST)、置いた intent に持ち主を書いておく (中止の abort が、ロックに戻す。KEEP_LOCKS の (2))。
   * 楽観の取引は運ばない。
   */
  lock?: LockOwner;
  /**
   * 同じ取引の、中止と決まった前の試みの 2PC の ID (版 18 から。M24d と M23k の OWN_ABORTED)。anchor は、中止を記録してから Worker に
   * 答えるので、Worker が知る中止は、記録された中止である。シャードは、確かめる前に、それらの intent を、中止の abort と同じく片付ける。
   */
  aborted?: string[];
  /** 文の期限までの残り (StatementLeft。版 20 から)。commitLocal は Worker の COMMIT の、prepare は anchor の期限の残りである。 */
  left?: StatementLeft;
}
export type PrepareRes = { ok: true; prepareTs: Ts } | { ok: false; reason: string };

/**
 * 1 シャードの確定の要求 (ShardApi.commitLocal)。txn は、2PC と同じ確定の鍵 (取引の ID # 続きの指紋 # 試みの回数) である。
 * recorded は、COMMIT を送り直せる取引 (baton が運ぶ取引) の、home への確定に付ける (版 21 から。docs/design-refresh-across-move.md の
 * 66、モデル M23q の LOCAL = 2)。シャードは、先に鍵の記録を見て、確定とやり直せない断りを、鍵の記録として残す。stepped は、Worker が、
 * 記録した中止をたどってこの鍵に来たことを言う (CommitReq と同じ)。
 */
export type LocalCommitReq = Omit<PrepareReq, "anchor"> & { recorded?: true; stepped?: true };

/** 読みの時刻を進める確かめの要求 (ShardApi.refresh)。 */
export interface RefreshReq {
  txn: string;
  spans: Span[];
  from: Ts;
  to: Ts;
  deps: Dep[];
  /** 要求した側のスナップショットの epoch。 */
  epoch: number;
  /** 文の期限までの残り (StatementLeft。版 20 から)。 */
  left?: StatementLeft;
}

/**
 * 前の持ち主への、確かめの尋ね (ShardApi.history)。
 *   from   尋ねたシャード。
 *   epoch  尋ねたシャードが、その範囲を受け取った移動の move-start の epoch。尋ねられたシャードは、その移動の渡した側でなければ断る。
 *   items  尋ねる窓。span の範囲に、(lo, up] の確定があるか。up は、尋ねたシャードがその範囲を受け持ち始めた時刻である。全表の範囲の
 *          claim は、その移動で受け取った区間に切ってある。
 *   deps   確かめが頼る表定義のもの (要求から、そのまま運ぶ)。
 */
export interface HistoryReq {
  from: string;
  epoch: number;
  items: { span: Span; lo: Ts; up: Ts }[];
  deps: Dep[];
}

/**
 * 前の持ち主への、古い読みの尋ね (ShardApi.historyRead。docs/design-refresh-across-move.md の不変条件 B)。
 *   from   尋ねたシャード。
 *   epoch  尋ねたシャードが、その範囲を受け取った移動の move-start の epoch。尋ねられたシャードは、その移動の渡した側でなければ断る。
 *   T      読みの時刻。
 *   items  尋ねる範囲と、尋ねたシャードがそこを受け持ち始めた時刻 up (グループの到着の m か、範囲の床)。全表の範囲の claim は、その
 *          移動で受け取った区間に切ってある。
 *   deps   読みが頼る表定義のもの (要求から、そのまま運ぶ)。
 */
export interface HistoryReadReq {
  from: string;
  epoch: number;
  T: Ts;
  items: { span: Span; up: Ts }[];
  deps: Dep[];
}

/**
 * 行の版。前の持ち主の古い読みの答えである。c は、その版を作った確定の時刻で、null は土台 (渡した行を、その期間の確定で T まで戻した
 * もの。時刻を持たず、どの版よりも古いものとして比べる)。image が null なら、その版で行はない。
 */
export interface RowVersion {
  table: string;
  pk: string;
  sk: string;
  c: Ts | null;
  image: Tuple | null;
}

export interface Participant {
  shard: string;
  writes: Change[];
  spans: Span[];
  /** この参加者の書き込みと確かめる範囲が頼るもの。anchor は、参加者への prepare に、その参加者の分を載せる。 */
  deps: Dep[];
}

export interface CommitReq {
  txn: string;
  T: Ts;
  participants: Participant[];
  /** 取引のスナップショットの epoch (ExecReq と同じ)。参加者への prepare も、これを運ぶ。 */
  epoch: number;
  /** 悲観の取引の lease (PrepareReq と同じ)。anchor は、参加者への prepare に載せる。 */
  lease?: TxnLease;
  /** 悲観の取引の行ロックの持ち主と、中止と決まった前の試み (PrepareReq と同じ。版 18 から)。anchor は、参加者への prepare と、自分の prepare に載せる。 */
  lock?: LockOwner;
  aborted?: string[];
  /** COMMIT の期限までの残り (StatementLeft。版 20 から)。anchor は、参加者への prepare と確かめに、自分の残りを運ぶ。 */
  left?: StatementLeft;
  /**
   * COMMIT を送り直せる取引 (baton が運ぶ取引) の確定 (版 21 から)。anchor は取引の home で、鍵の記録がなければ、1 シャードの確定が
   * 残した記録 (鍵の名前の変更ログの行) も見る。
   */
  recorded?: true;
  /**
   * Worker が、home の記録した中止をたどって、この鍵に来た (版 21 から。M23q の REC_MOVED)。記録をたどるのは試みではないので、期限では
   * 止めない。たどった先に記録がなく、期限が過ぎていれば、home は、新しい試みを始めずに、期限の断りを答える。
   */
  stepped?: true;
}
/**
 * 確定の答え。断りの recorded は、この鍵に、home が中止を記録したことを言う (版 21 から)。retry は、範囲の移動か書き込み禁止による中止で、
 * 同じ続きの次の番号の試みが続いてよい (M23q の REC_MOVED)。final は、やり直せない中止で、この鍵の COMMIT は、いつも同じ失敗になる。
 * recorded のない断りは、何も記録していない (期限の断り、確定の窓の断り、範囲の移動で断られた 1 シャードの確定)。Worker は、同じ番号で
 * やり直す。known は、答えが、この要求の試みではなく、前からあった記録によることを言う。
 */
export type CommitRes = { ok: true; c: Ts } | { ok: false; reason: string; recorded?: "retry" | "final"; known?: true };

export type TxnStatus =
  | { status: "committed"; c: Ts }
  /** reason と retry は、anchor が記録した中止の理由と、次の番号の試みが続いてよいか (CommitRes の recorded。版 21 から)。 */
  | { status: "aborted"; reason?: string; retry?: true }
  | { status: "pushed" };

/** シャードが他のシャードへ公開する RPC。すべて txn_id で冪等である。 */
export interface ShardApi {
  exec(req: ExecReq): Promise<ExecRes>;
  execAuto(req: ExecReq): Promise<ExecRes>;
  commitLocal(req: LocalCommitReq): Promise<CommitRes>;
  commit(req: CommitReq): Promise<CommitRes>;
  prepare(req: PrepareReq): Promise<PrepareRes>;
  /**
   * 範囲 spans に、窓 (from, to] の変更がないかを確かめる (読みの時刻を進める確かめと、anchor が確定の時刻を決めた後の確かめ)。
   * epoch は、要求した側のスナップショットの epoch (ExecReq.epoch と同じ)。確かめは、読んだシャードではなく、いまの持ち主へ送られるので、
   * 受けたシャードは、まだ移動の記録を適用していないことがある。窓が、その範囲を受け持ち始めた時刻より前から始まるなら、受けたシャードは、
   * 前の持ち主に尋ねて (history)、窓の前の部分を埋める (docs/design-refresh-across-move.md の不変条件 D)。
   */
  refresh(req: RefreshReq): Promise<{ ok: boolean; reason?: string }>;
  /**
   * 前の持ち主への、確かめの尋ね (docs/design-refresh-across-move.md の不変条件 D、モデル M23、M23b)。範囲を受け取ったシャードが、確かめの
   * 窓のうち、自分が受け持ち始める前の部分 (lo, up] を、その受け取りの渡した側に尋ねる。尋ねられたシャードは、自分の記録だけで答え
   * (intent は見ない)、自分も、up より前にその範囲を受け取っていて、lo がそのとき受け持ち始めた時刻より前なら、さらに前の持ち主に尋ねる。
   * 答えるのは、尋ねたシャードが、その移動 (epoch) の受け取った側であるときだけである。Worker の要求には、今までどおり、渡した範囲を
   * not owner で断る。
   */
  history(req: HistoryReq): Promise<{ ok: boolean; reason?: string }>;
  /**
   * 前の持ち主への、古い読みの尋ね (docs/design-refresh-across-move.md の不変条件 B、モデル M23c、M23g、M23h)。範囲を受け取ったシャードが、
   * 受け持ち始める前の時刻 T の行を、その受け取りの渡した側に尋ねる。尋ねられたシャードは、T にその区間を持っていた部分には、渡した行を、
   * その期間の確定だけで T まで戻した土台を答え、持っていなかった部分は、さらに前の持ち主に尋ねて、自分の残した版を重ねる。intent は
   * 見ない。答えるのは、尋ねたシャードが、その移動 (epoch) の受け取った側であるときだけである。Worker の要求には、今までどおり、渡した
   * 範囲を not owner で断る。
   */
  historyRead(req: HistoryReadReq): Promise<{ rows: RowVersion[] }>;
  /**
   * 表を消す前の確認 (mode guard の遷移)。atLeast の epoch (その遷移の prepare。表の書き込み禁止) まで列を適用した後で、spans に
   * from より後の変更も intent もないかを答える。from は、取引がその範囲を読んだ時刻である。読みの要求が時刻を運ぶので、
   * このシャードは from を見ている。atLeast のない要求は、列を適用せずに答える (欠陥のスイッチ checkBeforePrepare だけが送る)。
   */
  unchanged(req: { spans: Span[]; from: Ts; atLeast?: number }): Promise<{ ok: boolean; reason?: string }>;
  /**
   * 表定義の遷移の prepare を適用したかを答える (docs/design-catalog-epoch.md の「Worker」)。epoch は prepare の epoch で、シャードは
   * そこまで Meta の列を適用し (fence の表の intent を決着させ、以後その表への書き込みを断る)、mode が trial なら、書き込みを止めた表に
   * 文を試して巻き戻し、SQLite が通したかを返す。その遷移が自分のスナップショットでもう開いていなければ (先に abort が記録された)、
   * ok: false を返す。進める側は、範囲表の全シャードの ok を集めてから、Meta に commit を記録させる。
   * early は欠陥のスイッチ checkBeforePrepare (Worker の側) だけが付ける。列を適用せずに、いまの表で試す (M21 の m21_red_trial_early)。
   */
  prepared(req: { epoch: number; early?: true }): Promise<{ ok: boolean; reason?: string }>;
  /** pieces は移動先への転送で使う。未到着ならその piece を先に引き取る。 */
  finalize(req: { txn: string; c: Ts; pieces?: Piece[] }): Promise<void>;
  abort(req: { txn: string; pieces?: Piece[] }): Promise<void>;
  queryTxn(req: { txn: string; pushTo: Ts }): Promise<TxnStatus>;
  /**
   * T は、取引の時点 (版 21 から)。あれば、1 シャードの確定が残した記録 (T より後の、鍵の名前の変更ログの行) も見る。why は、Worker が
   * 受けた誤りである。鍵に記録も実行もなく、why が範囲の移動による断りなら、home は、その理由で中止を記録する (次の番号の試みが続いて
   * よい)。理由のない中止を書くと、Worker が次の番号で確定した後、送り直しが、この鍵で、やり直せない中止を受ける。
   */
  status(req: { txn: string; T?: Ts; why?: string }): Promise<TxnStatus>;
  flush(req: { upTo?: Ts }): Promise<FlushRes>;
  // 範囲の移動の要求は、範囲を token の区間 (Interval) で運ぶ。
  // いまのシャードは、両端が slot の境目にある区間の移動だけを受ける (ShardCore の wholeSlotsOnly)。
  // 移動は Meta の列の move-start で始まる (docs/design-catalog-epoch.md の段 4)。親は move-start を適用すると、その区間の書き込みを
  // 断り (fence)、子は適用すると受け取り始め、自分で移動を進める。子から親への要求 (listGroups、pull、finishMove) は move-start の
  // epoch を運び、親は、その epoch まで列を適用してから答える (M21 の PULL_AT_EPOCH)。
  // 移動の要求は、どれも、移動を epoch で名指しする (計画書の不変条件 15、docs/design-move-messages.md)。epoch は省けない。要求は、その移動が
  // 閉じた後に届くことがあり、区間だけでは、同じ区間の後の移動と見分けられない。ack は、piece ごとに epoch を運ぶ。
  /** 終わっていない範囲の移動。 */
  moves(req: Record<string, never>): Promise<{ outgoing: (Interval & { to: string })[]; incoming: (Interval & { from: string })[] }>;
  /** 範囲にあるグループを列挙する。列挙するのはグループで、piece ではない。 */
  listGroups(req: Interval & { limit: number; cursor?: GroupCursor | null; epoch: number }): Promise<{ groups: string[]; cursor: GroupCursor | null }>;
  /**
   * 区間 [start, end) の fence から、piece を子へ渡す。want は、グループごとに、子が欲しい piece を位置で指す。
   * いまは、どの piece もグループの全体なので、子は `{ g, from: null }` だけを送る。
   */
  pull(req: Interval & { want: PieceWant[]; to: string; maxBytes: number; epoch: number }): Promise<PullRes>;
  ack(req: { pieces: Piece[] }): Promise<void>;
  /**
   * 子が移動を終えるまで進める (docs/design-catalog-epoch.md の決めたこと 4)。epoch は移動の move-start の epoch で、子はそこまで列を
   * 適用し (受け取り始め)、全グループを引き取り (drain)、親の finishMove で時計を受け取り、受け取り終えた印を付け、Meta に move-end を
   * 記録させる。子が自分で (move-start を適用した後の仕事と alarm で) 進めている最中なら、それに合流する。運んだ数を返す。
   */
  drain(req: Interval & { epoch: number }): Promise<{ groups: number; rows: number; bytes: number }>;
  /**
   * 範囲を渡し終えた印を付ける。返す m は、このシャードがその範囲について発行した、どの時刻よりも大きい。
   * 受け取る側の finishIncoming に渡す。
   */
  finishMove(req: Interval & { epoch: number }): Promise<{ m: Ts }>;
  /**
   * 移動 epoch を受け取り終えた印を付ける。時計を m まで進めてから、届かなかったグループ (渡す側に行がなかった) を受け持ち始める。
   * 受け取りは epoch で名指しする。区間で引くと、終わった移動の遅れた答えが、同じ区間の後の移動の受け取りを終えてしまう
   * (specs/m5d_move_messages.qnt の m5d_red_child_stale の closeEarlyTest)。その移動を受け取り中でなければ、何もしない。
   */
  finishIncoming(req: { epoch: number; m: Ts }): Promise<void>;
  metrics(req: Record<string, never>): Promise<ShardMetrics>;
  /** このシャードが健全かを運用者に見せるための状態。 */
  health(req: Record<string, never>): Promise<ShardHealth>;
  /** 表の行を主キーの順に返す。論理エクスポートに使う。 */
  exportRows(req: { table: string; after: Value[] | null; limit: number; skip?: number }): Promise<{ columns: string[]; rows: Value[][]; pk: number[] }>;
  /**
   * 取引の rollback でロックを手放す。届かなくても TTL で消える。ロックを移動で運んだシャードは、運んだ先へ転送する (via を付ける。
   * 不変条件 F の FWD_UNLOCK)。答えるのは、転送の答えを待ってからである。
   */
  unlock(req: { txn: string; via?: Forwarded }): Promise<void>;
  /**
   * 取引の lease を延ばす (docs/design-lock-lease.md)。Worker が、文で lease を延ばすと決めたときに、取引がロックを持つシャードへ、
   * 文と並べて送る。シャードは、持っている版より大きい版でだけ、取引の生きているロックの期限を延ばす。ロックを作らない。期限の過ぎた
   * ロック、放したロック、再起動で消えたロックは、延長では戻らない (EXTEND_ONLY)。
   * ロックを移動で運んだシャードは、運んだ先へ転送する (via を付ける。不変条件 F の FWD_RENEW)。Worker は、取引が行を書き直さないかぎり
   * 移動を知らず、延長を、ロックを取ったシャードへ送るからである。
   */
  renew(req: { txn: string; lease: TxnLease; via?: Forwarded }): Promise<void>;
  /**
   * 少なくとも epoch atLeast まで、Meta の列を適用する (表定義の記録も、範囲の記録も)。DDL を終えた側は、書き込みの禁止を早く解くために、
   * 全シャードへ適用させてから完了を返す (正しさには要らない。次の要求が適用させる)。
   */
  syncSchema(req: { atLeast: number }): Promise<{ moving: boolean }>;
  /** 現在の HLC を返す。複数シャードの読み取りの T を決めるのに使う。 */
  now(req: Record<string, never>): Promise<Ts>;
}

export interface FlushRes {
  flushTs: Ts;
  entries: { commitTs: Ts; txn: string; changes: Change[] }[];
}

/**
 * グループの中の位置。(表の名前, 主キーのキー文字列) で、表の名前の順、表の中は主キーの順に並ぶ。null は端を表す
 * (after では先頭、upTo では末尾)。保存するときは JSON の文字列にする (端は `null`。src/shard/core.ts の posKey)。
 */
export type Pos = [table: string, pk: string] | null;

/**
 * 移動の単位 (docs/design-subslots.md の「piece の切り方」)。グループ g の行のうち、token が fence の区間 range に入り、位置が
 * after より後のものである。位置の区間の終わり (upTo) は、渡す側が最初の pull で決めて記録する。(g, range, after) で 1 つに決まる。
 * 1 通に収まるグループは、after も upTo も null の piece 1 つになる。いまは、どの piece もこの形である。
 */
export interface Piece {
  g: string;
  /** この piece を切り出した fence の、token の区間。受け取る側では、受け取った範囲の区間である。 */
  range: Interval;
  after: Pos;
  /**
   * この piece を運ぶ移動の move-start の epoch。同じグループが、範囲が前の持ち主へ戻るたびに、何度も同じシャードを出入りするので、
   * 送り出しと到着の記録は、移動ごとに分ける (docs/design-refresh-across-move.md の「受け取りの記録を残す期間」)。
   */
  epoch: number;
}

/** 子が欲しい piece。from は、子がそのグループで揃えた位置の続き (null は先頭から)。at は、要求が名指しした行の位置である。 */
export type PieceWant = { g: string; from: Pos } | { g: string; at: Pos };

/** 移動する 1 piece 分のデータ。区間 (after, upTo] にある全表の行と未解決の intent である。 */
export interface PiecePayload extends Piece {
  upTo: Pos;
  /** 渡す側がこの piece を手放した時刻。受け取る側は、時計をここまで進める。 */
  m: Ts;
  /** 行は、変更と同じくタプルで運ぶ。 */
  rows: { table: string; row: Tuple }[];
  intents: PlainRow[];
  /**
   * piece の行の、生きている行ロック (不変条件 F、モデル M23e の CARRY)。行がまだシャードの表にないロック (取引が入れて、まだ確定して
   * いない行と、ない行のロック読み) も運ぶ。
   */
  locks: CarriedLock[];
  /** 送り出した親の表定義の epoch。行はこの表定義の形をしている。 */
  schema: number;
}

/**
 * 移動で運ぶ行ロック 1 つ (不変条件 F、モデル M23e の CARRY と KEEP_LEASE)。ロックの持ち主と、取引の lease の版と期限である。
 * 期限 (until) は、渡した側の時計の時刻で、受け取った側は、そのまま期限にする (新しい期限を作らない)。残りではなく期限を運ぶのは、
 * pull の応答が届くまでの時間の分だけ、運んだロックが長く残らないようにするためである。シャードの時計どうしのずれの分だけ、早くか遅く
 * 切れる。
 */
export interface CarriedLock {
  table: string;
  pk: string;
  txn: string;
  /** ロックの持ち主の開始時刻 (LockOwner.start)。 */
  start: Ts;
  holds?: string[];
  /** 取引の lease の版。 */
  epoch: number;
  /** 取引の lease の期限 (渡した側の時計の時刻)。 */
  until: number;
}

/**
 * 延長と unlock の転送 (不変条件 F の FWD_RENEW と FWD_UNLOCK)。ロックを運んだシャードが、運んだ先へ送る。epoch は、ロックを運んだ移動の
 * move-start の epoch である。受け取った側は、その移動を受け取り中なら、ロックより先に届いた転送として覚える (EARLY)。転送は、epoch が
 * これより大きい記録にだけ、もう一度転送する (範囲が前の持ち主へ戻っても、転送が 2 つのシャードの間を回らない)。
 * relock は、欠陥のスイッチ relockOnRenew だけが運ぶ (運ばなかったロックを、延長で与え直す)。
 */
export interface Forwarded {
  epoch: number;
  /**
   * 延長の転送だけが運ぶ。送ったシャードの、保存した記録 (__carried) で、その移動で運んだロックの lease が、延長が届いたときに、まだ
   * 生きていた (モデル M23n の m23n_slow_live)。受け取る側は、印のある延長だけを、ロックより先に届いた延長として覚える。pull の応答が
   * 飛んでいる間に lease が切れた後の延長を覚えると、期限の過ぎたロックが、届いたときに生き返る (m23n_slow_today)。親のメモリの写しの
   * ロックで決めると、応答が飛んでいる間に親が再起動したとき、生きているロックの延長を落とす (m23n_slow_copy_gate)。
   */
  live?: true;
  relock?: CarriedLock[];
}

/**
 * pull の応答 (計画書の不変条件 15、docs/design-move-messages.md の規則 2 と 3)。
 *   pieces    親が、要求の名指しする移動の fence の下で渡した piece。親は、その移動を渡し終えていない。
 *   finished  親は、その移動 (epoch) を渡し終えている。記録も印も変えずに、そのことと、いま発行した時刻 m を答える。断りではなく答えで
 *             ある。行か intent のあるグループは、渡し終える前に全部届いているので、子は、その移動を受け取り中なら、m で受け取り終える
 *             (finishMove の応答の m と同じ性質の時刻である)。受け取り中でなければ、捨てる。断りにすると、行のないグループを待っていた
 *             文が group not arrived で失敗する (m5d_red_finished_refusal)。
 */
export type PullRes = { pieces: PiecePayload[] } | { finished: { epoch: number; m: Ts } };

/**
 * グループの列挙の続きの位置。表の名前の順に、表の中は shard key の順に進む。
 * table が null なら、表は読み終えている。
 */
export interface GroupCursor {
  table: string | null;
  /** この shard key より後から読む。 */
  after: Value[] | null;
  /** shard key に NULL があって after で絞れないときの読み飛ばしの数。 */
  skip?: number;
}

/** シャードの健全性。0 でない項目があれば、運用者が見るべき状態である。 */
export interface ShardHealth {
  id: string;
  /** シャードのスナップショットの表定義の epoch (Catalog.schema と同じ数)。 */
  schema: number;
  format: number;
  bytes: number;
  /** 適用待ちの intent の数と、最も古いものの年齢 (ms)。数秒を超えて残るなら、決着が届いていない。 */
  intents: number;
  oldestIntentMs: number;
  /** 確定したが全参加者に適用しきれていない取引の数。 */
  unapplied: number;
  /** 直近の再駆動で失敗した理由。空でなければ、同じ失敗を繰り返している。 */
  redriveErrors: string[];
  /** 適用に失敗し、取り消せもしなかった DDL。null でなければ、このシャードは要求を受けられない。 */
  schemaError?: string | null;
  /** 移動の途中の範囲の数 (受け取り中、送り出し中)。 */
  incoming: number;
  outgoing: number;
  /** 変更ログの世代の数。 */
  logGenerations: number;
}

export interface ShardMetrics {
  id: string;
  size: number;
  reads: number;
  writes: number;
  /** 前回の報告からの経過時間 (ms)。 */
  elapsedMs: number;
  /** 最も負荷の高いグループと、その負荷の割合。 */
  topGroup: { g: string; share: number } | null;
  migrating: boolean;
  /**
   * Autoscaler から見た metrics 要求の往復時間 (ms)。シャードの待ち行列の長さを直接表す。
   * 飽和すると処理量はむしろ落ちるので、レートだけでは飽和を検知できない。
   */
  probeMs?: number;
}

export interface Clock {
  now(): number;
}

/**
 * SQLite への同期アクセス。DO の ctx.storage と node:sqlite と sql.js で実装する。
 * 入口は 2 つある (docs/design-values.md の「JS の型」)。exec、raw、iterate は内部の表のためのもので、整数の値の number を INTEGER
 * として束縛し、ドライバの値をそのまま返す。query は利用者の表に触る文のためのもので、Value を型ごと束縛する (bigint は INTEGER、
 * number は REAL)。query の結果もドライバの値のままなので、query には、型を印で運ぶ形の文 (型つきの読み、タプル、RETURNING の要素)
 * だけを渡す。
 */
export interface Backend {
  exec(sql: string, ...params: Plain[]): PlainRow[];
  /** 同名の列を潰さないよう、列名と値の配列で返す。 */
  raw(sql: string, ...params: Plain[]): { columns: string[]; values: Plain[][] };
  /**
   * 結果を 1 行ずつ返す。全行を配列にしないので、途中でやめれば残りは読まない。
   * 読み終えるか break するまで、同じ Backend への他の文を挟まないこと。
   */
  iterate(sql: string, ...params: Plain[]): { columns: string[]; rows: Iterable<Plain[]> };
  /**
   * 利用者の表に触る文。値を型ごと束縛し、結果を 1 行ずつ返す (iterate と同じく、読み終えるまで他の文を挟まない)。
   * label は、文の種類ごとの読み書きの行数の集計 (src/worker.ts の rowStats) に使う文面である。包んだ読みは、包む前の文面を渡す。
   */
  query(sql: string, params: readonly Value[], label?: string): { columns: string[]; rows: Iterable<Plain[]> };
  /** fn が throw したら ROLLBACK し、その値を再送出する。 */
  tx<T>(fn: () => T): T;
  /** 保留中の write の永続化を待つ。 */
  sync(): Promise<void>;
  /** データベースのバイト数。 */
  size(): number;
}

/** 検証済みの欠陥を再導入するスイッチ。反例の再現テスト専用で、既定はすべて false。シャードと Meta (meta.ts) が読む。 */
export interface Faults {
  /**
   * Meta の commit が、遷移が開いているかを確かめない (M21 の m21_red_two_exits と m21_red_drop_untied。段 3 まではあった
   * dropAfterExpiry の意味を広げた)。期限切れか取り消しで abort された遷移の遅れた commit も、同じ prepare を開き直して確定する。
   * abort から開き直すまでの間に書かれた行は、index の項目を持たないか (index の作成)、DROP で消える (取引が読んだ表の DROP)。
   */
  commitAfterAbort?: boolean;
  /**
   * Meta の commit が、ok を答えたシャードの集合が範囲表の全シャードを覆うことを確かめない (M21 の m21_red_early_commit、
   * m21_red_trial_missing_ack、m21_red_drop_missing_ack)。Worker の側の同じ名前のスイッチと組で、Worker は 1 つのシャードの
   * prepared を待たない (test/sim.ts の injectedFault が両方に入れる)。
   */
  commitWithoutAcks?: boolean;
  /** Meta が、表定義の遷移が開いている間に、次の prepare を記録する (M21 の m21_red_two_open)。 */
  overlappingTransitions?: boolean;
  /** Meta が、移動が開いている間に、表定義の遷移を開く (prepare を記録する。M21 の m21_red_ddl_during_move)。 */
  ddlDuringMove?: boolean;
  /** Meta が、表定義の遷移が開いている間に、移動を開く (move-start を記録する。M21 の m21_red_move_during_ddl)。 */
  moveDuringDdl?: boolean;
  /** 子が、受け取り終える前に、Meta に move-end を記録させる (M21 の m21_red_end_early)。 */
  endBeforeDrained?: boolean;
  /**
   * 親が、子からの移動の要求 (listGroups、pull、finishMove) が運ぶ move-start の epoch まで列を適用せずに答え、fence の前に頼まれた行を
   * 渡す (M21 の m21_red_pull_unfenced。モデルでは、要求が epoch を運ばない形)。親は、渡した後も、古い範囲表の書き込みを受ける。
   */
  pullWithoutEpoch?: boolean;
  /**
   * 範囲を前の持ち主へ戻す移動の move-start を適用したところで、その範囲のグループの「渡した」印を外す (段 4 のコード。specs/m5c_phase2_return.qnt
   * の m5c_red_clear_at_start、未解決の問題 54)。グループが届く前に来た phase 2 を、適用も転送もせずに受け取ったと答える。
   */
  unmarkOnReturn?: boolean;
  // ---- 移動の要求と応答が、その移動より後に届くときの規則 (計画書の不変条件 15。docs/design-move-messages.md、モデル M5d) ----
  // どれも、規則の条件を 1 つ外す。5808b08 のコードか、取り下げた直しの形である。
  /**
   * 親が、渡し終えた fence の下でも、pull にグループを渡し直し、ack で行と intent を消す (M5d の m5d_red_rehand)。渡した記録が、終わった
   * 移動に付く。そのグループがその移動でもう運ばれていれば、記録の書き込みは内部の UNIQUE の誤りで失敗する。印は記録から作るので、
   * これだけでは、行も intent も印も壊れない。markBeforeWrite か bootMarksDiffer と一緒に入れると、渡し直しの印が残る。
   */
  rehandFinished?: boolean;
  /**
   * 子が、受け取り終えた移動の piece も受け取る (M5d の m5d_red_child_stale の member6Test)。受け取り直した後に消した行が戻り、受け取り
   * 終えた移動に、後から到着の記録が付く。
   */
  childAcceptsStale?: boolean;
  /**
   * 子が、受け取り終える答えを、移動の epoch ではなく区間で引く (M5d の m5d_red_child_stale の closeEarlyTest)。移動 1 の遅れた
   * 「渡し終えた」が、同じ区間の移動 3 の受け取りを終える。行は親に残ったままで、子は、届いていないグループを空として答える。
   */
  finishIncomingByInterval?: boolean;
  /**
   * 子が、親の「渡し終えた」の答えを、断りとして読み飛ばす (取り下げた直し 89d99c8。M5d の m5d_red_finished_refusal)。親が渡し終えた後、
   * 子が受け取り終える前に、行のないグループを待っていた文が、group not arrived で断られる。
   */
  finishedAsRefusal?: boolean;
  /**
   * 「渡した」印を、渡した記録の書き込みより前に付ける。書き込みが失敗しても、印はメモリにだけ残る。印は、記録から作らずに、手ごとに
   * 書き換える (M5d の m5d_red_mark_before_write。MARKS = 2)。これだけでは何も破らない。書き込みが失敗するのは、親の規則がないとき
   * だけなので、rehandFinished と一緒に入れる。メモリだけの印が、後の取引の phase 2 を、適用も転送もさせない。
   */
  markBeforeWrite?: boolean;
  /**
   * 印を、動いている間は、記録を書いた手ごとに書き換え、記録から作るのは起動のときだけにする (M5d の m5d_red_boot_differs。MARKS = 1)。
   * これだけでは何も破らない (生きた記録の下の書き換えは、記録から作る印と同じである)。rehandFinished と一緒に入れると、範囲が戻った後の
   * 渡し直しの印が、再起動まで残り、後の取引の phase 2 を、適用も転送もさせない。
   */
  bootMarksDiffer?: boolean;
  /**
   * 引き取りの答えを待っていた文が、答えが返った後で、グループが届いたかを見ずに進む (5808b08 のコード。M5d の m5d_red_ask_once)。
   * 前の移動の間に頼んだ引き取りの答えが、同じ範囲の後の移動の受け取り中に捨てられると、文は group not arrived で断られる。
   */
  askOnce?: boolean;
  /** autocommit の書き込みが、他の取引の intent との UNIQUE を照合しない (2026-11 のレビューで見つかった欠陥)。 */
  autoIgnoresUniqueIntents?: boolean;
  /**
   * 表定義の記録を、持っている intent を決着させずに適用する (M21 の m21_red_no_drain、_trial_no_drain、_drop_no_drain)。
   * 表や列が消えた後では、確定済みの取引の intent を適用できない。
   */
  ddlIgnoresIntents?: boolean;
  /** DROP の守りの確認 (unchanged) が、決着していない intent を変更として数えない (M21 の m21_red_drop_no_drain の 2 つ目の守り)。 */
  unchangedIgnoresIntents?: boolean;
  /**
   * anchor が、同じ 2PC の ID の実行を 1 つずつにしない。abortIgnoresRecord と合わせると m17_red_resend になる。
   * これだけでは、モデルの m17_red_resend_abort_check_only (確定したのに誤りと答える) は実装に現れない。記録の INSERT が失敗した
   * 実行の誤りを受けた Worker は、anchor に決着を尋ねて (status)、確定と知るからである。
   */
  concurrentDrives?: boolean;
  /**
   * 中止を決めた実行が、確定の記録が残っていても abort を送る。concurrentDrives と合わせると m17_red_resend で、後の実行の中止が、
   * 先に確定した実行の intent を消す。
   */
  abortIgnoresRecord?: boolean;
  /**
   * home が、範囲の移動 (と書き込み禁止) で中止した記録の鍵の COMMIT に、やり直せない中止 (`aborted`) を答える (M23q の m23q_red_no_rec。
   * 2026-11-24 までの形)。送り直しの試み 0 が、元の COMMIT の中止した試みの記録に当たって、確定した取引に失敗を答える。
   */
  recordedMoveAbortFinal?: boolean;
  /**
   * 1 シャードの確定が残した記録 (鍵の名前の変更ログの行) を、home が見ない (M23q の m23q_local_red_no_rec)。送り直しは、自分が確定した
   * 版と競合して断られる。
   */
  localCommitUnrecorded?: boolean;
  /**
   * 1 シャードの確定が、やり直せない断りを、鍵の中止の記録として残さない (M23q の m23q_local_red_no_tomb)。断りの理由だった intent が
   * 中止で消えた後、送り直しが確定する。
   */
  localRefusalUnrecorded?: boolean;
  /** 増設の子が、親からグループを受け取るときに表定義を追いつかせない。 */
  childKeepsOldSchema?: boolean;
  /** 行ロックや intent を待った後で、表定義を確かめ直さない。待ちの間に作られた index を保守しない書き込みが通る。 */
  noSchemaRecheck?: boolean;
  /**
   * 表定義の epoch を、prepare と abort でも進める (段 3 の形。M24 の m24_red_prepare_advances)。畳み込み (src/catalog.ts の fold) が読む。
   * 失敗した DDL が、その表を読んだ取引を断る。
   */
  epochOnPrepare?: boolean;
  /**
   * index を作るか消すだけの DDL が、その表の書き込みの epoch を進めない (M24 の m24_red_index)。畳み込み (src/catalog.ts の fold) が読む。
   * index を知らない計画の書き込みが、index の確定の後も通る。
   */
  indexAsObject?: boolean;
  /**
   * シャードが、書き込みとして頼るもの (Dep.write) も、読みの epoch と比べる (M24 の m24_red_write_epoch)。index を作った後も、index を
   * 知らない計画の書き込みが通り、index の項目のない行ができる。
   */
  writeComparesRead?: boolean;
  /**
   * 表定義の記録を適用している間、どの表の、どの要求も断り、適用の前に全部の表の intent を決着させる (段 3 の形。M24 の m24_red_apply_all)。
   * 関係のない表の記録を適用しているシャードが、取引の文を断る。
   */
  applyRefusesAll?: boolean;
  /**
   * 表定義の記録の適用が intent の決着を待っている間、その記録が変える表に頼る文を、待たせずに断る (M24 の m24_red_apply_touched)。
   * 失敗する DDL が、その表に触った取引を断る。
   */
  applyRefusesTouched?: boolean;
  /**
   * Meta が、行で失敗しない index の DDL (一意でない CREATE INDEX、DROP INDEX) の prepare に、表を fence として入れない (2026-11-17 までの
   * 形。M24c の m24c_red_fence)。その DDL は、表の書き込みの epoch を進めるのに、表の行ロックを待たずに確定し、行を書いた取引の次の
   * 書き込みと COMMIT が、古い計画として断られる。
   */
  indexDdlUnfenced?: boolean;
  /**
   * シャードが、fence の表に行ロックがあっても、待たずに prepare を適用する (段 3 の形。M24 の m24_lock_red_no_wait、
   * m24_retry_red_no_wait)。行を書いた取引の COMMIT が、DDL の後で、古い計画として断られる。
   */
  prepareIgnoresLocks?: boolean;
  /**
   * 書き込み禁止に当たった、ロックを持つ取引の文を断るときに、シャードが、その行のロックを取引に与えない (M24 の m24_retry_red_no_hold)。
   * やり直しの prepare が、取引の書き込みより先に適用され、取引は、また禁止に当たる。
   */
  noLockAtFence?: boolean;
  /**
   * シャードが、行ロックを与えるときに、書き込みとして頼る表の行にしか、書き込み禁止を確かめない (2026-11-17 までの形。M24c の
   * m24c_red_reads)。ロックを取る読み (BEGIN IMMEDIATE の主キーの読み) は、禁止の表でロックを得る。全シャードが prepare を適用した後に
   * 始めた取引が、続く書き込みで、DDL を取り消させる。
   */
  lockGateWritesOnly?: boolean;
  /**
   * シャードが、prepare の適用を待っている間も、その表の行ロックを持たない取引に、新しいロックを与える (2026-11-17 までの形。M24c の
   * m24c_red_window)。待っている間に来た取引がロックを持ち続けると、DDL は、DDL より前の取引が期限のうちに終わっても失敗する。行が、
   * もう prepare を適用したシャードにあれば、その取引は待ち、DDL は通る。
   */
  lockDuringDdlWait?: boolean;
  /**
   * prepare の適用を待っているシャードが、その表の行ロックを、このシャードに持つ取引にだけ、新しいロックを与える (要求の運ぶ
   * LockOwner.holds を見ない。M24c の m24c_red_holder_here)。別のシャードにロックを持つ取引の書き込みが、ロックを持たない取引と同じに
   * 断られる。行が 1 つのシャードにあれば起きない。
   */
  holdsOnlyHere?: boolean;
  /**
   * Meta が、取り消させる手 (wound) の abort と一緒に、やり直しの prepare を記録しない (2026-11-17 までの形。M24c の m24c_red_gap)。
   * やり直しは、進める側が、取り消しを知ってから記録する。取り消しを適用したシャードは、やり直しの prepare を見るまで、禁止も待ちもなく、
   * DDL の後ろで待っていた取引が、その間にロックを得る。
   */
  woundWithoutRestart?: boolean;
  // ---- 行ロックを失った取引の COMMIT (未解決の問題 59、64、M24d。docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 4) ----
  /**
   * COMMIT の書き込みが、開いている試みの書き込み禁止に当たったシャードが、断るときに、その行のロックを取引に与えない (M24d の
   * m24d_red_no_hold。HOLD_COMMIT を外す)。Worker が DDL を取り消させた後、そのシャードは、やり直しの prepare を、ロックがないので
   * すぐに適用し、やり直した COMMIT が、同じシャードで、また当たる。
   */
  commitNoHold?: boolean;
  /**
   * 書き込み禁止に当たった COMMIT の行のロックを、その書き込みを確かめる前に与える (M24d の m24d_red_unvalidated。VALIDATE_FIRST を外す)。
   * ロックが再起動で消えていた間に別の接続が書いた行のロックを、取引が持ち、Worker は DDL を取り消させてから、確かめの競合で失敗する。
   */
  commitGrantUnvalidated?: boolean;
  /**
   * 2PC の prepare が、どの出口でも、取引の行ロックを全部放し、中止の abort は intent を消すだけで、ロックを与え直さない (2026-11-18 までの
   * 形。M24d の m24d_red_release。KEEP_LOCKS を外す)。prepare を通した参加者の行は、中止の後、何にも守られず、待っていた DDL の prepare か
   * 別の接続の書き込みが先に通る。ロックを取って読んだだけの行 (intent のない行) は、prepare の後、何にも守られない (未解決の問題 64)。
   */
  prepareReleasesLocks?: boolean;
  /**
   * やり直しの prepare が、同じ取引の、中止と決まった前の試みの intent を、別の取引の intent として競合に数える (2026-11-18 までの形。
   * M24d の m24d_red_own_intent、M23k の m23k_red_own_intent。OWN_ABORTED を外す)。前の試みの abort より先に、やり直しの prepare が
   * 届くと、取引は `intent on` で失敗する。
   */
  ownAbortedIntentConflicts?: boolean;
  /**
   * 中止の abort が、取引が終わった (unlock か、確定の適用が届いた) 後でも、消す intent の行のロックを与え直す (KEEP_LOCKS の (2) の、
   * 取引が終わっていれば何も与えない、という条件を外す。M24d の clear)。前の試みの abort が、失敗した COMMIT の後の unlock より後に届くと、
   * 終わった取引のロックが、lease の期限まで残り、別の接続の書き込みを待たせる。
   */
  regrantAfterEnd?: boolean;
  /**
   * 2PC の参加者の断りが、どれも書き込み禁止でも、anchor が、自分の書き込みが禁止に当たるかを確かめない (anchor は最後に prepare するので、
   * 参加者が断ると、自分の prepare を飛ばす)。anchor のシャードも禁止に当たっていれば、ロックを与えないので、取り消しの後、やり直しの
   * prepare を先に適用し、やり直した COMMIT が、そこでもう一度当たる (M24d の参加者の prepare は、順に依らない。m24d_red_no_hold と同じ形)。
   */
  anchorSkipsHold?: boolean;
  /**
   * 表定義の変更の床を、シャードに 1 つだけ持つ (段 3 の形。M24 の m24_floor_red_global)。どの DDL の commit も、全部の表の、床より古い
   * 時刻の読み戻しと refresh と述語の検証を断る。
   */
  globalDdlFloor?: boolean;
  /**
   * 古い時刻の読みが、読む表だけでなく、その時刻より後に確定した全部の表の行を読み戻し、全部の表の床を見る (段 3 の形。M24 の
   * m24_floor_red_restore_all)。別の表の DDL の後で、古い時刻の読みが断られる。
   */
  restoreAllTables?: boolean;
  /**
   * 形を変えた表に床を置かない (M24 の m24_floor_red_no_floor)。ADD COLUMN の前の時刻の読みが、列の足りない行イメージを、新しい形の表に
   * 読み戻す。
   */
  noFloorOnChange?: boolean;
  /**
   * 形を変えた表の床を、変更ログにあるその表の確定の時刻の最大ではなく、commit を適用した時刻に置く (2026-11-17 までの形。M23j の
   * m23j_always_*)。答えは誤らないが、前の形の最後の確定から適用までの間の時刻の読みを、戻す行イメージが後の形のものだけでも、断る。
   */
  ddlFloorAtApply?: boolean;
  /**
   * 読みの時刻を進める確かめ (refresh) が、取引の読んだ表の epoch を比べない。読んだ表の DDL が確定した後でも、行の変更がなければ、
   * 取引は読みの時刻を進め、DDL の前の表と、DDL の後のほかの表を見る。
   */
  refreshIgnoresSchema?: boolean;
  /** 取引の変更の大きさを確定の前に検査しない。変更ログの 1 行が DO の行の上限を超え、確定後の適用が失敗する。 */
  noWriteSetLimit?: boolean;
  /** 複数シャードの autocommit の読みが、決着させた取引の c > T でも T を取り直さない (同上)。 */
  noRealtimeBump?: boolean;
  anchorNoAbsorb?: boolean;
  skipReadOnlyPrepare?: boolean;
  refreshNoBump?: boolean;
  predicateProtected?: boolean;
  ignoreIntentsInValidation?: boolean;
  readerTimeoutPass?: boolean;
  hlcNoCeiling?: boolean;
  rowwiseUndo?: boolean;
  pushAfterDecide?: boolean;
  /** m5b_red_p2: 移動済みグループの phase 2 を親で適用する。 */
  applyAfterMoved?: boolean;
  /** autocommit の高速経路を使わず、常に trigger で捕捉する。 */
  triggerCapture?: boolean;
  /** m5b_red_intents: pull で intent を運ばない。 */
  dropIntentsOnMove?: boolean;
  /** 子が T < m の読みを答える (m5b_red_s3 の子の undo に相当する)。 */
  servePastMove?: boolean;
  /**
   * シャードが所有を確かめない。親は fence 後も要求を受理し (__fenced の拒否を外す)、どのシャードも、自分のスナップショットの範囲表で
   * 自分のものでない行の要求を受理する (M21 の m21_red_owner_unchecked。段 2 で意味を広げた)。
   */
  ignoreFence?: boolean;
  /** 親が、移動を終えた範囲を含む全表の読みを受理する。古い範囲表の読み手が、子へ移った行を読み落とす。 */
  staleWideRead?: boolean;
  /** 範囲を受け取り終えるとき、渡した側の時計を受け取らない (2026-11 までの挙動。モデル m5b_red_range)。 */
  finishWithoutClock?: boolean;
  /**
   * 受け取り終えた範囲の床を見ない (2026-11-14 までの挙動。モデル m5b_red_emptied)。渡した側が移動の前に空にしたグループを、
   * 受け取った側が、移動より前の読みの時刻でも「行なし」と答える。
   */
  noRangeFloor?: boolean;
  // ---- 範囲の移動をまたぐ確かめ (docs/design-refresh-across-move.md の不変条件 C と D。モデル M23、M23b、M23g、M23h、M23i) ----
  /**
   * 範囲を渡したシャードが、渡した区間の確かめ (refresh、確定の検証、DROP の前の確かめ) を not owner で断らずに、自分の記録で答える
   * (m23_red_parent_alone、m23b_red_mid_alone)。範囲表の古い Worker が、いまの持ち主に尋ねないまま、読みの時刻を進めるか確定する。
   */
  parentAnswersMoved?: boolean;
  /**
   * 範囲を受け取ったシャードが、窓が受け持ち始めた時刻より前から始まっても、前の持ち主に尋ねない (m23_red_no_peer、m23i_red_no_ask)。
   * 移動の前に、前の持ち主で確定した書き込みを見落とす。
   */
  childAlone?: boolean;
  /** 同じことを、確定の検証 (commitLocal と prepare) でだけ行う (m23_red_prepare_alone)。refresh は尋ねる。 */
  prepareAlone?: boolean;
  /**
   * 範囲を受け取ったシャードが、自分の記録を、窓の下限からではなく、範囲の床から確かめる (m23_red_child_from_floor)。グループが届いた後、
   * 範囲を受け取り終える前に、自分で確定した書き込みを見落とす。
   */
  childFromFloor?: boolean;
  /**
   * 同じく、受け持ち始めた時刻 (グループの到着の m) から確かめる (m23_red_child_from_arrival、m23i_red_from_arrival)。pull に乗った
   * intent を、到着より小さい時刻で適用した確定を見落とす。その確定は、前の持ち主の記録にもない。
   */
  childFromArrival?: boolean;
  /** 尋ねられたシャードが、自分の記録だけで答え、さらに前の持ち主に尋ねない (m23b_red_stop_first)。2 つ前の持ち主での確定を見落とす。 */
  historyStopsAtFirst?: boolean;
  /**
   * シャードが、受け取りの記録を、受け取り中のもの (メモリの incoming) からだけ引く (m23b_red_forget、m23b_red_forget_one)。受け取り終えた
   * 範囲について、誰にも尋ねなくなる。
   */
  historyForgetsSource?: boolean;
  /**
   * 尋ねられたシャードが、自分の記録を、窓の下限からではなく、自分がその範囲を受け持ち始めた時刻から確かめる
   * (m23b_red_mid_from_arrival)。pull に乗った intent を、受け持ち始める前の時刻で適用した確定を見落とす。
   */
  historyFromArrival?: boolean;
  /**
   * 尋ねられたシャードが、受け取りの記録を、窓の上端より前のものに限らず、いちばん新しいものから選ぶ (m23b_live_red_cycle)。範囲が前の
   * 持ち主へ戻った後、2 つのシャードが互いに尋ね合って、終わらない。
   */
  historyNewestRecord?: boolean;
  /**
   * 同期区間の入口が、尋ねたときの受け取りの記録が、いまもいちばん新しい記録であることを確かめない (m23g_red_no_recheck、
   * m23g_red_no_recheck_validate、m23g_red_no_recheck_d)。尋ねてから入るまでの間に、範囲が別のシャードを回って戻ってくると、その間の
   * 確定は、自分の記録にも、尋ねた答えにもない。
   */
  enterSkipsRecordCheck?: boolean;
  // ---- 入口の尋ね直しと、文の期限 (docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」、モデル M23p) ----
  /**
   * 同期区間の入口が、受け取り中の範囲の、まだ届いていないグループに当たったら、尋ね直させずに `group not arrived` の競合で断る (2026-11-18
   * までの形。m23p_enter_today_read、m23p_enter_today_validate_d、m23p_reask_today。未解決の問題 65)。前の持ち主に尋ねている間に、範囲が出て
   * 行って戻り始めると、誰も書いていない行の読みと確定が、移動だけで失敗する。尋ねない入口 (lockedExec、execAuto) も、同じに断る。
   * 設計の文書の仮の名前は notArrivedConflicts である。
   */
  enterRefusesUnarrived?: boolean;
  /**
   * anchor の確定 (driveStep) と、DROP の前の確かめ (unchangedStep) が、入口に尋ね直しを求められたとき、グループの到着の待ちを通らずに、
   * すぐに尋ね直す (2026-11-18 までの形。M23p の NA = 2、m23p_enter_red_reask_at_once、m23p_reask_red_anchor)。戻る移動の受け取りの間、
   * 尋ね直しが続き、REASKS を、移動の数ではなく、受け取りの長さで使い切る。設計の文書の仮の名前は reaskWithoutArrive である。
   */
  reaskAtOnce?: boolean;
  /**
   * 尋ね直しの上限 (REASKS) を超えた要求を、移動の断り (`migrating`) ではなく、競合で断る (2026-11-18 までの形。M23p の OVER = 0、
   * m23p_reask_red_conflict)。競合は、Worker がやり直さないので、範囲が動き続ける間の文が、移動だけで失敗する。設計の文書の仮の名前は
   * reaskOverConflicts である。
   */
  reaskConflict?: boolean;
  /**
   * 要求が運ぶ文の期限の残り (StatementLeft) を読まない (2026-11-18 までの形。M23p の CUT = 0、m23p_wait_impl の endsByDeadline)。
   * 受け取り中の子は、文を MOVE_WAITS 回まで、受け取りの長さだけ待たせ、文は期限より長く掛かって答える。
   */
  noShardDeadline?: boolean;
  /**
   * 全表の範囲の claim を、受け取りの記録ごとに分けずに、claim に掛かるいちばん新しい記録の床だけで、尋ねるかどうかを決める
   * (m23h_red_newest_floor)。wideFloorOldest は、いちばん古い記録の床で決める (m23h_red_oldest_floor)。いまの Meta は、範囲を持つシャードを
   * 子にする移動を断るので (child-owns)、シャードが持つ区間は 1 つの受け取りの記録のもので、この形は起きない。
   */
  wideFloorNewest?: boolean;
  wideFloorOldest?: boolean;
  // ---- 範囲の移動をまたぐ読み (docs/design-refresh-across-move.md の不変条件 B。モデル M23c、M23d、M23g、M23h) ----
  // 前からある servePastMove (受け持ち始める前の時刻の読みと確かめに、自分の行と記録だけで答える。m23c_red_child_below)、noRangeFloor、
  // staleWideRead も、この不変条件のスイッチである。
  /**
   * 尋ねた側が、前の持ち主の答えに、自分の残した版を重ねない (m23c_red_no_merge、m23c_red_prev_above)。pull に乗った intent を、受け持ち
   * 始める前の時刻で適用した確定と、グループが届いた後、範囲の床より前の確定を落とす。
   */
  historyNoOverlay?: boolean;
  /**
   * 残した版を、変更ログとは別に残さず、重ねる版を変更ログから取る (M23d の m23d_red_log_only。2 回目の実装の枝の 1 回目の形)。変更ログは
   * 確定の時刻で世代を分けるので、受け持ち始める前の時刻の版は、読みの時刻より先に切り詰められる。
   */
  keptLogOnly?: boolean;
  /** 残した版を、logLowWater がその版の確定の時刻以上になったところで消す (M23d の m23d_red_keep_until_c)。 */
  keptUntilC?: boolean;
  /** ack で、渡した行を残さずに消す (foundation-4 までの ack。M23c の m23c_red_no_retain)。前の持ち主は、尋ねられても T の行を答えられない。 */
  dropHandedRows?: boolean;
  /**
   * 渡したシャードが、範囲表の古い Worker の、手放した時刻より前の T の読みに、not owner で断らずに、渡した行で答える (m23c_red_no_epoch)。
   * いまの持ち主の残した版と intent の扱いを落とす。
   */
  historyForWorker?: boolean;
  /**
   * 前の持ち主が、受け持った期間に限らず、変更ログの全部の確定で、渡した行を T まで戻す (M23g の m23g_red_no_window)。範囲が戻った後の
   * 期間の確定の before-image を、前の期間の行として答える。
   */
  historyAllPeriods?: boolean;
  /**
   * 前の持ち主が、T にその区間を持っていた部分にも、残した版を重ねる (M23g の m23g_red_held_overlaid)。残した版は、時刻を持たない土台に
   * 勝つので、土台にある新しい確定を隠す。
   */
  heldOverlaid?: boolean;
  /**
   * 全表の読みが、claim の外の行も答える (M23h の m23h_red_ignore_claim)。読み手の範囲表のほうが新しいときの、子へ渡す行と、送り出して
   * ack を待つ行と、変更ログの before-image で戻った、渡した行である。
   */
  wideReadIgnoresClaim?: boolean;
  /** 受け取り中の子が、全表の読みの claim が受け取り中の範囲に掛かっても、受け取り終えるのを待たずに答える (M23h の m23h_red_no_wait)。 */
  wideReadNoWait?: boolean;
  // ---- 残した行イメージと表定義の変更 (docs/design-refresh-across-move.md の不変条件 E。モデル M23j、M23j2) ----
  // 前からある noFloorOnChange (形を変えた表に床を置かない。m23j_red_no_floor) と ddlFloorAtApply (床を、適用した時刻に置く。
  // m23j_always_rename) も、この不変条件のスイッチである。
  /**
   * 表定義の変更の commit を、渡した行 (__handed) と残した版 (__kept) に当てない (M23j の m23j_red_no_reshape_*、m23j_addcol_no_reshape)。
   * RENAME TO の後の名前の古い読みが、前の名前のままのイメージを見つけず、作り直した表の古い読みに、消した表の行が出てくる。ADD COLUMN では、
   * 答えは変わらず、列の足りないイメージが表に入る (行イメージの検査が見つける)。
   */
  keptOldShape?: boolean;
  /**
   * 前の持ち主への尋ね (history と historyRead) が、尋ねた側の計画の頼る表の epoch を比べず、自分が古くても表定義の記録を適用しない
   * (M23j の m23j_red_no_chain_epoch)。commit を適用していない前の持ち主が、前の名前か、消した表の行で答える。
   */
  historyIgnoresSchema?: boolean;
  /**
   * 前の持ち主が、渡した行を自分の変更ログで T まで戻すときに、自分の床を見ない (M23j2 の m23j2_red_former_skips_floor)。表定義の変更の
   * 前の形の before-image を、後の形の計画の読みに戻す。床を見るのは、行を T まで戻すシャードである。
   */
  formerSkipsFloor?: boolean;
  /**
   * 渡した行か残した版を持つシャードが、その表の形を変える commit を適用するときに、その表の床を、適用した時刻に置く (不変条件 E を入れる
   * 前の守り。foundation-4 の ccc1c85。M23j2 の m23j2_mixed_*)。答えは誤らないが、そのシャードの、その表の、適用より前の時刻の読みと
   * 確かめを全部断る。イメージを使わない読みも、T を進める確かめも断られ、何も読んでいない取引の文が、T を進めずに `read too old` で
   * 失敗する (生成器 7)。
   */
  floorOnRetained?: boolean;
  /**
   * prepare を適用したシャードが、fence の表への書き込みを断らない (M21 の m21_red_no_fence、_trial_no_fence、_drop_no_fence)。
   */
  ignoreTableLock?: boolean;
  /** index を公開する commit を適用するとき、その commit が運ぶ時刻まで時計を進めない (M21 の m21_clock_red_no_clock)。 */
  publishWithoutClock?: boolean;
  /** 検証で F の代わりに T を使う。 */
  validateFromT?: boolean;
  /** 検証の代わりにロックの保持だけを信じる。ロックを失っても検出できない。 */
  trustLocks?: boolean;
  /**
   * 行ロックの期限を、シャードごとに持つ (2026-11-17 までの形。M25 の m25_red_per_shard)。ロックを取る文を実行したシャードだけが、
   * 自分の時計で、その取引のロックを TTL だけ延ばす。要求と renew が運ぶ lease は見ない。取引がシャード A で働き続ける間に、シャード B の
   * ロックが切れる。
   */
  perShardLockTtl?: boolean;
  /**
   * ロックを取る文を受けたシャードが、要求の lease ではなく、自分の時計で lease の長さだけ延ばす (M25 の m25_red_local_lease)。文を受けた
   * シャードのロックだけが、ほかのシャードのロックより長く残る。
   */
  localLockLease?: boolean;
  /**
   * シャードが、受けたことのある版の lease でも延ばす (M25 の m25_red_no_epoch)。延長の要求が届き直すたびに、ロックが延び、取り消した
   * 取引のロックが残り続ける。
   */
  leaseIgnoresEpoch?: boolean;
  /**
   * 範囲の移動が、行ロックを運ばない (2026-11-18 までの形。M23e の m23e_red_no_carry)。ロックは親に残り、ack で消える。行のないロックの
   * グループも列挙しない。新しい持ち主にロックがないので、別の接続の書き込みは、範囲の動いた置き場所でだけ待たずに書く。
   */
  locksStayOnMove?: boolean;
  /**
   * 範囲の移動が行ロックを運ばず、親が転送した延長が届いたときに、新しい持ち主がロックを与え直す (M23e の m23e_red_regrant)。延長が
   * 届くまでの間に別の接続が書け、取引は、読んだ後に書かれた行のロックを持つ。
   */
  relockOnRenew?: boolean;
  /** 運んだロックを受け取った側が、取引の lease ではなく、受け取った時刻から新しい期限を与える (M23e の m23e_red_fresh_lease)。 */
  freshCarriedLease?: boolean;
  /** ロックを運んだ親が、延長を運んだ先へ転送しない (M23e の m23e_red_no_forward_renew)。運んだロックは、取引が働いている間に切れる。 */
  renewNotForwarded?: boolean;
  /** ロックを運んだ親が、unlock を運んだ先へ転送しない (M23e の m23e_red_no_forward_unlock)。終わった取引のロックが、lease の期限まで残る。 */
  unlockNotForwarded?: boolean;
  /**
   * 受け取る側が、ロックより先に届いた転送 (延長と unlock) を覚えない (M23e の m23e_red_no_early)。pull の応答が飛んでいる間に ROLLBACK した
   * 取引のロックが、後から届いて入る。
   */
  noEarlyUnlock?: boolean;
  /**
   * ロックを運んだ親が、運んだ先の記録をメモリにだけ持つ (M23e の m23e_red_memory_record。持ち主の判断 8 の案 A)。親が再起動すると、
   * 延長と unlock を転送しなくなる。
   */
  carriedInMemory?: boolean;
  /**
   * 確定の適用 (finalize) と 1 シャードの確定が、取引のロックを運んだ記録の先へ、終わりを転送しない (2026-11-24 までの形。M23r の
   * m23r_red_today、問題 69)。確定した取引の、ロックを取って読んだだけの行のロックが、運んだ先に lease の期限まで残る。
   */
  finalizeEndNotForwarded?: boolean;
  /**
   * 確定の適用が、終わりの転送の失敗を見ず、運んだ記録を、送る前に消す (持ち主の判断 9 の案 A。M23r の m23r_red_best_effort)。転送が
   * 1 つ失われると、anchor が finalize を送り直しても、もう転送されない。
   */
  finalizeForwardUnchecked?: boolean;
  /**
   * 中止の abort を、取引の終わりとして扱う (M23r の m23r_red_abort_ends)。取引のロックを全部放し、運んだ先へも終わりを転送する。
   * やり直す取引が、ロックを取って読んだ行のロックを失う (M24d の KEEP_LOCKS)。
   */
  abortEndsTxn?: boolean;
  /**
   * 終わり (unlock) を受けたシャードが、その取引の intent から、行ロックの持ち主を消さない (2026-11-24 までの形。M23r の
   * m23rw_red_restart、m23rw_red_fwd_only、問題 75 と 76)。終わりの覚えはメモリだけになり、再起動の後と、intent が動いた先で、遅れた
   * abort が、終わった取引にロックを与え直す。
   */
  endKeepsIntentOwner?: boolean;
  /**
   * 終わり (unlock) を、運んだ intent の記録の先へ転送しない (M23r の m23rw_red_strip_only)。abort が先に届いて、運んだ先で与え直した
   * ロックを、放すものがない。
   */
  endNotForwardedToIntents?: boolean;
  /**
   * 受け取る側が、先に届いた延長を、親の記録で運んだロックが生きていたかに依らずに覚え、親は、記録の lease を、生きているかを見ずに
   * 延ばす (2026-11-18 までの形。M23n の m23n_slow_today)。pull の応答が飛んでいる間に lease が切れ、その後の文の延長が転送されると、
   * 届いた期限の過ぎたロックが生き返り、別の接続の書き込みが、分割した置き場所でだけ待つ。
   */
  earlyRenewUngated?: boolean;
  /**
   * 親が、延長の転送で延ばした記録の lease を、保存 (sync) を待たずに転送する。転送の後、保存の前に親が再起動すると、記録の lease は前の
   * 期限に戻り、その期限の後の延長に生きていた印が付かず、子は、pull の応答が飛んでいる間の、生きているロックの延長を覚えない。
   */
  forwardBeforeStored?: boolean;
  /**
   * 転送として届いた延長と unlock を、届いた移動より後の移動の記録に限らず、全部の記録へ転送する (M23n の規則 1 を外す。m23n_red_no_order)。
   * 範囲の一部だけが前の持ち主へ戻ると、2 つのシャードが互いへ運んだ記録を持ち、延長が 2 つのシャードの間を回り続ける。
   */
  forwardToAllRecords?: boolean;
  /**
   * ロックが、前に運び出したシャードへ戻ってきても、前の移動の記録を消さない (M23n の規則 2 を外す。m23n_red_keep_record)。ロックを全部
   * 持つシャードが、届いた延長と unlock を、ロックのない前の宛先へ転送する (1 往復の無駄。安全は破れない)。
   */
  keepReturnedRecords?: boolean;
  /**
   * 範囲の移動が、行がなく生きている行ロックだけがあるグループを列挙しない (M23n の規則 3 を外す。m23n_red_no_lock_only_insert、
   * m23n_red_no_lock_only_read)。まだ確定していない INSERT と、ない行のロック読みのロックが親に取り残され、別の接続の書き込みは、動いた
   * 置き場所でだけ待たない。
   */
  skipLockOnlyGroups?: boolean;
  // ---- 分け直された、ロックを取って読んだ範囲の確かめ (docs/design-refresh-across-move.md の「不変条件 F の残り」の「Worker の側の
  // 規則 (M23o)」の 4、M23o の CHECK。決めた形は、窓 (since, いま] を確かめ、受け持ち始める前の部分を前の持ち主に尋ね、運ばれたロックは
  // 求めも信じもしない。kernel.ts の windowsOf と checkAsks) ----
  /**
   * 確定の検証で、窓の行の生きているロックを、確かめる取引が持っていれば、その行の窓のうち、受け持ち始める前の部分を前の持ち主に尋ねない
   * (M23o の m23o_red_trust_lock。運ばれたロックを信じる)。lease が切れた後に別の接続が前の持ち主で書き、取引が読み直してロックを取り直すと、
   * 取り直したロックが運ばれ、新しい持ち主は、最初の読みの後の書き込みを見落とす。
   */
  trustCarriedLock?: boolean;
  /**
   * 確定の検証で、受け持ち始める前から始まる、行ロックを取った窓 (since のある行の書き込みと、主キーの範囲) の行に、確かめる取引の生きて
   * いるロックを求め、なければ断る (M23o の m23o_red_need_lock。前の持ち主にも尋ねる)。放っておかれて lease の切れた取引は、誰も書いて
   * いなくても、範囲の動いた置き場所でだけ断られる。
   */
  requireCarriedLock?: boolean;
  /** anchor が、committed の記録の確定 (sync) を待たずに phase 2 と応答を送る (モデル m3_red)。 */
  phase2BeforeSync?: boolean;
  /** 変更ログの世代を DROP しても logLowWater を上げない。消した commit は、再起動の後の検証から見えなくなる (モデル m8_red_drop)。 */
  dropNoLowWater?: boolean;
  /** anchor の取引記録の GC が、全参加者への phase 2 を終えていない committed の記録も消す (モデル m10_red_gc_undone)。 */
  gcUndone?: boolean;
  /** 分析への flush が、未解決の intent の prepare_ts で flush 時刻を抑えない (resolved ts を使わない。モデル m6_red_resolved)。 */
  flushPastIntents?: boolean;
  /** BEGIN IMMEDIATE のロック読みを、F ではなく T の snapshot で読む。範囲の since は F のまま (モデル m9_red_imm_read_t)。 */
  lockedReadAtT?: boolean;
  /** 悲観の DML とロック読みを、F を発行せずに取引の T で実行し、since も T にする (モデル m9_red_f_is_t。守りの 1 つ目)。 */
  dmlAtT?: boolean;
  /** 悲観の DML とロック読みが、要求の T と因果トークンまで時計を進めない (モデル m9_red_f_is_t。守りの 2 つ目)。 */
  dmlSkipsClock?: boolean;
  /** wound が、prepare 済みの取引の intent も奪って捨てる (モデル m9_red_wound_prepared)。 */
  woundPrepared?: boolean;
  /** prepare が、書く行の他の取引のロックを待つ (モデル m9_red_prepare_waits)。 */
  prepareWaits?: boolean;
  /**
   * シャードの書き込みの守り (kernel.ts の claimed) を外す。シャードは、文が捕捉した変更の行を、持ち主かどうかも、文が宣言した
   * 範囲に入るかどうかも確かめずに受け入れる (2026-11-14 までの挙動)。古い範囲表で計画した複数行の INSERT が、分割で生まれた
   * 2 つのシャードの両方に全部の行を入れる (未解決の問題 35)。
   */
  ignoreWriteClaim?: boolean;
  /**
   * 結果を返す文を型つきの読みに包むとき、`LIMIT -1 OFFSET 0` の囲いを外す (docs/design-values.md の「シャードからの読み」)。
   * SQLite は包んだ文を外の文へ展開し、要素の式が列を参照するたびに、`random()` やサブクエリを評価し直す。typeof と値が別の評価から
   * 来るので、型と値が食い違う (`i` の印に文字列が続いて読めないか、整数が TEXT になる)。
   */
  unfencedRead?: boolean;
}

export class ConflictError extends Error {
  readonly retryable = true;
  constructor(reason: string) {
    super(`conflict: ${reason}`);
    this.name = "ConflictError";
  }
}
export class ReadTooOld extends Error {
  readonly retryable = true;
  constructor(reason: string) {
    super(`read too old: ${reason}`);
    this.name = "ReadTooOld";
  }
}
/**
 * Worker と DO、DO と DO の間の要求の形式の版。
 * Cloudflare はデプロイ後も最大 300 秒、active な DO で旧コードを動かすので、新旧のコードが同時に話す。
 * 互換でない変更をするときだけ上げる。シャードは [MIN_PROTOCOL_VERSION, PROTOCOL_VERSION] を受け付け、
 * 新しすぎる要求は「更新中」として再試行させる。版を上げるデプロイでは、先に両方の版を読めるコードを出し、
 * 全 DO が入れ替わってから新しい版で送り始める (2 段階のデプロイ)。
 * 永続データの形式の変更は、この版ではなく保存の形式の版 (STORAGE_FORMAT) で扱う (docs/storage-format.md)。
 */
// 版 2 (2026-11-13): 値の表現を変えた (整数の値の REAL の印 `{ real }`、INTEGER と REAL の束縛。src/value.ts)。版 1 の要求の数は
// 意味が違うので、受け付けない。値の表現を変えたのに版を上げ忘れていた (Codex の指摘 C5)。test/protocol.test.ts が、
// 値の表現の見本の指紋を版ごとに持ち、表現が変わったのに版が同じなら落ちる。
// 版 3 (2026-11-14): 配置を token の区間にした (docs/design-subslots.md の段 1)。範囲の単位が slot の番号 (4,096 個) から token に
// なり、span の slots を claim (token の区間の組) に替え、pull、ack、finalize、abort がグループの名前ではなく piece を運ぶ。
// 版 2 の要求は、範囲の数の意味も、移動の要求の形も違うので、受け付けない。
// 版 4 (2026-11-14): 行イメージを、列名つきの object から、表定義の列の順のタプルにした (docs/design-values.md の段 2)。
// Change の before と after、PiecePayload の rows、取引が溜める変更の形が変わる。版 3 の要求の行イメージは読めないので、受け付けない。
// 版 5 (2026-11-14): 値を、JS の型が格納の型である形にした (docs/design-values.md の段 3)。INTEGER は bigint、REAL は number で、
// 整数の値の REAL の印 `{ real }` はなくなった。ExecReq に結果の列名 (columns) を足し、シャードは読みを型つきの読みに包んで、
// 型のある値を返す。利用者の RETURNING は Worker が要素の式に書き換えて送る。版 4 の要求の数は意味が違うので、受け付けない。
// 版 6 (2026-11-15): 要求が、Worker のスナップショットの epoch と表定義の epoch を運ぶ (docs/design-catalog-epoch.md の段 2)。
// ExecReq、PrepareReq、CommitReq に epoch を足し、schema の数を DdlEntry.version から表定義の epoch に替えた。syncSchema は
// { schema } を受け、beginIncoming、fence、PiecePayload の schema も表定義の epoch である。版 5 の要求の schema は意味が違うので、
// 受け付けない。
// 版 7 (2026-11-16): 書き込みの応答 (ExecRes) が、文が入れた行 (inserted) を運ぶ。Worker は、文の結果の lastInsertRowid を、これだけから
// 決める (src/client/db.ts の lastInsertRowid)。版 6 のシャードは inserted を返さないので、新しい Worker と話すと、行を入れた文の
// lastInsertRowid が null になる。新旧が混ざらないように、版 6 の要求は受け付けない。
// 版 8 (2026-11-16): 表定義の変更を 2 相にした (docs/design-catalog-epoch.md の段 3)。シャードは Meta の列の prepare、commit、abort を
// 適用し、新しい入口 prepared で prepare を適用したかと試した結果を答える。分割の枠の版 (startSplit の答え) は、表定義の epoch だけになった。
// 版 7 のシャードは prepare の記録を適用できず、版 7 の Worker は Meta の古い入口 (applyDdl) を呼ぶので、版 7 の要求は受け付けない。
// 版 9 (2026-11-16): 範囲の移動を Meta の列の move-start と move-end で進める (docs/design-catalog-epoch.md の段 4)。beginIncoming と
// fence の入口がなくなり、子が自分で移動を進める (drain は move-start の epoch を受け、移動を終えるまで進める)。子から親への
// listGroups、pull、finishMove は move-start の epoch を運ぶ。Piece は移動の epoch を運ぶ。版 8 のシャードは move-start から
// 受け取りを始めず、版 8 の Autoscaler は分割の枠を取るので、版 8 の要求は受け付けない。
// 版 10 (2026-11-17): 要求が、表定義全体の epoch (schema) の代わりに、頼るものごとの epoch (deps) を運ぶ (docs/design-catalog-epoch.md の
// 「表ごとの epoch」)。ExecReq、PrepareReq、CommitReq の参加者と、refresh が deps を運び、遷移の仕事の要求 (index の作成の行の走査、
// unchanged) は atLeast を運ぶ。syncSchema は { atLeast } を受ける。表定義の epoch は commit の記録でだけ進む。版 9 の要求の schema は、新しいシャードが
// 比べるものを運ばないので、受け付けない。
// 同じ版で、行ロックの寿命を取引のものにした (docs/design-lock-lease.md)。悲観の取引の要求が lease (版と残り) を運び、新しい入口 renew が
// 取引の lease を延ばす。ロックを取る要求は、取引が行ロックを持つ表 (holds) も運ぶ。
// 版 11 (2026-11-17): 移動の要求と応答が、その移動より後に届くときの規則を入れた (docs/design-move-messages.md、計画書の不変条件 15)。
// listGroups、pull、finishMove の epoch は省けない。pull の応答は、piece の配列から PullRes になり、親が渡し終えた移動には「渡し終えた」と
// 時刻を答える。finishIncoming は、区間ではなく epoch で受け取りを名指しする。版 10 の子は「渡し終えた」の答えを読めず、版 10 の親は
// 終わった移動の pull に渡し直すので、版 10 の要求は受け付けない。
// 版 12 (2026-11-17): 範囲の移動をまたぐ読みと確かめに、いまの持ち主が前の持ち主に尋ねて答える (docs/design-refresh-across-move.md の
// 不変条件 B、C、D)。refresh が要求した側の epoch を運ぶ。新しい入口が 2 つある。history で、範囲を受け取ったシャードが渡した側に、確かめの
// 窓の前の部分を尋ね、historyRead で、受け持ち始める前の時刻の行を尋ねる。版 11 のシャードは、どちらにも答えられず、移動の前の時刻の
// 読みと確かめを断るだけなので、版 11 の要求は受け付けない。
// 版 14 (2026-11-18): 範囲の移動が行ロックを運ぶ (docs/design-refresh-across-move.md の不変条件 F、モデル M23e)。pull の応答の piece が、
// 生きている行ロック (locks) を、取引の lease の版と期限と一緒に運ぶ。ロックを運んだ親は、延長 (renew) と unlock を、運んだ先へ転送する
// (via)。版 12 の親はロックを運ばず、版 12 の子は運ばれたロックを入れないので、版 12 の要求は受け付けない。版 13 は飛ばした (同じ日に
// ほかの切れも版を上げるので、合わせるときに数え直す)。
// 版 17 (2026-11-18): 延長の転送が、送ったシャードの保存した記録で、運んだロックの lease がまだ生きていたことを運ぶ (Forwarded.live。
// docs/design-refresh-across-move.md の「不変条件 F の残り」、モデル M23n の m23n_slow_live)。受け取る側は、印のある延長だけを、ロックより
// 先に届いた延長として覚える。版 14 の親は印を付けないので、版 17 の子は、その親の延長を覚えず、応答が飛んでいる間に延ばしたロックが、
// 最初の lease で切れる。版 14 の子は印を見ないので、切れたロックを生き返らせる。版 14 の要求は受け付けない。版 15 と 16 は、同じ日に
// ほかの切れが使う (合わせるときに数え直す)。
// 版 18 (2026-11-18): 確定の要求 (commit、commitLocal、prepare) が、悲観の取引の行ロックの持ち主 (lock) と、同じ取引の中止と決まった前の
// 試みの ID (aborted) を運ぶ (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 4、モデル M24d)。pull が運ぶ intent は、
// 取引の行ロックの持ち主の列 (lock。保存の形式の版 10) を持つ。版 17 の Worker の COMMIT は持ち主を運ばないので、版 18 のシャードは、
// 書き込み禁止に当たった COMMIT にロックを与えず、中止の abort もロックに戻さない。版 17 の親は intent の持ち主を運ばない。版 17 の
// 要求は受け付けない。
// 版 20 (2026-11-18): 文の要求 (exec、execAuto)、確定の要求 (commit、commitLocal、prepare) と確かめ (refresh) が、文の期限までの残り (left。
// StatementLeft) を運ぶ (docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」の 2、モデル M23p)。シャードは、期限が来たら
// 範囲の移動の待ちを終えて `migrating` で断る。版 18 のシャードは残りを読まず、受け取り中の子が文を期限より長く待たせる。版 18 の Worker は残りを
// 運ばない。版 19 は、同じ日にほかの切れが使う (合わせるときに数え直す)。版 18 の要求は受け付けない。
// 版 21 (2026-11-24): 確定の鍵と、取引の home (docs/design-refresh-across-move.md の 66、モデル M23q の案 A)。確定の要求の txn は
// 「取引の ID # 続きの指紋 # 試みの回数」で、commitLocal も、この鍵を運ぶ。commit の anchor は取引の home で、参加者でないときは、
// 書き込みも範囲もない参加者として載る。確定の要求は recorded (送り直せる取引) と stepped (記録をたどって来た) を、断りの答えは recorded
// (home が中止を記録した。retry か final) と known を運び、status は T を受けて、記録した中止の理由を答える。版 20 の anchor は、記録した
// 移動の中止に `aborted` と答え、版 20 の commitLocal は記録を見ないので、混ぜると、送り直しが確定した取引に失敗を答える。受け付けない。
export const PROTOCOL_VERSION = 21;
export const MIN_PROTOCOL_VERSION = 21;

export class VersionSkew extends Error {
  readonly retryable = true;
  constructor(detail: string) {
    super(`upgrading: ${detail}`);
    this.name = "VersionSkew";
  }
}

/** 版のない要求は版 1 とみなす。current は版を上げる訓練のときだけ上書きする。 */
export function checkProtocol(v: number | undefined, current = PROTOCOL_VERSION, min = MIN_PROTOCOL_VERSION): void {
  const got = v ?? 1;
  if (got > current) throw new VersionSkew(`request protocol ${got} is newer than this shard (${current})`);
  if (got < min) throw new VersionSkew(`request protocol ${got} is older than ${min}`);
}

export class NotOwner extends Error {
  readonly retryable = true;
  constructor(readonly to: string) {
    super(`not owner: ${to}`);
    this.name = "NotOwner";
  }
}
/**
 * 表定義の変更が、この表への書き込みを止めている。変更が終われば (公開されるか、取り消されれば) 書ける。
 * 何も書かずに断るので、競合と同じくやり直せる。Worker は表定義が変わるのを待ってやり直し、待ち切れなければ、この誤りを利用者へ返す。
 */
export class TableLocked extends ConflictError {
  /** 禁止に当たった書き込みの行。シャードの中でだけ使う (RPC を越えると落ちる)。 */
  rows: Pick<Change, "table" | "pk">[] = [];
  /**
   * epoch は、禁止を掛けている遷移の prepare の epoch。held は、断るときに、その行のロックを取引に与えた印である (M24 の HOLD。
   * 要求が、取引がその表の行ロックを持つと運んだとき)。
   */
  constructor(readonly table: string, readonly by: string, readonly epoch: number, held = false) {
    super(`locked: table ${table} is being changed by a schema change (${by}) of epoch ${epoch}${held ? ", which now waits for this transaction's row locks" : ""}; retry when it has finished`);
    this.name = "TableLocked";
  }
}
/** TableLocked の誤りか。DO の間ではクラスが落ちるので、メッセージで見分ける。 */
/**
 * 範囲の移動による拒否か (シャードの NotOwner)。表定義が古いという拒否 (`not owner: stale schema`) は含めない。範囲表を取り直して
 * 計画し直せば通り得るのは、こちらだけである。
 */
export const isRouteRefusal = (e: unknown): boolean => {
  const m = (e as Error)?.message ?? "";
  return /^not owner: /.test(m) && !/^not owner: stale schema/.test(m);
};
/** 受け取り中のシャードの断りと、期限の断り (`migrating:`)。 */
export const isMigrating = (e: unknown): boolean => /(^|: )migrating:/.test((e as Error)?.message ?? "");
/**
 * 移動の前の窓を前の持ち主に尋ねている間に、前の持ち主が再起動したか、尋ねの要求が届かなかった (src/shard/kernel.ts の askFailed が、
 * `a former owner could not answer the rows before a move: ...` で返す)。尋ねは、前の持ち主の保存した記録の読みで、何度尋ねても同じ答えになる。
 * 断られた要求は、何も適用していない (読み、確かめ、確定の検証のどれも、尋ねの答えを待ってから決める)。だから、新しい範囲表のない断りと
 * 同じく、待ってから、文の期限のうちにやり直す (M23m)。ほかの理由の尋ねの失敗 (尋ね方の誤り) は、やり直しても同じなので、そのまま返す。
 */
export const isAskInterrupted = (e: unknown): boolean =>
  /a former owner could not answer the rows before a move: .*(fenced instance|rpc dropped|restarted|reset|connection lost)/i.test((e as Error)?.message ?? "");
/**
 * 確定の断りの理由 reason は、同じ続きの次の試みが続いてよいものか (docs/design-refresh-across-move.md の 66、M23q の REC_MOVED)。範囲の
 * 移動による断り (`not owner`、`migrating`、前の持ち主への尋ねの中断) と、書き込み禁止の断り (`locked: table`。Worker が DDL を取り消させて
 * やり直す) である。Worker は、こういう断りを利用者に返さず、期限のうちはやり直し、期限の後は SQLITE_BUSY にする (Txn.commit)。home は、
 * こういう理由の中止の記録の鍵に、やり直せる断りを答える。Worker と home が同じ規則で分けるように、ここに置く。
 */
export const isRetryableCommitRefusal = (reason: string): boolean => {
  const e = new Error(reason);
  return isRouteRefusal(e) || isMigrating(e) || isAskInterrupted(e) || isTableLocked(e);
};
export const isTableLocked = (e: unknown): boolean => /(^|: )locked: table /.test((e as Error)?.message ?? "");
/** TableLocked の誤りが運ぶ、書き込み禁止の表、禁止を掛けている遷移の epoch、ロックを与えた印。TableLocked でなければ null。 */
export function tableLockOf(e: unknown): { table: string; epoch: number; held: boolean } | null {
  const m = /(?:^|: )locked: table (.*) is being changed by a schema change \(.*\) of epoch (\d+)(, which now waits for this transaction's row locks)?; retry when it has finished/.exec((e as Error)?.message ?? "");
  return m ? { table: m[1]!, epoch: Number(m[2]), held: m[3] !== undefined } : null;
}
/**
 * シャードの書き込みの守りが、書き込みを断った (src/shard/kernel.ts の claimed)。文が捕捉した変更の行か、取引が確定のときに渡した
 * 変更の行が、このシャードの持ち物でないか、文が宣言した範囲の外にある。何も書かずに断る。
 *
 * 範囲表が古いのではなく、要求の作り方 (Worker の計画か振り分け) の誤りである。範囲表を取り直して同じ計画を送り直しても、
 * 同じ行を書くので、また断られる。だから、やり直してよい誤り (retryable の印、`conflict:`、`not owner:` などの接頭辞) にはしない。
 * 経路の拒否 (NotOwner) と同じに扱うと、Worker は範囲表を取り直して同じ計画を送り直し、送り直した先で同じ行を書く
 * (未解決の問題 35 は、その送り直しで行を 2 つのシャードに入れた)。
 * DO の間ではクラスが落ちるので、Worker はメッセージの接頭辞 `write outside claim: ` で見分ける (isWriteOutsideClaim)。
 */
export class WriteOutsideClaim extends Error {
  constructor(detail: string) {
    super(`write outside claim: ${detail}`);
    this.name = "WriteOutsideClaim";
  }
}
/** WriteOutsideClaim の誤りか。Worker が包み直した誤り (`conflict: write outside claim: ...`) も見分ける。 */
export const isWriteOutsideClaim = (e: unknown): boolean => /(^|: )write outside claim: /.test((e as Error)?.message ?? "");
/**
 * 範囲の移動の途中として断る (新しい範囲表を運ばない断り)。Worker は、文の期限のうちは少し待ってからやり直し、期限の後の断りを SQLITE_BUSY に
 * する。理由は、全表の読みが受け取り中の範囲に掛かったこと (既定)、尋ね直しの上限 (REASKS) を超えたこと、要求の期限 (StatementLeft) が来た
 * ことである。
 */
export class Migrating extends Error {
  readonly retryable = true;
  constructor(reason = "a whole-table read must wait for the move to finish") {
    super(`migrating: ${reason}`);
    this.name = "Migrating";
  }
}
/**
 * 1 つの取引が 1 シャードに書ける変更の合計 (変更前と変更後の行を JSON にした大きさ)。
 * 変更ログは 1 commit を 1 行に入れるので、DO の行の上限 (2 MB) に収まる必要がある。
 * 確定した後の適用で初めて上限に当たると、その取引は永久に適用できない。必ず確定の前に拒否する。
 */
export const MAX_WRITE_SET_BYTES = 1_000_000;

/** 文字列を UTF-8 にしたときのバイト数。DO の上限はバイトで決まるので、文字数 (UTF-16 の単位数) では測れない。 */
export function utf8Length(s: string): number {
  let n = 0;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c < 0x80) n += 1;
    else if (c < 0x800) n += 2;
    else if (c >= 0xd800 && c < 0xdc00) {
      // サロゲートの対は 4 バイトになる。
      n += 4;
      i++;
    } else n += 3;
  }
  return n;
}

/**
 * Durable Object に保存しているデータの形式の版 (docs/storage-format.md)。内部の表の形や意味を、互換でない形で変えるときに上げる。
 * 新しいコードが書いた DO を古いコードが開くと、黙って壊すおそれがある。版が新しすぎれば起動を拒否する。
 * 上げるときは、古い版から 1 つずつ進める移行を STORAGE_MIGRATIONS に足し、古い版の材料を test/fixtures/storage/ に残す。
 *
 * 版 2 (2026-11-14): 行イメージをタプルにし、捕捉を共有の __cap(seq, tbl, old, new) にした (docs/design-values.md の段 2)。
 * __intents.change と __log_g*.blob の行イメージ、Meta の __ddl が記録する捕捉の trigger の文、__cap の形が変わる。
 * 最初の公開の前なので、版 1 からの移行は書かない (持ち主の決定、2026-11-14)。版 1 のデータは、移行がないと言って起動を拒否する。
 *
 * 版 3 (2026-11-15): Meta の __ddl と __routing を、epoch の列 __epoch(epoch, rec) の 1 表にした (docs/design-catalog-epoch.md の段 1)。
 * __meta の shadow は、版ではなく epoch を持つ。シャードの形式は変わらない。版 2 からの移行は書かない。版 2 の Meta を開くと、
 * 新しいコードは空の列を読み、表定義をなくしたように見えるので、移行がないと言って起動を拒否する。
 *
 * 版 4 (2026-11-15): シャードの __ddl(version, entry) を、Meta の epoch の列の写し __epoch(epoch, rec) にした
 * (docs/design-catalog-epoch.md の段 2)。シャードは表定義と範囲表を、この写しを畳んで作る。Meta の表は変わらないが、版の数は
 * Meta とシャードで 1 つなので、版 3 の Meta も開かない。版 3 からの移行は書かない。版 3 のシャードを開くと、新しいコードは空の写しを
 * 読み、表定義をなくしたように見えるので、移行がないと言って起動を拒否する。
 *
 * 版 5 (2026-11-16): 表定義の変更を 2 相にした (docs/design-catalog-epoch.md の段 3)。Meta とシャードの __epoch の表定義の記録が、
 * 1 つの版を運ぶ commit (DdlEntry) から、prepare、commit (of)、abort の 3 種類になった。Meta の __meta の build_lease は lease
 * (開いている遷移の期限) に、splits の枠の version は schema (表定義の epoch) になった。版 4 からの移行は書かない。版 4 のデータを
 * 開くと、新しいコードは版 4 の commit の記録を畳めないので、移行がないと言って起動を拒否する。
 *
 * 版 6 (2026-11-16): 範囲の移動を Meta の列の move-start と move-end で進める (docs/design-catalog-epoch.md の段 4)。シャードの移動の
 * 記録 (__fenced、__incoming、__moved、__moved_txn、__arrived) に、その移動の move-start の epoch の列を足し、送り出しと到着の
 * 記録を移動ごとにした (__moved と __moved_txn と __arrived の主キーに epoch が入る)。範囲が前の持ち主へ戻ると、同じシャードが同じ
 * 区間と同じグループを何度も受け取り、渡すからである。Meta の __meta の splits (分割の枠) はなくなった。版 5 からの移行は書かない。
 * 版 5 のシャードを開くと、記録の表の形が違うので、移行がないと言って起動を拒否する。
 *
 * 版 7 (2026-11-17): 表定義の epoch を、表と view ごとに持つ (docs/design-catalog-epoch.md の「表ごとの epoch」)。Meta とシャードの
 * __epoch の prepare の記録の ddl が、その DDL が変えるもの (changes) を運び、畳み込みは、commit の記録で、そのものの epoch だけを進める。
 * prepare の記録は DDL の待ちの期限 (waitUntil) を、abort の記録は取り消させた印 (wound) を運べる。シャードの __meta の ddl_floor
 * (シャードに 1 つの床) は、表ごとの床 ddl_floors になった。版 6 からの移行は書かない。版 6 の prepare の記録は changes を持たず、
 * 新しいコードは、どの表の epoch も進めずに畳むので、移行がないと言って起動を拒否する。
 *
 * 版 8 (2026-11-17): 範囲の移動をまたぐ読みと確かめのための記録を足した (docs/design-refresh-across-move.md の「読みの経路の述語」)。
 * シャードの変更ログの行 (__log_g*) が、適用したときの時計 (at) を持ち、受け取りの記録 (__incoming) が、受け取りを始めたときの時計
 * (since。それまでに適用したどの確定の at よりも大きい) を持つ。2 つで、シャードが区間を受け持った期間が決まる。渡して ack で消した行を __handed に、範囲の床より小さい時刻で
 * 適用した確定の行を __kept に残す。__meta の handed_until は、渡した行を消してよい時刻である。版 7 からの移行は書かない。版 7 の変更ログと
 * 受け取りの記録は、期間を持たないので、移行がないと言って起動を拒否する。
 *
 * 版 9 (2026-11-18): 範囲の移動で行ロックを運んだ親が、運んだ先の記録 __carried を持つ (docs/design-refresh-across-move.md の不変条件 F、
 * 持ち主の判断 8 の案 B。モデル M23e の DURABLE)。再起動した後も、延長と unlock を運んだ先へ転送するためである。版 8 からの移行は書かない。
 * 版 8 のシャードは記録を持たないので、版 8 で運んだロックの延長と unlock を転送できない。
 *
 * 版 10 (2026-11-18): 悲観の取引の intent (__intents) が、取引の行ロックの持ち主 (lock。取引の ID、開始時刻、lease の期限と版、持つ表) を
 * 持つ (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 4、モデル M24d の KEEP_LOCKS の (2))。prepare は intent の
 * 行のロックを放し、中止の abort は、消す intent の行のロックを、この持ち主に与え直す。再起動の後も、範囲の移動で intent が運ばれた先でも
 * 与え直せるように、intent と一緒に保存する。版 9 からの移行は書かない。版 9 の __intents には列がなく、開くと、移行がないと言って起動を
 * 拒否する。
 *
 * 版 11 (2026-11-24): 取引の記録 (__txn) の中止の行が、理由 (reason) と、同じ続きの次の番号の試みが続いてよいか (retry。範囲の移動か
 * 書き込み禁止による中止) を持つ (docs/design-refresh-across-move.md の 66、モデル M23q の REC_MOVED)。home は、記録のとおりに、送り直しに
 * 答える。変更ログの行の txn は、1 シャードの確定でも、確定の鍵 (取引の ID # 続きの指紋 # 試みの回数) になり、その行が、1 シャードの確定の
 * 記録である。版 10 からの移行は書かない。版 10 の __txn には列がなく、開くと、移行がないと言って起動を拒否する。
 */
export const STORAGE_FORMAT = 11;

/** 版 n の保存データを版 n + 1 にする移行。鍵は n である。最初の公開の前の形式は持たない (公開前は後方互換を持たない)。 */
const STORAGE_MIGRATIONS: Record<number, (b: Backend) => void> = {};

/** 保存形式の版を確かめる。初めて開く DO には現在の版を書く。古い版なら、移行を順に流す。 */
export function checkStorageFormat(b: Backend, table: string, what: string): void {
  const have = b.exec(`SELECT v FROM ${table} WHERE k = 'format'`)[0]?.v as number | undefined;
  if (have !== undefined && have > STORAGE_FORMAT) {
    throw new Error(
      `storage format too new: this ${what} was written by a newer cf-d-infinity (format ${have}); this code understands up to ${STORAGE_FORMAT}. ` +
      `Deploy the newer version again; an older release must not open this data.`,
    );
  }
  if (have === STORAGE_FORMAT) return;
  b.tx(() => {
    // 版の印がないのは、初めて開く DO である。
    for (let v = have ?? STORAGE_FORMAT; v < STORAGE_FORMAT; v++) {
      const step = STORAGE_MIGRATIONS[v];
      if (!step) throw new Error(`storage format ${v} of this ${what} has no migration to format ${v + 1}`);
      step(b);
    }
    b.exec(`INSERT INTO ${table}(k, v) VALUES ('format', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, STORAGE_FORMAT);
  });
}

export class SqlError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SqlError";
  }
}
