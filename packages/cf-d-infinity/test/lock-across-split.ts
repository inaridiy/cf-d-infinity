// 生成器 8 (docs/design-refresh-across-move.md の「乱択の検査に足す生成器」)。行ロックを持つ取引と分割と、別の接続の書き込み
// (test/placement-differential.test.ts の、行ロックの場面)。
//
// 悲観の取引 L (SQL の BEGIN か BEGIN IMMEDIATE、Hrana の baton) が行 X (と X2) のロックを取り、X の範囲が分割で動き、L は別の行 Y で
// 働き続ける。別の接続が、L の間に X を書き (W)、L が終わった後にもう一度 X を書く (W2)。同じ台本を、分割しない置き場所 (1 シャード、
// 2 シャード) と、X の範囲を分割する置き場所で流し、比べる。
// X のロックの取り方は 4 つある。
//   update:      L が、ある行 X を UPDATE する。
//   insert:      L が、まだない行 X を INSERT する。行はシャードの表になく (書き込みは COMMIT まで Worker が溜める)、ロックだけがある。
//                ロックだけのグループも、移動で運ばれなければならない (不変条件 F の「pull が、渡す範囲の行の、生きているロックを運ぶ」)。
//                W は INSERT OR REPLACE で、L の行の主キーに当たる。
//   read:        L が BEGIN IMMEDIATE で、ある行 X を主キーで読む (ロック読み)。L は X を書かない。
//   readMissing: L が BEGIN IMMEDIATE で、ない行 X を主キーで読む。ロックだけのグループになる (M23n の規則 3 のもう 1 つの場合)。
//                W は INSERT OR REPLACE で X を入れる。
// 台本の形は 12 ある。前の 5 つ (2026-11-18 の 81126a8 まで) と、M23n と M23o の場面から足した 7 つである。
//   plain:       L が X のロックを取った後に分割する。
//   slowPull:    分割を始め、親が答えた pull の応答を止め、その間に L が文を出し (延長)、ときどき ROLLBACK する。それから応答を通す。
//   restart:     分割の後に、X のロックを取ったときのシャード (分割の親) を再起動してから、L を終える。W は出さず、W2 だけを比べる
//                (再起動は故障で、ロックが消えてよい。M25 の locksSame は故障のない走りの性質である)。
//   idle:        L は X のロックを取った後、文を出さずに 3 秒待ち、分割の後に W を出す。W を出す時刻は 2 通りで、lease が生きている
//                間 (lease を始めた文から 5.1 秒) か、lease が切れた直後 (7.6 秒) である (運んだロックの寿命。M23e の KEEP_LEASE)。
//   long:        L は分割の後も、2 秒おきに文を出し、10 秒働く。W は、lease を始めた文から 6.5 秒に出す。最初の lease (7.5 秒) より長く
//                働くので、運んだロックは、親が転送する延長でだけ生き続ける (M23e の FWD_RENEW と、延長で与え直す形 CARRY = 2)。
//   slowLease:   分割を始めて pull の応答を止め、止めたまま L の lease の終わり (7.5 秒) を過ぎる。L が文を出し (切れた lease の次の版の
//                延長)、応答を通し、W が X を書く。L は、ロックを取ってから、その文まで何も出さない (M23n の m23n_slow_today。運んだ
//                ロックは、先に届いた延長で生き返ってはならない)。
//   slowRestart: 分割を始めて pull の応答を止め、止めている間に親を再起動し、3 秒に L が文を出し (延長)、応答を通す。W は 7.6 秒に出す。
//                再起動するのは分割の置き場所の親だけである。ロックはもう運ばれて飛んでいるので、再起動で消えず、L の延長で生き続け、
//                再起動のない置き場所と同じく W を待たせる (M23n の m23n_slow_copy_gate。延長を覚えるかを、親のメモリの写しで決めると、
//                ここで W が待たない)。
//   slowSwap:    分割を始めて pull の応答を止め、止めている間に L が、動く範囲の、ない行 Z を読む。親は範囲を断り、Worker は範囲表を
//                取り替える (M23o の規則 3)。3 秒に L が文を出し (延長)、応答を通し、W は 7.6 秒に出す。延長と unlock の宛先から、ロックを
//                取った親を外すと、延長は via のない要求として子に届き、子はそれを覚えず、ロックは最初の lease で切れる。
//   wBefore:     L は X のロックを取った後、文を出さずに lease の終わりを過ぎ、W が分割の前に X を書く (待たない)。分割の後、L が終わる
//                (多くは COMMIT)。COMMIT は、ロックを取った後に書かれた X を見つけて競合にならなければならない (M23o の規則 4)。
//   chain:       X の範囲を分割した後、子が同じ範囲を新しいシャードへもう一度動かす (P → C → D)。L は 10 秒働き、W は 6.5 秒に出す。
//   return:      X の範囲を分割した後、子が同じ範囲を親へ戻す (P → C → P)。戻りの pull の応答を止めて、その間に延長を出す実行もある。
//                ロックが戻ってきた親は、前の移動の記録で、延長と unlock を転送してはならない (M23n の規則 2、noHomeForward)。
//   partial:     X と X2 (X より上の slot の行) のロックを取り、X の範囲を分割した後、X だけを含む範囲を親へ戻す (一部だけが戻る形)。
//                親は X2 を運んだ記録を、子は X を運んだ記録を持ち、延長が 2 つのシャードの間を回ってはならない (M23n の規則 1)。W は
//                X か X2 を書く。
// 比べるもの (置き場所に依らないと約束していること。規則 4、不変条件 F、M23e と M23n と M25 の locksSame と outcomeSame):
//   - W が待たされたか (PATIENCE_MS を過ぎても終わらない。基準経路だけの実行では、待たずに `row locked by` で断られる)。W の結果の種類。
//   - L の文の結果と、COMMIT の成否。最後の表の中身。
// どの置き場所でも確かめること (伏せない):
//   - L が確定したなら、L の間に出した W は、L が終わるまで終わっていない (待たされた) か、失敗した。終わっていれば、L の X の書き込みが
//     W を上書きした (更新の消失) か、L がロックを取って読んだ X を、W が L の確定の前に書いた。
//   - W2 は待たされない (L のロックが残っていない)。
//   - 最後の表は、確定した書き込みを順に当てたものである。
//   - 延長と unlock の転送は終わる (M23n の fwdBounded。1 回の実行で FORWARD_CAP を超えた転送は届けずに落とし、報告する)。
//   - return の台本で、X のロックが戻ってきた親は、その後、L の延長と unlock を転送しない (M23n の noHomeForward)。
//   - 応答を止めたままにする台本 (slowLease、slowRestart、slowSwap、return の止める実行) で、止めている間の L の文が応答を待たない
//     (待てば、止める時間が台本の時間に届かない。台本の誤りである)。
//
// 伏せるもの (既定の実行。OPEN=1 では伏せない)。Worker が、取引が行ロックを取って読んだ範囲 (悲観の取引の書き込みの範囲も。since の
// ある範囲) が分割で動いたことを知ると、取引の文と COMMIT を競合で断る (src/client/db.ts の Txn.assertInPlace の範囲の条件:
// `rows this transaction read under a lock moved`)。断るのは Worker で、シャードがロックを運んでも変わらない。その範囲を新しい持ち主へ
// 分け直すこと (不変条件 F の Worker の側、M23o) が、src/client/ に入るまでの既知の欠陥である。溜めた書き込みの条件 (`rows this
// transaction wrote moved`) は、書き込みの分け直し (M23k、2026-11-18) で消えたので、伏せない (seed 1 から 200 で、断られた L の手順は、
// 前は溜めた書き込みの 131 とロックを取って読んだ範囲の 49、後はロックを取って読んだ範囲の 119。L の書き込みは行ロックを取るので、
// 溜めた書き込みの条件の代わりに範囲の条件に当たる)。この断りが分割の置き場所の L に出た実行では、L の手順の違いと最後の表の違いを数えて伏せる (WORKER_REFUSAL)。W と W2 の違いは伏せない。断られた文も、Worker は
// lease を延ばしてから計画するので (Txn.beat)、ロックの寿命と、L が終わるときの unlock は、断りに依らないからである。
// もう 1 つ、分割に依らない既知の欠陥を伏せる (RELEASED_AT_PREPARE。2PC の prepare が、ロック読みのロックを確定の前に放す)。伏せるのは、
// その実行の COMMIT と最後の表の違いだけである。
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { initialRouting, ownerOf, regionsOf, SUBSLOTS, tokenOf, type Interval } from "../src/routing";
import type { ShardKernel } from "../src/shard/kernel";
import { LOCK_LEASE_SLACK_MS, LOCK_TTL_MS, type PieceWant } from "../src/types";
import { errorOf, keyOf, PATIENCE_MS, show, txDriver, type Outcome } from "./placement-oracle";
import { asNumbers, prng, SimCluster } from "./sim";

const ROWS = 30;
/** ない行の主キーの候補 (ROWS + 1 から)。 */
const MISSING = 60;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const slotStart = (id: number) => Math.floor(token(id) / SUBSLOTS) * SUBSLOTS;
const GAP_MS = 5;
/** 取引の lease の長さ (TTL + 余裕。docs/design-lock-lease.md)。 */
const LEASE_MS = LOCK_TTL_MS + LOCK_LEASE_SLACK_MS;
/**
 * 1 回の実行で届ける、延長と unlock の転送の数の上限 (M23n の fwdBounded)。台本の延長と unlock は 10 に届かず、転送の段の数は移動の
 * 数を超えないので、正しい転送は数十で終わる。転送が 2 つのシャードの間を回ると、仮想の時刻が進まないまま出来事だけが増えるので、
 * 上限を超えた転送は届けずに落とし (転送の失敗は、要求を失敗させない)、報告する。
 */
const FORWARD_CAP = 200;

/** Worker が、ロックを取って読んだ範囲が動いたために、取引の文を断った (上の「伏せるもの」)。 */
export const WORKER_REFUSAL = /rows this transaction read under a lock moved to another shard in a split/;
/**
 * 既知の未解決の欠陥の 2 つ目 (2026-11-18 に、この生成器のロック読みの形が、分割なしで見つけた。
 * test/open/locked-read-released-at-prepare.test.ts)。L が BEGIN IMMEDIATE でロックを取って読んだ行のシャードが、2PC の anchor でない参加者に
 * なると、prepare が L のロックを放し、待っていた W が書き、anchor の確定の後の確かめが `refresh: span changed` で L を中止させる。行が
 * 1 つのシャードにあれば、L は確定する。置き場所 (シャードの数) で COMMIT の成否が変わる (規則 4、計画書の不変条件 13)。分割には依らない。
 * 既定の実行では、L がロック読みの取引で、COMMIT がこの理由で断られ、W が L を待っていた実行の、COMMIT の違いと最後の表の違いだけを
 * 数えて伏せる。W と W2 の違いは伏せない (どの置き場所でも、W は L のロックを待つ)。OPEN=1 では伏せない。
 */
export const RELEASED_AT_PREPARE = /refresh: span changed/;

export const LOCK_SHAPES = ["plain", "slowPull", "restart", "idle", "long", "slowLease", "slowRestart", "slowSwap", "wBefore", "chain", "return", "partial"] as const;
export type LockShape = (typeof LOCK_SHAPES)[number];
export type LockKind = "update" | "insert" | "read" | "readMissing";
/** 2 回目の移動 (X の範囲の分割の後)。chain は子から新しいシャードへ、return は子から親へ同じ範囲を、partial は X だけを含む範囲を親へ。 */
type SecondMove = "chain" | "return" | "partial";
/** 応答を止めたままにしなければならない台本 (上の「どの置き場所でも確かめること」の最後)。 */
const MUST_HOLD = new Set<LockShape>(["slowLease", "slowRestart", "slowSwap", "return"]);

type LStep =
  | { kind: "begin" }
  /** X (on が X2 なら X2) のロックを取る文。 */
  | { kind: "lockX"; on?: "X2" }
  /**
   * 範囲の移動を始める。move がなければ X の範囲の分割 (最初の移動。whole なら、X を含む親の区間の全体)。hold なら、その移動の、X の
   * グループを運ぶ pull の応答を止める。
   */
  | { kind: "splitStart"; move?: SecondMove; hold?: boolean; whole?: boolean }
  | { kind: "splitEnd" }
  | { kind: "stmt"; sql: string; params: number[] }
  /** 別の接続の書き込み。held があれば、どの置き場所でも、W が L のロックに待たされる (true) か、待たされない (false) と決まっている。 */
  | { kind: "w"; name: "W" | "W2"; on?: "X2"; held?: boolean }
  /** 再起動。inFlight なら、分割の置き場所の親だけを (pull の応答が飛んでいる間に)。でなければ、どの置き場所でも X のロックを取ったシャードを。 */
  | { kind: "restart"; inFlight?: boolean }
  | { kind: "idle" }
  /** L の lease を始めた文 (L の最初の文) から ms の時刻まで待つ。 */
  | { kind: "until"; ms: number }
  | { kind: "end"; commit: boolean };

export interface LockScript {
  seed: number;
  mode: "sql" | "baton";
  shape: LockShape;
  /** X のロックの取り方 (上の説明)。 */
  lock: LockKind;
  /** 分割しない置き場所のシャードの数。分割する置き場所は、同じ数から始めて、X の範囲を新しいシャードへ割る。 */
  shards: number;
  X: number;
  /** 2 つ目にロックする行 (X より上の slot で、分割する置き場所の最初の範囲表で X と同じ区間にある)。 */
  X2?: number;
  steps: LStep[];
}

const isMissing = (k: LockKind) => k === "insert" || k === "readMissing";
const isRead = (k: LockKind) => k === "read" || k === "readMissing";

/** 分割する置き場所の最初の範囲表で、token を含む区間。 */
function regionAt(tok: number, shards: number): Interval {
  return initialRouting(Array.from({ length: shards }, (_v, i) => `s${i}`)).ranges.find((x) => tok >= x.start && tok < x.end)!;
}

export function makeLockScript(seed: number): LockScript {
  const r = prng(seed * 6007 + 29);
  const pick = <T,>(xs: readonly T[]): T => xs[Math.floor(r() * xs.length)]!;
  const shape = LOCK_SHAPES[seed % LOCK_SHAPES.length]!;
  const fresh = LOCK_SHAPES.indexOf(shape) >= 5;
  const mode = r() < 0.5 ? "sql" : "baton";
  // 範囲を前の持ち主へ戻せるのは、その持ち主がほかの範囲を持たないときだけである (Meta の child-owns)。return と partial は、最初の移動で
  // 親の区間の全体を動かし、分割の置き場所を 2 シャードから始める (もう 1 つのシャードが、動かない行 Y を持つ)。
  const whole = shape === "return" || shape === "partial";
  const drawn = 1 + Math.floor(r() * 2);
  const shards = whole ? 2 : drawn;
  const u = r();
  const lock: LockKind = u < 0.4 ? "update" : u < 0.6 ? "insert" : u < 0.85 ? "read" : "readMissing";
  const pool = isMissing(lock) ? Array.from({ length: MISSING }, (_v, i) => ROWS + 1 + i) : Array.from({ length: ROWS }, (_v, i) => i + 1);
  const rows = Array.from({ length: ROWS }, (_v, i) => i + 1);
  /** X の範囲をどう動かしても動かない行。X より下の slot の行か、whole なら X と別の区間の行。 */
  const below = (x: number) => {
    const reg = regionAt(token(x), shards);
    return rows.filter((y) => (whole ? token(y) < reg.start || token(y) >= reg.end : token(y) < slotStart(x)));
  };
  /** X2 の候補: X より上の slot で、分割する置き場所の最初の範囲表で X と同じ区間にある行。 */
  const above = (x: number) => pool.filter((y) => slotStart(y) > slotStart(x) && token(y) < regionAt(token(x), shards).end);
  const wantX2 = shape === "partial" || ((shape === "chain" || shape === "return") && r() < 0.5);
  /**
   * slowSwap の Z の候補: X の範囲の分割で動く範囲の、ない行 (グループに行もロックもないので、X のグループと同じ pull では運ばれない)。
   */
  const movingMissing = (x: number) => {
    const reg = regionAt(token(x), shards);
    const cut = Math.max(reg.start, slotStart(x));
    return Array.from({ length: 200 }, (_v, i) => ROWS + MISSING + 1 + i).filter((z) => token(z) >= cut && token(z) < reg.end);
  };
  let X: number;
  if (!fresh) {
    X = pick(pool);
  } else {
    // 足した形は、動かない行 Y が 2 つ以上ある X を選ぶ (延長を出す文を、動く範囲の外の行に向けるため)。partial は X2 のある X を、slowSwap は
    // Z のある X を選ぶ。
    const ok = pool.filter((x) => below(x).length >= 2 && (!wantX2 || above(x).length > 0) && (shape !== "slowSwap" || movingMissing(x).length > 0));
    X = pick(ok.length > 0 ? ok : pool);
  }
  const X2 = wantX2 && above(X).length > 0 ? pick(above(X)) : undefined;
  const ys = rows.filter((id) => id !== X && id !== X2);
  const safe = below(X).length > 0 ? below(X) : ys;
  const stmtOn = (y: number): LStep => (r() < 0.5
    ? { kind: "stmt", sql: "SELECT v FROM a WHERE id = ?", params: [y] }
    : { kind: "stmt", sql: "UPDATE a SET v = v + 1 WHERE id = ?", params: [y] });
  const stmt = (): LStep => stmtOn(pick(ys));
  /** 動く範囲の外の行 Y の文。足した形は、延長を出す文をこれにする (動く範囲の文は、Worker が範囲表を取り替えて断る)。 */
  const safeStmt = (): LStep => stmtOn(pick(safe));
  const steps: LStep[] = [{ kind: "begin" }];
  if (r() < 0.5) steps.push(fresh ? safeStmt() : stmt());
  steps.push({ kind: "lockX" });
  if (X2 !== undefined) steps.push({ kind: "lockX", on: "X2" });
  const end = (): LStep => ({ kind: "end", commit: r() < 0.6 });
  if (shape === "plain") {
    if (r() < 0.5) steps.push(stmt());
    steps.push({ kind: "splitStart" }, { kind: "splitEnd" });
    const n = 1 + Math.floor(r() * 3);
    const wAt = Math.floor(r() * (n + 1));
    for (let i = 0; i < n; i++) {
      if (i === wAt) steps.push({ kind: "w", name: "W" });
      steps.push(stmt());
    }
    if (wAt === n) steps.push({ kind: "w", name: "W" });
    steps.push(end());
  } else if (shape === "slowPull") {
    steps.push({ kind: "splitStart", hold: true });
    // 応答を止めている間に、文を出す (延長) か、ROLLBACK するか、両方。
    const during = r();
    if (during < 0.7) steps.push(stmt());
    const rollback = during >= 0.4;
    if (rollback) steps.push({ kind: "end", commit: false });
    steps.push({ kind: "splitEnd" });
    if (!rollback) {
      if (r() < 0.5) steps.push(stmt());
      steps.push({ kind: "w", name: "W" });
      if (r() < 0.5) steps.push(stmt());
      steps.push(end());
    } else {
      steps.push({ kind: "w", name: "W" });
    }
  } else if (shape === "restart") {
    if (r() < 0.5) steps.push(stmt());
    steps.push({ kind: "splitStart" }, { kind: "splitEnd" }, { kind: "restart" });
    if (r() < 0.5) steps.push(stmt());
    steps.push(end());
  } else if (shape === "idle") {
    // W は、lease が生きている間 (5.1 秒) か、切れた直後 (lease の長さ + 0.1 秒) に出す。
    const wAt = r() < 0.5 ? 5100 : LEASE_MS + 100;
    steps.push({ kind: "idle" }, { kind: "splitStart" }, { kind: "splitEnd" }, { kind: "until", ms: wAt }, { kind: "w", name: "W", held: wAt < LEASE_MS });
    if (r() < 0.5) steps.push(stmt());
    steps.push(end());
  } else if (shape === "long") {
    steps.push({ kind: "splitStart" }, { kind: "splitEnd" });
    for (const at of [2000, 4000, 6000]) steps.push({ kind: "until", ms: at }, stmt());
    // W は、最初の lease (7.5 秒) が切れる前に出し、L が終わるまで待つ (待ちの上限は 5 秒で、L は 10 秒に終わる)。
    steps.push({ kind: "until", ms: 6500 }, { kind: "w", name: "W", held: true }, stmt(), { kind: "until", ms: 10_000 }, stmt(), end());
  } else if (shape === "slowLease") {
    // ロックを取ってから、止めたまま lease の終わりを過ぎるまで、L は何も出さない (出せば lease が延びる)。
    steps.push({ kind: "splitStart", hold: true }, { kind: "until", ms: LEASE_MS + 100 }, safeStmt(), { kind: "splitEnd" }, { kind: "w", name: "W", held: false });
    if (r() < 0.5) steps.push(safeStmt());
    steps.push(end());
  } else if (shape === "slowRestart" || shape === "slowSwap") {
    steps.push({ kind: "splitStart", hold: true });
    if (shape === "slowRestart") steps.push({ kind: "restart", inFlight: true });
    else if (movingMissing(X).length > 0) steps.push({ kind: "stmt", sql: "SELECT v FROM a WHERE id = ?", params: [pick(movingMissing(X))] });
    steps.push({ kind: "until", ms: 3000 }, safeStmt(), { kind: "splitEnd" }, { kind: "until", ms: LEASE_MS + 100 }, { kind: "w", name: "W", held: true }, safeStmt(), end());
  } else if (shape === "wBefore") {
    steps.push({ kind: "until", ms: LEASE_MS + 100 }, { kind: "w", name: "W", held: false }, { kind: "splitStart" }, { kind: "splitEnd" });
    if (r() < 0.5) steps.push(safeStmt());
    steps.push({ kind: "end", commit: r() < 0.8 });
  } else {
    // chain、return、partial。2 回目の移動の後も、延長が L のロックへ届くように、L は 10 秒働く。
    const hold = shape === "return" && r() < 0.5;
    steps.push({ kind: "splitStart", ...(whole ? { whole } : {}) }, { kind: "splitEnd" }, { kind: "until", ms: 2000 }, safeStmt(), { kind: "splitStart", move: shape, hold });
    // 戻りの pull の応答が飛んでいる間の延長。親はまだ子へ運んだ記録を持ち、子は親へ運んだ記録を持つ。
    if (hold) steps.push({ kind: "until", ms: 4000 }, safeStmt());
    steps.push({ kind: "splitEnd" });
    for (const at of [4500, 6000]) steps.push({ kind: "until", ms: at }, safeStmt());
    const on = shape === "partial" && r() < 0.5 ? { on: "X2" as const } : {};
    steps.push({ kind: "until", ms: 6500 }, { kind: "w", name: "W", held: true, ...on }, safeStmt(), { kind: "until", ms: 10_000 }, safeStmt(), end());
  }
  steps.push({ kind: "w", name: "W2" });
  return { seed, mode, shape, lock, shards, X, ...(X2 !== undefined ? { X2 } : {}), steps };
}

export interface LockPlacement {
  name: string;
  shards: number;
  split: boolean;
}

export function lockPlacements(s: LockScript): LockPlacement[] {
  return [
    { name: "1 shard", shards: 1, split: false },
    { name: "2 shards", shards: 2, split: false },
    { name: `${s.shards} shard${s.shards > 1 ? "s" : ""}, X's range split`, shards: s.shards, split: true },
  ];
}

interface StepOut {
  outcome: Outcome;
  /** W と W2 が、PATIENCE_MS を過ぎても終わらなかった (基準経路だけの実行では、`row locked by` で断られた)。 */
  blocked?: boolean;
}

export interface LockTrace {
  placement: LockPlacement;
  results: (StepOut | undefined)[];
  final: number[][] | null;
  /** どの置き場所でも成り立たなければならないことの違反。 */
  problems: string[];
  /** 分割の置き場所で、L が X のロックを取ったシャードと、X の新しい持ち主。 */
  moved?: { from: string; to: string };
  /**
   * 応答を止めている間の取引の文が、応答を待って終わらなかったので、応答を通してから終わるのを待った (取引の文が、移動の終わりを待つ
   * 実装。止めたままにすると、どちらも進まない)。
   */
  waitedForPull?: boolean;
}

const lockedOut = (o: Outcome) => o.kind === "error" && /row locked by/.test(o.message);

/** X のロックを取る文、W、W2 (台本のロックの取り方ごと)。 */
function statementsOf(s: LockScript): { lockX: string; w: string; w2: string } {
  const w2 = "UPDATE a SET v = v + 100 WHERE id = ?";
  if (s.lock === "update") return { lockX: "UPDATE a SET v = v + 1 WHERE id = ?", w: "UPDATE a SET v = v * 10 WHERE id = ?", w2 };
  if (s.lock === "insert") return { lockX: "INSERT INTO a VALUES (?, 1)", w: "INSERT OR REPLACE INTO a VALUES (?, 1000)", w2 };
  if (s.lock === "read") return { lockX: "SELECT v FROM a WHERE id = ?", w: "UPDATE a SET v = v * 10 WHERE id = ?", w2 };
  return { lockX: "SELECT v FROM a WHERE id = ?", w: "INSERT OR REPLACE INTO a VALUES (?, 1000)", w2 };
}

const kernelOf = (c: SimCluster, id: string) => (c.cores.get(id) as unknown as { k: ShardKernel }).k;

export async function runLockPlacement(s: LockScript, p: LockPlacement): Promise<LockTrace> {
  const c = new SimCluster({ shards: p.shards, seed: s.seed });
  const trace: LockTrace = { placement: p, results: [], final: null, problems: [] };
  const sql = statementsOf(s);
  // 延長と unlock の転送を数え、上限を超えたものは届けない (FORWARD_CAP)。
  let forwards = 0;
  c.net.drop = (m) => {
    if ((m.method !== "renew" && m.method !== "unlock") || (m.req as { via?: unknown }).via === undefined) return false;
    if (++forwards <= FORWARD_CAP) return false;
    if (forwards === FORWARD_CAP + 1) trace.problems.push(`forwarded renewals and unlocks did not end: more than ${FORWARD_CAP} in one run (the last ${m.from} -> ${m.to})`);
    return true;
  };
  const work = (async () => {
    const admin = new Db(c);
    await admin.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await admin.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
    await c.settle();
    await c.sleep(50);
    const L = txDriver(c, { mode: s.mode, immediate: isRead(s.lock) });
    const writer = new Db(c);
    const lockShard = ownerOf((await c.catalog()).routing, key(s.X));
    /** L の lease を始めた時刻 (L の最初の文を出した時刻。Worker は、取引の最初の文で lease を作る)。 */
    let leaseAt: number | null = null;
    const first = () => {
      leaseAt ??= c.time;
    };
    const pendings: { i: number; promise: Promise<Outcome> }[] = [];
    let splitting: Promise<unknown> | null = null;
    let releasePull: (() => void) | null = null;
    /** 最初の移動 (X の範囲の分割) の親、子、範囲。 */
    let first1: { parent: string; child: string; range: Interval } | null = null;
    /** return の台本で、X のロックが親へ戻ってきた後の、網の記録の位置。 */
    let homeFrom: { home: string; at: number } | null = null;
    let current: SecondMove | undefined;
    /** pull の応答を止めている間の文。PATIENCE_MS で終わらなければ、応答を通してから待つ。 */
    const duringHold = async (p: Promise<Outcome>): Promise<Outcome> => {
      if (!releasePull) return p;
      const raced = await Promise.race([p, c.sleep(PATIENCE_MS).then(() => null)]);
      if (raced !== null) return raced;
      releasePull();
      releasePull = null;
      trace.waitedForPull = true;
      return p;
    };
    for (const [i, step] of s.steps.entries()) {
      if (step.kind === "begin") trace.results[i] = { outcome: await L.begin() };
      else if (step.kind === "lockX") {
        first();
        trace.results[i] = { outcome: await duringHold(L.exec(sql.lockX, [step.on === "X2" ? s.X2! : s.X])) };
      } else if (step.kind === "stmt") {
        first();
        trace.results[i] = { outcome: await duringHold(L.exec(step.sql, step.params)) };
      } else if (step.kind === "end") {
        trace.results[i] = { outcome: await duringHold(step.commit ? L.commit() : L.rollback()) };
      } else if (step.kind === "idle") await c.sleep(3000);
      else if (step.kind === "until") await c.sleep(Math.max(0, leaseAt! + step.ms - c.time));
      else if (step.kind === "restart") {
        if (step.inFlight) {
          // 分割の置き場所の親だけを再起動する。X のロックは、もう pull の応答で運ばれている。
          if (p.split) c.restart(lockShard);
        } else if (p.split) c.restart(lockShard);
        else c.restart(ownerOf((await c.catalog()).routing, key(s.X)));
        await c.sleep(GAP_MS);
      } else if (step.kind === "splitStart") {
        if (!p.split) continue;
        let from: string;
        let to: string;
        let range: Interval;
        if (!step.move) {
          const { routing } = await c.catalog();
          const parent = ownerOf(routing, key(s.X));
          const [region] = regionsOf(routing, parent).filter((x) => token(s.X) >= x.start && token(s.X) < x.end);
          // X の slot の境目で切り、X を含む後ろを新しいシャードへ動かす。X が区間の最初の slot にあれば、区間の全体を動かす。
          const cut = step.whole ? region!.start : Math.max(region!.start, slotStart(s.X));
          first1 = { parent, child: `s${p.shards}`, range: { start: cut, end: region!.end } };
          ({ parent: from, child: to, range } = first1);
          trace.moved = { from, to };
        } else {
          from = first1!.child;
          to = step.move === "chain" ? `s${p.shards + 1}` : first1!.parent;
          // partial は、X の範囲のうち、X2 の slot より前だけを親へ戻す。X2 は子に残る。
          range = step.move === "partial" ? { start: first1!.range.start, end: slotStart(s.X2!) } : first1!.range;
        }
        current = step.move;
        if (step.hold) {
          let release!: () => void;
          const held = new Promise<void>((r) => (release = r));
          let holding = true;
          let caught = false;
          // X のグループを運ぶ pull の応答だけを止める。動く範囲のほかのグループを、文が名指しで引き取る pull は通す。
          c.net.reply = (m) => {
            if (!holding || m.method !== "pull" || m.to !== from || !(m.req as { want: PieceWant[] }).want.some((w) => w.g === key(s.X))) return undefined;
            caught = true;
            return held;
          };
          releasePull = () => {
            holding = false;
            release();
          };
          splitting = split(c, from, to, { range }).catch((e: Error) => trace.problems.push(`the move ${from} -> ${to} failed: ${e.message}`));
          for (let k = 0; k < 400 && !caught; k++) await c.sleep(1);
          if (!caught) trace.problems.push(`the pull's answer of the move ${from} -> ${to} was never held`);
        } else {
          await split(c, from, to, { range });
        }
      } else if (step.kind === "splitEnd") {
        if (!p.split) continue;
        releasePull?.();
        releasePull = null;
        await splitting;
        splitting = null;
        c.net.reply = () => undefined;
        if (current === "return") {
          // X のロックが生きて戻ってきたなら、親はロックを全部持つ (分割の子は、移した範囲のほかに何も持たない)。
          const home = first1!.parent;
          if (kernelOf(c, home).liveLock(`a\0${key(s.X)}`)) homeFrom = { home, at: c.net.log.length };
        }
        current = undefined;
      } else {
        // W2 は、待たされている W が終わってから出す (同じ接続の文は、台本の順に効く。基準経路だけの実行では、W はロックに当たって
        // やり直し続け、後から出した W2 に追い越される)。
        if (step.name === "W2") for (const f of pendings.splice(0)) trace.results[f.i] = { outcome: await f.promise, blocked: true };
        const target = step.on === "X2" ? s.X2! : s.X;
        const promise = writer.query(step.name === "W" ? sql.w : sql.w2, [target]).then((r): Outcome => ({ kind: "rows", rows: asNumbers(r.values), changes: r.changes, last: null }), errorOf);
        const raced = await Promise.race([promise, c.sleep(PATIENCE_MS).then(() => null)]);
        if (raced !== null) trace.results[i] = { outcome: raced, blocked: lockedOut(raced) };
        else pendings.push({ i, promise });
      }
      await c.sleep(GAP_MS);
    }
    for (const f of pendings) {
      trace.results[f.i] = { outcome: await f.promise, blocked: true };
    }
    await c.settle();
    if (homeFrom) {
      const { home, at } = homeFrom;
      const sent = c.net.log.slice(at).filter((m) => m.from === home && (m.method === "renew" || m.method === "unlock") && (m.req as { via?: unknown }).via !== undefined);
      if (sent.length > 0) {
        trace.problems.push(`after X's lock came back to ${home}, ${home} forwarded ${sent.map((m) => `${String(m.method)} to ${m.to}`).join(", ")} (it holds the lock: a record of the earlier move was kept, M23n's noHomeForward)`);
      }
    }
    // 基準経路だけの実行 (REFERENCE=full) では、L のどの文も全表を集めて読み、移動の途中の全表の読みは、子が受け取り終えるのを待つ。止めている
    // 間の文は、どれも応答を待つので、この確かめは当てはまらない。
    if (trace.waitedForPull && MUST_HOLD.has(s.shape) && c.reference !== "full") {
      trace.problems.push("a statement of L waited for the held pull's answer, so the answer was let through early (the script is wrong: the statements during the hold must not touch the moving range's held group)");
    }
    try {
      trace.final = asNumbers((await new Db(c).query("SELECT id, v FROM a ORDER BY id")).values) as number[][];
    } catch (e) {
      trace.problems.push(`reading the table failed: ${(e as Error).message}`);
    }
  })();
  await Promise.race([work, c.stalled(600_000, 3_000_000)]);
  check(s, trace);
  return trace;
}

/** どの置き場所でも成り立たなければならないこと (上の説明)。 */
function check(s: LockScript, t: LockTrace): void {
  const at = (k: LStep["kind"], name?: string) => s.steps.findIndex((x) => x.kind === k && (name === undefined || (x as { name?: string }).name === name));
  const endI = at("end");
  const end = t.results[endI]?.outcome;
  const committed = end?.kind === "rows" && (s.steps[endI] as { commit: boolean }).commit;
  const wI = at("w", "W");
  const w = wI >= 0 ? t.results[wI] : undefined;
  const wKey = wI >= 0 && (s.steps[wI] as { on?: "X2" }).on === "X2" ? s.X2! : s.X;
  const w2 = t.results[at("w", "W2")];
  const wWroteAt = w?.outcome.kind === "rows" && w.outcome.changes > 0;
  if (w2?.blocked) t.problems.push(`W2, after L ended, waited for a lock on X (${show(w2.outcome)})`);
  // 台本の時刻で決まっている W の待ち (どの置き場所でも同じ)。外れれば、形が狙った道に届いていないか、ロックの寿命が置き場所に依る。
  const held = wI >= 0 ? (s.steps[wI] as { held?: boolean }).held : undefined;
  if (held !== undefined && w && Boolean(w.blocked) !== held) {
    t.problems.push(`W ${held ? "was expected to wait for L's lock (L renewed its lease and has not ended)" : "was expected not to wait (L's lease had ended)"}, but it ${w.blocked ? "waited" : "did not"} (${show(w.outcome)})`);
  }
  // L がロックを取って読んだ行を、W が待たずに書いたなら、W は L の読みの後で、L の確定の前である。L は確定してはならない。
  if (isRead(s.lock) && committed && wWroteAt && !w?.blocked) {
    t.problems.push(`L committed, but W wrote ${wKey}, which L had read under a lock, without waiting for L (W is after L's read and before L's commit)`);
  }
  if (!t.final) return;
  const want = new Map(Array.from({ length: ROWS }, (_v, i) => [i + 1, (i + 1) * 10]));
  const finalOf = (id: number) => t.final!.find((r) => r[0] === id)?.[1];
  for (const k of [s.X, ...(s.X2 !== undefined ? [s.X2] : [])]) {
    const lockI = s.steps.findIndex((x) => x.kind === "lockX" && (x.on === "X2") === (k === s.X2));
    const lockX = t.results[lockI]?.outcome;
    const lWrote = !isRead(s.lock) && committed && lockX?.kind === "rows" && lockX.changes > 0;
    const wWrote = k === wKey && wWroteAt;
    const w2Wrote = k === s.X && w2?.outcome.kind === "rows" && w2.outcome.changes > 0;
    const finalK = finalOf(k);
    // 最後の表の k。W は L が k のロックを取った後に出すので、L が確定したなら、直列の順は L、W である (W が L より前に効いたなら、L は
    // W を見ずに k を書いたので、L は確定してはならない)。
    let x: number | undefined;
    if (!isMissing(s.lock)) {
      // L が確定したなら +1 (update)、W が成功したなら 10 倍、W2 が成功したなら +100。
      const x0 = want.get(k)!;
      if (lWrote && wWrote && finalK === x0 + 1 + (w2Wrote ? 100 : 0)) {
        t.problems.push(`L committed after W wrote ${k}, and L's write of ${k} overwrote W's (a lost update: W was not held by L's lock on ${k})`);
        return;
      }
      x = ((lWrote ? x0 + 1 : x0) * (wWrote ? 10 : 1)) + (w2Wrote ? 100 : 0);
    } else {
      // L が確定したなら 1 (insert)、W (INSERT OR REPLACE) が成功したなら 1000、W2 が成功したなら +100。どれもなければ、行はない。
      if (lWrote && wWrote && finalK === 1 + (w2Wrote ? 100 : 0)) {
        t.problems.push(`L committed after W wrote ${k}, and L's insert of ${k} replaced W's row (a lost update: W was not held by L's lock on ${k})`);
        return;
      }
      const base = wWrote ? 1000 : lWrote ? 1 : undefined;
      x = base === undefined ? undefined : base + (w2Wrote ? 100 : 0);
    }
    if (x !== undefined) want.set(k, x);
  }
  if (committed) {
    for (const [i, step] of s.steps.entries()) {
      if (step.kind !== "stmt" || !step.sql.startsWith("UPDATE")) continue;
      const o = t.results[i]?.outcome;
      if (o?.kind === "rows" && o.changes > 0) want.set(step.params[0]!, want.get(step.params[0]!)! + 1);
    }
  }
  const got = new Map(t.final.map(([id, v]) => [id!, v!]));
  for (const [id, v] of want) if (got.get(id) !== v) t.problems.push(`row ${id} is ${got.get(id)}, expected ${v} from the outcomes`);
  for (const id of got.keys()) if (!want.has(id)) t.problems.push(`row ${id} is ${got.get(id)}, but no outcome wrote it`);
}

export interface LockReport {
  divergences: string[];
  /** 分割の置き場所の L に、Worker の断り (WORKER_REFUSAL) が出た実行の、L の手順と最後の表の違い。既知の欠陥として伏せたもの。 */
  masked: number;
  /** 分割の置き場所で、Worker が断った L の手順の数 (ロックを取って読んだ範囲が動いた断り)。 */
  refusals: { "read under a lock": number };
  /** 2PC の prepare がロック読みのロックを放した実行 (RELEASED_AT_PREPARE) の、COMMIT と最後の表の違い。既知の欠陥として伏せたもの。 */
  releasedAtPrepare: number;
  traces: LockTrace[];
}

/** L のロック読みのロックを 2PC の prepare が放し、待っていた W が書いて、L の COMMIT が断られた実行か (RELEASED_AT_PREPARE)。 */
function releasedAtPrepare(s: LockScript, t: LockTrace): boolean {
  if (!isRead(s.lock)) return false;
  const endI = s.steps.findIndex((x) => x.kind === "end");
  const end = t.results[endI]?.outcome;
  const w = t.results[s.steps.findIndex((x) => x.kind === "w" && x.name === "W")];
  return (s.steps[endI] as { commit: boolean }).commit && end?.kind === "error" && RELEASED_AT_PREPARE.test(end.message) && w?.blocked === true;
}

/** L の手順か (W と W2、分割、待ち、再起動は、L の手順ではない)。 */
const isL = (k: LStep["kind"]) => k === "begin" || k === "lockX" || k === "stmt" || k === "end";

/** seed の台本を全部の置き場所で流して比べる。mask なら、Worker の断りが出た実行の、L の手順と最後の表の違いを伏せて数える。 */
export async function checkLockSeed(seed: number, o: { mask: boolean }): Promise<LockReport> {
  const s = makeLockScript(seed);
  const traces: LockTrace[] = [];
  for (const p of lockPlacements(s)) traces.push(await runLockPlacement(s, p));
  const label = `seed ${seed} (${s.mode}, ${s.shape}, ${s.lock}, X ${s.X}${s.X2 !== undefined ? `, X2 ${s.X2}` : ""})`;
  const divergences: string[] = [];
  for (const t of traces) for (const x of t.problems) divergences.push(`${label}, ${t.placement.name}: ${x}`);
  let masked = 0;
  const [unsplit1, unsplit2, splitTrace] = traces as [LockTrace, LockTrace, LockTrace];
  const refusals = { "read under a lock": 0 };
  for (const [i, step] of s.steps.entries()) {
    const r = splitTrace.results[i]?.outcome;
    if (r?.kind === "error" && isL(step.kind) && WORKER_REFUSAL.test(r.message)) refusals["read under a lock"]++;
  }
  const refused = o.mask && refusals["read under a lock"] > 0;
  // 2PC の prepare がロック読みのロックを放した実行 (RELEASED_AT_PREPARE)。比べる 2 つの置き場所のどちらかにあれば、COMMIT と最後の表の
  // 違いを伏せる。
  const rel = traces.map((t) => o.mask && releasedAtPrepare(s, t));
  const relAB = rel[0]! || rel[1]!;
  const relAC = rel[0]! || rel[2]!;
  let released = 0;
  const sig = (r: StepOut | undefined) => (r === undefined ? "(not run)" : `${keyOf(r.outcome)}${r.blocked ? " blocked" : ""}`);
  // 断られた実行の W と W2 は、待たされたかと、結果の種類 (行か、誤りの種類) だけを比べる。変えた行の数は、L が確定したかに依る
  // (insert の W2 は、L の入れた行を書く)。
  const lockSig = (r: StepOut | undefined) => (r === undefined ? "(not run)" : `${r.outcome.kind === "rows" ? "rows" : r.outcome.cls}${r.blocked ? " blocked" : ""}`);
  for (const [i, step] of s.steps.entries()) {
    const a = sig(unsplit1.results[i]);
    const b = sig(unsplit2.results[i]);
    const c = sig(splitTrace.results[i]);
    const what = `${label}, step ${i} ${step.kind}${"name" in step ? ` ${step.name}` : ""}${"sql" in step ? ` ${step.sql} ${JSON.stringify(step.params)}` : ""}`;
    if (a !== b) {
      if (relAB && step.kind === "end") released++;
      else divergences.push(`${what}: 1 shard ${a}, 2 shards ${b}`);
    } else if (c !== a) {
      if (relAC && step.kind === "end") released++;
      else if (refused && isL(step.kind)) masked++;
      else if (refused && lockSig(unsplit1.results[i]) === lockSig(splitTrace.results[i])) masked++;
      else divergences.push(`${what}: without a split ${a}, with X's range split ${c}`);
    }
  }
  const fin = (t: LockTrace) => JSON.stringify(t.final);
  if (fin(unsplit1) !== fin(unsplit2)) {
    if (relAB) released++;
    else divergences.push(`${label}: the final tables differ between 1 and 2 shards`);
  } else if (fin(splitTrace) !== fin(unsplit1)) {
    if (relAC) released++;
    else if (refused) masked++;
    else divergences.push(`${label}: the final table differs with X's range split`);
  }
  return { divergences, masked, refusals, releasedAtPrepare: released, traces };
}
