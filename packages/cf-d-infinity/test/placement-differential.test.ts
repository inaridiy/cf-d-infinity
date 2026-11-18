// 置き場所の差分の検査。取引と、その文の間に別の接続が autocommit で書く台本を、シャードの数と行の置き場所を変えて流し、
// 文ごとの答え、確定の成否、最後の表の中身を比べる (計画書の規則 4、不変条件 13。未解決の問題 34 を見つけるために作った)。
//
// 既存の差分の検査 (typed-diff、fuzz、slt) は、1 つの接続の文を 1 文ずつ SQLite と比べる。replay と history は並行の下での
// 直列化可能性を見る。どちらも、別の接続の書き込みを挟んだ取引の答えを、置き場所の間で比べない。未解決の問題 34 は、その形の
// 欠陥である (取引が複数のシャードを読んだ後、2 つのシャードの行が変わると、次の複数シャードの読みが `read too old` で失敗する)。
//
// 何を比べるか、待たされた文をどう扱うかは、test/placement-oracle.ts の先頭に書いた。
//
// 作った日 (2026-11-14) に見つけたもの: 未解決の問題 34 (伏せずに流すと、最初に見つかるのは seed 4。seed 1 から 100 のうち
// sim で 36、reference-scans で 35、reference-full で 45 の seed で見つかる)。分割の前の範囲表で計画した複数行の INSERT が、行を
// 2 つのシャードに入れる欠陥 (未解決の問題 35。分割で切る置き場所の seed 45。Epoch の段 2 で直し、再現は
// test/multi-row-insert-after-split.test.ts へ移った)。
//
// 既知の未解決の欠陥 (placement-oracle.ts の KNOWN_OPEN) は、既定の実行では伏せる。伏せた数は最後の試験が確かめる
// (伏せた欠陥がもう起きないなら、その試験が落ちる)。OPEN=1 を付けると伏せない。そのときは、欠陥に当たる seed が落ちる。
//   npx vitest run --maxWorkers=2 test/placement-differential.test.ts
//   OPEN=1 npx vitest run --project sim test/placement-differential.test.ts
//   SEEDS=1..300 npx vitest run --project sim test/placement-differential.test.ts
import { describe, expect, it } from "vitest";
import { checkLockSeed, makeLockScript } from "./lock-across-split";
import { checkSeed, KNOWN_OPEN } from "./placement-oracle";
import { seedsOr } from "./sim";

const OPEN = Boolean(process.env.OPEN);
const DEFAULTS = Array.from({ length: 30 }, (_v, i) => i + 1);
const listed = KNOWN_OPEN.map((k) => `${k.id} (${k.how}, ${k.repro})`).join("; ");

describe(`transactions interleaved with other connections' writes give the same answers on every placement (${OPEN ? "known open defects included" : `excluded: ${listed}`})`, () => {
  const tally = { runs: 0, masked: {} as Record<string, number> };
  for (const seed of seedsOr(DEFAULTS)) {
    it(`seed ${seed}`, { timeout: 120_000 }, async () => {
      const r = await checkSeed(seed, { mask: !OPEN });
      tally.runs++;
      for (const [k, n] of Object.entries(r.masked)) tally.masked[k] = (tally.masked[k] ?? 0) + n;
      expect(r.divergences.slice(0, 6)).toEqual([]);
    });
  }
  it("still meets the known open defects it excludes", () => {
    // 伏せている欠陥が、既定の seed で実際に起きていることを見る。起きなくなったら、直ったか、検査がその形を作らなくなった。
    // 直ったなら KNOWN_OPEN から外す。seed を選んで流したときと OPEN=1 のときは、数えた実行が足りないので見ない。
    if (OPEN || tally.runs < DEFAULTS.length) return;
    for (const k of KNOWN_OPEN) if (k.how === "masked") expect(tally.masked[k.id] ?? 0, k.id).toBeGreaterThan(0);
  });
});

// ---- 生成器 8 (docs/design-refresh-across-move.md の「乱択の検査に足す生成器」。test/lock-across-split.ts) ----
//
// 悲観の取引が行 X (と X2) のロックを取り (書くか、まだない行を入れるか、BEGIN IMMEDIATE で読む)、X の範囲を動かし (分割のほか、鎖、範囲が
// 戻る形、一部だけが戻る形)、取引は別の行で働き続ける。別の接続が、取引の間と、取引が終わった後に X を書く。分割しない置き場所と比べるのは、
// 待たされたかどうかと、取引の文と COMMIT の結果と、最後の表である。pull の応答を止めて、その間に延長 (取引の文)、ROLLBACK、lease の切れた
// 後の延長、親の再起動、範囲表の取り替えを入れる実行、取引が放っておかれる実行、取引が最初の lease より長く働く実行、lease の切れた後の書き込みを
// 分割の前に入れる実行を含める。
// 伏せるのは 2 つの既知の欠陥である。1 つは、Worker が、動いた行ロックか溜めた書き込みのために取引の文と COMMIT を断った実行の、取引の手順と
// 最後の表の違い (lock-across-split.ts の WORKER_REFUSAL。書き込みの分け直し M23k と、行ロックを取って読んだ範囲の分け直し M23o が src/client/ に
// 入るまで)。もう 1 つは、2PC の prepare がロック読みのロックを確定の前に放し、取引の COMMIT が断られた実行の、COMMIT と最後の表の違い
// (RELEASED_AT_PREPARE。test/open/locked-read-released-at-prepare.test.ts。分割には依らない)。最後の試験が、どちらもまだ起きることを確かめる。
// OPEN=1 では伏せない。別の接続の書き込み (W と W2) の違い、置き場所に依らずに確かめること (更新の消失、ロックを取って読んだ行の書き込みの後の
// 確定、取引の後に残るロック、最後の表と結果の食い違い、終わらない転送、戻ってきたロックの転送) は、伏せない。
describe(`a transaction that holds a row lock across a split of the row's range, with another connection's writes (generator 8${OPEN ? "" : "; the transaction's own steps that the Worker refuses after the split, and the COMMITs that a 2PC prepare loses to a waiting writer, are counted, not reported"})`, () => {
  // 台本の形は 12 あり、seed を 12 で割った余りで決まる (lock-across-split.ts の LOCK_SHAPES)。既定の seed は、どの形も 2 回流す。
  const LOCK_DEFAULTS = Array.from({ length: 24 }, (_v, i) => i + 1);
  const lockTally = { runs: 0, masked: 0, maskedRuns: 0, released: 0, releasedRuns: 0, refusals: { wrote: 0, "read under a lock": 0 }, shapes: {} as Record<string, number> };
  for (const seed of seedsOr(LOCK_DEFAULTS)) {
    it(`seed ${seed}`, { timeout: 120_000 }, async () => {
      const r = await checkLockSeed(seed, { mask: !OPEN });
      lockTally.runs++;
      lockTally.masked += r.masked;
      if (r.masked > 0) lockTally.maskedRuns++;
      lockTally.released += r.releasedAtPrepare;
      if (r.releasedAtPrepare > 0) lockTally.releasedRuns++;
      lockTally.refusals.wrote += r.refusals.wrote;
      lockTally.refusals["read under a lock"] += r.refusals["read under a lock"];
      const s = makeLockScript(seed);
      const shape = `${s.shape} ${s.lock}${r.masked > 0 ? " (the Worker refused the transaction after the split)" : ""}${r.releasedAtPrepare > 0 ? " (a 2PC prepare released a locked read)" : ""}`;
      lockTally.shapes[shape] = (lockTally.shapes[shape] ?? 0) + 1;
      // 名前を付ける (付けないと、vitest は同じ文面の失敗をまとめ、最初の seed の違いだけを見せる)。
      expect(r.divergences.slice(0, 6), `seed ${seed}`).toEqual([]);
    });
  }
  it("still meets the known open defects it excludes (the Worker refuses a transaction whose locked or written rows moved; a 2PC prepare releases a locked read)", () => {
    if (lockTally.runs > 0) {
      console.info(`generator 8: ${lockTally.runs} runs, ${lockTally.masked} differences of the transaction's own steps masked in ${lockTally.maskedRuns} runs (the Worker's refusal); refused steps of the transaction in the split placement: ${JSON.stringify(lockTally.refusals)}; ${lockTally.released} differences masked in ${lockTally.releasedRuns} runs (a 2PC prepare released a locked read); ${JSON.stringify(lockTally.shapes)}`);
    }
    if (OPEN || lockTally.runs < LOCK_DEFAULTS.length) return;
    expect(lockTally.masked, "WORKER_REFUSAL").toBeGreaterThan(0);
    // 基準経路だけの実行 (REFERENCE) の既定の seed では、2PC の prepare がロック読みのロックを放す順にならない (seed 1 から 96 で 0)。
    if (!process.env.REFERENCE) expect(lockTally.released, "RELEASED_AT_PREPARE").toBeGreaterThan(0);
  });
});
