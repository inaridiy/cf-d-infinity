// 取引が読んだ区間の置き場 (src/txn/read-set.ts) の性質の検査。
//
// 区間を足す順と大きさを乱数で作り、まとめた後・広げた後の区間が次を満たすことを確かめる。
// - 足した区間を全部覆う (不変条件: 検証する範囲は、同じか広い)。
// - 始まりの順に並び、重ならない。
// - 広げた区間は、1 つの (表, 索引, slot) の中に収まる。足した区間がまたいでいなければ、またがない。
// - 間に Region の境目がある区間は、1 つにしない: 区間の中にある境目は、足した区間のどれかの中にある。
// - 行の外に置いた値 (TOAST) のチャンクだけの区間は、広げない。
// - 上限を守る: 数が上限を超えたまま残るのは、1 つにできる隣り合う区間が 1 組も無いときだけ。
// 陰性対照: 広げるときに端を落とす変異で、最初の性質が破れること。
//
//   READSET_SEEDS=7 npx vitest run test/read-set.test.ts

import { describe, expect, it } from "vitest";
import { KEY_PREFIX_DATA, KEY_PREFIX_FTS, KEY_PREFIX_GLOBAL_INDEX, compareBytes, concatBytes, encodeDataSlotPrefix, encodeOverflowChunkKey, isPureOverflowSpan, nextKeyAfter } from "../src/codec/key";
import { KEYSPACE_END, KEYSPACE_START, type KeySpan } from "../src/contracts/phase1";
import { MAX_READ_SPANS, ReadSet, normalize } from "../src/txn/read-set";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.READSET_SEEDS?.split(",").map(Number) ?? Array.from({ length: 40 }, (_, i) => i + 1);
const whole = { startKey: KEYSPACE_START, endKey: KEYSPACE_END };

/** 表 t の slot の kind (0 は行、1 は行と同じ slot に置く索引) の頭。 */
const head = (t: number, slot: number, kind: number) => {
  const h = encodeDataSlotPrefix(t, slot).slice();
  const out = new Uint8Array(10);
  out.set(h.subarray(0, 6));
  new DataView(out.buffer).setUint32(6, kind, false);
  return out;
};
/** 頭の後ろに、2 バイトの鍵を付ける。 */
const at = (h: Uint8Array, n: number) => concatBytes([h, Uint8Array.of(n >> 8, n & 255)]);
/** `g/` の索引の頭 (表 t の索引 x)。 */
const global = (t: number, x: number) => {
  const out = new Uint8Array(9);
  out[0] = KEY_PREFIX_GLOBAL_INDEX;
  const dv = new DataView(out.buffer);
  dv.setUint32(1, t, false);
  dv.setUint32(5, x, false);
  return out;
};
/** `f/` の頭 (表 t の全文検索の、項目の種類 kind)。 */
const fts = (t: number, kind: number) => {
  const out = new Uint8Array(6);
  out[0] = KEY_PREFIX_FTS;
  new DataView(out.buffer).setUint32(1, t, false);
  out[5] = kind;
  return out;
};
const covers = (spans: readonly KeySpan[], s: KeySpan) => {
  // spans は並んでいて重ならない。s の始まりから、隙間なく s の終わりまで届くか。
  let from = s.startKey;
  for (const x of spans) {
    if (compareBytes(x.endKey, from) <= 0) continue;
    if (compareBytes(x.startKey, from) > 0) return false;
    if (compareBytes(x.endKey, s.endKey) >= 0) return true;
    from = x.endKey;
  }
  return false;
};
const inside = (s: KeySpan, key: Uint8Array) => compareBytes(s.startKey, key) < 0 && compareBytes(key, s.endKey) < 0;

function run(seed: number, widenShort = false) {
  const rng = new SeededRng(seed * 7_919 + 5);
  const max = rng.pick([4, 8, 16, 64]);
  const heads = [head(1, 3, 0), head(1, 3, 1), head(1, 4, 0), head(2, 3, 0), global(1, 2), global(2, 1), fts(1, 2), fts(1, 3)];
  // Region の境目: slot の頭と、slot の途中。
  const borders = [head(1, 4, 0), at(head(1, 3, 0), rng.int(1, 2000)), at(head(2, 3, 0), rng.int(1, 2000)), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), at(fts(1, 2), rng.int(1, 2000))].sort(compareBytes);
  const set = new ReadSet({ max, whole, borders: () => borders, widenShort });
  const added: KeySpan[] = [];
  const blob = new Uint8Array(16);
  const violations: string[] = [];
  const add = (s: KeySpan) => {
    added.push(s);
    set.add(s);
  };
  const rounds = rng.int(1, 5);
  for (let round = 0; round < rounds; round++) {
    for (let i = rng.int(1, 3000); i > 0; i--) {
      const h = rng.pick(heads);
      const n = rng.int(0, 2000);
      const kind = rng.int(0, 100);
      if (kind < 55) add({ startKey: at(h, n), endKey: nextKeyAfter(at(h, n)) });
      else if (kind < 90) add({ startKey: at(h, n), endKey: at(h, n + rng.int(1, 30)) });
      // slot の全部。
      else if (kind < 93 && h[0] === KEY_PREFIX_DATA) add({ startKey: h, endKey: at(h, 65535) });
      // 行のチャンクだけの区間 (1 つのチャンクの点)。
      else if (kind < 97 && h[0] === KEY_PREFIX_DATA && h[9] === 0) {
        const chunk = encodeOverflowChunkKey(at(h, n), blob, rng.int(0, 3));
        add({ startKey: chunk, endKey: nextKeyAfter(chunk) });
      }
      // 2 つの頭をまたぐ区間 (表の走査)。
      else add({ startKey: at(heads[0]!, n), endKey: at(heads[2]!, n) });
    }
    const spans = set.spans();
    const original = normalize(added, whole);
    for (const [i, s] of spans.entries()) {
      if (i > 0 && compareBytes(spans[i - 1]!.endKey, s.startKey) > 0) violations.push("並んでいない、または重なっている");
      // 足した区間をまとめただけのものと同じなら、広げていない。
      if (original.some((o) => compareBytes(o.startKey, s.startKey) === 0 && compareBytes(o.endKey, s.endKey) === 0)) continue;
      // 広げた後に、頭をまたぐ区間が重なって足されると、合わせた区間もまたぐ。またいだのが足した区間なら、広げたせいではない。
      for (const h of heads) if (inside(s, h) && !original.some((o) => inside(o, h))) violations.push("広げた区間が、(表, 索引, slot) の境を越えた");
      if (isPureOverflowSpan(s)) violations.push("チャンクだけの区間を広げた");
      for (const b of borders) if (inside(s, b) && !original.some((o) => inside(o, b))) violations.push("間に Region の境目がある区間を 1 つにした");
      // チャンクだけの区間は、広げた区間に呑まれない (足した区間のどれかが、もともと覆っていたものを除く)。
      for (const o of original)
        if (isPureOverflowSpan(o) && compareBytes(s.startKey, o.startKey) <= 0 && compareBytes(o.endKey, s.endKey) <= 0) violations.push("チャンクだけの区間を、行の区間に入れた");
    }
    for (const o of original) if (!covers(spans, o)) violations.push("足した区間を覆っていない");
    // 1 つにできる組: どちらも同じ頭の中にあって、チャンクだけの区間でなく、間に Region の境目が無い。
    const within = (s: KeySpan) => (isPureOverflowSpan(s) ? undefined : heads.find((h) => [s.startKey, s.endKey].every((k) => k.length > h.length && compareBytes(k.subarray(0, h.length), h) === 0)));
    if (spans.length > max)
      for (const [i, b] of spans.entries()) {
        const a = spans[i - 1];
        if (a && within(a) && within(a) === within(b) && !borders.some((x) => compareBytes(a.endKey, x) <= 0 && compareBytes(x, b.startKey) <= 0)) violations.push("1 つにできる区間を残したまま、上限を超えた");
      }
  }
  return { violations: [...new Set(violations)], widened: set.widened, size: set.size, max };
}

describe("取引が読んだ区間の置き場", () => {
  // 種ごとに 1 つの試験にする (scripts/sweep.mjs と scripts/nightly.sh は、名前に seed の付いた試験だけを流す)。
  for (const seed of SEEDS)
    it(`seed ${seed}: まとめても広げても、足した区間を全部覆い、境を越えない`, () => {
      expect(run(seed).violations).toEqual([]);
    });

  it("乱択の区間は、広げる道を通っている", () => {
    expect(SEEDS.reduce((n, seed) => n + run(seed).widened, 0)).toBeGreaterThan(SEEDS.length);
  });

  it("陰性対照: 広げるときに端を落とすと、足した区間を覆わなくなる", () => {
    const found = SEEDS.filter((seed) => run(seed, true).violations.includes("足した区間を覆っていない"));
    expect(found.length).toBeGreaterThan(SEEDS.length / 2);
  });

  it("1 つの slot の中の区間は、上限の半分まで広げる。違う slot の区間は、1 つにならない", () => {
    const set = new ReadSet({ max: 100, whole, borders: () => [] });
    // 64 の slot に 10 個ずつ: 640 区間。
    for (let slot = 0; slot < 64; slot++) for (let n = 0; n < 10; n++) set.add({ startKey: at(head(1, slot, 0), n * 3), endKey: at(head(1, slot, 0), n * 3 + 1) });
    // 64 個より少なくはならない (slot の境を越えない)。全部の slot を 1 つずつにすると 64 個で、上限の半分 (50) には届かない。
    expect(set.spans().length).toBe(64);
    expect(set.widened).toBe(1);
  });

  it("上限は、30 文の取引 (1,920 区間) の 8 倍より大きい", () => {
    expect(MAX_READ_SPANS).toBeGreaterThanOrEqual(1_920 * 8);
  });
});
