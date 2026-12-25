// 取引の確定していない書込の持ち方 (src/txn/staged-writes.ts): 何万行も書いた取引でも、走査を開く計算が書込の数に比例しない。

import { expect, it } from "vitest";
import { bytesToHex, compareBytes } from "../src/codec/key";
import type { KeySpan, WriteOp } from "../src/contracts/phase1";
import { StagedWrites } from "../src/txn/staged-writes";
import { SeededRng } from "./sim/virtual-runtime";

it("書く・書き直す・消す・巻き戻すを混ぜても、1 件ずつ区間と比べた答えと同じ", () => {
  for (let seed = 1; seed <= 200; seed++) {
    const rng = new SeededRng(seed);
    const key = () => Uint8Array.from({ length: rng.int(1, 3) }, () => rng.int(0, 5));
    const staged = new StagedWrites();
    let model = new Map<string, WriteOp>();
    for (let step = 0; step < 60; step++) {
      if (rng.bool(0.03)) {
        staged.clear();
        model = new Map();
      }
      for (let i = rng.int(0, 4); i > 0; i--) {
        const op: WriteOp = rng.bool(0.3) ? { kind: "delete", key: key() } : { kind: "put", key: key(), value: Uint8Array.of(step) };
        staged.set(op);
        model.set(bytesToHex(op.key), op);
      }
      // 区間は、並んでいないことも、重なることも、空のこともある。
      const spans: KeySpan[] = Array.from({ length: rng.int(0, 4) }, () => ({ startKey: key(), endKey: key() }));
      const inside = [...model.values()]
        .filter((op) => spans.some((s) => compareBytes(op.key, s.startKey) >= 0 && compareBytes(op.key, s.endKey) < 0))
        .sort((a, b) => compareBytes(a.key, b.key));
      expect(staged.touches(spans)).toBe(inside.length > 0);
      expect(staged.within(spans)).toEqual(inside);
      expect(staged.within(spans, inside.length)).toEqual(inside);
      if (inside.length > 0) expect(staged.within(spans, inside.length - 1)).toBeNull();
      expect([...staged.values()]).toEqual([...model.values()]);
      const probe = bytesToHex(key());
      expect(staged.get(probe)).toEqual(model.get(probe));
      expect(staged.has(probe)).toBe(model.has(probe));
    }
  }
});
