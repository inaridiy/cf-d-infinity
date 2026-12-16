// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I5 (`ON CONFLICT` と一意制約のエラー表示の SQLite 一致)。持ち主: Executor の DML
// (`src/exec/dml.ts` の `constraintCheckOrder`) と共有契約 (`src/contracts/phase1.ts`)。
// SQLite は一意性を「制約索引を作った順の逆順」で検査し、最初の衝突が UPSERT 句の選択とエラー表示を決める。
// WITHOUT ROWID 表の主キーも索引の 1 つとしてこの順に入るが、D∞ の主キーは d/ キーで、カタログ
// (`TableSchema`) は主キーが UNIQUE 制約の前後どちらで宣言されたかを持たない。D∞ は主キーを先に宣言した
// ふつうの形に合わせて最後に検査するため、主キーを UNIQUE より後に宣言した表では順が逆になる。配置には依らない。
// 直すには契約に主キーの検査位置 (作成順) を足す必要がある。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

it("主キーを UNIQUE の後に宣言した WITHOUT ROWID 表で、対象なし ON CONFLICT は主キーの衝突行を更新する", async () => {
  const r = await onAll(
    [
      "CREATE TABLE w2 (a INTEGER UNIQUE, k TEXT PRIMARY KEY, v) WITHOUT ROWID",
      "INSERT INTO w2 VALUES (10, 'k1', 'r1'), (20, 'k2', 'r2')",
      "INSERT INTO w2 VALUES (20, 'k1', 'x') ON CONFLICT DO UPDATE SET v = 'catch'",
    ],
    "SELECT a, k, v FROM w2 ORDER BY k",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
