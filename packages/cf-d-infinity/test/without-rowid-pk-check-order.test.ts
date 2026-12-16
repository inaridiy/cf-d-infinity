// 修正済み欠陥の回帰試験 (test/open/ から卒業。Phase 2 ゲート硬化 Track G3 `[SF-5]` で修正)。
//
// 不変条件 I5 (`ON CONFLICT` と一意制約のエラー表示の SQLite 一致)。持ち主: Executor の DML
// (`src/exec/dml.ts` の `constraintCheckOrder`) と共有契約 (`src/contracts/phase1.ts` の `pkConstraintOrder`)。
// SQLite は一意性を「制約索引を作った順の逆順」で検査し、最初の衝突が UPSERT 句の選択とエラー表示を決める。
// WITHOUT ROWID 表の主キーも索引の 1 つとしてこの順に入る。修正前の D∞ はカタログが主キーの作成位置を持たず、
// 主キーを常に最初に作ったものとして最後に検査したため、主キーを UNIQUE より後 (または間) に宣言した表で順が逆に
// なっていた。配置には依らない。
// 直し方: Binder が主キーの作成位置を `pkConstraintOrder` としてカタログに渡し、DML はその位置に主キーを挟んで
// 作成の逆順で検査する。単一列で型がちょうど INTEGER の主キーは SQLite が表の定義を閉じるときに索引にするので、
// 宣言位置に依らず全ての UNIQUE の後に作られる (列制約の DESC は除く)。

import { describe, expect, it } from "vitest";
import { onAll } from "./open/helpers";

/** 1 / 4 Region の結果が SQLite と同じで、SQLite の結果が期待した種類 (行かエラー) であることを確かめる。 */
async function expectSame(setup: readonly string[], query: string, kind: "rows" | "error" = "rows"): Promise<void> {
  const r = await onAll(setup, query);
  expect(kind === "rows" ? Array.isArray(r.sqlite) : typeof r.sqlite === "string").toBe(true);
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
}

it("主キーを UNIQUE の後に宣言した WITHOUT ROWID 表で、対象なし ON CONFLICT は主キーの衝突行を更新する", async () => {
  await expectSame(
    [
      "CREATE TABLE w2 (a INTEGER UNIQUE, k TEXT PRIMARY KEY, v) WITHOUT ROWID",
      "INSERT INTO w2 VALUES (10, 'k1', 'r1'), (20, 'k2', 'r2')",
      "INSERT INTO w2 VALUES (20, 'k1', 'x') ON CONFLICT DO UPDATE SET v = 'catch'",
    ],
    "SELECT a, k, v FROM w2 ORDER BY k",
  );
});

// 3 行 (10,k1,100) (20,k2,200) (30,k3,300) に対し、a・k・b がそれぞれ別の行と衝突する行を入れる。
// 最初に検査される制約が、更新される行 (対象なし DO UPDATE) とエラー表示 (ABORT) を決める。
const shapes: Record<string, string> = {
  "主キーが UNIQUE の前 (列制約)": "CREATE TABLE w (k TEXT PRIMARY KEY, a INTEGER UNIQUE, b INTEGER UNIQUE, v) WITHOUT ROWID",
  "主キーが 2 つの UNIQUE の間 (列制約)": "CREATE TABLE w (a INTEGER UNIQUE, k TEXT PRIMARY KEY, b INTEGER UNIQUE, v) WITHOUT ROWID",
  "主キーが UNIQUE の後 (列制約)": "CREATE TABLE w (a INTEGER UNIQUE, b INTEGER UNIQUE, k TEXT PRIMARY KEY, v) WITHOUT ROWID",
  "主キーが UNIQUE の間 (表制約)":
    "CREATE TABLE w (a INTEGER, k TEXT, b INTEGER, v, UNIQUE (a), PRIMARY KEY (k), UNIQUE (b)) WITHOUT ROWID",
  "主キーが列の UNIQUE と表の UNIQUE の後 (表制約)":
    "CREATE TABLE w (a INTEGER UNIQUE, k TEXT, b INTEGER, v, UNIQUE (b), PRIMARY KEY (k)) WITHOUT ROWID",
  // c は既定値 0 のまま入るので、複合主キー (k, c) は k が衝突するときだけ衝突する。
  "複合主キーが UNIQUE の間 (表制約)":
    "CREATE TABLE w (a INTEGER, k TEXT, b INTEGER, v, c INTEGER DEFAULT 0, UNIQUE (a), PRIMARY KEY (k, c), UNIQUE (b)) WITHOUT ROWID",
  // 単一列 INTEGER の主キーは宣言位置に依らず最後に作られ、最初に検査される。
  "INTEGER 主キーが UNIQUE の前 (列制約)": "CREATE TABLE w (k INTEGER PRIMARY KEY, a INTEGER UNIQUE, b INTEGER UNIQUE, v) WITHOUT ROWID",
  "INTEGER 主キー ASC が UNIQUE の前 (列制約)":
    "CREATE TABLE w (k INTEGER PRIMARY KEY ASC, a INTEGER UNIQUE, b INTEGER UNIQUE, v) WITHOUT ROWID",
  "INTEGER 主キー DESC が UNIQUE の前 (列制約。宣言位置で作られる)":
    "CREATE TABLE w (k INTEGER PRIMARY KEY DESC, a INTEGER UNIQUE, b INTEGER UNIQUE, v) WITHOUT ROWID",
  "INTEGER 主キー DESC が UNIQUE の間 (表制約。最後に作られる)":
    "CREATE TABLE w (a INTEGER, k INTEGER, b INTEGER, v, UNIQUE (a), PRIMARY KEY (k DESC), UNIQUE (b)) WITHOUT ROWID",
  "INT 主キーが UNIQUE の前 (INTEGER ちょうどでないので宣言位置)":
    "CREATE TABLE w (k INT PRIMARY KEY, a INTEGER UNIQUE, b INTEGER UNIQUE, v) WITHOUT ROWID",
};

describe.each(Object.entries(shapes))("%s", (_name, ddl) => {
  const integerKey = ddl.includes("k INTEGER");
  const key = (n: number) => (integerKey ? String(n) : `'k${n}'`);
  const setup = [ddl, `INSERT INTO w (a, k, b, v) VALUES (10, ${key(1)}, 100, 'r1'), (20, ${key(2)}, 200, 'r2'), (30, ${key(3)}, 300, 'r3')`];
  const triple = `(a, k, b, v) VALUES (20, ${key(1)}, 300, 'x')`;
  const pkTarget = ddl.includes("PRIMARY KEY (k, c)") ? "k, c" : "k";

  it("ABORT のエラー表示は最初に検査した制約", async () => {
    await expectSame(setup, `INSERT INTO w ${triple}`, "error");
  });

  it("対象なし DO UPDATE は最初に衝突した行を更新する", async () => {
    await expectSame(setup, `INSERT INTO w ${triple} ON CONFLICT DO UPDATE SET v = 'catch' RETURNING a, k, b, v`);
  });

  it("ON CONFLICT (a) の対象は主キーの位置に依らず先に検査する", async () => {
    await expectSame(setup, `INSERT INTO w ${triple} ON CONFLICT (a) DO UPDATE SET v = 'catch' RETURNING a, k, b, v`);
  });

  it("主キーを対象にした句の後に対象なしの句を置くと、主キーを先に検査する", async () => {
    await expectSame(
      setup,
      `INSERT INTO w ${triple} ON CONFLICT (${pkTarget}) DO UPDATE SET v = 'pk' ON CONFLICT DO UPDATE SET v = 'other' RETURNING a, k, b, v`,
    );
  });

  it("後から作った UNIQUE 索引は主キーより後に作られ、先に検査される", async () => {
    await expectSame(
      [...setup, "CREATE UNIQUE INDEX w_v ON w (v)"],
      `INSERT INTO w (a, k, b, v) VALUES (20, ${key(1)}, 300, 'r2') ON CONFLICT DO UPDATE SET v = 'catch' RETURNING a, k, b, v`,
    );
  });

  it("UPDATE が複数の制約で別々の行と衝突するときのエラー表示", async () => {
    await expectSame(setup, `UPDATE w SET a = 20, k = ${key(1)}, b = 300 WHERE a = 30`, "error");
  });
});
