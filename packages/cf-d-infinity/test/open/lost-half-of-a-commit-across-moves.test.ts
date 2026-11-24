// 未解決 (問題 85。重大): COMMIT が成功と答えた 2 行の書き込みのうち、1 行だけが消える (確定の原子性と、確定した書き込みの両方が破れる)。
//
// 生成器 27 (test/move-metamorphic.ts) を、作者が使っていない seed 301 から 900 で流して、seed 452 で見つけた (2026-11-24)。下の台本は、その
// 縮小である (6 単位から 2 単位、5 移動から 3 移動)。取引 u0 は、id 15 と 18 を +5 して COMMIT し、ok と答える。移動は 3 つ (split whole、
// chain half、return whole)、COMMIT の prepare の応答が 1 度だけ 550 ms 遅れる。移動なし (control) では 15 は 25、18 は 32。移動ありでは、18 は
// 32 で、15 は 20 のまま (更新が消える)。移動 3 つも、応答の遅れも、どれを外しても起きない (2026-11-24 に確かめた)。
//
// 移動には、範囲が前の持ち主へ戻る形 (return whole) がある。本番の入口 (autoscaler と /admin/split) が戻る移動を作れるかは、この時点では
// 確かめていない (計画書は「作れない」と書く)。原因は追っていない。持ち主は、移動をまたぐ phase 2 と intent の運び (不変条件 B と、
// 問題 79 の転送、問題 78 の決着と同じ場所) の可能性があるが、確かめていない。直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { runMoveMetamorphicScript, type MoveMetaScript } from "../move-metamorphic";

const SCRIPT = {"seed":452,"initialShards":2,"numClients":2,"skewMs":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"jitterMaxMs":0,"initialValues":[52,59,94,37,95,38,23,61,33,79,34,15,64,31,20,23,37,27,74,19],"activeKeys":[7,9,11,15,18,20],"units":[{"id":0,"client":0,"trigger":{"kind":"at","ms":221},"op":{"kind":"txn","driver":"baton","immediate":true,"stmts":[{"stmt":{"op":"multiWrite","ids":[15,18],"delta":5},"thinkMs":0}],"end":"COMMIT"}},{"id":1,"client":1,"trigger":{"kind":"afterStmt","unitId":0,"stmtIdx":0,"delayMs":180},"op":{"kind":"txn","driver":"object","immediate":false,"stmts":[{"stmt":{"op":"pointRead","id":7},"thinkMs":0}],"end":"ROLLBACK"}}],"moves":[{"id":0,"trigger":{"kind":"afterStmt","unitId":1,"stmtIdx":0,"delayMs":10},"kind":"return","whole":true,"sourcePick":0.25976607180200517,"focusKey":18},{"id":1,"trigger":{"kind":"afterStmt","unitId":0,"stmtIdx":0,"delayMs":0},"kind":"split","whole":true,"sourcePick":0.7679651048965752,"focusKey":7},{"id":2,"trigger":{"kind":"at","ms":30},"kind":"chain","whole":false,"sourcePick":0.2452935737092048,"focusKey":18}],"delays":[{"id":1,"methods":["prepare","commit"],"side":"reply","delayMs":550,"maxHits":1,"afterMs":124}],"drops":[],"restarts":[]} as unknown as MoveMetaScript;

describe("a committed two-row transaction, while its rows move three times", () => {
  it("keeps both rows, and the COMMIT answered ok", async () => {
    const r = await runMoveMetamorphicScript(SCRIPT);
    expect(r.moved.units[0]!.endOutcome).toBe("ok");
    const row = (rows: readonly unknown[][], id: number) => Number(rows.find((x) => Number(x[0]) === id)![2]);
    expect({ id15: row(r.moved.finalRows as unknown[][], 15), id18: row(r.moved.finalRows as unknown[][], 18) }).toEqual({ id15: 25, id18: 32 });
    expect({ id15: row(r.control.finalRows as unknown[][], 15), id18: row(r.control.finalRows as unknown[][], 18) }).toEqual({ id15: 25, id18: 32 });
  });
});
