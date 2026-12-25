// SQLite 本家の Tcl テストのうち、D∞ がすでに SQLite と一致しているファイルを流し、後戻りを見つける。
//
// ファイルは git に入れていない。`sh test/sqlite-tcl/fetch.sh` で取っていなければ飛ばす。全ファイルを流して原因ごとに
// 集計するのは `node test/sqlite-tcl/run.mjs`。
import { execFile } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { expect, it } from "vitest";

const dir = join(import.meta.dirname, "sqlite-tcl");
const CLEAN = [
  "atof1", "between", "boundary1", "boundary2", "cast", "expr", "func2", "minmax", "printf", "round1", "select2", "select8", "where2", "whereB",
  "collate1", "collate2", "date", "in3", "intpkey", "istrue", "join3", "join7", "joinA", "joinB", "joinC", "joinF", "joinH", "null", "orderbyA", "rowvalue4",
  "rowvalue9", "subquery2", "types2", "where3", "where4", "whereC", "window2", "window4", "window8",
];
const WRONG = /^(wrong-answer|wrong-error|crash|timeout|harness-error)$/;

it.skipIf(!existsSync(join(dir, ".src/VERSION")))(
  "SQLite の Tcl テスト: 一致しているファイルに違いが出ない",
  async () => {
    const out = mkdtempSync(join(tmpdir(), "dinf-sqlite-tcl-"));
    try {
      await promisify(execFile)(process.execPath, [join(dir, "run.mjs"), "--files", `^(${CLEAN.join("|")})$`, "--jobs", "2", "--out", out]);
      const wrong: string[] = [];
      for (const name of CLEAN) {
        const results = readFileSync(join(out, "results", `${name}.jsonl`), "utf8").trim().split("\n").map((l) => JSON.parse(l));
        expect(results.length, name).toBeGreaterThan(10);
        for (const r of results) if (WRONG.test(r.v)) wrong.push(`${name} #${r.n} ${r.v} ${r.key}: ${r.sql}`);
      }
      expect(wrong).toEqual([]);
    } finally {
      rmSync(out, { recursive: true, force: true });
    }
  },
  180_000,
);
