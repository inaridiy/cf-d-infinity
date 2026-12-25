// TCL テスト 1 本から、実行した順の SQL を取り出す。TCL の評価は extract.tcl、SQL の答えはここのメモリ上の SQLite が受け持つ。
import { spawn } from "node:child_process";
import { closeSync, openSync, renameSync, writeSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { formatSqliteReal, type SqlValue } from "../../src/value";
import { SqliteOracle } from "../oracle/sqlite-oracle";
import { numberParams, paramNames, scan, singleQuoteStrings, splitStatements } from "./sql-text";

export type WireValue = null | { i: string } | { r: number } | { t: string } | { b: string };
export type ScriptItem =
  | { k: "sql"; test: string; sql: string; params?: WireValue[]; err?: string; dqs?: true }
  | { k: "reset" }
  | { k: "skip"; test: string; why: string }
  | { k: "end"; why: string };

/** 1 ファイルから取り出す文の数の上限。大きな繰り返しを持つファイルは、ここで打ち切って数える。 */
const MAX_STATEMENTS = 8000;

// テストの SQLite は外部キーが既定で無効。D∞ が外部キーを受け付けるようになったら、既定を合わせてここを見直す。
export const openOracle = (): SqliteOracle => new SqliteOracle(":memory:", { enableForeignKeyConstraints: false });

/** 実行のたびに変わる値を、決まった値に置き換える。残すと、その先の全部の文が比べられなくなる。 */
export function fixRandom(sql: string, next: () => number): string {
  const toks = scan(sql);
  let out = "";
  let at = 0;
  for (let i = 0; i + 2 < toks.length; i++) {
    if (toks[i]!.upper === "RANDOM" && toks[i + 1]!.text === "(" && toks[i + 2]!.text === ")") {
      out += sql.slice(at, toks[i]!.start) + String(next());
      at = toks[i + 2]!.end;
    } else if (toks[i]!.upper === "RANDOMBLOB" && toks[i + 1]!.text === "(" && toks[i + 2]!.kind === "number" && toks[i + 3]?.text === ")") {
      const n = Math.min(Number(toks[i + 2]!.text), 2000);
      let hex = "";
      for (let k = 0; k < n; k++) hex += (next() & 255).toString(16).padStart(2, "0");
      out += sql.slice(at, toks[i]!.start) + `x'${hex}'`;
      at = toks[i + 3]!.end;
    }
  }
  return out + sql.slice(at);
}

const text = (v: SqlValue, nul: string): string => {
  if (v === null) return nul;
  if (v.tag === "int") return v.value.toString();
  if (v.tag === "real") return formatSqliteReal(v.value);
  if (v.tag === "text") return v.value;
  return new TextDecoder().decode(v.value);
};

export const unwire = (v: WireValue): SqlValue => {
  if (v === null) return null;
  if ("i" in v) return { tag: "int", value: BigInt(v.i) };
  if ("r" in v) return { tag: "real", value: v.r };
  if ("t" in v) return { tag: "text", value: v.t };
  return { tag: "blob", value: Uint8Array.from(Buffer.from(v.b, "hex")) };
};

/** TCL が整数と見た値。TCL だけが読める書き方 (0o17 など) は文字列のまま渡す。 */
function toInt(v: string): WireValue {
  try {
    return { i: String(BigInt.asIntN(64, BigInt(v))) };
  } catch {
    return { t: v };
  }
}

export async function extract(file: string, tclDir: string, out: string): Promise<void> {
  const fd = openSync(out + ".tmp", "w");
  const emit = (item: ScriptItem) => void writeSync(fd, JSON.stringify(item) + "\n");
  let oracle = openOracle();
  let count = 0;
  let seed = 12345;
  const next = () => (seed = (Math.imul(seed, 1103515245) + 12345) & 0x7fffffff);

  const child = spawn("tclsh", [join(tclDir, "extract.tcl"), join(tclDir, "prelude.tcl"), file, join(dirname(file), "../fts5")], {
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr.on("data", (d) => (stderr = (stderr + d).slice(-2000)));
  const reply = (...fields: string[]) =>
    child.stdin.write(fields.map((f) => "=" + Buffer.from(f, "utf8").toString("base64")).join(" ") + "\n");

  const evalSql = (test: string, sql: string, nul: string, bound: Map<string, WireValue>): string[] => {
    const sets: string[] = [];
    for (const raw of splitStatements(sql)) {
      if (++count > MAX_STATEMENTS) throw new Error("harness: statement limit");
      const numbered = numberParams(raw);
      const fixed = fixRandom(numbered.sql, next);
      const stmt = singleQuoteStrings(oracle.db, fixed);
      const params = numbered.names.map((n) => bound.get(n) ?? null);
      const item: ScriptItem = { k: "sql", test, sql: stmt };
      if (params.length) item.params = params;
      if (stmt !== fixed) item.dqs = true;
      try {
        const res = oracle.run(stmt, params.map(unwire));
        if (res.columns.length) {
          if (res.rows.length > 50_000) throw new Error("harness: result limit");
          sets.push(String(res.columns.length), String(res.rows.length), ...res.columns);
          for (const row of res.rows) for (const v of row) sets.push(text(v, nul));
        }
      } catch (e) {
        item.err = (e as Error).message;
        emit(item);
        throw e;
      }
      emit(item);
    }
    return sets;
  };

  let ended = "tclsh exited early";
  for await (const line of createInterface({ input: child.stdout })) {
    const f = line.split(" ").map((x) => Buffer.from(x.slice(1), "base64").toString("utf8"));
    if (f[0] === "params") reply("ok", ...paramNames(f[1]!));
    else if (f[0] === "eval") {
      const bound = new Map<string, WireValue>();
      for (let i = 4; i + 2 < f.length; i += 3) {
        const v = f[i + 2]!;
        bound.set(f[i]!, f[i + 1] === "i" ? toInt(v) : f[i + 1] === "r" ? { r: Number(v) } : f[i + 1] === "t" ? { t: v } : null);
      }
      try {
        reply("ok", ...evalSql(f[1]!, f[2]!, f[3]!, bound));
      } catch (e) {
        reply("err", (e as Error).message);
        if ((e as Error).message === "harness: statement limit") {
          ended = "statement limit";
          break;
        }
      }
    } else if (f[0] === "scalar") reply(text(oracle.queryScalar(f[1]!), ""));
    else if (f[0] === "reset") {
      oracle.close();
      oracle = openOracle();
      emit({ k: "reset" });
      reply("ok");
    } else if (f[0] === "skip") {
      emit({ k: "skip", test: f[1]!, why: f[2]!.slice(0, 300) });
      reply("ok");
    } else if (f[0] === "done") {
      ended = "done";
      break;
    }
  }
  child.kill();
  emit({ k: "end", why: ended === "tclsh exited early" ? `${ended}: ${stderr.trim().slice(0, 300)}` : ended });
  closeSync(fd);
  renameSync(out + ".tmp", out);
  oracle.close();
  if (process.env.TCL_DEBUG) console.error(basename(file), count, ended, stderr);
}
