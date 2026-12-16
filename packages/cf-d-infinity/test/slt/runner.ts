// sqllogictest 実行器 (標準 SLT 形式 + 厳密 SQLite 差分オラクル検証モード両対応)。
//
// - 標準モード: sqllogictest の型文字 (I/R/T)・ソート指定 (nosort/rowsort/valuesort)・
//   ラベル一致・MD5 ハッシュ (`N values hashing to <hex>`) を検証する。
// - 厳密差分モード (`strict: true` または `oracle` 指定): すべての statement / query を
//   `SqliteOracle` (`node:sqlite` + `readBigInts: true` + NUL 無損失取得) でも実行し、
//   全セルの `(typeof, value)` が 1 ビットの違いもなく一致することを検証する。

import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { formatSqliteReal, type SqlValue } from "../../src/value";
import {
  SqliteOracle,
  compareStrictResults,
  type OracleResult,
  type SqlEngine,
} from "../oracle/sqlite-oracle";

const FALLBACK_SLT_ROOT = "/home/inaridiy/newsqloncf/packages/cf-d-infinity/test/slt";

/** ローカル test/slt/ または共有作業元の test/slt/ から SLT 教材ファイルパスを解決する。 */
export function resolveSltPath(pathOrRelative: string): string {
  if (existsSync(pathOrRelative)) return pathOrRelative;
  const localCandidate = join(import.meta.dirname, pathOrRelative);
  if (existsSync(localCandidate)) return localCandidate;
  const fallbackCandidate = join(FALLBACK_SLT_ROOT, pathOrRelative);
  if (existsSync(fallbackCandidate)) return fallbackCandidate;
  throw new Error(
    `SLT fixture not found: "${pathOrRelative}" (checked ${localCandidate} and ${fallbackCandidate})`,
  );
}

export interface SltReport {
  statements: number;
  statementFailures: number;
  queries: number;
  passed: number;
  failed: number;
  strictMismatches: number;
  errors: Map<string, number>;
  samples: { sql: string; why: string }[];
}

export interface SltOptions {
  /** 実行するクエリ件数の上限 (未指定なら全件)。 */
  readonly limit?: number;
  /** 外部から渡す厳密差分オラクル。指定時は全 statement / query を突き合わせる。 */
  readonly oracle?: SqliteOracle;
  /** true のとき自動でインメモリ SqliteOracle を立ち上げて厳密差分検証する。 */
  readonly strict?: boolean;
  /** REAL の -0.0 と +0.0 を区別するか (厳密差分モード用)。 */
  readonly distinguishNegZero?: boolean;
}

/** sqllogictest 仕様に従って 1 セルを文字列表現へ整形する。 */
function formatSltCell(v: SqlValue, typeChar: string): string {
  if (v === null) return "NULL";
  if (v.tag === "blob") return "(blob)";

  if (typeChar === "I") {
    if (v.tag === "int") return v.value.toString();
    if (v.tag === "real") return Number.isFinite(v.value) ? String(Math.trunc(v.value)) : "0";
    const parsed = Number.parseFloat(v.value);
    return Number.isFinite(parsed) ? String(Math.trunc(parsed)) : "0";
  }

  if (typeChar === "R") {
    let n: number;
    if (v.tag === "int") n = Number(v.value);
    else if (v.tag === "real") n = v.value;
    else n = Number.parseFloat(v.value);
    return Number.isFinite(n) ? n.toFixed(3) : "0.000";
  }

  // 'T' (text)
  let s: string;
  if (v.tag === "int") s = v.value.toString();
  else if (v.tag === "real") s = formatSqliteReal(v.value);
  else s = v.value;

  if (s === "") return "(empty)";
  let out = "";
  for (let i = 0; i < s.length; i++) {
    const code = s.charCodeAt(i);
    out += code < 0x20 || code > 0x7e ? "@" : s[i]!;
  }
  return out;
}

const compareLex = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);

function hashSltFlat(flat: readonly string[]): string {
  return createHash("md5")
    .update(flat.map((v) => `${v}\n`).join(""))
    .digest("hex");
}

function normalizeSortMode(raw: string | undefined): "nosort" | "rowsort" | "valuesort" {
  if (raw === "rowsort" || raw === "valuesort") return raw;
  return "nosort";
}

export async function runSlt(
  pathOrRelative: string,
  engine: SqlEngine,
  opts: SltOptions = {},
): Promise<SltReport> {
  const fullPath = resolveSltPath(pathOrRelative);
  const lines = readFileSync(fullPath, "utf8").split(/\r?\n/);

  const ownedOracle = !opts.oracle && opts.strict ? new SqliteOracle() : undefined;
  const oracle = opts.oracle ?? ownedOracle;

  const report: SltReport = {
    statements: 0,
    statementFailures: 0,
    queries: 0,
    passed: 0,
    failed: 0,
    strictMismatches: 0,
    errors: new Map(),
    samples: [],
  };

  const recordFailure = (sql: string, why: string) => {
    const key = why.replace(/\d+/g, "N").slice(0, 70);
    report.errors.set(key, (report.errors.get(key) ?? 0) + 1);
    if (report.samples.length < 16) {
      report.samples.push({ sql: sql.slice(0, 200), why: why.slice(0, 200) });
    }
  };

  const labelHashes = new Map<string, { count: number; hash: string }>();

  let i = 0;
  let skip = false;
  // 長い教材を流す間も、100 件ごとにイベントループへ戻る。シミュレータは実時間のタスクを使わないので結果は変わらない。
  // 戻らないと、vitest の worker が親への RPC (onTaskUpdate) の答えを 60 秒以上受け取れず、全件の実行 (SLT_FULL=1) が
  // 試験の成否と関係なく「Timeout calling onTaskUpdate」で落ちる。
  let sinceYield = 0;
  const breathe = async () => {
    if (++sinceYield < 100) return;
    sinceYield = 0;
    await new Promise<void>((resolve) => setImmediate(resolve));
  };

  try {
    while (i < lines.length) {
      const line = lines[i]!.trim();
      i++;
      if (line === "" || line.startsWith("#")) continue;

      const directive = line.split("#")[0]!.trim();
      if (directive === "") continue;
      const [kw, ...rest] = directive.split(/\s+/);
      if (kw === "hash-threshold") continue;

      if (kw === "halt") {
        // `onlyif mssql` 等の直後の halt は他エンジン向けのため無視する。
        if (skip) {
          skip = false;
          continue;
        }
        break;
      }
      if (kw === "skipif") {
        if (rest[0] === "sqlite") skip = true;
        continue;
      }
      if (kw === "onlyif") {
        if (rest[0] !== "sqlite") skip = true;
        continue;
      }

      if (kw === "statement") {
        const body: string[] = [];
        while (i < lines.length && lines[i]!.trim() !== "") body.push(lines[i++]!);
        const sql = body.join("\n");
        if (skip) {
          skip = false;
          continue;
        }
        report.statements++;
        await breathe();
        const expectOk = rest[0] === "ok";

        let oracleErr: Error | null = null;
        if (oracle) {
          try {
            oracle.run(sql);
          } catch (e) {
            oracleErr = e as Error;
          }
        }

        let engineErr: Error | null = null;
        try {
          await engine.run(sql);
        } catch (e) {
          engineErr = e as Error;
        }

        if (expectOk && engineErr !== null) {
          report.statementFailures++;
          recordFailure(sql, `statement failed unexpectedly: ${engineErr.message}`);
        } else if (!expectOk && engineErr === null) {
          report.statementFailures++;
          recordFailure(sql, "statement should have failed");
        } else if (oracle && (engineErr === null) !== (oracleErr === null)) {
          report.statementFailures++;
          report.strictMismatches++;
          recordFailure(
            sql,
            `statement oracle mismatch: oracle=${oracleErr ? oracleErr.message : "ok"}, engine=${engineErr ? engineErr.message : "ok"}`,
          );
        }
        continue;
      }

      if (kw === "query") {
        const types = rest[0] ?? "";
        const sortMode = normalizeSortMode(rest[1]);
        const label = rest[2];
        const body: string[] = [];
        while (i < lines.length && lines[i]!.trim() !== "----" && lines[i]!.trim() !== "") {
          body.push(lines[i++]!);
        }
        const sql = body.join("\n");
        const expected: string[] = [];
        let hasSeparator = false;
        if (lines[i]?.trim() === "----") {
          hasSeparator = true;
          i++;
          while (i < lines.length && lines[i]!.trim() !== "") {
            expected.push(lines[i++]!.trim());
          }
        }
        if (skip) {
          skip = false;
          continue;
        }
        if (opts.limit !== undefined && report.queries >= opts.limit) continue;
        report.queries++;
        await breathe();

        let actual: OracleResult;
        try {
          actual = await engine.run(sql);
        } catch (e) {
          report.failed++;
          recordFailure(sql, `query error: ${(e as Error).message}`);
          continue;
        }

        // 1. 厳密 SQLite 差分オラクル照合 (有効時)
        let strictOk = true;
        if (oracle) {
          try {
            const oracleRes = oracle.run(sql);
            const cmp = compareStrictResults(oracleRes, actual, {
              sortMode,
              distinguishNegZero: opts.distinguishNegZero,
            });
            if (!cmp.ok) {
              strictOk = false;
              report.strictMismatches++;
              recordFailure(sql, `strict oracle mismatch: ${cmp.diff}`);
            }
          } catch (e) {
            strictOk = false;
            report.strictMismatches++;
            recordFailure(sql, `oracle error: ${(e as Error).message}`);
          }
        }

        // 2. 標準 sqllogictest 期待値 / ハッシュ / ラベル照合
        let formattedRows = actual.rows.map((row) =>
          row.map((v, colIdx) => formatSltCell(v, types[colIdx] ?? "T")),
        );
        if (sortMode === "rowsort") {
          formattedRows = formattedRows.sort((a, b) => compareLex(a.join("\0"), b.join("\0")));
        }
        let flat = formattedRows.flat();
        if (sortMode === "valuesort") {
          flat = [...flat].sort(compareLex);
        }

        let sltOk = true;
        let sltWhy = "";
        const hashLine =
          expected.length === 1
            ? /^(\d+) values hashing to ([0-9a-f]+)$/.exec(expected[0]!)
            : null;
        if (hashLine) {
          const actualHash = hashSltFlat(flat);
          const expectedCount = Number(hashLine[1]);
          const expectedHash = hashLine[2]!;
          if (flat.length !== expectedCount || actualHash !== expectedHash) {
            sltOk = false;
            sltWhy = `hash mismatch: expected ${expectedCount} values (${expectedHash}), got ${flat.length} values (${actualHash})`;
          }
        } else if (hasSeparator) {
          if (
            flat.length !== expected.length ||
            flat.some((val, idx) => val !== expected[idx])
          ) {
            sltOk = false;
            sltWhy = `values mismatch: expected [${expected.slice(0, 6).join(", ")}] (${expected.length}), got [${flat.slice(0, 6).join(", ")}] (${flat.length})`;
          }
        }

        if (sltOk && label) {
          const actualHash = hashSltFlat(flat);
          const prev = labelHashes.get(label);
          if (!prev) {
            labelHashes.set(label, { count: flat.length, hash: actualHash });
          } else if (prev.count !== flat.length || prev.hash !== actualHash) {
            sltOk = false;
            sltWhy = `label "${label}" mismatch: expected ${prev.count}/${prev.hash}, got ${flat.length}/${actualHash}`;
          }
        }

        if (strictOk && sltOk) {
          report.passed++;
        } else {
          report.failed++;
          if (!sltOk) recordFailure(sql, sltWhy);
        }
      }
    }
  } finally {
    ownedOracle?.close();
  }

  return report;
}
