// オンライン DDL (Q4) の不変条件を、クラスタの物理状態から直接調べる照合器。
//
// 索引の照合は DML の索引書込 (src/exec/dml.ts) とは別の実装 (src/meta/ddl-kv.ts の indexEntry) で期待値を作るので、
// 2 つの実装の食い違いも見つける。物理状態を直接読む照合は途中の適用を見ないよう、予約の残っていない静止した時点で呼ぶ。
// 書込の途中では、1 つの取引のスナップショットで同じ照合を行う (snapshotIndexDiffs)。

import type { CoprocessorPlanBase, IndexSchema, KvEntry, TableSchema, TxnHandle } from "../../src/contracts/phase1";
import { DATA_KIND_OVERFLOW, decodeDataKeyHeader, encodeDataTableSpan, encodeIndexTableSpan, encodeOverflowChunkKey } from "../../src/codec/key";
import { decodeRawRow, encodeRow, isToastPointer } from "../../src/codec/row";
import { assembleToastValue } from "../../src/codec/toast";
import { header, indexEntry } from "../../src/meta/ddl-kv";
import type { SimCluster } from "./sim-cluster";

const hex = (b: Uint8Array) => Buffer.from(b).toString("hex");

/** 全 Region の latest に残る行。墓標は value が null。 */
function latest<P extends CoprocessorPlanBase>(c: SimCluster<P>) {
  return c.meta.routes().flatMap((r) => c.region(r.regionId).store.exportPage(null, Infinity).latest);
}

/** 行の外に置かれた大きな値 (TOAST) を埋め戻した行。 */
function inlined(t: TableSchema, key: Uint8Array, value: Uint8Array, overflow: ReadonlyMap<string, Uint8Array>): Uint8Array {
  const raw = decodeRawRow(value);
  if (!raw.some(isToastPointer)) return value;
  const slot16 = decodeDataKeyHeader(key)!.slot16;
  return encodeRow(
    raw.map((v) =>
      isToastPointer(v)
        ? assembleToastValue(v, Array.from({ length: v.chunkCount }, (_, i) => overflow.get(hex(encodeOverflowChunkKey(t.tableId, slot16, v.blobId, i)))!))
        : v,
    ),
  );
}

/** Q4 の publicIndexExact。表の行から作り直した索引エントリと、実際に並ぶエントリを、値まで含めて突き合わせる。 */
function diff(
  t: TableSchema,
  index: IndexSchema,
  entries: Iterable<{ key: Uint8Array; value: Uint8Array | null }>,
  overflow: ReadonlyMap<string, Uint8Array> = new Map(),
) {
  const expected = new Map<string, string>();
  const actual = new Map<string, string>();
  for (const { key, value } of entries) {
    const h = header(key);
    if (!value || h?.tableId !== t.tableId) continue;
    if (h.indexId === index.indexId) actual.set(hex(key), hex(value));
    if (h.space !== "d" || h.indexId !== 0) continue;
    const entry = indexEntry(t, index, inlined(t, key, value, overflow));
    if (entry) expected.set(hex(entry.key), hex(entry.value));
  }
  return {
    entries: expected.size,
    missing: [...expected].filter(([k, v]) => actual.get(k) !== v).length,
    orphans: [...actual].filter(([k]) => !expected.has(k)).length,
  };
}
export function indexDiff<P extends CoprocessorPlanBase>(c: SimCluster<P>, table: string, name: string) {
  const t = c.meta.getCatalog().tablesByFoldedName.get(table)!;
  const overflow = new Map<string, Uint8Array>();
  for (const r of c.meta.routes())
    for (const { key, value } of c.region(r.regionId).store.exportPage(null, Infinity).overflowLatest ?? [])
      if (value) overflow.set(hex(key), value);
  return diff(t, t.indexes.find((i) => i.name === name)!, latest(c), overflow);
}
/**
 * 取引のスナップショットに見える行と、その版で公開中の全ての索引 (local・global・unique) を、1 件ずつ照合する。
 * d/ の行から g/ (一意の索引があれば u/) の索引までを 1 回の走査で読む。走査を分けると、書込が続く間は Read-Refresh に負け続けて終わらない。
 */
export async function snapshotIndexDiffs(tx: TxnHandle, table: string) {
  const t = tx.catalog.tablesByFoldedName.get(table)!;
  const entries: KvEntry[] = [];
  const last = t.indexes.some((i) => i.state === "public" && i.kind === "unique") ? "unique" : "global";
  const span = { startKey: encodeDataTableSpan(t.tableId).startKey, endKey: encodeIndexTableSpan(last, t.tableId).endKey };
  for await (const e of tx.scanKv(span)) entries.push(e);
  return t.indexes.filter((i) => i.state === "public").map((i) => ({ name: i.name, ...diff(t, i, entries) }));
}
export function publicIndexExact<P extends CoprocessorPlanBase>(c: SimCluster<P>, table: string, name: string) {
  const { missing, orphans } = indexDiff(c, table, name);
  return missing === 0 && orphans === 0;
}
/** 静止したクラスタで、指定した索引が物理的に持つエントリの (hex(key), hex(value)) 一覧を返す (SELECT との独立照合用)。 */
export function actualIndexEntries<P extends CoprocessorPlanBase>(c: SimCluster<P>, table: string, name: string): Map<string, string> {
  const t = c.meta.getCatalog().tablesByFoldedName.get(table)!;
  const index = t.indexes.find((i) => i.name === name)!;
  const out = new Map<string, string>();
  for (const { key, value } of latest(c)) {
    const h = header(key);
    if (value && h?.tableId === t.tableId && h.indexId === index.indexId) out.set(hex(key), hex(value));
  }
  return out;
}
/** カタログにない表か索引 (および TOAST オーバーフロー) のエントリ。DROP TABLE / DROP INDEX の掃除の後に残ってはならない。 */
export function strayEntries<P extends CoprocessorPlanBase>(c: SimCluster<P>) {
  const tables = c.meta.getCatalog().tablesById;
  const all = c.meta.routes().flatMap((r) => {
    const page = c.region(r.regionId).store.exportPage(null, Infinity);
    return [...page.latest, ...(page.overflowLatest ?? [])];
  });
  return all.filter(({ key, value }) => {
    const h = header(key);
    if (!value || !h) return false;
    const t = tables.get(h.tableId);
    return (
      !t ||
      (h.space !== "f" &&
        h.indexId !== 0 &&
        h.indexId !== DATA_KIND_OVERFLOW &&
        !t.indexes.some((i: IndexSchema) => i.indexId === h.indexId))
    );
  }).length;
}

/**
 * Q4 の f1WindowSafe を、RPC が 1 つ処理されるたびに調べる。SimCluster の onDelivered に渡して使う。
 *
 * 保持者は、公開中のカタログ、期限の内側にある Worker の写し、未決定の予約と、所有者の Region がまだ断らない最も古い版
 * (開いたままの取引がそこで読み書きし得る)。Region が先に開いた次の版は、公開されるまで誰も使えないので保持者ではない。
 * 非オンライン DDL は全 Region に前の版を一斉に締め切らせるので、それより前の版の写しは数えない。
 * あわせて、どの Region も公開中の版を受け付け、公開中の版より 2 つ以上先を開いていないことを確かめる。
 */
export class F1Watch {
  readonly violations: string[] = [];
  checks = 0;
  private floor = 0;
  private published?: { schemaEpoch: number; regionIds: string[] };

  check<P extends CoprocessorPlanBase>(c: SimCluster<P>, id: string, method: string) {
    const at = `${id} ${method}`;
    // カタログと経路が変わるのは MetaDO への要求のときだけ。
    if (id === "meta" || !this.published) {
      const { schemaEpoch, minSchemaEpoch } = c.meta.epochWindow();
      if (schemaEpoch === minSchemaEpoch) this.floor = schemaEpoch;
      this.published = { schemaEpoch, regionIds: c.meta.routes().map((r) => r.regionId) };
    }
    const { schemaEpoch, regionIds } = this.published;
    const held = [schemaEpoch];
    for (const regionId of regionIds) {
      const region = c.region(regionId);
      if (region.lifecycle === "retired" || region.lifecycle === "hydrating") continue;
      held.push(Math.min(region.minSchemaEpoch, schemaEpoch), ...region.preparedEpochs());
      if (region.schemaEpoch < schemaEpoch || region.schemaEpoch > schemaEpoch + 1)
        this.violations.push(`${at}: ${regionId} is at epoch ${region.schemaEpoch}, published ${schemaEpoch}`);
    }
    for (const w of c.workers) held.push(w.catalog.heldEpoch() ?? schemaEpoch);
    const live = held.filter((e) => e >= this.floor);
    const spread = Math.max(...live) - Math.min(...live);
    this.checks++;
    if (spread > 1) this.violations.push(`${at}: epochs ${[...new Set(live)].sort((a, b) => a - b).join()}`);
  }
  get safe() {
    return this.violations.length === 0;
  }
}
