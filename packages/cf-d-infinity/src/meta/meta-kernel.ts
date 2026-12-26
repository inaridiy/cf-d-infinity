import { compareBytes, decodeDataKeyHeader, rowStartOf, STORAGE_LAYOUT } from "../codec/key";
import {
  type BoundTable,
  EXPR_COLUMN_ID,
  KEYSPACE_END,
  KEYSPACE_START,
  REGION_ID_RE,
  type CatalogDdlMutation,
  type CatalogSnapshot,
  type ColumnSchema,
  type IndexColumnSpec,
  type IndexSchema,
  type KeySpan,
  type NewColumnSpec,
  type NewIndexColumnRef,
  type PhysicalSlotSchema,
  type RegionDescriptor,
  type SchemaState,
  type TableSchema,
  type TriggerSchema,
  type ViewSchema,
} from "../contracts/phase1";
import {
  ConflictError,
  DatabaseRestoringError,
  NotOwnerError,
  RetryableSplitError,
  SqlError,
  StaleSchemaError,
  StorageLayoutError,
  UnsupportedError,
} from "../errors";
import type { Clock, HlcBytes } from "../hlc";
import { dropColumn, renameColumn, renameTable, type SchemaDefinitions } from "../sql/alter-schema";
import { isStillBound } from "../sql/bound-table";
import {
  addColumnText,
  columnCheckCount,
  completeDefinitions,
  nextSchemaRowid,
  tableText,
} from "../sql/schema-text";
import { DDL_WAITING_TTL_MS, SPLIT_COOLDOWN_MS, SPLIT_RETRY_DELAYS_MS, SplitYieldError, type SplitTiming } from "../split/split-policy";
import type { SqliteKvBackend } from "../storage/backend";
import { applyAffinity, asciiFold, INT64_MAX } from "../value";

export interface CatalogState {
  schemaEpoch: number;
  /** 全 Region がこれより前の版を締め切った epoch。オンライン DDL の間だけ schemaEpoch より 1 小さい (Q4)。 */
  minSchemaEpoch: number;
  nextTableId: number;
  nextIndexId: number;
  tables: TableSchema[];
  views?: readonly ViewSchema[];
  triggers?: readonly TriggerSchema[];
  userVersion?: number;
  applicationId?: number;
}

// カタログ既定値の int64、BLOB、非有限実数、負のゼロを JSON で失わない。バックアップの目録もこの形でカタログを運ぶ。
export function serialize(data: unknown) {
  return JSON.stringify(data, (_, v) => {
    if (typeof v === "bigint") return { $int: String(v) };
    if (v instanceof Uint8Array) return { $bytes: [...v] };
    if (typeof v === "number" && (!Number.isFinite(v) || Object.is(v, -0)))
      return { $real: Object.is(v, -0) ? "-0" : String(v) };
    return v;
  });
}
export function deserialize<T>(text: string): T {
  // 値ごとに関数を呼ぶ読み方は、表の数に比例して DDL を遅くする。印の付いた値がなければ要らない。
  if (!/"\$(int|bytes|real)"/.test(text)) return JSON.parse(text) as T;
  return JSON.parse(text, (_, v) => {
    if (v && typeof v === "object") {
      if ("$int" in v) return BigInt(v.$int);
      if ("$bytes" in v) return new Uint8Array(v.$bytes);
      if ("$real" in v) return Number(v.$real);
    }
    return v;
  });
}

export function snapshot(state: CatalogState): CatalogSnapshot {
  return {
    schemaEpoch: state.schemaEpoch,
    tablesById: new Map(state.tables.map((t) => [t.tableId, t])),
    tablesByFoldedName: new Map(state.tables.map((t) => [asciiFold(t.name), t])),
    ...(state.views?.length ? { viewsByFoldedName: new Map(state.views.map((v) => [asciiFold(v.name), v])) } : {}),
    ...(state.triggers?.length ? { triggers: state.triggers } : {}),
    ...(state.userVersion !== undefined ? { userVersion: state.userVersion } : {}),
    ...(state.applicationId !== undefined ? { applicationId: state.applicationId } : {}),
  };
}
/** 索引と主キーの列の指定を、表の物理の位置に直す。 */
export function resolveIndexColumns(columns: readonly ColumnSchema[], refs: readonly NewIndexColumnRef[]): IndexColumnSpec[] {
  return refs.map(({ columnName, expr, dir, collation }) => {
    if (expr) return { slotIndex: -1, columnId: EXPR_COLUMN_ID, dir, collation, expr };
    const col = columns.find((c) => asciiFold(c.name) === asciiFold(columnName));
    if (!col) throw new SqlError("no such column: " + columnName);
    return { slotIndex: col.slotIndex, columnId: col.columnId, dir, collation };
  });
}

function column(spec: NewColumnSpec, columnId: number, slotIndex: number) {
  if (columnId > 0xffff_ffff) throw new SqlError("catalog ID exhausted");
  const defaultValue = applyAffinity(spec.defaultValue, spec.affinity);
  return {
    logical: { ...spec, columnId, slotIndex, defaultValue },
    physical: { columnId, slotIndex, dropped: false, defaultValue },
  };
}

/** state に op を施し、変わったかどうかを返す。できない変更なら、state を変えずに投げる。 */
export function mutate(state: CatalogState, op: CatalogDdlMutation, faults: MetaFaults = {}): boolean {
  const tables = completeDefinitions(state.tables);
  const same = (a: string, b: string) => asciiFold(a) === asciiFold(b);
  const find = (name: string) => tables.find((t) => same(t.name, name));
  // 制約索引は不変 ID で識別する。改名前の表名を含む内部名は利用者の名前を占有しない。
  const userIndex = (i: IndexSchema) => (i.origin ?? "user") === "user";
  const owner = (name: string) => tables.find((t) => t.indexes.some((i) => userIndex(i) && same(i.name, name)));
  const views = state.views ?? [];
  const triggers = state.triggers ?? [];
  const others = [...views, ...triggers];
  const findView = (name: string) => views.find((v) => same(v.name, name));
  /** 新しい定義の名前が使われていれば、SQLite と同じ文言で投げる。 */
  const assertFree = (name: string) => {
    if (findView(name)) throw new SqlError(`view ${name} already exists`);
    if (find(name)) throw new SqlError(`table ${name} already exists`);
    if (owner(name)) throw new SqlError(`there is already an index named ${name}`);
  };
  const table = (name: string) => {
    const match = find(name);
    if (!match) throw new SqlError("no such table: " + name);
    return match;
  };
  const replace = (t: TableSchema, patch: Partial<TableSchema>) => {
    tables[tables.indexOf(t)] = { ...t, ...patch };
  };
  /** 束縛した後に表の列が変わっていれば、新しい版で束縛し直させる。列に束縛した式を持つ変更は、束縛した表の形を必ず伴う。 */
  const assertBound = (t: TableSchema, bound: BoundTable | undefined, hasExprs: boolean) => {
    if (bound ? !isStillBound(t, bound) : hasExprs) throw new StaleSchemaError(Math.max(0, state.schemaEpoch - 1), state.schemaEpoch);
  };
  /** 他の定義にも及ぶ変更の結果を取り込む。 */
  const redefine = (defs: SchemaDefinitions) => {
    tables.splice(0, tables.length, ...defs.tables);
    if (views.length > 0) state.views = defs.views;
    if (triggers.length > 0) state.triggers = defs.triggers;
  };
  switch (op.kind) {
    case "create_table": {
      if (op.ifNotExists && (find(op.name) || findView(op.name))) return false;
      assertFree(op.name);
      const schemaRowid = nextSchemaRowid(tables, others);
      const dropped = faults.reuseTableId
        ? Array.from({ length: state.nextTableId - 1 }, (_, i) => i + 1).find((id) => !tables.some((t) => t.tableId === id))
        : undefined;
      const tableId = dropped ?? state.nextTableId++;
      const physicalSlots: PhysicalSlotSchema[] = [];
      if (op.rowidMode === "hidden_rowid")
        physicalSlots.push({ slotIndex: 0, columnId: 0, dropped: false, defaultValue: null });
      const columns = op.columns.map((col, i) => {
        const { logical, physical } = column(col, i + 1, physicalSlots.length);
        physicalSlots.push(physical);
        return logical;
      });
      if (new Set(columns.map((c) => asciiFold(c.name))).size !== columns.length)
        throw new SqlError("duplicate column name");
      const pkColumns: IndexColumnSpec[] =
        op.rowidMode === "hidden_rowid"
          ? [{ columnId: 0, slotIndex: 0, dir: "ASC", collation: "BINARY" }]
          : resolveIndexColumns(columns, op.pkColumns);
      const indexes: IndexSchema[] = [];
      for (const index of op.uniqueIndexes) {
        const origin = index.origin ?? "user";
        if (origin === "user" && (find(index.name) || owner(index.name) || same(index.name, op.name) ||
            indexes.some((i) => userIndex(i) && same(i.name, index.name))))
          throw new SqlError("duplicate index name");
        indexes.push({
          indexId: state.nextIndexId++,
          tableId,
          name: index.name,
          kind: index.kind,
          origin,
          state: "public",
          keyColumns: resolveIndexColumns(columns, index.columns),
          schemaRowid: schemaRowid + 1 + indexes.length,
          ...(index.onConflict ? { onConflict: index.onConflict } : {}),
        });
      }
      const created: TableSchema = {
        tableId,
        name: op.name,
        rowidMode: op.rowidMode,
        pkColumns,
        columns,
        physicalSlots,
        indexes,
        ...(op.pkConstraintOrder !== undefined ? { pkConstraintOrder: op.pkConstraintOrder } : {}),
        ...(op.checks?.length ? { checks: op.checks } : {}),
        ...(op.pkOnConflict ? { pkOnConflict: op.pkOnConflict } : {}),
        ...(op.strict ? { strict: true } : {}),
        ...(op.fts !== undefined ? { fts: op.fts } : {}),
        schemaRowid,
      };
      tables.push({ ...created, sql: op.sql ?? tableText(created) });
      break;
    }
    case "drop_table": {
      const view = findView(op.name);
      if (view) throw new SqlError(`use DROP VIEW to delete view ${view.name}`);
      if (op.ifExists && !find(op.name)) return false;
      const t = table(op.name);
      tables.splice(tables.indexOf(t), 1);
      if (triggers.length > 0) state.triggers = triggers.filter((x) => x.tableId !== t.tableId);
      break;
    }
    case "renew_table": {
      const t = table(op.name);
      if (t.tableId !== op.tableId) throw new StaleSchemaError(Math.max(0, state.schemaEpoch - 1), state.schemaEpoch);
      // 索引は自分の表の tableId も持つ。いまは索引を持てない FTS5 の表だけが使うので、索引のある表は断る。
      if (t.indexes.length > 0) throw new SqlError("table has indexes: " + op.name);
      replace(t, { tableId: state.nextTableId++ });
      break;
    }
    case "rename_table": {
      const view = findView(op.oldName);
      if (view) throw new SqlError(`view ${view.name} may not be altered`);
      const t = table(op.oldName);
      if (t.fts && t.columns.some((c) => same(c.name, op.newName))) {
        throw new SqlError("vtable constructor failed: " + op.newName);
      }
      // SQLite と同じく、大文字小文字だけを替える改名も断る。
      if (find(op.newName) || owner(op.newName) || findView(op.newName))
        throw new SqlError("there is already another table or index with this name: " + op.newName);
      redefine(renameTable({ tables, views, triggers }, t, op.newName));
      break;
    }
    case "rename_column": {
      const view = findView(op.tableName);
      if (view) throw new SqlError(`cannot rename columns of view "${view.name}"`);
      redefine(renameColumn({ tables, views, triggers }, table(op.tableName), op.oldName, op.newName, op.quoted));
      break;
    }
    case "drop_column": {
      const view = findView(op.tableName);
      if (view) throw new SqlError(`cannot drop column from view "${view.name}"`);
      redefine(dropColumn({ tables, views, triggers }, table(op.tableName), op.columnName));
      break;
    }
    case "add_column": {
      if (findView(op.tableName)) throw new SqlError("Cannot add a column to a view");
      const t = table(op.tableName);
      if (t.fts) throw new SqlError("virtual tables may not be altered");
      assertBound(t, op.boundTo, !!op.checks?.length || op.column.generated !== undefined);
      if (t.columns.some((c) => same(c.name, op.column.name)))
        throw new SqlError("duplicate column name: " + op.column.name);
      const columnId = t.physicalSlots.reduce((max, slot) => Math.max(max, slot.columnId), 0) + 1;
      const { logical, physical } = column(op.column, columnId, t.physicalSlots.length);
      const added: TableSchema = {
        ...t,
        columns: [...t.columns, logical],
        physicalSlots: [...t.physicalSlots, physical],
        ...(op.checks?.length ? { checks: (t.checks ?? []).toSpliced(columnCheckCount(t.sql!), 0, ...op.checks) } : {}),
      };
      replace(t, { ...added, sql: op.columnSql !== undefined ? addColumnText(t.sql!, op.columnSql) : tableText(added) });
      break;
    }
    case "create_index": {
      // SQLite は同名の表があれば IF NOT EXISTS でも失敗する (索引が既にあるときだけ黙って成功する)。
      if (find(op.name) || findView(op.name)) throw new SqlError(`there is already a table named ${op.name}`);
      if (owner(op.name)) {
        if (op.ifNotExists) return false;
        throw new SqlError(`index ${op.name} already exists`);
      }
      const t = table(op.tableName);
      if (t.fts) throw new SqlError("virtual tables may not be indexed");
      assertBound(t, op.boundTo, op.whereExpr !== undefined || op.columns.some((c) => c.expr !== undefined));
      replace(t, {
        indexes: [
          ...t.indexes,
          {
            indexId: state.nextIndexId++,
            tableId: t.tableId,
            name: op.name,
            kind: op.kind_,
            origin: "user",
            state: "public",
            keyColumns: resolveIndexColumns(t.columns, op.columns),
            ...(op.whereExpr !== undefined ? { whereExpr: op.whereExpr } : {}),
            ...(op.sql !== undefined ? { sql: op.sql } : {}),
            schemaRowid: nextSchemaRowid(tables, others),
            ...(op.whereText !== undefined ? { whereText: op.whereText } : {}),
          },
        ],
      });
      break;
    }
    case "drop_index": {
      const t = owner(op.name);
      if (!t) {
        if (tables.some((t) => t.indexes.some((i) => !userIndex(i) && same(i.name, op.name))))
          throw new SqlError("index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped");
        if (op.ifExists) return false;
        throw new SqlError("no such index: " + op.name);
      }
      replace(t, { indexes: t.indexes.filter((i) => !userIndex(i) || !same(i.name, op.name)) });
      break;
    }
    case "create_view": {
      if (op.ifNotExists && (find(op.name) || findView(op.name))) return false;
      assertFree(op.name);
      state.views = [...views, { name: op.name, sql: op.sql, schemaRowid: nextSchemaRowid(tables, others) }];
      break;
    }
    case "drop_view": {
      const existing = find(op.name);
      if (existing) throw new SqlError(`use DROP TABLE to delete table ${existing.name}`);
      if (!findView(op.name)) {
        if (op.ifExists) return false;
        throw new SqlError("no such view: " + op.name);
      }
      state.views = views.filter((v) => !same(v.name, op.name));
      break;
    }
    case "create_trigger": {
      const target = find(op.tableName);
      const view = findView(op.tableName);
      if (/^sqlite_(temp_)?(master|schema)$/i.test(op.tableName)) throw new SqlError("cannot create trigger on system table");
      if (!target && !view) throw new SqlError(`no such table: main.${op.tableName}`);
      if (target?.fts) throw new SqlError("cannot create triggers on virtual tables");
      if (triggers.some((x) => same(x.name, op.name))) {
        if (op.ifNotExists) return false;
        throw new SqlError(`trigger ${op.name} already exists`);
      }
      if (view && op.time !== "INSTEAD OF") throw new SqlError(`cannot create ${op.time} trigger on view: ${op.tableName}`);
      if (view) throw new UnsupportedError("INSTEAD OF trigger");
      if (op.time === "INSTEAD OF") throw new SqlError(`cannot create INSTEAD OF trigger on table: ${op.tableName}`);
      state.triggers = [...triggers, { name: op.name, sql: op.sql, schemaRowid: nextSchemaRowid(tables, others), tableId: target!.tableId }];
      break;
    }
    case "drop_trigger": {
      if (!triggers.some((x) => same(x.name, op.name))) {
        if (op.ifExists) return false;
        throw new SqlError(`no such trigger: ${op.name}`);
      }
      state.triggers = triggers.filter((x) => !same(x.name, op.name));
      break;
    }
    case "set_header": {
      if ((state[op.field] ?? 0) === op.value) return false;
      state[op.field] = op.value;
      break;
    }
  }
  state.tables = tables;
  if (state.nextTableId > 0x1_0000_0000 || state.nextIndexId > 0x1_0000_0000)
    throw new SqlError("catalog ID exhausted");
  state.minSchemaEpoch = ++state.schemaEpoch;
  return true;
}

/**
 * 進行中か、終わったオンライン DDL (Q4)。対象の索引 1 本の状態を 1 epoch ずつ進める。
 * 協調側は何も覚えない。この記録と各 Region の状態だけから、どの協調側がどこからでも続けられる。
 */
export interface OnlineDdlJob {
  readonly jobId: string;
  /** 依頼された変更。途中で諦めた文が送り直されたことを見分ける。 */
  readonly request: string;
  readonly direction: "build" | "remove";
  readonly index: IndexSchema;
  /** 公開済みの索引の状態と、それを公開した epoch。 */
  readonly state: SchemaState;
  readonly epoch: number;
  /** 走査が索引のキーへ書く時刻。backfill では読む表の時刻 S、掃除ではエントリを消す時刻。 */
  readonly snapshotTs?: HlcBytes;
  /** 走査の続きの位置。これより前のキーは処理を終えている。 */
  readonly cursor?: Uint8Array;
  /** この状態で行う走査 (reorg の backfill、absent の掃除) を終えた。 */
  readonly scanned: boolean;
  readonly done: boolean;
  /** 索引を作れないと分かって取りやめた理由。 */
  readonly failure?: DdlFailure;
}
/** 何度やり直しても索引を作れない理由。大きすぎるエントリ、一意索引の値の重複、または部分索引述語の評価誤り。 */
export interface DdlFailure {
  readonly code: "resource" | "constraint" | "eval";
  readonly message: string;
}
const NEXT_STATE: Record<OnlineDdlJob["direction"], Partial<Record<SchemaState, SchemaState>>> = {
  build: { absent: "delete_only", delete_only: "write_only", write_only: "reorg", reorg: "public" },
  remove: { public: "write_only", reorg: "write_only", write_only: "delete_only", delete_only: "absent" },
};
/** 表を走査し終えるまで次へ進めない状態か。 */
export function needsScan({ direction, state, scanned, snapshotTs }: OnlineDdlJob): boolean {
  return !scanned && (direction === "build" ? state === "reorg" : state === "absent" || snapshotTs !== undefined);
}
export const ddlRequest = (op: CatalogDdlMutation) => serialize(op);

/** カタログの借用の申請。期限は、申請を受けた MetaDO の時計で測る。 */
export interface CatalogLeaseRequest {
  readonly workerId: string;
  readonly ttlMs: number;
}

/**
 * もう誰も引けない表 tableId の全キーの掃除。tableId は使い回さないので、どの DDL とも並行してよい。
 * sweepTs は DROP の確定時刻で、表の全ての版より後。cursor より前のキーは消し終えている。
 */
export interface TableSweep {
  readonly tableId: number;
  /** null は、公開しないまま中止した表 (Q9)。全 Region が中止を記録しているので、Region ごとの今の時刻で消してよい。 */
  readonly sweepTs: HlcBytes | null;
  readonly cursor: Uint8Array | null;
}

/** 取引の中の DDL を反映した、まだ公開していない版 (Q9)。candidate は確定のときに公開する中身。 */
export interface StagedCatalog {
  readonly candidate: string;
  readonly catalog: CatalogSnapshot;
}

export interface MetaFaults {
  /** Q3: 同じ親・epoch への二重予約を拒まない。 */
  duplicateSplit?: boolean;
  /** Q11: 境目に指されたキーを、行の頭へ切り下げない (行とその TOAST のチャンクの間に境目が入る)。 */
  splitInsideRow?: boolean;
  /** Q7: 予約中の Split と DDL を排他しない。 */
  ddlIgnoresSplit?: boolean;
  /** Q4: 索引を作るとき、absent から write_only へ直接進む。 */
  skipDeleteOnly?: boolean;
  /** Q4: 直前の epoch の保持者を待たずに次の版を公開する。 */
  twoStepEpochDrift?: boolean;
  /** Q4: DROP した表の tableId を、次に作る表に使う。 */
  reuseTableId?: boolean;
  /** Q4: 索引を外すとき、absent を待たず delete_only (write_only 保持者が残る間) に掃除する。 */
  sweepBeforeAbsent?: boolean;
  /** Q9: 取引の中の DDL を、確定を待たずにそのつど公開する。 */
  leakUncommittedDdl?: boolean;
  /** Q9: 取引の中の DDL とオンライン DDL を、pending_ddl で排他にしない。 */
  concurrentDdlRace?: boolean;
  /** Q12: 使われたことのあるデータベースへの復元も、別のバックアップの復元の途中からの復元も断らない。 */
  restoreIntoUsedPrefix?: boolean;
  /** Q12: 復元を公開するときに、rowid の採番を戻さない。 */
  restoreDropsCounter?: boolean;
  /** Q3b: 同じ Region の希望が届くたびに、試行の数と待ちを最初に戻す。 */
  rewishResetsBackoff?: boolean;
  /** Q3b: 経路の公開で親の希望を消さず、経路にない Region の希望も受け取る。 */
  keepWishOfRetired?: boolean;
  /** Q3b: DDL に譲って書き出しを捨てた回を、試行に数えない。 */
  yieldNotCounted?: boolean;
  /** Q3b: 中止を決めても、捨てた試行を数えず、運用者の希望も決着させない。 */
  abortNotCounted?: boolean;
  /** Q3b: 中止で決着した運用者の希望を、同じ splitId の呼び直しでもう一度開く。 */
  operatorRetriesSameId?: boolean;
}
export interface MetaOptions {
  /** カタログの借用の期限を測る時計。取引の時刻には使わない。 */
  clock: Clock;
  faults?: MetaFaults;
  /** Split のやり直しの間隔 (省けば split-policy.ts の既定)。 */
  splitTiming?: SplitTiming;
}
/** 復元の始めに MetaDO へ渡すもの。どれもバックアップの目録から取る。 */
export interface RestoreRequest {
  readonly backupId: string;
  /** 目録のオブジェクトの SHA-256。続きを進める者が、同じ目録から読んでいることを確かめる。 */
  readonly manifestSha256: string;
  readonly pinTs: HlcBytes;
  /** 目録が持つ CatalogState (serialize した形)。 */
  readonly catalog: string;
  readonly rowids: readonly (readonly [tableId: number, last: string])[];
  /** 復元先の Region の区間。キー順で、全キー空間を隙間も重なりもなく覆う。 */
  readonly spans: readonly KeySpan[];
}
/**
 * 復元の記録 (Q12)。restoring の間、MetaDO はカタログも経路も貸さない。published で初めて、戻したカタログ・採番・経路が
 * 見える。done は、復元の前からあった Region を退役させ終えたこと。1 つのデータベースが復元されるのは 1 度だけ。
 */
export interface RestoreRecord {
  readonly backupId: string;
  readonly manifestSha256: string;
  readonly pinTs: HlcBytes;
  readonly schemaEpoch: number;
  readonly state: "restoring" | "published" | "done";
  /** 復元先の Region。 */
  readonly regions: readonly RegionDescriptor[];
  /** 復元の前の経路。公開の後に退役させる。 */
  readonly initial: readonly RegionDescriptor[];
}

/** Split の予約。子の経路は SPLIT_COMMIT まで公開しない。 */
export interface SplitPlan {
  readonly splitId: string;
  readonly parent: RegionDescriptor;
  readonly left: RegionDescriptor;
  readonly right: RegionDescriptor;
  readonly schemaEpoch: number;
}
export interface UnfinishedSplit {
  readonly plan: SplitPlan;
  readonly state: "pending" | "committed" | "aborted";
}
/**
 * Region の分割の希望 (Q3b)。open は始めてよい (notBeforeMs までは待ち)、cool は試行を使い切った後の冷却、dropped は理由を残して
 * 捨てた記録 (条件を満たさなくなった)。dropped は表示のためだけに残り、仕事には数えない。
 */
export interface SplitWish {
  readonly regionId: string;
  readonly routeEpoch: number;
  readonly state: "open" | "cool" | "dropped";
  readonly tries: number;
  readonly notBeforeMs: number;
  readonly reason: string | null;
}
/** 分割を中止した理由。希望に残す。 */
export interface SplitAbortReason {
  readonly name: string;
  readonly message: string;
}
/** 決定の前に調整役が消えた分割を、次のアラームが中止するときの理由。 */
const COORDINATOR_LOST: SplitAbortReason = { name: "ConflictError", message: "the split coordinator was lost" };
/** 運用者の splitRegion の希望と結果。splitId ごとに 1 つで、決着した結果は変わらない。 */
export interface SplitRequest {
  readonly splitId: string;
  readonly regionId: string;
  readonly splitKey: Uint8Array | null;
  readonly state: "open" | "committed" | "aborted";
  /** アラームが始めた回数。1 度しか試さない。 */
  readonly tries: number;
  /** 中止の理由 (誤りの名前と文面)。 */
  readonly error?: { readonly name: string; readonly message: string };
  /** 確定したときの子。 */
  readonly left?: RegionDescriptor;
  readonly right?: RegionDescriptor;
}
/** アラームが次に進める希望。運用者のものが先。 */
export type SplitJob =
  | { readonly kind: "request"; readonly splitId: string; readonly regionId: string; readonly splitKey: Uint8Array | null }
  | { readonly kind: "wish"; readonly regionId: string; readonly routeEpoch: number };

// 経路・カタログ・Split の決定と rowid の採番の唯一の権威。取引の時刻は触れた Region だけが決める (Q2) ので、取引の
// 開始と確定はここを通らない。Worker は写しを使い続け、Region に古いと断られたときと、カタログの借用が切れたときだけ
// 取り直す。時計は借用の期限にだけ使う。
export class MetaKernel {
  private readonly faults: MetaFaults;
  /**
   * 「非オンライン DDL が、予約中の Split に断られて待っている」という印の期限 (Q3b)。メモリにだけ置く。DDL は断られるたびに
   * 取り直すので、再起動で消えても次の取り直しで付き直す。取り直しが止まれば期限で消え、DDL が予約を取れば消す。
   */
  private ddlWaitingUntilMs = 0;

  constructor(
    private readonly db: SqliteKvBackend,
    initialRoutes: readonly RegionDescriptor[] | (() => readonly RegionDescriptor[] | undefined) | undefined,
    private readonly options: MetaOptions,
  ) {
    this.faults = options.faults ?? {};
    db.transactionSync(() => {
      db.exec(
        "CREATE TABLE IF NOT EXISTS catalog(id INTEGER PRIMARY KEY, state TEXT NOT NULL, routes TEXT NOT NULL)",
      );
      // staged は取引の中の DDL (Q9)。確定を始めるまで candidate は NULL。early は、新しい表の行を確定の前に書き始めたこと。
      db.exec(`CREATE TABLE IF NOT EXISTS pending_ddl(tx_id TEXT PRIMARY KEY, candidate TEXT, staged INTEGER NOT NULL,
        early INTEGER NOT NULL DEFAULT 0)`);
      // 終わったジョブも消さない。応答を失った開始の再送に、新しいジョブを作らずに答える。
      // 進行中のものを探す問い合わせが、溜まった終わりのジョブを読まずに済むよう、部分索引を置く。split_decisions も同じ。
      db.exec("CREATE TABLE IF NOT EXISTS online_ddl(job_id TEXT PRIMARY KEY, done INTEGER NOT NULL, job TEXT NOT NULL)");
      db.exec("CREATE INDEX IF NOT EXISTS online_ddl_open ON online_ddl(job_id) WHERE done=0");
      db.exec("CREATE TABLE IF NOT EXISTS table_sweeps(table_id INTEGER PRIMARY KEY, sweep_ts BLOB, cursor BLOB)");
      db.exec(`CREATE TABLE IF NOT EXISTS catalog_leases(worker_id TEXT PRIMARY KEY, epoch INTEGER NOT NULL,
        expires_at_ms INTEGER NOT NULL)`);
      db.exec("CREATE TABLE IF NOT EXISTS retired_regions(id TEXT PRIMARY KEY)");
      db.exec("CREATE TABLE IF NOT EXISTS pending_split(split_id TEXT PRIMARY KEY, plan TEXT NOT NULL)");
      // 決定は消さない。遅着した予約・確定・中止の再送にも、最初と同じ決定で答える。
      db.exec(`CREATE TABLE IF NOT EXISTS split_decisions(split_id TEXT PRIMARY KEY, state TEXT NOT NULL,
        plan TEXT, delivered INTEGER NOT NULL)`);
      db.exec("CREATE INDEX IF NOT EXISTS split_decisions_undelivered ON split_decisions(split_id) WHERE delivered=0");
      // Q3b: Region の希望 (Region ごとに 1 つ) と、運用者の希望 (splitId ごとに 1 つ。結果も残す)。
      db.exec(`CREATE TABLE IF NOT EXISTS split_wishes(region_id TEXT PRIMARY KEY, route_epoch INTEGER NOT NULL,
        state TEXT NOT NULL, tries INTEGER NOT NULL, not_before_ms INTEGER NOT NULL, reason TEXT)`);
      db.exec(`CREATE TABLE IF NOT EXISTS split_requests(n INTEGER PRIMARY KEY AUTOINCREMENT, split_id TEXT NOT NULL UNIQUE,
        region_id TEXT NOT NULL, split_key BLOB, state TEXT NOT NULL, tries INTEGER NOT NULL, error_name TEXT, reason TEXT)`);
      db.exec("CREATE INDEX IF NOT EXISTS split_requests_open ON split_requests(n) WHERE state='open'");
      db.exec(`CREATE TABLE IF NOT EXISTS rowids(table_id INTEGER PRIMARY KEY, last_id TEXT NOT NULL,
        last_request TEXT, first_id TEXT)`);
      // 復元の記録 (Q12)。カタログと採番は大きくなり得るので、記録とは別の値に置く。
      db.exec(`CREATE TABLE IF NOT EXISTS restore(id INTEGER PRIMARY KEY CHECK(id=1), record TEXT NOT NULL,
        catalog TEXT NOT NULL, rowids TEXT NOT NULL)`);
      // 保存の形の番号。新しいデータベースに書き、既にあるデータベースでは確かめる。番号のないデータベースは、番号を持つ前の形。
      db.exec("CREATE TABLE IF NOT EXISTS storage_layout(id INTEGER PRIMARY KEY CHECK(id=1), layout INTEGER NOT NULL)");
      if (db.exec("SELECT 1 FROM catalog").length) {
        const written = db.exec("SELECT layout FROM storage_layout")[0]?.layout as number | undefined;
        if (written !== STORAGE_LAYOUT) throw new StorageLayoutError(written ?? 1, STORAGE_LAYOUT);
      } else {
        db.exec("INSERT OR REPLACE INTO storage_layout VALUES(1,?)", STORAGE_LAYOUT);
        const resolved = typeof initialRoutes === "function" ? initialRoutes() : initialRoutes;
        const routes = resolved ?? [
          { regionId: "r0", routeEpoch: 1, span: { startKey: KEYSPACE_START, endKey: KEYSPACE_END } },
        ];
        let start: Uint8Array = KEYSPACE_START;
        const seen = new Set<string>();
        for (const { span, regionId, routeEpoch } of routes) {
          if (
            !REGION_ID_RE.test(regionId) ||
            compareBytes(start, span.startKey) !== 0 ||
            compareBytes(start, span.endKey) >= 0 ||
            seen.has(regionId) ||
            !Number.isSafeInteger(routeEpoch) ||
            routeEpoch < 1
          )
            throw Error("invalid routes");
          // 表はまだ無い。境目は、主キーが何列の表でも行の途中にならない所にだけ置ける (rowStartOf)。
          if (rowStartOf(span.endKey).length !== span.endKey.length) throw Error("invalid routes: a border inside a row");
          seen.add(regionId);
          start = span.endKey;
        }
        if (compareBytes(start, KEYSPACE_END) !== 0) throw Error("incomplete routes");
        db.exec(
          "INSERT INTO catalog VALUES(1,?,?)",
          serialize({ schemaEpoch: 1, minSchemaEpoch: 1, nextTableId: 1, nextIndexId: 1, tables: [] }),
          serialize(routes),
        );
      }
    });
  }

  private state(): CatalogState {
    return deserialize(this.db.exec("SELECT state FROM catalog")[0]!.state as string);
  }
  /** 復元の途中なら断る。新しい仕事が入る入口 (カタログ・経路・DDL・採番・Split の予約) の全てで確かめる。 */
  private usable() {
    const record = this.restoreStatus();
    if (record?.state === "restoring") throw new DatabaseRestoringError(record.backupId);
  }
  /** lease を渡した Worker には、期限までこの版を使わせる。期限は永続化し、再起動しても忘れない。 */
  getCatalog(lease?: CatalogLeaseRequest) {
    return this.db.transactionSync(() => {
      this.usable();
      const state = this.state();
      if (lease) {
        const now = this.options.clock.now();
        this.db.exec("DELETE FROM catalog_leases WHERE expires_at_ms<=?", now);
        this.db.exec(
          "INSERT OR REPLACE INTO catalog_leases VALUES(?,?,?)",
          lease.workerId, state.schemaEpoch, now + lease.ttlMs,
        );
      }
      return snapshot(state);
    });
  }
  /** 借用を期限前に返す。 */
  expireCatalogLease(workerId: string) {
    this.db.exec("DELETE FROM catalog_leases WHERE worker_id=?", workerId);
  }
  /**
   * epoch より前の版の借用が全て切れるまでの時間 (ms)。なければ 0。minSchemaEpoch より前の版は、どの Region も既に
   * 断るので待たない。新しい借用は常に最新の版になるので、epoch が最新なら 1 度 0 になった後に増えることはない。
   */
  catalogLeaseWaitMs(epoch: number): number {
    const now = this.options.clock.now();
    const row = this.db.exec(
      "SELECT max(expires_at_ms) AS t FROM catalog_leases WHERE epoch<? AND epoch>=? AND expires_at_ms>?",
      epoch, this.epochWindow().minSchemaEpoch, now,
    )[0];
    return row?.t ? (row.t as number) - now : 0;
  }
  /** 公開中の epoch と、まだ締め切られていない最も古い epoch。DDL の待ちが何度も尋ねるので、表の定義は復元しない。 */
  epochWindow() {
    return this.db.exec(
      `SELECT json_extract(state,'$.schemaEpoch') AS schemaEpoch, json_extract(state,'$.minSchemaEpoch') AS minSchemaEpoch
       FROM catalog`,
    )[0] as { schemaEpoch: number; minSchemaEpoch: number };
  }
  routes(): RegionDescriptor[] {
    this.usable();
    return this.routeList();
  }
  private routeList(): RegionDescriptor[] {
    return deserialize(this.db.exec("SELECT routes FROM catalog")[0]!.routes as string);
  }
  markRegionRetired(id: string) {
    this.db.exec("INSERT OR IGNORE INTO retired_regions VALUES(?)", id);
  }
  isRegionRetired(id: string) {
    return !!this.db.exec("SELECT 1 FROM retired_regions WHERE id=?", id).length;
  }
  /**
   * 新しい Region に使えない名前かを答える関数。Region は名前で Durable Object と R2 の置き場に結び付くので、1 つの名前は
   * 1 つの Region だけを指す。今ある Region、作りかけの Split の子、退役した Region の名前は使えない。Region の名前を
   * 決める所 (Split と復元) は、必ずこれに尋ねる。
   */
  private takenRegionIds(pending: readonly SplitPlan[]): (id: string) => boolean {
    const ids = new Set([...this.routeList(), ...pending.flatMap((p) => [p.left, p.right])].map((r) => r.regionId));
    return (id) => ids.has(id) || this.isRegionRetired(id);
  }

  // 候補はまだ公開しない。全 Region の epoch と KV が確定してから復旧経路でも同じ公開を行う。
  planDdl(op: CatalogDdlMutation, epoch: number) {
    this.usable();
    const state = this.state();
    if (state.schemaEpoch !== epoch) throw new StaleSchemaError(epoch, state.schemaEpoch);
    return mutate(state, op, this.faults) ? { candidate: serialize(state), catalog: snapshot(state) } : null;
  }
  pendingDdlTxId(): string | null {
    return (this.db.exec("SELECT tx_id FROM pending_ddl")[0]?.tx_id as string | undefined) ?? null;
  }
  /** DDL は 1 度に 1 つ。予約中の Split、進行中のオンライン DDL、他の取引の DDL があれば断る。 */
  private acquireDdl(txId: string, epoch: number, current: number, staged: boolean) {
    this.usable();
    if (epoch !== current) throw new StaleSchemaError(epoch, current);
    if (!this.faults.ddlIgnoresSplit) {
      const split = this.pendingSplits()[0];
      if (split) {
        // Split の側に、待っている DDL があると知らせる。Drain の前の Split は譲り、アラームは次を始めない (Q3b)。
        this.ddlWaitingUntilMs = this.options.clock.now() + (this.options.splitTiming?.ddlWaitingTtlMs ?? DDL_WAITING_TTL_MS);
        throw new RetryableSplitError(split.parent.regionId);
      }
    }
    if (this.activeOnlineDdl() && !(staged && this.faults.concurrentDdlRace))
      throw new ConflictError("online schema change in progress");
    const blockingTxId = this.pendingDdlTxId();
    if (blockingTxId !== null && blockingTxId !== txId)
      return { ok: false, status: "blocked_by_ddl", blockingTxId } as const;
    this.ddlWaitingUntilMs = 0;
    return { ok: true, held: blockingTxId !== null } as const;
  }
  // 予約が成功した後は Split を始められない。登録から予約までに経路が替わっていた場合、古い参加者には
  // 凍結か退役した親が必ず含まれ、prepare が断られて新しい経路でやり直しになる。
  reserveDdl(txId: string, epoch: number, candidate: string) {
    return this.db.transactionSync(() => {
      const current = this.state();
      const res = this.acquireDdl(txId, epoch, current.schemaEpoch, false);
      if (!res.ok) return res;
      if (!res.held) {
        // 候補を作った後に、取引の中の DDL が同じ番号を採番して中止したかもしれない。その番号の行は残っていて、掃除も
        // これから来る。epoch は進んでいないので、候補の新しい番号が今も未使用かどうかで見分け、作り直させる (Q9 の条件 5)。
        const known = new Set(current.tables.map((t) => t.tableId));
        const { tables } = deserialize<CatalogState>(candidate);
        if (!this.faults.reuseTableId && tables.some((t) => !known.has(t.tableId) && t.tableId < current.nextTableId))
          throw new StaleSchemaError(epoch, epoch);
        this.db.exec("INSERT INTO pending_ddl VALUES(?,?,0,0)", txId, candidate);
      }
      return { ok: true } as const;
    });
  }

  // ---- 取引の中の DDL (Q9) ----

  /**
   * 取引の最初の DDL で pending_ddl を取る。確定か中止が全 Region に行き渡るまで放さず、その間は他の DDL も Split も始まらない
   * (条件 4)。呼ぶ前に、regionIds を参加者として TxDO に登録しておくこと。登録のない取引は中止とみなされ、生きている移行の
   * 予約を他の DDL が外してしまう。登録の後に経路が替わっていれば、中止を配る相手が足りなくなるので断る。
   */
  holdDdl(txId: string, epoch: number, regionIds: readonly string[]) {
    return this.db.transactionSync(() => {
      const res = this.acquireDdl(txId, epoch, this.state().schemaEpoch, true);
      if (!res.ok) return res;
      const routes = this.routeList();
      const missing = routes.find((r) => !regionIds.includes(r.regionId));
      if (missing || routes.length !== regionIds.length)
        throw new NotOwnerError((missing ?? routes[0]!).regionId, (missing ?? routes[0]!).routeEpoch);
      if (!res.held) this.db.exec("INSERT INTO pending_ddl VALUES(?,NULL,1,0)", txId);
      return { ok: true } as const;
    });
  }
  private assertHeld(txId: string) {
    if (!this.db.exec("SELECT 1 FROM pending_ddl WHERE tx_id=? AND staged=1", txId).length)
      throw new ConflictError("the schema transaction has ended");
  }
  /**
   * 取引の手元の版 candidate (null なら公開中の版) に op を重ねた版を返す。何も変わらなければ null。手元の版は取引が持ち、
   * ここには残さないので、SAVEPOINT へ戻るのに MetaDO は要らない。どれだけ重ねても、確定で進む epoch は 1 つだけ。
   * 採番だけはその場で永続化し、中止しても戻さない (条件 5)。応答を失った再送は番号を 1 つ飛ばすだけで済む。
   */
  stageDdl(txId: string, op: CatalogDdlMutation, candidate: string | null): StagedCatalog | null {
    return this.db.transactionSync(() => {
      this.assertHeld(txId);
      const published = this.state();
      const state = candidate === null ? this.state() : deserialize<CatalogState>(candidate);
      const schemaEpoch = candidate === null ? published.schemaEpoch + 1 : state.schemaEpoch;
      state.nextTableId = published.nextTableId;
      state.nextIndexId = published.nextIndexId;
      if (!mutate(state, op, this.faults)) return null;
      state.schemaEpoch = state.minSchemaEpoch = schemaEpoch;
      const { nextTableId, nextIndexId } = state;
      this.setCatalog(this.faults.leakUncommittedDdl ? state : { ...published, nextTableId, nextIndexId });
      return { candidate: serialize(state), catalog: snapshot(state) };
    });
  }
  /**
   * 確定を始める。まだ予約を持っていることを確かめ、公開する中身を決める。early は、取引が作った表の行を決定の前に書くこと。
   * 書き始めてよいのは、この応答を見た後だけ。中止したときに、掃除するものが残っているかどうかがこれで分かる。
   */
  sealDdl(txId: string, candidate: string, early: boolean) {
    this.db.transactionSync(() => {
      this.assertHeld(txId);
      this.db.exec("UPDATE pending_ddl SET candidate=?,early=? WHERE tx_id=?", candidate, early ? 1 : 0, txId);
    });
  }
  /**
   * 予約した DDL を、確定なら commitTs とともに公開し、中止 (null) なら捨てる。全 Region が決定を適用した後に呼ぶ。どちらでも
   * 誰からも引けなくなった表があれば、同じトランザクションで掃除を記録する。確定の時点で KV を消さないので、DROP TABLE の
   * 費用は表の大きさに依らない。
   */
  finishDdl(txId: string, commitTs: HlcBytes | null) {
    this.db.transactionSync(() => {
      const row = this.db.exec("SELECT candidate,early FROM pending_ddl WHERE tx_id=?", txId)[0];
      if (!row) return;
      const before = this.state();
      const after = row.candidate === null ? before : deserialize<CatalogState>(row.candidate as string);
      const missing = (from: CatalogState, to: CatalogState) => {
        const kept = new Set(to.tables.map((t) => t.tableId));
        return from.tables.filter((t) => !kept.has(t.tableId));
      };
      if (commitTs) {
        const nextTableId = Math.max(before.nextTableId, after.nextTableId);
        const nextIndexId = Math.max(before.nextIndexId, after.nextIndexId);
        this.setCatalog({ ...after, nextTableId, nextIndexId });
        for (const t of missing(before, after)) this.addTableSweep(t.tableId, commitTs);
        this.sweepDroppedIndexes(txId, before, after, commitTs);
      } else if (row.early) for (const t of missing(after, before)) this.addTableSweep(t.tableId, null);
      this.db.exec("DELETE FROM pending_ddl WHERE tx_id=?", txId);
    });
  }
  private addTableSweep(tableId: number, sweepTs: HlcBytes | null) {
    this.db.exec("INSERT OR REPLACE INTO table_sweeps VALUES(?,?,NULL)", tableId, sweepTs);
  }
  /**
   * 取引の中で外した索引のエントリの掃除を、オンライン DDL が absent を公開した直後と同じジョブとして残す (Q4)。前の版は
   * 確定と同時に全 Region が締め切っているので、エントリを書く版の保持者はもういない。
   */
  private sweepDroppedIndexes(txId: string, before: CatalogState, after: CatalogState, commitTs: HlcBytes) {
    const tables = new Map(after.tables.map((t) => [t.tableId, t]));
    for (const t of before.tables) {
      const kept = new Set(tables.get(t.tableId)?.indexes.map((i) => i.indexId));
      if (!tables.has(t.tableId)) continue;
      for (const index of t.indexes)
        if (!kept.has(index.indexId))
          this.putJob({
            jobId: `${txId}/${index.indexId}`, request: "", direction: "remove", index, state: "absent",
            epoch: after.schemaEpoch, snapshotTs: commitTs, scanned: false, done: false,
          });
    }
  }
  nextTableSweep(): TableSweep | null {
    const row = this.db.exec("SELECT * FROM table_sweeps ORDER BY table_id LIMIT 1")[0];
    return row
      ? { tableId: row.table_id as number, sweepTs: row.sweep_ts as HlcBytes | null, cursor: row.cursor as Uint8Array | null }
      : null;
  }
  /** 掃除の進みを記録する。位置は戻さない。cursor が null なら、消し終えたので忘れる。 */
  recordTableSweep(tableId: number, cursor: Uint8Array | null) {
    if (cursor)
      this.db.exec(
        "UPDATE table_sweeps SET cursor=? WHERE table_id=? AND (cursor IS NULL OR cursor<?)",
        cursor, tableId, cursor,
      );
    else this.db.exec("DELETE FROM table_sweeps WHERE table_id=?", tableId);
  }

  // ---- オンライン DDL (Q4) ----

  private setCatalog(state: CatalogState) {
    this.db.exec("UPDATE catalog SET state=?", serialize(state));
  }
  onlineDdl(jobId: string): OnlineDdlJob | null {
    const row = this.db.exec("SELECT job FROM online_ddl WHERE job_id=?", jobId)[0];
    return row ? deserialize(row.job as string) : null;
  }
  activeOnlineDdl(): OnlineDdlJob | null {
    const row = this.db.exec("SELECT job FROM online_ddl WHERE done=0")[0];
    return row ? deserialize(row.job as string) : null;
  }
  private putJob(job: OnlineDdlJob) {
    this.db.exec("INSERT OR REPLACE INTO online_ddl VALUES(?,?,?)", job.jobId, job.done ? 1 : 0, serialize(job));
    return job;
  }
  /** 進行中で、まだ epoch の段階にあるジョブ。別の協調側が先に進めていれば null。 */
  private jobAt(jobId: string, epoch: number): OnlineDdlJob | null {
    const job = this.onlineDdl(jobId);
    return job && !job.done && job.epoch === epoch ? job : null;
  }

  /**
   * 索引 1 本のオンライン DDL を始める。名前の検査と indexId の採番だけを行い、カタログはまだ変えない。
   * DDL は 1 度に 1 つ。予約中の非オンライン DDL か、進行中のオンライン DDL があれば、その相手を返す。
   */
  startOnlineDdl(jobId: string, op: Extract<CatalogDdlMutation, { kind: "create_index" | "drop_index" }>) {
    return this.db.transactionSync(() => {
      const job = this.onlineDdl(jobId) ?? this.activeOnlineDdl();
      if (job) return { status: "active", job } as const;
      const blockingTxId = this.pendingDdlTxId();
      if (blockingTxId !== null && !this.faults.concurrentDdlRace) return { status: "blocked_by_ddl", blockingTxId } as const;
      const before = this.state();
      const after = this.state();
      if (!mutate(after, op, this.faults)) return { status: "unchanged" } as const;
      const build = op.kind === "create_index";
      const indexesOf = (s: CatalogState) => s.tables.flatMap((t) => t.indexes);
      const without = new Set(indexesOf(build ? before : after).map((i) => i.indexId));
      const index = indexesOf(build ? after : before).find((i) => !without.has(i.indexId))!;
      // 古いカタログの定義に付ける rowid を、作る索引 (after で採番した) と食い違わないように、ここで定める。
      this.setCatalog({ ...before, tables: completeDefinitions(before.tables), nextIndexId: after.nextIndexId });
      const started = this.putJob({
        jobId,
        request: ddlRequest(op),
        direction: build ? "build" : "remove",
        index,
        state: build ? "absent" : "public",
        epoch: before.schemaEpoch,
        scanned: false,
        done: false,
      });
      return { status: "active", job: started } as const;
    });
  }
  /**
   * 索引の次の状態を epoch + 1 として公開する。epoch が既に進んでいれば何もしない。
   * drainedTs は、epoch より前の版の DML が確定した全ての時刻より後の時刻。
   */
  advanceOnlineDdl(jobId: string, epoch: number, drainedTs: HlcBytes) {
    this.db.transactionSync(() => {
      const job = this.jobAt(jobId, epoch);
      if (!job) return;
      if (needsScan(job)) throw new ConflictError("the index scan is not finished");
      if (this.catalogLeaseWaitMs(epoch) > 0 && !this.faults.twoStepEpochDrift)
        throw new ConflictError("older catalog leases are still live");
      const skip = this.faults.skipDeleteOnly && job.direction === "build" && job.state === "absent";
      const next = skip ? "write_only" : NEXT_STATE[job.direction][job.state]!;
      const state = this.state();
      const tables = state.tables.map((t) => {
        if (t.tableId !== job.index.tableId) return t;
        const index = { ...job.index, state: next };
        const known = t.indexes.some((i) => i.indexId === index.indexId);
        const indexes = known ? t.indexes.map((i) => (i.indexId === index.indexId ? index : i)) : [...t.indexes, index];
        return { ...t, indexes: indexes.filter((i) => i.state !== "absent") };
      });
      this.setCatalog({ ...state, tables, schemaEpoch: epoch + 1, minSchemaEpoch: epoch });
      // 外した索引は、残ったエントリを消し終えるまで (needsScan) ジョブを閉じない。
      const { snapshotTs: _, cursor: __, ...rest } = job;
      const sweepAt = this.faults.sweepBeforeAbsent && job.direction === "remove" ? "delete_only" : "absent";
      const sweep = next === sweepAt ? { snapshotTs: drainedTs } : {};
      this.putJob({
        ...rest,
        ...sweep,
        state: next,
        epoch: epoch + 1,
        scanned: false,
        done: next === "public" || (next === "absent" && sweepAt !== "absent"),
      });
    });
  }
  /** 走査の進みを記録する。S は最初の値で固定し、位置は戻さない。epoch が既に進んでいれば null。 */
  recordOnlineDdl(jobId: string, epoch: number, progress: Partial<Pick<OnlineDdlJob, "snapshotTs" | "cursor" | "scanned">>) {
    return this.db.transactionSync(() => {
      const job = this.jobAt(jobId, epoch);
      if (!job) return null;
      const { cursor } = progress;
      const ahead = cursor && (!job.cursor || compareBytes(cursor, job.cursor) > 0);
      const scanned = job.scanned || !!progress.scanned;
      const snapshotTs = job.snapshotTs ?? progress.snapshotTs;
      return this.putJob({
        ...job,
        ...(ahead ? { cursor } : {}),
        ...(snapshotTs ? { snapshotTs } : {}),
        scanned,
        done: scanned && job.state === "absent",
      });
    });
  }
  /**
   * 何度やり直しても索引を作れないと分かったとき、ジョブを外す向きに変える。reorg と write_only は DML にとって同じ状態なので、
   * 以後は公開済みの索引を外す場合と同じ道を通る。backfill の時刻と位置は、掃除のものと取り違えないよう捨てる。
   */
  cancelOnlineDdl(jobId: string, epoch: number, failure: DdlFailure) {
    this.db.transactionSync(() => {
      const job = this.jobAt(jobId, epoch);
      if (!job || job.direction !== "build" || !needsScan(job)) return;
      const { snapshotTs: _, cursor: __, ...rest } = job;
      this.putJob({ ...rest, direction: "remove", failure });
    });
  }

  // ---- Split (Q3 の meta.pending / committed / aborted) ----

  private pendingSplits(): SplitPlan[] {
    return this.db.exec("SELECT plan FROM pending_split ORDER BY split_id").map((r) => deserialize(r.plan as string));
  }
  private splitDecision(splitId: string) {
    return this.db.exec("SELECT state,plan FROM split_decisions WHERE split_id=?", splitId)[0] as
      { state: "committed" | "aborted"; plan: string | null } | undefined;
  }
  private decideSplit(splitId: string, state: "committed" | "aborted", plan: SplitPlan | undefined) {
    this.db.exec("DELETE FROM pending_split WHERE split_id=?", splitId);
    this.db.exec(
      "INSERT INTO split_decisions VALUES(?,?,?,?)",
      splitId,
      state,
      plan ? serialize(plan) : null,
      plan ? 0 : 1,
    );
  }

  /**
   * 境目に指されたキーを、行の頭へ切り下げる。行とその TOAST のチャンクは、必ず同じ Region に置く (Q11 の rowAndChunksTogether)。
   * 主キーの列の数は、表が分かればその定義から取る。分からなければ (落とした表の掃除の残り)、値 1 つの後ろで切る。
   */
  private rowStart(key: Uint8Array): Uint8Array {
    if (this.faults.splitInsideRow) return key;
    const tableId = decodeDataKeyHeader(key)?.tableId;
    const table = tableId === undefined ? undefined : this.state().tables.find((t) => t.tableId === tableId);
    return rowStartOf(key, table?.pkColumns.length);
  }

  /** 分割を予約する。境目は requestedKey を行の頭へ切り下げたもので、返す計画の区間がそれを持つ。 */
  reserveSplit(
    splitId: string,
    parentRegionId: string,
    expectedRouteEpoch: number,
    requestedKey: Uint8Array,
    leftId: string,
    rightId: string,
  ): SplitPlan {
    return this.db.transactionSync(() => {
      this.usable();
      const decided = this.splitDecision(splitId);
      if (decided) throw new ConflictError("split already " + decided.state);
      const pending = this.pendingSplits();
      const same = pending.find((p) => p.splitId === splitId);
      if (same) return same;
      if (this.pendingDdlTxId() !== null && !this.faults.ddlIgnoresSplit)
        throw new ConflictError("schema change in progress");
      const parent = this.routeList().find((r) => r.regionId === parentRegionId);
      if (!parent || parent.routeEpoch !== expectedRouteEpoch)
        throw new NotOwnerError(parentRegionId, expectedRouteEpoch);
      if (pending.some((p) => p.parent.regionId === parentRegionId) && !this.faults.duplicateSplit)
        throw new ConflictError("another split is in progress");
      const { startKey, endKey } = parent.span;
      const splitKey = this.rowStart(requestedKey);
      if (compareBytes(startKey, splitKey) >= 0 || compareBytes(splitKey, endKey) >= 0)
        throw new RangeError("split key outside the region");
      if (!REGION_ID_RE.test(leftId) || !REGION_ID_RE.test(rightId))
        throw new RangeError("invalid regionId");
      const taken = this.takenRegionIds(pending);
      if (leftId === rightId || taken(leftId) || taken(rightId)) throw new ConflictError("region id already in use");
      const routeEpoch = parent.routeEpoch + 1;
      const plan: SplitPlan = {
        splitId,
        parent,
        left: { regionId: leftId, routeEpoch, span: { startKey, endKey: splitKey } },
        right: { regionId: rightId, routeEpoch, span: { startKey: splitKey, endKey } },
        schemaEpoch: this.state().schemaEpoch,
      };
      this.db.exec("INSERT INTO pending_split VALUES(?,?)", splitId, serialize(plan));
      return plan;
    });
  }

  // 唯一の切替点。経路の置換と親の退役証明を同じトランザクションで公開する。
  // 以後は親への通知が届かなくても凍結したままで、二重所有にならない。
  commitSplit(splitId: string, frozenSeq: number) {
    this.db.transactionSync(() => {
      const decided = this.splitDecision(splitId);
      if (decided?.state === "committed") return;
      if (decided) throw new ConflictError("split aborted");
      const plan = this.pendingSplits().find((p) => p.splitId === splitId);
      if (!plan) throw new ConflictError("split is not reserved");
      if (!Number.isSafeInteger(frozenSeq) || frozenSeq < 0) throw RangeError("invalid frozen seq");
      // epoch は見ない。非オンライン DDL は予約の時点で排他になっている。オンライン DDL の段階は予約中にも進むが、
      // 子は凍結した親の版の窓を継ぎ、次の段階は現在の経路の全 Region に届いてから公開する (Q4)。
      const { parent, left, right } = plan;
      const routes = this.routeList();
      if (
        !routes.some((r) => r.regionId === parent.regionId && r.routeEpoch === parent.routeEpoch) &&
        !this.faults.duplicateSplit
      )
        throw new NotOwnerError(parent.regionId, parent.routeEpoch);
      const inParent = (r: RegionDescriptor) =>
        compareBytes(r.span.startKey, parent.span.startKey) >= 0 && compareBytes(r.span.endKey, parent.span.endKey) <= 0;
      const at = routes.findIndex(inParent);
      const next = [...routes.slice(0, at), left, right, ...routes.slice(at).filter((r) => !inParent(r))];
      this.db.exec("UPDATE catalog SET routes=?", serialize(next));
      this.markRegionRetired(parent.regionId);
      this.decideSplit(splitId, "committed", plan);
      // 親の希望は、経路の置換と同じトランザクションで消す。分割が済んだ Region をもう一度試さない (Q3b)。
      if (!this.faults.keepWishOfRetired) this.db.exec("DELETE FROM split_wishes WHERE region_id=?", parent.regionId);
      this.db.exec("UPDATE split_requests SET state='committed' WHERE split_id=? AND state='open'", splitId);
    });
  }

  /**
   * 中止を決める。書き出しを捨てた後の始末も、commitSplit と同じく、決定と同じトランザクションで済ませる: 運用者の希望は中止で
   * 決着し、Region の希望は試行を 1 つ数えて待つ。別々にすると、間で調整役が消えた回が数えられず、待ちも上限も効かない (Q3b)。
   */
  abortSplit(splitId: string, error: SplitAbortReason = COORDINATOR_LOST) {
    this.db.transactionSync(() => {
      const decided = this.splitDecision(splitId);
      if (decided?.state === "committed") throw new ConflictError("split already committed");
      if (decided) return;
      // 予約の応答を待たずに諦めた場合も記録し、後から届いた予約を拒む。
      const plan = this.pendingSplits().find((p) => p.splitId === splitId);
      this.decideSplit(splitId, "aborted", plan);
      if (this.faults.abortNotCounted) return;
      if (this.db.exec("SELECT 1 FROM split_requests WHERE split_id=?", splitId).length) this.settleRequest(splitId, error);
      else if (plan) this.wasteTry(plan.parent.regionId, error.message, !(this.faults.yieldNotCounted && error.name === SplitYieldError.name));
    });
  }

  /** 親と子への通知が終わっていない Split。協調側が消えても、ここから決定を配り直せる。 */
  unfinishedSplits(): UnfinishedSplit[] {
    return [
      ...this.pendingSplits().map((plan) => ({ plan, state: "pending" as const })),
      ...this.db
        .exec("SELECT state,plan FROM split_decisions WHERE delivered=0 ORDER BY split_id")
        .map((r) => ({ plan: deserialize<SplitPlan>(r.plan as string), state: r.state as "committed" | "aborted" })),
    ];
  }
  markSplitDelivered(splitId: string) {
    this.db.exec("UPDATE split_decisions SET delivered=1 WHERE split_id=?", splitId);
  }

  // ---- Split の希望 (Q3b)。始めるのは MetaDO のアラームだけ ----

  /** 予約中の Split に断られて待っている非オンライン DDL があるか。 */
  ddlWaiting(): boolean {
    return this.options.clock.now() < this.ddlWaitingUntilMs;
  }
  private wishOf(row: Record<string, unknown>): SplitWish {
    return {
      regionId: row.region_id as string,
      routeEpoch: row.route_epoch as number,
      state: row.state as SplitWish["state"],
      tries: row.tries as number,
      notBeforeMs: row.not_before_ms as number,
      reason: (row.reason as string | null) ?? null,
    };
  }
  /**
   * Region の希望を記録する。経路にない Region (退役済み、または分割が済んだ後に届いた希望) は受け取らない。既にある希望は、
   * 試行の数も待ちも変えない。希望は何度届いてもよい。記録が残れば true。
   */
  recordSplitWish(regionId: string, routeEpoch: number): boolean {
    return this.db.transactionSync(() => {
      const known = this.routes().some((r) => r.regionId === regionId && r.routeEpoch === routeEpoch);
      if (!known && !this.faults.keepWishOfRetired) return false;
      const row = this.db.exec("SELECT state FROM split_wishes WHERE region_id=?", regionId)[0];
      if (row && row.state !== "dropped" && !this.faults.rewishResetsBackoff) return true;
      this.db.exec(
        "INSERT OR REPLACE INTO split_wishes VALUES(?,?,'open',0,?,NULL)",
        regionId, routeEpoch, this.options.clock.now(),
      );
      return true;
    });
  }
  /** 全ての希望 (捨てた記録を含む)。regions() が状態と理由を見せるのに使う。 */
  splitWishes(): SplitWish[] {
    return this.db.exec("SELECT * FROM split_wishes ORDER BY region_id").map((r) => this.wishOf(r));
  }
  /**
   * 書き出しを始めた後に捨てた試行 (失敗・調整役の消失・DDL への譲り) を数える。SPLIT_MAX_TRIES 回で、理由を残して冷却に入る。
   * counted が false なら数えずに待ちだけを置く (故障スイッチ yieldNotCounted のため)。
   */
  private wasteTry(regionId: string, reason: string, counted: boolean) {
    const row = this.db.exec("SELECT * FROM split_wishes WHERE region_id=? AND state<>'dropped'", regionId)[0];
    if (!row) return;
    const now = this.options.clock.now();
    const delays = this.options.splitTiming?.retryDelaysMs ?? SPLIT_RETRY_DELAYS_MS;
    const tries = (row.tries as number) + (counted ? 1 : 0);
    // 待ちの数 + 1 回目で冷却に入る (既定は 3 回)。
    const cool = tries > delays.length;
    const wait = cool ? (this.options.splitTiming?.cooldownMs ?? SPLIT_COOLDOWN_MS) : delays[Math.max(0, tries - 1)]!;
    this.db.exec(
      "UPDATE split_wishes SET state=?,tries=?,not_before_ms=?,reason=? WHERE region_id=?",
      cool ? "cool" : "open", tries, now + wait, reason, regionId,
    );
  }
  /** 運用者の希望を、理由を残した中止で決着させる。決着した結果は変えない。 */
  private settleRequest(splitId: string, { name, message }: SplitAbortReason) {
    this.db.exec("UPDATE split_requests SET state='aborted',error_name=?,reason=? WHERE split_id=? AND state='open'", name, message, splitId);
  }
  /** 条件を満たさなくなった希望を、理由を残して捨てる。Region が次に望めば、最初から数える。 */
  dropSplitWish(regionId: string, reason: string) {
    this.db.exec("UPDATE split_wishes SET state='dropped',tries=0,reason=? WHERE region_id=?", reason, regionId);
  }
  private requestOf(row: Record<string, unknown>): SplitRequest {
    const splitId = row.split_id as string;
    const decided = this.splitDecision(splitId);
    const plan = decided?.state === "committed" && decided.plan ? deserialize<SplitPlan>(decided.plan) : undefined;
    // 決定は split_decisions が持つ。確定していれば、希望の行の状態に依らず確定として答える。
    const state = decided?.state === "committed" ? "committed" : (row.state as SplitRequest["state"]);
    return {
      splitId,
      regionId: row.region_id as string,
      splitKey: (row.split_key as Uint8Array | null) ?? null,
      state,
      tries: row.tries as number,
      ...(state === "aborted"
        ? { error: { name: (row.error_name as string | null) ?? "ConflictError", message: (row.reason as string | null) ?? "split aborted" } }
        : {}),
      ...(plan ? { left: plan.left, right: plan.right } : {}),
    };
  }
  /**
   * 運用者の splitRegion を希望として記録する。閾値・下限・冷却は通らず、1 度だけ試す。同じ splitId で呼び直せば、最初の希望と
   * その結果を返す。呼んだ側が消えても、仕事はアラームが最後まで進める。
   */
  requestSplit(splitId: string, regionId: string, splitKey: Uint8Array | null): SplitRequest {
    if (!REGION_ID_RE.test(splitId + "-L") || !REGION_ID_RE.test(regionId)) throw new RangeError("invalid regionId");
    return this.db.transactionSync(() => {
      // 復元の途中に受けると、アラームは経路を読めず、希望を決着させられない。
      this.usable();
      const row = this.db.exec("SELECT * FROM split_requests WHERE split_id=?", splitId)[0];
      if (row) {
        if (this.faults.operatorRetriesSameId && row.state === "aborted") {
          this.db.exec("UPDATE split_requests SET state='open',error_name=NULL,reason=NULL WHERE split_id=?", splitId);
          this.db.exec("DELETE FROM split_decisions WHERE split_id=? AND state='aborted'", splitId);
        }
        return this.requestOf(this.db.exec("SELECT * FROM split_requests WHERE split_id=?", splitId)[0]!);
      }
      // 調整役を直に動かして決着済みの splitId なら、その決定を結果にする。
      const decided = this.splitDecision(splitId);
      this.db.exec(
        "INSERT INTO split_requests(split_id,region_id,split_key,state,tries,error_name,reason) VALUES(?,?,?,?,0,?,?)",
        splitId, regionId, splitKey, decided?.state ?? "open",
        decided?.state === "aborted" ? "ConflictError" : null, decided?.state === "aborted" ? "split aborted" : null,
      );
      return this.requestOf(this.db.exec("SELECT * FROM split_requests WHERE split_id=?", splitId)[0]!);
    });
  }
  /** 運用者の希望の今の状態。知らない splitId なら null。 */
  splitRequest(splitId: string): SplitRequest | null {
    const row = this.db.exec("SELECT * FROM split_requests WHERE split_id=?", splitId)[0];
    return row ? this.requestOf(row) : null;
  }
  /** アラームが運用者の希望を始めた。試した回数を数える。 */
  startSplitRequest(splitId: string) {
    this.db.exec("UPDATE split_requests SET tries=tries+1 WHERE split_id=?", splitId);
  }
  /** 始めなかった運用者の希望を、理由を残した中止で決着させる。確定していれば何もしない。遅れて届く予約も断るよう、決定も残す。 */
  abortSplitRequest(splitId: string, error: SplitAbortReason) {
    this.db.transactionSync(() => {
      const decided = this.splitDecision(splitId);
      if (decided?.state === "committed") return;
      if (!decided) {
        // まだ予約中なら、調整役の後始末 (親の再開・子の破棄) が残っている。決定だけを覆さず、片付けはアラームに任せる。
        if (this.pendingSplits().some((p) => p.splitId === splitId)) return;
        this.decideSplit(splitId, "aborted", undefined);
      }
      this.settleRequest(splitId, error);
    });
  }
  /**
   * 次に進める希望。運用者の希望が先 (届いた順)、次に、待ちの明けた Region の希望。冷却が明けた希望は、ここで数え直して
   * 開き直す (止まっている Region は保守が動かないので、送り直しを待たない)。
   */
  nextSplitJob(): SplitJob | null {
    return this.db.transactionSync(() => {
      const req = this.db.exec("SELECT * FROM split_requests WHERE state='open' ORDER BY n LIMIT 1")[0];
      if (req)
        return {
          kind: "request",
          splitId: req.split_id as string,
          regionId: req.region_id as string,
          splitKey: (req.split_key as Uint8Array | null) ?? null,
        } as const;
      const now = this.options.clock.now();
      this.db.exec("UPDATE split_wishes SET state='open',tries=0 WHERE state='cool' AND not_before_ms<=?", now);
      const wish = this.db.exec(
        "SELECT * FROM split_wishes WHERE state='open' AND not_before_ms<=? ORDER BY not_before_ms,region_id LIMIT 1",
        now,
      )[0];
      return wish
        ? ({ kind: "wish", regionId: wish.region_id as string, routeEpoch: wish.route_epoch as number } as const)
        : null;
    });
  }
  /** 希望の最も早い期限 (ms)。運用者の希望はすぐ、Region の希望は待ちか冷却が明ける時刻。何もなければ null。 */
  splitDueMs(): number | null {
    if (this.db.exec("SELECT 1 FROM split_requests WHERE state='open' LIMIT 1").length) return this.options.clock.now();
    const row = this.db.exec("SELECT min(not_before_ms) AS t FROM split_wishes WHERE state<>'dropped'")[0];
    return typeof row?.t === "number" ? row.t : null;
  }

  private rowid(tableId: number) {
    const row = this.db.exec("SELECT * FROM rowids WHERE table_id=?", tableId)[0];
    return { last: BigInt((row?.last_id as string) ?? "0"), request: row?.last_request, first: row?.first_id };
  }
  private setRowid(tableId: number, last: bigint, request?: string, first?: bigint) {
    this.db.exec(
      "INSERT OR REPLACE INTO rowids VALUES(?,?,?,?)",
      tableId, String(last), request ?? null, first === undefined ? null : String(first),
    );
  }
  /** floor より大きい連続した範囲を最大 count 個確保する。int64 の上限に達すれば短くなる。 */
  allocateRowidBlock(tableId: number, count: number, floor = 0n, request?: string): { first: bigint; last: bigint } {
    if (!Number.isSafeInteger(count) || count <= 0) throw RangeError("invalid rowid count");
    return this.db.transactionSync(() => {
      this.usable();
      const current = this.rowid(tableId);
      // 直前の採番の応答喪失では同じ範囲を返す。他の採番が進んでいれば欠番を許して新たに確保する。
      if (request !== undefined && current.request === request)
        return { first: BigInt(current.first as string), last: current.last };
      const first = (current.last > floor ? current.last : floor) + 1n;
      if (first > INT64_MAX) throw new SqlError("rowid overflow", "SQLITE_FULL");
      const end = first + BigInt(count) - 1n;
      const last = end < INT64_MAX ? end : INT64_MAX;
      this.setRowid(tableId, last, request, first);
      return { first, last };
    });
  }
  bumpRowidCounter(tableId: number, rowid: bigint) {
    this.db.transactionSync(() => {
      this.usable();
      if (rowid > this.rowid(tableId).last) this.setRowid(tableId, rowid);
    });
  }

  // ---- バックアップと復元 (Q12) ----

  /** 公開中の CatalogState をそのまま返す。バックアップは、これを最初に読んで版 E を決める。 */
  exportCatalog(): { schemaEpoch: number; catalog: string } {
    this.usable();
    const catalog = this.db.exec("SELECT state FROM catalog")[0]!.state as string;
    return { schemaEpoch: deserialize<CatalogState>(catalog).schemaEpoch, catalog };
  }
  /**
   * 表ごとの rowid の採番の位置。バックアップは、全 Region で時刻を固定した後に読む。行の rowid は確定の前にここへ含めるので、
   * 固定の後に読んだ値は、固定した時刻までの全ての行の rowid 以上になる (Q12 の counterCovers)。
   */
  exportRowids(): [tableId: number, last: string][] {
    this.usable();
    return this.db.exec("SELECT table_id,last_id FROM rowids ORDER BY table_id").map((r) => [r.table_id as number, r.last_id as string]);
  }
  /** 1 度も使われていないか。表を 1 つも作ったことがなく、経路も最初のままで、進行中の仕事も採番も無い。 */
  private neverUsed(): boolean {
    const s = this.state();
    const pristine =
      s.schemaEpoch === 1 &&
      s.minSchemaEpoch === 1 &&
      s.nextTableId === 1 &&
      s.nextIndexId === 1 &&
      !s.tables.length &&
      !s.views?.length &&
      !s.triggers?.length &&
      s.userVersion === undefined &&
      s.applicationId === undefined;
    const idle = ["pending_ddl", "online_ddl", "table_sweeps", "pending_split", "split_decisions", "split_wishes", "split_requests", "rowids", "retired_regions"].every(
      (table) => !this.db.exec(`SELECT 1 FROM ${table} LIMIT 1`).length,
    );
    return pristine && idle && this.routeList().every((r) => r.routeEpoch === 1);
  }
  restoreStatus(): RestoreRecord | null {
    const row = this.db.exec("SELECT record FROM restore")[0];
    return row ? deserialize<RestoreRecord>(row.record as string) : null;
  }
  /**
   * 復元を始める。使われたことがないことの検査と記録を、1 つのトランザクションで行う。以後は公開まで、カタログも経路も
   * 貸さない。同じバックアップの呼び直しには最初の記録を返し、後から来た進行役は最初に決めた Region の割り当てに乗る。
   * 別のバックアップの復元は、途中でも公開の後でも断る。
   */
  beginRestore(req: RestoreRequest): RestoreRecord {
    return this.db.transactionSync(() => {
      const held = this.restoreStatus();
      if (held && !this.faults.restoreIntoUsedPrefix) {
        if (held.backupId === req.backupId && held.manifestSha256 === req.manifestSha256) return held;
        throw new ConflictError(`this database was restored from backup "${held.backupId}"; restore into a new, empty database`);
      }
      if (!this.neverUsed() && !this.faults.restoreIntoUsedPrefix)
        throw new ConflictError("a restore needs a database that has never been used; deploy with a new DINF_DO_NAME_PREFIX");
      const catalog = deserialize<CatalogState>(req.catalog);
      if (!Number.isSafeInteger(catalog.schemaEpoch) || catalog.schemaEpoch < 1 || !Array.isArray(catalog.tables))
        throw RangeError("the backup does not hold a catalog");
      let start: Uint8Array = KEYSPACE_START;
      for (const { startKey, endKey } of req.spans) {
        if (compareBytes(start, startKey) !== 0 || compareBytes(startKey, endKey) >= 0) throw RangeError("invalid restore layout");
        start = endKey;
      }
      if (compareBytes(start, KEYSPACE_END) !== 0) throw RangeError("incomplete restore layout");
      if (!REGION_ID_RE.test(req.backupId)) throw RangeError("invalid backup id");
      const initial = this.routeList();
      // 最初の Region の名前は運用者が決める (DINF_INITIAL_ROUTES)。同じ名前の Region に戻すと、公開した後に、最初の Region と
      // して退役させてしまう。重なる間は名前を伸ばす。1 度も使われていないので、作りかけの Split は無い。
      const taken = this.takenRegionIds([]);
      let name = `restore-${req.backupId}`;
      while (req.spans.some((_, i) => taken(`${name}-${i}`))) name += "-n";
      // 最初の Region は経路の epoch が 1 のときだけ自分で起きる (RegionDO)。戻す Region は必ず水和を経る。Worker の写しは
      // epoch の和が大きい経路を新しいとみなすので、どの最初の経路よりも大きくする。
      const routeEpoch = 1 + initial.reduce((n, r) => n + r.routeEpoch, 0);
      const record: RestoreRecord = {
        backupId: req.backupId,
        manifestSha256: req.manifestSha256,
        pinTs: req.pinTs,
        schemaEpoch: catalog.schemaEpoch,
        state: "restoring",
        regions: req.spans.map((span, i) => ({ regionId: `${name}-${i}`, routeEpoch, span })),
        initial,
      };
      // 戻したデータベースは、E より前の版を受け付けない。
      const restored = serialize({ ...catalog, minSchemaEpoch: catalog.schemaEpoch });
      this.db.exec("INSERT OR REPLACE INTO restore VALUES(1,?,?,?)", serialize(record), restored, serialize(req.rowids));
      return record;
    });
  }
  /**
   * 唯一の公開点。カタログ・採番・経路を同じトランザクションで置き換える。呼ぶのは、全ての Region が部品を入れ終え、
   * 時計の下限を継いで受け付け始めたことを、進行役が確かめた後だけ。
   */
  publishRestore(backupId: string): RestoreRecord {
    return this.db.transactionSync(() => {
      const record = this.restoreStatus();
      if (!record || record.backupId !== backupId) throw new ConflictError("no such restore");
      if (record.state !== "restoring") return record;
      const row = this.db.exec("SELECT catalog,rowids FROM restore")[0]!;
      this.db.exec("UPDATE catalog SET state=?, routes=?", row.catalog as string, serialize(record.regions));
      if (!this.faults.restoreDropsCounter)
        for (const [tableId, last] of deserialize<[number, string][]>(row.rowids as string))
          this.setRowid(tableId, BigInt(last));
      for (const r of record.initial) this.markRegionRetired(r.regionId);
      // 復元の前に借りられた空のカタログは、もうどの Region も受け付けない。
      this.db.exec("DELETE FROM catalog_leases");
      const published: RestoreRecord = { ...record, state: "published" };
      this.db.exec("UPDATE restore SET record=?", serialize(published));
      return published;
    });
  }
  /** 復元の前からあった Region を退役させ終えた。 */
  finishRestore(backupId: string) {
    this.db.transactionSync(() => {
      const record = this.restoreStatus();
      if (record?.backupId === backupId && record.state === "published")
        this.db.exec("UPDATE restore SET record=?", serialize({ ...record, state: "done" }));
    });
  }
}

export type MetaRpc = {
  [K in keyof MetaKernel]: (...args: Parameters<MetaKernel[K]>) => Promise<ReturnType<MetaKernel[K]>>;
};
