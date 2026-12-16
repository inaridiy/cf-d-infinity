import { expect, it, vi } from "vitest";
import { fromRows, toRows } from "../src/batch";
import { encodeDataRowKey, encodeGlobalIndexKey, encodeUniqueIndexKey, nextKeyAfter, slot16Of } from "../src/codec/key";
import { encodeRow } from "../src/codec/row";
import { KEYSPACE_START, KEYSPACE_END, type CatalogDdlMutation, type KeySpan } from "../src/contracts/phase1";
import { ConflictError, ConstraintError, NotOwnerError, ResourceLimitError, RetryableSplitError, SqlError, StaleSchemaError } from "../src/errors";
import { compareHlc, encodeHlc, hlcMax, nextHlcAfter } from "../src/hlc";
import { sqlInt, sqlText } from "../src/value";
import { success, SimCluster, collect } from "./sim/sim-cluster";

const x = Uint8Array.of(1),
  y = Uint8Array.of(200);
const put = (key: Uint8Array, v = 1) => ({ kind: "put", key, value: Uint8Array.of(v) }) as const;
const span = { startKey: x, endKey: Uint8Array.of(10) };
const all = { startKey: KEYSPACE_START, endKey: KEYSPACE_END };
const epoch = { routeEpoch: 1, schemaEpoch: 1 };
const base = { ...epoch, readSpans: [], writeOps: [put(x)], txId: "a" };

it("1PC と 2PC は再配送でも 1 回だけ適用し、成功直後の別セッションに見える", async () => {
  const c = new SimCluster({ regions: 2, duplicateRate: 1, dropRate: 1 });
  const a = await c.client.begin();
  a.stageWrites([put(x)]);
  const first = await a.commit();
  expect(c.trace.some((s) => s.includes("commit1pc"))).toBe(true);
  expect(c.trace.some((s) => s.includes("prepare2pc"))).toBe(false);
  const b = await c.client.begin({ minReadTs: first.commitTs });
  b.stageWrites([put(x, 2), put(y, 2)]);
  const second = await b.commit();
  expect(compareHlc(first.commitTs, second.commitTs)).toBe(-1);
  expect(c.region("r0").store.seq).toBe(2);
  expect(c.region("r1").store.seq).toBe(1);
  const ro = await c.newClient().begin({ readOnly: true });
  expect((await collect(ro.scanKv(all))).map((r) => r.value[0])).toEqual([2, 2]);
  expect(() => ro.stageWrites([put(y)])).toThrow();
  expect((await ro.commit()).commitTs).toEqual(ro.readTs);
  c.close();
});

it("SAVEPOINT 撤回後も空範囲を含む依存を検証し、失敗したハンドルと全予約を閉じる", async () => {
  const c = new SimCluster({ regions: 2 });
  const a = await c.client.begin(),
    b = await c.client.begin();
  const marker = a.createSavepoint();
  expect(await collect(a.scanKv(span))).toEqual([]);
  a.stageWrites([put(x)]);
  a.rollbackToSavepoint(marker);
  expect(await b.getPoint(y)).toBeNull();
  b.stageWrites([put(x)]);
  await b.commit();
  a.stageWrites([put(y)]);
  await expect(a.commit()).rejects.toThrow(ConflictError);
  expect(a.hasStagedWrites()).toBe(false);
  await expect(a.getPoint(y)).rejects.toThrow(/closed/);
  await a.rollback();
  for (const id of ["r0", "r1"]) expect(c.region(id).hasIntents()).toBe(false);
  c.close();
});

it("共有予約同士だけ共存し、再起動を跨ぐ重複 prepare と期限切れ abort が冪等", async () => {
  const c = new SimCluster({ regions: 1 });
  const r = c.region("r0");
  const readTs = r.issue(),
    expiresAtMs = c.rt.now() + 2;
  const req = { ...base, readTs, expiresAtMs, readSpans: [span], writeOps: [] };
  const p = r.prepare2pc(req);
  r.prepare2pc({ ...req, txId: "b" });
  expect(r.commit1pc({ ...base, txId: "w", readTs })).toEqual({
    ok: false, status: "blocked_by_intent", blockingTxIds: ["a", "b"], blockingRegionId: "r0",
  });
  expect(() => r.bumpSchemaEpoch(2)).toThrow(ConflictError);
  expect(() => r.retireDeleteAll()).toThrow(ConflictError);
  c.restartRegion("r0");
  const rr = c.region("r0");
  expect(rr.prepare2pc(req)).toEqual(p);
  for (const txId of ["a", "b"]) rr.finalize2pc({ txId, decision: "abort" });
  expect(() => rr.prepare2pc(req)).toThrow(ConflictError);
  c.tx.register("w", readTs, ["r0"], expiresAtMs);
  const { prepTs } = success(rr.prepare2pc({ ...base, readTs, expiresAtMs, txId: "w" }));
  // 確定時刻は必ず prepTs より後になる。それ以前の時刻の読取は、決定がどちらでも結果が変わらないので待たない。
  for (const ts of [readTs, prepTs]) {
    expect(rr.get({ ...epoch, readTs: ts, key: x })).toEqual({ status: "ok", value: null });
    expect(rr.scan({ ...epoch, readTs: ts, span })).toEqual({ status: "ok", value: [] });
  }
  const after = nextHlcAfter(prepTs);
  expect(rr.get({ ...epoch, readTs: after, key: x })).toEqual({
    status: "blocked_by_intent",
    blockingTxIds: ["w"],
    blockingRegionId: "r0",
  });
  expect(rr.scan({ ...epoch, readTs: after, span }).status).toBe("blocked_by_intent");
  expect(
    rr.execCoprocessor({ ...epoch, readTs: after, readSpans: [span], plan: { kind: "never", outputTypes: [] } }).status,
  ).toBe("blocked_by_intent");
  const ro = await c.client.begin({ minReadTs: prepTs });
  await expect(ro.getPoint(x)).rejects.toThrow(ConflictError);
  await c.rt.advanceBy(2);
  expect(await ro.getPoint(x)).toBeNull();
  expect(() => c.tx.decideCommit("w", rr.issue())).toThrow(ConflictError);
  expect(rr.hasIntents()).toBe(false);
  c.close();
});

it.each([false, true])("再起動で未決定を中止し、決定済みなら未 ACK を再送する commit=%s", async (commit) => {
  const c = new SimCluster({ regions: 2 });
  const { readTs } = await c.client.begin();
  const expiresAtMs = c.rt.now() + 100;
  c.tx.register("a", readTs, ["r0", "r1"], expiresAtMs);
  const times = [x, y].map(
    (key, i) => success(c.region("r" + i).prepare2pc({ ...base, readTs, expiresAtMs, writeOps: [put(key)] })).prepTs,
  );
  const commitTs = nextHlcAfter(times.sort(compareHlc)[1]!);
  if (commit) {
    c.tx.decideCommit("a", commitTs);
    c.region("r0").finalize2pc({ txId: "a", decision: "commit", commitTs });
  }
  c.restartRegion("r0");
  c.restartRegion("r1");
  await c.restartTx();
  for (const [i, key] of [x, y].entries()) {
    const r = c.region("r" + i);
    expect(r.hasIntents()).toBe(false);
    expect(r.store.seq).toBe(commit ? 1 : 0);
    expect(r.store.get(key, commitTs)).toEqual(commit ? Uint8Array.of(1) : null);
  }
  c.close();
});

it("退役証明がある参加者だけを ACK 済みとみなす", async () => {
  const c = new SimCluster({ regions: 1 });
  const r = c.region("r0"),
    readTs = r.issue(),
    expiresAtMs = c.rt.now() + 1;
  c.tx.register("a", readTs, ["r0"], expiresAtMs);
  const commitTs = nextHlcAfter(success(r.prepare2pc({ ...base, readTs, expiresAtMs })).prepTs);
  c.tx.decideCommit("a", commitTs);
  const decision = { txId: "a", decision: "commit", commitTs } as const;
  r.finalize2pc(decision);
  // 切替を経ずに退役させない。凍結後も退役までは、応答を失った finalize に同じ結果を返す。
  expect(() => r.retireDeleteAll()).toThrow(ConflictError);
  r.beginDrain("s");
  r.freeze("s");
  expect(r.finalize2pc(decision)).toEqual({ decision: "commit", commitTs });
  expect(() => r.get({ ...epoch, readTs, key: x })).toThrow(RetryableSplitError);
  r.retireDeleteAll();
  c.restartRegion("r0");
  await expect(c.tx.driveFinalize("a", c.rpc, c.metaRpc)).rejects.toMatchObject({ retiredOrUninitialized: true });
  expect(c.tx.forget("a")).toBe(false);
  c.meta.markRegionRetired("r0");
  await c.tx.driveFinalize("a", c.rpc, c.metaRpc);
  expect(c.tx.forget("a")).toBe(true);
  c.close();
});

it("所有権、schema、墓標と不可逆決定の時計を検証する", () => {
  const c = new SimCluster({ regions: 2 });
  const r = c.region("r0"),
    readTs = r.issue();
  expect(() => r.get({ ...epoch, readTs, key: y })).toThrow(NotOwnerError);
  expect(() => r.scan({ ...epoch, readTs, span, routeEpoch: 2 })).toThrow(NotOwnerError);
  expect(() => r.get({ ...epoch, readTs, key: x, schemaEpoch: 0 })).toThrow(StaleSchemaError);
  r.commit1pc({ ...base, readTs, writeOps: [{ kind: "delete", key: x }] });
  expect(() => r.commit1pc({ ...base, txId: "b", readTs })).toThrow(ConflictError);
  r.prepare2pc({ ...base, readTs: r.issue(), txId: "c", expiresAtMs: c.rt.now() + 1 });
  const commitTs = encodeHlc(c.rt.now() + 900_000, 0);
  r.finalize2pc({ txId: "c", decision: "commit", commitTs });
  expect(compareHlc(r.current(), commitTs)).toBeGreaterThanOrEqual(0);
  c.close();
});

it("複数 Region で上書きと削除を重ね、制限・逆順と複数区間のページングを守る", async () => {
  const calls: KeySpan[][] = [];
  const c = new SimCluster({
    regions: 2,
    maxBatchRows: 1,
    coprocessorRunner: (store, spans, ts, _plan, resume, limit) => {
      expect(limit).toBe(1);
      calls.push([...spans]);
      const start = resume?.[0] ?? 0;
      const entry = store.openCursor(spans[start]!, ts).next()!;
      return {
        batch: fromRows([[sqlInt(BigInt(entry.key[0]!))]]),
        nextResumeKey: start + 1 < spans.length ? Uint8Array.of(start + 1) : null,
      };
    },
  });
  const z = Uint8Array.of(3);
  const w = await c.client.begin();
  w.stageWrites([put(x), put(z), put(y)]);
  await w.commit();
  const a = await c.client.begin();
  const spans = [y, z, x, x].map((key) => ({ startKey: key, endKey: nextKeyAfter(key) }));
  const batches = await collect(a.execCoprocessor(spans, () => ({ kind: "probe", outputTypes: ["int"] })));
  expect(batches.flatMap(toRows)).toEqual([[sqlInt(1n)], [sqlInt(3n)], [sqlInt(200n)]]);
  // Region は並列に先読みされるので、到着順ではなく Region ごとの呼出 (2 区間 × 2 ページ、1 区間 × 1 ページ) を見る。
  expect(calls.map((s) => s.length).sort()).toEqual([1, 2, 2]);
  a.stageWrites([{ kind: "delete", key: y }, put(z, 5), put(z, 6)]);
  expect(a.hasStagedWritesIn([span])).toBe(true);
  expect((await collect(a.scanKv(all, { reverse: true, limit: 1 })))[0]?.value[0]).toBe(6);
  expect(await a.getPoint(y)).toBeNull();
  c.close();
});

const col = {
  name: "id",
  declaredType: "INTEGER",
  affinity: "INTEGER",
  collation: "BINARY",
  notNull: false,
  defaultValue: null,
} as const;
const ref = { columnName: "id", dir: "ASC", collation: "BINARY" } as const;
const create: CatalogDdlMutation = {
  kind: "create_table",
  name: "t",
  rowidMode: "ipk",
  ifNotExists: false,
  columns: [col],
  pkColumns: [ref],
  uniqueIndexes: [],
};

it.each([1, 2, 4, 8] as const)(
  "DDL の不変 ID、旧行補完、一意性、索引掃除、明示 IPK を %i Region で照合",
  async (regions) => {
    const c = new SimCluster({ regions });
    const client = c.client;
    const old = await client.begin();
    old.stageWrites([put(x)]);
    await client.executeDdl(create);
    await expect(old.commit()).rejects.toThrow(StaleSchemaError);
    const a = await client.begin();
    for (let i = 1; i <= 12; i++) {
      const v = sqlInt(BigInt(i));
      a.stageWrites([{ kind: "put", key: encodeDataRowKey(1, slot16Of(v), [v]), value: encodeRow([v]) }]);
    }
    expect(await a.allocateRowid(1)).toBe(13n);
    await a.commit();
    await client.executeDdl({ kind: "rename_table", oldName: "T", newName: "renamed" });
    const tableName = "renamed";
    const snapshot = await client.executeDdl({
      kind: "add_column",
      tableName,
      column: { ...col, name: "v", defaultValue: sqlText("abc") },
    });
    const index = {
      kind: "create_index",
      tableName,
      name: "bad",
      columns: [{ ...ref, columnName: "v" }],
      kind_: "unique",
      ifNotExists: false,
    } as const;
    await expect(client.executeDdl(index)).rejects.toThrow(ConstraintError);
    expect((await client.getCatalog()).schemaEpoch).toBe(snapshot.schemaEpoch);
    for (const kind_ of ["local", "global", "unique"] as const)
      await client.executeDdl({ ...index, kind_, name: kind_, columns: [ref] });
    const count = async () => (await collect((await client.begin()).scanKv(all))).length;
    expect(await count()).toBe(48);
    for (const name of ["local", "global"]) await client.executeDdl({ kind: "drop_index", name, ifExists: false });
    expect(await count()).toBe(24);
    c.restartMeta();
    expect((await c.newClient().getCatalog()).tablesById.get(1)?.indexes[0]?.kind).toBe("unique");
    expect(c.meta.allocateRowidBlock(1, 2)).toBe(14n);
    await client.executeDdl({ kind: "drop_table", name: tableName, ifExists: false });
    expect(await count()).toBe(0);
    expect((await client.executeDdl(create)).tablesByFoldedName.get("t")?.tableId).toBe(2);
    expect(c.region("r0").store.get(x, hlcMax)).toBeNull();
    c.close();
  },
);

it.each([false, true])("DDL の予約中および片側適用後の障害で全 epoch を決定に揃える commit=%s", async (commit) => {
  const c = new SimCluster({ regions: 2 });
  const { readTs } = await c.client.begin();
  const txId = "ddl",
    expiresAtMs = c.rt.now() + 1;
  const plan = c.meta.planDdl(create, 1)!;
  const routes = c.meta.routes();
  c.tx.register(
    txId,
    readTs,
    routes.map((r) => r.regionId),
    expiresAtMs,
    true,
  );
  c.meta.reserveDdl(txId, 1, plan.candidate);
  const times = routes.map(
    (r) =>
      success(c.region(r.regionId).prepare2pc({
        ...epoch,
        txId,
        readTs,
        expiresAtMs,
        newSchemaEpoch: 2,
        readSpans: [r.span],
        writeOps: [],
      })).prepTs,
  );
  expect(c.region("r0").commit1pc({ ...base, readTs })).toMatchObject({
    ok: false, status: "blocked_by_intent", blockingTxIds: [txId], blockingRegionId: "r0",
  });
  if (commit) {
    const commitTs = nextHlcAfter(times.sort(compareHlc)[1]!);
    c.tx.decideCommit(txId, commitTs);
    c.region("r1").finalize2pc({ decision: "commit", commitTs, txId });
    c.tx.recordParticipantAck(txId, "r1");
  }
  c.restartMeta();
  expect(c.meta.getCatalog().schemaEpoch).toBe(1);
  c.restartRegion("r0");
  await c.restartTx();
  expect(c.meta.getCatalog().tablesById.has(1)).toBe(commit);
  for (const r of routes) expect(c.region(r.regionId).schemaEpoch).toBe(commit ? 2 : 1);
  expect((await c.client.getCatalog()).schemaEpoch).toBe(commit ? 2 : 1);
  c.close();
});

it("交差する実在行の write skew では一方だけを確定し、読取専用の参加者にも時計を伝える", async () => {
  const c = new SimCluster({ regions: 2 });
  const initial = await c.client.begin();
  initial.stageWrites([put(x), put(y)]);
  await initial.commit();
  const a = await c.client.begin(),
    b = await c.client.begin();
  expect(await a.getPoint(x)).toEqual(Uint8Array.of(1));
  expect(await b.getPoint(y)).toEqual(Uint8Array.of(1));
  a.stageWrites([put(y, 0)]);
  b.stageWrites([put(x, 0)]);
  const { commitTs } = await a.commit();
  expect(compareHlc(c.region("r0").current(), commitTs)).toBeGreaterThanOrEqual(0);
  await expect(b.commit()).rejects.toThrow(ConflictError);
  c.close();
});

it("DDL と交差した準備失敗では全予約を解き、古い prepare の遅延到着を拒む", async () => {
  const c = new SimCluster({ regions: 2 });
  const r = c.region("r1");
  const readTs = r.issue();
  const req = { ...base, readTs, writeOps: [put(y)], expiresAtMs: c.rt.now() + 100 };
  c.tx.register(req.txId, readTs, ["r1"], req.expiresAtMs);
  r.prepare2pc(req);
  await expect(c.client.executeDdl(create)).rejects.toThrow(ConflictError);
  expect(c.meta.getCatalog().schemaEpoch).toBe(1);
  expect(c.region("r0").hasIntents()).toBe(false);
  r.finalize2pc({ txId: req.txId, decision: "abort" });
  const late = { ...req, txId: "late" };
  r.finalize2pc({ txId: late.txId, decision: "abort" });
  c.restartRegion("r1");
  expect(() => c.region("r1").prepare2pc(late)).toThrow(ConflictError);
  expect((await c.client.executeDdl(create)).schemaEpoch).toBe(2);
  c.close();
});

it("旧 epoch のカタログが残っている間は全 ACK 後でも DDL の決定を失わない", async () => {
  const c = new SimCluster({ regions: 1 });
  const r = c.region("r0"),
    readTs = r.issue(),
    txId = "ddl",
    expiresAtMs = c.rt.now() + 100;
  const { candidate } = c.meta.planDdl(create, 1)!;
  c.tx.register(txId, readTs, ["r0"], expiresAtMs, true);
  c.meta.reserveDdl(txId, 1, candidate);
  const { prepTs } = success(r.prepare2pc({
    ...epoch,
    txId,
    readTs,
    expiresAtMs,
    readSpans: [all],
    writeOps: [],
    newSchemaEpoch: 2,
  }));
  const commitTs = nextHlcAfter(prepTs);
  c.tx.decideCommit(txId, commitTs);
  r.finalize2pc({ txId, decision: "commit", commitTs });
  c.tx.recordParticipantAck(txId, "r0");
  expect(c.tx.forget(txId)).toBe(false);
  await c.restartTx();
  expect(c.meta.getCatalog().schemaEpoch).toBe(2);
  expect(c.tx.forget(txId)).toBe(true);
  c.close();
});

it("上限更新を伴う検証失敗後も次の発行時刻を再起動で失わない", () => {
  const c = new SimCluster({ regions: 1 });
  const r = c.region("r0"),
    readTs = r.issue();
  r.commit1pc({ ...base, readTs });
  // 競合判定に入る直前に物理時計が上限を超える。
  return c.rt.advanceBy(2_000).then(() => {
    expect(() => r.commit1pc({ ...base, readTs, txId: "late" })).toThrow(ConflictError);
    const issued = r.issue();
    c.restartRegion("r0");
    expect(compareHlc(c.region("r0").issue(), issued)).toBeGreaterThan(0);
    c.close();
  });
});

function abandon(c: SimCluster, ddl: boolean) {
  const r = c.region("r0");
  const readTs = r.issue(), expiresAtMs = c.rt.now() + 10, txId = "abandoned";
  c.tx.register(txId, readTs, ["r0"], expiresAtMs, ddl);
  if (ddl) c.meta.reserveDdl(txId, 1, c.meta.planDdl(create, 1)!.candidate);
  r.prepare2pc({
    ...epoch, readTs, expiresAtMs, txId, writeOps: [],
    readSpans: ddl ? [] : [span], newSchemaEpoch: ddl ? 2 : undefined,
  });
  return txId;
}

it.each([false, true])("期限切れの予約は後続の要求がなくても解放する DDL=%s", async (ddl) => {
  const c = new SimCluster({ regions: 1 });
  try {
    abandon(c, ddl);
    expect(c.rt.pendingCount()).toBe(1);
    await c.rt.advanceBy(11);
    expect(c.region("r0").hasIntents()).toBe(false);
    expect(c.meta.pendingDdlTxId()).toBeNull();
    expect(c.rt.pendingCount()).toBe(0);
    c.tx.register("other", c.region("r0").issue(), ["r0"], c.rt.now() + 10);
    expect(c.rt.pendingCount()).toBe(1);
  } finally {
    c.close();
  }
  expect(c.rt.pendingCount()).toBe(0);
});

for (const ddl of [false, true]) {
  it.each(["1pc", "2pc", "ddl"])(
    `%s は生きた予約を待たずに断り、アラーム未配送でも期限後に解決する DDL=${ddl}`,
    async (kind) => {
      const c = new SimCluster({ regions: 2 });
      try {
        const id = abandon(c, ddl);
        const run = async () => {
          if (kind === "ddl") return c.client.executeDdl(create);
          const tx = await c.client.begin();
          tx.stageWrites(kind === "1pc" ? [put(x)] : [put(x), put(y)]);
          return tx.commit();
        };
        await expect(run()).rejects.toThrow(ConflictError);
        expect(c.region("r0").hasIntents()).toBe(true);
        // 期限通知だけを失わせ、次の要求自身が解決することを調べる。
        c.tx.close();
        await c.rt.advanceBy(11);
        expect(c.region("r0").hasIntents()).toBe(true);
        await run();
        expect(c.tx.inquireOrAbortExpired(id, c.rt.now()).state).toBe("aborted");
        expect(c.meta.pendingDdlTxId()).toBeNull();
        for (const r of c.meta.routes()) expect(c.region(r.regionId).hasIntents()).toBe(false);
        if (kind === "ddl") expect(c.meta.getCatalog().schemaEpoch).toBe(2);
        else expect(await (await c.client.begin()).getPoint(x)).toEqual(put(x).value);
      } finally {
        c.close();
      }
    },
  );
}

it("DDL の予約は同じ取引の再送を許し、他の取引に保持者を返す", () => {
  const c = new SimCluster();
  const { candidate } = c.meta.planDdl(create, 1)!;
  expect(c.meta.reserveDdl("a", 1, candidate)).toEqual({ ok: true });
  c.restartMeta();
  expect(c.meta.reserveDdl("a", 1, candidate)).toEqual({ ok: true });
  expect(c.meta.reserveDdl("b", 1, candidate)).toEqual({ ok: false, status: "blocked_by_ddl", blockingTxId: "a" });
  expect(() => c.meta.reserveDdl("a", 2, candidate)).toThrow(StaleSchemaError);
  c.meta.finishDdl("a", true);
  expect(c.meta.getCatalog().schemaEpoch).toBe(2);
  c.close();
});

it.each(["pk", "unique_constraint"] as const)("表の改名で %s の内部名が残っても制約と利用者索引を区別する", async (origin) => {
  const c = new SimCluster({ regions: 1 });
  try {
    const name = "sqlite_autoindex_t_1";
    const op = {
      ...create, rowidMode: "hidden_rowid", pkColumns: [],
      columns: [{ ...col, declaredType: "TEXT", affinity: "TEXT", defaultValue: sqlInt(7n) }],
      uniqueIndexes: [{ name, origin, kind: "unique", columns: [ref] }],
    } as const;
    await c.client.executeDdl(op);
    await c.client.executeDdl({ kind: "rename_table", oldName: "t", newName: "t2" });
    const catalog = await c.client.executeDdl(op);
    const table = catalog.tablesById.get(2)!;
    expect(table.indexes[0]?.origin).toBe(origin);
    expect(table.columns[0]?.defaultValue).toEqual(sqlText("7"));
    expect(table.physicalSlots[1]?.defaultValue).toEqual(sqlText("7"));
    const drop = { kind: "drop_index", name, ifExists: true } as const;
    await expect(c.client.executeDdl(drop)).rejects.toThrow("index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped");
    const index = { kind: "create_index", tableName: "t", ifNotExists: true, kind_: "global", columns: [ref] } as const;
    await expect(c.client.executeDdl({ ...index, name: "T2" })).rejects.toThrow(SqlError);
    const added = await c.client.executeDdl({ ...index, name });
    expect((await c.client.executeDdl({ ...index, name })).schemaEpoch).toBe(added.schemaEpoch);
    expect((await c.client.executeDdl(drop)).tablesById.get(2)?.indexes).toEqual(table.indexes);
  } finally {
    c.close();
  }
});

it("ADD COLUMN は旧行補完と新規行に同じ親和性を適用し、削除済み列の ID を再利用しない", async () => {
  const c = new SimCluster({ regions: 1 });
  const state = JSON.parse(c.meta.planDdl(create, 1)!.candidate);
  state.tables[0].physicalSlots.push({ slotIndex: 1, columnId: 8, dropped: true, defaultValue: null });
  c.meta.reserveDdl("old", 1, JSON.stringify(state));
  c.meta.finishDdl("old", true);
  c.region("r0").bumpSchemaEpoch(2);
  const catalog = await c.client.executeDdl({
    kind: "add_column", tableName: "t", column: { ...col, name: "v", defaultValue: sqlText("42") },
  });
  const t = catalog.tablesById.get(1)!;
  for (const entry of [t.columns.at(-1), t.physicalSlots.at(-1)]) {
    expect(entry).toMatchObject({ columnId: 9, slotIndex: 2, defaultValue: sqlInt(42n) });
  }
  c.close();
});

it("逆順走査は d/g/u の途中で分割しても同じ順序で、全 RPC の再送に耐える", async () => {
  const g = (n: number) => encodeGlobalIndexKey(1, 1, [sqlInt(BigInt(n))], [sqlInt(1n)]);
  const u = (n: number) => encodeUniqueIndexKey(1, 2, [sqlInt(BigInt(n))], []);
  const keys = [x, g(1), g(2), u(1), u(2)];
  const run = async (split: boolean) => {
    const c = new SimCluster({
      regions: 1, indexCuts: split ? [g(2), u(2)] : undefined,
      duplicateRate: 1, dropRate: 1,
      coprocessorRunner(store, spans, ts, plan) {
        const cur = store.openCursor(spans[0]!, ts, plan.reverse);
        const rows = [];
        for (let row; (row = cur.next()); ) rows.push([sqlInt(BigInt(row.value[0]!))]);
        cur.close();
        return { batch: fromRows(rows), nextResumeKey: null };
      },
    });
    try {
      await c.client.executeDdl(create);
      const w = await c.client.begin();
      w.stageWrites(keys.map((k, i) => put(k, i)));
      await w.commit();
      const tx = await c.client.begin();
      expect(await tx.getPoint(x)).toEqual(put(x, 0).value);
      const batches = await collect(tx.execCoprocessor([all], () => ({ kind: "probe", outputTypes: ["int"], reverse: true })));
      if (split) expect(batches).toHaveLength(5);
      for (const op of ["meta reserveDdl", "meta finishDdl", "tx register", "tx decideCommit", "tx driveFinalize", "meta begin", "meta witnessCommit", "r0 get", "r0 execCoprocessor"]) {
        expect(c.trace.some((s) => s.startsWith("lost " + op)), op).toBe(true);
      }
      expect(c.rt.pendingCount()).toBe(0);
      return batches.flatMap(toRows);
    } finally {
      c.close();
    }
  };
  expect(await run(false)).toEqual([4n, 3n, 2n, 1n, 0n].map((n) => [sqlInt(n)]));
  expect(await run(true)).toEqual(await run(false));
});

it.each([false, true])("LIMIT は最初のページで止まり、複数ページにまたがる変更と削除を併合する reverse=%s", async (reverse) => {
  const c = new SimCluster({ maxBatchRows: 8, regionSpans: [all] });
  const scan = vi.spyOn(c.region("r0"), "scan");
  const w = await c.client.begin();
  const rows = Array.from({ length: 200 }, (_, i) => put(Uint8Array.of(i + 1), i + 1));
  w.stageWrites(rows);
  await w.commit();
  const r = await c.client.begin();
  const values = async (limit?: number) => (await collect(r.scanKv(all, { limit, reverse }))).map((e) => e.value[0]);
  const ordered = (xs: number[]) => reverse ? xs.reverse() : xs;
  expect(await values(3)).toEqual(ordered(rows.map((r) => r.value[0]!)).slice(0, 3));
  expect(scan).toHaveBeenCalledTimes(1);
  r.stageWrites([
    ...rows.slice(2, 16).map(({ key }) => ({ kind: "delete" as const, key })),
    put(Uint8Array.of(17), 71), put(Uint8Array.of(17, 0), 72), put(Uint8Array.of(201), 73),
  ]);
  const expected = ordered([1, 2, 71, 72, ...rows.slice(17).map((r) => r.value[0]!), 73]);
  expect(await values(9)).toEqual(expected.slice(0, 9));
  expect(await values()).toEqual(expected);
  for (const [req] of scan.mock.calls) expect(req.limit).toBeLessThanOrEqual(8);
  c.close();
});

it("SAVEPOINT で撤回した最大 IPK を除いて、同一取引の次の採番を決める", async () => {
  const c = new SimCluster({ regions: 1, dropRate: 1, duplicateRate: 1 });
  await c.client.executeDdl(create);
  const tx = await c.client.begin();
  const row = (n: bigint) => {
    const id = sqlInt(n);
    return { kind: "put", key: encodeDataRowKey(1, slot16Of(id), [id]), value: encodeRow([id]) } as const;
  };
  tx.stageWrites([row(100n)]);
  const marker = tx.createSavepoint();
  tx.stageWrites([row(500n)]);
  tx.rollbackToSavepoint(marker);
  expect(await tx.allocateRowid(1)).toBe(101n);
  expect(await tx.allocateRowid(1)).toBe(102n);
  await tx.commit();
  c.close();
});

it("WAL が束縛の上限を超える 2PC を決定前に中止する", async () => {
  const c = new SimCluster({ regions: 2 });
  const tx = await c.client.begin();
  const value = new Uint8Array(1_100_000);
  tx.stageWrites([put(y), { kind: "put", key: x, value }, { kind: "put", key: Uint8Array.of(2), value }]);
  await expect(tx.commit()).rejects.toThrow(ResourceLimitError);
  for (const id of ["r0","r1"]) {
    expect(c.region(id).hasIntents()).toBe(false);
    expect(c.region(id).store.seq).toBe(0);
  }
  c.close();
});
