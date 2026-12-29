# Model coverage

D∞ v2 checks its distributed protocols with eighteen Quint models in `specs/`, explored exhaustively by TLC. Each model
is also checked with deliberate bugs seeded into it ("red" variants), so that a model that cannot fail does not pass
for a correct one.

This page maps every red variant to the code. For most of them, a **fault switch** in `src/` puts the same bug into
the implementation, and a deterministic simulator test **replays the model's counterexample** against the real code.
The test runs the replay twice. With the switch off, every invariant must hold; with it on, the invariant must break.
The outcome is judged only by observed values: an exception or a failed replay does not count as detecting the bug.

`specs/README.md` (Japanese) describes each model's scope, its abstractions and the implementation conditions derived
from it.

## The models

| Model | Invariant (`I`) | What it covers | Exhaustive runs (distinct states) |
|---|---|---|---|
| `q1_mvcc_storage_gc` | I1 | MVCC visibility in `latest` + `undo` + WAL, `seq`-ordered WAL flush under out-of-order commit timestamps, garbage collection of versions, tombstones and transaction outcomes, and time-bounded physical erasure across DO SQLite and R2 `.sst`/`.wal` | 9,892 / 4,682 (`q1_bounded_erasure`) |
| `q2_txdo_2pc_serializable` | I2 | 1PC, 2PC through `TxDO`, read intents, synchronous finalize, HLC restart, uncertainty window and read refresh under clock skew | 5,895,033 |
| `q2b_single_writer_fence` | I2, I3 | Single-writer + read-only-regions HLC read-fence (`prepareSingleWriter` → `R_i.refresh` → `commitSingleWriter`, zero `TxDO` RPCs), deterministic wait-die cycle prevention, observed-clock ordering, offline DDL fence, and `resolveSingleWriter` drain | 4,200 |
| `q2c_implicit_txdo_reg` | I2, I3 | 3-RTT 2PC: implicit `TxDO` registration in `commitAndFinalize`, piggybacked `forgetTxIds` with `unknown` inquiry recheck, persisted monotonic `TxDO` clock across expiry rejects, and `aborted` tombstone retention | 26,410 |
| `q2d_fifo_lock_queue` | I2 | Canonical-key-order bounded FIFO volatile lock queue: deadlock freedom, `lockFloorTs` handoff freshness, OCC safety on optimistic fallback, hold/wait TTL expiry, and zero-leak release on commit/abort/Split | 1,042,282 |
| `q2e_known_input_unit_retry` | I2 | Re-running work whose whole input the server has (an autocommit statement, a D1 `batch`, `BEGIN … COMMIT` within one request): applied exactly once, never re-run after an unknown outcome, lock keys accumulated over attempts, connection state reset, online DDL resumed under one job ID, and the boundary of what may be re-run inside a request. Queueing, TTL and Split stay in `q2d` | 149,121 / 16 (`q2e_online_ddl`) / 242 (`q2e_boundary`) |
| `q3_split_lr_cutover` | I3 | `P → L, R` split: paged `.sst` export, hydration from R2, `seq` catch-up, drain, two-phase `SPLIT_COMMIT` / `SPLIT_ABORT` | 43,401 |
| `q3b_split_trigger` | I3 | Who starts a split and when: a Region's wish and an operator's `splitRegion` as wishes served only by the `MetaDO` alarm, the coordinator inside the alarm and its loss at every step, the time the alarm is set for, waiting for and yielding to DDL, a Region that cannot be split, and the floor and the child-size bound that keep one split from causing the next | 2,740,797 / 1,536,598 (`q3b_second_generation`) |
| `q4_f1_online_ddl` | I4 | Immutable table IDs, F1 four-state online index DDL, backfill cancellation, cleanup of dropped indexes and tables, online `UNIQUE` and partial `UNIQUE` index build (non-unique partial indexes reduce to `ddl` with `p=false` read as row absent) | 182,908 / 14,252 (`q4_drop_table_sweep`) / 97,383 (`q4_unique_index`) / 564,871 (`q4_unique_partial_index`) |
| `q4b_catalog_lease` | I4 | How the concurrent statements of one Worker renew the leased catalog: one ask at a time, reordered, slow and cancelled asks, takeover under a new lease name, giving up after repeated failures, a version a Region has refused, a lease returned early, expiry against the DDL's wait | 25,771,323 / 3,964,989 (`q4b_early_return`) |
| `q5_unique_secondary_kv` | I5 | Secondary, cross-Region `UNIQUE`, and partial `UNIQUE` indexes in the `d`/`g`/`u` key space | 152,433 / 654,096 (`q5_partial_unique_kv`) |
| `q6_r2_snapshot_mpp` | I7-a | A consistent snapshot over R2 `.sst` + R2 WAL + the unflushed tail, across splits and GC | 92,450 / 565,552 (`q6_paged_sst`) |
| `q7_composite_system` | I2–I4 | 2PC × read/write intents × split × DDL (F1 two-version window and non-online) × restarts × 1PC retries, all at once | 2,191,545 / 327,504 (`q7_offline_ddl`) |
| `q8_mpp_exchange` | I7-b | Idempotent task retries, atomic result publication, GC of R2 exchange data | 27,254 |
| `q9_txn_staged_ddl` | I2, I4 | DDL inside a transaction: Drizzle's table rebuild (`CREATE → INSERT SELECT → DROP → RENAME`), commit and abort (`CREATE TABLE … AS SELECT` is its first two steps and the same commit); `CREATE TRIGGER` against writes planned on the old version | 105,632 |
| `q10_fts_bm25` | I2–I5 | FTS5 `f/` inverted index (postings, doclen, striped corpus stats) over 2PC, serializable `MATCH`/`bm25()` snapshot, `DROP TABLE` sweep across splits, and staged DDL cleanup | 84,447 / 300 (`q10_fts_drop_sweep`) |
| `q11_multipart_wal_toast` | I1–I3, I5–I7 | Multi-part WAL (`wal_<gen>(seq, part)`), `commit()`-only `staged_writes` pre-staging, `O(1)` tombstone GC, and TOAST overflow chunks under the key of their row (`K_main ⊔ K_overflow` in separate tables), borders that never separate a row from its chunks, narrow-span Tier-2 hydration, and `lowWater` GC | 1,300 (`q11_multipart_wal`) / 4,751 (`q11_toast_overflow`) |
| `q12_backup_restore` | I8 | A backup of the whole cluster at one timestamp and a restore into an unused database. Three state spaces joined only by part contents and the manifest: the cut at T under 2PC, clock skew, rowid allocation, online index DDL and a `DROP` committed over 2PC (`q12_backup_cut`); parts and the manifest under two drivers, a Split, late PUTs and deletion (`q12_backup_store`); the restore under a crashing driver, a reading client and a deleted backup (`q12_restore`) | 1,807,422 (`q12_backup_cut`) / 344,024 (`q12_backup_store`) / 2,210 (`q12_restore`) |

## The 281 checks

`cd specs && ./check.sh` (or `scripts/check.sh --models`) runs 281 checks, and all must pass:

| Kind | Count | Passes when |
|---|---|---|
| green | 32 | TLC explores the whole state space of a model (or a configured variant) and finds no violation |
| red | 155 | TLC finds a counterexample to the named invariant in a variant with one bug seeded. 150 variants: five are checked against two invariants each |
| witness | 64 | TLC finds a state that the negation of a target property forbids, which shows that the interesting behaviour (a commit, an abort, a split, a recovery) is reachable and the green run is not vacuous |
| test | 30 | `quint test` passes the deterministic scenarios written in a model |

So 251 of the checks are TLC runs and 30 are `quint test` runs. A full run of the 217 checks before `q3b` and `q12` took
8 min 56 s on 16 cores inside `scripts/check.sh` (2026-12-16). Alone, the 34 checks of `q12` take about 4 minutes and the first 21 of
`q3b` 5 min 49 s, one after the other on a loaded machine. `specs/README.md` records 6 min 49 s on 16 cores for an earlier
run, measured while other work ran.

## Red variants with a fault switch (112)

The switch is a field of a `…Faults` interface:

- `StorageFaults`: `src/storage/mvcc-store.ts`
- `RegionFaults`: `src/region/region-kernel.ts`
- `TxFaults`: `src/txn/txdo.ts`
- `TxnFaults`: `src/txn/txn-client.ts`
- `CatalogLeaseFaults`: `src/txn/worker-cache.ts`
- `MetaFaults`: `src/meta/meta-kernel.ts`
- `DdlFaults`: `src/meta/online-ddl.ts`
- `MppFaults`: `src/mpp/exchange.ts`
- `UnitFaults`: `src/exec/unit-retry.ts`
- `BackupFaults`: `src/backup/format.ts`
- `MetaAlarmFaults`: `src/meta/meta-alarm.ts`
- `SplitPolicyFaults`: `src/split/split-policy.ts`

The tests are in `packages/cf-d-infinity/test/`. The test name is the vitest case that replays the counterexample with
the switch on and off.

| Red variant | Invariant | Switch | Replay (file › case) |
|---|---|---|---|
| `q1_red_flush_by_c` | `walComplete` | `flushByC` (Storage) | `q1-q2-replays` › `Q1 flushByC → walComplete` |
| `q1_red_gc_early` | `snapshotExact` | `gcEarly` (Storage) | `q1-q2-replays` › `Q1 gcEarly → snapshotExact` |
| `q1_red_ignore_tombstone` | `snapshotExact` | `ignoreTombstone` (Storage) | `q1-q2-replays` › `Q1 ignoreTombstone → snapshotExact` |
| `q1_red_gc_tombstone_early` | `snapshotExact` | `gcTombstoneEarly` (Storage) | `q1-q2-replays` › `Q1 gcTombstoneEarly → snapshotExact` |
| `q1_red_wrong_born_ts` | `snapshotExact` | `wrongBornTs` (Storage) | `q1-q2-replays` › `Q1 wrongBornTs → snapshotExact` |
| `q1_red_gc_ended_early` | `appliedOnce` | `gcEndedEarly` (Region) | `q1-q2-replays` › `Q1 gcEndedEarly → appliedOnce` |
| `q1_red_erase_no_time_seal` | `physicalErasureComplete` | `eraseNoTimeSeal` (Storage) | `bounded-physical-erasure` › `Q1 boundedErasure の故障スイッチ` › `Q1 eraseNoTimeSeal → physicalErasureComplete` |
| `q1_red_erase_undo_only_low_water` | `physicalErasureComplete` | `eraseUndoOnlyLowWater` (Storage) | `bounded-physical-erasure` › `Q1 boundedErasure の故障スイッチ` › `Q1 eraseUndoOnlyLowWater → physicalErasureComplete` |
| `q1_red_erase_sst_before_do_gc` | `physicalErasureComplete` | `eraseSstBeforeDoGc` (Storage) | `bounded-physical-erasure` › `Q1 boundedErasure の故障スイッチ` › `Q1 eraseSstBeforeDoGc → physicalErasureComplete` |
| `q1_red_erase_settle_before_r2_sweep` | `physicalErasureComplete` | `eraseSettleBeforeR2Sweep` (Storage) | `bounded-physical-erasure` › `Q1 boundedErasure の故障スイッチ` › `Q1 eraseSettleBeforeR2Sweep → physicalErasureComplete` |
| `q2_red_no_read_intent` | `serializable` | `noReadIntent` (Region) | `q1-q2-replays` › `Q2 noReadIntent → serializable` |
| `q2_red_async_finalize` | `postCommitVisible` | `asyncFinalize` (Tx) | `q1-q2-replays` › `Q2 asyncFinalize → postCommitVisible` |
| `q2_red_no_hlc_ceiling` | `serializable` | `noHlcCeiling` (Region) | `q1-q2-replays` › `Q2 noHlcCeiling → serializable` |
| `q2_red_gc_before_ack` | `atomicOutcome` | `gcBeforeAck` (Tx) | `q1-q2-replays` › `Q2 gcBeforeAck → atomicOutcome` |
| `q2_red_no_empty_check` | `serializable` | `noEmptyCheck` (Region) | `q1-q2-replays` › `Q2 noEmptyCheck → serializable` |
| `q2_red_read_through_intent` | `serializable` | `readThroughIntent` (Region) | `q1-q2-replays` › `Q2 readThroughIntent → serializable` |
| `q2_red_skip_uncertainty_refresh` | `strictExternalOrder` | `skipUncertaintyRefresh` (Txn) | `q1-q2-replays` › `Q2 skipUncertaintyRefresh → strictExternalOrder` |
| `q2_red_window_ignores_logical` | `strictExternalOrder` | `windowIgnoresLogical` (Txn) | `q1-q2-replays` › `Q2 windowIgnoresLogical → strictExternalOrder` |
| `q2_red_window_latest_only` | `strictExternalOrder` | `windowLatestOnly` (Storage) | `q1-q2-replays` › `Q2 windowLatestOnly → strictExternalOrder` |
| `q2_red_hlc_ahead_of_wall` | `strictExternalOrder` | `hlcAheadOfWall` (Region) | `q1-q2-replays` › `Q2 hlcAheadOfWall → strictExternalOrder` |
| `q2_red_refresh_ignores_intent` | `serializable` | `refreshIgnoresIntent` (Region) | `q1-q2-replays` › `Q2 refreshIgnoresIntent → serializable` |
| `q2_red_refresh_no_clock` | `serializable` | `refreshNoClock` (Region) | `q1-q2-replays` › `Q2 refreshNoClock → serializable` |
| `q3_red_parent_self_unfence` | `singleOwner` | `parentSelfUnfence` (Region) | `q3-q7-split-replays` › `Q3 の故障スイッチ` › `parentSelfUnfence=…` |
| `q3_red_drain_skips_read_intent` | `zeroLiveStateMoved` | `drainSkipsReadIntent` (Region) | `q3-q7-split-replays` › `Q3 の故障スイッチ` › `drainSkipsReadIntent=…` |
| `q3_red_no_clock_inherit` | `historyAndClockPreserved` | `noClockInherit` (Region) | `q3-q7-split-replays` › `Q3 の故障スイッチ` › `noClockInherit=…` |
| `q3_red_no_history_sst` | `historyAndClockPreserved` | `noHistorySst` (Storage) | `q3-q7-split-replays` › `Q3 の故障スイッチ` › `noHistorySst=…` |
| `q3_red_duplicate_split` | `singleOwner` | `duplicateSplit` (Region, Meta) | `q3-q7-split-replays` › `Q3 の故障スイッチ` › `duplicateSplit=…` |
| `q3b_red_rewish_resets_backoff` | `noSpin` | `rewishResetsBackoff` (Meta) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `rewishResetsBackoff=…` |
| `q3b_red_yield_not_counted` | `noSpin` | `yieldNotCounted` (Meta) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `yieldNotCounted=…` |
| `q3b_red_alarm_ignores_waiting_ddl` | `ddlNotStarved` | `autoSplitIgnoresDdl` (MetaAlarm) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `autoSplitIgnoresDdl=…` |
| `q3b_red_keep_wish_of_retired` | `noStaleWish` | `keepWishOfRetired` (Meta) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `keepWishOfRetired=…` |
| `q3b_red_wish_does_not_arm` | `alarmOnTime` | `wishDoesNotArm` (MetaAlarm) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `wishDoesNotArm=…` |
| `q3b_red_alarm_stays_late` | `alarmOnTime` | `alarmStaysLate` (MetaAlarm) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `alarmStaysLate=…` |
| `q3b_red_resume_without_recover` | `deadSplitRecovered` | `autoSplitSkipsRecover` (MetaAlarm) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `autoSplitSkipsRecover=…` |
| `q3b_red_abort_not_counted` | `noSpin` | `abortNotCounted` (Meta) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `abortNotCounted=…` |
| `q3b_red_operator_retries_same_id` | `operatorOnce` | `operatorRetriesSameId` (Meta) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `operatorRetriesSameId=…` |
| `q3b_red_trigger_on_total_only` | `noSplitBelowFloor` | `wishOnTotalOnly` (SplitPolicy) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `wishOnTotalOnly=…` |
| `q3b_red_border_at_edge` | `childrenSmaller` | `splitAtFirstKey` (SplitPolicy) | `q3b-split-trigger-replays` › `Q3b の故障スイッチ` › `splitAtFirstKey=…` |
| `q4_red_skip_delete_only` | `publicIndexExact` | `skipDeleteOnly` (Meta) | `q4-f1-online-ddl-replays` › `Q4 の故障スイッチ` › `skipDeleteOnly=… (global / local)` |
| `q4_red_two_step_epoch_drift` | `f1WindowSafe`, `publicIndexExact` | `twoStepEpochDrift` (Meta, Ddl, Region) | `q4-f1-online-ddl-replays` › `Q4 の故障スイッチ` › `twoStepEpochDrift=… (global / local)` |
| `q4_red_backfill_clobbers_delete` | `publicIndexExact` | `backfillClobbersDelete` (Storage) | `q4-f1-online-ddl-replays` › `Q4 の故障スイッチ` › `backfillClobbersDelete=… (global / local)` |
| `q4_red_reuse_table_id` | `noCrossTableCorruption` | `reuseTableId` (Meta) | `q4-f1-online-ddl-replays` › `Q4 の故障スイッチ` › `reuseTableId=… (global)` |
| `q4_red_sweep_before_absent` | `absentIndexEmpty` | `sweepBeforeAbsent` (Meta) | `q4-f1-online-ddl-replays` › `Q4 の故障スイッチ` › `sweepBeforeAbsent=… (global / local)` |
| `q4_red_unique_backfill_misses_dup` | `uniqueEnforced` | `uniqueBackfillMissesDup` (Storage) | `q4-unique-online-replays` › `Q4 一意索引の故障スイッチ` › `uniqueBackfillMissesDup=…` (three orderings) |
| `q4b_red_every_statement_asks` | `asksBounded` | `everyStatementAsks` (CatalogLease) | `q4b-catalog-lease-replays` › `Q4b: カタログの借り直し` › `everyStatementAsks=…` |
| `q4b_red_takeover_keeps_name` | `leaseCovered` | `takeoverKeepsName` (CatalogLease) | `q4b-catalog-lease-replays` › `Q4b: カタログの借り直し` › `takeoverKeepsName=…` |
| `q4b_red_join_earlier_ask` | `answersFresh` | `joinEarlierAsk` (CatalogLease) | `q4b-catalog-lease-replays` › `Q4b: カタログの借り直し` › `joinEarlierAsk=…` |
| `q4b_red_wait_forever` | `noStall` | `waitForever` (CatalogLease) | `q4b-catalog-lease-replays` › `Q4b: カタログの借り直し` › `waitForever=…` |
| `q4b_red_ask_after_failures` | `asksBounded` | `askAfterFailures` (CatalogLease) | `q4b-catalog-lease-replays` › `Q4b: カタログの借り直し` › `askAfterFailures=…` |
| `q4b_red_keep_dropped_answer` | `droppedUnseen` | `keepDroppedAnswer` (CatalogLease) | `q4b-catalog-lease-replays` › `Q4b: カタログの借り直し` › `keepDroppedAnswer=…` |
| `q4b_red_expire_keeps_ask` | `leaseCovered` | `expireKeepsAsk` (CatalogLease) | `q4b-catalog-lease-replays` › `Q4b: カタログの借り直し` › `expireKeepsAsk=…` |
| `q6_red_skip_unflushed_tail` | `snapshotEquivalence` | `skipUnflushedTail` (Region) | `q6-q8-mpp-replays` › `Q6 の故障スイッチ` › `skipUnflushedTail=…` |
| `q6_red_gc_drops_pinned_sst` | `gcNonInterference` | `gcDropsPinnedSst` (Region) | `q6-q8-mpp-replays` › `Q6 の故障スイッチ` › `gcDropsPinnedSst=…` |
| `q6_red_tombstone_ignored_in_merge` | `snapshotEquivalence` | `tombstoneIgnoredInMerge` (Mpp) | `q6-q8-mpp-replays` › `Q6 の故障スイッチ` › `tombstoneIgnoredInMerge=…` |
| `q6_red_split_double_or_miss` | `snapshotEquivalence` | `splitDoubleOrMiss` (Mpp) | `q6-q8-mpp-replays` › `Q6 の故障スイッチ` › `splitDoubleOrMiss=…` |
| `q7_red_cutover_with_intent` | `atomicOutcome` | `cutoverWithIntent` (Region) | `q3-q7-split-replays` › `Q7 の故障スイッチ` › `cutoverWithIntent=…` |
| `q7_red_ddl_ignores_split` | `schemaMonotonic` | `ddlIgnoresSplit` (Region, Meta) | `q3-q7-split-replays` › `Q7 の故障スイッチ` › `ddlIgnoresSplit=…` |
| `q7_red_split_loses_f1_window` | `f1WindowSafe` | `splitLosesF1Window` (Region) | `q4-f1-online-ddl-replays` › `Q4 の故障スイッチ` › `splitLosesF1Window=… (global / local)` |
| `q7_red_stale_route_double_read` | `noDuplicateRowOwnership` | `staleRouteDoubleRead` (Region) | `q3-q7-split-replays` › `Q7 の故障スイッチ` › `staleRouteDoubleRead=…` |
| `q7_red_lost_1pc_outcome_on_split` | `atomicOutcome` | `lost1pcOutcomeOnSplit` (Region) | `q3-q7-split-replays` › `Q7 の故障スイッチ` › `lost1pcOutcomeOnSplit=…` |
| `q8_red_unscoped_exchange_path` | `exactlyOnceContribution` | `unscopedExchangePath` (Mpp) | `q6-q8-mpp-replays` › `Q8 の故障スイッチ` › `unscopedExchangePath=…` |
| `q8_red_double_count_retry` | `exactlyOnceContribution` | `doubleCountRetry` (Mpp) | `q6-q8-mpp-replays` › `Q8 の故障スイッチ` › `doubleCountRetry=…` |
| `q8_red_publish_before_all_tasks` | `atomicResultPublish` | `publishBeforeAllTasks` (Mpp) | `q6-q8-mpp-replays` › `Q8 の故障スイッチ` › `publishBeforeAllTasks=…` |
| `q8_red_gc_active_attempt` | `exchangeSafeGc` | `gcActiveAttempt` (Mpp) | `q6-q8-mpp-replays` › `Q8 の故障スイッチ` › `gcActiveAttempt=…` |
| `q9_red_leak_uncommitted_ddl` | `atomicSchemaAndData`, `noUncommittedVisibility` | `leakUncommittedDdl` (Meta) | `q9-txn-staged-ddl-replays` › `Q9 の故障スイッチ` › `leakUncommittedDdl=…` |
| `q9_red_lost_concurrent_write` | `serializableMigration` | `lostConcurrentWrite` (Txn) | `q9-txn-staged-ddl-replays` › `Q9 の故障スイッチ` › `lostConcurrentWrite=…` |
| `q9_red_concurrent_ddl_race` | `atomicSchemaAndData`, `schemaMonotonic` | `concurrentDdlRace` (Meta) | `q9-txn-staged-ddl-replays` › `Q9 の故障スイッチ` › `concurrentDdlRace=…` |
| `q9_red_trigger_online` | `triggerComplete` | `ddlKeepsOldVersion` (Region) | `q9-txn-staged-ddl-replays` › `Q9 の故障スイッチ` › `ddlKeepsOldVersion=…` |
| `q11_red_partial_wal_part_flush` | `walPartsComplete` | `partialWalPartFlush` (Storage) | `q11-multipart-wal-staging` › `Q11 の故障スイッチ` › `partialWalPartFlush=…` |
| `q11_red_commit_missing_staged_chunk` | `atomicMultiPartApply` | `commitMissingStagedChunk` (Region) | `q11-multipart-wal-staging` › `Q11 の故障スイッチ` › `commitMissingStagedChunk=…` |
| `q11_red_gc_prepared_staged_chunk` | `atomicMultiPartApply` | `gcPreparedStagedChunk` (Region) | `q11-multipart-wal-staging` › `Q11 の故障スイッチ` › `gcPreparedStagedChunk=…` |
| `q11_red_gc_unflushed_tombstone` | `tombstoneFlushedBeforeGc` | `gcUnflushedTombstone` (Storage) | `q11-multipart-wal-staging` › `Q11 の故障スイッチ` › `gcUnflushedTombstone=…` |
| `q11_red_toast_drop_skips_overflow` | `noOrphanOverflow` | `dropSkipsOverflow` (Storage) | `q11-toast-overflow` › `Q11 TOAST の故障スイッチ` › `dropSkipsOverflow=…` |
| `q11_red_toast_split_inside_row` | `snapshotExact`, `rowAndChunksTogether` | `splitInsideRow` (Meta) | `q11-toast-overflow` › `Q11 TOAST の故障スイッチ` › `splitInsideRow=…` |
| `q2b_red_sw_commit_at_prep_ts` | `serializable` | `swCommitAtPrepTs` (Region) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `swCommitAtPrepTs=…` |
| `q2b_red_sw_validate_ignores_intent` | `serializable` | `refreshIgnoresIntent` (Region) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `refreshIgnoresIntent=…` |
| `q2b_red_sw_validate_skips_clock` | `serializable` | `refreshNoClock` (Region) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `refreshNoClock=…` |
| `q2b_red_sw_ignores_observed_clock` | `strictExternalOrder` | `swIgnoresObservedClock` (Txn) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `swIgnoresObservedClock=…` |
| `q2b_red_sw_refresh_ignores_ddl_fence` | `ddlFenceSafe` | `refreshIgnoresDdlFence` (Region) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `refreshIgnoresDdlFence=…` |
| `q2c_red_forget_inside_commit_and_finalize` | `idempotentCommitReply` | `forgetInsideCommitAndFinalize` (Tx) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `forgetInsideCommitAndFinalize=…` |
| `q2c_red_commit_ignores_expiry` | `atomicOutcome` | `commitIgnoresExpiry` (Tx) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `commitIgnoresExpiry=…` |
| `q2c_red_gc_abort_tombstone_early` | `atomicOutcome` | `gcAbortTombstoneEarly` (Tx) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `gcAbortTombstoneEarly=…` |
| `q2c_red_trust_caller_clock` | `atomicOutcome` | `trustCallerClock` (Tx) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `trustCallerClock=…` |
| `q2c_red_non_monotonic_tx_clock` | `atomicOutcome` | `nonMonotonicTxClock` (Tx) | `q2b-q2c-3rtt-2pc-replays` › `Q2b/Q2c の故障スイッチ` › `nonMonotonicTxClock=…` |
| `q2d_red_unordered_acquire` | `noDeadlock` | `lockUnorderedAcquire` (Txn) | `q2d-fifo-lock-replays` › `Q2d の故障スイッチ` › `lockUnorderedAcquire=…` |
| `q2d_red_no_floor_ts` | `noStaleReadOnLockedHandoff` | `lockIgnoresFloorTs` (Region) | `q2d-fifo-lock-replays` › `Q2d の故障スイッチ` › `lockIgnoresFloorTs=…` |
| `q2d_red_leak_on_commit` | `noLockLeakOnTerminal` | `lockLeakOnCommit` (Region) | `q2d-fifo-lock-replays` › `Q2d の故障スイッチ` › `lockLeakOnCommit=…` |
| `q2d_red_split_leaks_locks` | `splitClearsLocks` | `splitLeaksLocks` (Region) | `q2d-fifo-lock-replays` › `Q2d の故障スイッチ` › `splitLeaksLocks=…` |
| `q2d_red_unbounded_queue` | `boundedQueue` | `lockUnboundedQueue` (Region) | `q2d-fifo-lock-replays` › `Q2d の故障スイッチ` › `lockUnboundedQueue=…` |
| `q2e_red_retry_unknown` | `exactlyOnce` | `retryUnknownCommit` (Unit) | `known-input-unit-boundary` › `入口ごと` › `陰性対照: …` |
| `q2e_red_forget_learnt_keys` | `boundedConflicts` | `forgetLearntKeys` (Unit) | `known-input-unit-boundary` › `境目` › `陰性対照: forgetLearntKeys` |
| `q2e_red_keep_connection_state` | `connectionFresh` | `keepConnectionState` (Unit) | `known-input-unit-boundary` › `境目` › `陰性対照: keepConnectionState` |
| `q2e_red_fresh_job_id` | `jobExact` | `freshDdlJobId` (Unit) | `known-input-unit-boundary` › `境目` › `陰性対照: freshDdlJobId` |
| `q2e_red_restart_request` | `noStepTwice` | `restartRequest` (Unit) | `known-input-unit-boundary` › `境目` › `陰性対照: restartRequest` |
| `q2e_red_retry_open_txn` | `openUntouched` | `retryOpenTransaction` (Unit) | `known-input-unit-boundary` › `境目` › `陰性対照: retryOpenTransaction` |
| `q2e_red_stale_step_results` | `lastRunOnly` | `staleStepResults` (Unit) | `known-input-unit-boundary` › `境目` › `陰性対照: staleStepResults` |
| `q2e_red_unordered_acquire` | `noDeadlock` | `lockUnorderedAcquire` (Txn) | `q2d-fifo-lock-replays` › `Q2d の故障スイッチ` › `lockUnorderedAcquire=…` |
| `q12_red_export_ignores_intent` | `exactCut` | `pinIgnoresIntent` (Region) | `q12-backup-restore-replays` › `Q12 backupCut の故障スイッチ` › `pinIgnoresIntent=…` |
| `q12_red_own_clock_only` | `ackedIncluded` | `ownClockOnly` (Backup) | `q12-backup-restore-replays` › `Q12 backupCut の故障スイッチ` › `ownClockOnly=…` |
| `q12_red_counter_before_pin` | `counterCovers` | `counterBeforePin` (Backup) | `q12-backup-restore-replays` › `Q12 backupCut の故障スイッチ` › `counterBeforePin=…` |
| `q12_red_write_only_index_as_public` | `indexExact` | `writeOnlyIndexAsPublic` (Backup) | `q12-backup-restore-replays` › `Q12 backupCut の故障スイッチ` › `writeOnlyIndexAsPublic=…` |
| `q12_red_catalog_after_pin` | `indexExact` | `catalogAfterPin` (Backup) | `q12-backup-restore-replays` › `Q12 backupCut の故障スイッチ` › `catalogAfterPin=…` |
| `q12_red_pin_skips_epoch_check` | `indexExact` | `pinSkipsEpochCheck` (Backup) | `q12-backup-restore-replays` › `Q12 backupCut の故障スイッチ` › `pinSkipsEpochCheck=…` |
| `q12_red_pin_ignores_ddl_fence` | `indexExact` | `pinIgnoresDdlFence` (Region) | `q12-backup-restore-replays` › `Q12 backupCut の故障スイッチ (一度に外す DDL)` › `pinIgnoresDdlFence=…`; `backup-restore-chaos` › `陰性対照` |
| `q12_red_manifest_before_parts` | `completeOnly` | `manifestBeforeParts` (Backup) | `q12-backup-restore-replays` › `Q12 backupStore の故障スイッチ` › `manifestBeforeParts=…` |
| `q12_red_unscoped_part_path` | `completeOnly` | `unscopedPartPath` (Backup) | `q12-backup-restore-replays` › `Q12 backupStore の故障スイッチ` › `unscopedPartPath=…` |
| `q12_red_part_path_by_start_key` | `completeOnly` | `partPathByStartKey` (Backup) | `q12-backup-restore-replays` › `Q12 backupStore の故障スイッチ` › `partPathByStartKey=…` |
| `q12_red_manifest_lists_all_parts` | `completeOnly` | `manifestListsAllParts` (Backup) | `q12-backup-restore-replays` › `Q12 backupStore の故障スイッチ` › `manifestListsAllParts=…` |
| `q12_red_unconditional_manifest` | `oneManifest` | `unconditionalManifest` (Backup) | `q12-backup-restore-replays` › `Q12 backupStore の故障スイッチ` › `unconditionalManifest=…` |
| `q12_red_delete_without_tombstone` | `completeOnly` | `deleteWithoutTombstone` (Backup) | `q12-backup-restore-replays` › `Q12 backupStore の故障スイッチ` › `deleteWithoutTombstone=…` |
| `q12_red_routes_before_hydration` | `restoreAtomic` | `routesBeforeHydration` (Backup) | `q12-backup-restore-replays` › `Q12 restoreInto の故障スイッチ` › `routesBeforeHydration=…` |
| `q12_red_restore_skips_missing_part` | `restoreAtomic` | `restoreSkipsMissingPart` (Backup) | `q12-backup-restore-replays` › `Q12 restoreInto の故障スイッチ` › `restoreSkipsMissingPart=…` |
| `q12_red_restore_into_used_prefix` | `restoreAtomic` | `restoreIntoUsedPrefix` (Meta) | `q12-backup-restore-replays` › `Q12 restoreInto の故障スイッチ` › `restoreIntoUsedPrefix=…` |
| `q12_red_no_clock_floor` | `afterRestore` | `noClockInherit` (Region) | `q12-backup-restore-replays` › `Q12 restoreInto の故障スイッチ` › `noClockInherit=…` |
| `q12_red_restore_drops_counter` | `afterRestore` | `restoreDropsCounter` (Meta) | `q12-backup-restore-replays` › `Q12 restoreInto の故障スイッチ` › `restoreDropsCounter=…` |

Three of the Q12 replays observe something other than a wrong row, because the implementation has a second guard that
the model does not:

- `noClockInherit`: a restored Region that does not inherit `T` starts its clock before `T`. Reads at such a time are
  refused by the low-water mark (`T`) and writes by commit validation, so no write is hidden behind a restored row.
  The database stalls until the wall clock passes `T` instead. The replay observes the Region's clock and the stall.
- `manifestListsAllParts`: overlapping parts hold the same rows at the same timestamp, so a restore installs each row
  once. The replay observes the manifest (its parts do not tile the key space) and its row count (too large).
- `routesBeforeHydration`: a Region that accepts requests no longer accepts hydration pages, so the restored database
  stays empty. The replay observes an empty table where the backup has rows.

## Red variants without a fault switch (38)

For these, the code has no switch that puts the bug back. A test drives the model's ordering on the fixed code and
checks the invariant. It shows that the implementation handles the ordering, but not that the check would catch the
bug. Adding the missing switches is open work.

| Red variant | Invariant | Ordering exercised by (file › case) |
|---|---|---|
| `q3_red_fuzzy_sst_undo_first` | `historyAndClockPreserved` | `phase2-gate-hardening` › `seed %i: 書込・再起動・GC の中で 10 ページ以上に分けて割っても、全時刻の版・墓標・1PC の結果が親の履歴と一致する`; `split-chaos` odd seeds (small `.sst` pages) |
| `q3_red_fuzzy_sst_first_low_water` | `historyAndClockPreserved` | same as above |
| `q3_red_fuzzy_sst_wrong_start_seq` | `historyAndClockPreserved` | same as above; `phase2-gate-hardening` › `同じ seq から別々の大きさで切った 2 つの書き出しが互いを追い越しても、子に行の欠けも重なりもない` |
| `q4_red_drop_in_f1_window` | `droppedTableEmpty` | `q4-f1-online-ddl-replays` › `reuseTableId=false (global)`: a transaction on the old schema version cannot commit after `DROP TABLE`; `online-ddl-chaos` (repeated `CREATE`/`DROP TABLE` with the F1 window checked on every RPC) |
| `q4_red_drop_reuses_table_id` | `noCrossTableCorruption` | `phase2-gate-hardening` › `掃除が残っていても後続の DDL と DML は待たされず、同じ名前の新しい表に古い行が混ざらない` |
| `q4_red_unique_backfill_in_the_past` | `uniqueEnforced` | `q4-unique-online-replays` › `条件 2: 「キーが空いている」と読んだ DML は、その後に backfill が書いたキーへ確定できない` and `条件 2: backfill は、u/ のキーを読んだだけの未決定の予約も待つ` |
| `q4_red_unique_deletes_foreign_entry` | `uniqueEnforced` | `q4-unique-online-replays` › `条件 4: まだ索引に入っていない重複行を消しても、同じ値の別の行のエントリは残る` |
| `q4_red_partial_backfill_includes_excluded` | `entriesSound` | `partial-index` › `Q4 部分一意索引: backfill が p=false 行を含めない・write_only の true->false 反転で旧エントリを消す` |
| `q4_red_partial_write_only_skips_delete_on_flip` | `entriesSound` | same as above |
| `q4_red_partial_same_value_skips_check` | `uniqueEnforced` | `partial-index` › `Q4 部分一意索引: reorg 中に false->true へ同値反転しても一意制約をすり抜けない (q4_red_partial_same_value_skips_check)` |
| `q5_red_partial_forgot_delete_on_false` | `indexConsistent` | `partial-index` › `Q5 部分一意索引: true->false で旧エントリが消え、p=false 行の挿入で過剰衝突しない` |
| `q5_red_partial_checks_excluded_row` | `conflictMatchesScan` | same as above |
| `q5_red_no_unique_read_check` | `uniqueEnforced` | `distributed-sql-concurrent` › `Acid 3` › `seed %i: 非 NULL email の重複 0・NULL は共存・UPSERT 計数が一致・u/ 索引と行が 1 対 1` |
| `q5_red_null_collides` | `lookupMatchesScan` | same `Acid 3` case (six NULL values coexist, and every row has its `u` key) |
| `q5_red_forgot_old_index_delete` | `lookupMatchesScan` | `online-ddl-chaos` (`UPDATE` and primary-key moves on indexed tables; index lookups are compared with full scans, and index entries with rows, at one snapshot) |
| `q5_red_non_atomic_commit` | `indexConsistent` | same `Acid 3` case (`u` entries and rows match one to one across Regions); `split-chaos` (ledger rows and `g`/`u` entries audited at one snapshot) |
| `q6_red_fuzzy_sst_wrong_start_seq` | `snapshotEquivalence` | `q6-q8-mpp-replays` › `seed %i: 書込・GC・索引と列の変更の中で作った .sst からも、固定した全ての時刻が、索引を含めて Region の版と一致する` |
| `q9_red_reuse_rolled_back_id` | `atomicSchemaAndData` | `q9-txn-staged-ddl-replays` › `条件 5: 先書きした行が残っているうちに次の DDL が始まっても、同じ tableId は渡らない`, `ROLLBACK すれば何も残らず、次の取引は別の tableId を受け取る`, `SAVEPOINT へ戻して消した表の番号は、その後に DDL がないまま確定しても使い回さない` |
| `q9_red_late_staged_write` | `cleanRollback` | `q9-txn-staged-ddl-replays` › `条件 6: 中止を記録した Region は、遅れて届いた先書きを断る。確定した後の再送も二重に適用しない` |
| `q10_red_forgot_old_posting_delete` | `postingsConsistent` | `fts5-bm25` › `enforces Q10 concurrency, atomicity, DROP sweep across split, and staged DDL cleanup` |
| `q10_red_stats_no_read_intent` | `statsConsistent` | same as above |
| `q10_red_stats_skips_empty_doc` | `statsConsistent` | same as above |
| `q10_red_replace_double_counts_stats` | `statsConsistent` | same as above |
| `q10_red_non_atomic_commit` | `postingsConsistent` | same as above |
| `q10_red_query_skips_stats_read` | `querySnapshotExact` | same as above |
| `q10_red_drop_omits_f_span` | `droppedTableEmpty` | same as above |
| `q10_red_staged_drop_leaks_f` | `droppedTableEmpty` | same as above |
| `q11_red_toast_shared_blob_id` | `uniqueBlobOwnership`, `snapshotExact` | `q11-toast-overflow` › `DINF-R3b TOAST オラクル` › `INSERT...SELECT / 自列コピーで新 blobId を発番し元行削除後もコピー先が壊れない` |
| `q11_red_toast_leak_on_delete` | `noOrphanOverflow` | `q11-toast-overflow` › `DINF-R3b TOAST オラクル` › `UPDATE / DELETE / OR REPLACE / DROP TABLE で孤立オーバーフローチャンクを残さない` |
| `q11_red_toast_stale_key_move` | `snapshotExact` | `q11-toast-overflow` › `DINF-R3b TOAST オラクル` › `行のキーが変わる PK UPDATE と Q9 取引内テーブル再構築でチャンクを新しい行のキーの下 / 新表へ正しく移設する` |
| `q11_red_toast_narrow_span_mpp_miss` | `snapshotExact` | `q11-toast-overflow` › `DINF-R3b TOAST オラクル` › `Bundle A P1-1 & P1-2(a): Tier-2 MPP が狭域 PK / IN 走査で TOAST を正しく読み、非 TOAST 問合せは overflow .sst ページを 0 回しか読まない` |
| `q11_red_toast_gc_early_overflow` | `snapshotExact` | `q11-toast-overflow` › `DINF-R3b TOAST オラクル` › `既存 DO (overflow_* 表なしの旧スキーマ) を開くと overflow_latest / overflow_undo_<g> が自動補完され GC まで通る` |
| `q2b_red_sw_commit_after_abort` | `atomicOutcome` | `q2b-q2c-3rtt-2pc-replays` › `DINF-R2B-1 オラクル` › `Single-Writer: resolveSingleWriter(abort) 後の遅着 commitSingleWriter は必ず拒否される` |
| `q2b_red_sw_wait_cycle` | `noWaitCycle` | `q2b-q2c-3rtt-2pc-replays` › `Bundle B オラクル` › `Bundle B P1-2: 交差する Single-Writer 取引が互いの intent を 5 秒待ち合わず、片方が即時確定し書込スキューも起きない` |
| `q2c_red_forgotten_looks_open` | `noForgottenOpenStall` | `q2b-q2c-3rtt-2pc-replays` › `Bundle B オラクル` › `Bundle B P1-1: 確定→ピギーバック forget 済み 2PC 取引の古い intent に当たった読取が 5 秒停滞せず即座に読める` |
| `q2c_red_reject_clock_not_persisted` | `noCommitAfterExpiryReject` | `q2b-q2c-3rtt-2pc-replays` › `Bundle B オラクル` › `Bundle B P3-1: TxDO が lease expired で拒否した後も max_now_ms を永続化し、再起動＋時計逆行後の再送を受理しない` |
| `q2d_red_skip_occ_on_fallback` | `serializableOk` | `q2d-fifo-lock-replays` › `DINF-R2B-2 オラクル` › `高競合 16 並列ホットキー UPDATE でキュー溢れ・楽観フォールバックを跨いでも直列化可能かつ更新欠落 0 件` |
| `q2e_red_reuse_reads` | `counterExact` | `known-input-unit-boundary` › `入口ごと` › `…: 競合すれば始めからやり直し、両方の増分が残る` (nothing of the failed run is kept, so there is no line to switch) |

## Negative controls in the randomized checks

The chaos and history checkers also run with switches on, to show that the same checker reports the violation under
load. These are not replays of a counterexample. They confirm that a randomized check is sensitive to the bug.

| Checker | Switches it must catch |
|---|---|
| `split-chaos` | `noHistorySst`, `cutoverWithIntent` (also with the transfers made by triggers); with a declared key on the rowid tables: `keyEntryDeleteLost` |
| `auto-split-chaos` (automatic splits under DML, staged DDL, `CREATE TABLE … AS SELECT`, online index builds, restarts and lost alarm runs; every table and index compared with SQLite; one table has a declared key on a rowid table, splits inside its slots, and rows over 64 KiB) | `cutoverWithIntent`, `keyEntryDeleteLost` |
| `online-ddl-chaos` | `twoStepEpochDrift`, `backfillClobbersDelete`; with triggers, generated columns, expression and partial indexes and column changes: `backfillClobbersDelete`, `lostConcurrentWrite`; with a declared key on a rowid table: `keyEntryDeleteLost` |
| `q4b-catalog-lease-replays` (one Worker's statements over a slow, failing and reordering `MetaDO`, with cancelled requests, schema changes, refused versions and leases returned early) | `everyStatementAsks`, `takeoverKeepsName`, `joinEarlierAsk`, `waitForever`, `askAfterFailures`, `keepDroppedAnswer`, `expireKeepsAsk` |
| `q4-unique-online-replays` (chaos) | `uniqueBackfillMissesDup` |
| `q6-q8-mpp-replays` (chaos) | `skipUnflushedTail`, `tombstoneIgnoredInMerge`, `doubleCountRetry` |
| `q6-q8-mpp-replays` (table features) | `skipUnflushedTail`, `tombstoneIgnoredInMerge`, and three corrupted plans: no default for an added column, `VIRTUAL` columns not computed, slots of dropped columns closed up |
| `q9-txn-staged-ddl-replays` (chaos) | `lostConcurrentWrite`, `leakUncommittedDdl` |
| `distributed-sql-concurrent` | `readThroughIntent`, `refreshIgnoresIntent`, `noReadIntent`, `noEmptyCheck` |
| `known-input-units` | `retryUnknownCommit` |
| `key-order-serial` (reads in primary-key order that stop at `LIMIT`, replayed in commit order against SQLite; run with row keys and with a declared `TEXT` key on a rowid table, whose order is read from the key entries) | `keyOrderReadsUnrecorded`, `keyOrderReadsShort` (both caught with both kinds of key) |
| `point-read-serial` (transactions that read and write single rows by key, replayed in commit order against SQLite; run statement by statement and as one batch whose keys are read ahead) | `pointReadsUnrecorded`, `cachedPointReadsUnrecorded`, `followedRowsUnrecorded` (all three caught in both forms) |
| `batch-prefetch` (generated batches that write and then read the same keys, compared with SQLite statement by statement) | `cacheBeforeOwnWrites`; with `batchPrefetchFails` (the read ahead fails) the answers and errors must not change |
| `top-n-late-values` (generated `ORDER BY … LIMIT` statements over tables with many equal keys and large values, compared row by row with SQLite given the full order; the order may read a large value) | `lateTopNThroughFilter`, `lateTopNIgnoresOffset`, `topNDefersOrderedValues` (Region) |
| `large-value-costs` (generated statements over tables with large values; what each one reads, receives and holds is bounded from the answer SQLite gives; when a table lies on several Regions, a top `n` may read the best `n` rows of each Region) | `topNReadsCandidates` (Region) |
| `backup-restore-chaos` | `pinIgnoresIntent`, `writeOnlyIndexAsPublic`, `unscopedPartPath`, `unconditionalManifest`, `restoreDropsCounter`, `routesBeforeHydration`, `keyEntryDeleteLost` (in the source and in the restored database) |
| `elle-kv` | `skipUncertaintyRefresh`, `hlcAheadOfWall`, `refreshIgnoresIntent`, `refreshNoClock` (also while the schema of another table keeps changing) |

`windowIgnoresLogical` and `windowLatestOnly` show only when the skew is close to the window's width, so they are
checked by the replays above and not by `elle-kv`.

`keyEntryDeleteLost` leaves the entry of a declared key behind when its row is deleted or its key is changed. An entry
whose row is gone never shows in an answer, so the SQL comparisons cannot see it. It is found by `indexDiff`
(`test/sim/ddl-oracles.ts`), which reads the key space of every Region and matches every index entry, including the
entries of declared keys, with the row it was built from, in both directions and by value. The four chaos checks above
run it over tables whose key entries and rows are in different slots (explicit rowids, updated first key columns) and
in different Regions (borders inside a slot and between entries), with rows over 64 KiB and index builds on the same
table.

## Reads that have no model of their own

**The follow read** (`batchGet` and `scan` with `follow`, `src/region/region-kernel.ts`). A read of declared-key
entries (a point read, or a scan of the entries of one value of the first key column) asks the Region to return, in the
same request, the rows that the entries point to. No model was written for it, because it adds no state and no message
to Q2: it is two point reads at one snapshot, sent as one request (for a scan: one scan and one point read per entry).

- The Region reads the entry at `readTs`, derives the row's key from the entry's value, and reads that key at the same
  `readTs`, inside one synchronous step. A transaction that sent two `get` requests with that `readTs` would see the
  same two values, so every Q2 invariant over "the values read at `readTs`" covers the pair.
- Both keys pass the same two checks as any point read. Write intents: the Region refuses the request if an intent
  with `prep_ts < readTs` covers the entry or the row (Q2 condition 6). Uncertainty window: the row's key is known only
  after the entry is read, so the Region checks the window of the followed keys after it has read them, and the
  transaction asks for that window on every send of such a request (a retry after a blocked read may follow another
  key). `followSkipsWindow` removes the check on the followed keys, and `q1-q2-replays` ›
  `Q2 followSkipsWindow → strictExternalOrder` then returns the old row: the entry has no version in the window, the
  row has one, written and acknowledged before the reader began on a Region whose clock is behind.
- Both keys go into the read set, so commit-time validation (Q2 conditions 1–4) covers the row exactly as if it had
  been read by its own request. `followedRowsUnrecorded` drops that, and `point-read-serial` must then find a lost
  update.
- The row is returned only when the Region that holds the entry also holds the row. Otherwise the transaction reads
  the row from its Region as before, so no answer depends on placement (rule 4). The check is
  `declared-key-layout`: every statement shape over tables whose rows and key entries are in the same slot, in
  different slots (explicit rowid, updated first key column) and in different Regions (1, 4 and 8 Regions), compared
  with SQLite, in and out of transactions. `txn-round-trips` › `主キーの項目と行が別の Region にあるとき` fixes the
  rule itself: with the row in the other Region, a point read and a prefix scan return the same answer in one more
  round trip.

**The multi-span scan** (`scan` with `spans`). The Worker-side read of slot spans (used when a transaction has written
into the range it reads) sends the spans a Region holds in one request instead of one request per span. It is the same
scan at the same `readTs` over the same keys; intents and the uncertainty window are checked over all the spans, as
they are for a Coprocessor request. The answer oracle of `cost-oracle` and `declared-key-layout` run such reads inside
transactions with uncommitted writes.

## Running them

```sh
cd specs && ./check.sh                                    # all 273 model checks (Quint 0.33.1, JDK 21)
cd packages/cf-d-infinity
npx vitest run test/q1-q2-replays.test.ts                 # one replay file
npx vitest run test/q3-q7-split-replays.test.ts -t "Q3"   # one model's switches
```
