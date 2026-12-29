#!/usr/bin/env bash
# D∞ v2 形式モデル一括検査 (Quint + TLC)
#   green:   TLC 全探索で違反なし
#   red:     意図的に壊した変種で TLC が反例を検出 (= 成功)
#   witness: 到達可能性 (not(到達したい状態) で反例 = vacuous でない確認)
#   tests:   quint test による決定的シナリオ通過
set -u
cd "$(dirname "$0")" || exit 1

if [ -d "$PWD/.tools/jdk" ]; then
  export JAVA_HOME="$PWD/.tools/jdk"
  export PATH="$PWD/.tools/jdk/bin:$PATH"
elif [ -d "/home/inaridiy/newsqloncf/specs/.tools/jdk" ]; then
  export JAVA_HOME="/home/inaridiy/newsqloncf/specs/.tools/jdk"
  export PATH="/home/inaridiy/newsqloncf/specs/.tools/jdk/bin:$PATH"
fi

if [ -x "$PWD/node_modules/.bin/quint" ]; then
  QUINT=("$PWD/node_modules/.bin/quint")
elif [ -x "/home/inaridiy/newsqloncf/specs/node_modules/.bin/quint" ]; then
  QUINT=("/home/inaridiy/newsqloncf/specs/node_modules/.bin/quint")
else
  QUINT=(npx quint)
fi

pass=0; fail=0
ok()   { pass=$((pass+1)); printf '  ok   %s\n' "$1"; }
bad()  { fail=$((fail+1)); printf '  FAIL %s\n' "$1"; }

tlc_config=()
if [ -n "${TLC_CONFIG:-}" ]; then tlc_config=(--tlc-config="$TLC_CONFIG"); fi

use_free_port() {
  local port
  port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
  server=(--server-endpoint="localhost:$port")
}
use_free_port

# TLC は invariant 以外のエラーでも [violation] を返す。反例の種類と探索完了を確認する。
verify_expect() {
  local expect=$1 file=$2 mod=$3 inv=$4 label=${5:-green} out states elapsed started=$SECONDS rc=0
  out=$("${QUINT[@]}" verify --backend=tlc --verbosity=3 "${server[@]}" "${tlc_config[@]}" \
    --main="$mod" --invariant="$inv" "$file" 2>&1) || rc=$?
  states=$(grep -oE '[0-9,]+ distinct states found' <<<"$out" | tail -1)
  elapsed=$(grep -oE "\[[a-z]+\].*\([0-9]+ms\)" <<<"$out" | grep -oE "[0-9]+ms" | tail -1)
  local summary="$label $mod $inv ($states, TLC ${elapsed:-?}, total $((SECONDS-started))s)"
  if [[ -n "$states" && "$expect" == ok && $rc == 0 &&
        "$out" == *'0 states left on queue.'* && "$out" == *'[ok] No violation found'* ]]; then
    ok "$summary"
  elif [[ -n "$states" && "$expect" == violation && $rc != 0 &&
          "$out" == *'Invariant q_inv is violated.'* && "$out" == *'[violation]'* ]]; then
    ok "$summary"
  else
    bad "$summary (expected $expect)"
    tail -30 <<<"$out"
  fi
}
green()   { verify_expect ok "$@"; }
red()     { verify_expect violation "$@" red; }
witness() { verify_expect violation "$@" witness; }

tests() {
  local file=$1 mod=$2 out
  if out=$("${QUINT[@]}" test --main="$mod" "$file" 2>&1) && [[ $out =~ ([1-9][0-9]*)' passing' ]]; then
    ok "test $mod (${BASH_REMATCH[1]} passing)"
  else
    bad "test $mod"
    tail -20 <<<"$out"
  fi
}

# 時間のかかるモデルは、残りのモデルと並行して別の組で検査し、結果を最後に出す。
lane_pids=(); lane_logs=()
lane() {
  local log
  log=$(mktemp)
  (
    pass=0; fail=0
    use_free_port
    "$1"
    [ "$fail" -eq 0 ]
  ) >"$log" 2>&1 &
  lane_pids+=($!); lane_logs+=("$log")
}
trap 'kill "${lane_pids[@]}" 2>/dev/null; rm -f "${lane_logs[@]}"' EXIT

echo "== D∞ v2 Quint/TLC verification =="

q2=q2_txdo_2pc_serializable
check_q2() {
  green "$q2.qnt" "$q2" safe
  red "$q2.qnt" q2_red_no_read_intent serializable
  red "$q2.qnt" q2_red_async_finalize postCommitVisible
  red "$q2.qnt" q2_red_no_hlc_ceiling serializable
  red "$q2.qnt" q2_red_gc_before_ack atomicOutcome
  red "$q2.qnt" q2_red_no_empty_check serializable
  red "$q2.qnt" q2_red_read_through_intent serializable
  red "$q2.qnt" q2_red_skip_uncertainty_refresh strictExternalOrder
  red "$q2.qnt" q2_red_window_ignores_logical strictExternalOrder
  red "$q2.qnt" q2_red_window_latest_only strictExternalOrder
  red "$q2.qnt" q2_red_hlc_ahead_of_wall strictExternalOrder
  red "$q2.qnt" q2_red_refresh_ignores_intent serializable
  red "$q2.qnt" q2_red_refresh_no_clock serializable
  witness "$q2.qnt" "$q2" noVisibleCommit
  witness "$q2.qnt" "$q2" noAbort
  witness "$q2.qnt" "$q2" noReadRefresh
  tests "$q2.qnt" "$q2"
}

q7=q7_composite_system
q8=q8_mpp_exchange
check_q7_q8() {
  green "$q7.qnt" "$q7" compositeSafe
  red "$q7.qnt" q7_red_cutover_with_intent atomicOutcome
  witness "$q7.qnt" q7_red_cutover_with_intent noLostHalf
  red "$q7.qnt" q7_red_ddl_ignores_split schemaMonotonic
  red "$q7.qnt" q7_red_split_loses_f1_window f1WindowSafe
  witness "$q7.qnt" q7_red_split_loses_f1_window noStaleWrite
  red "$q7.qnt" q7_red_stale_route_double_read noDuplicateRowOwnership
  red "$q7.qnt" q7_red_lost_1pc_outcome_on_split atomicOutcome
  witness "$q7.qnt" "$q7" noOnlineSplit
  green "$q7.qnt" q7_offline_ddl compositeSafe
  witness "$q7.qnt" q7_offline_ddl noJourney
  tests "$q7.qnt" q7_wide

  green "$q8.qnt" "$q8" safe
  red "$q8.qnt" q8_red_unscoped_exchange_path exactlyOnceContribution
  red "$q8.qnt" q8_red_double_count_retry exactlyOnceContribution
  red "$q8.qnt" q8_red_publish_before_all_tasks atomicResultPublish
  red "$q8.qnt" q8_red_gc_active_attempt exchangeSafeGc
  witness "$q8.qnt" "$q8" noRecovery
  tests "$q8.qnt" "$q8"
}

q4=q4_f1_online_ddl
check_q4() {
  green "$q4.qnt" "$q4" safe
  red "$q4.qnt" q4_red_skip_delete_only publicIndexExact
  red "$q4.qnt" q4_red_two_step_epoch_drift f1WindowSafe
  red "$q4.qnt" q4_red_two_step_epoch_drift publicIndexExact
  red "$q4.qnt" q4_red_backfill_clobbers_delete publicIndexExact
  red "$q4.qnt" q4_red_reuse_table_id noCrossTableCorruption
  red "$q4.qnt" q4_red_sweep_before_absent absentIndexEmpty
  witness "$q4.qnt" "$q4" noPublicWithConcurrentDml
  witness "$q4.qnt" "$q4" noCancelledCleanup
  tests "$q4.qnt" "$q4"

  green "$q4.qnt" q4_drop_table_sweep safe
  red "$q4.qnt" q4_red_drop_in_f1_window droppedTableEmpty
  red "$q4.qnt" q4_red_drop_reuses_table_id noCrossTableCorruption
  witness "$q4.qnt" q4_drop_table_sweep noDropSweepWithDml
  tests "$q4.qnt" q4_drop_table_sweep

  green "$q4.qnt" q4_unique_index safe
  red "$q4.qnt" q4_red_unique_backfill_misses_dup uniqueEnforced
  red "$q4.qnt" q4_red_unique_backfill_in_the_past uniqueEnforced
  red "$q4.qnt" q4_red_unique_deletes_foreign_entry uniqueEnforced
  witness "$q4.qnt" q4_unique_index noDuplicateRollback
  tests "$q4.qnt" q4_unique_index

  green "$q4.qnt" q4_unique_partial_index safe
  red "$q4.qnt" q4_red_partial_backfill_includes_excluded entriesSound
  red "$q4.qnt" q4_red_partial_write_only_skips_delete_on_flip entriesSound
  red "$q4.qnt" q4_red_partial_same_value_skips_check uniqueEnforced
  witness "$q4.qnt" q4_unique_partial_index noPublicWithFlip
  witness "$q4.qnt" q4_unique_partial_index noPartialDupCancel
  tests "$q4.qnt" q4_unique_partial_index
}

q9=q9_txn_staged_ddl
check_q9() {
  green "$q9.qnt" "$q9" safe
  red "$q9.qnt" q9_red_leak_uncommitted_ddl atomicSchemaAndData
  red "$q9.qnt" q9_red_leak_uncommitted_ddl noUncommittedVisibility
  red "$q9.qnt" q9_red_lost_concurrent_write serializableMigration
  red "$q9.qnt" q9_red_concurrent_ddl_race atomicSchemaAndData
  red "$q9.qnt" q9_red_concurrent_ddl_race schemaMonotonic
  red "$q9.qnt" q9_red_reuse_rolled_back_id atomicSchemaAndData
  red "$q9.qnt" q9_red_late_staged_write cleanRollback
  red "$q9.qnt" q9_red_trigger_online triggerComplete
  witness "$q9.qnt" "$q9" noMigration
  witness "$q9.qnt" "$q9" noRollback
  witness "$q9.qnt" "$q9" noTrigger
  tests "$q9.qnt" "$q9"
}
q4b=q4b_catalog_lease
check_q4b() {
  green "$q4b.qnt" "$q4b" safe
  red "$q4b.qnt" q4b_red_every_statement_asks asksBounded
  red "$q4b.qnt" q4b_red_takeover_keeps_name leaseCovered
  red "$q4b.qnt" q4b_red_join_earlier_ask answersFresh
  red "$q4b.qnt" q4b_red_wait_forever noStall
  red "$q4b.qnt" q4b_red_ask_after_failures asksBounded
  red "$q4b.qnt" q4b_red_keep_dropped_answer droppedUnseen
  green "$q4b.qnt" q4b_early_return safe
  red "$q4b.qnt" q4b_red_expire_keeps_ask leaseCovered
  witness "$q4b.qnt" "$q4b" noTakeover
  witness "$q4b.qnt" "$q4b" noSharedAnswer
  tests "$q4b.qnt" "$q4b"
}
check_q4_q9() { check_q4; check_q4b; check_q9; }

q10=q10_fts_bm25
check_q10() {
  green "$q10.qnt" q10_fts_drop_sweep droppedTableEmpty
  red "$q10.qnt" q10_red_drop_omits_f_span droppedTableEmpty
  red "$q10.qnt" q10_red_staged_drop_leaks_f droppedTableEmpty
  witness "$q10.qnt" q10_fts_drop_sweep noDropSweepAcrossSplit
  tests "$q10.qnt" q10_fts_drop_sweep

  green "$q10.qnt" q10_fts_bm25 safe
  red "$q10.qnt" q10_red_forgot_old_posting_delete postingsConsistent
  red "$q10.qnt" q10_red_stats_no_read_intent statsConsistent
  red "$q10.qnt" q10_red_stats_skips_empty_doc statsConsistent
  red "$q10.qnt" q10_red_replace_double_counts_stats statsConsistent
  red "$q10.qnt" q10_red_non_atomic_commit postingsConsistent
  red "$q10.qnt" q10_red_query_skips_stats_read querySnapshotExact
  witness "$q10.qnt" q10_fts_bm25 noParallelCrossStripe
  witness "$q10.qnt" q10_fts_bm25 noUpdateAndReplace
  tests "$q10.qnt" q10_fts_bm25

  q11=q11_multipart_wal_toast
  green "$q11.qnt" q11_multipart_wal safe
  red "$q11.qnt" q11_red_partial_wal_part_flush walPartsComplete
  red "$q11.qnt" q11_red_commit_missing_staged_chunk atomicMultiPartApply
  red "$q11.qnt" q11_red_gc_prepared_staged_chunk atomicMultiPartApply
  red "$q11.qnt" q11_red_gc_unflushed_tombstone tombstoneFlushedBeforeGc
  witness "$q11.qnt" q11_multipart_wal noFullJourney
  witness "$q11.qnt" q11_multipart_wal noIdempotentRetry
  tests "$q11.qnt" q11_multipart_wal

  green "$q11.qnt" q11_toast_overflow safe
  red "$q11.qnt" q11_red_toast_shared_blob_id uniqueBlobOwnership
  red "$q11.qnt" q11_red_toast_shared_blob_id snapshotExact
  red "$q11.qnt" q11_red_toast_leak_on_delete noOrphanOverflow
  red "$q11.qnt" q11_red_toast_drop_skips_overflow noOrphanOverflow
  red "$q11.qnt" q11_red_toast_stale_key_move snapshotExact
  red "$q11.qnt" q11_red_toast_split_inside_row snapshotExact
  red "$q11.qnt" q11_red_toast_split_inside_row rowAndChunksTogether
  red "$q11.qnt" q11_red_toast_narrow_span_mpp_miss snapshotExact
  red "$q11.qnt" q11_red_toast_gc_early_overflow snapshotExact
  witness "$q11.qnt" q11_toast_overflow noToastFullJourney
  witness "$q11.qnt" q11_toast_overflow noHistoricalReadAfterUpdate
  tests "$q11.qnt" q11_toast_overflow

  q2b=q2b_single_writer_fence
  green "$q2b.qnt" "$q2b" safe
  red "$q2b.qnt" q2b_red_sw_commit_at_prep_ts serializable
  red "$q2b.qnt" q2b_red_sw_validate_ignores_intent serializable
  red "$q2b.qnt" q2b_red_sw_validate_skips_clock serializable
  red "$q2b.qnt" q2b_red_sw_ignores_observed_clock strictExternalOrder
  red "$q2b.qnt" q2b_red_sw_commit_after_abort atomicOutcome
  red "$q2b.qnt" q2b_red_sw_refresh_ignores_ddl_fence ddlFenceSafe
  red "$q2b.qnt" q2b_red_sw_wait_cycle noWaitCycle
  witness "$q2b.qnt" "$q2b" noSwCommit
  witness "$q2b.qnt" "$q2b" noSwAbortRace
  witness "$q2b.qnt" "$q2b" noDisjointStrict
  tests "$q2b.qnt" "$q2b"

  q2c=q2c_implicit_txdo_reg
  green "$q2c.qnt" "$q2c" safe
  red "$q2c.qnt" q2c_red_forget_inside_commit_and_finalize idempotentCommitReply
  red "$q2c.qnt" q2c_red_commit_ignores_expiry atomicOutcome
  red "$q2c.qnt" q2c_red_gc_abort_tombstone_early atomicOutcome
  red "$q2c.qnt" q2c_red_trust_caller_clock atomicOutcome
  red "$q2c.qnt" q2c_red_non_monotonic_tx_clock atomicOutcome
  red "$q2c.qnt" q2c_red_forgotten_looks_open noForgottenOpenStall
  red "$q2c.qnt" q2c_red_reject_clock_not_persisted noCommitAfterExpiryReject
  witness "$q2c.qnt" "$q2c" noLostReplyRecovery
  witness "$q2c.qnt" "$q2c" noEarlyDrainAbort
  tests "$q2c.qnt" "$q2c"

  q2d=q2d_fifo_lock_queue
  green "$q2d.qnt" q2d_green inv
  red "$q2d.qnt" q2d_red_unordered_acquire noDeadlock
  red "$q2d.qnt" q2d_red_no_floor_ts noStaleReadOnLockedHandoff
  red "$q2d.qnt" q2d_red_leak_on_commit noLockLeakOnTerminal
  red "$q2d.qnt" q2d_red_split_leaks_locks splitClearsLocks
  red "$q2d.qnt" q2d_red_unbounded_queue boundedQueue
  red "$q2d.qnt" q2d_red_skip_occ_on_fallback serializableOk
  witness "$q2d.qnt" q2d_green noFifoHandoff
  witness "$q2d.qnt" q2d_green noSplitWakeup
  tests "$q2d.qnt" q2d_green

  q2e=q2e_known_input_unit_retry
  green "$q2e.qnt" q2e_green inv
  green "$q2e.qnt" q2e_online_ddl jobExact
  green "$q2e.qnt" q2e_boundary boundary
  red "$q2e.qnt" q2e_red_retry_unknown exactlyOnce
  red "$q2e.qnt" q2e_red_forget_learnt_keys boundedConflicts
  red "$q2e.qnt" q2e_red_reuse_reads counterExact
  red "$q2e.qnt" q2e_red_keep_connection_state connectionFresh
  red "$q2e.qnt" q2e_red_unordered_acquire noDeadlock
  red "$q2e.qnt" q2e_red_fresh_job_id jobExact
  red "$q2e.qnt" q2e_red_restart_request noStepTwice
  red "$q2e.qnt" q2e_red_retry_open_txn openUntouched
  red "$q2e.qnt" q2e_red_stale_step_results lastRunOnly
  witness "$q2e.qnt" q2e_green noRetrySuccess
  witness "$q2e.qnt" q2e_green noUnknownApplied
  witness "$q2e.qnt" q2e_online_ddl noResumeAfterFailure
  witness "$q2e.qnt" q2e_boundary noWholeTxnRetry
  tests "$q2e.qnt" q2e_green
  tests "$q2e.qnt" q2e_online_ddl
}

q12=q12_backup_restore
check_q12() {
  green "$q12.qnt" q12_backup_cut safe
  red "$q12.qnt" q12_red_export_ignores_intent exactCut
  red "$q12.qnt" q12_red_own_clock_only ackedIncluded
  red "$q12.qnt" q12_red_counter_before_pin counterCovers
  red "$q12.qnt" q12_red_write_only_index_as_public indexExact
  red "$q12.qnt" q12_red_catalog_after_pin indexExact
  red "$q12.qnt" q12_red_pin_skips_epoch_check indexExact
  red "$q12.qnt" q12_red_pin_ignores_ddl_fence indexExact
  witness "$q12.qnt" q12_backup_cut noWaitedCut
  witness "$q12.qnt" q12_backup_cut noCutAcrossDrop
  witness "$q12.qnt" q12_backup_cut noCutBeforePublic
  witness "$q12.qnt" q12_backup_cut noCutAfterAbortedDrop
  witness "$q12.qnt" q12_backup_cut noCutBesideDrop
  tests "$q12.qnt" q12_backup_cut

  green "$q12.qnt" q12_backup_store safe
  red "$q12.qnt" q12_red_manifest_before_parts completeOnly
  red "$q12.qnt" q12_red_unscoped_part_path completeOnly
  red "$q12.qnt" q12_red_part_path_by_start_key completeOnly
  red "$q12.qnt" q12_red_manifest_lists_all_parts completeOnly
  red "$q12.qnt" q12_red_unconditional_manifest oneManifest
  red "$q12.qnt" q12_red_delete_without_tombstone completeOnly
  witness "$q12.qnt" q12_backup_store noLateLoser
  witness "$q12.qnt" q12_backup_store noMixedLayout
  witness "$q12.qnt" q12_backup_store noDeleteRace
  tests "$q12.qnt" q12_backup_store

  green "$q12.qnt" q12_restore safe
  red "$q12.qnt" q12_red_routes_before_hydration restoreAtomic
  red "$q12.qnt" q12_red_restore_skips_missing_part restoreAtomic
  red "$q12.qnt" q12_red_restore_into_used_prefix restoreAtomic
  red "$q12.qnt" q12_red_no_clock_floor afterRestore
  red "$q12.qnt" q12_red_restore_drops_counter afterRestore
  witness "$q12.qnt" q12_restore noResumedRestore
  witness "$q12.qnt" q12_restore noDeletedMidway
  tests "$q12.qnt" q12_restore
}

q1=q1_mvcc_storage_gc
green "$q1.qnt" "$q1" safe
# 初回の Apalache の取得が重ならないように、最初の 1 件が終わってから始める。
lane check_q2
lane check_q7_q8
lane check_q4_q9
lane check_q10
lane check_q12
red "$q1.qnt" q1_red_flush_by_c walComplete
red "$q1.qnt" q1_red_gc_early snapshotExact
red "$q1.qnt" q1_red_ignore_tombstone snapshotExact
red "$q1.qnt" q1_red_gc_tombstone_early snapshotExact
red "$q1.qnt" q1_red_wrong_born_ts snapshotExact
red "$q1.qnt" q1_red_gc_ended_early appliedOnce
witness "$q1.qnt" "$q1" noLateRead
tests "$q1.qnt" "$q1"

green "$q1.qnt" q1_bounded_erasure safe
red "$q1.qnt" q1_red_erase_no_time_seal physicalErasureComplete
red "$q1.qnt" q1_red_erase_undo_only_low_water physicalErasureComplete
red "$q1.qnt" q1_red_erase_sst_before_do_gc physicalErasureComplete
red "$q1.qnt" q1_red_erase_settle_before_r2_sweep physicalErasureComplete
witness "$q1.qnt" q1_bounded_erasure noQuietFullErasure
tests "$q1.qnt" q1_bounded_erasure

q3=q3_split_lr_cutover
green "$q3.qnt" "$q3" safe
red "$q3.qnt" q3_red_parent_self_unfence singleOwner
red "$q3.qnt" q3_red_drain_skips_read_intent zeroLiveStateMoved
red "$q3.qnt" q3_red_no_clock_inherit historyAndClockPreserved
red "$q3.qnt" q3_red_no_history_sst historyAndClockPreserved
red "$q3.qnt" q3_red_duplicate_split singleOwner
red "$q3.qnt" q3_red_fuzzy_sst_undo_first historyAndClockPreserved
red "$q3.qnt" q3_red_fuzzy_sst_first_low_water historyAndClockPreserved
red "$q3.qnt" q3_red_fuzzy_sst_wrong_start_seq historyAndClockPreserved
witness "$q3.qnt" "$q3" noCommit
witness "$q3.qnt" "$q3" noResume
witness "$q3.qnt" "$q3" noFuzzySplit
tests "$q3.qnt" "$q3"

q3b=q3b_split_trigger
green "$q3b.qnt" "$q3b" safe
red "$q3b.qnt" q3b_red_rewish_resets_backoff noSpin
red "$q3b.qnt" q3b_red_yield_not_counted noSpin
red "$q3b.qnt" q3b_red_alarm_ignores_waiting_ddl ddlNotStarved
red "$q3b.qnt" q3b_red_keep_wish_of_retired noStaleWish
red "$q3b.qnt" q3b_red_wish_does_not_arm alarmOnTime
red "$q3b.qnt" q3b_red_alarm_stays_late alarmOnTime
red "$q3b.qnt" q3b_red_resume_without_recover deadSplitRecovered
red "$q3b.qnt" q3b_red_abort_not_counted noSpin
red "$q3b.qnt" q3b_red_operator_retries_same_id operatorOnce
red "$q3b.qnt" q3b_red_trigger_on_total_only noSplitBelowFloor
red "$q3b.qnt" q3b_red_border_at_edge childrenSmaller
witness "$q3b.qnt" "$q3b" noServedAfterCrash
witness "$q3b.qnt" "$q3b" noDdlWaitsCutover
witness "$q3b.qnt" "$q3b" noOperatorCommit
witness "$q3b.qnt" "$q3b" noOperatorAbortInCooldown
witness "$q3b.qnt" "$q3b" noCooldownAlarm
witness "$q3b.qnt" "$q3b" noOnlineAcrossSplit
tests "$q3b.qnt" "$q3b"

green "$q3b.qnt" q3b_second_generation safe
witness "$q3b.qnt" q3b_second_generation noSecondSplit
tests "$q3b.qnt" q3b_second_generation

q5=q5_unique_secondary_kv
green "$q5.qnt" "$q5" safe
red "$q5.qnt" q5_red_no_unique_read_check uniqueEnforced
red "$q5.qnt" q5_red_null_collides lookupMatchesScan
red "$q5.qnt" q5_red_forgot_old_index_delete lookupMatchesScan
red "$q5.qnt" q5_red_non_atomic_commit indexConsistent
witness "$q5.qnt" "$q5" noMultiNullAndUpsert
tests "$q5.qnt" "$q5"

green "$q5.qnt" q5_partial_unique_kv safe
red "$q5.qnt" q5_red_partial_forgot_delete_on_false indexConsistent
red "$q5.qnt" q5_red_partial_checks_excluded_row conflictMatchesScan
witness "$q5.qnt" q5_partial_unique_kv noFlipAndReuse
witness "$q5.qnt" q5_partial_unique_kv noPartialUpsert
tests "$q5.qnt" q5_partial_unique_kv

q6=q6_r2_snapshot_mpp
green "$q6.qnt" "$q6" safe
red "$q6.qnt" q6_red_skip_unflushed_tail snapshotEquivalence
red "$q6.qnt" q6_red_gc_drops_pinned_sst gcNonInterference
red "$q6.qnt" q6_red_tombstone_ignored_in_merge snapshotEquivalence
red "$q6.qnt" q6_red_split_double_or_miss snapshotEquivalence
witness "$q6.qnt" "$q6" noMixedScan
tests "$q6.qnt" "$q6"

green "$q6.qnt" q6_paged_sst safe
red "$q6.qnt" q6_red_fuzzy_sst_wrong_start_seq snapshotEquivalence
witness "$q6.qnt" q6_paged_sst noFuzzyScan
tests "$q6.qnt" q6_paged_sst

for i in "${!lane_pids[@]}"; do
  log=${lane_logs[$i]}
  wait "${lane_pids[$i]}"; rc=$?
  cat "$log"
  pass=$((pass + $(grep -c '^  ok ' "$log")))
  fail=$((fail + $(grep -c '^  FAIL ' "$log")))
  if [ "$rc" -ne 0 ] && ! grep -q '^  FAIL ' "$log"; then bad "lane $((i+1)) (aborted)"; fi
done

printf '\nPassed: %d, Failed: %d\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
