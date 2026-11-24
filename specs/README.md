# design.md の危険箇所の Quint / TLC 検査

`docs/design.md` のプロトコルのうち、壊れると直列化可能性・原子性・データ損失につながる 6 箇所を Quint でモデル化し、TLC で有限モデルを全探索した。

注意: ここでの「全探索で違反なし」は、**各モデルに書いた小さな定数 (シャード 2、取引 2〜3、キー 4、時刻は小さな整数) の範囲で反例が存在しない**ことを意味する。任意サイズの証明ではない。M4 だけは Apalache で帰納的不変条件も確認した (こちらは定数の範囲内で帰納的であることの証明になる)。

## 実行

```sh
cd specs
./check.sh            # green の全探索 + red の反例確認 + witness + run テスト + M4 の帰納的不変条件
HEAVY=1 ./check.sh    # 加えて M1 を取引 3 件で全探索 (数分〜)
TLC_CONFIG=/path/to/tlc.json ./check.sh   # TLC の heap と worker の数を渡す。中身は { "maxHeap": "-Xmx2500m", "workers": 8 } の形
```

quint は TLC を `-Xmx8G` で起動する。コマンド行の指定なので、`JAVA_TOOL_OPTIONS=-Xmx...` では下がらない (下がるのは、TLA+ に直す Apalache の側だけである)。メモリの少ない計算機では `TLC_CONFIG` を使う。

個別には `export JAVA_HOME=$PWD/.tools/jdk PATH=$PWD/.tools/jdk/bin:$PATH` の後、

```sh
npx quint verify --backend=tlc --main=m1_green --invariant=serializable m1_serializable_commit.qnt
npx quint test   --main=m1_red_g m1_serializable_commit.qnt
npx quint run    --main=m1_red_g --invariant=serializable --mbt --out-itf=traces/x.itf.json m1_serializable_commit.qnt
```

red と green は同じ core モジュールを `const` フラグで切り替えたインスタンスである (`import m1_core(RED_A = true, ...)`)。モデルの整理で危険な条件を消してしまわないよう、各 red の反例は `run xxxTest = init.then(...).expect(not(inv))` の決定的テストとしても固定している。`traces/` には `quint run --mbt` で出力した ITF トレース (各状態に `mbt::actionTaken` と `mbt::nondetPicks` が付く) を置いた。実装への再生に使える。

## 結果一覧

| モデル | invariant | 定数 | 到達状態数 (distinct) | 深さ | 結果 |
|---|---|---|---|---|---|
| M1 `m1_green` | `serializable` | 2 shard, 4 key, 2 txn, tick 上限 2 | 635,205 (生成 1,362,029) | 19 | No violation |
| M1 `m1_green3` | `serializable` | 同上、3 txn | 25 分で打ち切り: 2.4 億 distinct、キュー 4,000 万 | 19 (未完) | 未完 (違反は見つかっていない。完全探索ではない) |
| M1 `m1_red_a`、`m1_red_b`、`m1_red_c`、`m1_red_d`、`m1_red_e`、`m1_red_g` | `serializable` | 同上 | 各 3〜30 万で反例 | 13〜14 | 反例 (6 本すべて) |
| M2 `m2_green` | `atomicVisibility` | M1 と同じ | 635,205 | 19 | No violation |
| M2 `m2_red` | `atomicVisibility` | 同上 | 295,642 で反例 | 13 | 反例 |
| M3 `m3_green` | `recovery` | 参加者 2、restart 2 回まで | 12,488 | 22 | No violation |
| M3 `m3_red` | `recovery` | 同上 | 3,612 で反例 | 12 | 反例 |
| M4 `m4_green` | `commitAfterRead` | 時計 0..3、T 0..3、commit 2 回 | 226 | 8 | No violation |
| M4 `m4_green_lease` | `commitAfterRead` | 同上、LEASE 2 | 394 | 8 | No violation |
| M4 `m4_green` | `inductive ⇒ commitAfterRead` | 同上 | (Apalache) | | 帰納的不変条件を確認 |
| M4 `m4_red` | `commitAfterRead` | 同上 | 252 で反例 | 8 | 反例 |
| M5 `m5_green` | `splitSafe` | key 2、write 3、intent 2、worker 2 | 14,592 (生成 68,013) | 8 | No violation |
| M5 `m5_red_switch` / `m5_red_intents` | `splitSafe` | 同上 | 反例 | | 反例 |
| M6 `m6_green` | `watermarkSafe` | shard 2、SKEW 1、MARGIN 2、DELAY 1、now 0..6、write 2/shard | 34,053,946 (生成 1.9 億、251 s) | 22 | No violation |
| M6 `m6_red_dirty` / `m6_red_resolved` / `m6_red_skew` | `watermarkSafe` | 同上 (skew は SKEW 2) | 反例 | | 反例 |
| M6 `m6_red_skew` | `watermarkSafeOrDetected` | SKEW 2 | 90,863,609 (569 s、HEAVY) | 24 | No violation (遅延検出で補える) |
| M5b `m5b_green` | `migrationSafe` | P/C、group 2、write 2、intent 1、worker 2、tick 2、T 0..6 | 9,719,448 (生成 9,692 万。`finishRange` を足す前は 9,512,226) | 22 | No violation |
| M5b `m5b_red_s3` / `m5b_red_s3_parent` / `m5b_red_p2` / `m5b_red_p2_window` / `m5b_red_intents` | `migrationSafe` | 同上 | 反例 | | 反例 (5 本すべて) |
| M5b `m5b_green_range` | `migrationSafe` (`noWriteBelowRead` を含む) | 同上で T 0..3、答えた読みの時刻を覚える、範囲の移動を終える手順あり | 8,306,186 (76 s) | | No violation |
| M5b `m5b_red_range` | `noWriteBelowRead` | 同上、移動を終えるときに親の時計を子へ渡さない | 25,013 で反例 | | 反例 |
| M5b `m5b_red_emptied` | `readConsistent` | P/C、group 2、write 2、intent 1、worker 2、tick 2、T 0..4、行を全部消す書き込みをグループごとに 1 回。床なし (2026-11-14 の実装) | 約 4 万で反例 | 最短の反例は 6 手 | 反例 (実装の欠陥) |
| M5b `m5b_green_floor` | `floorSafe` (= migrationSafe ∧ openReadConsistent ∧ clockAboveFloor) | 同上、範囲の床あり | 20,667,159 (生成 1.72 億) | 23 | No violation |
| M5b `m5b_green_floor_clock` | `floorSafe` (`noWriteBelowRead` を含む) | 同上、答えた読みの時刻を覚える、取引 X なし | 4,150,998 (生成 3,481 万) | 21 | No violation |
| M5b `m5b_green_floor_clock_x` | `floorSafe` (`noWriteBelowRead` を含む) | 答えた読みの時刻を覚える、取引 X あり、削除は X が書くグループ 1 だけ、T 0..3 (HEAVY) | 29,856,308 (生成 2.27 億) | 22 | No violation |
| M5b `m5b_red_floor_volatile` / `m5b_red_floor_no_clock` | `readConsistent` | `m5b_green_floor` から条件を 1 つずつ外す (床を子の再起動で忘れる / 移動を終えるときに親の時計を渡さない) | 反例 | 最短の反例は 7 / 9 手 | 反例 (2 本とも) |
| M5b `m5b_green_floor_resplit` | `floorSafe` | 範囲の床あり。子が受け取り終えた範囲を、新しい空のシャードへもう一度移す。削除は両方のグループ、tick 1、T 0..5、取引 X なし | 6,127,304 (生成 3,933 万) | 28 | No violation |
| M5b `m5b_green_floor_resplit_x` | `floorSafe` | 同上、取引 X あり、削除は X が書くグループ 1 だけ、tick なし、T 0..4 (HEAVY) | 43,323,996 (生成 2.55 億) | 29 | No violation |
| M5c `m5c_green` / `m5c_green3` | `m5cSafe` と `delivers` (時相) | S0、S2、グループ 1 つ、確定した取引 Y の intent が S0 にあり、S0 への phase 2 が遅れる。移動 2 回 / 3 回 | 130 / 305 | 17 / | No violation |
| M5c `m5c_red_clear_at_start` | `deliveredApplied` / `noLostWrite` | 段 4 のコード: 戻る移動の start で「渡した」印を外す | 49 / 112 で反例 | | 反例 (2 本とも) |
| M5c `m5c_red_follow_stale` | `boundedForwards` | 段 4 より前のコード: 転送の記録を全部たどる | 100 で反例 | | 反例 |
| M5c `m5c_red_rehand` | `handsUnderFence` / `boundedForwards` | 問題 55: 終わった移動の遅れた pull に、範囲が戻った親がグループを渡し直す | 68 / 158 で反例 | | 反例 (2 本とも) |
| M5d `m5d_green_return` / `m5d_green_chain` / `m5d_green_return3` / `m5d_green_groups` | `m5dSafe` (`m5d_green_return` と `m5d_green_chain` は `m5dLive` (時相) も) | シャード 3、範囲 1 つ。移動の列は 0 → 1 → 0 / 0 → 1 → 2 / 0 → 1 → 0 → 1 (取引なし) / 0 → 1 → 0 でグループ 2 つ (持ち主の書き込みと再起動なし)。ほかは、グループ 1 つ、取引 1 つ、持ち主の書き込みと削除、再起動 1 回 | 137,091 / 141,993 / 101,154 / 319,104 | 32 / 32 / 36 / 40 | No violation |
| M5d `m5d_code_return` / `m5d_code_chain` / `m5d_code_return3` | `deliveredApplied`、`ownerHasTruth`、`markMatchesRecord` / `deliveredApplied`、`ackWillLand`、`movesClose` (時相) / `ownerHasTruth` | `5808b08` のコード: 親の規則も子の規則もなく、印は手ごとに書き換える (類の 1 から 7) | 反例 | | 反例 (7 本すべて) |
| M5d `m5d_code_parent_rule` / `m5d_code_parent_rule_return` / `m5d_code_parent_rule3` / `m5d_code_child_rule` / `m5d_code_child_rule3` / `m5d_code_derived_return` / `m5d_code_derived_return3` | `deliveredApplied` / `ownerHasTruth` / `deliveredApplied`、`ownerHasTruth` / `rowsOnlyAtOwner`、`ackWillLand`、`ownerHasTruth` / `ownerHasTruth` | `5808b08` のコードに、親の規則だけ / 子の規則だけ / 印の関数だけを入れる | 反例 | | 反例 (8 本すべて) |
| M5d `m5d_code_child_rule_chain` / `m5d_code_derived_chain` | `m5dData` | 同上で、戻らない列 (0 → 1 → 2)。子の規則だけ / 印の関数だけ | 86,509 / 84,009 | | No violation |
| M5d `m5d_red_rehand` / `m5d_red_late_ack` | `handsUnderFence`、`noFailedWrite` / `handsUnderFence` | 緑から、親の規則 (pull) / ack の規則だけを外す | 反例 | | 反例。`m5d_red_rehand` の `m5dData` (178,031) と `m5d_red_late_ack` の `m5dOutcome` (177,129。HEAVY) は No violation |
| M5d `m5d_red_child_stale` / `m5d_red_finished_refusal` / `m5d_red_ask_once` | `ownerHasTruth`、`receivesUnderIncoming` / `noMoveRefusal` / `noMoveRefusal` | 緑から、子の規則 / 「渡し終えた」は答え / 尋ね直しを外す | 反例 | | 反例 (4 本すべて) |
| M5d `m5d_red_boot_differs` / `m5d_red_mark_before_write` | `marksDerived`、`deliveredApplied` / `markMatchesRecord` | 印を手ごとに書き換える / 書き込みより前に付ける。どちらも、親の規則も外す | 反例 | | 反例。`m5d_red_boot_differs` の `markMatchesRecord` (356,402。HEAVY) は No violation |
| M5d `m5d_marks_return` / `m5d_marks_chain` (HEAVY) | `m5dSafe` | 親の規則と子の規則があり、印は `5808b08` のとおりに書き換える | 137,091 / 141,993 | | No violation |
| M5d `m5d_prototype_return` / `m5d_prototype_return3` | `m5dOutcome` / `noMoveRefusal`、`m5dData` (HEAVY) | 読み直しの試作: 親の規則 (pull だけ)、子の規則、「渡し終えた」は答え。ack と文の尋ね方は `5808b08` のまま | 177,129 / 反例、318,128 | | `m5dOutcome` と `m5dData` は No violation。`noMoveRefusal` は反例 |
| M7 `m7_green` | `restoreCorrect` | shard 2、APPROX 1、MARGIN 1、now 0..4、write 2/shard | 46,114,036 (生成 1.5 億、123 s) | 26 | No violation |
| M7 `m7_red` | `restoreCorrect` | 同上 | 反例 | | 反例 |

| M1b `m1b_green` | `serializable` / `atomicVisibility` | M1 + read-time refresh、2 txn、tick 2 | 741,431 (生成 1,639,085) | 21 | No violation |
| M1b `m1b_green_bump` | `freshReadPicked` (claim 3、修正案あり) | 同上 | 720,951 | 21 | No violation |
| M1b `m1b_green` | `freshReadPicked` (claim 3、修正前) | 同上 | 反例 | | 反例 (autocommit の 1 シャード読み) |
| M1b `m1b_green_bump` | `freshReadSeq` (claim 3、取引の 2 文目) | 同上 | 反例 | | 反例 (範囲外) |
| M1b `m1b_red_ra` / `m1b_red_rc` | `serializable` | (a) は 3 txn・tick なし (深さ 14 で反例)、(c) は 2 txn | 反例 | 14 / 13 | 反例 |
| M1b `m1b_red_rb` | `serializable` | 2 txn | 746,359 | 21 | No violation (保守的で安全) |
| M8 `m8_green` | `fcw` | key 2、commit 3 回、prune / DROP / restart | 387 | 8 | No violation |
| M8 `m8_red_drop` | `fcw` | 同上 | 反例 | | 反例 |
| M8 `m8_red_latest` | `fcw` | 同上 | 387 | 8 | No violation |

| M9 `m9_green` | `protocolSafe` (= serializable ∧ atomicVisibility ∧ writeSerial ∧ noDeadlock ∧ atomicWrites)、`noLostWakeup`、`noYoungDie` | 2 txn、11 テンプレート、tick 1、ロック TTL / 再起動 / 待ち行列あり | 1,365,302 | 22 | No violation |
| M9 `m9_red_ro_skip` / `m9_red_second_f` / `m9_red_imm_read_t` / `m9_red_skip_lost` / `m9_red_f_is_t` / `m9_red_wound_prepared` / `m9_red_no_pred` / `m9_red_prepare_waits` / `m9_red_wait_die` (9 本) | `protocolSafe` / `noYoungDie` | 同上 | 反例 | | 反例 |
| M9 `m9_green3` | `noLostWakeup` | 3 txn、他は `m9_green` と同じ | 2.2 億以上 (未完了) | 16 まで全探索 | 違反なし。深さ 17 の途中でディスク (約 42 GB) が尽きて中断。全探索の証明ではない。`check.sh` には含めない |
| M9 `m9_green3` (ランダム探索) | `noLostWakeup` | 同上。`quint run --max-steps=40 --max-samples=3000000` | 約 300 万本の経路 (最長 33 手) | | 違反なし。同じ設定で `m9_red_leave_silent` の反例は 6 秒で見つかる |
| M9 `m9_impl_wake` / `m9_red_leave_silent` | `noLostWakeup` | 実装どおりの起こし方 / 去るとき起こさない (3 txn) | 反例 | | 反例 (実装の欠陥) |
| M10 `m10_green` | `safe` (= noCommitAfterIgnored ∧ noLostCommit) | 取引 2 件、時計 0〜6、保持 R = 3、受付年齢 G = 1、anchor 再起動と COMMIT の再配送あり | 94,653 | 25 | No violation |
| M10 `m10_red_no_guard` / `m10_red_gc_undone` / `m10_red_guard_too_long` (3 本) | `safe` | 年齢の検査なし / 適用前の記録を消す / G ≥ R | 反例 | | 反例 |
| M11 `m11_green` | `schemaSafe` (= indexComplete ∧ noDangling ∧ uniqueSafe ∧ noLostWrite ∧ noResurrect) | shard 2、行 2、値 0〜2、取引 2 件、DDL は CREATE INDEX (グローバル) 1 本、修正案あり | 790,150 (生成 2,564,343、7 s) | 21 | No violation |
| M11 `m11_green_unique` | `schemaSafe` | 同上、DDL は CREATE UNIQUE INDEX | 643,171 (生成 2,143,445、5 s) | 21 | No violation |
| M11 `m11_green_unique_colocated` | `schemaSafe` | 同上、2 行とも S1 (取引は 1 シャードだけ) | 36,495 (生成 118,777、2 s) | 15 | No violation |
| M11 `m11_green_recreate` | `schemaSafe` | DDL は DROP TABLE と CREATE TABLE (作り直し) | 175,899 (生成 447,925、3 s) | 17 | No violation |
| M11 `m11_fix_recheck_only` / `m11_fix_drain_only` | `schemaSafe` | `m11_green` から修正案を 1 つ外す (適用前の決着 / anchor の確認し直し) | 1,046,920 / 834,214 (8 s / 7 s) | 21 | No violation (index の DDL はどちらか一方で足りる) |
| M11 `m11_index_no_sync` | `schemaSafe` | `m11_green` から全シャードへの先行適用を外す | 886,050 (生成 3,652,387、11 s) | 21 | No violation (index の DDL では先行適用がなくても安全) |
| M11 `m11_impl` | `schemaSafe` | 実装どおり (修正案を 5 つとも外す)、取引 2 件 | 約 15 万で反例 | 反例は 12 状態 | 反例 (実装の欠陥) |
| M11 `m11_impl_wait` / `_inflight` / `_backfill` / `_chunk` / `_drop` | `schemaSafe` | 修正案を 1 つずつ外す、取引 1 件 | 各 約 700〜3,900 で反例 | 反例は 12 / 13 / 11 / 12 / 8 状態 | 反例 (5 本すべて、実装の欠陥) |
| M11 `m11_red_no_reject` / `_early_public` / `_no_write_only` / `_no_sync` | `schemaSafe` | 実装にある防御を 1 つずつ外す、取引 1 件 | 各 約 80〜3,000 で反例 | 反例は 12 / 3 / 11 / 7 状態 | 反例 (4 本すべて) |
| M12 `m12_green` | `buildSafe` (= indexMatches ∧ noWriteWhileLocked ∧ notRelied ∧ oneExit ∧ noIntentWhileLocked) | 行 2 (シャード 2)、値 0〜2 (最初の値は任意、重複あり)、取引 2 件、DDL は CREATE UNIQUE INDEX 1 本、期限切れあり | 50,428 (生成 174,301、1 s) | 13 | No violation |
| M12 `m12_green_shard_only` | `buildSafe` | 同上、Worker は先に断らない | 99,418 (生成 365,322、1 s) | 13 | No violation |
| M12 `m12_red_online` | `indexMatches` / `notRelied` | 2026-11 までの設計 (作りながら書く) | 反例 | 反例は 11 / 4 状態 | 反例 (実装の欠陥) |
| M12 `m12_red_repin` | `indexMatches` | 取引が、計画し直さずに新しい版を名乗る | 反例 | 反例は 12 状態 | 反例 (実装の欠陥) |
| M12 `m12_red_no_lock` / `_visible` / `_no_drain` / `_stale` / `_two_exits` / `_scan_early` | `indexMatches` / `notRelied` / `noWriteWhileLocked` / `indexMatches` / `oneExit` / `indexMatches` | 決めた設計から条件を 1 つずつ外す | 反例 | 反例は 10 / 3 / 6 / 11 / 7 / 8 状態 | 反例 (6 本すべて) |
| M12 `m12_clock_green` | `publishIsAPoint` | シャード 2、時計 0〜3、index を使わない書き込みと使う文、公開の版が時刻を運ぶ | 1,788 (生成 5,213、1 s) | 15 | No violation |
| M12 `m12_clock_red_no_clock` / `_skip_empty` | `publishIsAPoint` | 公開の版が時刻を運ばない / 行のないシャードを読まない | 反例 | 反例は 13 / 9 状態 | 反例 (2 本とも) |
| M13 `m13_green` | `boundarySafe` (= prefixOfScript ∧ pinned ∧ ownDdlVisible ∧ completeWhenOk) | 1 つの接続の文 (書き込み、DDL、書き込み、DDL、書き込み、COMMIT)、別の接続の DDL 1 回、確定の競合、1 度のやり直し | 52 | 10 | No violation |
| M13 `m13_red_main` / `_pin_only` / `_repin` / `_retry_whole` / `_ddl_anyway` | `prefixOfScript` / `ownDdlVisible` / `pinned` / `prefixOfScript` / `prefixOfScript` | 決めた設計から条件を 1 つずつ外す (`_main` は 2026-11 までの実装) | 反例 | 反例は 4 / 5 / 11 / 10 / 10 手 | 反例 (5 本すべて) |
| M14 `m14_green` | `guardSafe` (= noLostWrite ∧ oneExit) | 古い表の行を持つシャード 2、別の接続の書き込み 2 回 (prepare と確定)、時計 0〜5、禁止の期限切れあり | 92,634 | 20 | No violation |
| M14 `m14_red_no_lock` / `_no_check` / `_check_early` / `_no_drain` / `_untied` / `_commit_ts` | `noLostWrite` | 決めた設計から条件を 1 つずつ外す | 反例 | 反例は 15 / 11 / 14 / 14 / 17 / 15 手 | 反例 (6 本すべて) |
| M15 `m15_green` | `servable` | 親、子、分割に関わらないシャード 1 つ (最新の版の適用に失敗して取り消すことがある)、版 0〜3、要求は最新の版で計画、枠の期限切れと、分割を進める側の停止あり | 2,524 | 21 | No violation |
| M15 `m15_red_no_slot` / `_stale_begin` / `_early_release` / `_no_based_on` / `_late_start` | `servable` | 決めた設計から条件を 1 つずつ外す (`_no_slot` は 2026-11 までの実装) | 反例 | 反例は 12 / 16 / 12 / 13 / 14 手 | 反例 (5 本すべて) |
| M16 `m16_green` | `committedApplies` | 行 3 つ、値 2 種類と不在、取引 2 つ (1 行か 2 行を書く)、決着と適用は別の段 | 7,197 | | No violation |
| M16 `m16_red_body_only` / `_intents_only` | `committedApplies` | prepare の 2 つの状態の確かめ方から 1 つずつ外す | 反例 | 手で書いた run は 6 / 5 手 | 反例 (2 本とも) |

witness (vacuous でないことの確認。`not(到達したい状態)` を invariant にして違反 = 到達可能):

| モデル | witness | 内容 |
|---|---|---|
| M1 | `witnessCrossCommit` | クロスシャード取引が commit し両シャードに適用される |
| M1 | `witnessRefreshCommit` | refresh を経由して commit する取引がある |
| M1 | `witnessROSeesCross` | 読み取り専用取引がクロスシャード書き込みを両方のシャードで見る |
| M3 | `witnessAllApplied` | 全参加者に適用され Worker が Committed を受け取る |
| M3 | `witnessTombstoneAfterRestart` | restart 後に tombstone で決着し Worker が status 照会で Aborted を知る |
| M4 | `witnessCommitAfterRestartRead` | 読みの後に commit が起きる |
| M5 | `witnessDoneWithBoth` | 親と子の両方で write を受理して Done に到達 |
| M5 | `witnessIntentResolvedAtChild` | 親に置かれた intent が子で解決される |
| M6 | `witnessPublished`, `witnessIntentApplied` | W が公開され、intent が適用された commit も flush される |
| M5b | `witnessMovedAndWritten` | 全グループが移動し、子で write を受理し、X も適用された |
| M5b | `witnessIntentMovedThenApplied` | 親で prepare した intent が子へ移り、子で適用された |
| M5b | `witnessOpenWritten` (`m5b_green_range`) | 子が到着なしで受け持ったグループに、子が書き込みを受理した |
| M5b | `witnessEmptiedWritten` (`m5b_green_floor`) | 親が移動の前に空にしたグループを、子が到着なしで受け持ち、その後で子が書き込みを受理した |
| M5b | `witnessEmptiedRead` (`m5b_green_floor_clock`) | 親が移動の前に空にしたグループを、子が床以上の T で答えた (床があっても、読みを全部断ってはいない) |
| M5b | `witnessSecondHopWritten` / `witnessSecondHopEmptied` (`m5b_green_floor_resplit`) | 範囲を移し直した後で、新しい子が全部のグループを受け持って書き込みを受理した / 最初の親が空にしたグループを、新しい子が到着なしで受け持った |
| M5b | `witnessLateFinish` (`m5b_green_floor_clock`) | 渡した空のグループの応答が飛んでいる間に親が終え、子が受け持った範囲に書き込みを受けた |
| M7 | `witnessRestoredNonEmpty` | 全シャードを復元し、復元結果が空でない |
| M8 | `witnessAdmitAfterRestart` | 再起動で索引を失い `__log` から再構築した後に新しい書き込みを受理する |
| M9 | `witnessPessWaitedCommit` / `witnessWoundTaken` / `witnessImmROValidated` / `witnessSecondDml` | 待った悲観取引が commit、wound で奪う、IMMEDIATE 読み取り専用が検証を通して commit、2 回目の DML を経て commit |
| M10 | `witnessGc` | anchor の記録が保持時間 R 経過で GC される |
| M11 | `witnessPublicWithWriters` | DDL の途中に、index を知らない計画の取引と write-only の計画の取引が 1 件ずつ確定し、index が 2 行とも持って public になる |
| M11 | `witnessStaleRejected` | 古い catalog の要求がシャードに拒否され、index は public になる |
| M11 | `witnessCrossDuringDdl` | 2PC の取引が DDL の途中で確定し、両方のシャードに適用された後で public になる |
| M11 | `witnessUniqueFailed` / `witnessUniquePublic` | 重複があって UNIQUE index の作成が失敗する。重複がなければ 2 行を持って public になる |
| M11 | `witnessRecreateWritten` | 表を作り直した後に書いた行が残る |
| M12 | `witnessPublicThenWrite` | index が公開された後で、index を使う書き込みが 2 件確定し、2 行とも値と項目を持つ |
| M12 | `witnessWithdrawnOnDuplicate` | 最初から同じ値の行が 2 つあり、index の作成が取り消される |
| M12 | `witnessRefusedByLock` (`m12_green_shard_only`) | 作っている最中の版で計画された書き込みを、シャードが断る |
| M12 | `witnessAwareOnSlowShard` (`m12_clock_green`) | 時計の遅いシャードが公開の版を適用し、そこで index を使う文が、別のシャードの古い書き込みを全部見る |
| M13 | `witnessRetriedAndDone` / `witnessOtherDdlThenDone` | 確定を断られた区切りをやり直して最後まで進む / 別の接続の DDL の後で最後まで進む |
| M14 | `witnessDroppedAfterWrites` / `witnessRefusedByCheck` | 別の接続の書き込みの後で DROP まで進む / copy の後の書き込みを見つけて禁止を取り消す |
| M15 | `witnessRecordedBeforeAndServed` / `witnessRecordedAfterDeath` | 分割の前に記録された版で分割が始まり、子へ移った行がグループの到着で読める / 分割を進める側が枠を取った後で止まっても、期限で枠が消え、DDL が記録される |
| M16 | `witnessBothApplied` | 2 つの取引がどちらも確定して、本体へ適用される |
| M17 | `witnessOneCommittedOneRefused` / `witnessConcurrent` / `witnessResend` | 違う中身の 2 つの続きの一方が確定し他方が競合で断られる / 2 つの実行が並行に進む / 同じ中身の再送で同じ結果が返る |

## 新しく見つかった設計バグ (M1、green が破れた)

設計書どおりにモデル化した最初の green は TLC で破れた。モデルの誤りではなく設計の穴と判定し、`RED_G` として固定した。

**push が c 決定後の refresh 窓で受理される。** design.md「読み取り」は、intent の取引が in-flight なら anchor に `min_commit_ts = T + 1` を push し、成功したら intent を無視してよいとしている。しかし anchor 主導 2PC には「全参加者の prepare が揃い `c` を決めたが、未保護 span の refresh が終わっておらず record は未確定」という窓 (手順 4〜5 の間) があり、この窓では push を受理しても `c` は動かない。

時系列 (`m1_red_g.counterexampleTest`、TLC の反例と同じ):

1. W1 が S2 を述語読み (T = 0)、x@S1 と y@S2 を書く。anchor = S1。S2 の prepare_ts = 1。anchor の prepare_ts = c = 2。S2 は未保護 span を持つので refresh 待ち (Refreshing)。
2. 読み手 R が S1 の HLC = 2 を T にして開始。x の intent (prepare_ts 2 ≤ T、W1 は in-flight) に当たり push。anchor は `pushed = 2` を記録するが c = 2 は既に決まっている。R は push 成功とみなし x の古い値を読む。
3. R が y の intent (prepare_ts 1 ≤ T) でも同様に push → 古い y。R は T = 2 で完了。
4. W1 の S2 refresh が通り、c = 2 ≤ T = 2 で commit。
5. R は (c, rank) 順で W1 の後ろにいるのに W1 の書き込みを見ていない。Serializable が破れる。

修正 (green に入れた): push は `c` 未決定 (prepare 収集中) のときだけ受理する。`c` 決定後の未確定取引に当たった読み手は、`c > T` なら無視、`c ≤ T` なら決着 (commit なら代行適用、abort なら intent 除去) を待ってから読む。design.md 側では「push が間に合わず committed(c) が返り」の分岐を「c が決定済み (refresh 中を含む) で返り」に広げる必要がある。

### M5b で見つかった穴 (S3 の pull 型再構成)

`m5b_red_p2_window.counterexampleTest`。S3 は「intent はグループと一緒に移る」「anchor の `__txn` は親に残る」としているが、
pull の応答が飛んでいる間 (親は m を決めて応答を送ったが、子はまだ受け取っていない) は intent が物理的に親にある。
この窓で phase 2 が親に届くと、親は intent を持っているので自分の行に適用する。しかし応答に載せたスナップショットには
その書き込みが無いので、子はそれを含まない状態で所有を始める。書き込みが消える。

1. X の intent を P に置く (prepare_ts 1)。Meta が経路を C へ切り替える。
2. C が pull。P は `moved[g] = m = 2` を永続化し、行イメージと intent を応答に載せる。応答は飛行中。
3. anchor が c = 2 を決め、phase 2 が P に届く。P は intent を持っているので適用する (P の行 = X)。
4. C が応答を受け取る。スナップショットは X を含まない。C の最新値は初期値、真の最新値は X。

修正 (green): 親は m を決めた瞬間から、そのグループについて phase 2 も prepare も write も読みも受けない。
phase 2 は moved 表で現オーナー (子) へ転送し、子が未到着なら適用せず anchor の alarm に再駆動させる。
「intent がある DO に適用する」ではなく「moved 表で決めた DO に適用する」。

S3 の字義そのものの反例 (`m5b_red_s3`, `m5b_red_s3_parent`) は報告本文に時系列で書いた。

### M5b: 親が空にしたグループを、古い読みの時刻で子に読む (範囲の床)

`m5b_red_emptied.counterexampleTest`。2026-11-14 の実装の欠陥である。実装では `packages/cf-d-infinity/test/old-read-of-emptied-group.test.ts` が再現する。

行のあるグループは、pull が時刻 m を運び、子は T < m の読みを ReadTooOld で断る。親が fence の前に行を全部消したグループは、行がないので pull されず、m を運ばない。範囲の移動が終わると、子はそのグループを到着なしで受け持つ。子にはそのグループの履歴がないので、どの T の読みにも「行なし」と答える。

それまでのモデルは、到着なしで受け持つグループを、一度も書かれていないグループに限っていた (`finishRange` の条件が `hist == initVers`)。書かれた後で空になったグループがモデルになかったので、`m5b_green_range` は通っていた。今回、行を全部消す書き込み (`del`、`DELETES`) を足し、`finishRange` の条件を「親の最新の版が行なし」に広げた。削除のない既存のインスタンスでは、2 つの条件は同じである。

1. 親がグループ 2 に行を書く (c = 1)。取引が T = 1 でその行を読む。
2. 別の接続が、その行を消す (c = 2)。グループは空になる。
3. 親が fence し、Meta が経路を子へ切り替え、範囲の移動を終える。運ぶ行はない。親は m = 3 を発行し、子は時計を 3 に進めて、グループを到着なしで受け持つ。
4. 取引が別の接続で続く。T は 1 のままで、送り先は新しい範囲表で決まるので、子へ行く。子は「行なし」と答える。T = 1 の時点では行があった。

取引は、同じ行を 2 回読んで、違う答えを得る。読むだけの取引は確定のときに検証を受けないので、そのまま確定する。最短の反例は、1 の読みを省いた 6 手である (書く、消す、fence、経路の切り替え、移動を終える、子で読む)。

モデルの読み (`read(C, g, T)`) は、T も送り先も自由に選ぶ。接続をまたいで続く取引も、分割の後に始まって時計の遅れた別のシャードから T を取る取引も、この読みに含まれる。子が到着なしのグループを答えるのは `finishRange` の後だけで、そのとき Meta の経路は子を指している。

修正 (`m5b_green_floor`) は、範囲の床である。子は、範囲の移動を終えるときに受け取った時刻 m を、範囲と一緒に残す。その範囲のグループを T < m で読む要求は、pull されたグループでも、されなかったグループでも、ReadTooOld で断る。m は、親が fence の後に発行した時刻なので、親がその範囲に確定したどの書き込みよりも大きい。T ≥ m の読みは親の書き込みを全部見るので、子の持つ状態がそのまま答えになる。

`floorSafe` は、`migrationSafe` に次の 2 つを足したものである。

- `openReadConsistent`: 子が到着なしで受け持つグループを答える T では、子の持つ値が、その時刻の真の値と一致する。`readConsistent` は、読みが起きたときに比べる。こちらは、どの状態でも、子が答えるはずの T を全部比べる。
- `clockAboveFloor`: 床を持つシャードの時計は、床以上である。

床に要ることを、次のインスタンスで確かめた。

| 確かめたこと | インスタンス | 結果 |
|---|---|---|
| 床は、子の再起動の後も残っていなければならない | `m5b_red_floor_volatile` | 再起動で床を忘れると、床のない実装と同じ反例になる |
| 床は、時計を渡す手順の代わりにならない | `m5b_red_floor_no_clock` | 親がグループ 1 を書いて (c = 1) 空にする (c = 2)。子は床 3 を残すが、時計は 0 のままである。子が取引 X の書き込みを c = 1 で適用する。時刻の順では削除が後なので、T = 3 の真の値は「行なし」だが、子は X の値を答える |
| 全部のグループが pull された範囲にも、床を残してよい | `m5b_green_floor` (run は `pulledGroupTest`) | pull されたグループは、到着の m 以上で床より小さい T も断るようになる。断る読みが増えるだけである |
| 書き込みの側 (答えた読みの時刻以下で書き込みを受理しない) は、床と削除があっても成り立つ | `m5b_green_floor_clock`、`m5b_green_floor_clock_x` | `noWriteBelowRead` を含めて違反なし |
| 同じ範囲をもう一度移すとき、新しい子は前の床を知らなくてよい | `m5b_green_floor_resplit`、`m5b_green_floor_resplit_x` | 違反なし |

答えた読みの時刻を覚えるインスタンスと、範囲を移し直すインスタンスは、状態が多い。`check.sh` がいつも回すのは、取引 X を外した版である (`CROSS = false`。書き込みは blind write と削除だけ)。X を入れた版 (`_x`) は、定数を小さくして、`HEAVY=1` のときだけ回す。削除は、X が書くグループ 1 だけにしてある。空にされたグループへ X の書き込みが届く形は、読みと持ち主の不変条件については `m5b_green_floor` がいつも確かめる。`noWriteBelowRead` と、移し直しについては、`_x` の版だけが確かめる。

`m5b_red_range` (時計を渡さない) は、親が答えた読みがあって初めて破れた。空にされたグループがあると、`m5b_red_floor_no_clock` のとおり、親の確定だけで破れる。

移し直し (`nextHop`) は、受け取り終えた子を親に読み替え、新しい空のシャードを子にして、同じ手順をもう一度進める。新しい親は、前の移動で受け取った時計、行、到着の m、床を持ち続け、到着の m か床より小さい T の読みは、親になっても断る。新しい子の床は、新しい親が発行する時刻である。新しい親の時計は自分の床以上 (`clockAboveFloor`) なので、新しい床は前の床より大きく、新しい子は前の床を受け取らなくてよい。親の時計が床以上なのは、範囲の移動を終えるときに時計を受け取っているからである。

モデルにないもの。

- 全表の読み。M5b は読みをグループ単位で扱う。実装の子は、全表の読みを、到着の m の最大 (`maxArrived`) より小さい T で断る。行を 1 つも運ばなかった分割では、これが 0 のままなので、子は古い T の全表の読みを断らない。答えが実際に欠けるかどうかは、親が残りの範囲について返す行にもよるので、走らせて確かめてはいない。床は、全表の読みにも当てる (床を持つ範囲に重なる読みを、T < m で断る)。
- `finishMove` と `finishIncoming` の間。実装では別々の RPC で、モデルの `finishRange` は 1 手である。間に、要求から始まる pull が入ると、そのグループの到着の m は、床より大きくなる。子が到着の m と床の両方で断るかぎり、断る読みが増えるだけである。範囲の移動を終えるときに到着の記録を消す設計 (`docs/design-subslots.md` の「drain と finishMove」) は、この順序を含めては確かめていない。`finishMove` をやり直すと、親は新しい m を発行する。fence の後は親の範囲の行が変わらないので、どの m も床として使えるはずだが、これも確かめていない。
- 範囲の一部だけの移し直し。モデルの範囲は、グループの全部である。子が受け取った範囲の一部を渡すときは、残りの部分の床を残す。
- 読みと書き込みの両方をする取引の検証。書き込みは blind write だけである。移動をまたぐ取引の refresh と確定の検証は、M23 が、行のあるグループ 1 つの移動で扱った。
- M18 の「行のない piece」。piece でも同じ形のはずだが、M18 には足していない。

### M1b で見つかった穴 (claim 3: 「読みの開始前に確定した書き込みは必ず見える」)

`m1b_green` で `freshReadPicked` が破れる。autocommit の 1 シャード読みでも成立しない。

1. W (x@S1, y@S2 に書く、anchor S1) が S2 で prepare (prepare_ts 1)、anchor で c = 2 を決めて Worker に応答する。phase 2 は未到着。
2. autocommit の読み R が y@S2 だけを読む。`exec()` は `settleIntents` の前に `T = issue()` で T = 1 を取る。
3. settle で W の intent が finalize され (c = 2)、S2 の HLC は 2 になる。
4. R は T = 1 の rollback-read で y を読む。c = 2 > T なので W の書き込みは見えない。W は R の開始前に応答していた。

取引 (fresh) の読みなら、finalize 後の `changedSince(span, T)` が ReadTooOld を出し、read-time refresh で T が進むので見える。
autocommit (fresh でない) の読みだけが落ちる。pickT (1 文で複数シャード) は anchor が対象に含まれるので T >= c となり成立する。

修正 (`BUMP_FIRST`、`m1b_green_bump`): 最初の読み (まだ何も読んでいない) では T を settleIntents の後に発行する
(または finalize した c の max まで上げる)。読みがまだ無いので T を上げても snapshot は壊れない。
取引の 2 文目以降 (`freshReadSeq`) は、refresh が通らなければ T が留まるので主張の範囲外。これは Serializable だが実時間順序ではない。

### M9 (新プロトコル統合) で確定した修正点

1. **prepare は他のロックを待たない** (`m9_red_prepare_waits`)。古い X が x, y をロック → x の TTL 切れ → 若い Y が x をロック →
   X の prepare が S2 で y を intent にし、anchor の S1 で Y のロックに当たって待つ → Y が y を要求して X の intent (prepare 済み) を待つ → 閉路。
   prepare が abort すれば prepare 済み取引は待ちグラフの sink になり閉路は起きない (green で確認)。
2. **DML の dry-run の前に settleIntents(F)**。committed で未適用 (c ≤ F) の intent は適用を待つ、c 未決定は F より上へ push、c 決定済み (c ≤ F) は待つ。
   抜くと X (xi insert、c = 1、phase 2 未到着) の後に Y の `UPDATE ... WHERE g` が F = 1 で {x} を読み、検証窓 (1, c] に c = 1 が入らず commit する。
3. **DML が参照する表すべてに F からの span** (サブクエリ、INSERT ... SELECT、UPDATE ... FROM)。trigger 捕捉は変更行しか見ない。モデルは述語 span で代表 (`m9_red_no_pred`)。

案 A (述語 span) の反例は見つからなかった。条件: 述語に使う conjunct は別名の列だけを参照し、サブクエリ・非決定的関数を含まない。他は表単位に落とす。
窓の全 commit の before / after を見る限り「途中の版だけが述語を満たす」ことはない (途中の版は前後どちらかの commit の before か after)。

## 各モデルの要点

### M1 `m1_serializable_commit.qnt` — anchor 2PC の Serializable

- invariant `serializable`: committed な取引 t の各読みが、(c, rank) 順で t より前の committed 書き込みの最新と一致する (述語読みは存在キー集合の一致)。rank は書き手 = tid、読み取り専用 = NTXN + tid (読み手は c ≤ T の書き手を見る側)。「読みが commit_ts 順の直列実行と一致する」の形式化で、同値の c も探索対象 (tiebreak は tid)。正しいプロトコルでは他取引の書き込みを見た取引の c は厳密に大きくなるので、この tiebreak で偽陽性は出ない。
- 取引は 12 テンプレートから選ぶ: RW (x 読み y 書き / 逆)、RMW + 他シャード書き、述語読み + 読んだ行と他シャード書き、insert、blind write、読み取り専用。
- アクション: begin (T = 最初に触るシャードの HLC)、readKey / readPred (rollback-read 相当で T 時点の版を返す、intent の処理、push)、sendCommit (anchor は参加者から nondet)、prepare、anchorPrepare (fold + c 決定 + refresh 要否)、refresh、apply (phase 2、参加者ごと)、tick (時計ずれ)。
- red: (a) 読み専用参加者に prepare しない、(b) anchor が prepare_ts を取り込まない、(c) refresh が HLC を c まで進めない、(d) 述語読みを保護済み扱い、(e) intent を照合しない、(g) 上記の push 窓。すべて TLC で反例、決定的 run で固定。

### M2 — マルチシャード読みの atomic visibility

M1 と同じモデルで invariant `atomicVisibility`: 読み取り専用取引が、書き手 w の書いたキーを 2 つ以上読んだとき、見た版が全キーで c_w 以上か全キーで c_w 未満のどちらかで、かつ「見た ⇔ c_w ≤ T」。red (`RED_F`) は in-flight intent を push せず通過 (タイムアウト通過)。反例: S2 で prepare 済みの W を R が通過 → S2 の時計が進んで T が c 以上 → W が S1 に適用された後に R が x を読む。

### M3 `m3_anchor_recovery.qnt` — presumed abort と障害

- anchor の record は「書いた (pending) → sync で確定」の 2 段。restart で in-memory (in-flight、ack) と pending が消える。ack / prepare / phase 2 / abort は遅延・重複する。参加者は intent に対して anchor に照会し、記録なし & in-flight でなければ tombstone。runtime の自動 retry による commit 要求の再配送 (`redeliverCommit`) も入れた。
- invariant `recovery` = 適用済み ⇒ record Committed、適用済みと破棄済みが同居しない、record Committed ⇒ 全参加者が intent 保持 or 適用済み、Worker への応答と record の一致。
- red: `sync()` 前に phase 2 と応答を送る。反例: 参加者 1 が適用 → anchor restart で pending が消える → 参加者 2 の照会で tombstone。
- 補足: `redeliverCommit` を入れても green は破れない。tombstone があれば decide できず、tombstone がなければ正当な再実行になる。

### M4 `m4_hlc_restart.qnt` — 再起動を跨ぐ HLC

- invariant `commitAfterRead`: 読み手が T を持ち込んだ後の commit は c > T。
- red: commit 時刻だけ永続化 → 読みで進めた HLC が restart で消え、別ホストの遅い時計から再開して c ≤ T。
- green: 読みで HLC が persisted を超えたときに `persisted = hlc + LEASE` を書く (LEASE 0 と 2 を検査)。
- Apalache で帰納的不変条件 `inductive` (本質は `hlc ≥ maxReadT ∧ persisted ≥ maxReadT`、Apalache の要請で各変数の到達範囲も含む) が step で保たれ、`commitAfterRead` を含意することを確認した。

### M5 `m5_split_fence.qnt` — split の cutover

- フェーズ Copying → Fenced → Handed → Switched → Done。Worker は経路をキャッシュし NotOwner で直す。親は Copying のときだけ受理、子は active のときだけ受理。
- invariant `splitSafe` = 親子が同時に受理しない、Handed 以降は親で受理した write が子に存在、Switched 以降は子の値が最後に受理された write と一致、intent は解決済みか現オーナーにある。
- red: Meta 切替と子の active 化を fence 前に行う (親子が同時に受理し、handoff で子の write が上書きされる)。intent を運ばない handoff。

### M1b `m1b_read_refresh.qnt` — read-time refresh、__ver 廃止、T = max HLC

- M1 の green を固定し、3 点を加えた。(1) fresh な取引の読みは span に T より新しい commit があると `startReadRefresh` (to = HLC) →
  既読シャードごとに `readRefreshStep` (HLC を to へ、(T, ∞) の変更と他 intent を照合) → 全部通れば T = to、1 つでも落ちれば fresh を捨て T のまま。
  (2) 書きの first-committer-wins は「キーの最新 commit > T」(索引) だけ。(3) `PICK_MAX`: 1 文で複数シャードを読むとき T = 対象 HLC の最大。
- red: `RED_RA` refresh が HLC を進めない (3 取引で反例: R が T を 1 に進めた後、S1 で pts 1 の blind write が c = 1 で入る)、
  `RED_RB` 進めた後も旧 T の検証窓 (保守的、違反なし)、`RED_RC` 失敗後も T を進める (R が x を旧値、y を新値で読む)。
- claim 3 は `freshReadPicked` (1 文の読み: 1 シャードも複数シャードも) と `freshReadSeq` (取引の 2 文目) に分けた。
- 2026-11-16 追記: 移動をまたぐ refresh の規則 (M23 の `BOUNDED` と `PUSH`、[docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の持ち主の判断 4) を、移動のない read-time refresh にもそろえる案を、定数で入れた。
  `BOUNDED` は、refresh が (T, to] の変更だけを照合する (今の `changedSince` は to より後も数える)。
  `PUSH` は、refresh が他の取引の intent で失敗せず、c の決まっていない intent を to より上へ push し、c の決まった (to 以下か確定した) intent は適用を待つ (読みの `settleIntents` と同じ扱い)。
  どちらも false なら、今の実装とそれまでのインスタンスのままである (ghost の `gh` は、どちらかが true のときだけ動くので、`m1b_green` の状態数は 741,431 のまま変わらない)。
  通らなかった refresh の扱い (fresh を捨てて T のまま読み続ける) と、anchor が c を決めた後の refresh (`refresh`。(pts, c] で、intent があれば失敗する) は変えていない。
  名前が `_u` で終わるインスタンスは、それまでのインスタンスと同じ定数に `BOUNDED` と `PUSH` を足したもので、答えはどれも変わらなかった。
  取引 2 件では、新しい規則が通す refresh の場面が作れない (読んだ span の書き込みか intent と、別の取引の確定による ReadTooOld の両方が要る) ので、テンプレートを 4 つに絞った取引 3 件のインスタンス (`FEW`) を足した。
  `check.sh` は、新しいインスタンスの `serializable` と `atomicVisibility` を、2 つを合わせた `m1bSafe` で 1 回に確かめ、`m1b_red_ra_u` (約 2 分半) は `HEAVY=1` にした。

  | インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 深さ | 結果 |
  |---|---|---|---|---|---|
  | `m1b_green_u` | `serializable` / `atomicVisibility` | `m1b_green` と同じ (2 txn、tick 2) | 738,411 | 21 | No violation (`m1b_green` と同じ) |
  | `m1b_green_u` | `freshReadPicked` | 同上 | 176,219 で反例 | 11 | 反例 (`m1b_green` と同じ。autocommit の 1 シャード読み) |
  | `m1b_green_bump_u` | `serializable` / `freshReadPicked` | `m1b_green_bump` と同じ | 718,315 | 21 | No violation (同じ) |
  | `m1b_green_bump_u` | `freshReadSeq` | 同上 | 103,047 で反例 | 9 | 反例 (同じ。範囲外) |
  | `m1b_red_ra_u` | `serializable` | `m1b_red_ra` と同じ (3 txn、tick なし) | 6,975,967 で反例 | 14 | 反例 (同じ。約 2 分半) |
  | `m1b_red_rb_u` | `serializable` | `m1b_red_rb` と同じ | 743,339 | 21 | No violation (同じ) |
  | `m1b_red_rc_u` | `serializable` | `m1b_red_rc` と同じ | 591,509 で反例 | 13 | 反例 (同じ。W2 の c は窓 (0, to] の中にある) |
  | `m1b_red_no_wait` | `atomicVisibility` | `PUSH` で、c の決まった intent の適用を待たない (2 txn) | 492,842 で反例 | 12 | 反例 (下) |
  | `m1b_green3_u` | `serializable` / `atomicVisibility` | 3 txn、`FEW`、tick 1 | 2,269,733 | 21 | No violation |
  | `m1b_no_push3` | `serializable` / `atomicVisibility` | 同上で、c の決まっていない intent を push せずに通す | 2,270,069 | 21 | No violation (下) |

  witness は 3 つで、どれも到達した。`m1b_green_u` の `witnessReadRefreshAdvanced` (132,051)、`witnessFailedThenFinished` (546,879。refresh が通らなかった読むだけの取引が、古い T のまま読み終えて確定する。fresh を捨てた後の読みが答えられないまま、安全が空に通っているのではない)、`m1b_green3_u` の `witnessNewRulePass` (1,470,001。今の規則なら通らなかった refresh の 1 歩が通り、その取引が確定する) と `witnessFailedThenFinished` (1,424,423) である。決定的な run は、`m1b_green3_u` に 2 本ある。`pushPassTest` は、読んだ x に c の決まっていない U の intent があり、今の規則では refresh が失敗するのを、U を to より上へ push して通す (U の c は to より大きくなる)。`boundedPassTest` は、読んだ x に to より後の確定があるのを、(T, to] だけを見て通す。
  `m1b_red_no_wait` の反例: R が x@S1 を T = 0 で読む。W (x と y、anchor S2) が x に intent を置き、c = 2 で確定し、y にだけ適用する。R の y の読みが ReadTooOld (to = 2) になり、S1 の refresh が、c の決まった x の intent (c = 2 ≤ to) を待たずに通る。R は x を旧値、y を W の値で読む。
  `m1b_no_push3` が破れないのは、このモデルが 2 シャードだからである。refresh の後は、読んだシャードの時計も、to を出したシャードの時計も to 以上で、anchor はどちらかなので、後で決まる c は必ず to より大きい。push が要るのは、anchor が 3 つ目のシャードのときで、M23 と M23b の Y (c を anchor が任意に選ぶ) が、その場合を表す。M23b の `m23b_red_skip_push` (確かめが intent を push せずに通す) で、その形が破れることを確かめた。

### M8 `m8_recent_index.qnt` — __ver 廃止後の first-committer-wins

- 索引 (key → 最新 commit) はメモリだけ。prune で捨てて recentLowWater = HLC、flush 後の世代 DROP で logLowWater を上げる、
  再起動で索引と recentLowWater を失い __log から作り直す。検証は T < logLowWater / recentLowWater なら abort、索引[key] > T なら競合。
- invariant `fcw`: 検証を通した書き込みのキーに、T より新しい commit が (全履歴で) 無い。
- red: 世代 DROP で logLowWater を上げない → 再起動後の索引が空で T が古い書き込みが通る。
  「最新世代だけから作り直す」は、DROP が logLowWater を上げていれば破れない。

### M9 `m9_protocol.qnt` — 新プロトコルの統合 (実装に揃えた版)

実装との対応:

| 実装 (core.ts / db.ts) | モデル |
|---|---|
| `lockedExec`: settleIntents(F) → F で dry-run → 変更行のロック (`grant`)、span の since = F | `dmlRequest` / `dmlAcquire` / `woundTake` の `dryRun`。`since[k]`、`blockedBy` / `pushTargets` で settle |
| BEGIN IMMEDIATE の主キー SELECT (`shardRead` → `dml` with `lockRows`) | `tmpl.imm`、`lockKeys` に reads を含め、`readVals` を F の版で記録 |
| 読み取りだけでも since があれば commitLocal / prepare (`commit()` の `latest`) | `needsValidate`、`finishRO` は since 無しのみ、`sendCommit` が読み取り専用参加者を通す |
| `waitForRow`: 古い待ち手は WOUND_DELAY 後に保持者のロックを削除 (フラグ無し)、若い待ち手は待つ、prepare 済み intent は待つ | `woundTake` (prepared を奪わない)、`dmlRequest` の待ち、`waitEdge` は奪える相手を閉路に数えない |
| `validate`: ロックを信用せず since から `changedSince`、他ロック / intent なら abort (prepare は待たない) | `writeConflict`、`prepareSpanConflict`、`RED_PREPARE_WAITS` |
| 2 回目の DML は since = min (db.ts の overlay 併合) | `dryRun` の `newSince`、`tmpl.twice` |
| `execAuto`: autocommit は開始時刻を持って同じ待ち行列に入り、起きたら文を実行し直す | テンプレート J (DML 1 文の悲観取引) |
| 失敗時の `releaseLocks` (commitLocal / prepare 失敗、abort、rollback の unlock) | `releaseAll` / `abortRelease`、`locksWithout` |
| `wakeNext` (解放・期限切れ検出で先頭 1 件)、`wakeAll` (finalize / abort) | `wakeOne` / `wakeAllOn`、`awake`。`EXPIRE_WAKES` (TTL 切れで起こす) と `LEAVE_WAKES` (去るとき起こす) は修正案 |
| ロック TTL、再起動 | `lockExpire` (保持者は気づかない)、`restart` (ロックと待ち行列が消え、待ち手は abort) |

抽象化した点: 文は 1 キーか 1 述語の読み / 書きだけ (11 テンプレート)。述語は「g = true」の 1 種類。wound の 200 ms と LOCK_WAIT の deadline は
nondet の順序で表し、時間は持たない (deadline による abort は `waiterLeave` で代表)。ロック読みの SELECT は主キー 1 行のみ (impl と同じ)。
楽観取引の read-time refresh 失敗は abort として表す (impl は T のまま読み続けて commit 検証で競合する。結果は同じ)。
anchor の record の durability (M3)、HLC の再起動 (M4)、移動 (M5b)、索引の再構築 (M8) は含まない。

red: (a) `RED_RO_SKIP` 読み取り専用の検証を飛ばす → IMMEDIATE で x を F=0、y を F=1 で読んだ取引が、間に入った 2 シャード書き込みの片方だけを見る。
(b) `RED_SECOND_F_NEW` 2 回目の DML で since を新しい F に → 消えたロックの間の他の commit を見ずに上書き。
(c) `RED_IMM_READ_T` ロック読みを T で読んで since = F → (T, F] の commit を読み落として commit。
ほか `RED_SKIP_LOST` (trustLocks)、`RED_F_IS_T`、`RED_WOUND_PREPARED`、`RED_WAIT_DIE`、`RED_NO_PRED`、`RED_PREPARE_WAITS`。

lost wakeup (`noLostWakeup`: ロックも intent も無いのに待ち手が全員眠っている): 実装どおり (`m9_impl_wake`) は TTL 切れで破れる。
起こされた待ち手が取らずに去るときに次を起こさない (`m9_red_leave_silent`) も破れる。両方を直した green は保たれる。

M1 / M1b / M2 の green は M9 が同じ機構を含むが、個別の red フラグは元のモデルに残す。

### M10 `m10_txn_record_gc.qnt` — 取引記録の GC

anchor は決着した取引の記録 (committed と tombstone) を保持時間 R の後に消す。
tombstone を消した後に、再配送された同じ取引の COMMIT が届いて確定すると、中止と判断して intent を無視した読み手と矛盾する。
`m10_red_no_guard` の反例は 13 手で、COMMIT の受付、anchor の再起動、読み手の問い合わせと tombstone、時間の経過、GC、COMMIT の再配送、確定の順である。
実装は、開始 (`T`) から R/2 を過ぎた取引の COMMIT を anchor が拒否する (`core.ts` の `commit`)。
GC の時点では tombstone の作成から R が経ち、tombstone は取引の開始より後に作られるので、その後の COMMIT は必ず拒否される。

仮定は次の 2 つで、モデルの外にある。
`T` の物理時刻と anchor の時計のずれが R/2 (30 分) より小さいこと。
適用済みの参加者に届いた prepare の重複は intent を置かないこと。`validate` が書き込み行の `T` (悲観的な取引では F) 以降の変更を調べ、自分の commit がそれに当たるので拒否する。窓が GC されていれば `T older than conflict window` で拒否する (コードで確認、テストはない)。

### M11 `m11_schema_change.qnt` — 取引と並行に進む表定義の変更

2026-11-10 追記：このモデルの修正案は実装に入れた。
待ちの後の版の確かめ直し、anchor での確かめ直し、DDL の適用前の intent の決着、backfill の走査の検証、同じ取引の中の重複の検出である。
以下で「実装どおり」と呼ぶ `m11_impl` と `m11_impl_*` は、修正前の実装を表す。対応する再現テストは `test/ddl-concurrent.test.ts` にあり、いまは通常のテストとして通る。
分割と index の作成が重なる場合 (BUG-6) はモデルに入っていない。実装は backfill を範囲表が変わらなくなるまで繰り返す。
当初この場面で残っていた「読みが稀に 1 行を取りこぼす」現象は、index とは無関係だった。分割の後、古い範囲表を持つ読み手の全表読みを、親が残った行だけで答えていた (BUG-8)。
shard key を絞らない span に読み手の範囲表のスロットを付け、手放した範囲と重なれば親が NotOwner を返すように直した。M5b は読みを shard key 単位で扱うので、この欠陥はモデルの外にあった。

2026-11-10 追記 (2 回目の全体レビューの後)：次の規則は実装とシミュレータの試験にはあるが、どのモデルにも入っていない。
モデルが扱うのは、取引と DDL (M11)、取引と移動 (M5b、M6) のそれぞれで、DDL と移動を同時には扱わない。

- 範囲の移動の途中のシャードは DDL を適用しない。親は fence の前に子の版まで追いつく (`test/split-ddl.test.ts`)。
- Meta は、全シャードが前の版を適用した後でしか次の版を記録しない。シャードが適用できなかった版は、次の版で取り消す (`test/schema-failure.test.ts`)。
- index 経由の読みと書きは、shard key ではなく押し下げた条件を span にする (`test/gidx-write.test.ts`、`test/review-regressions.test.ts`)。M11 は index の保守だけを扱い、index 経由の読みの span は扱わない。
- 直近の書き込みの索引を捨てた後は、それより前から続く検証と読み直しの確認を失敗させる (`test/review2-regressions.test.ts`)。M8 は検証だけを扱い、読み直しの確認は扱わない。

DDL と移動を合わせたモデルは、復元や分岐を載せる前に書く。

DDL の仕組みを実装のとおりに写した。
Meta が表定義の版を上げ、DDL を実行した Worker が全シャードへ適用してから先へ進む。
要求は計画に使った catalog の版を持ち、シャードは自分より古い版の要求を拒否する。
グローバル index は write-only で作り、既存の行を 1 シャードずつ埋め、最後に public にする。
Worker は古い catalog (index を知らない、write-only、public) で計画できる。
取引は 1 シャードの autocommit と 2 シャードの 2PC で、DDL のどの段階とも交互に進む。
DDL は 1 本で、CREATE INDEX、CREATE UNIQUE INDEX、表の作り直し (DROP TABLE と CREATE TABLE) を定数で選ぶ。

invariant は 5 つである。

- `indexComplete`: public な index は、すべての行の項目を持つ。
- `noDangling`: public な index に、行のない項目がない。
- `uniqueSafe`: public な UNIQUE index があるなら、同じ値の行が 2 つない。
- `noLostWrite`: DDL が完了を返した後に成功を返した書き込みは、DDL の適用で消えない。
- `noResurrect`: DDL の発行前に確定した書き込みは、作り直した表に現れない。

実装どおりの `m11_impl` は `schemaSafe` を破る。
green は実装そのものではなく、次の 5 つの修正案を入れた版である。
修正案を外したインスタンスは、それぞれ `packages/cf-d-infinity/test/ddl-concurrent.test.ts` の再現テスト (BUG-1 から BUG-5) に対応する。

| 修正案 (定数) | 外したインスタンス | 反例 | 実装での再現 |
|---|---|---|---|
| autocommit の書き込みが、待ちの後で版を確かめ直す (`RECHECK_AUTO`) | `m11_impl_wait` | 版を確かめた書き込みが待つ間に DDL が public まで進み、その後で index を更新せずに書く。行が index から見えない | BUG-3 |
| anchor が、参加者の応答を待った後で版を確かめ直す (`RECHECK_ANCHOR`)。または、シャードが intent を持つ間は DDL を適用しない (`DRAIN`) | `m11_impl_inflight` (両方を外す) | 参加者が intent を置いた後に DDL が進み、backfill は未確定の intent を読み飛ばす。取引は public の後で確定する | BUG-4 |
| backfill の書き込みが、読んだ後に行が変わっていないことを確かめる (`BF_VALIDATE`) | `m11_impl_backfill` | backfill が読んだ後に行の値が変わり、古い値の項目が後から書かれて残る | BUG-2 |
| UNIQUE の backfill が、同じ取引の中の重複を失敗にする (`CHUNK_DEDUP`) | `m11_impl_chunk` | 同じシャードの 2 行が同じ値を持つのに、2 件目が 1 件目の項目を上書きして public になる | BUG-1 |
| シャードが intent を持つ間は DDL を適用しない (`DRAIN`) | `m11_impl_drop` | 確定済みで未適用の intent が DROP の後に残り、作り直した表へ適用される | BUG-5 |

BUG-4 は、anchor の確認し直しと適用前の決着のどちらか一方で塞がる (`m11_fix_recheck_only` と `m11_fix_drain_only` がどちらも No violation)。
表の作り直しでは適用前の決着が要る。確認し直しだけでは、発行前に確定して未適用の intent が残るからである。
`m11_fix_drain_only` が通るのは、2PC の取引が commit の検証 (計画の後に同じ行へ確定した書き込みがあれば中止) を受けるからで、この検証をモデルから抜くと破れる。
破れる経路は、write-only の計画の書き込みが index に項目を足した後で、古い計画の取引が同じ行を index を更新せずに消すものである。

実装にある防御を 1 つずつ外した red は 4 本で、どれも反例が出る。
`m11_red_no_reject` はシャードが古い版の要求を拒否しない、`m11_red_early_public` は backfill の前に public にする、
`m11_red_no_write_only` は write-only の index を書き込みが更新しない、`m11_red_no_sync` は全シャードへ適用する前に DDL が完了を返す。
`m11_red_no_sync` の反例は 7 状態で、`test/migration.test.ts` の「DROP and CREATE」の消失と同じ経路である。
全シャードへの先行適用が効くのは表の作り直しである。
index の作成では、先行適用を外しても破れない (`m11_index_no_sync`)。
backfill の読みが新しい版の要求なので、読まれたシャードは必ず適用を済ませているからである。

モデルが示し、実装にないものは修正案の 5 つである。
このほか、分割と DDL の並行 (BUG-6) と、index で引いた読み取りの span の不足 (BUG-7) はテストで見つけたが、このモデルにはない。
シャードの数と範囲表が固定で、読み取りの取引がないからである。

### M12 `m12_unique_index_build.qnt` — 行のある表に、シャードをまたぐ UNIQUE の index を作る

2026-11-11 に書いた。M11 が通っているのに、実装は index を壊した (`test/ddl-concurrent.test.ts` の seed 100 と 364、`test/unique-index-build.test.ts`)。
M11 は index を (値, 行) の組の集合として持ち、項目を消すときに行を名指しする。
実装の index は値を主キーにした 1 行で、行が値を手放すと、その値の項目を、誰のものかを確かめずに消す。
M12 は index を実装と同じ形で持つ。

比べるのは 2 つの作り方である。

- **作りながら書く** (2026-11 までの設計、`m12_red_online`)：index を記録した時点から、取引が index を保守し、一意性を index で確かめる。既存の行の項目は後から埋める。
- **書き込みを止めて作る** (決めた設計、`m12_green`)：index を記録する版が、表を書き込み禁止にする。出来上がるまで、index は Worker の計画から見えない。既存の行を、止まった状態で埋める。

`m12_red_online` の反例は seed 364 と同じ形になる。
2 行が同じ値 k を持つ。片方の行の項目を埋めた後で、もう片方の行が k を手放し、k の項目 (他人のもの) を消す。
index は公開され、k を持つ行に項目がない。

invariant は 5 つである。

- `indexMatches`: 公開された index は、値を持つ行のすべてについて、その行を指す項目を持ち、行のない項目を持たない。
- `noWriteWhileLocked`: 書き込み禁止の版にいるシャードで、行の書き込みが確定しない。
- `notRelied`: 出来上がっていない index を、文が使わない (一意性の確認にも、項目の保守にも)。
- `oneExit`: 終わり方は、公開か取り消しのどちらか 1 回だけである。
- `noIntentWhileLocked`: 書き込み禁止の版にいるシャードに、その表の intent がない。

禁止が必ず解けることは、時相の性質としては検査していない。
代わりに、解くための 2 つの遷移がいつでも起きられることを示した。
期限切れ (`expire`) の条件は「作っている最中である」だけで、Meta が自分で起こす。
実装の期限切れは、作る側が期限の延長を止めたとき (5 秒) か、作り始めてから上限 (5 分) に達したときに起きる。モデルの `expire` はいつでも起き得るので、延長の形もこのモデルの範囲にある。延長は、作っている最中の版だけを受ける (公開と同じ確認) ので、取り消された作成を延長が生き返らせることはない。
終わった版の適用 (`applyVer`) の条件は「そのシャードに intent がない」で、これは `noIntentWhileLocked` が保証する。

決めた設計は、次の条件の上に立つ。1 つ外すと反例が出る。

| 条件 (定数) | 外したインスタンス | 反例 | 実装 |
|---|---|---|---|
| シャードが、作っている間、表への書き込みを断る (`SHARD_LOCK`) | `m12_red_no_lock` | 行を埋めた後でその行が変わり、項目が古いまま公開される | 入れた (`assertWriteSetFits`) |
| 作っている最中の index を、計画が使わない (`BUILD_VISIBLE` が false) | `m12_red_visible` | 書き込みは確定しないが、文が、出来上がっていない index による UNIQUE 違反を受け取る | 入れた (`TableDef.building`) |
| シャードは、版を進める前に intent を決着させる (`DRAIN_INTENTS`) | `m12_red_no_drain` | 禁止の前に prepare した取引が、行を埋めた後で確定する | ある (M11 の修正案) |
| シャードは、自分より古い版の計画を断る (`REJECT_STALE`) | `m12_red_stale` | index を知らない計画が、公開の後で確定する | ある |
| 公開と取り消しは、最新の版が「作っている最中」のときだけ起きる (`ONE_EXIT`) | `m12_red_two_exits` | 期限切れで取り消した後に、遅れてきた公開が通る | 入れた (`publishIndex` と期限の延長は、作っている最中の版だけを受ける) |
| 取引は、書き込みを計画した版を、確定まで持ち続ける (`PIN_VERSION`) | `m12_red_repin` | index を知らない計画が、公開の後の版を名乗って確定する | 守られていなかった。直した (M13、`test/txn-across-schema-change.test.ts`) |
| 行を埋める処理が読むシャードは、index を記録した版を適用してから答える (`SCAN_AT_VERSION`) | `m12_red_scan_early` | 読んだ後で、まだ書き込みを止めていないシャードの行が変わる | ある (読む要求が版を名乗る) |

`PIN_VERSION` は、モデルを実装と突き合わせて見つけた。
`REJECT_STALE` は「要求が名乗る版は、その計画に使った版である」ことを前提にする。
実装では、接続をまたぐ取引 (Hrana の baton) と、知らない表を読んだ後の取引が、溜めた書き込みを計画し直さずに、新しい版を名乗っていた。
これは index の作り方とは無関係で、取引の途中に DDL が挟まれば起きる。

守っているのはシャードである。
`m12_green_shard_only` は、Worker が先に断らなくても成り立つ。
逆に、すべての Worker が先に断るなら (`m12_green`)、シャードが禁止を理由に断る場面は起きない (`witnessRefusedByLock` に到達しない)。
古い版の計画は `REJECT_STALE` が断り、作っている最中の版の計画は Worker が出さないからである。
それでもシャードに置くのは、書き込みが必ず通る場所がシャードの 1 箇所だけだからで、Worker の経路が増えても確認が漏れない。

公開の時刻は、別の小さなモデル (`m12_clock_*`) で扱う。
取引の直列な順序は時刻の順である。index の公開は文の意味を変える (UNIQUE 違反で失敗する、衝突する行を消す) ので、公開も時刻の順の中に 1 点を持たなければならない。
版はシャードごとに、ばらばらの実時間に適用され、時計もずれている。
何もしなければ、時計の遅いシャードで index を使う文が、時計の進んだシャードの古い書き込みより小さい時刻を持つ (`m12_clock_red_no_clock`)。
決めた設計では、行を埋める処理が、各シャードの行を読んだ時刻の最大 m を公開の版に載せる。シャードは、公開の版を適用するときに、時計を m まで進める。
範囲の移動で親の時計を子へ渡す仕組み (M5b の `finishRange`) と同じ形である。
行のないシャードも読んで、その時刻を m に入れる (`m12_clock_red_skip_empty`)。

`publishIsAPoint`: index を使う文が読む時刻は、index を使わない書き込みの確定の時刻のどれよりも小さくない。

シャードは版を適用するたびに、それより古い時刻の読みを断る (`ddlFloor`)。
このため、公開の版が時刻を運ばなくても、直列でない実行は作れないと考えている。
ただし、その直列な順序は時刻の順と一致しない。試験の検査は時刻の順に並べて確かめるので、公開に時刻を持たせて、順序を 1 つにする。

モデルにないもの。

- 分割と index の作成が重なる場合。行が止まっているので、範囲表が変わったら全体を読み直せば足りる (同じ項目を 2 度書いても変わらない)。DDL と分割の順序 (不変条件 4) は別に扱う。
- 取り消された後に届く、行を埋める処理の遅い書き込み。index の表は取り消しの版で捨てる。版 1 を名乗る書き込みは、捨てる前の表に入るか、`REJECT_STALE` で断られる。
- index の表そのものの 2PC (M1、M9)。項目の intent が衝突することだけを写した。
- シャードの中で完結する UNIQUE index (shard key を含むもの)。各シャードの SQLite が作る。
### M13 `m13_txn_schema_boundary.qnt` — 取引の中の DDL と、取引が名乗る表定義の版

2026-11-11 に書いた。
取引の書き込みは COMMIT まで Worker の手元に溜まり、DDL は取引の中でもその場で全シャードに効く。
何もしなければ、効く順序が書いた順序と入れ替わる。表を作り直す移行では、行を写す前に古い表が消え、行が全部消える (`test/migration-tools.test.ts`)。

決めた設計は 2 つの規則である。

- DDL は、開いている取引を先に確定してから実行する。その後の文は新しい取引になる (MySQL と同じ)。取引は開いたままにする。libSQL のクライアントは、`COMMIT` を「autocommit でない」ことを条件に送るからである。
- 取引は、最初に読むか書くかしたときの表定義の版を、確定まで名乗り続ける。版が変わるのは、確定の境目だけである。

invariant は 4 つである。

- `prefixOfScript`: 効いた文 (確定した書き込みと実行した DDL) は、文の並びの頭から順に、抜けも重なりもなく並ぶ。
- `pinned`: 確定した書き込みは、どれも、確定のときに名乗った版で計画されている。
- `ownDdlVisible`: 文は、同じ接続が先に実行した DDL を見て計画される。
- `completeWhenOk`: COMMIT が成功を返したなら、全部の文が効いている。

| 外した条件 | インスタンス | 反例 |
|---|---|---|
| DDL の前に確定する、と版を名乗り続ける (2026-11 までの実装) | `m13_red_main` | DDL が、前に溜めた書き込みより先に効く |
| DDL の前に確定する | `m13_red_pin_only` | 自分が作った表へ書く文が、古い版で計画されて失敗する |
| 版を名乗り続ける | `m13_red_repin` | 別の接続の DDL の後で、古い計画の書き込みが新しい版を名乗って確定する |
| 断られた区切りだけをやり直す | `m13_red_retry_whole` | 文の並びの頭からやり直し、確定した区切りと DDL を 2 度実行する |
| 先に確定できなければ DDL を実行しない | `m13_red_ddl_anyway` | 前の区切りの書き込みが失われたまま、DDL だけが効く |

モデルにないもの。シャードが古い版の計画を断ることは前提にした (M11)。区切りの中の取引の直列可能性は M1 と M9 に任せた。
取引の中で表を作り直すとき、行を写した区切りの確定から古い表を消すまでの間に、別の接続が古い表へ書いた行は消える。MySQL と同じで、この設計の範囲の外である。

### M14 `m14_rebuild_guard.qnt` — 取引の中で表を作り直すとき、別の接続の書き込みを失わない

2026-11-11 に書いた。表を作り直す移行 (新しい表を作る、行を写す、古い表を消す、名前を変える) は、DDL の前に取引を確定するので (M13)、行を写す区切り (copy) の確定と、古い表の DROP の間に、古い表を守るものがない。

決めた設計は、取引が読んだ表を DROP するとき、次の順に進む。

1. copy の区切りは、いままでどおり確定する。
2. Meta が、古い表を書き込み禁止にする版を記録する (index の作成と同じ枠と期限)。
3. 各シャードは、その版を適用した後で、copy が読んだ範囲に、copy の読んだ時刻より後の変更がないかを確かめる。
4. 全シャードで変更がなければ、Meta が DROP を、禁止の唯一の終わり方として記録する。変更があれば、禁止を取り消し、DDL を競合として失敗させる。

禁止を先に掛けてから copy を確定する順にはできない。禁止の版が先にシャードへ届くと、copy の区切りが名乗る版が古くなり、シャードが断るからである (M13 の版の固定)。
このため、copy と同時に書き込みがあると、行は失われないが、移行が失敗し、作りかけの新しい表が残る。

| 外した条件 | インスタンス | 反例 |
|---|---|---|
| 禁止の版を適用したシャードは、古い表への書き込みを断る | `m14_red_no_lock` | 確かめた後、DROP までの間の書き込みが消える |
| DROP の前に確かめる | `m14_red_no_check` | copy の確定から禁止までの間の書き込みが消える |
| 確かめるのは、禁止の版を適用した後 | `m14_red_check_early` | 確かめた後、禁止の版を適用するまでの間の書き込みが消える |
| 禁止の版を適用する前に intent を決着させる | `m14_red_no_drain` | 禁止の前に prepare した書き込みが、確かめた後で確定する |
| DROP は禁止の唯一の終わり方 | `m14_red_untied` | 期限切れで禁止が解けた後に、DROP が通る |
| copy の読んだ時刻と比べる | `m14_red_commit_ts` | copy の確定の時刻を見ていないシャードで、それより小さい時刻の書き込みを見逃す |

### M15 `m15_maintenance_slot.qnt` — 表定義の変更とシャードの分割の順序 (不変条件 4)

2026-11-11 に書いた。分割の間、親と子は DDL を適用しない。分割の途中に新しい版が記録されると、その版で計画した要求を、親と子が分割の終わりまで断る (`test/ddl-vs-split-race.test.ts`)。
子が親より古い版で受け取り始めると、子へ移った行を読めない。要求は、グループを取りに行く前に版を確かめ、子はグループが届いたときにだけ親の版へ追いつくからである (`test/child-behind-parent.test.ts`)。

決めた設計は、Meta が持つ保守の操作の枠である。分割は、全シャードが最新の版を適用した後で枠を取り、Meta が返す版を使う。枠は分割どうしでは共有でき、DDL (index の作成と DROP の前の禁止を含む) とは排他である。枠は、子が受け取り終えた後で返す。

`servable`: 分割の間も、Meta の最新の版で計画した要求を、行の持ち主が版の理由で断らない。

| 外した条件 | インスタンス | 反例 |
|---|---|---|
| DDL は、分割が枠を持つ間は記録しない (2026-11 までの実装) | `m15_red_no_slot` | 分割の途中に記録された版の要求を、移動中の持ち主が断る |
| 分割は、枠を取ったときの Meta の版を使う | `m15_red_stale_begin` | 子が古い版で受け取り始め、親は新しい版を先に適用している。切り替えの後、子が要求を断る |
| 枠は、子が受け取り終えた後で返す | `m15_red_early_release` | 切り替えの直後に記録された版の要求を、受け取り中の子が断る |
| 枠は、全シャードが最新の版を適用した後でだけ取れる | `m15_red_no_based_on` | 分割の途中に、別のシャードが失敗した版を取り消し、版が進む |
| 子は、枠が消えていれば受け取り始めない | `m15_red_late_start` | 期限切れの後に、止まっていた進め方の受け取りの始まりが届き、枠のないまま分割が進む。その間に DDL が記録される |

枠の終わり方。子が受け取り始める前の枠は、期限 (5 秒) で消える。分割を進める側が止まっても枠が残らないことは、`witnessRecordedAfterDeath` が示す。子が受け取り始めると期限を外す。分割は取り消せないので、子が受け取り終えたときにだけ枠を返し、止まった分割は Autoscaler が Meta の枠の一覧から再開する。
モデルにないもの。受け取り始めた後に止まった分割の再開 (実装の試験 `test/split-slot.test.ts` が、止まる位置ごとに確かめる)。終わらない分割 (16 MB を超えるグループ) が枠を持ち続けると、DDL がいつまでも待つ。

### M16 `m16_unique_pending.qnt` — 未確定の書き込みがあっても、確定した取引は UNIQUE を守って適用できる (不変条件 2)

2026-11-12 に書いた。実装 (`uniquePending` と prepare の試適用) が前から持つ論法を、後から確かめた。prepare は、取引の書き込みが、本体の行だけの状態と、ほかの取引の intent をすべて適用した状態の、どちらでも UNIQUE を破らないことを確かめる。ほかの行の最後の値は、本体の版か、その行の intent の版のどちらかなので、両方で通れば、どの組み合わせで確定しても衝突しない。

`committedApplies`: 確定した取引の適用が、UNIQUE を破らない。

| 外した条件 | インスタンス | 反例 |
|---|---|---|
| ほかの取引の intent を適用した状態で確かめる | `m16_red_body_only` | 取引 1 が行 1 に値 1 を書く intent を置き、取引 2 が本体だけを見て行 2 に値 1 を書く。両方が確定する |
| 本体の行だけの状態で確かめる | `m16_red_intents_only` | 本体の行 1 が値 1 を持ち、取引 1 がそれを消す intent を置く。取引 2 は取引 1 が確定した状態だけを見て行 2 に値 1 を書く。取引 1 が中止され、取引 2 が確定する |

モデルにないもの。シャードをまたぐ UNIQUE (index の表の行も、同じ規則の intent になる)、照合順序と部分 index (実装は値を自前で比べず、SQLite に判定させる)、autocommit の書き込み (prepare と確定と適用が続けて起きる場合なので、このモデルの部分である)。

### M5b `m5b_live_migration.qnt` — pull 型ライブ再構成 (S2 + S3)

- 親 P と子 C、移動する範囲に shard key グループ 2 個。Meta の経路切替 (`switchRoute`)、親の受理停止 (`fence`、任意の順序で起きる)、
  子の on-demand pull (`pull` → 応答 `recvPull`、応答の喪失 `losePull` と冪等な再送)、blind write、クロスシャード取引 X の
  prepare / c 決定 / phase 2、T を持った読み (P にも C にも行く = stale routing と scatter)。
- invariant `migrationSafe` = singleOwner (C が受理したグループを P が後から受理しない) ∧ readConsistent (答えた読みは T 時点の真の値) ∧
  noLostWrite (移動後の子の最新値 = 受理済み commit の最新) ∧ intentNotLost (到着後に intent が親に残らない)。
- フラグ: `MOVE_AS_TXN` (S3: delete@m / insert@m)、`PARENT_SERVES_OLD` (親が T < m を undo で答える)、`CHILD_UNDO_OLD` (子が T < m を undo で答える)、
  `P2_MODE` (phase 2 の宛先: 0 prepare 先、1 intent の物理位置、2 moved 表)、`MOVE_INTENTS`。
- green = 版を保って物理的に移す、親は移動済みグループに常に NotOwner、子は T < m に ReadTooOld、phase 2 は moved 表で転送、intent は pull で運ぶ。
  fence の有無や Meta 切替との順序は nondet なので、「切替を先にして親は未移動グループを受理し続ける」(S2 の字義) も含めて安全。
- 範囲の移動を終える手順 (`finishRange`)。親に行も intent もないグループは pull されず、子が到着なしで受け持つ。親は時刻 m を発行し、
  `FINISH_CARRIES_CLOCK` なら子は時計を m まで進める。`noWriteBelowRead` (答えた読みの時刻以下で、同じグループへの書き込みを受理しない) は、
  答えた読みの時刻を覚えるインスタンス (`TRACK_READS`) で確かめる。
- 空にされたグループと範囲の床 (2026-11-14)。`DELETES` のグループは、行を全部消す blind write (`del`) を 1 回受ける。確定の時刻で「行なし」の版を置く。
  `RANGE_FLOOR` なら、子は `finishRange` で受け取った m を床として残し、その範囲のグループの T < m の読みを断る。
  `FLOOR_DURABLE = false` は、床を子の再起動 (`restartC`) で忘れる。`HOPS` は、同じ範囲をもう一度移す回数である (`nextHop`)。
  `CROSS = false` は、取引 X を外す (状態を減らすため)。
  床のあるインスタンスは `floorSafe` (= migrationSafe ∧ openReadConsistent ∧ clockAboveFloor) を確かめる。
  欠陥と修正は「M5b: 親が空にしたグループを、古い読みの時刻で子に読む」の節に書いた。

### M5c `m5c_phase2_return.qnt` — 範囲が前の持ち主へ戻る間に届く phase 2 (未解決の問題 54 と 55)

2026-11-16 に書いた。実装より先に書いたモデルである (計画書の規則 3)。

範囲が前の持ち主へ戻る途中 (前の持ち主が move-start を適用して受け取り始め、まだグループを引き取っていない) に phase 2 が届くと、段 4 のコードの前の持ち主は、intent を適用も転送もせずに受け取ったと答えた (`test/phase2-during-return.test.ts`)。
anchor は届け終えた印を付け、記録を消した後は、戻ってきた intent を presumed abort で捨てる。
M5b の phase 2 (`phase2X`) は moved 表で 1 回だけ転送し、範囲をもう一度動かす `nextHop` は受け取り終えた子を親に読み替えて新しい空の子へ渡すので、範囲は前の持ち主へ戻らない。
M23b の `yPhase2` は、いまの持ち主に 1 手で適用し、前の持ち主が受け取ったと答える状態がない。
どちらも、この形を確かめていなかった。

舞台は、シャード S0 と S2、グループ 1 つである。
確定した取引 Y の intent が S0 にあり、S0 への phase 2 は遅れて届く。
範囲は S0 から S2 へ、S2 から S0 へ (`m5c_green3` では、もう一度 S2 へ) 動く。
移動の手は段 4 の形で、`start` (親と子が move-start を適用する)、`pull` (親が行と intent を載せ、「渡した」印と転送の記録を残す)、`recv` (子が受け取り、自分の印を外す)、`ack` (親が渡した行と intent を消す)、`finish` の 5 つである。
phase 2 の要求は 1 手で処理する。piece を運ぶ転送は、受け取り中でグループがまだ届いていなければ届くのを待ち、印がなく intent があれば適用し、印があってその移動の転送の記録があれば渡した先へ転送して、転送の答えを待ってから答える。
anchor は、S0 への要求が答えたら届け終えた印を付け、後で記録を消す (`gc`)。
自分のものとして持っている intent は、読み手か再駆動が anchor に尋ねて決着させ、記録がなければ presumed abort で捨てる (`resolve`)。

`m5cSafe` は、`deliveredApplied` (届け終えたなら Y は適用されている。問題 54 の不変条件: 参加者は、intent を適用したか、いまの持ち主へ転送した後でだけ、phase 2 を受け取ったと答える)、`noLostWrite` (確定した Y を presumed abort で捨てない)、`finalValue` (移動を終えて届け終えたら、いまの持ち主の行は Y の値である)、`boundedForwards` (転送の数は移動の数以下)、`handsUnderFence` (親がグループを渡すのは、その移動が終わる前だけ。問題 55) である。
時相の性質 `delivers` は、phase 2 がいつか届け終わることである。公平性は、移動の手と要求の手に、弱い公平性を置いた。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 「渡した」印は、グループが届いたときに外す。戻る移動の start では外さない (`CLEAR_AT_START` = false) | `m5c_red_clear_at_start` | 移動 1 の後、移動 2 が始まり、S0 が印を外す。phase 2 が S0 に届き、S0 は intent も印も持たないので、何もせずに答える。anchor が記録を消した後、戻ってきた intent を presumed abort で捨てる |
| 転送は、いまの印の移動の記録だけをたどる (`FOLLOW_STALE` = false) | `m5c_red_follow_stale` | 範囲が戻った後に phase 2 が届く。S0 は適用し、移動 1 の記録で S2 へも転送する。S2 は移動 2 の記録で S0 へ、S0 はまた移動 1 の記録で S2 へ転送する |
| 親は、終わっていない fence の下でだけ渡す。終わった移動の pull は断る (`REHAND_FINISHED` = false。M5d で「状態を変えずに渡し終えたと答える」に替わった。断ると、行のないグループを待っていた文が失敗する) | `m5c_red_rehand` | 範囲が S0 へ戻った後に、移動 1 の遅れた pull が S0 に届き、S0 が移動 1 の印を付け直す。S0 に届いた phase 2 は、自分の intent に適用されずに S2 へ転送され、S2 は移動 2 の記録で S0 へ転送し返す |

問題 55 (`REHAND_FINISHED`) は、同じ日の 2 回目に足した。
範囲が前の親へ戻った後に、前の移動の遅れた pull が届くと、段 4 のコードの親は、グループを終わった移動の fence でもう一度渡そうとし、「渡した」印を付け直した (印は `__moved` への書き込みより前にメモリへ付けていたので、書き込みの失敗の後も残った。`test/stale-pull-after-return.test.ts`)。
緑では、親は終わっていない fence の下でだけ渡し、終わった移動の pull を断る (終わった移動の子は、行か intent のあるグループを受け取り終えている)。断ることは状態を変えないので、緑には手として書いていない。
足した後も、緑の状態数と `delivers` は変わらない。

状態数は小さい (緑は 130 と 305。TLC を 1 本ずつ、2 workers、heap 2.5 GB で流した)。赤の状態数は、2 workers では反例を見つけた時点の数なので、流すたびに少し変わる (2026-11-17 に流し直した数を上の表に書いた)。
witness は 2 つで、どちらも到達した。`witnessForwardBack` は、戻る移動の途中で S0 に届いた phase 2 が、S2 へ転送され、S2 がもう渡していたので S0 へ転送し返され、S0 がグループの到着を待って適用する経路である。`witnessAppliedAtS2` は、転送された phase 2 を、まだ渡していない S2 がそこで適用する経路である。
決定的な run は、緑に 1 本 (`test/phase2-during-return.test.ts` の順序)、赤に 1 本ずつある。

モデルにないもの。

- 運ばれなかったグループ。グループに intent があれば、いつも運ばれる (`listGroups` は intent のあるグループも挙げる)。行も intent もないグループの印は、受け取り終えたとき (`finishIncoming`) に外す。これは `test/range-returns.test.ts` の空のグループの場面が確かめる。
- 再起動。印は、起動のときに表から同じ規則で作り直す (`__moved` と、それより後の `__arrived` と、終えた `__incoming`)。
- 断られた pull を待っていた子の要求。子は断りを読み飛ばす。行か intent のあるグループは届いているので、そのまま進む。空のグループで、子がまだ受け取り終えていなければ、所有の確かめが「届いていない」の競合で断る (やり直してよい誤り)。
- 取引が 2 つ以上あること、anchor の再駆動 (同じ phase 2 を何度も送る)。

### M5e `m5e_phase2_groups.qnt` — 2 つの範囲に書いた取引の phase 2 の転送 (未解決の問題 79)

2026-11-24 に書いた。
実装より先に書いたモデルである (計画書の規則 3)。
設計は、[docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「渡した行を待つ文と、phase 2 の転送 (2026-11-24)」にある。

M5c の転送は、グループが 1 つで、転送の列は、そのグループの移動の列なので止まる。
実装の転送は、運んだ piece (グループと、運んだ移動の epoch) を名前で持つが、受けたシャードは、名前を到着の待ちにだけ使い、その取引の、ほかのグループの記録も全部たどる (`forwards(req.txn)`)。
2 つのグループの列がつながると輪ができ、anchor は phase 2 を届け終えない (`test/open/forwarded-phase2-cycles.test.ts`)。

舞台は、シャード 0、1、2 (試験の s0、s1、s3) と、動かない anchor、グループ 2 つ (Z と Y) である。
移動の手は M5c と同じで、移動の列 `ROUTE` は、Meta の `moves-overlap` と `child-owns` を満たすものを選んだ (CYCLE は試験の列、RETURN は範囲が戻る列、FORK は 1 つの転送が別々の移動の piece を運ぶ列)。
終わりの要求 (finalize か abort) は、出どころを 3 つに分けた。
anchor が参加者へ送るもの (名前を持たない。確定では届くまで送り直し、中止では 1 度だけ)、転送 (名前を持つ)、シャードの中の決着 (読みの決着、再駆動、表定義の適用が、自分の手続きとして呼ぶもの。名前を持たない) である。
転送の入れ子の待ちは、「出どころ o の要求が 1 つも飛んでいなければ、o は答えた」で表した。
要求は集合なので、輪は、同じ要求が飛び続ける、終わらない走りになる (M5c の、上限で止める形では、`delivers` が、止めた要求を答えたことにして通る)。
失われる要求と答え (宛先に届かない、宛先か待っていた側が再起動する) は `LOSE` 回まで入れた。

| 規則 (定数) | 中身 | 外した形 | 破れる性質 |
|---|---|---|---|
| `PIECES` | 名前のある要求は、名前のグループの記録だけをたどる | `m5e_red_today` (確定)、`m5e_red_today_abort` (中止) | `boundedForwards`、`learns`、`quiets` |
| `WAIT` | 名前のグループの到着を待つ (いまのコード) | `m5e_red_no_wait`、`m5e_red_no_wait_later` | `deliveredApplied`、`noLostWrite` |
| `FOLLOW_STALE` でない | 記録は移動の epoch を持ち、「渡した」印の移動の記録だけをたどる (いまのコード) | `m5e_red_follow_stale` | `boundedForwards`、`learns` |
| `LOCAL_FWD` でない | シャードの中の決着は、転送しない | `m5e_local_fwd` | `localNoWait` |
| `LOCAL_DROPS` でない | シャードの中の決着は、運んだロックの記録を消さない | `m5e_red_local_drops` | `endReleases` |
| `EARLY` | ロックより先に届いた終わりを覚える (M23r) | `m5e_red_locks_no_early` | `endReleases` |

性質は次のとおりである。
`boundedForwards`: 1 つの出どころの、1 回の試みの転送の数は、移動の数以下である。
`deliveredApplied`、`noLostWrite`: M5c と同じ (どのグループの書き込みも)。
`settledAtEnd`: 届け終えて、移動を全部閉じたら、intent はどこにも残らない。
`localNoWait`: シャードの中の決着は、ほかのシャードの答えを待たない。
`endReleases`: 確定を届け終えて、飛んでいる移動がなければ、取引の行ロックはどこにもない (M23r)。
`m5eSafe` は `localNoWait` のほかの全部、`m5eLocal` は全部である。
時相の性質は、`finalized` (確定した取引は、どの参加者でも、いつか適用される)、`learns` (anchor は、いつか届け終えたと知る)、`quiets` (終わりの要求は、いつか飛ばなくなる)、`cleared` (中止した取引の intent は、いつか、どこにも残らない) である。

分かったこと。
1 つめ。**名前のグループに絞るだけで足りる** (`PIECES`)。確定でも、中止でも、piece が届く前に着いた転送でも、途中で失われた転送の後の送り直しでも、転送は止まり、書き込みは消えない。中止に「anchor が知る」はない (`decideAbort` は 1 度だけ送る)。失われた中止は、持ち主の再駆動が片付ける (`witnessAbortLost`、`cleared`)。
2 つめ。**先に着く転送が安全なのは、名前のグループの到着を待つから**である。待たなければ、LATER を足しても、書き込みが消える (`m5e_red_no_wait_later`)。
3 つめ。**いまの形式で足りる**。記録の主キーには移動の epoch があり、piece の名前も epoch を持つ。輪を止めるのは、印の移動の記録だけをたどること (M5c) と、名前で絞ることの 2 つで、どちらか 1 つでは止まらない (`m5e_red_follow_stale`、`m5e_red_today`)。
4 つめ。別の形として、**名前の piece の epoch より後の移動の記録だけをたどる** (`LATER`。行ロックの転送 `forwardsOf` の `after` と同じ向き) だけでも、止まる (`m5e_later_only`)。ただし、名前にないグループも転送し (`m5e_later_only_back4` の run)、比べる相手を、運んだ piece の epoch の最大にすると、書き込みが消える (`m5e_red_later_max`。1 つの要求は、別々の移動の piece を運ぶ)。絞るほうが簡単で、転送も少ない。
5 つめ。いまのコードでも、データは正しい (`m5e_red_today` の `finalized` は成り立つ)。終わらないのは、転送と、anchor の `done` だけである。
6 つめ。名前のある要求も、届いたシャードの自分の intent は全部決着させてよい (`witnessBystander`)。絞るのは転送だけである。
7 つめ。M23r の終わりの転送 (`END_FWD`) は、epoch の順にしか進まないので、輪にならない。確定の適用が名前のある要求で届いても、運んだロックの記録は全部たどるままでよい (`m5e_green_locks`)。シャードの中の決着が転送をしなくても、記録を消さなければ、anchor の finalize が終わりを届ける。消すと残る (`m5e_red_local_drops`)。

| モデル | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m5e_green` / `m5e_green_return` / `m5e_green_fork` | `m5eLocal`、`finalized`、`learns`、`quiets` | CYCLE / RETURN / FORK、確定、失われるもの 1、中の決着 1 | 6,492 / 6,436 / 1,916 | No violation |
| `m5e_green_anchor` | 同上 | CYCLE、anchor が途中の持ち主でもある | 9,326 | No violation |
| `m5e_green_locks` / `m5e_green_locks_return` | `m5eLocal`、`learns` (と `m5e_green_locks` の `quiets`) | CYCLE / RETURN、Z には読んだだけの行のロックだけ | 9,580 / 5,523 | No violation |
| `m5e_green_abort` / `m5e_green_abort_return` | `m5eLocal`、`quiets`、`cleared` | CYCLE / RETURN、中止、失われるもの 1、中の決着 1 | 3,042 / 2,946 | No violation |
| `m5e_green_cycle4` / `m5e_green_fork4` / `m5e_green_back4` (HEAVY) | `m5eLocal`、`finalized`、`learns`、`quiets` | 移動 4 回、失われるもの 2、中の決着 2 | 45,579 / 9,996 / 45,085 | No violation |
| `m5e_green_cycle4_abort` (HEAVY) | `m5eLocal` | 移動 4 回、中止 | 11,723 | No violation |
| `m5e_later_only` / `m5e_later_only_back4` | `m5eSafe` (`m5e_later_only` は `learns` も) | `LATER` だけ、CYCLE / BACK4 | 6,492 / 15,904 | No violation |
| `m5e_local_fwd` | `m5eSafe` | 中の決着が転送する | 2,994 | No violation (`localNoWait` は 47 で反例) |
| `m5e_stale_later` (HEAVY) | `m5eSafe` | 古い記録をたどり、`LATER` を足す | 628 | No violation |
| `m5e_red_today` | `finalized` | いまのコード | 841 | No violation |
| `m5e_red_today` / `m5e_red_today_abort` | `boundedForwards` | いまのコード、確定 / 中止 | 656 / 623 で反例 | 反例 |
| `m5e_red_today` / `m5e_red_today_abort` | `learns`、`quiets` / `quiets` (時相) | 同上 | 841 / 793 | 反例 (終わらない走り) |
| `m5e_red_no_wait` / `m5e_red_no_wait_later` | `deliveredApplied` (と `noLostWrite`) | 到着を待たない / `LATER` も足す | 132 (299) / 151 で反例 | 反例 |
| `m5e_red_follow_stale` | `boundedForwards`、`learns` | 古い記録をたどる | 286 で反例、691 | 反例 |
| `m5e_red_later_max` | `deliveredApplied` | epoch の最大と比べる | 293 で反例 | 反例 |
| `m5e_red_local_drops` / `m5e_red_locks_no_early` | `endReleases` | 中の決着が記録を消す / 先に届いた終わりを覚えない | 1,199 / 281 で反例 | 反例 |

witness は 6 本で、どれも到達した (`witnessBothChains` は、試験の順で、0 から 2 回と 1 から 1 回、合わせて 3 回の転送で届け終える)。決定的な run は 6 つの module に 1 本ずつある (`m5e_red_today` と `m5e_green` は試験の順序)。
2026-11-24 に、TLC を 1 本ずつ、heap 2500m、worker 4 で、HEAVY も含めて流した (75 行、どれも予想どおり。1 本 10 秒ほど)。反例の状態数は、worker の数で少し変わる。

モデルにないもの。
行ロックの終わりのうち、中止と unlock と `STRIP`、渡した側の再起動 (M23r)。
遅れた pull と ack (M5d)。重ならない範囲の移動が、同時に進む形。
グループの一部だけの piece (M18。比べる単位は、グループではなく piece になる)。
同じ取引の 2 つの試み (2PC の ID が違うので、名前も記録も別である)。
転送は集合で、実装の順 (宛先ごとに 1 つずつ、答えを待つ) より広い。失敗も、実装より広い (どの要求も、答えも、1 度は失われ得る)。

### M5d `m5d_move_messages.qnt` — 移動の要求と応答が、その移動より後に届く (問題 54、55、58 の類)

2026-11-17 に書いた。実装より先に書いたモデルである (計画書の規則 3)。
規則、類の 7 つの場面、欠陥のスイッチ、実装がすることは [docs/design-move-messages.md](../docs/design-move-messages.md) にある。

シャードの間の要求と応答には期限がない。
3 日の間に、3 つの欠陥 (問題 54、55、58) が、移動の要求か応答がその移動より後に届いたことで起きた。
M5c は、その 1 つ (終わった移動の遅れた pull) を 1 手 (`stalePull`) で置いた。
子の側がなく、移動を終える手が 1 つで、グループはいつも運ばれ、シャードは 2 つで、再起動がない (上の「モデルにないもの」)。
M5d は、M5c の状態に、それらを足した。
M5c の「緑では、終わった移動の pull を断る」は、M5d では「渡し終えたと答える」に替わる。断ると、行のないグループを待っていた文が失敗する (下の `m5d_red_finished_refusal`)。

確かめる規則は、次のとおりである。
シャードは、自分が生きた記録を持つ移動の epoch を名指しする要求か応答でだけ、渡した記録と受け取った記録を変える (親では `__fenced` の done = 0、子では `__incoming` の done = 0 が、生きた記録である)。
ほかの epoch には、状態を変えずに答える。親は「渡し終えた」と時計を答え、子は応答を捨てる。
子は「渡し終えた」を、断りではなく答えとして受け取り、そこで受け取り終える。
メモリの印 (`moved`、`arrived`) は、記録から 1 つの関数で作り、起動のときも、動いている間も、同じ関数を使う。

舞台は、シャード 3 つと、範囲 1 つである。
移動の列は、インスタンスごとに決める (0 → 1 → 0、0 → 1 → 2、0 → 1 → 0 → 1)。移動は重ならない。
グループは 1 つ (`m5d_green_groups` では 2 つ) で、行も intent もなければ運ばれない。
シャードは、記録 (`__fenced` と `__incoming` の done、`__moved`、`__moved_txn`、`__arrived`) と、メモリの印を、別々に持つ。
pull の要求、pull の応答、ack は集合に置き、届けても消さない。同じ pull を出す文はいくつもあり得るので、どれも、移動の後のいつでも、何度でも届く。
移動を終える手は 3 つである (親が渡し終える、子が受け取り終える、Meta が move-end を記録する)。親が渡し終えるのは、範囲に行も intent も残っていないときである。
持ち主は、行を書き、消す。取引 Y は、いつでも、そのときの持ち主で intent を置いて確定する (M5c の Y は、移動の前に始める場合である)。phase 2、anchor の記録の gc、intent の決着は、M5c と同じ形である。
再起動は、印を記録から作り直す。そのシャードへの応答は消え、そのシャードが送った pull は、親には届くが、応答の届け先がない。回数は 1 回までにした (応答を消す再起動を繰り返すと、移動が閉じないのは当然なので)。

`m5dSafe` は、次の不変条件である。`m5dData` は行と intent と印のもの (下の 1 から 4 と 6)、`m5dOutcome` はそれに 5 を足したものである。

1. M5c の `deliveredApplied`、`noLostWrite`、`finalValue`、`boundedForwards`。
2. `rowsOnlyAtOwner`。行と intent は、持ち主か、終わっていない fence の親にだけある。
3. `ownerHasTruth`。持ち主が答えるグループの行は、確定した書き込みのとおりである (消した行が戻らない。確定した行が消えない)。
4. `ackWillLand`。子に届いたグループの行を親がまだ持っているなら、親は、その移動の、ack を待つ印を持っている。
5. `noMoveRefusal` と `noFailedWrite`。移動だけが原因で、文が `group not arrived` で断られない。移動の記録と、運んだ行の書き込みが失敗しない (`__moved` の UNIQUE にも、行の主キーにも当たらない)。
6. `marksDerived`。メモリの印は、記録から関数で作ったものに等しい。
7. `handsUnderFence` (M5c) と `receivesUnderIncoming`。親と子が記録を変えるのは、その移動の生きた記録の下だけである。規則そのもので、見るための印 (ghost) で確かめる。

時相の性質 `m5dLive` は、どの移動も閉じることと、始めた取引の phase 2 が届け終わることである。
公平性は、移動を進める側の手にだけ置いた (親が挙げるグループの pull、生きた移動の要求と応答と ack の配送、移動を終える手、phase 2 の手)。遅れた要求と応答の配送、再起動、持ち主の書き込み、取引の開始には置いていない。

| 条件 (定数) | 外したインスタンス | 破れるもの |
|---|---|---|
| 親は、生きた fence の下の pull でだけ、グループを渡す (`PARENT_RULE`) | `m5d_red_rehand` | `handsUnderFence` と、`noFailedWrite` (運ばれて戻ってきたグループを渡し直すと、`__moved` への書き込みが UNIQUE で失敗する)。`m5dData` は破れない |
| 親は、生きた fence の下の ack でだけ、行と intent を消す (`ACK_RULE`) | `m5d_red_late_ack` | `handsUnderFence` だけ。`m5dOutcome` は破れない (終わった fence の下で ack を待つ印が残るのは、渡し終える直前に空のグループを渡したときだけで、消す行がない) |
| 子は、受け取り中の移動の応答でだけ、受け取った記録を変える (`CHILD_RULE`) | `m5d_red_child_stale` | `ownerHasTruth` (移動 1 の応答が、移動 3 で受け取り直して消した行を戻す) と `receivesUnderIncoming`。「渡し終えた」の答えも、区間で引くと、同じ範囲のいまの受け取りを終えてしまう (`closeEarlyTest`) |
| 子は「渡し終えた」を答えとして受け取る (`FINISHED_ANSWERS`) | `m5d_red_finished_refusal` | `noMoveRefusal`。親が渡し終えた後、子が受け取り終える前に、行のないグループの文が来ると、`group not arrived` で断られる (取り下げた直し `89d99c8`) |
| pull の答えを待っていた文は、答えが捨てられたら、いまの受け取り中の移動で尋ね直す (`ASK_AGAIN`) | `m5d_red_ask_once` | `noMoveRefusal`。上の規則にはない条件で、このモデルが見つけた (下の「規則が閉じない場面」) |
| 印は、記録から 1 つの関数で作る (`MARKS` = 0)。1 は、動いている間は手ごとに書き換える。2 は、さらに、書き込みより前に付けて、失敗しても残す (`5808b08`) | `m5d_red_boot_differs` (`MARKS` = 1) と `m5d_red_mark_before_write` (`MARKS` = 2)。どちらも、親の規則も外す | `marksDerived` と `deliveredApplied` / `markMatchesRecord`。親の規則と子の規則があれば、`MARKS` = 2 でも何も破れない (`m5d_marks_return`、`m5d_marks_chain`、`m5d_marks_return3`。状態数も緑と同じ) |

類の 7 つは、`5808b08` のコードの条件 (`m5d_code_return`、`m5d_code_chain`、`m5d_code_return3`) で、どれも起きる。
run の `member1Test` から `member7Test` が、その手順である。緑の同じ名前の run が、同じ手順への、規則の下での答えである。
TLC は、`m5d_code_return` の `deliveredApplied` の反例として、類の 1 (問題 58) の手順を見つけた。
`m5d_code_chain` の `movesClose` の反例は、類の 5 である (ack を待つ印が消え、行が親と子の両方に残ったまま、進む手がなくなる)。

`5808b08` のコードに、条件を 1 つだけ入れた形も流した。

| 入れた条件 | インスタンス | 起きなくなる類 | 残る類 |
|---|---|---|---|
| 親の規則 | `m5d_code_parent_rule`、`m5d_code_parent_rule_return`、`m5d_code_parent_rule3` | 1 から 5 | 6 と 7。親の側の規則だけでは止まらない。類の 4 と 5 の害 (phase 2 が転送されない、ack が数えられない) も、7 の道 (生きた fence の下で渡した空のグループの応答が遅れる) から起きる |
| 子の規則 | `m5d_code_child_rule`、`m5d_code_child_rule_chain`、`m5d_code_child_rule3` | 4 から 7 (戻らない列は `m5dData` が緑) | 1、2、3。2 が残るのは、子が、捨てた応答にも ack を送るからである (`fetchStep` の形) |
| 印の関数 | `m5d_code_derived_return`、`m5d_code_derived_chain`、`m5d_code_derived_return3` | 1、4、5 (戻らない列は `m5dData` が緑)。7 は、到着の記録が後から付くが、印は消えない | 6。2 は、持ち主の行は消えないが、行が前の子にも入る。3 は、書き込みの失敗だけが残る。TLC は、類の 7 つにない順序も見つけた (下) |

類の 7 つは、類の全部ではない。
印の関数だけの形 (`m5d_code_derived_return`) で、TLC は、類にない順序を 2 つ見つけた。
`ackWillLand` の反例は、類の 2 の pull が、戻る移動 (移動 2) がまだ閉じていない間に届く順序である。
0 は、移動 2 で届いたグループに行を書いた後で、その行を移動 1 の子 (1) へ渡し直す。1 は移動 2 の親で、もう ack を受けているので、入った行は消されず、移動 2 は閉じない。
`ownerHasTruth` の反例は、渡し直しが 2 回続く順序である。0 が、書いた行を 1 へ渡し直す。1 は、移動 2 の遅れた pull に、その行を 0 へ渡し直す。その間に 0 が行を消していると、消した行が 0 に戻る。
緑は、これらの順序も含めて、全部の順序を探索している。

読み直しの試作 (`m5d_prototype_*`。親の規則は pull だけ、子の規則、「渡し終えた」は答え、印は手ごとに書き換えて書き込みの後で付ける、文は 1 回だけ尋ねる) は、移動 2 回の列では `m5dOutcome` を破らない。
範囲が戻ってもう一度出る列では、`noMoveRefusal` を破る (`m5dData` は破らない)。

#### 規則が閉じない場面

文が pull の答えを待っている間に、範囲が戻って、もう一度出ると (0 → 1 → 0 → 1)、移動 1 の遅れた pull の答えは、1 が移動 3 を受け取っている間に届く。
1 は、受け取り中でない移動の答えを捨てる。
`5808b08` の `arriveStep` は 1 回だけ尋ねるので、待っていた文は、移動 3 のグループが届いていないまま同期区間に入り、`group not arrived` で断られる (`m5d_red_ask_once` の `askOnceTest`。TLC の反例も同じ手順である)。
行と印は壊れない。
閉じるのは `ASK_AGAIN` である。文は、答えを受けた後も、受け取り中の範囲のグループが届いていなければ、いまの移動で尋ね直す (`m5d_green_return3` の `askAgainTest`)。
受け取り中の移動の答えは、いつもグループを届かせるか、受け取り終えさせるので (緑の `noMoveRefusal`)、尋ね直す回数は移動の数で抑えられる。
この場面は、コードでは走らせていない。

#### M5b の前提

M5b の `finishRange` と `nextHop` は、飛んでいる pull がないこと (`pullMsg.g == 0`) を条件にし、`finishRange` は、渡したグループが全部届いていること、`pull` は、子が到着なしで受け持ったグループには出ないことを条件にしている。
子は、再起動の前の自分や、ほかの文が出した pull を知らないので、コードはこの条件を守れない。
M5d の規則が、その代わりになる。終わった移動の pull は「渡し終えた」と答えられて何も変えず、その応答は捨てられるので、「飛んでいない」のと同じである。
だから、M5b の `nextHop` (元の親はモデルから消える) と、開いたグループに `pull` が出ないことは、変えなくてよい。
これは M5d の緑からの議論で、M5b に遅れた要求と応答を足して流したものではない。

変える必要があるのは、`finishRange` の「渡したグループが全部届いている」である。
親が渡し終える直前に、on-demand の pull が空のグループを渡すと、親は、その応答が子に届く前に渡し終える。
規則の下では、子は、この応答を捨て、グループを到着の記録なしで受け持つ。
M5b は、この形を置いていない。
`finishRange` を、渡したが届いていない空のグループも子が到着なしで受け持ち、飛んでいる応答を捨てる形に緩めた写しを、手元で流した (M5b の本体は書き換えていない)。
`m5b_green_range` の `migrationSafe` は 8,488,781 状態 (元は 8,306,186)、`m5b_green_floor_clock` の `floorSafe` は 4,374,286 状態 (元は 4,150,998)、`m5b_green_floor_resplit` の `floorSafe` は 7,835,054 状態 (元は 6,127,304) で、どれも成り立った。
緩めた道を通った後で、子がそのグループに書き込みを受理する状態にも届く (写しに足した、見るための印で確かめた)。
`m5b_red_range` (`noWriteBelowRead`) と `m5b_red_floor_no_clock` (`readConsistent`) は、緩めた写しでも赤のままである。
取引 X を入れた `HEAVY` の 2 つ (`m5b_green_floor_clock_x`、`m5b_green_floor_resplit_x`) は、流していない。
流した範囲では、M5b の時計と床の性質は、この形でも保たれる。M5b の本体に入れるなら、`finishRange` の条件と `rest` を、この形に直す。

#### 結果

TLC を 1 本ずつ、4 workers、heap 2.5 GB で流した。
緑の状態数は、`m5d_green_return` が 137,091 (生成 129 万、深さ 32)、`m5d_green_chain` が 141,993 (生成 133 万、深さ 32)、`m5d_green_return3` が 101,154 (生成 96 万、深さ 36)、`m5d_green_groups` が 319,104 (生成 388 万、深さ 40) である。
`m5dLive` は、`m5d_green_return` と `m5d_green_chain` で成り立つ。
赤の状態数は、反例を見つけた時点の数なので、流すたびに少し変わる。
既定の行 (62 行) を通して流したのは 1 回で、1,435 秒かかった。同じ計算機でほかの検査が流れていて、load average は 13 から 24 だった。
行ごとの時間を、ほかの検査が少なかったときの値で足すと、9 分ほどになる (見積もりで、通して測ったものではない)。その後に赤を 2 行足した。

`HEAVY=1` は、次を足す。どれも 2026-11-17 に流して、成り立った。

| インスタンス | 性質 | 定数 | 状態数 |
|---|---|---|---|
| `m5d_green_return3` | `m5dLive` (時相) | 既定と同じ | 101,154 |
| `m5d_green_return3_txn` | `m5dSafe` | 0 → 1 → 0 → 1 に、取引を足す。再起動なし | 806,156 |
| `m5d_green_chain_back` | `m5dSafe` | 0 → 1 → 2 → 0。取引あり、再起動なし | 805,725 |
| `m5d_green_groups_owner` | `m5dSafe` | グループ 2 つに、持ち主の書き込みを足す。取引と再起動なし | 564,326 |
| `m5d_marks_chain` / `m5d_marks_return3` | `m5dSafe` | 親の規則と子の規則があり、印は `5808b08` のとおり | 141,993 / 101,154 |
| `m5d_red_late_ack` | `m5dOutcome` | ack の規則だけを外す | 177,129 |
| `m5d_red_boot_differs` | `markMatchesRecord` | 印を手ごとに書き換え、親の規則も外す | 356,402 |
| `m5d_prototype_return3` | `m5dData` | 読み直しの試作、0 → 1 → 0 → 1 | 318,128 |
| `m5d_prototype_chain` | `m5dOutcome` | 読み直しの試作、0 → 1 → 2 | 188,305 |

この 10 行を通して流すと、8 分ほどかかった (load average は 9 前後)。

witness は 5 つ (`check.sh` の行は 6 本) で、どれも到達した。

| witness | インスタンス | 内容 |
|---|---|---|
| `witnessLateAfterNext` | `m5d_green_return`、`m5d_green_chain` | 移動 1 の遅れた pull に、次の移動が閉じた後で (範囲が戻った後か、先へ進んだ後で)、親が「渡し終えた」と答える |
| `witnessFinishedInWindow` | `m5d_green_return` | 親が渡し終えた後、子が受け取り終える前の pull に、「渡し終えた」の答えが出る (子は、この答えで受け取り終える) |
| `witnessLateResponse` | `m5d_green_return3` | 生きた fence の下で渡したグループの応答が、子が受け取り終えた後も飛んでいる |
| `witnessUncarriedWritten` | `m5d_green_return` | 運ばれなかったグループを、子が到着の記録なしで受け持ち、そこに行を書く |
| `witnessForwarded` | `m5d_green_chain` | phase 2 が転送されて、いまの持ち主で適用される |

遅れた応答を子が捨てることと、遅れた ack を親が数えないことは、状態には現れないので、run で確かめた (捨てる手が取れて、その後の状態が変わっていないこと。`m5d_green_return3` の `member6Test` など)。
決定的な run は、21 のインスタンスに 47 本ある。

モデルにないもの。

- 時計。pull の m、「渡し終えた」が運ぶ親の時計、範囲の床は、M5b が扱う。
- `listGroups`。状態を変えないので、要求として置かず、drain が親を読む述語にした。
- 表定義と、epoch の列の適用 (M21)。move-start は、親と子が同時に適用するものとして置いた。
- phase 2 の要求の喪失と再送、取引が 2 つ以上あること、abort の転送。piece を運ぶ phase 2 の要求は、受け取り中でグループが届いていなければ、届くまで待つものとして置いた (M5c と同じ)。コードの `arriveStep` は 1 回だけ尋ねて進む。
- グループを piece に分けて運ぶ形 (M18、M19)。

### M7 `m7_restore.qnt` — W への同時点復元 (S6)

- commit、flush (R2 へ書いた後に `__log` の世代を DROP)、W の公開、bookmark による復元 (b は目標 ± APPROX)。
- S6 (red): 目標 W、c > W を `__log` で undo。b が W より前に落ちれば (b, W] が欠け、c ∈ (W, b] の世代が b 以前に DROP されていれば undo できない。
- 修正版 (green): 目標 W − APPROX で b <= W を保証し、(b, W] を R2 の after-image で redo する。W <= flush_ts なので R2 は必ず持っている。

### M6 `m6_watermark.qnt` — 分析 watermark

- 真の時刻 now と各シャードのずれ off (|off| ≤ SKEW)。commit は `max(HLC, phys) + 1`。intent の適用時刻 c は pts 以上で自分の HLC 以下にもなる (anchor が他参加者の pts から決める)。dirty 報告は DELAY_MAX 以内に届く。Meta は `W = min(now − MARGIN, dirty シャードの flush_ts)` を公開。
- invariant `watermarkSafe`: 公開済み W 以下の commit は flush 済み。
- red: (1) dirty 報告が intent 書き込み時だけ → 単一シャード commit が漏れる (design.md「intent を書いた時点で dirty を報告」のままだと起きる。レビューで指摘した点の再確認)。(2) resolved ts を使わず HLC で flush → 後から c ≤ flush_ts で適用される intent が漏れる。(3) SKEW + DELAY > MARGIN → 漏れる。`watermarkSafeOrDetected` (flush 時に W 以下なら検出) は (3) でも保たれる。つまり遅延検出は「シャードが flush すれば」補えるが、flush しないシャードは補えない。

## 抽象化で落としたもの (仮定)

- DO 内の処理は原子的 (各アクションは 1 イベント)。DO 間 RPC は遅延・順序入替・重複 (M3) を許すが、M1 では「要求は必ず届き、応答も届く」。
- M1/M2 の phase 2 は参加者ごとに別アクションだが、1 参加者内では原子的。読み手の「代行適用」は apply アクションが先に起きるまで読みを待つことで表現 (到達状態は同じ)。
- rollback-read は「履歴から T 時点の版を返す」で抽象化。差分上限 K、課金、SQL の中身は扱わない。
- 時計ずれは tick (M1) / off (M6) で表し、上限は定数。HLC の論理部は「厳密増加」としてのみ表現。
- M1 の書き込み競合は no-wait (即 abort)。Worker の retry は別取引として表現されない (取引数が固定)。
- M3 は取引 1 件、anchor は参加者とは別ノードとして扱う。tombstone の書き込みは durable とみなす (照会応答は確定後)。
- M5 の split は右半分のキーだけ。コピー速度・追いつきは扱わない (サイズ・性能の話はベンチ側)。
- M6 の Meta の時計は真の時刻。compactor の再生成そのものはモデル外 (検出までを見る)。
- M5b: 書き込みは blind write (検証無し)。移動の単位はグループ 1 個 = 行 1 個 (チャンク分割は扱わない)。親の行イメージの GC は扱わない。
  子の再 split は、受け取り終えた範囲の全部を新しい空のシャードへ移す形だけを、`m5b_green_floor_resplit` で扱う (範囲の一部だけ、
  3 回以上、元の親へ戻す形は扱わない)。pull の応答喪失で親と子の再起動を表す (永続状態以外は持たない)。床を永続させない場合だけ、
  子の再起動を別の手 (`restartC`) にしてある。範囲の移動の終わりは 1 手で、`finishMove` と `finishIncoming` の間は扱わない。
- M7: 時計ずれ無し、intent 無し。bookmark の概算は「時刻 b の commit 集合」で表す。
- M11: index の項目は取引の確定と同時に変わる (index の表への 2PC と、その途中を読む読み手は M1 と M9 に任せる)。時刻はなく、
  backfill の読みは「確定済みの intent は適用後の値を読み、未確定の intent は読み飛ばす」で表す。
  2PC の取引の検証は「計画の後に別の取引が確定していれば中止」だけで、行ロック、wound-wait、Worker のリトライは扱わない (取引の数が固定)。
  autocommit の待ちは、原因 (行ロックか intent の決着) を問わず「版の確認と書き込みの間に他の出来事が入る」で表す。
  シャードは 2 個で固定し、分割と再起動は扱わない。publish と backfill 失敗時の DROP INDEX がシャードへ押し出されないことは、版を 0 と 1 に畳んだので表れない。
  DROP INDEX と、表を消すだけの DROP TABLE (別の表への書き込みを巻き込む BUG-5 の形) は扱わず、同じ名前で作り直す場合だけを見る。
- 有限化のための定数は各ファイルのインスタンスに明示した。取引 3 件 (`m1_green3`) は `HEAVY=1` で回すが、25 分・2.4 億状態で打ち切っても
  完了しなかった (深さ 19 まで違反なし)。完全探索は 2 件の結果だけである。

### M17 `m17_txn_id_reuse.qnt` — 同じ取引の ID を持つ 2 つの続き (不変条件 12)

2026-11-13 に書き、同じ日に書き直した。対話的な取引の状態を運ぶ baton は使い捨てではないので、同じ baton から、同じ取引の ID で違う書き込みを持つ続きが 2 つできる (HTTP の再送でも起き得る)。2026-11-12 より前の実装では、anchor が ID だけで決着を覚えて 2 つ目の COMMIT に 1 つ目の結果を返し、参加者は同じ ID の 2 回目の prepare に前の intent を残して ok と答えた。2 つ目の続きは確定したと聞くが、その書き込みは入らない。

最初の版のモデルは、確定の記録と intent の中身で続きを見分ける設計 (anchor と参加者が指紋を確かめる) を緑にした。しかし、断られた続きが intent に触れないとしていた。実装の中止 (`decideAbort`) は、全部の参加者に abort(ID) を送り、参加者はその ID の intent を消す。2 つの続きが同時に COMMIT すると、断られた続きの中止が、確定した続きの intent を phase 2 の前に消す (Codex の見直しの指摘 C1)。書き直したモデルは、COMMIT を、記録を確かめる段、prepare、確定か中止を決める段に分け、中止が intent を消すことを入れた。

同じ日の 2 回目の見直し (指摘 1) で、同じ中身の COMMIT が 2 つ同時に走ると (再送が元の COMMIT を追い越す)、同じ ID の 2 つの実行になり、後の実行の中止が先の実行の intent を消すことが分かった。モデルに、続き 1 の実行を 2 つ足した (実行 1 と 2 は同じ ID、実行 3 は続き 2)。

決めた設計は、2PC の ID を「取引の ID と、続きの中身の指紋」にすること (`BY_ATTEMPT`)、anchor が同じ ID の実行を 1 つずつにすること (`SERIALIZE`)、中止を決めた実行が、記録が中止のときだけ abort を送ること (`ABORT_CHECKS`) である。2 つの続きは別々の 2PC になり、確定の記録も intent も abort も続きごとに分かれる。同じ行を書けば、片方の prepare は普通の競合で断られる。同じ中身の再送は同じ ID なので、同じ答えになる。指紋は SHA-256 で、利用者が中身を選んでも衝突を作れない。

`safe` (`noLostAck`、`noForeignApply`、`noWrongRefusal`): 確定と答えた続きの書き込みは、intent が残っていなければ全部の参加者で適用され、適用されるのは確定した続きの値だけで、確定した続きの実行に、断ったか誤りだとは答えない。緑は `m17_green` と、実行を 1 つずつにするだけの `m17_green_serialize_only` である。

| 設計 | インスタンス | 反例 |
|---|---|---|
| 実行を 1 つずつにしない、中止は記録を見ない (2026-11-13 の 1 回目の修正) | `m17_red_resend` | 実行 1 が確定し、参加者 1 で適用する。実行 2 は適用済みの行に断られて中止を決め、abort(ID) が実行 1 の参加者 2 の intent を消す |
| 実行を 1 つずつにしない、中止は記録を見る | `m17_red_resend_abort_check_only` | 実行 2 が実行 1 の intent を再送として ok と見て確定を決め、記録の INSERT が失敗して、確定したのに誤りと答える |
| ID は取引の ID、anchor と参加者が指紋を確かめる (2026-11-12 の修正) | `m17_red_abort` | 2 つの続きが同時に始め、続き 1 が確定する。続き 2 は参加者に断られて中止を決め、abort(ID) が続き 1 の intent を消す |
| ID は取引の ID、どちらも確かめない (2026-11-12 より前) | `m17_red_impl` | 続き 1 が確定し、続き 2 の prepare は ok と答えられ、COMMIT も確定と聞く |
| ID は取引の ID、参加者だけが確かめる | `m17_red_prepare_only` | anchor は、同じ ID の決着があると参加者に prepare を送らずに結果を返すので、続き 2 は確定と聞く |
| ID は取引の ID、anchor だけが確かめる | `m17_red_commit_only` | 続き 2 の intent が先に参加者に置かれ、続き 1 の確定がそれを適用する |

### M18 `m18_subslot_split.qnt` — 1 つの shard key の行を、複数のシャードに分けて持つ

2026-11-14 に書いた。実装より先に書いたモデルで、対応する実装はまだない。同じ日に `SHARD KEY` 句をなくし、shard key は主キーの最初の列に決まった。同じ shard key の行 (グループ) は 1 通の応答で運ぶ (`pull`、`GROUP_MAX_BYTES` = 16 MB) ので、16 MB を超えるグループは移せず、その分割は終わらない。1 つのテナントは、1 つのシャードより大きくなれない。句があった間は、`SHARD KEY (tenant_id, id)` と書いて、行ごとに別のグループにできた。

設計は、配置を 2 段にする。slot = hash(主キーの最初の列) mod 4096 は今までどおりで、テナントの行は既定で 1 つのシャードに集まる。これに subslot = hash(主キーの全体) mod 65536 を足し、範囲表は (slot の範囲, subslot の範囲) をシャードに対応させる。移動の単位は piece = (グループ, subslot の範囲) で、1 通の応答に収まる大きさにする。1 つの slot を subslot の範囲で分けると、1 つのテナントの行が複数のシャードに分かれる。それでも文は、1 つの SQLite が全部の行を持つときと同じ答えを返さなければならない。

モデルは、親 P、子 C、テナント 1 つである。piece 1 は subslot の下の範囲にあって P に残り、piece 2 は上の範囲にあって C へ移る。slot は 2 つのシャードのものになる。移動の手順は M5b の green と同じで、fence、範囲表の切り替え、piece ごとの pull (応答の喪失と再送)、時刻 m の持ち運びからなる。親は m を決めた piece を答えず、子は T < m の読みを断る。Worker のキャッシュは変数にしない。要求ごとに、それまでに知り得た範囲表の版のどれかを選ぶので、古い版を持つ Worker が何台いてもよい。版 0 は slot の全体が P、版 1 は下の範囲が P で上の範囲が C である。書き込みは、piece ごとの blind write (Worker は主キーを知っているので、piece で宛先を決める) と、piece 1 と piece 2 に intent を置く取引 X である。X は anchor が c を決めた時点で確定し、phase 2 は piece ごとに、moved 表で決めた持ち主へ届く。

読みは 2 種類ある。主キーの読みは、M5b と同じく piece の持ち主が答える。テナントの読み (`WHERE tenant_id = ?`) では、Worker は shard key しか知らない。自分の版の範囲表でその slot を持つシャードの全部に、時刻 T と、そのシャードが持つはずの subslot の範囲 (以下 claim) を送り、揃った答えを合わせる。版 0 の Worker は P だけに送る。版 1 の Worker には P と C が別々の時点に答え、その間にほかの出来事が入る。片方に断られた読みは捨てる。

`tenantSplitSafe` は次の 5 つである。M5b の 5 つを piece に読み替えた。

- `singleOwner`: 受理した書き込みは、piece の持ち主だけにある。子は届いた piece の行だけを持ち、親が手放した piece の控えに、手放した時刻以後の行がない。
- `readConsistent`: 答えた読みは、T 時点の真の行の集合と一致する。テナントの読みでは、どの piece も、ちょうど 1 つのシャードが答える (抜けも重なりもない)。
- `noLostWrite`: piece の持ち主の行は、確定した書き込みの全部である (決着して未適用の intent を除く)。
- `intentNotLost`: intent は、その piece の持ち主にある。
- `noWriteBelowRead`: 答えた読みの時刻以下の時刻で、同じ piece への書き込みが確定しない。

決めた設計は、次の条件の上に立つ。1 つ外すと反例が出る。上の 3 つが、シャードがテナントの読みに答えるときの規則である。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 親は、claim に手放した piece (m を決めた piece) が 1 つでもあれば断る (`REFUSE_STALE`) | `m18_red_partial_answer` | piece 2 が C へ移る。版 0 の Worker のテナントの読みに、P が piece 1 だけを答える。Worker は P の答えを全部だと思うので、piece 2 の行がどこからも返らない |
| 子は、claim の piece が全部届いていて、T がどの piece の m よりも小さくないときだけ答える (`CHILD_WAITS_CLAIM`) | `m18_red_child_partial` | 上の範囲の piece 2 だけが届く。版 1 の Worker の読みに、C は piece 2 だけを、P は piece 1 だけを答える。まだ P にある piece 3 の行が返らない |
| 答える行を claim で絞る (`ANSWER_BY_CLAIM`) | `m18_red_answer_held` | piece 2 が C へ移る。P は、子の ack が届くまで、その行を控えとして持っている。版 1 の Worker の読みに、C が piece 2 を答え、P が piece 1 と控えの piece 2 を答える。piece 2 の行が 2 度返る |
| piece は時刻 m を運び、子は時計を m まで進める (`CARRY_CLOCK`) | `m18_red_piece_without_clock` | P が piece 2 を T で答える。piece 2 が C へ移り、C の時計は進まない。C が piece 2 への書き込みを T 以下の時刻で受理する。答えた読みが、後から書き込みの後になる |
| 書き込みの宛先と持ち主の確認を piece で決める (`WRITE_BY_PIECE`) | `m18_red_write_by_slot` | P が piece 2 の m を決めた後で、版 0 の Worker の piece 2 への書き込みを受理する。飛んでいる応答には入っていないので、C はその行を持たない。C が piece 1 への書き込みを受理する形もある |
| pull は、その piece の intent だけを運ぶ (`INTENTS_BY_PIECE`) | `m18_red_intents_by_group` | X が piece 1 に intent を置く。piece 2 の pull が shard key の intent を全部運び、P に残る piece 1 の intent が C へ行く |

`m18_red_write_by_slot` と `m18_red_piece_without_clock` には、決定的な run が 2 本ずつある (親の側と子の側、blind write と取引 X)。

16 MB を超えるテナントでは、上の範囲が何通もの応答に分かれて移る。`m18_green_chunks` は piece を 3 つにし、piece 2 と piece 3 が別々に移る。範囲表のとおりの claim では、移動の途中、テナントの読みはどちらの版でも揃わない。版 0 の claim は P が断り、版 1 の claim は、C が残りの piece を受け取るまで断る。主キーの読みと書きは、届いた piece について通る。このインスタンスでは、Worker が piece を P と C に好きに分けて claim にする (`ANY_CLAIM`)。どう分けても `tenantSplitSafe` は破れない。規則はシャードの側だけで閉じていて、Worker の分け方に頼らない。ただし、全部を調べたのはこのインスタンスだけで、取引 X がなく、読みの時刻も覚えない (`noWriteBelowRead` は確かめていない)。X と読みの時刻を入れた場合は、下のランダム探索だけが根拠である。分け方が実際の持ち主と合えば (P に、残る piece とまだ手放していない piece)、移動の途中でも読みは揃う (`witnessReadWhileMoving`)。モデルの P は、fence の後でも、まだ m を決めていない piece の読みに答える (M5b と同じ)。いまの実装は、fence した範囲の要求を全部断るので、移動の途中の読みを通すなら、そこも変えることになる。

| インスタンス | invariant | 定数 | 到達状態数 (distinct) | 深さ | 結果 |
|---|---|---|---|---|---|
| `m18_green` | `tenantSplitSafe` | piece 2 つ (1 つが移る)、blind write 2 件、取引 X、tick 1、T 0..3 | 1,444,786 (生成 1,534 万) | 17 | No violation |
| `m18_green_clock` | `tenantSplitSafe` | 同上で T 0..2、答えた読みの時刻を覚える | 1,708,337 (生成 1,583 万) | 17 | No violation |
| `m18_green_chunks` | `tenantSplitSafe` | piece 3 つ (2 つが別々に移る)、blind write 3 件、取引 X なし、tick 1、T 0..3、claim の分け方は任意 | 1,643,242 (生成 1,771 万) | 17 | No violation |
| `m18_red_partial_answer` / `_child_partial` / `_answer_held` | `readConsistent` | 条件を 1 つ外す | 反例 | 反例は 4 / 5 / 6 状態 | 反例 |
| `m18_red_piece_without_clock` | `noWriteBelowRead` | 同上 (`m18_green_clock` から) | 反例 | 反例は 7 状態 | 反例 |
| `m18_red_write_by_slot` | `singleOwner` / `noLostWrite` | 同上 | 反例 | 反例は 5 / 6 状態 | 反例 |
| `m18_red_intents_by_group` | `intentNotLost` | 同上 | 反例 | 反例は 5 状態 | 反例 |

`noWriteBelowRead` を確かめているのは `m18_green_clock` だけである。読みの時刻を覚えないインスタンスでは、この不変条件は破れようがない。状態数は、8 worker、heap 2.5 GB で測った。ほかの試験と同時に走らせて、green は 1 本 3 分ほどである。
`m18_red_child_partial` で TLC が見つける最短の反例は、上の表の形ではない。何も移っていないうちに、Worker が全部の piece を C の claim にし、C が何も返さずに答える。表の形は、決定的な run に固定してある。

TLC には大きすぎる定数は、ランダム探索で補った。`m18_green_wide` は、piece 3 つ、blind write 3 件、取引 X、読みの時刻を覚える、claim の分け方は任意、tick 2、T 0..6 である。`quint run --main=m18_green_wide --invariant=tenantSplitSafe --max-steps=40 --max-samples=1000000` で 100 万本の経路 (各 40 手) を調べ、違反はなかった (約 10 分)。これは抜き取りで、全探索ではない。同じ定数で条件を 1 つずつ外すと、6 つとも 1 秒以内に反例が出た (1 回だけ確かめた。外したインスタンスはファイルに残していない)。`check.sh` には含めない。

witness は 5 つである。`witnessSplitWritten` は、piece 2 が移った後で、C が piece 2 への書き込みを、P が piece 1 への書き込みを受理する。`witnessTenantReadBoth` は、テナントの読みに両方のシャードが答え、合わせた答えが、分割の後に両側で確定した行を含む。`witnessIntentMovedThenApplied` は、P で prepare した piece 2 の intent が子へ移り、子で適用される。`witnessHalfArrived` と `witnessReadWhileMoving` は `m18_green_chunks` のもので、上の範囲の piece が 1 つだけ届いた状態と、その状態で揃うテナントの読みである。

モデルが実装に求めること。

- テナントの読み (shard key の span) の要求は、Worker の範囲表でそのシャードが持つ (slot の範囲, subslot の範囲) を運ぶ。いまの実装は、全表の span に slot の範囲を付けている (`assertOwned` の `s.slots`)。これを subslot の範囲まで広げ、shard key の span にも付ける。全表の読みは、claim が全部の slot に広がるだけで、同じ規則になる。
- 親は、その範囲に、m を決めた piece が 1 つでも重なれば `NotOwner` を返す。残った行だけを答えない。
- 子は、その範囲の piece が全部届くまで答えない (pull するか、`Migrating` を返す)。届いた後は、T がどれかの piece の m より小さければ `ReadTooOld` を返す。子は、親にどの piece があるかを知らない。「全部届いた」と言えるのは、親に列挙させた後か、範囲の移動が終わった後である。
- 答える行は、要求の範囲で絞る。行の subslot は主キーから計算する。親は、手放した piece の行を ack まで持っているので、絞らなければ子の答えと重なる。
- 書き込み、prepare、phase 2 の持ち主の確認 (`fencedRange`、`moved`、`arrived`、`__moved_txn`) は、shard key ではなく piece で引く。
- `pull` と `ack` は、intent を shard key (`WHERE sk = ?`) ではなく piece で選ぶ。
- piece は m を運び、子は受け取るときに時計を m まで進める (いまの `receive` と同じ)。

範囲表のとおりの claim だけを使うと、大きいテナントは、移動の間、主キーを指定しない文が通らない。通すには、Worker が claim を piece の単位で分け直せる必要がある (たとえば、断る応答に、手放した範囲か届いた範囲を載せる)。その仕組みは、このモデルにはない。このモデルが示したのは、分け直しても安全であることだけである。仕組みそのもの (断る応答が piece の表を運び、Worker が claim を分け直す) は、M19 がモデルにした。

M5b の `singleOwner` は、破れようがない。M5b の blind write はグループごとに 1 件なので、「子が受理したグループを、後から親が受理する」が起きる余地がない。M18 では、受理された行がどのシャードにあるかを直接見る形にし、`m18_red_write_by_slot` で破れることを確かめた。M5b は直していない。

モデルにないもの。

- 行のない piece。pull されないので、範囲の移動が終わるときに子が到着なしで受け持ち、親の時計を受け取る (M5b の `finishRange`)。piece でも同じ形のはずだが、確かめていない。
- 2 つ目のグループ。slot を subslot で分けると、その slot にあるテナントが全部分かれる。移動は piece ごとなので、モデルの piece を別のグループのものと読めば同じである。
- テナントの読みを含む取引の検証。commit のとき、読んだ範囲を T から確かめ直す。読みと同じ claim の確認が要るはずである。書き込みは blind write だけを扱う (M5b と同じ)。移動をまたぐ確かめの規則は M23 が決めた (グループ 1 つの移動で、piece は扱っていない)。
- 子の再分割、範囲表の版が 3 つ以上ある場合、シャードの併合。
- 親が控えの行を消す ack。モデルの親は控えを持ち続ける。
- piece の境界の決め方 (再送で同じ m を返すには、親が最初の pull で境界を決めて記録する必要がある) と、16 MB を超える 1 行。
- 活性。断られた読みが、範囲表を取り直した後で必ず通ることは確かめていない。移動の途中の読みについては、M19 が、claim を分け直す手順と、それが終わることを確かめた。
- 取引 X は、piece 1 と piece 2 に 1 行ずつ書く 1 件である。piece が 3 つのインスタンスには X がない。
- UNIQUE。piece ごとに運ばれた intent の適用は、M20 が扱う。

### M19 `m19_claim_resplit.qnt` — 移動の途中のテナントの読みを、claim を piece で分け直して通す

2026-11-14 に書いた。実装より先に書いたモデルで、対応する実装はまだない。M18 の規則では、大きなテナントが移る間 (1 GB で約 4 分)、範囲表のとおりの claim はどちらのシャードにも断られ、主キーを名指ししない文が `migrating:` で失敗する。持ち主は、これを認めないと決めた (`docs/design-subslots.md` の判断 3)。piece 単位の移動 (段 2) を実装する前に、Worker が claim を piece で分け直す仕組みが要る。M18 が示したのは、claim をどう分けても安全であることまでで、Worker が分け方を知る手順と、やり直しが終わることはモデルになかった。

設計は、断る応答に piece の表を載せる。

- 親 P の表は、手放した piece (m を決めた piece) と、その m である。子 C の表は、届いた piece と、その m である。
- Worker は、表のとおりに claim を分け直して、同じ読みを同じ時刻 T で続ける。P に断られたら、claim のうち P が手放した piece を C の claim へ移し、その piece を「手放したと P が言った piece」として、読みが終わるまで覚える (以下 sure)。C に断られたら、claim のうち C に届いていない piece で sure でないものを、P の claim へ移す。
- 表の m が T より大きければ、その piece を T で答えられるシャードはない (P は手放し、C は T < m を断る)。Worker は T を表の m の最大まで上げ、それまでの答えを捨てて、全部の piece を新しい T で聞き直す。sure は残す。
- シャードの規則は M18 のままである。P は claim の全部をいま持っているとき、C は claim の全部が届いていて T がどの m よりも小さくないときだけ答え、claim の中の行だけを返す。Worker の表は古くてよい。古ければ、また断られて、新しい表を受け取る。
- C は、届いていない piece が sure のものだけなら、断らずに待つ。P が切った後なので、待つのは応答 1 通分である (実装では、その piece だけを pull する)。sure でない piece が届いていなければ、待たずに断る。範囲表のとおりの claim で待つと、テナントの全体を pull することになる。

P が、断る応答に、まだ持っている部分の答えを一緒に載せてもよい。モデルでは、断る手と、分け直した claim に答える手が続けて起きる場合に当たる。

モデルの舞台は M18 と同じである。親 P、子 C、テナント 1 つ。piece 1 は subslot の下の範囲にあって P に残り、piece 2 と piece 3 が 1 つずつ C へ移る。piece は主キーの順に並んだ区間で、番号がその順である。モデルの piece は、切られ得る最小の単位と読める (Worker の claim は piece の任意の集合なので、実装の 1 つの区間は、その和に当たる)。移動 (fence、範囲表の切り替え、pull、応答の喪失と再送、時刻 m の持ち運び)、piece ごとの blind write、piece 1 と piece 2 に intent を置く取引 X は、M18 から写した。違うのは読みである。Worker は、1 つの読みについて、P と C に出している claim、覚えた sure、受け取った答え、断られた回数を持つ。最初の claim は、範囲表の版 0 (全部を P)、版 1 (piece 1 を P、残りを C)、または任意の分け方 (`ANY_START`。前の読みで覚えた表が古くなっている場合を含む) である。シャードが答える手と断る手は別々に起き、その間に移動も書き込みも進む。

`resplitSafe` は次の 9 つである。

- `readConsistent`: 揃った答えは、T 時点の真の行の集合と一致する。どの piece も、ちょうど 1 つのシャードが答える。
- `readAtSomeT`: 揃った答えは、どれかの時刻の真の行の集合と一致する (`readConsistent` より弱い。違う時刻の答えを合わせた赤が、本当に読みを裂くことを示すために置いた)。
- `answeredOnlyHeld`: シャードは、T の時点で全部を持っていない claim に答えない。
- `noWriteBelowRead`: 答えた読みの時刻以下の時刻で、同じ piece への書き込みが確定しない。
- `boundedRetries`: 1 つの読みが断られる回数は、上限 (`RETRY_MAX`) 以下である。断る手に、回数での歯止めは付けていない。
- `readNotStuck`: 進行中の読みは行き止まりにいない。出している claim は、答えられるか、断られるか、いつでも打てる手 (切られた piece の pull とその到着、X の phase 2) を待っている。
- `singleOwner`、`noLostWrite`、`intentNotLost`: M18 と同じ。

終わること。`boundedRetries` と `readNotStuck` は、安全性の形で書いた。P が断るたびに、Worker の知らなかった cut が 1 つ以上ある。C が断るたびに、sure でない piece が P へ移るか、T が上がる。piece は有限で、cut は取り消されないので、断られる回数には上限がある。これに加えて、活性そのものを `m19_live` で確かめた。`readTerminates` は、「Worker があきらめなければ、始めた読みはいつか揃う」である。仮定する公平性は、(a) シャードは、出ている claim に、答えられるなら答え、断るなら断る (弱い公平性)、(b) 切られた piece の pull は届くまでやり直され (弱い公平性)、応答は失われ続けない (強い公平性)、(c) X の phase 2 はいつか届く (弱い公平性)、の 3 つである。新しい piece を切る手には、公平性を置いていない。つまり、移動が途中で止まっても、進み続けても、読みは揃う。どちらの検査も、piece が有限であることに頼っている。

決めた設計は、次の条件の上に立つ。1 つ外すと反例が出る。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| P は、claim をいまの表で確かめる (`MAP_CURRENT`) | `m19_red_stale_map` | P が piece 2 を手放し、Worker の読み (T = 3) を断って表を返す。Worker は P に piece 1 と piece 3 を聞き直す。その後で piece 3 が m = 2 で移り、C が piece 3 に時刻 3 で書く。P は、claim が自分の表から作られたものなので、いまの表を見ずに、控えの行で piece 3 を答える。m より後で T 以下の書き込みが抜ける |
| T を上げたら、それまでの答えを捨てる (`SAME_T`) | `m19_red_mixed_t` | P が piece 1 を T = 1 で答える。その後、P が piece 1 に時刻 2 で、piece 2 に時刻 3 で書き、piece 2 が m = 4 で移る。C が断り、Worker は T を 4 に上げるが、piece 1 の古い答えを残す。合わせた答えは、piece 2 の時刻 3 の行を含み、piece 1 の時刻 2 の行を含まない。どの時刻の状態とも一致しない |
| 分け直した claim は、断られた claim をちょうど覆う (`SPLIT_EXACT`) | `m19_red_gap` | P が piece 2 を手放し、表を返す。Worker は、区間の終わりの piece を C の claim に入れない (終わりを含まない区間として扱う)。P の答えだけで揃ったことになり、piece 2 の行がどこからも返らない。どのシャードも、持っていない claim には答えていない |
| Worker は、P の表 (sure) を読みの間覚えている (`KEEP_MAP`) | `m19_red_forget_map` | P が piece 2 を切り、応答が飛んでいる。C は「届いていない」と断り、Worker は piece 2 を P に聞く。P は「手放した」と断り、Worker は C に聞く。応答が届くまで繰り返す。破れるのは回数の上限 (`boundedRetries`) だけである。応答が届けば読みは揃い、答えも正しい |
| C は、sure でない piece が届いていなければ、待たずに断って表を返す (`C_REFUSES`) | `m19_live_red_child_waits` | M18 までの子の規則 (claim の全部が届くまで待つ) に戻す。piece 2 だけが届き、piece 3 は P にあって切られていない。版 1 の Worker が、C に piece 2 と piece 3 を聞く。C は、piece 3 が移ってくるまで、答えも断りもしない。移動が止まれば、読みは終わらない (`readTerminates` と `readNotStuck`)。答えは間違えない |
| piece は時刻 m を運び、子は時計を m まで進める (`CARRY_CLOCK`) | `m19_red_piece_without_clock` | P が、分け直した読みで、まだ切っていない piece 3 を T = 2 で答える。piece 3 が移り、C の時計は進まない。C が piece 3 への書き込みを時刻 1 で受理する |

持ち主が挙げた 3 つの赤との対応は、「読みの T より古い表で答える」が `m19_red_stale_map`、「違う T の答えを合わせる」が `m19_red_mixed_t`、「区間の間に抜けがある」が `m19_red_gap` である。

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 深さ | 結果 |
|---|---|---|---|---|---|
| `m19_green` | `resplitSafe` | piece 3 つ (2 つが別々に移る)、取引 X (piece 1 と piece 2)、blind write 1 件 (piece 3)、読み 1 回、最初の claim は範囲表の版 0 か版 1、T 0..3 | 2,427,648 (生成 946 万) | 21 | No violation |
| `m19_green_clock` | `resplitSafe` | 同上で T 0..2、答えた読みの時刻を覚え、読みの後の書き込みまで調べる | 2,063,856 (生成 794 万) | 22 | No violation |
| `m19_green_any` | `resplitSafe` | 最初の claim の分け方は任意、取引 X なし、blind write 2 件 (piece 2 と piece 3)、tick 1、T 0..2 | 149,216 (生成 71 万) | 19 | No violation |
| `m19_green_any_x` | `resplitSafe` | 最初の claim の分け方は任意、取引 X は移る piece 2 つ (piece 2 と piece 3)、blind write なし、T 0..2 | 566,498 (生成 240 万) | 19 | No violation |
| `m19_live` | `readTerminates` (時相) | 取引 X (piece 1 と piece 2)、blind write なし、Worker は読みをあきらめない、T 0..1 | 164,017 (生成 56 万) | 19 | No violation |
| `m19_live_red_child_waits` | `readTerminates` (時相) / `readNotStuck` | 同上で取引 X なし、条件を 1 つ外す | 反例 | 反例は 4 状態の後で足踏み / 4 状態 | 反例 |
| `m19_red_stale_map` | `readConsistent` / `answeredOnlyHeld` | 条件を 1 つ外す。取引 X なし、blind write 1 件、T 0..3 | 反例 | 反例は 11 / 8 状態 | 反例 |
| `m19_red_mixed_t` | `readAtSomeT` | 同上で blind write 3 件 | 反例 | 反例は 11 状態 | 反例 |
| `m19_red_gap` | `readConsistent` | 同上で blind write 1 件 | 反例 | 反例は 6 状態 | 反例 |
| `m19_red_forget_map` | `boundedRetries` | 同上 | 反例 | 反例は 8 状態 | 反例 |
| `m19_red_piece_without_clock` | `noWriteBelowRead` | 同上で T 0..2、答えた読みの時刻を覚える | 反例 | 反例は 8 状態 | 反例 |

`noWriteBelowRead` を確かめているのは `m19_green_clock` だけである。読みの時刻を覚えないインスタンスでは、この不変条件は破れようがない。状態数は、8 worker、heap 2.5 GB で測った (`TLC_CONFIG` で渡す。quint は TLC を `-Xmx8G` で起動し、`JAVA_TOOL_OPTIONS` では下がらない)。ほかの検査と同時に走らせて、green は 1 本 30 秒から 2 分半、活性の検査は約 1 分である。

調べる状態を減らすために、2 つを省いた。揃った読みからは、捨てる手だけを打つ。読みが 1 回終わった後の世界は、読みの時刻を覚えるインスタンスでだけ調べる。読みに関する不変条件はその先で破れようがなく、残りの 3 つは M18 が調べている。

TLC には大きすぎる定数は、ランダム探索で補った。`m19_green_wide` は、piece 4 つ (3 つが別々に移る)、blind write 3 件、移る piece 2 つに書く取引 X、読みの時刻を覚える、最初の claim は任意、読み 2 回、tick 2、T 0..6 である。`quint run --main=m19_green_wide --invariant=resplitSafe --max-steps=40 --max-samples=300000` で 30 万本の経路 (各 40 手) を調べ、違反はなかった (約 3 分)。断られる回数の上限は 4 (移る piece の数 + 1) にしてある。これは抜き取りで、全探索ではない。同じ定数で、上の表の 6 つの条件を 1 つずつ外すと、6 つとも 30 秒以内に反例が出た (1 回だけ確かめた。外したインスタンスはファイルに残していない)。`check.sh` には含めない。

witness は 6 つである。`witnessResplitWhileMoving` は、移動の途中のテナントの読みが、分け直した後で、P の答え (残る piece と、まだ切っていない piece) と C の答え (届いた piece) で揃う。`witnessResplitTwice` は、読みの間に piece が移り、P に 2 度断られてから揃う。`witnessDoneWhilePieceFlying` は、P が piece を T で答えた後でその piece が切られ、応答が飛んでいる間に、C の答えで揃う。`witnessRestartedThenDone` は、T を上げて聞き直してから揃う。`witnessXSeenOnBoth` は、分け直した読みが、P の答えと C の答えの両方に X の行を見る。`witnessRetryMaxReached` は、断られる回数が上限に届く (`m19_green` と `m19_green_any`)。

モデルが実装に求めること。段 2 の受け入れの条件として使える形で書く。

- 断る応答が、そのグループの piece の表を運ぶ。親は `NotOwner` に、手放した piece の区間と m (`__moved` の行) を載せる。子は、受け取り中の範囲の shard key の span を断る応答に、届いた piece の区間と m (`__arrived` の行) を載せる。隣り合う区間はまとめてよい。Worker が使うのは、区間と、その中の m の最大だけである。
- shard key の span の claim は、subslot の範囲に加えて、位置の区間 `(after, upTo]` の並びを運ぶ。区間ごとに、親が手放したと言ったかどうか (sure) を付ける。
- 親は、fence した範囲でも、まだ切っていない区間の読みに答える。いまの実装と設計の文書は、fence した範囲の要求を全部断る。答えるときに時計を T まで進めるので (いまの読みと同じ)、その後に切る piece の m は T より大きい。書き込みと prepare は、今までどおり断る (M20 が頼っている)。
- 親は、claim の区間に、手放した piece が 1 つでも重なれば断る。確かめる相手は、答えを読むのと同じ同期区間の、いまの `__moved` である。要求が名乗る表の版や、前に返した表では判断しない。
- 子は、claim の区間の全部が、届いた piece で覆われ、T がどの m よりも小さくないときだけ答える。覆われていない部分が sure の区間だけなら、その piece を pull して待つ。sure でない区間が覆われていなければ、pull せずに、表を付けて断る。
- 答える行は、claim の区間で絞る。設計の文書の「絞らずに断る」は、この経路では成り立たない (親は、手放した piece の行を ack まで持っている)。絞り込みは走査の条件になるので、移動の途中のテナントの文は、行を集める経路 (部分集約、Top-N、基準経路) で実行する。
- Worker は、1 つの文の読みを、1 つの時刻 T で揃える。表の m が T より大きければ、T をその m 以上に上げ、それまでに集めた答えを全部捨てて聞き直す。取引の中の文は、T を自由には上げられない。read-time refresh (M1b) で上げられなければ、今と同じ `ReadTooOld` (やり直せる誤り) になる。
- 分け直した claim は、断られた claim をちょうど覆い、重ならない。区間は `(after, upTo]` で、境目には表の値をそのまま使う。シャードは抜けを見つけられないので、守るのは Worker である。検査は 2 つ要る。分け直す関数の性質の試験 (乱択の表と claim で、分け直した区間が重ならず、和が元の claim に等しい。境目の行を含む) と、移動の途中の文を SQLite と突き合わせる試験 (`replay` に分割を足したもの) である。
- Worker は、親の表 (sure) を、文が終わるまで覚える。
- 断られた回数の上限は、固定の回数 (いまの 12 回) と分ける。親が断るたびに移動が 1 piece 以上進んでいるので、長い文は、その間に切られた piece の数だけ断られ得る。モデルの上限は、移る piece が 2 つで 3 回である (最初の claim が範囲表のとおりでも、任意でも同じで、3 回に届く経路がある)。移る piece が 3 つのランダム探索では、4 回を超えなかった。移る piece の数 + 1 と読める。親に断られるのは、移る piece 1 つにつき 1 回までである (断られるたびに、その piece が sure になって C の claim へ移り、戻らない)。

モデルにないもの。

- 取引の検証。commit のとき、読んだ範囲を T から確かめ直す。分け直した claim で読んだ取引は、検証も同じ claim で行うことになり、読みと確定の間に piece が移ると、検証が断られる。そのときの手順 (中止してやり直すか、検証も分け直すか) は決めていない。書き込みは blind write だけを扱う (M5b、M18 と同じ)。M23 は、グループ 1 つの移動で、検証を今の持ち主へ送り直し、子が親の記録で窓を埋める規則を確かめた。piece ごとの検証の分け直しは、M23 にもない。
- 書き込みを伴うテナントの文。条件つきの UPDATE と DELETE は、読みを分け直して集め、主キーで書けば、この読みの上に乗る。UNIQUE の値を書く文は、M20 の条件 (子はグループが揃うまで受けない) に当たり、移動の間は通らない。
- piece の境目を pull のときに決めること (M18 の「モデルにないもの」と同じ)。
- 表の大きさ。1 GB のテナントを 1 MB の piece で運ぶと、表は約 1,000 行になる。応答に載せる量の上限と、まとめ方は扱っていない。
- 子が、sure の piece を待ちきれずに期限で断る場合 (`Migrating`)。同じ claim の聞き直しになる。
- 2 つ目のグループと、テナントを名指ししない全表の読み。表はグループごとなので、全表の読みでは、応答に載る表が大きくなる。
- 子の再分割と、3 つ目のシャード。表の宛先がさらに手放していれば、同じ規則を繰り返すはずだが、確かめていない。
- 2 回以上の読みと、同時に進む 2 つの読み。TLC の全探索は読み 1 回だけである。前の読みが残すもの (進んだ時計、X の push) の後で始まる読みは、ランダム探索 (読み 2 回) だけが調べている。全探索のインスタンスの tick は、0 回か、0 から 1 への 1 回である。
- T を上げる先は、表の m の最大だけである (許されるいちばん小さい時刻)。

### M20 `m20_unique_piecewise.qnt` — グループを piece に分けて運ぶ間も、確定した取引は UNIQUE を守って適用できる (不変条件 2)

2026-11-14 に書いた。実装より先に書いたモデルで、対応する実装はまだない。shard key を含む UNIQUE は、各シャードの SQLite の index が守る (M16)。これは、1 つの shard key の行が 1 つのシャードにあることに頼っている。piece 単位の移動 (`docs/design-subslots.md` の段 2) では、fence の前に置かれた intent が、piece と一緒に別々の時点に運ばれ、別々に適用される。設計の文書は、確定した取引がこれで適用できなくなる形を見つけ、規則を 1 つ足した。その規則を、実装の前に確かめた。

モデルは、M16 を 2 つのシャードに広げたものである。グループ 1 つ、行 3 つ (行 1 は piece 1、行 2 と行 3 は piece 2)、値は不在と 2 種類 (設計の文書の例を固定する run だけ 3 種類)、取引 2 つ。取引は 1 行か 2 行に値を書く。書き込みはどれも UNIQUE の値に触れる (触れない書き込みは、このモデルに関係がない)。prepare は M16 の 2 つの状態で確かめ、確かめる相手は、受けたシャードの表である。親の表は、切った piece の行を ack まで控えとして持つ。piece は、切る (最初の pull に答えて m を決める)、届く、ack の順に進む。intent は行と一緒に動く (M18 の `intentNotLost`)。適用は、そのシャードがいま持っている、その取引の intent を、まとめて 1 度に行う。

`uniqueSafe` は次の 2 つである。

- `committedApplies`: 確定した取引の適用も、piece の受け取りも、シャードの UNIQUE の index に断られない。
- `uniqueVisible`: 見える状態 (行の持ち主の値に、確定して未適用の intent を重ねたもの) に、同じ値の行が 2 つない。

決めた設計は、次の 3 つを合わせる。3 つが揃うと、最初の piece を切ってからグループが子で揃うまで、そのグループの UNIQUE の値は変わらない。1 つ外すと反例が出る。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 親は、グループの最初の piece を切る前に、そのグループの intent を決着させる。確定していれば、グループの全体を持っているうちに、取引の分をまとめて適用する。未決着なら切らない (`SETTLE = 1`) | `m20_red_piecewise` (設計の文書の例の run は `m20_red_piecewise_note`) | 設計の文書の例。r1 = 'a' (piece 1)、r2 = 'b' (piece 2)。X が r2 を 'c' に、r1 を 'b' に変える intent を置く。piece 1 が届き、X が確定し、子が r1 の intent を適用する (子の r1 は 'b')。piece 2 が古い行 r2 = 'b' を運んで届き、子の index が挿入を断る。親の側の形もある。piece 2 を先に渡すと、親は控えの r2 = 'b' を持ったまま r1 を 'b' にしようとする。どちらも、見える状態は UNIQUE を守っている (`uniqueVisible` は破れない)。破れるのは適用である |
| fence の後、親は新しい intent を受けない (`PARENT_STOPS`) | `m20_red_late_intent` | piece 1 (r1 = 1) が子へ移り、親が控えを消す。親が、r2 を 1 にする書き込みを受ける。親の表にはもう r1 がないので、衝突しない。確定すると、r1 と r2 がどちらも 1 になる |
| 子は、グループが揃うまで、UNIQUE の値を書く文を受けない (`CHILD_CHECK = 0`) | `m20_red_child_early` | piece 1 (r1 = 1) だけが子に届いている。子が、手元の行だけで確かめて、r1 を 2 にする書き込みを受ける。r2 = 2 は親にある。piece 2 が届くと、子の index が挿入を断る |

決着させる範囲。設計の文書の規則は、最初の piece を切る前に、グループの intent を全部決着させる。`m20_green_per_piece` は、これを「切る piece の中の intent だけ」に弱める (piece を切るたびに確かめる)。これでも破れない。どちらの規則でも、UNIQUE の値に触れる intent は piece と一緒に運ばれず、取引の分は親でまとめて適用されるからである。弱い規則は、遠い piece に長い取引の intent があっても、手前の piece を切れる。ただし、piece を切るたびに確かめることになり、適用で行の大きさが変わるので、区間を決める前に決着させることになる。下の段落の理由もあって、段 2 には設計の文書の規則 (グループの全部) を勧める。

子がグループの揃う前に受ける場合。3 つ目の条件は、大きなテナントが移る間、UNIQUE の値を書く文 (UNIQUE のある表への 1 行の INSERT を含む) を `migrating:` で失敗させる。これは、持ち主の判断 3 (主キーを名指ししない文の失敗を認めない) とぶつかる。主キーを名指しした INSERT も止まるので、判断 3 が挙げた範囲より広い。`m20_green_child_reads_parent` は、子が、手元の行と、まだ届いていない piece の親の行を合わせて確かめる形 (`CHILD_CHECK = 2`) を調べた。グループの全部を決着させる規則 (`SETTLE = 1`) の下では、破れない。最初の piece を切った後、親に残る行は変わらないからである。切る piece の中だけを決着させる規則では破れる (`m20_red_child_reads_parent_per_piece`。親に残る piece の未決着の intent を、子の確かめが見ない)。ただし、このインスタンスは、親の行を読むことと prepare の間に何も入らないものとして表している。実装では、親の行を読むのは M19 の分け直した読みで、取引の span として確定のときに検証することになる。その手順はモデルにない。この形を採るかどうかは、持ち主の判断である。

| インスタンス | invariant | 定数 | 到達状態数 (distinct) | 深さ | 結果 |
|---|---|---|---|---|---|
| `m20_green` | `uniqueSafe` | 行 3 つ (piece 2 つ)、値 2 種類と不在、取引 2 つ (1 行か 2 行を書く)、最初の値は任意、グループの全部を決着させてから切る | 121,282 (生成 931 万) | 14 | No violation |
| `m20_green_per_piece` | `uniqueSafe` | 同上で、切る piece の中の intent だけを決着させる | 136,096 (生成 935 万) | 14 | No violation |
| `m20_green_child_reads_parent` | `uniqueSafe` | `m20_green` で、子が、揃う前でも、親に残る行と合わせて確かめて受ける | 154,666 (生成 1,988 万) | 14 | No violation |
| `m20_red_piecewise` | `committedApplies` | 条件を 1 つ外す (決着させずに切る) | 反例 | 反例は 6 状態 | 反例 |
| `m20_red_piecewise` | `uniqueVisible` | 同上 | 571,054 (生成 2,301 万) | 15 | No violation (見える状態は破れない) |
| `m20_red_late_intent` | `uniqueVisible` / `committedApplies` | 条件を 1 つ外す (fence の後も、親が intent を受ける) | 反例 | 反例は 7 / 10 状態 | 反例 |
| `m20_red_child_early` | `uniqueVisible` / `committedApplies` | 条件を 1 つ外す (子が、揃う前に、手元の行だけで確かめて受ける) | 反例 | 反例は 6 / 9 状態 | 反例 |
| `m20_red_child_reads_parent_per_piece` | `uniqueVisible` | `m20_green_child_reads_parent` で、切る piece の中の intent だけを決着させる | 反例 | 反例は 8 状態 | 反例 |

状態数は、8 worker、heap 2.5 GB で測った。green は 1 本 1 分から 1 分半である。`check.sh` の M19 と M20 の節は、合わせて 49 本で、この設定で約 20 分かかった (ほかの検査と同時に走らせた値)。`m20_red_piecewise_note` は、設計の文書の例 (値が 3 種類) を、子の側と親の側の 2 本の run に固定したもので、TLC では調べない。

witness は 4 つである。`witnessCrossAppliedThenMoved` は、2 つの piece にまたがる取引が親でまとめて適用され、その後でグループが 2 つの piece で子へ移る。`witnessFirstCutWaited` は、fence の後も未決着だった取引が決着するのを待ってから、最初の piece が切られ、グループが子へ移る。`witnessChildWrote` は、グループが揃った後で、子が UNIQUE の値を書く取引を受けて適用する。`witnessChildWroteEarly` (`m20_green_child_reads_parent`) は、片方の piece だけが届いている間に、子が受けて適用する。

モデルが実装に求めること。段 2 の受け入れの条件として使える形で書く。

- 親は、グループの最初の piece を切る pull の中で、そのグループに、UNIQUE の値に触れる intent (UNIQUE のある表への挿入と削除、UNIQUE の列を変える更新) が残っていないことを確かめる。残っていれば、anchor に尋ねて決着させる。確定していれば、その取引がこのシャードに置いた分を、1 つの同期区間でまとめて適用する。中止なら消す。未決着なら、m を決めずに、pull を待たせる。確かめることと、m を決めて記録することは、同じ同期区間で行う。
- fence の後、親は、その範囲の書き込みと prepare を受けない (いまの実装のまま)。M19 のために、親が fence した範囲の読みに答えるようにしても、書き込みは受けない。
- 子は、グループの piece が揃うまで、そのグループの UNIQUE の値を書く文と prepare を受けない (pull して待つか、`Migrating` を返す)。主キーを名指しした、UNIQUE の値に触れない書き込みは、届いた piece について通る。
- 親は、切った piece の行 (控え) を、ack まで変えない。phase 2 は、切っていない piece の分だけを適用する。
- `receive` の挿入が UNIQUE に断られたら、握りつぶさずに失敗させる。上の 3 つが守られていれば、起きない。
- 欠陥のスイッチを 1 つ足す (決着させずに切る)。`m20_red_piecewise_note` の 2 本の run (子の側と親の側) を、実コードで再生する。`replay` の表は `UNIQUE (tenant_id, code)` を持つので、1 通で運べる大きさの上限を小さくした分割で、この形に届く。

モデルにないもの。

- 待たされた pull の活性。取引が決着しない間、最初の piece は切れない。決着は 2PC の期限 (presumed abort) に頼る。待った後で切れる経路があることだけを確かめた (`witnessFirstCutWaited`)。
- slot を subslot で割る移動 (段 4)。モデルは、グループの全部が移る場合 (段 2 の、slot の全体の移動) である。subslot で割ると、親にグループの一部が残り、親は残る行への書き込みを受け続ける。これは 2 つ目の条件を外した形で、`m20_red_late_intent` が、そのままでは破れることを示している (親は、控えを消した後、子へ移った行の値を知らない)。段 4 では、最初の piece を切った時点から、そのグループの UNIQUE の値の書き込みを、分かれた slot の経路 (同じ値の行を持ち主の全部から読む 2PC) に乗せるか、移動が終わるまで断ることになる。どちらも確かめていない。
- piece の境目を pull のときに決めること。モデルの行の位置は 3 つで、どの piece に入るかは決まっている。行のない位置への INSERT は、その位置に値を書くこととして入っているが、子がその位置を含む piece を pull してから挿入する手順 (設計の文書の `at`) は扱わない。
- 時刻。見える状態は、確定の順に重ねたものとして表す (M16 と同じ)。
- シャードをまたぐ UNIQUE の index (`__gidx_*`) と、既存の行への `CREATE UNIQUE INDEX` (分かれたテナントの突き合わせ。設計の文書の判断 5)。
- 移動が終わった後も分かれたままのテナント (subslot で割った slot)。そこでの UNIQUE の値の書き込みは、設計の文書の「同じ値の行を持ち主の全部から読む 2PC」で、M1 の検証に頼る。
- 適用の中の順序。SQLite は UNIQUE を行ごとに確かめるので、値の入れ替えは、消してから入れる順でしか適用できない。モデルの適用は、M16 と同じく、終わった状態だけを見る。


### M21 `m21_catalog_epoch.qnt` — Meta の版と排他を、1 本の epoch の列と 2 相の遷移にまとめる

2026-11-14 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-catalog-epoch.md](../docs/design-catalog-epoch.md) にある。
2026-11-15 に設計の段 1 (Meta の `__epoch` の列と、`src/catalog.ts` の畳み込み) が入った。
2026-11-16 に段 3 (DDL の 2 相化) と段 4 (移動を move-start と move-end の記録で進め、子が進める) が入り、Meta は遷移の条件 (開くのは 1 つ、終わり方は 1 つ、全シャードの ok、表定義の遷移と移動の排他) を列から確かめる。M12、M14、M15 は M21 が置き換えた。
遷移の条件は `src/catalog.ts` の `refusal()` に書き、このモデルの乱択の実行と突き合わせている (`test/catalog-m21.test.ts`) が、Meta が条件として使うのは段 3 と段 4 からである。

いまの Meta は、5 つの版と排他を別々に持っている。
DDL の版と事後の取り消し、シャードをまたぐ UNIQUE の index を作る間の書き込み禁止 (M12)、DROP の前の書き込み禁止 (M14)、分割と DDL の枠 (M15)、範囲表の版である。
モデルは、これを追記だけの列 1 本に置き換える。
記録は `prepare`、`commit`、`abort` (表定義の遷移) と `start`、`end` (範囲の移動) の 5 種類で、シャードは列を先頭から順に適用する。
要求は、Worker のスナップショットの epoch と、その中で表定義が最後に変わった epoch の 2 つを運ぶ。
シャードは後者が自分のものと等しいことを確かめ、所有は自分のスナップショットで引く。

場面は 4 つの操作で、定数で選ぶ: `BUILD` (シャードをまたぐ UNIQUE の index を作る)、`CHECK` (行で失敗し得る DDL)、`DROP`、`SPLIT` (行 1 の区間を P から C へ移す)。
行は 2 個 (行 1 はシャード P、行 2 はシャード Q) で、取引は 1 行の値を書き換える (計画、受け付け、確定の 3 段)。
時刻はモデルの本体にない。
公開の時刻と DROP の前の確かめが比べる時刻は、M12 と M14 から写した小さなモデル (`m21_clock_*`、`m21_guard_*`) で確かめる。

不変条件は、M11 から M15 のものを写したものと、この設計で新しく要るものである。

| 不変条件 | 元 |
|---|---|
| `indexMatches`、`noWriteWhileFenced`、`notRelied` | M12 (M11 の `indexComplete`、`noDangling`、`uniqueSafe` を含む) |
| `oneExit` | M12 と M14 |
| `noLostAfterReturn`、`noResurrect` | M11 の `noLostWrite` と `noResurrect` |
| `guardHolds` | M14 の `noLostWrite` |
| `pinned` | M13 の `pinned` |
| `servable` | M15 の `servable` と、未解決の問題 17 |
| `moveKeepsWrites`、`readConsistent`、`sameShape` | M5b の `noLostWrite` と `readConsistent`、不変条件 4 の「運ぶ行の形」 |
| `commitApplies` | 新しい。記録した `commit` は、どのシャードでも適用できる (事後の取り消しの代わり) |
| `noServeBelowAck` | 新しい。シャードは、自分が ok と答えた `prepare` より古い表定義の計画を受けない |
| `pinnedSurvives` | 新しい。表定義が同じで、自分が持ち主である要求を、epoch が古いという理由で断らない |

`epochSafe` は、これらすべての論理積である。
`epochSafeCommitOnly` は `noServeBelowAck` を除いたもので、表定義の epoch を `commit` だけで進める別の案 (設計の文書の持ち主の判断 6) を確かめる。

設計の条件は定数で、赤はそれを 1 つずつ外す。
2026-11-14 に、TLC (heap 2.5 GB、4 workers) で全部を流した。
green、red、witness の 72 個と、`run` の試験 38 個が、期待どおりだった (緑は違反なし、赤と witness は違反あり)。
`HEAVY=1` のときだけ流す 3 個 (`m21_green_split_build`。移動と index の作成の組み合わせ) は、流していない。

| 種類 | インスタンス | invariant | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m21_green_build` | `epochSafe` | 250,067 | 行のある表に、シャードをまたぐ UNIQUE の index を作る。取引 2 件が、どの epoch のスナップショットでも計画する |
| green | `m21_green_check` | `epochSafe` | 196,451 | 行で失敗し得る DDL。各シャードが、書き込みを止めた表で試してから確定する (事後の取り消しの代わり) |
| green | `m21_green_ddl2` | `epochSafe` | 426,927 | 同時に出された 2 つの DDL。表定義の遷移は 1 つずつ開く |
| green | `m21_green_drop` | `epochSafe` | 543,298 | 取引が読んだ表の DROP。copy の後の書き込みがあれば取り消す |
| green | `m21_green_split` | `epochSafe` | 169,545 | 移動と DDL。分割を進める側は、start の後ならいつ止まってもよい |
| green | `m21_green_split_txns` | `epochSafe` | 75,003 | 移動の前後のスナップショットの取引 2 件。動かない行の取引は、分割の記録を適用したシャードでも通る |
| green | `m21_check_no_reject` | `commitApplies` | 664,285 | 外しても破れない: CHECK の場面では、版の確認がなくても、記録された commit を適用できる (この不変条件に限る。版の確認を外してよい、ではない) |
| green | `m21_alt_commit_only_build` | `epochSafeCommitOnly` | 333,772 | 別の案: 表定義の epoch を commit だけで進める (prepare と abort では進めない)。noServeBelowAck を除いて成り立つ |
| green | `m21_alt_commit_only_check` | `epochSafeCommitOnly` | 264,349 |  |
| red | `m21_red_online` | `indexMatches` | 212,818 | 2026-11 までの設計 (作りながら書く)。他人の項目を消す (m12_red_online) |
| red | `m21_red_online` | `notRelied` | 278 |  |
| red | `m21_red_no_fence` | `indexMatches` | 168,356 | 書き込みを止めない (m12_red_no_lock、m11_impl_backfill) |
| red | `m21_red_visible` | `notRelied` | 252 | 作っている最中の index を計画が使う (m12_red_visible) |
| red | `m21_red_no_drain` | `noWriteWhileFenced` | 8,234 | intent を持ったまま表定義の記録を適用する (m12_red_no_drain、m11_impl_inflight) |
| red | `m21_red_stale` | `indexMatches` | 188,279 | 古い表定義の計画を断らない (m12_red_stale、m11_red_no_reject) |
| red | `m21_red_stale` | `noServeBelowAck` | 43,667 |  |
| red | `m21_red_two_exits` | `oneExit` | 56,791 | 取り消された後に commit が通る (m12_red_two_exits) |
| red | `m21_red_two_exits` | `indexMatches` | 60,892 |  |
| red | `m21_red_repin` | `indexMatches` | 492,673 | 取引が、計画し直さずに新しい表定義の epoch を名乗る (m12_red_repin、m13_red_repin) |
| red | `m21_red_repin` | `pinned` | 69,598 |  |
| red | `m21_red_scan_early` | `indexMatches` | 79,429 | prepare を適用する前のシャードの行を読んで埋める (m12_red_scan_early) |
| red | `m21_red_scan_early` | `noServeBelowAck` | 3,004 |  |
| red | `m21_red_no_recheck` | `indexMatches` | 461,592 | 待ちの後で版を確かめ直さない (m11_impl_wait)。ok と答えた prepare より古い計画を受ける |
| red | `m21_red_no_recheck` | `noServeBelowAck` | 127,918 |  |
| red | `m21_red_early_commit` | `indexMatches` | 332 | 全シャードの ok を待たずに commit を記録する (m11_red_early_public) |
| red | `m21_red_trial_no_fence` | `commitApplies` | 185,767 | 試適用の間、書き込みを止めない |
| red | `m21_red_trial_missing_ack` | `commitApplies` | 5,637 | 全シャードの ok を待たずに commit を記録する |
| red | `m21_red_trial_early` | `commitApplies` | 191,856 | prepare を適用する前のシャードが、試適用に ok と答える |
| red | `m21_red_trial_no_drain` | `commitApplies` | 200,311 | intent を持ったまま prepare を適用する |
| red | `m21_red_drop_no_fence` | `guardHolds` | 66,933 | 確かめるが、書き込みを止めない (m14_red_no_lock) |
| red | `m21_red_drop_no_check` | `guardHolds` | 39,310 | 書き込みは止めるが、確かめない (m14_red_no_check) |
| red | `m21_red_drop_check_early` | `guardHolds` | 31,178 | prepare を適用する前に確かめる (m14_red_check_early) |
| red | `m21_red_drop_no_drain` | `guardHolds` | 59,721 | intent を決着させずに適用する (m14_red_no_drain) |
| red | `m21_red_drop_no_drain` | `noResurrect` | 48,460 | 同上。DROP を適用したシャードに、書き込みが適用される (m11_impl_drop) |
| red | `m21_red_drop_untied` | `guardHolds` | 79,082 | 期限切れで禁止が解けた後に、DROP の commit が通る (m14_red_untied) |
| red | `m21_red_drop_missing_ack` | `noLostAfterReturn` | 1,112 | 全シャードが prepare を適用する前に、DDL が完了を返す (m11_red_no_sync) |
| red | `m21_red_two_open` | `commitApplies` | 115,667 | 表定義の遷移を 2 つ開く: index を作っている間に、同じ表の DROP が確定する |
| red | `m21_red_ddl_during_move` | `servable` | 626 | 移動が開いている間に、表定義の遷移を開く (m15_red_no_slot) |
| red | `m21_red_move_during_ddl` | `servable` | 2,780 | 表定義の遷移が開いている間に、移動を開く (m15_red_no_based_on の後継) |
| red | `m21_red_end_early` | `servable` | 2,952 | 子が受け取り終える前に end を記録する (m15_red_early_release) |
| red | `m21_red_pull_unfenced` | `moveKeepsWrites` | 1,154 | pull が start の epoch を運ばない: 親が、fence の前に行を渡す |
| red | `m21_red_pull_unfenced` | `readConsistent` | 1,483 |  |
| red | `m21_red_pull_unfenced` | `sameShape` | 2,763 |  |
| red | `m21_red_fence_first` | `servable` | 63 | いまの実装: 親の fence が、範囲表の切り替えより先の別の手である (未解決の問題 17) |
| red | `m21_red_owner_unchecked` | `moveKeepsWrites` | 1,635 | シャードが、所有を自分のスナップショットで引かない |
| red | `m21_red_owner_unchecked` | `readConsistent` | 2,927 |  |
| red | `m21_red_strict_epoch` | `pinnedSurvives` | 143 | シャードが、epoch が等しいことを求める: 分割が、動いていない行の取引を巻き込む |
| witness | `m21_green_build` | `witnessPublicThenWrite` | 248,455 |  |
| witness | `m21_green_build` | `witnessAbortedOnDuplicate` | 6,281 |  |
| witness | `m21_green_build` | `witnessRefusedByFence` | 4,341 |  |
| witness | `m21_green_build` | `witnessLiftedAfterStall` | 98,032 | 進める側が止まった後、Meta が取り消し、その後の書き込みが通る |
| witness | `m21_green_check` | `witnessTrialRejectedThenWrite` | 88,010 | 試適用が通らずに取り消され、その後の書き込みが通る (逆操作の文なしで) |
| witness | `m21_green_check` | `witnessCheckCommittedThenWrite` | 175,638 |  |
| witness | `m21_green_ddl2` | `witnessBothCommitted` | 294,508 |  |
| witness | `m21_green_ddl2` | `witnessBuildAfterRejectedCheck` | 195,024 |  |
| witness | `m21_green_drop` | `witnessDroppedAfterWrites` | 472,040 |  |
| witness | `m21_green_drop` | `witnessGuardRefused` | 131,604 |  |
| witness | `m21_green_split` | `witnessServedWhileDriverDead` | 4,859 | 進める側が止まっていても、子への書き込みが通る (end の前) |
| witness | `m21_green_split` | `witnessEndedDriverDead` | 2,900 |  |
| witness | `m21_green_split` | `witnessDdlAfterMove` | 129,917 |  |
| witness | `m21_green_split` | `witnessMoveAfterDdl` | 30,819 |  |
| witness | `m21_green_split` | `witnessParentAnswersUncut` | 206 | 親が、start を適用した後で、まだ渡していない行の読みに答える (M19) |
| witness | `m21_green_split_txns` | `witnessPinnedSurvives` | 533 | 分割より前のスナップショットの取引が、分割の記録を適用したシャードで通る |
| witness | `m21_alt_commit_only_check` | `witnessOldPlanAfterAbort` | 53,064 | 別の案で、prepare より前の計画が、取り消しの後で、計画し直さずに通る |
| green | `m21_green_split_build` | `epochSafe` | (HEAVY=1 のときだけ) | 行を埋める処理は、移動が閉じた後なら子の行を読む |
| witness | `m21_green_split_build` | `witnessBuildAfterMove` | (HEAVY=1 のときだけ) | 移動が閉じた後で index が公開され、項目は子が持つ行を指す |
| witness | `m21_green_split_build` | `witnessMoveAfterBuild` | (HEAVY=1 のときだけ) | index が公開された後で行が動き、子への書き込みが index を保守する |
| green | `m21_clock_green` | `commitIsAPoint` | 1,788 |  |
| red | `m21_clock_red_no_clock` | `commitIsAPoint` | 1,162 | commit が時刻を運ばない (m12_clock_red_no_clock) |
| red | `m21_clock_red_skip_empty` | `commitIsAPoint` | 1,085 | 行のないシャードを読まない (m12_clock_red_skip_empty) |
| witness | `m21_clock_green` | `witnessAwareOnSlowShard` | 1,103 |  |
| green | `m21_guard_green` | `guardSafe` | 92,634 |  |
| red | `m21_guard_red_commit_ts` | `noLostWrite` | 34,104 | copy の確定の時刻と比べる (m14_red_commit_ts) |
| witness | `m21_guard_green` | `witnessDroppedAfterWrites` | 16,246 |  |
| witness | `m21_guard_green` | `witnessRefusedByCheck` | 6,712 |  |

確かめていないこと。

- 移動の中身。行は 1 つで、1 手で運ばれる。応答の喪失、piece、claim の分け直しは、M5b、M18、M19 が扱う。
- 取引の中の DDL の順序 (M13)、2PC の取引 (M11)。M21 の取引は 1 シャードである。
- 同じ名前の表の作り直し (DROP の後の CREATE)。
- 活性。禁止が必ず解けることは、時相の性質としては確かめていない。進める側が止まった後で禁止が解ける経路があること (`witnessLiftedAfterStall`) だけを確かめた。
- 2 つ以上の移動と、移動どうしの条件。

実装が入った時点で、M12、M14、M15 は M21 が置き換える。
M11 と M13 は残す。

### M22 `m22_unique_keys.qnt` — 主キー以外の UNIQUE を、キーの行 1 種類にまとめる (不変条件 2 と 7)

2026-11-14 に書いた。
実装より先に書いたモデルで、対応する実装はまだない。
設計は [docs/design-unique-keys.md](../docs/design-unique-keys.md) にある。

いまの UNIQUE は 2 通りである。
shard key を含む UNIQUE はシャードの SQLite の UNIQUE index が守り、ほかの取引の未確定の値は、intent を全部試しに適用して確かめる (M16)。
shard key を含まない UNIQUE は、index の表 `__gidx_<index>` (値を主キーにした 1 行) を、同じ取引で書く。
前者は、グループを piece ごとに運ぶと、確定した取引が適用できなくなる。
M20 の緑は規則を 3 つ足したが、その 1 つ (子はグループが揃うまで UNIQUE の値を書く文を受けない) は、大きなテナントが動く間、UNIQUE のある表への 1 行の INSERT まで `migrating:` で失敗させる。
持ち主の決定 (大きなテナントの移動の間に文を失敗させない) とぶつかる。

設計は、どの UNIQUE も `__gidx` と同じ形の **キーの行** で守る。
キーの行は (制約, 値の正規形) を主キーにした 1 行で、その値を持つ行の主キー (holder) を持つ。
値を書く取引は、行と一緒にキーの行を書く。値を取るキーの行は「ない」から holder へ、手放すキーの行は holder から「ない」へ。
キーの行も行なので、置き場所、piece、持ち主の確かめ、intent、ロック、2PC は、行と同じ規則に乗る。
shard key の列を BINARY で含む UNIQUE のキーの行は、テナントの slot のブロックに置き、テナントが分かれていなければ行と同じシャードにある。
シャードの物理の index は一意でない。
M20 の 3 つの規則はない。

モデルの舞台は M20 と同じである。
親 P、子 C、グループ 1 つ、行 2 つ (行 1 は piece 1、行 2 は piece 2)、値は 0 (行がないか NULL) と 1、2。
値ごとにキーの位置が 1 つあり、それを覆う piece は最初に任意に選ぶ (行と同じ piece のことも、違う piece のこともある)。
キーの行が「ない」ときも位置はあり、その位置を覆う piece が届けば、子は「ない」と言える (1 行の INSERT は、この形で確かめる)。
移動は 2 通りで、定数で選ぶ。グループの全部が piece ごとに子へ移る形 (`MOVE_ALL`、design-subslots.md の段 2) と、piece 1 が親に残り、親が piece 1 の位置の書き込みを受け続ける形 (テナントを割る、段 4) である。
後者でキーの位置が全部 piece 2 にあれば、行 1 から見て、シャードをまたぐ UNIQUE (キーの行が別のシャードにあり、行と別に動く) と同じ形になる。
取引は 2 つで、1 行か 2 行の値を書く。
計画 (`plan`) が、そのときの見える状態から行の古い値を読み、キーの行の変更を作る。
シャードは、自分がいま持つ位置の部分を確かめて intent を置く。部分は、シャードごとに別の手で、別の時点に置かれる (行は子、キーの行は親、のように 2 つのシャードに分かれる)。
確かめは、行もキーの行も同じで、ほかの取引の intent がないこと (ロック) と、値が計画の読んだものと同じことである。
全部の部分の intent が置かれたら、anchor が確定できる。中止はいつでもできる。
intent は、その位置の piece と一緒に動き、適用は、そのシャードがいま持つ intent をまとめて行う。
piece は、切る、届く、ack の順に進み、決着させてから切る規則はない。
時刻 (T、m、`write after T`) はモデルにない。計画の読んだ値と同じかどうかの確かめが、検証の代わりである。

不変条件は 4 つで、`uniqueSafe` はその論理積である。

- `committedApplies`: 確定した取引の適用も、piece の受け取りも失敗しない。物理の index は一意でないので、失敗するのは、キーの行の intent が確かめたときと違う値に当たる場合と、届いたキーの行が子の同じキーの行とぶつかる場合である。物理の index を一意にしたインスタンスでは、シャードの物理の表に同じ値の行ができる場合も含む。
- `uniqueVisible`: 見える状態 (位置の持ち主の値に、確定して未適用の intent を重ねたもの) の行の値に、同じ値の行が 2 つない。キーの行からではなく、行の値から計算する。
- `keysExact`: 見える状態のキーの行は、行の値のちょうど逆の写像である。値 v を持つ行が r だけであることと、キーの行 v の holder が r であることが同じである。
- `noMigratingRefusal`: UNIQUE の値を書く取引を、移動の途中だという理由で断らない。受け入れの条件で、M20 の規則を入れたインスタンスだけが破る。

活性 `writeTerminates`: 計画した取引は、Worker が中止しなくても、いつか確定か中止になる。
仮定する公平性は、シャードが確かめられる部分を確かめること (prepare)、子が部分の位置を覆う piece を pull し、親がそれを切ること (`demandCut`)、切った piece が届くこと、全部の intent が置かれたら anchor が確定することで、どれも弱い公平性である。
要らない piece を切る手と中止には、公平性を置いていない。移動が途中で止まっても、取引は終わる。
取引 1 つのインスタンスで確かめた。

決めた設計は、次の条件の上に立つ。1 つ外すと反例が出る。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| キーの部分は、キーの位置の持ち主が確かめる (`KEY_OWNER`) | `m22_red_key_at_row` | テナントを割る移動。r2 = 2 とキー 2 が子へ移り、親の控えが消える。親に残る r1 を 2 にする取引を、親が手元のキーの行 (もうない) で確かめて通す。シャードの中の UNIQUE index と同じ考え方である |
| 子は、キーの位置を覆う piece が届くまで、そのキーを確かめない (`PULL_KEY`) | `m22_red_key_unarrived` | 行 1 の位置だけが子に届いている。r2 = 1 とキー 1 は親にある。子が、行 1 を 1 にする INSERT のキー 1 を「ない」と見て通す |
| キーの行の intent は、ほかの取引の同じキーの部分を断る (`KEY_LOCK`) | `m22_red_no_key_lock` | 2 つの取引が、どちらも確定した状態だけを見て、別の行に同じ値を書く (M16 の `m16_red_body_only` の形) |
| キーの持ち主は、確定したキーの行を確かめる (`KEY_BODY`) | `m22_red_no_key_body` | r1 = 1 が確定している。r2 を 1 にする取引が、intent のないキー 1 を通す |
| キーの行は、行と同じ 2PC の参加者である (`KEY_IN_TXN`) | `m22_red_key_after_commit` | 2 つの取引が、行の部分だけで確定し、どちらも値 1 を持つ。キーの行は確定の後に書かれ、2 つ目は断られるが、もう確定している (`committedApplies` も破れる) |
| 値を手放す行は、古い値のキーの行も消す (`RELEASE_OLD`) | `m22_red_keep_old_key` | r1 を 1 から 2 にする。キー 1 の行が r1 を指したまま残る。後で、誰も持っていない値 1 の INSERT が断られる |
| キーの行の intent は、キーの位置の piece と一緒に動く (`KEY_INTENT_MOVES`) | `m22_red_key_intent_with_row` | キー 1 の位置は piece 2。行 1 とキー 1 に intent を置いた取引の、キー 1 の intent が行 1 と一緒に子へ行く。子が、持っていないキー 1 の行を書き、後から届いたキー 1 の行とぶつかる |
| シャードの物理の index は一意でない (`PHYS_UNIQUE` が true なら一意) | `m22_red_physical_unique` | M20 の `m20_red_piecewise` の形。値を入れ替える取引の piece 1 の分を子が適用した後で、piece 2 が古い r2 を運ぶ。子の物理の表に同じ値の行が一時的に 2 つでき、一意の index が挿入を断る。親の側の形 (piece 2 を先に渡し、控えを持ったまま r1 を適用する) もある。見える状態は UNIQUE を守っている |
| 子は、部分の位置を覆う piece だけを待つ (`CHILD_GROUP = 0`) | `m22_red_group_refuse`、`m22_live_red_group_wait` | M20 の規則。グループが揃うまで UNIQUE の値を書く取引を断ると、1 行の INSERT が `migrating` で失敗する。断らずに待つと、要らない piece が切られない限り、取引が終わらない |

外しても破れない条件が 2 つある。
決着させてから切る規則 (M20 の `SETTLE`) は、どの緑にもない。
親が fence の後も、まだ切っていない piece の位置の prepare を受けても (`PARENT_UNTIL_CUT`、M20 の `PARENT_STOPS` を外す)、`uniqueSafe` は破れない (`m22_green_parent_until_cut`)。
親が書き込みを止めるのは、時刻 m の規則 (M5b、M18) のためで、UNIQUE はこれに頼らない。

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m22_green` | `uniqueSafe` | グループの全部が piece 2 つで移る、取引 2 つ、キーの位置の piece は任意、最初の値は任意 | 4,307,108 | No violation |
| `m22_green_split` | `uniqueSafe` | テナントを割る移動 (piece 1 は親に残る)、ほかは同じ | 1,211,580 | No violation |
| `m22_green_parent_until_cut` | `uniqueSafe` | `m22_green` で、親が fence の後も、切っていない piece の位置の prepare を受ける | 5,738,668 | No violation |
| `m22_green3_one` | `uniqueSafe` | piece 3 つ (piece 3 にはキーの位置だけが入り得る)、取引 1 つ、witness の印を持つ | 583,305 | No violation |
| `m22_live` / `m22_live_split` | `writeTerminates` (時相) | 取引 1 つ、グループの全部が移る / テナントを割る | 44,536 / 12,348 | No violation |
| `m22_red_key_at_row` | `uniqueVisible` | 条件を 1 つ外す (テナントを割る移動) | 反例 (214,703 で) | 反例 |
| `m22_red_key_unarrived` | `uniqueVisible` | 同上 | 反例 (234,807 で) | 反例 |
| `m22_red_no_key_lock` | `uniqueVisible` | 同上 | 反例 (176,359 で) | 反例 |
| `m22_red_no_key_body` | `uniqueVisible` | 同上 | 反例 (8,264 で) | 反例 |
| `m22_red_key_after_commit` | `uniqueVisible` | 同上 | 反例 (8,573 で) | 反例 |
| `m22_red_keep_old_key` | `keysExact` | 同上 | 反例 (7,613 で) | 反例 |
| `m22_red_key_intent_with_row` | `keysExact` / `committedApplies` | 同上 | 反例 (356,580 / 397,019 で) | 反例 |
| `m22_red_physical_unique` | `committedApplies` | 同上 | 反例 (202,840 で) | 反例 |
| `m22_red_physical_unique` | `uniqueVisible` | 同上 (`HEAVY=1` のときだけ) | 4,424,404 | No violation (見える状態は破れない) |
| `m22_red_group_refuse` | `noMigratingRefusal` | M20 の規則で断る | 反例 (76,728 で) | 反例 |
| `m22_live_red_group_wait` | `writeTerminates` (時相) | M20 の規則で待つ、取引 1 つ | 反例 (21,605 で) | 反例 |
| `m22_green3_split` | `uniqueSafe` | piece 3 つ (piece 1 は親に残る)、取引 2 つ (`HEAVY=1` のときだけ。約 10 分) | 14,325,879 | No violation |
| `m22_green3` | `uniqueSafe` | piece 3 つ、グループの全部が移る、取引 2 つ (`HEAVY=1` のときだけ) | (流していない) | |

赤の到達状態数は、TLC が反例を見つけるまでに数えた数で、worker の並びで流すたびに少し変わる。
状態数は、4 workers、heap 2.5 GB で測った。ほかの TLC と同時に走らせて、緑は 1 本 1 分から 4 分、赤と witness は 1 本 15 秒から 40 秒である。
`check.sh` の M22 の節 (`HEAVY=1` の 3 本を除く 37 本) を、check.sh の関数のまま流して、全部が期待どおりで、13 分だった (2026-11-14)。

witness は 7 つで、印を持つ同じ設定 (`m22_track`、`m22_track_split`、`m22_green3_one`) で調べる。
安全性の緑は、状態を減らすために印を持たない (`m22_track` と同じ定数で印を持つ版の `uniqueSafe` は、6,905,168 状態で違反なし。piece の数を定数にする前のファイルで、1 度だけ流した。`check.sh` には入れていない)。
7 つとも到達した (TLC が 9 万から 76 万状態で見つけた)。

| witness | インスタンス | 内容 |
|---|---|---|
| `witnessWriteDuringMoveSamePiece` | `m22_track` | 移動の途中 (グループの piece の一部がまだ親にある) に、子が、行と同じ piece のキーを取る部分を受け、その取引が確定して適用される |
| `witnessWriteDuringMoveOtherPiece` | `m22_green3_one` | 同じく、キーの位置が行と違う piece にある。子は、キーの位置を覆う piece を pull してから確かめる。piece 3 はまだ親にある |
| `witnessKeyMovedThenChecked` | `m22_track` | キーの行が holder を持ったまま piece と一緒に子へ移り、子が、それを見て、同じ値を取る部分を断る |
| `witnessPiecewiseApply` | `m22_track` | 確定した取引の intent が、2 度以上に分けて適用される |
| `witnessSwapAcrossPieces` | `m22_track` | 値を 2 つの行の間で動かす取引 (入れ替えを含む) が、fence の後に、piece ごとに分けて適用される (M20 の反例の形が、ここでは通る) |
| `witnessCrossShardConflict` | `m22_track_split` | 行とキーの行が別のシャードにあり、キーの持ち主が、ほかの行の持つ値だとして断る |
| `witnessTwoShardCommit` | `m22_track_split` | 行は親、キーの行は子の 2PC で確定し、両方で適用される |

決定的な run は、`m22_track` に 5 本 (入れ替え、行と同じ piece のキーの INSERT、まだ切っていない piece のキーの INSERT、移動の途中の衝突、未確定の intent との衝突)、`m22_track_split` に 2 本 (M20 の `m20_red_late_intent` の形が断られること、2 つのシャードの 2PC)、`m22_green3_one` に 1 本、各赤に反例の run がある。

モデルが実装に求めること。

- キーの行の変更は、行の変更と同じ取引の、同じ参加者の集まりに入る。キーの行の持ち主が別のシャードなら、2PC の参加者である。
- prepare と 1 シャードの確定は、キーの行に、行と同じ確かめ (ほかの取引の intent がないこと、確定した値が取引の読んだものと同じこと) をする。未確定の値は、キーの表の主キーの一致で見つかる。試適用は要らない。
- 値を手放す行の古いキーの行を消す。UPDATE で値を変える、DELETE、部分 index の条件から外れる、の 3 つである。
- キーの行は、その位置の持ち主が確かめる。値を持つ行のシャードが、範囲の外のキーを手元のキーの表で確かめてはならない。
- 子は、キーの位置を覆う piece が届くまで、そのキーを確かめない。届いていなければ、その位置の piece を pull する。グループの全体は待たない。
- pull と ack は、キーの表の intent を、キーの表の位置で選ぶ (行の intent と同じ規則)。
- シャードの物理の index は一意でない。

モデルにないもの。

- 時刻。キーの行の確かめは、計画の読んだ値と同じかどうかで表した。読んだ時刻より後の変更 (`write after T`)、piece の m、範囲の床は、M5b、M18、M19 のままである。
- 文の意味。シャードの行ごとの衝突の確かめ、`NeedsReference`、基準経路の SQLite が決める衝突の処理は、SQLite との差分の検査が受け持つ (設計の文書の段 0 の (c))。モデルの取引は、1 つの値を 2 つの行に書かない。
- キーの正規形と照合順序。照合順序のキーの検査が受け持つ (設計の文書の段 0 の (a))。
- 1 つの値に、キーの位置が 1 つであること。モデルは、値ごとにキーの位置を 1 つ置いた。実装でこれが成り立つのは、正規形が SQLite の等しさの類ごとに 1 つで、token をその正規形から作るときだけである。同居の制約の token はテナントの shard key からも作るので、shard key の列を BINARY で比べる制約に限って同居にする (`UNIQUE (tenant COLLATE NOCASE, code)` は同居にしない)。
- テナントの読み。キーの確かめは点の読みなので、claim は要らない。M19 が扱う。
- index の作成。M21 の `BUILD` の場面が、値ごとに 1 項目の index (キーの行の形) を、2 つのシャードの行から作る。
- Worker の行き先の選び方。モデルでは、どのシャードも、自分がいま持つ位置の部分を受けられる。古い範囲表の Worker の要求も、これに含まれる。
- 取引の再試行、wound-wait、悲観のロックの待ち。断られた部分は、取引を中止する。
- 2PC の中身 (M1、M9)。確定は 1 手で、全部の部分の intent が置かれた後だけである。
- 行 3 つ、値 3 つ、取引 3 つ。piece 3 つで取引 2 つのインスタンスは `HEAVY=1` のときだけ流す。

### M23 `m23_refresh_across_move.qnt` — 範囲の移動をまたぐ取引の read refresh と、子での確定 (未解決の問題 37)

2026-11-15 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) にある。

約束 (`docs/sql-language.md` の「取引」) は、取引が途中の範囲の移動をまたいで続くことである。
動いた行への文は新しい持ち主へ行き、動いた範囲を移動の時刻より前の T で読む文は、それまでの読みが今も成り立てば T を進め、成り立たなければ競合になる。
今のコードは、親が渡した区間の確かめを `NotOwner` で断り、子が床より小さい T の確かめを `ReadTooOld` で断るので、移動をまたいだ取引は失敗する (`test/transaction-across-split.test.ts`)。
親の記録だけで確かめると、子が受け取った後に確定した書き込みを見落とす。
M5b、M18、M19 は、読みと blind write だけを扱い、読みと書き込みの両方をする取引の検証をモデルにしていなかった。

舞台は、親 P、子 C、行 2 つである。
行 K1 は P に残り、行 K2 のグループが P から C へ移る。
移動は M5b の green の手順を M21 の形にまとめたもので、`start` (Meta の epoch が 0 から 1 になり、親の fence と子の受け取りと範囲表の切り替えが 1 手で起きる)、`pull` (親が m を決め、行と intent を応答に載せる)、`recv` (子が受け取り、時計を m まで進める)、`finish` (親が床を発行して子へ渡す) の 4 手である。
シャードの記録 (`log`) は、そのシャードが確定した書き込みだけで、変更の確かめはこれを見る。
子は、受け取った行を記録に残さない (実装の `receive` と同じ)。
書き手は、K2 に書く autocommit の書き込み W 1 回と、K2 に書く 2PC の取引 Y 1 件である。
Y が start の前に P で prepare すると、intent が pull に乗り、anchor が決める c が m 以下のまま、子で適用されることがある。
取引 X は、全表 (K1 と K2) を読み、形によって全表をもう 1 回読み、K2 を書いて確定する。
読みの宛先は Worker の範囲表で決まり、親は渡した K2 を `NotOwner` で断り (断る応答が範囲表を運ぶ)、子は到着の m か床より小さい T を `ReadTooOld` で断る。
Worker は、それで T を進める refresh を始める。
`OTHER` は、ほかのシャードの `ReadTooOld` による、任意の to への refresh で、範囲表の古い Worker の refresh を表す。
悲観の書き込みは、持ち主が発行する F の最新を読み、T を進めない。
確定は、K2 の持ち主が P なら 1 シャードの確定、C なら C で prepare してから P を anchor にする 2PC である。

確かめ (refresh と確定の検証) の設計は 2 つあり、定数 `DESIGN` で選ぶ。
設計 1 (推奨) では、Worker は今の範囲表の持ち主へ送り、親は渡したグループの Worker からの確かめを断り、子は自分の記録を from から見て、from が到着の m より前なら (from, m] を親の記録で埋める。
設計 2 では、Worker が読んだシャード (親) と今の持ち主 (子) の両方へ送り、親は要求の epoch が移動を知っているときだけ答え、子はグループが届いてから自分の記録で答え、確定では Worker が親を K2 の検証に入れる。
設計 0 は、この設計を入れない実装で、`PIN_ROUTING` なら今の実装 (取引は範囲表を取り直さない)、そうでなければ範囲表だけを取り直す実装である。
どちらの設計でも、確かめに答えたシャードは時計を to まで進め、c の決まっていない intent を to より上へ push する。

選択肢の定数が 2 つある。
`FENCE_REFUSES` は、親が fence (`start`) の後、まだ渡していない K2 の読みと確かめも断る形で、今のコードの親である。
定数を外した形は M19 の親で、渡していない piece に答える。
この設計を段 2 の直後に入れると、親はまだ前者なので、両方を確かめた。
`BOUNDED` は、refresh の確かめが (from, to] の変更だけを見る案である (今の `changedSince` は to より後も数える)。
この案では、移動による `ReadTooOld` の refresh が通らなければ取引は失敗し、ほかの refresh が通らなくても、後の refresh を止めない。
推奨は、設計 1 に、今のコードの親 (`FENCE_REFUSES`) と `BOUNDED` を合わせた形で、`m23_green_rec`、`m23_green_rec_pess`、`m23_live_rec` が確かめる。

`m23Safe` は次の 5 つである。

- `serializable`: 確定した X の読みは、確定の点 (読むだけなら T、書くなら c の直前) の値と一致する。同じ行を 2 回読んで違う値を見た X は確定しない。
- `readConsistent`: シャードが答えた読みは、その時刻の真の値と一致する。
- `placementIndependent`: X が失敗するのは、読んだ行に、読んだ後の別の取引の確定があったとき、または X が書く取引で、読んだ行に別の取引の intent があったときだけである。どちらも、移動がなくても失敗し得る場合である (規則 4)。
- `boundedRefusals`: X が移動を理由に断られるのは 1 回までである。
- `parentFrozen`: 親の K2 の記録は、pull の後は変わらない。設計 1 で、子が親に尋ねる手を、子が答える手と同じ 1 手にしてある理由である。

`answersSafe` は `serializable` と `readConsistent` で、今の実装が、断るだけで答えを誤らないことを確かめる。
`readOnlyBelowStart` は、読むだけの X が失敗するのは、refresh の窓 (読んだ時刻, to] に、読んだ行の別の取引の確定があったときだけである、という性質である。移動による refresh の to は、子が答えられるいちばん古い時刻 (到着の m か床) なので、範囲の床の規則の下では、この確定は避けられない。`BOUNDED` の案を比べるのに使う。
時相の性質 `refreshTerminates` は、始めた refresh がいつか終わること (通るか、競合で終わる) である。
公平性は、確かめの手 (親と子の答えと断り)、`pull`、`recv`、Y の phase 2 に、弱い公平性を置いた。

設計の条件は定数で、赤はそれを 1 つずつ外す。
赤のインスタンスは、`m23_red_no_push` (読むだけの取引の形) と活性のほかは、`m23_green` (設計 2 は `m23_alt_green`) と、外した条件のほかは同じ定数である。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 設計 1: 親は、渡したグループの Worker からの確かめを断る (`OWNER_REFUSES`) | `m23_red_parent_alone` | X が P で全表を T = 0 で読む。K2 が C へ移り、C が W を c = 2 で確定する。範囲表の古い X が、ほかのシャードの `ReadTooOld` で T を 3 へ進める。確かめは K1 も K2 も P へ行き、P は自分の記録に変更がないので通す。X は K2 を C で読み直して W を見る |
| 設計 1: 子は、from が到着の m より前なら、親の記録で埋める (`PEER`、`PEER_PREPARE`) | `m23_red_no_peer` | X が読んだ後、fence の前に、P が W を確定する。移動の後、子の記録は空なので、子は確かめを通す |
| 同上、確定の検証だけ (`PEER_PREPARE`) | `m23_red_prepare_alone` | X が移動の前に P で K2 を読んで書く (書き込みは Worker に溜まる)。P が W を確定する。移動の後、P は確定を断り、X は範囲表を直して C で prepare する。C は自分の記録だけで通し、W が失われる |
| 子は、自分の記録を from から見る。床からではない (`CHILD_FROM` = 0) | `m23_red_child_from_floor` | 子が受け取った後、範囲の移動を終える前に、W を c = 2 で確定する。床は 3。子は (3, ∞) だけを見る |
| 同上。到着の m からでもない | `m23_red_child_from_arrival` | Y が P で prepare し、intent が pull に乗る (m = 2)。anchor が c = 2 を決め、子で適用する。子は (2, ∞) だけを見る。親の記録に Y はない |
| 確かめに答えたシャードは、時計を to まで進める (`BUMP`) | `m23_red_no_bump` | 子が、to = 4 の確かめに答えるが、時計は 1 のままである。W が c = 2 で確定し、X は T = 4 で W を見る (M1b の `m1b_red_ra` の子の側) |
| 確かめは、c の決まっていない intent を push する (`PUSH`) | `m23_red_no_push` | 読むだけの X。Y の intent (c は未定) が pull で子に移る。子の確かめは intent に当たって失敗し、X は動いた範囲を読めずに失敗する。移動がなければ、X は T = 0 のまま確定していた (`placementIndependent`) |
| 設計 2: Worker は、読んだシャードと今の持ち主の両方へ送る (`ASK_BOTH`) | `m23_alt_red_parent_alone` | `m23_red_parent_alone` と同じ形で、X は範囲表を直しているが、確かめを P だけへ送る。P は、epoch が移動を知っているので答える |
| 設計 2: 親は、要求の epoch が移動を知らなければ断る (`EPOCH_CHECK`) | `m23_alt_red_no_epoch` | 範囲表の古い X の確かめに、P が自分の記録で答える |
| 設計 2: 子は、グループが届いてから答える (`WAIT_ARRIVAL`) | `m23_alt_red_unarrived` | Y の intent が pull の応答に乗って飛んでいる間に、子は「記録も intent もない」と答える。届いた後に、親は「intent はもうない」と答える。誰も push しないので、anchor が c を to 以下に決める |
| 設計 2: 確定で、Worker は親を K2 の検証に入れる (`PARENT_VALIDATES`) | `m23_alt_red_prepare_alone` | `m23_red_prepare_alone` と同じ形 |
| 設計 2: 子は from から見る | `m23_alt_red_child_from_floor` | `m23_red_child_from_floor` と同じ形 |
| 設計 1: 子は、到着より前からの窓を、自分で親に尋ねる。Worker を前の持ち主へ回さない (`PINGPONG`) | `m23_live_red_pingpong` | 子が「前の持ち主へ」と断り、親が「渡した」と断る。`boundedRefusals` と `refreshTerminates` が破れる (答えは誤らない) |

上限のない確かめ (今の `changedSince`) では、移動の後、範囲の移動を終えた後の時刻で、別の接続が動いた行を確定すると、読むだけの X は、床までの refresh が通らずに失敗する (`m23_green_ro` で `readOnlyBelowStart` が破れる)。
`BOUNDED` の案では、どの形でも `m23Safe` は破れず、読むだけの X で `readOnlyBelowStart` が成り立つ。

今の実装は、2 つの形で、移動のほかに何もない経路で X を失敗させる (`placementIndependent` が破れる)。
2 つとも、親は fence の後に範囲の要求を全部断る (`FENCE_REFUSES`)。
`m23_impl_pinned` (取引は範囲表を取り直さない) では、X が K2 を読み直す文が `not owner` で失敗する。
`m23_impl` (範囲表だけ取り直す) では、確かめは読んだシャードへ行き、P は `NotOwner`、子は床で断る。
どちらも、`answersSafe` は破れない。
今の実装は、断るだけで、答えは誤らない。

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 深さ | 結果 |
|---|---|---|---|---|---|
| `m23_green` | `m23Safe` | 設計 1。全表を 2 回読み、K2 を楽観で書く。W 1 回、Y 1 件、OTHER (to は 5 まで)、tick 1 | 6,253,563 | 30 | No violation |
| `m23_green_ro` | `m23Safe` | 同上で、読むだけ | 4,690,083 | 30 | No violation |
| `m23_green_pess` | `m23Safe` | 同上で、全表を 1 回読み、K2 を悲観で書く | 2,996,564 | 27 | No violation |
| `m23_green_fenced` | `m23Safe` | `m23_green` で、親は fence の後に全部断る (`FENCE_REFUSES`) | 6,329,435 | 30 | No violation |
| `m23_green_bounded` | `m23Safe` | `m23_green` で、確かめの上限を to で切る (`BOUNDED`) | 10,499,956 | 30 | No violation |
| `m23_green_ro_bounded` | `m23Safe` / `readOnlyBelowStart` | `m23_green_ro` で `BOUNDED` | 7,792,045 | 29 | No violation |
| `m23_green_ro` | `readOnlyBelowStart` | 上限のない確かめ | 239,191 で反例 | 12 | 反例 (W が床より後の c で確定し、読むだけの X が失敗する) |
| `m23_green_rec` | `m23Safe` | 推奨の組み合わせ。`m23_green` で `FENCE_REFUSES` と `BOUNDED` | 10,642,708 | 30 | No violation |
| `m23_green_rec_pess` | `m23Safe` | 同上で、全表を 1 回読み、K2 を悲観で書く | 3,884,852 | 27 | No violation |
| `m23_live_rec` | `refreshTerminates` (時相) / `readOnlyBelowStart` | `m23_live` で `FENCE_REFUSES` と `BOUNDED` | 60,014 | 22 | No violation |
| `m23_alt_green` | `m23Safe` | 設計 2。`m23_green` と同じ形 | 8,066,377 | 33 | No violation |
| `m23_alt_green_ro` / `m23_alt_green_pess` | `m23Safe` | 設計 2。読むだけ / 悲観 | 5,968,248 / 3,534,389 | 32 / 29 | No violation |
| `m23_impl_pinned` | `answersSafe` | 設計 0、範囲表を取り直さない、`FENCE_REFUSES` | 3,936,872 | 25 | No violation |
| `m23_impl` | `answersSafe` | 設計 0、範囲表を取り直す、`FENCE_REFUSES` | 6,479,113 | 27 | No violation |
| `m23_live` | `refreshTerminates` (時相) | 設計 1。読むだけ、Y 1 件、W なし、tick なし、to は 3 まで | 56,791 | 22 | No violation |
| `m23_live_fenced` | `refreshTerminates` (時相) | 同上で `FENCE_REFUSES` | 57,973 | 22 | No violation |
| `m23_alt_live` | `refreshTerminates` (時相) | 設計 2。同上 | 74,720 | 25 | No violation |
| `m23_green_wide` | `m23Safe` | `m23_green` で tick 2、to は 6 まで (HEAVY) | 35,995,564 (7 分ほど) | 32 | No violation |
| `m23_red_parent_alone` | `serializable` | 条件を 1 つ外す | 2,306,724 で反例 | 17 | 反例 |
| `m23_red_child_from_floor` | `serializable` | 同上 | 737,304 で反例 | 15 | 反例 |
| `m23_red_child_from_arrival` | `serializable` | 同上 | 1,213,276 で反例 | 16 | 反例 |
| `m23_red_no_peer` | `serializable` | 同上 | 836,951 で反例 | 15 | 反例 |
| `m23_red_prepare_alone` | `serializable` | 同上 | 479,747 で反例 | 14 | 反例 |
| `m23_red_no_bump` | `serializable` | 同上 | 183,890 で反例 | 12 | 反例 |
| `m23_red_no_push` | `placementIndependent` | 同上 (読むだけ) | 136,393 で反例 | 12 | 反例 |
| `m23_impl_pinned` / `m23_impl` | `placementIndependent` | 今の実装 / 範囲表だけ取り直す | 530 / 14,116 で反例 | 6 / 9 | 反例 |
| `m23_live_red_pingpong` | `boundedRefusals` / `refreshTerminates` | 活性の赤 | 3,774 / 59,931 で反例 | 11 / 23 | 反例 |
| `m23_alt_red_parent_alone` | `serializable` | 設計 2 で条件を 1 つ外す | 2,012,678 で反例 | 16 | 反例 |
| `m23_alt_red_no_epoch` | `serializable` | 同上 | 2,277,576 で反例 | 17 | 反例 |
| `m23_alt_red_child_from_floor` | `serializable` | 同上 | 1,248,225 で反例 | 15 | 反例 |
| `m23_alt_red_unarrived` | `serializable` | 同上 | 5,341,752 で反例 | 19 | 反例 |
| `m23_alt_red_prepare_alone` | `serializable` | 同上 | 724,661 で反例 | 14 | 反例 |

状態数は、4 workers、heap 2.5 GB で、ほかの TLC の検査と同時に流して測った。
green は 1 本 1 分から 3 分、赤は 15 秒から 1 分である。
赤の状態数は、TLC が反例を見つけるまでに数えた数である。
2026-11-15 に、`check.sh` の M23 の節を `HEAVY=1` で流し、60 件 (TLC の検査 42 件と run の試験 18 件) がすべて期待どおりだった。その後で足した推奨の組み合わせの 5 件 (`m23_green_rec`、`m23_green_rec_pess` と、その `witnessBelowArrival`、`m23_live_rec` の 2 件) は、1 本ずつ流して期待どおりだった。節の全体は、ほかの TLC の検査と同時に流して、`HEAVY=1` で 45 分ほど、なしで 40 分ほどかかる。
2026-11-16 に、持ち主が設計 1 と確かめの上限を採ったので、設計 2 の 10 件と、上限のない今の親の 2 件 (`m23_green_fenced`、`m23_live_fenced`) を `HEAVY=1` にした (M23b の節を足して、検査の時間を抑えるため)。`HEAVY` なしの節を、ほかの TLC の検査と同時に流さずに流し、52 件がすべて期待どおりで、21 分かかった。

witness は 7 つ (9 本) で、どれも到達した。

| witness | インスタンス | 内容 | 到達状態数 |
|---|---|---|---|
| `witnessRefreshAcross` | `m23_green` | 移動の時刻をまたいで T を進めた refresh が通り、X が確定する | 1,161,558 |
| `witnessCommitAcross` | `m23_green` | 移動の前に K2 を P で読んだ X が、K2 を書いて、移動の後に子で確定する | 518,237 |
| `witnessReproduction` | `m23_green`、`m23_alt_green` | 再現の形。移動の前に P で全表を読み、移動の後に refresh で T を進めて読み直し (K2 は子で読む)、動いた行を子で書いて確定する。読んだ値はどれも変わらない | 1,817,438 / 3,018,135 |
| `witnessConflictBelowFloor` | `m23_green` | 子が到着の後、床の前に確定した W で、X が競合になる (Y なし) | 557,072 |
| `witnessBelowArrival` | `m23_green`、`m23_green_pess` | T が到着の m より小さいまま、X が子で確定する | 150,490 / 85,541 |
| `witnessRefusedThenCommitted` | `m23_green` | 親が範囲表の古い X の確かめを断り、X が範囲表を直して確定する | 1,434,884 |
| `witnessAborted` | `m23_green_ro` | 読むだけの X が、移動の後の読み直しで競合になる (設計の文書の、持ち主の判断 1) | 182,151 |

決定的な run は、`m23_green` に 2 本 (再現の 2 つの試験と同じ形)、`m23_green_pess`、`m23_green_fenced`、`m23_green_ro_bounded`、`m23_alt_green` に 1 本ずつ、設計 2 の `child_from_floor` と `prepare_alone` を除く各赤に反例の 1 本がある。

モデルが実装に求めること (設計の文書の「実装がすること」に、手順として書いた)。

- 取引は `schema` だけを確定まで名乗り、範囲表は `NotOwner` のたびに取り直す。読んだ範囲と溜めた書き込みは、今の範囲表で宛先を決め直して、refresh と確定に送る。
- 親は、渡した区間に触る Worker からの要求を、今と同じく `NotOwner` で断る。
- 子は、確かめの下限を span と書き込みごとの `since ?? T` で決め、自分の記録を下限から見て、下限が到着の m (行のなかったグループは床) より前なら、親に (下限, m] を尋ねて合わせる。親は、自分の記録だけで答える (渡したグループの intent は、子が見る)。T と床を比べて断ることはしない。グループが届いてから答え、時計を to まで進める。
- refresh の確かめは、c の決まっていない intent を to より上へ push し、c の決まった to 以下の intent は適用を待つ。
- (案) refresh の確かめは (from, to] の変更だけを見る。移動による `ReadTooOld` の refresh が通らなければ、取引は競合で失敗する。

モデルにないもの。

- 移し直し (P から C、C から D)。2026-11-16 に、M23b (下の節) で確かめた。
- piece と claim の分け直し (M19)、行を運ばなかったグループ (M5b の `finishRange`。子の窓の始まりは床になる)、応答の喪失と再送。
- シャードが列を遅れて適用すること (M21)。`start` は Meta と親と子で 1 手である。
- 2 つ以上の取引の確かめが同時に進むこと。X が書くのは K2 だけで、K1 に書く書き手はいない。
- 行ロックと待ち (M9)。悲観の書き込みは、F の最新を読むことだけを表した。
- 記録の切り詰め (`logLowWater`)。
- 移動のない refresh で、intent を push すること、上限を to で切ること、通らなかった refresh の後も refresh を続けること (M1b)。M23 は、移動をまたぐ refresh だけを確かめた。2026-11-16 に、前の 2 つを M1b で確かめた (M1b の節)。3 つ目は、移動のない refresh では今のまま (`wantsFresh` を落とす) とし、変えない。
- 設計 2 で、親が fence の後に全部断る形と、`BOUNDED` の案。

### M23b `m23b_refresh_two_moves.qnt` — 範囲がもう一度動く間も続く取引 (移し直し。未解決の問題 37 の続き)

2026-11-16 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「移し直し」と「受け取りの記録を残す期間」にある。

M23 は移動 1 回だけを扱った。
取引が最初の移動の前の読み取り時刻を持ったまま、範囲がもう一度動くと (S0 から S1、S1 から S2)、窓には 3 つのシャードの記録が要る。
M23b は、M23 の推奨の組み合わせ (設計 1、今のコードの親 `FENCE_REFUSES`、確かめの上限 `BOUNDED`、時計を進める、intent の push) を固定して、尋ねられたシャードが受け取りの記録をたどって尋ね続ける規則を確かめる。
新しい core にしたのは、M23 の core の状態の形を変えると、M23 の状態数を全部取り直すことになるからである。

舞台は、シャード S0、S1、S2 と行 2 つである。
行 K1 は S0 に残り、行 K2 のグループが S0 から S1 へ (移動 1)、S1 から S2 へ (移動 2) 移る。
`BACK` なら、移動 2 の行き先は S0 で、範囲は前の持ち主へ戻る。
移動の 4 手は M23 と同じで、移動 2 は移動 1 を終えた後でだけ始まる (受け取り中のシャードは fence しない。`fenceStep`)。
書き手は M23 と同じく、K2 に書く autocommit の書き込み W 1 回と、2PC の取引 Y 1 件で、Y の intent は移動のたびに pull に乗り、phase 2 は移動の記録をたどって、いまの持ち主に届く。
取引 X の形も M23 と同じで、Worker は `NotOwner` で断られるたびに Meta から範囲表を取り直す。

規則。
いまの持ち主は、自分の記録を lo から確かめ、自分のいちばん新しい受け取りの記録 (渡した側と到着の m) を見て、lo < m なら渡した側に (lo, m] を尋ねる。
尋ねられたシャードは、自分の記録を lo から (lo, up] で確かめ (up は尋ねた側の到着の m)、受け取りの記録のうち up より前に受け取ったいちばん新しいものを選んで、lo < その m なら、さらにその渡した側に尋ねる。
尋ねる手は 1 つずつ別の手 (`askStep`) にした。
いまの持ち主の答え (自分の記録の確かめ、時計を to まで進めること、intent の push) は、尋ね終わった後の 1 手である。

`m23bSafe` は、M23 の `serializable`、`readConsistent`、`placementIndependent`、`parentFrozen` (渡したシャードは、受け取り直すまで K2 の書き込みを適用しない) に、`boundedRefusals` (断られる回数は移動の数以下) と `boundedAsks` (1 回の確かめが前の持ち主に尋ねる回数は移動の数以下) を合わせたものである。
時相の性質は、`refreshTerminates` (始めた refresh はいつか終わる) と `asksEnd` (尋ね始めた確かめは、いつか尋ね終わる) である。
公平性は、確かめの手 (S0 の K1、各シャードの K2)、尋ねる手、2 回の移動の `pull` と `recv`、Y の phase 2 に、弱い公平性を置いた。
`check.sh` は、2 つを合わせた `chainLive` を確かめる。

書き手 W と Y を両方入れると、状態数が掛け算で増える (W だけで 85 万、Y だけで 577 万、両方では読むだけの形でも 2,867 万)。
`check.sh` の既定は、書き手を 1 つずつにしたインスタンス (`_w`、`_y`) で確かめ、両方を入れた形 (`m23b_green`、`m23b_green_ro`、`m23b_green_back`) は `HEAVY=1` にした。
赤は、W で破れるもの (`stop_first`、`forget`、`mid_alone`) は `m23b_green_w` と、Y で破れるもの (`mid_from_arrival`、`skip_push`) は `m23b_green_y` と、外した条件のほかは同じ定数である。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 尋ねられたシャードも尋ね続ける (`FOLLOW`) | `m23b_red_stop_first` | X が S0 で全表を T = 0 で読む。移動 1 の前に、W が S0 で K2 を c = 1 で確定する。2 回の移動の後、S2 は S1 に尋ねるが、S1 は S0 に尋ねない。X は S2 で W の値を読み、確定する |
| 受け取りの記録を、受け取りを終えた後も残す (`KEEP`) | `m23b_red_forget` | 同じ形。S1 は移動 2 を始める前に移動 1 を終えているので、尋ねられたときには S0 から受け取ったことを忘れている (今のコードのメモリの `this.incoming` だけを引く実装) |
| 同上、移動 1 回で | `m23b_red_forget_one` | 子が、受け取りを終えた後で、親に尋ねずに答える |
| 尋ねられたシャードも、自分の記録を lo から見る (`MID_FROM_ARRIVAL` = false) | `m23b_red_mid_from_arrival` | Y が S0 で prepare し、intent が移動 1 の pull に乗る。anchor が c = 1 (m1 = 2 より小さい) を決め、S1 で適用する。S1 は (2, 4] だけを見て、S0 の (0, 2] にも Y はない |
| 移動 2 で渡した S1 も、Worker からの確かめを断る (`MID_REFUSES`) | `m23b_red_mid_alone` | X は移動 1 と 2 の間に S1 で K2 を読み直す (範囲表は epoch 1)。移動 2 の後、S2 で W が確定する。範囲表の古い X の refresh に、S1 が自分の記録 (と S0) だけで答え、X は S2 で W の値を読む (M23 の `m23_red_parent_alone` を、2 回目の移動で) |
| いまの持ち主の確かめが、c の決まっていない intent を to より上へ push する (`SKIP_PUSH` = false) | `m23b_red_skip_push` | Y が移動の後に S2 で prepare する (pts 5)。ほかのシャードの ReadTooOld による refresh (to = 5) に、S2 が intent を push せずに答える。Y の anchor が c = 5 を決め、X は T = 5 で Y の値を読む。M23 の `PUSH` = false は「intent があれば失敗する」(安全で、置き場所による失敗) で、こちらは「見ずに通す」(安全でない) である。M1b の 2 シャードでは、この形は破れない (`m1b_no_push3`) |
| 受け取りの記録を時刻で選ぶ (`BY_TIME`) | `m23b_live_red_cycle` | 範囲が S0 から S1、S1 から S0 へ動く。S0 は S1 に (0, 3] を、S1 は S0 に (0, 1] を尋ね、S0 が窓の上端 1 より後に受け取った記録 (m2 = 3) をたどって、また S1 に尋ねる。`boundedAsks` と `asksEnd`、`refreshTerminates` が破れる (答えは誤らない) |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23b_green_w` | `m23bSafe` | 全表を 2 回読み、K2 を楽観で書く (再現の形)。書き手 W、OTHER (to は 5 まで)、tick なし | 848,611 | No violation |
| `m23b_green_y` | `m23bSafe` | 同上で、書き手 Y | 5,770,037 | No violation |
| `m23b_green_ro_w` / `m23b_green_ro_y` | `m23bSafe` と `readOnlyBelowStart` (`m23bSafeRO`) | 読むだけ。書き手 W / Y | 590,961 / 4,030,482 | No violation |
| `m23b_green_pess` | `m23bSafe` | 全表を 1 回読み、K2 を悲観で書く。書き手 W と Y | 11,371,684 | No violation |
| `m23b_green_back_y` | `m23bSafe` | 範囲が S0 へ戻る。読むだけ、書き手 Y | 3,625,419 | No violation |
| `m23b_live` | `chainLive` (時相) | 読むだけ、Y、W なし、to は 4 まで | 1,925,233 | No violation |
| `m23b_green_back` | `m23bSafe` | 範囲が S0 へ戻る。読むだけ、書き手 W と Y (HEAVY) | 23,598,512 | No violation |
| `m23b_green_ro` | `m23bSafeRO` | 読むだけ、書き手 W と Y (HEAVY) | 28,666,862 | No violation |
| `m23b_live_back` | `chainLive` (時相) | `m23b_live` で、範囲が S0 へ戻る (HEAVY) | 1,820,452 | No violation |
| `m23b_green` | `m23bSafe` | 全表を 2 回読み、K2 を楽観で書く。書き手 W と Y、to は 6 まで (HEAVY) | 90,774,382 (18 分。深さ 45) | No violation |
| `m23b_green_one` | `m23bSafe` | 移動 1 回 (M23 の推奨の組み合わせと同じ規則)。書き手 W と Y、tick 1 (HEAVY) | 17,524,677 | No violation |
| `m23b_red_stop_first` | `serializable` | 条件を 1 つ外す (`m23b_green_w` の定数) | 260,896 で反例 | 反例 |
| `m23b_red_forget` | `serializable` | 同上 | 47,383 で反例 | 反例 |
| `m23b_red_forget_one` | `serializable` | 移動 1 回で、受け取りを終えたら記録を忘れる | 404,461 で反例 | 反例 |
| `m23b_red_mid_from_arrival` | `serializable` | 条件を 1 つ外す (`m23b_green_y` の定数) | 2,395,489 で反例 | 反例 |
| `m23b_red_mid_alone` | `serializable` | 条件を 1 つ外す (`m23b_green_w` の定数) | 366,772 で反例 | 反例 |
| `m23b_red_skip_push` | `serializable` | 条件を 1 つ外す (`m23b_green_y` の定数) | 79,237 で反例 | 反例 |
| `m23b_live_red_cycle` | `boundedAsks` / `chainLive` (時相、HEAVY) | 範囲が S0 へ戻り、記録を時刻で選ばない | 86,897 / 1,828,701 で反例 | 反例 |

状態数は、4 workers、heap 2.5 GB で、ほかの TLC の検査と同時に流さずに測った。
赤の状態数は、TLC が反例を見つけるまでに数えた数である。
2026-11-16 に、`check.sh` の M23b の節を `HEAVY` なしで流し、26 件がすべて期待どおりで、13 分 (762 秒) かかった。その後で足した `m23b_red_skip_push` の 2 件 (TLC の赤と run) は、1 本ずつ流して期待どおりだった。

witness は 5 つで、どれも到達した。

| witness | インスタンス | 内容 | 到達状態数 |
|---|---|---|---|
| `witnessReproduction2` | `m23b_green_w` | 再現の形が 2 回の移動をまたぐ。移動 1 の前に S0 で全表を読み、2 回の移動の後に refresh で T を進めて読み直し (K2 は S2 で読む)、動いた行を S2 で書いて確定する。確かめは S1 と S0 に尋ね、読んだ値はどれも変わらない | 572,040 |
| `witnessOneHop` | `m23b_green_w` | 移動 1 と 2 の間に S1 で読んだ K2 の refresh が、移動 2 をまたいで、S1 だけに尋ねて通り、確定する | 420,320 |
| `witnessFoundAtS0` | `m23b_green_w` | 移動 1 の前に S0 で確定した W を、S2 から始まる尋ねる列が S0 で見つけ、X が競合になる | 67,471 |
| `witnessBelowArrival2` | `m23b_green_pess` | T が移動 1 の m より小さいまま、X が S2 で確定する (悲観の取引) | 1,213,644 |
| `witnessReadAcross2` | `m23b_green_back_y` | 範囲が S0 へ戻った後、2 回の移動をまたいで T を進めた refresh が通り、読むだけの X が確定する | 1,010,820 |

決定的な run は、`m23b_green` に 3 本 (再現の形、S0 での競合、移動の間に読んだ取引)、`m23b_green_pess` と `m23b_green_back` に 1 本ずつ、`m23b_red_forget_one` を除く各赤 (`m23b_live_red_cycle` を含む) に反例の 1 本がある。

モデルにないもの。

- 3 回以上の移動。尋ねる列は、移動の数だけで終わる (選ぶ記録の m は窓の上端より小さい) が、モデルは 2 回までである。
- 受け取りの記録を消す時期と、変更ログの切り詰め (`logLowWater`)。設計の文書の「受け取りの記録を残す期間」は、モデルの外の議論である。赤 `m23b_red_forget` は、消してはならない側だけを確かめる。
- 範囲が前の持ち主へ戻る形での、書く取引 (S0 で 1 シャードの確定になる)。`BACK` のインスタンスは読むだけである。
- M23 の「モデルにないもの」の全部 (piece、行のないグループ、応答の喪失、列の遅れた適用、2 つ以上の取引の確かめ、行ロック)。
- 移動 2 が移動 1 を終える前に始まること。モデルでは前提として置いた (今のコードの `fenceStep` が断る)。

### M23c `m23c_old_reads_across_move.qnt` — 移動の前の読み取り時刻の読みに、前の持ち主の記録で答える (古い読み。未解決の問題 37 の続き)

2026-11-16 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「古い読み」にある。

M23 と M23b の規則では、子は、到着の m か床より小さい T の読みを `ReadTooOld` で断り、Worker が refresh で T を進める。
窓 (T, m か床] に、読んだ行の別の接続の確定があると、読むだけの取引も競合で失敗する (案 A' の残る失敗)。
持ち主の基準 (2026-11-16。ORM から使って SQLite と同じに振る舞う。分割だけが起こす失敗は許さない) では、これは許されない。
M23c は、その読みに T のまま答える規則を確かめる。
新しい core にしたのは、M23b と同じく、M23b の状態の形を変えると、M23b の状態数を全部取り直すことになるからである。

舞台、書き手、取引 X、確かめ (refresh と確定の検証) は M23b と同じで、確かめは M23b の緑の条件に固定した (尋ね続ける、受け取りの記録を時刻で選ぶ、尋ねられた側も lo から見る、移動 2 で渡した S1 も断る、intent を push する)。
足したものは 3 つである。

- 古い読み。持ち主は、閾値 (グループの到着の m。運ばれなかったグループは範囲の床) より小さい T の K2 の読みを、受け取りの記録の渡した側に、窓の上端 up = 受け持ち始めた時刻で尋ねる。尋ねられた側は、自分の受け取りの記録を時刻で選んで、同じ規則で前へたどる。答えは、列の終わりのシャードの行 (土台) と、各シャードの記録の T 以下の版を合わせた中で、いちばん新しい版である。intent は持ち主だけが扱う。尋ねる列は 1 手で答える (前の持ち主の記録は pull の後で変わらない。各シャードは `logLowWater` との比べと記録の読みを同じ同期区間で行う、を前提として置いた)。
- 保持。各シャードの `logLowWater` (`low`) を、時計 - `R` まで、`GCS` 回まで上げる手 (`gc`) と、渡した行を消す手 (`dropRows`) を足した。`RETAIN` なら、渡した行は `logLowWater` が手放した時刻以上になってから消す。受け取りの記録も、受け取った側の `logLowWater` が受け持ち始めた時刻以上になると消したものとして扱う。読みも確かめも、T か窓の下限が、答えに要るシャードの `logLowWater` より小さければ「古すぎる」で断る。
- 空にされたグループ (`EMPTY`)。W の書き込みは K2 の行を消す。fence の後に K2 に行も intent もなければ pull されず、子は `finish` で範囲の床から受け持つ (M5b の `finishRange`)。

土台の版は時刻を持たない (時刻 -1)。子は、受け取った行より前へは時間をさかのぼれず、受け取った行をそのまま答えるからである。そのため、K2 の最初の行 (版 0) は、S0 の記録ではなく土台に置いた。

`m23cSafe` は、M23b の `serializable`、`readConsistent`、`boundedRefusals`、`boundedAsks`、`parentFrozen` に、`boundedHops` (1 回の読みが前の持ち主に尋ねる回数は移動の数以下) を足し、`placementIndependent` に「古すぎる」で断られたときを足したものである。
`roNeverFails` は、読むだけの X が失敗するのは「古すぎる」で断られたときだけである、という性質で、読むだけのインスタンスは `m23cSafeRO` (`m23cSafe` と `roNeverFails`) を確かめる。
古い読みを入れると、読むだけの X を失敗させる手は「古すぎる」の断りだけになる (移動による refresh がなくなり、ほかの refresh は通らなくても取引を失敗させない) ので、`roNeverFails` は形の上で成り立つ。「読むだけの取引は移動で失敗しない」の中身は、答えが正しいこと (`readConsistent`、`serializable`) と、読みが待ち続けずに取引が終わること (`txnEnds`) が担う。`txnEnds` は、移動 2 回、範囲が S0 へ戻る形、空にされたグループ、変更ログの切り詰め、書く取引のそれぞれで確かめた。`m23c_base_ro` は、古い読みを外すと `roNeverFails` が破れることを示す。
`logLowWater` は時計 - `R` より上がらないので、「古すぎる」は、T が、答えに要るシャードの時計で保持の幅より古いときだけに起きる (実装では `LOG_RETAIN_MS`、今は 10 分)。
時相の性質は 2 つある。
`txnEnds` は、X がいつか確定するか失敗すること (読みが intent や到着を待ち続けない) で、`chainLive` は、M23b と同じく、始めた refresh と尋ねる列がいつか終わることである。
公平性は、X の手の全体、2 回の移動の `pull`、`recv`、`finish`、Y の phase 2 に、弱い公平性を置いた。
`check.sh` の既定は、`txnEnds` を OTHER なしの 2 つのインスタンスで確かめる。`chainLive` (OTHER あり) は HEAVY にした。古い読みは refresh も尋ねる列 (確かめの) も使わないので、この性質は M23b の `m23b_live` と同じ規則を確かめる。

赤は、規則の条件を 1 つずつ外す。
`m23c_red_prev_above` だけは、閾値を範囲の床にした形 (`m23c_green_split_floor`、緑) から、重ねることを外す。
閾値を到着の m にするか範囲の床にするかは、重ねることがあれば答えを変えない。
前の持ち主が到着の m 以上の T に答えて子の書き込みを落とすのは、重ねないときだけである。
`m23c_red_no_retain` の前の持ち主は、行を消した後に「行なし」と答える (今の rollback-read は、今の行から T より後の確定を戻すので、そうなる)。行を消したことに気づいて断る形にしても、T は `logLowWater` より新しいので、読むだけの取引が置き場所のために失敗する (`roNeverFails` が破れるはずである)。モデルで確かめたのは前者だけである。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 古い読み (`OLD_READS`)。外すと M23b の規則 | `m23c_base_ro` | 案 A' の形。X が S0 で全表を T = 0 で読む。W が K2 を c = 1 で S0 に確定する。移動 1 (m1 = 2、床 3) の後、S1 が T = 0 を断り、refresh の確かめが S0 の (0, 2] に W を見つけて、読むだけの X が失敗する (`roNeverFails`) |
| 持ち主は、閾値より小さい T を前の持ち主に尋ねる (`FWD`) | `m23c_red_child_below` | 同じ形で、S1 が T = 0 に、受け取った行 (W の値) で答える |
| 尋ねた側は、自分の記録の T 以下の版を重ねる (`MERGE`) | `m23c_red_no_merge` | Y が S0 で prepare し (pts 1)、X が T = 1 で読み始める。Y の intent が pull に乗り、anchor が c = 1 (m1 = 2 より小さい) を決め、S1 で適用する。S1 は S0 の答え (最初の行) をそのまま返す。「受け取る前に、子の書き込みはない」は成り立たない |
| 同上、閾値を範囲の床にした形で | `m23c_red_prev_above` | 移動 1 (m1 = 1) を受け取った後、W が S1 で c = 2 で確定する。X は refresh で T = 2 にし、床 3 の後で K2 を読む。T は到着の m 以上だが床より小さいので、S1 は S0 に尋ね、S0 の答え (最初の行) をそのまま返す |
| 渡した行を、`logLowWater` が手放した時刻を越えるまで残す (`RETAIN`) | `m23c_red_no_retain` | X が T = 0 で読む。移動 1 を終えると、S0 が渡した行を消す (今の `ack`)。S1 に尋ねられた S0 は、T = 0 の行を答えられず、「行なし」と答える |
| 渡したシャードは、Worker の要求を断り、持ち主の尋ねにだけ答える (`PREV_ANSWERS` = false、epoch の確かめ) | `m23c_red_no_epoch` | `m23c_red_no_merge` と同じ intent の形で、範囲表の古い X (epoch 0) の読みに、S0 が、T = 1 < m1 = 2 なので、残した行で答える。S1 で適用された Y を見ない |
| 持ち主が尋ねる。Worker が前の持ち主へ直接送らない (`WORKER_ROUTES` = false) | `m23c_red_worker_routes` | Y の intent (c は未定) が pull で S1 に移る。X の T = 1 の読みを、Worker が S0 へ送り、S0 が答える。誰も Y を push せず、anchor が c = 1 (T 以下) を決め、Y は S1 で適用される。X が読み直すと、S0 はまた最初の行を答えるが、T = 1 の値は Y である |
| 運ばれなかったグループの窓の始まりを、範囲の床として記録に残す (`EMPTY_FLOOR`) | `m23c_red_empty_no_floor` | X が T = 0 で読む。W が K2 の行を消す (c = 1)。移動 1 は行を運ばず、S1 が床 2 から受け持つ。S1 は到着の記録がないので尋ねず、T = 0 に「行なし」と答える (今のコードの `noRangeFloor`、M5b の `m5b_red_emptied` と同じ欠陥) |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23c_green_ro_w` | `m23cSafeRO` | 読むだけ (全表を 2 回読む)。書き手 W、移動 2 回、OTHER (to は 5 まで) | 1,201,275 | No violation |
| `m23c_green_ro_y` | `m23cSafeRO` | 同上で、書き手 Y | 7,833,657 | No violation |
| `m23c_green_w` | `m23cSafe` | 全表を 2 回読み、K2 を楽観で書く。書き手 W | 1,761,688 | No violation |
| `m23c_green_back_y` | `m23cSafeRO` | 範囲が S0 へ戻る。読むだけ、書き手 Y | 6,839,355 | No violation |
| `m23c_green_split_floor` | `m23cSafeRO` | 閾値を範囲の床にする。読むだけ、書き手 W | 1,306,232 | No violation |
| `m23c_green_retain` | `m23cSafeRO` | 変更ログを 2 回まで切り詰める (保持の幅 1)。移動 1 回、読むだけ、書き手 W | 7,457,625 | No violation |
| `m23c_green_empty` | `m23cSafeRO` | W が K2 の行を消す。空のグループは運ばれない。読むだけ、移動 2 回 | 771,188 | No violation |
| `m23c_green_empty_w` | `m23cSafe` | 同上で、書く取引 (楽観) | 1,129,299 | No violation |
| `m23c_live_end` | `txnEnds` (時相) | 読むだけ、書き手 W と Y、OTHER なし | 88,802 | No violation |
| `m23c_live_end_w` | `txnEnds` (時相) | 書く取引 (楽観)、書き手 W と Y、OTHER なし | 179,431 | No violation |
| `m23c_live_end_back` | `txnEnds` (時相) | 範囲が S0 へ戻る。読むだけ、書き手 W と Y、OTHER なし | 91,644 | No violation |
| `m23c_live_end_empty` | `txnEnds` (時相) | 空にされたグループ (子は finish で受け持つ)。読むだけ、書き手 W、OTHER なし | 1,676 | No violation |
| `m23c_live_end_retain` | `txnEnds` (時相) | 変更ログを 2 回まで切り詰める。読むだけ、書き手 W、OTHER なし | 95,328 | No violation |
| `m23c_green_y` | `m23cSafe` | 書く取引 (楽観)、書き手 Y (HEAVY) | 11,502,165 | No violation |
| `m23c_green_split_floor_y` | `m23cSafeRO` | 閾値を範囲の床にする。読むだけ、書き手 Y (HEAVY) | 8,420,809 | No violation |
| `m23c_green_pess` | `m23cSafe` | 全表を 1 回読み、K2 を悲観で書く。書き手 W と Y (HEAVY) | 24,056,593 (5 分) | No violation |
| `m23c_green_retain_w` | `m23cSafe` | `m23c_green_retain` で、書く取引 (HEAVY) | 10,255,846 | No violation |
| `m23c_green_retain2` | `m23cSafeRO` | 変更ログを 1 回切り詰める。移動 2 回、読むだけ、書き手 W (HEAVY) | 26,682,901 (5 分) | No violation |
| `m23c_green_retain_y` | `m23cSafeRO` | 変更ログを 2 回まで切り詰める。移動 1 回、読むだけ、書き手 Y (重ねることと、受け取りの記録を消すことが同時に起きる) (HEAVY) | 47,652,651 (10 分) | No violation |
| `m23c_live` | `chainLive` (時相) | 読むだけ、書き手 Y、OTHER あり (to は 4 まで) (HEAVY) | 3,442,150 (9 分) | No violation |
| `m23c_base_ro` | `roNeverFails` | M23b の規則のまま。読むだけ、書き手 W | 19,450 で反例 | 反例 |
| `m23c_red_child_below` | `readConsistent` | 条件を 1 つ外す (`m23c_green_ro_w` の定数) | 4,637 で反例 | 反例 |
| `m23c_red_no_merge` | `readConsistent` | 同上 (`m23c_green_ro_y` の定数) | 6,017 で反例 | 反例 |
| `m23c_red_prev_above` | `readConsistent` | `m23c_green_split_floor` から重ねることを外す | 6,576 で反例 | 反例 |
| `m23c_red_no_retain` | `readConsistent` | 条件を 1 つ外す (`m23c_green_ro_w` の定数) | 2,674 で反例 | 反例 |
| `m23c_red_no_epoch` | `readConsistent` | 同上 (`m23c_green_ro_y` の定数) | 1,191 で反例 | 反例 |
| `m23c_red_worker_routes` | `readConsistent` | 同上 (`m23c_green_ro_y` の定数) | 4,038 で反例 | 反例 |
| `m23c_red_empty_no_floor` | `readConsistent` | 同上 (`m23c_green_empty` の定数) | 2,222 で反例 | 反例 |

状態数は、4 workers、heap 2.5 GB で、ほかの TLC の検査と同時に流さずに測った。
赤の状態数は、TLC が反例を見つけるまでに数えた数で、流すたびに少し変わる。
2026-11-16 に、`check.sh` の M23c の節を `HEAVY` なしで流し、40 件 (TLC の検査 27 件と run の試験 13 件) がすべて期待どおりで、15 分 (880 秒。初めの数分は、ほかの TLC の検査と同時だった) かかった。HEAVY の 7 件は 1 本ずつ流して期待どおりだった (`m23c_green_retain_y` が 10 分、`m23c_live` が 9 分、`m23c_green_pess` と `m23c_green_retain2` が 5 分ずつ)。
`txnEnds` を OTHER ありで確かめると、ほかのシャードの `ReadTooOld` による refresh が、通らないまま何度でも始まる経路で破れる (25,693 状態で反例。モデルの OTHER は回数を数えないが、実装は 1 つの文につき 4 回までである)。これは検査の側の誤りなので、OTHER なしのインスタンスで確かめた。
移動 2 回で変更ログを 2 回切り詰める形は、4 分で 2,045 万状態を数えても終わらなかったので、移動 1 回の形を既定にし、移動 2 回は切り詰め 1 回の形 (`m23c_green_retain2`) を HEAVY にした。

witness は 6 つで、どれも到達した。

| witness | インスタンス | 内容 | 到達状態数 |
|---|---|---|---|
| `witnessAPrime` | `m23c_green_ro_w` | 案 A' の形。読むだけの X が T で読み、W が動く行を (T, m1] の時刻で S0 に確定する。X は T を進めずに、移動の後に動いた行を前の持ち主に尋ねて読み、確定する | 17,620 |
| `witnessForward2` | `m23c_green_ro_w` | 2 回の移動をまたいで、前の持ち主 2 つ (S1 と S0) に尋ねた読みがあり、X が確定する | 79,090 |
| `witnessOverlay` | `m23c_green_ro_y` | 尋ねて答えた読みの答えが、持ち主の重ねた版 (pull に乗った Y を、受け取る前の c で適用したもの) で、X が確定する | 105,181 |
| `witnessTooOld` | `m23c_green_retain` | 前の持ち主の `logLowWater` より古い読みが「古すぎる」で断られ、X が失敗する | 5,305 |
| `witnessWriteAcross2` | `m23c_green_w` | 書く X が、T を進めずに、2 回の移動の後に動いた行を読み直し、移動 2 の行き先で書いて確定する | 663,395 |
| `witnessEmptyRead` | `m23c_green_empty` | 空にされたグループを、子が前の持ち主に尋ねて、削除の前の T の行を答え、X が確定する | 11,037 |

決定的な run は、`m23c_green_ro_w` に 2 本 (案 A' の形と、2 回の移動をまたぐ読み)、`m23c_green_ro_y`、`m23c_green_w`、`m23c_green_retain`、`m23c_green_empty` に 1 本ずつ、`m23c_base_ro` と各赤に反例の 1 本がある。

わかったこと。

- 案 A' の残る失敗は、移動の前の読み取り時刻の読みに T のまま答えれば、なくせる。読むだけの取引は、`logLowWater` より古いときのほかは失敗しない。
- 「受け取る前に、子の書き込みはない」は、確定の時刻では成り立たない。前の持ち主の答えだけを使う形 (重ねない、Worker が前の持ち主へ直接送る、渡したシャードが範囲表の古い Worker に答える) は、どれも、pull に乗った intent を受け取る前の c で適用した版を落として破れる。
- 閾値 (到着の m か範囲の床か) は、重ねることがあれば答えを変えない。閾値を到着の m にすると、子は、行を運んだグループの [到着の m, 床) の T に、自分の状態で答えてよい (M23 の設計の文書の判断 1 で、確かめていないとした点)。行を運ばなかったグループには、範囲の床が閾値として要る。

モデルにないもの。

- 尋ねる列をシャードごとの別の手にすること。前の持ち主の記録は pull の後で変わらないので 1 手にした。各シャードが `logLowWater` との比べと記録の読みを同じ同期区間で行う、を前提として置いた。
- 全表の span (複数のグループ)。閾値を範囲の床にした形が、その答え方にあたる。
- 渡した行を残す場所。範囲が戻ったとき (BACK)、残した行と受け取った行を別に持つものとして扱った。
- 移動 2 回で変更ログを 2 回以上切り詰めること (状態数のため)。
- M23b の「モデルにないもの」の全部。

### M23d `m23d_old_read_retention.qnt` — 古い読みに重ねる自分の版を、変更ログの切り詰めで失わない (未解決の問題 37 の続き)

2026-11-16 に書かれた。
2 回目の実装の枝 (main に入れていない) のモデルを、そのまま持ってきた (2026-11-17)。
M23g と M23j が、ここで決めた「残した版」に頼るからである。
ファイルの先頭の注記が挙げる再現 (`old-read-overlay-after-log-truncation.test.ts`、当時は `test/open/` に置いていた) は、その枝にだけあり、いまの木にはない。

M23c の古い読みでは、いまの持ち主は、受け持ち始めた時刻 m より前の T の読みを前の持ち主に尋ね、自分の記録の T 以下の版を重ねる。
M23c の記録は、版を c と `logLowWater` で比べて切り詰めた。
実装の変更ログは、commit 時刻 c で分けた世代の表で、世代ごとに消し、`logLowWater` は消した世代のいちばん大きな c になる。
pull に乗った intent の phase 2 が遅れると、いまの持ち主は、受け持ち始めた後に、m より小さい c で適用する。
その版は古い世代に入り、次の切り詰めで消える。
`logLowWater` は c になって T より下に残るので、古い読みは断られずに、土台だけで答え、確定した版を落とす。

舞台は、シャード P と C、行 k が 1 つである。
k の範囲が P から C へ動く (`fence`、`pull`、`recv`、`ack`)。
書き手は、2 相の取引 Y (P で intent を prepare し、anchor が c を決め、phase 2 は遅れて届く。intent は pull で C へ行く) と、autocommit の W である。
読み手 X は、時刻 T を決めて、後で何度でも k を読む。
時計は 1 つで、変更ログの世代は c / `G`、切り詰めは、今の世代より古い世代のうち、全部の確定が 時計 - `RET` 以下のいちばん古い世代を消す。

`m23dSafe` は、`readAtT` (答えた読みは、時刻 T の、確定した版のうちいちばん新しいもの) と `answersInWindow` (T が保持の窓にある読みは断られない) である。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 受け持ち始めた後に、m より小さい c で適用した版を、変更ログとは別に残し、古い読みに重ねる (`KEEP`) | `m23d_red_log_only` (1 回目の実装) | Y が c = 1 で確定し、X が T = 3 を決め、範囲が m = 5 で C に着き、C が Y を c = 1 で適用する。C の世代 0 が消え (`logLowWater` = 1)、X の古い読みは P の土台 (最初の行) を答える |
| 残した版を消すのは、`logLowWater` が m 以上になってから (`KEEP_START`) | `m23d_red_keep_until_c` | 同じ順序で、残した版を、`logLowWater` が c 以上になったところで消す |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23d_green` | `m23dSafe` | 書き手 Y。T は 8 まで、`RET` 2、`G` 2 | 58,352 | No violation |
| `m23d_green_w` | `m23dSafe` | 書き手 Y と W | 346,615 | No violation |
| `m23d_red_log_only` | `readAtT` | 条件を 1 つ外す | 12,711 で反例 | 反例 |
| `m23d_red_keep_until_c` | `readAtT` | 同上 | 10,802 で反例 | 反例 |

witness `witnessKeptUsed` (古い読みが、変更ログから消えた自分の版を、残した版から答える) は、`m23d_green` で到達した (13,141 状態)。
状態数は、この木で流し直したものである (4 workers、heap 2.5 GB)。`check.sh` の M23d の節は 8 件で、55 秒かかった。

モデルにないもの。
範囲がもう一度動くこと (M23c、M23g)、取引が書くこと、全表の範囲 (閾値が範囲の床になる。残す版の終わりも床で決める。M23h は、残した版を「床より前の c で適用した版」として置いた)、表定義の変更 (M23j)。

### M23e `m23e_lock_carry.qnt` — 範囲の移動で、行ロックを新しい持ち主へ運ぶ。寿命は M25 の取引の lease (未解決の問題 37 の続き)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「3 回目の実装の規則」にある。
2 回目の実装の枝 (main に入れていない) にも同じ名前のモデルがあった。
そちらは、置き場所 1 つで、ロックが効いている間は別の接続が書かないことを確かめた。
ここでは、M25 の形に合わせて、範囲が動く置き場所と動かない置き場所を、同じ利用者の手の並びで並べて動かし、結果が同じであること (規則 4) を確かめる。

問いは、M25 が行ロックの寿命を取引のものにした後も、範囲の移動がロックを運ばなければならないか、である。
答えは、運ばなければならない、である。
lease が決めるのは、ロックがいつ切れるかで、ロックがどのシャードにあるかではない。
行の範囲が動いた後、新しい持ち主にロックがなければ、別の接続は待たずに書く。
動かない置き場所では、同じ書き込みが待つ。
延長が届いたときに、新しい持ち主がロックを与え直す形は、代わりにならない。
届くまでの間に別の接続が書けるからで、M25 の `m25_red_regrant` (延長はロックを作らない) と同じ欠陥になる。

M25 の lease の規則の上に足す条件は、次の 6 つである。

- `CARRY`: pull が、渡す範囲の行の、生きているロックを運ぶ (取引、lease の版、期限)。
- `KEEP_LEASE`: 運んだロックは、取引の lease をそのまま持つ。受け取った側は、新しい期限を作らない。
- `FWD_RENEW`: ロックを運んだ親は、その取引の延長を受けたら、運んだ先へ転送する。Worker は、行を書き直さないかぎり移動を知らず、延長を親へ送るからである。
- `FWD_UNLOCK`: 同じく、unlock を転送する。
- `EARLY`: 受け取る側は、ロックより先に届いた転送 (延長か unlock) を覚え、届いたロックに当てる。pull の応答が飛んでいる間に、親が延長や unlock を受けて転送することがある。M25 の「延長はロックを作らない」は変えない。覚えた延長は、届いたロックの期限を延ばすだけである。
- `DURABLE`: 親は、ロックを運んだ先を、保存した記録に持つ。親が再起動した後も、延長と unlock を転送するためである。

M25 の規則は、設計どおりに固定した (Worker が lease の版と終わりを持つ、シャードは新しい版でだけ延ばす、延長は生きているロックだけを延ばす、COMMIT は lease を信じずに検証する)。

時刻と場面は M25 と同じである。
刻みで進み、TTL と W の待ちは 2 刻み、lease の長さ L は 3 刻み (`R` = 1) で、利用者は時刻 4 までに手を出す。
取引 t (悲観) は、行 x を書き、別のシャード Q の行 y で何度でも働き、COMMIT か ROLLBACK する。
別の接続の W は x を書き、x の持ち主に取引のロックがあれば、空くか、待ちの期限が過ぎるまで待つ。
置き場所は 2 つで、U では x は P にあり続け、M では x の範囲が P から C へ動く。
範囲の移動 (`fence`、`pull`、`recv`、`ack`) は 1 刻みの中で終わるが、4 手に分け、間に利用者の手 (延長を送る文、ROLLBACK) と親の再起動が入る。
行を書く文 (取引の最初の文、COMMIT、W) は、行が飛んでいる間は届かないので、移動の後に実行したものとして扱う。
故障は、P の再起動 1 回である。

`m23eSafe` は、M25 の 6 つと、ここで足した 2 つである。

- `serializable`、`stmtKeeps`、`idleLoses`、`lockProtects`: 置き場所ごと。M25 と同じで、P が再起動した走りでも確かめる。`stmtKeeps` は、持ち主のロックが期限で切れるのは、取引が終わったか、最後の文から TTL 以上経ったときだけである、という性質である。再起動は、そのシャードのロックを消すが、ほかのシャードのロックを期限で切らさない。
- `locksSame`、`outcomeSame`: 置き場所をまたぐ。M25 と同じく、故障のない走りでだけ比べる。`outcomeSame` は、行が飛んでいる間は比べない (その間、動く置き場所の W は書けず、届いたときに、同じ時刻で追いつく)。
- `movedNoWorse`: 動かない置き場所で持ち主のロックが生きている間は、動く置き場所でも生きている。P が再起動した走りでも確かめる。
- `endReleases`: 取引が終わった後は、どのシャードにも、その取引の生きているロックはない。P が再起動した走りでも確かめる。

`m23eWeak` は、`stmtKeeps` を故障のない走りに限り、`endReleases` を除いたもので、記録をメモリにだけ持つ形が守るものを示す。
時相の性質 `leaseLive` は M25 と同じで、ロックがいつか全部切れたままになり、待つ W が終わり、時刻が上限まで進むことである。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| ロックを運ぶ (`CARRY` = 1) | `m23e_red_no_carry` (`CARRY` = 0) | 取引が x を書き、範囲が C へ動く。W は、動かない置き場所では待ち、動く置き場所では、C にロックがないので、すぐに書く (`outcomeSame`) |
| 同上 | `m23e_red_regrant` (`CARRY` = 2) | 同じ順序で W が C に書いた後、時刻 2 の文の延長が C へ転送され、C がロックを与え直す。取引は、読んだ後に書かれた行のロックを持つ (`lockProtects`) |
| 運んだロックは lease をそのまま持つ (`KEEP_LEASE`) | `m23e_red_fresh_lease` | 取引が x を書いて放っておかれる。時刻 2 に範囲が動き、C が期限を時刻 5 にする。動かない置き場所のロックは時刻 3 に切れる (`idleLoses`、`locksSame`) |
| 親が延長を転送する (`FWD_RENEW`) | `m23e_red_no_forward_renew` | 範囲が動いた後、時刻 2 の文が lease を延ばす。延長は親で止まり、C のロックは時刻 3 に切れる。取引は TTL のうちに文を出している (`stmtKeeps`) |
| 親が unlock を転送する (`FWD_UNLOCK`) | `m23e_red_no_forward_unlock` | 範囲が動いた後に W が待ち、取引が ROLLBACK する。動かない置き場所の W は書き、動く置き場所の W は待ち続ける (`outcomeSame`) |
| 先に届いた転送を覚える (`EARLY`) | `m23e_red_no_early` | pull の応答が飛んでいる間に、取引が ROLLBACK する。親は写しを外して転送するが、C はまだロックを持たない。その後で、ロックが C に届く |
| 運んだ先の記録を保存する (`DURABLE`) | `m23e_red_memory_record` | 2 通りある。(1) 範囲が動いた後に P が再起動する。時刻 2 の文の延長は P で止まり、C のロックは、取引が働いている間に、時刻 3 に切れる (`stmtKeeps`)。(2) P が再起動した後の ROLLBACK は、C のロックを外さず、ロックは lease の期限まで残る (`endReleases`)。どちらでも、`m23eWeak` は破れない |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23e_green` | `m23eSafe` | 6 つの条件を全部。P の再起動 1 回 | 34,532 | No violation |
| `m23e_red_memory_record` | `stmtKeeps` | 記録をメモリにだけ持つ。P の再起動 1 回 | 7,152 で反例 | 反例 |
| `m23e_red_memory_record` | `endReleases` | 同上 | 1,991 で反例 | 反例 |
| `m23e_red_memory_record` | `m23eWeak` | 同上 | 37,804 | No violation |
| `m23e_live` | `leaseLive` (時相) | 6 つの条件を全部。故障なし | 12,425 | No violation |
| `m23e_red_no_carry` | `outcomeSame` | 条件を 1 つ外す | 261 で反例 | 反例 |
| `m23e_red_regrant` | `lockProtects` | 同上 | 1,752 で反例 | 反例 |
| `m23e_red_regrant` | `outcomeSame` | 同上 | 454 で反例 | 反例 |
| `m23e_red_fresh_lease` | `idleLoses` | 同上 | 2,137 で反例 | 反例 |
| `m23e_red_no_forward_renew` | `stmtKeeps` | 同上 | 3,505 で反例 | 反例 |
| `m23e_red_no_forward_renew` | `outcomeSame` | 同上 | 5,074 で反例 | 反例 |
| `m23e_red_no_forward_unlock` | `outcomeSame` | 同上 | 1,212 で反例 | 反例 |
| `m23e_red_no_early` | `outcomeSame` | 同上 | 1,010 で反例 | 反例 |

`check.sh` の M23e の節は 25 件で、177 秒かかった (測り方は M23f と同じ)。

witness は 4 つで、どれも到達した。

| witness | インスタンス | 内容 | 到達状態数 |
|---|---|---|---|
| `witnessCarriedBusy` | `m23e_green` | 移動の後も y で働き続ける取引の、運んだロックが、転送された延長で延び、W はどちらの置き場所でも SQLITE_BUSY になり、取引が確定する | 12,523 |
| `witnessEarlyRenew` | `m23e_green` | pull の応答が飛んでいる間の延長を、届いたロックに当てる | 13,329 |
| `witnessEarlyUnlock` | `m23e_green` | 飛んでいる間に ROLLBACK した取引のロックを、C は入れず、W がどちらの置き場所でも書く | 1,470 |
| `witnessLeftover` | `m23e_red_memory_record` | 親の再起動の後に取引が終わり、運んだロックが残る | 3,088 |

決定的な run は、`m23e_green` に 2 本 (運んだロックが延びて W が SQLITE_BUSY になる順序と、飛んでいる間の ROLLBACK)、`m23e_red_memory_record` に 2 本 (残ったロックが lease の期限で切れる順序と、取引が働く間にロックが切れる順序)、ほかの赤に反例の 1 本ずつがある。

わかったこと。

- ロックを運ぶことは、取引の lease を入れても要る。運ばなければ、W の結果と取引の `COMMIT` の成否が、行の範囲が動いたかどうかで決まる (規則 4)。
- 運ぶだけでは足りない。Worker は移動を知らないので、延長と unlock は親に届く。親が転送し、受け取る側が、ロックより先に届いた転送を覚えることまでが、1 組である。
- 運んだ先の記録をメモリにだけ持つと、親の再起動が、親がもう持っていないロックを失わせる。延長が届かず、運んだロックは、取引が TTL のうちに文を出し続けていても切れる (M25 の `stmtKeeps` が破れる)。unlock が届かず、終わった取引のロックが lease の期限まで残る。直列化可能性は破れず、動かない置き場所より早くロックを失うこともない (動かない置き場所では、同じ再起動が、ロックをその場で消す)。保存すれば、どちらも起きない。どちらにするかは、持ち主の判断が要る (設計の文書の「持ち主の判断が要ること」の 8)。
- 運んだロックの期限は、取引の lease そのものである。2 回目の実装の「親での残りの期限をそのまま持つ」は、この規則の、シャードごとの TTL での形である。

モデルにないもの。

- 2 回以上の移動、範囲が前の持ち主へ戻る形。記録の宛先は、移動ごとに 1 つである。
- 延長の再配達と、届かない unlock (M25 の `m25_red_no_epoch` と `witnessLeftover` が扱う)。
- 取引が、移動の後に x を書き直して、Worker が移動を知る形。そのとき、延長と unlock は新しい持ち主へ直に届く (モデルの `view` が C の道は、取引の最初の文が移動の後に来る場合だけを通る)。
- 行ロックを取る読み (`BEGIN IMMEDIATE`)、wound-wait、待ち行列 (M9)。
- RPC の遅れ。RPC は TTL に比べて十分に速い、という M25 の仮定のままである。

### M23n `m23n_lock_carry_returns.qnt` — 運んだ行ロックの、範囲が戻る移動と鎖の移動。転送の向き、戻ってきたロックの記録、ロックだけのグループ (未解決の問題 37 の続き)

2026-11-18 に書いた。
M23e を広げたモデルである。
シャードの側の不変条件 F は、M23e の 6 つの規則で `0e03420` に入り、そのとき実装は、M23e にない規則を 3 つ足した。
規則 3 の「実装より先に書いたモデル」の順を守れなかったので、入れた規則を、後からモデルに当てる。
設計と、規則ごとのスイッチと生成器は、[docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「不変条件 F の残り (2026-11-18)」にある。

M23e の移動は 1 回で、範囲は戻らず、鎖もなく、行は 1 つで、いつも表にある。
足した 3 つの規則は、どれも M23e の赤にならない。
M23n は、移動の並び (`PLAN`) を定数にし、範囲が戻る形 (P → C → P)、一部だけが戻る形 (x と z が C へ動き、x だけが P へ戻る)、鎖 (P → C → D) を置く。
取引は行を 2 つまで (`KEYS`) ロックし、運んだ記録は行ごとに、転送は運んだ先と移動ごとに 1 つである (`forwardsOf` と同じ)。
行 N は表にない行で、ロックだけがある。
ロックと lease はシャードごとに持つ (`kernel.ts` の `leases` と `locks`)。
延長と unlock は、1 通ずつ届くメッセージにした (M23e は利用者の手の中で済ませた)。
利用者は、送ったものの転送が全部終わるまで待ち、時刻も進まない。移動の手と P の再起動は、その間にも入る。
M23e の 6 つの条件は定数のまま残し、`m23n_regress` (HEAVY) が、M23e の移動 1 回の場面を、この組み立てで確かめる (緑だけ。外した形は下の HEAVY の 2 つだけである)。
M23e の core は、状態の形が違うので import できない (定数を持つ module を import すると、その var と action も入る)。lease の規則は、M23e と M25 のまま写した。

| 条件 (定数) | 規則 | 外したインスタンス | 破れる性質 |
|---|---|---|---|
| `BY_MOVE` | 転送として届いた延長と unlock は、届いた移動より後の移動の記録にだけ転送する | `m23n_red_no_order` (一部だけが戻る)、`m23n_red_no_order_return` (全部戻る) | `fwdBounded`、`fwdEnds` (一部だけが戻る形だけ) |
| `DROP_RETURNED` | ロックが前に運び出したシャードへ戻ってきたら、前の移動の記録を消す | `m23n_red_keep_record` | `noHomeForward` だけ |
| `LOCK_ONLY` | 行がなく、生きているロックだけがあるグループも、列挙して運ぶ | `m23n_red_no_lock_only_insert` (まだ確定していない INSERT)、`m23n_red_no_lock_only_read` (ない行のロック読み) | `outcomeSame` |
| `SLOW` | pull の応答が、刻みをまたいで飛ぶ (場面の定数) | | |
| `EARLY_GATE` | 応答が飛んでいる間の延長のうち、子が先に届いた延長として覚えるもの。0 はいまの実装 (どれも)、1 は親のメモリの写しを延ばせたもの、2 は親の保存した記録の lease が生きていたもの | `m23n_slow_today` (0)、`m23n_slow_copy_gate` (1) | `locksSame` (0)、`stmtKeeps` (1) |

不変条件は、M23e の 8 つ (`serializable`、`stmtKeeps`、`idleLoses`、`lockProtects`、`movedNoWorse`、`endReleases` は P の再起動のある走りでも、`locksSame` と `outcomeSame` は故障のない走りで) を、行ごとに見るものである。
`locksSame` と `outcomeSame` は、転送が飛んでいる間も比べない。
`endReleases` は、受け取った後、ack の前の、渡した側の写しを数えない。範囲が戻る形では、ROLLBACK の unlock が、ロックの戻ってきた P に届いた後、P は前の記録を消しているので、渡した側 C の写しへ転送しない。写しは ack で消え、その間も C は範囲を断るので、誰も待たせない。
足したものは 3 つである。

| 性質 | 意味 |
|---|---|
| `fwdBounded` | 転送の段の数は、移動の数を超えない (終わりの安全の形。段を数える ghost は、移動の数 + 1 で止めるので、赤の状態も有限である) |
| `fwdEnds` (時相) | 飛んでいる転送は、いつか全部届き、新しい転送を生まなくなる (刻み、pull、受け取り、ack、配達に弱い公平性) |
| `noHomeForward` | 取引の、持ち主のロックを全部持つシャードに届いた延長と unlock は、転送されない (`DROP_RETURNED` が守る、狭い性質) |

`m23nSafe` は、M23e の 8 つと `fwdBounded` である。
`m23nSlowSafe` は、`outcomeSame` を除いたもので、`SLOW` のインスタンスで確かめる (行が刻みをまたいで飛ぶと、動く置き場所の W は、飛んでいる間、書けずに待つ)。
`m23nSlowWeak` は、さらに `locksSame` を除いたものである。

2026-11-18 に、TLC (heap 2.5 GB、3 workers) で流した。ほかの作業が並んで動き、load average が 7 から 8 の計算機で測った。
赤の状態数は、TLC が反例を見つけるまでに数えた数で、流すたびに少し変わる。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23n_green_return` | `m23nSafe` | 111,306 | 範囲が戻る (P → C → P)。P の再起動 1 回 |
| green | `m23n_green_partial` | `m23nSafe` | 121,194 | 一部だけが戻る。P と C が互いへ運んだ記録を持つ |
| green | `m23n_green_chain` | `m23nSafe` | 102,545 | 鎖 (P → C → D) |
| green | `m23n_green_insert` | `m23nSafe` | 112,046 | まだ確定していない INSERT のロック (行 N)。範囲は戻る |
| green | `m23n_green_return` | `noHomeForward` | 111,306 | ロックを全部持つシャードに届いた延長と unlock は、転送されない |
| green | `m23n_slow_live` | `m23nSlowSafe` | 49,627 | 刻みをまたぐ pull と、記録の lease で決める案 (`EARLY_GATE` = 2)。P の再起動 1 回 |
| live | `m23n_live` | `fwdEnds` | 38,019 | 一部だけが戻る形で、転送は終わる (故障なし) |
| red | `m23n_red_no_order` | `fwdBounded` | 13,025 で反例 | 規則 1 を外す。一部だけが戻った後の延長が、P → C → P → C と転送される |
| live red | `m23n_red_no_order` | `fwdEnds` | 37,587 で反例 | 同上。転送が終わらない |
| red | `m23n_red_no_order_return` | `fwdBounded` | 28,620 で反例 | 規則 1 を外す、全部戻る形。戻りの pull の応答が飛んでいる間、延長が回る |
| green | `m23n_red_keep_record` | `m23nSafe` | 117,062 | 規則 2 を外しても、安全は破れない |
| red | `m23n_red_keep_record` | `noHomeForward` | 14,945 で反例 | 同上。ロックの戻ってきた P へ送った延長が、C へ転送され、C が P へ返す |
| red | `m23n_red_no_lock_only_insert` | `outcomeSame` | 319 で反例 | 規則 3 を外す。INSERT のロックが P に残り、W は動く置き場所でだけ待たずに書き、取引の COMMIT は競合になる |
| red | `m23n_red_no_lock_only_read` | `outcomeSame` | 271 で反例 | 同上、ない行のロック読み |
| red | `m23n_slow_today` | `locksSame` | 10,390 で反例 | いまの実装。lease の切れた運ばれたロックを、切れた後の延長で生き返らせる |
| red | `m23n_slow_copy_gate` | `stmtKeeps` | 21,799 で反例 | 退けた案。応答が飛んでいる間の親の再起動の後、生きているロックの延長を落とす |

witness は 5 つで、どれも到達した。

| witness | インスタンス | 内容 | 到達状態数 |
|---|---|---|---|
| `witnessReturnBusy` | `m23n_green_return` | 範囲が戻り、前の記録を消し、W はどちらの置き場所でも SQLITE_BUSY、取引が確定する | 26,507 |
| `witnessChainBusy` | `m23n_green_chain` | 2 段目の転送が鎖の先のロックを延ばし、W はどちらの置き場所でも SQLITE_BUSY、取引が確定する | 78,889 |
| `witnessMutual` | `m23n_green_partial` | 2 つのシャードが互いへ運んだ記録を持ち、延長の転送が 2 段で止まり、取引が確定する | 70,656 |
| `witnessLockOnly` | `m23n_green_insert` | 表にない行のロックが運ばれ、W はどちらの置き場所でも取引の終わりまで待つ | 15,904 |
| `witnessLateLease` | `m23n_slow_live` | 応答が飛んでいる間に lease の過ぎた運ばれたロックを、生きていた間の延長で生かし、取引が確定する | 21,613 |

HEAVY=1 のときだけ流すもの: `m23n_regress` の `m23nSafe` (緑、34,544。M23e の移動 1 回の場面)、`m23n_green_lockread` の `m23nSafe` (緑、111,780。ない行のロック読み、範囲は戻る) と `witnessLockOnly` (15,571)、`m23n_slow_today` の `m23nSlowWeak` (緑、49,721。生き返らせる形も、`locksSame` のほかは破れない)、`m23n_live` の `leaseLive` (緑、38,019)、`m23n_red_no_order_return` の `fwdEnds` (緑、112,152。規則 1 がなくても、全部戻る形では規則 2 が止める)、`m23n_red_keep_record` の `fwdEnds` (緑、117,062)、`m23n_red_no_order_keep` の `fwdEnds` (赤、36,302。規則 1 と 2 を両方外すと、全部戻る形でも終わらない)、`m23n_slow_live_return` の `m23nSlowSafe` (緑、197,269。記録の lease で決める案を、範囲が戻る形で)、`m23n_no_order_chain` の `m23nSafe` と `fwdEnds` (緑、102,545 と 102,545。規則 1 を外しても、鎖だけなら回らない)、`m23n_red_memory_chain` の `stmtKeeps` (赤、13,921。M23e の `DURABLE` を鎖で外す)、`m23n_red_no_early_return` の `outcomeSame` (赤、2,399。M23e の `EARLY` を、範囲が戻る形で外す)。
M23e の 6 つの条件のうち、この組み立てで外して確かめたのは `DURABLE` と `EARLY` だけである。ほかの 4 つ (`CARRY`、`KEEP_LEASE`、`FWD_RENEW`、`FWD_UNLOCK`) を外す分岐は、M23e が確かめ、M23n では流していない。
時間は、M23o の節の末尾に、2 つの節を合わせて書いた。
決定的な run は、緑に 4 本 (戻る形、一部だけが戻る形、鎖、INSERT)、赤に 1 本ずつ (`m23n_red_no_order`、`m23n_red_keep_record`、`m23n_red_no_lock_only_insert`、`m23n_slow_today`、`m23n_slow_copy_gate`) ある。

わかったこと。

- 規則 1 は要り、足りる。範囲の一部だけが戻ると、P と C が互いへ運んだ記録を持ち (正しい移動の並びで起きる。`witnessMutual`)、規則 1 がなければ、延長が 2 つのシャードの間を回り続ける。規則 1 があれば、転送の段ごとに記録の移動の epoch が増えるので、段の数は移動の数を超えない。範囲が全部戻る形では、規則 1 がなくても、戻りの pull の応答が届けば規則 2 が止める。回るのは、応答が飛んでいる間だけである。
- 規則 2 は、安全にも終わりにも要らない (`m23n_red_keep_record` の `m23nSafe` と `fwdEnds` は緑)。守るのは、範囲が戻った後の延長と unlock が、前の宛先へ 1 往復しないことだけである。一部だけが戻る形では、規則 1 と 2 があっても、P に直に届いた延長が C を回って P へもう 1 度届く (転送は取引ごとで、行ごとではない)。
- 規則 3 は要り、足りる。2 つの場合 (まだ確定していない INSERT、ない行のロック読み) のどちらも、列挙しなければ、ロックが親に残り、W は動く置き場所でだけ待たない。
- 規則 1 と 2 が効くのは範囲が戻るときだけで、いまは、範囲を戻す移動を作るのは試験だけである (Meta の `child-owns`)。鎖だけなら、記録は epoch の順に並び、回らない。
- 刻みをまたぐ pull では、いまの実装は、lease の切れた運ばれたロックを生き返らせる (`m23n_slow_today`)。応答が飛んでいる間に lease が切れ、取引の次の文の延長 (新しい版) が、親で写しを延ばせないまま子へ転送され、子が先に届いた延長として覚えて、届いたロックに当てる。直列化可能性は破れない (`m23nSlowWeak` は緑) が、ロックの有無が置き場所で決まる (`locksSame`)。親のメモリの写しで決める直し方は、応答が飛んでいる間の親の再起動で、生きているロックの延長を落とす (`m23n_slow_copy_gate`)。親の保存した記録の lease で決める直し方は、`m23nSlowSafe` を守る (`m23n_slow_live`)。

モデルにないもの。

- P 以外のシャードの再起動 (受け取った側の再起動は、動く置き場所でだけロックを消すので、`movedNoWorse` と比べられない)。転送の RPC の喪失 (届かなかった先のロックは lease で切れる)。
- 時計のずれ (M23e の「モデルに尋ねたいこと」の 3。M25 と同じく扱わない)。
- 3 回以上の移動、取引 2 件、行ロックの待ち行列と wound-wait (M9)。
- 記録の gc (`gcCarried`)。記録は、unlock の転送と規則 2 でだけ消える。

### M23r `m23r_lock_end.qnt` — 取引の終わりを、運んだ行ロックと、運んだ intent へ伝える (問題 69、75、76)

2026-11-24 に書いた。
実装より先に書いたモデルである。同じ日に、規則を実装に入れた (シャードの「取引の終わり」の入口 `endTxn`)。下の「いまの実装」は、入れる前の実装のことで、再現は `test/open/` から `test/` へ移した。モデルの規則は変えていない。
設計と、実装の結果 (スイッチ、再生、生成器 19) は、[docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「取引の終わりと、運んだロック (2026-11-24)」にある。

M23e と M23n に 2PC はなく、取引の終わりは unlock だけだった。
M24d は 2PC を持つが、ロックを取って読んだだけの行と、範囲の移動がない。
実装では、取引がシャードで終わる道は 2 つあり (unlock の `leaseStep` と、確定の適用の `finalizeStep`)、運んだロックへ終わりを伝えるのは unlock だけである。
2PC で確定した取引の、ロックを取って読んだだけの行のロックは、prepare と finalize の間に範囲が動くと、運んだ先に残る (`test/carried-lock-outlives-commit.test.ts`)。

M23r は、時刻を持たない。
ロックの寿命は M25 と M23e が確かめたので、ここでは、終わりが届くかどうかだけを見る。
悲観の取引は、行 x を、ロックを取って読み (書かない)、prepare し (x のロックは放さない。M24d の `KEEP_LOCKS` の形 1)、anchor が中止 (やり直せる) か確定を決める。
確定なら、COMMIT に答えた後で、参加者へ finalize が飛ぶ。
取引は、COMMIT の代わりに ROLLBACK してもよい (unlock が、ロックを取ったシャードへ飛ぶ)。
finalize、unlock、abort は、1 通ずつ届くメッセージである。
範囲の移動は 4 手 (fence、pull、recv、ack) で、動き方 (`PATH`) は、1 回 (P → C)、鎖 (P → C → D)、戻り (P → C → P) である。
どの手の間にも、取引の手、メッセージの配達、シャードの再起動が入る。
`ANCHOR` を C にすると、x の新しい持ち主が自分の finalize を受け、それが、ロックより先に届くことがある。
転送の向き (M23n の規則 1) と、戻ってきたロックの記録を消すこと (規則 2) は、M23n のとおりに固定した。

| 規則 | 中身 | 外した形 | 破れる性質 |
|---|---|---|---|
| `END_FWD` | finalize を受けたシャードは、その取引のロックを運んだ記録の先へ、終わりを転送する (unlock と同じ道) | `m23r_red_today` (いまの実装) | `endReleases`、`locksSame` |
| `EARLY` | 受け取る側は、ロックより先に届いた、転送された終わりを覚え、届いたロックを入れない | `m23r_red_no_early` | `endReleases` |
| `ABORT` | abort は終わりではない。ロックを放さず、転送もしない | `m23r_red_abort_ends` | `openKeeps` |
| `DURABLE` | 運んだ記録は保存する (M23e と同じ) | `m23r_red_memory_record` | `endReleases` |
| `RETRY` (案 B) | finalize の転送は答えを待ち、失われたら finalize がやり直される。記録は、転送の後も消さない | `m23r_red_best_effort` (案 A) | `endReleasesCommitted` だけ |

性質は、次のとおりである。
`endReleases`: 取引が終わり、飛んでいるメッセージと移動がなければ、どのシャードにも、取引のロックはない (再起動のある走りでも。終わりを失った走りを除く)。
`locksSame`: 飛んでいるメッセージと移動がなければ、x の持ち主に取引のロックがあるかは、動く置き場所でも動かない置き場所でも同じである (故障のない走りで)。
`openKeeps`: 取引が開いている間 (prepare の後も、中止された試みの後も)、x の持ち主に取引のロックがある (故障のない走りで)。
`noStray`: 静かなとき、x の持ち主でないシャードに、取引のロックはない。
`fwdBounded`: 転送の段の数は、移動の数を超えない。
`fastPath`: ロックを運んだことがなければ、転送は 1 つも送らない。
`m23rSafe` は、この 6 つである。
`endReleasesCommitted` は、確定した取引に限って、終わりを失った走りでも成り立つことを言う (案 B だけが守る)。
`endsDelivered` (活性) は、飛んでいるメッセージが、いつか全部届くことを言う。

分かったことは 4 つある。
1 つめ。いまの実装の赤 (`m23r_red_today`) の反例は、ロック、prepare、確定、fence、pull、P への finalize、recv、ack の 9 状態で、`test/open` の再現と同じ順である。同じ形でも、unlock で終わった取引のロックは残らない (`endReleasesUnlock` は緑)。
2 つめ。受け取る側が「終わったと知っている取引のロックを入れない」守り (`ENDED_GATE`) は、要らない。x の新しい持ち主が、自分の finalize をロックより先に受けても (`witnessEndedBeforeLock`)、渡した側の finalize の転送が、届いたロックを放す (`m23r_green_anchor`)。足しても性質は変わらない (`m23r_green_gate`)。
3 つめ。abort を「終わり」の入口に通してはならない (`m23r_red_abort_ends`)。終わりの入口を 1 つにまとめるとき、入れてよいのは unlock と finalize だけである。
4 つめ。転送の失敗を見ない形 (案 A。いまの unlock の転送と同じ) では、finalize の転送が 1 つ失われると、確定した取引のロックが lease の期限まで残る (`m23r_red_best_effort`)。finalize は、anchor が届くまで送り直すので、転送の答えを待ち、記録を消さなければ (案 B)、失われた転送はやり直され、残らない (`m23r_green_retry`)。unlock は Worker が送り直さないので、失われた unlock の先のロックは、どちらの案でも残る (`witnessLeftover`。決めてある例外)。

| モデル | 性質 | 定数 | 到達状態数 (distinct) | 深さ | 結果 |
|---|---|---|---|---|---|
| `m23r_green` | `m23rSafe` | 移動 1 回、再起動 1、中止 1 | 1,079 | 14 | No violation |
| `m23r_green_chain` | `m23rSafe` | 鎖 | 5,518 | 20 | No violation |
| `m23r_green_return` | `m23rSafe` | 戻り | 4,912 | 19 | No violation |
| `m23r_green_anchor` | `m23rSafe` | 鎖、anchor が C | 10,644 | 21 | No violation |
| `m23r_green_gate` | `m23rSafe` | 同上、`ENDED_GATE` | 10,664 | 21 | No violation |
| `m23r_green_retry` | `m23rSafe`、`endReleasesCommitted` | 鎖、案 B、失われる終わり 1 | 7,845 | 21 | No violation |
| `m23r_lost_unlock` | `m23rSafe`、`endReleasesCommitted` | 移動 1 回、案 B、失われる終わり 1 | 381 | 15 | No violation |
| `m23r_red_today` | `endReleasesUnlock`、`openKeeps` | 移動 1 回、`END_FWD` なし | 266 | 13 | No violation |
| `m23r_red_best_effort` | `m23rSafe` | 移動 1 回、案 A、失われる終わり 1 | 357 | 13 | No violation |
| `m23r_red_today` | `endReleases`、`locksSame` | 同上 | 266 で反例 | — | 反例 |
| `m23r_red_no_early` | `endReleases` | `EARLY` なし | 225 で反例 | — | 反例 |
| `m23r_red_abort_ends` | `openKeeps` | abort が終わり | 50 で反例 | — | 反例 |
| `m23r_red_memory_record` | `endReleases` | `DURABLE` なし、再起動 1 | 863 で反例 | — | 反例 |
| `m23r_red_best_effort` | `endReleasesCommitted` | 案 A、失われる終わり 1 | 357 で反例 | — | 反例 |
| `m23r_live`、`m23r_live_chain` | `endsDelivered` | 戻り (anchor が C)、鎖 (案 B、失われる終わり 1) | 2,230、4,000 | 20、23 | No violation |

witness は 9 本で、どれも到達した (`witnessCarriedCommit`、`witnessEarlyEnd`、`witnessRetryKeeps`、`witnessRestartAfterForward`、`witnessTwoHops`、`witnessReturned`、`witnessEndedBeforeLock`、`witnessLeftover`、`witnessToday`)。
決定的な run は 10 の module に 13 本ある。
2026-11-24 に、TLC を 1 本ずつ、heap 2500m、worker 4 で流した (1 本 15 秒ほど)。

**取引が書いた行 (`m23rw_core`)**。
上の core の行は、取引が読んだだけの行で、intent がない。
同じファイルの 2 つめの core は、取引が書いた行 w を見る。
prepare は w に intent を置いてロックを放し、intent は行ロックの持ち主を保存していて、中止は、intent を消して、ロックを与え直す (M24d の `KEEP_LOCKS` の形 2)。
終わった取引には与え直さないが、その覚え (`ended`) は、シャードごとの、メモリのものである。
pull は intent を運び、abort と finalize は、運んだ intent の先へ転送される (いまの `forwards`)。ロックは、prepare が放したので、運ばれず、運んだロックの記録もない。
移動は 1 回 (P → C)、試みは 2 回まで、取引は、確定するか、失敗した COMMIT (abort と unlock) か ROLLBACK で終わる。
取引がシャードで終わる場所の一覧 (設計の文書) から予想した 2 つの形が、赤になり、どちらも再現がある。

| 規則 | 中身 | 外した形 | 破れる性質 |
|---|---|---|---|
| `STRIP` | 終わり (unlock) を受けたシャードは、その取引の intent から、行ロックの持ち主を消す (保存する)。持ち主のない intent の abort は、与え直さない。先に届いた終わりを覚えていれば、届いた intent からも消す | `m23rw_red_fwd_only` (故障なし)、`m23rw_red_restart` (移動なし、再起動 1) | `endReleasesW` |
| `INTENT_FWD` | 終わり (unlock) は、運んだ intent の記録の先へも転送する | `m23rw_red_strip_only` | `endReleasesW` |
| (どちらもない) | いまの実装 | `m23rw_red_today` | `endReleasesW` |

2 つとも要る。
unlock が、intent が動く前に届けば、転送する先はまだなく、その後で動いた intent の abort が、運んだ先で与え直す (`m23rw_red_fwd_only`。`test/moved-intent-relocked-after-end.test.ts` は、この順である)。印を intent に書けば、印は intent と一緒に動く。
abort が先に届いて、運んだ先で与え直した後の unlock は、運んだ先へ届かなければならない (`m23rw_red_strip_only`)。
`STRIP` は、再起動で終わりの覚えが消える形 (`m23rw_red_restart`。`test/ended-transaction-relocked-after-restart.test.ts`) も塞ぐ。
開いている取引の行は、どの形でも、ロックか intent に守られ続ける (`openProtected`)。中止された試みの abort が、運んだ先で与え直し、やり直しの prepare が通る (`witnessRegrantRetry`)。

| モデル | 性質 | 定数 | 到達状態数 (distinct) | 深さ | 結果 |
|---|---|---|---|---|---|
| `m23rw_green` | `m23rwSafe` (`endReleasesW`、`openProtected`、`noOrphan`) | 再起動 1 | 2,801 | 18 | No violation |
| `m23rw_red_today` | `openProtected`、`noOrphan` | 規則なし、再起動 0 | 684 | 16 | No violation |
| `m23rw_red_today` | `endReleasesW` | 同上 | 515 で反例 | — | 反例 |
| `m23rw_red_restart` | `endReleasesW` | `STRIP` なし、再起動 1 | 343 で反例 | — | 反例 |
| `m23rw_red_strip_only` | `endReleasesW` | `INTENT_FWD` なし | 732 で反例 | — | 反例 |
| `m23rw_red_fwd_only` | `endReleasesW` | `STRIP` なし、再起動 0 | 815 で反例 | — | 反例 |
| `m23rw_live` | `endsDelivered` | 再起動 0 | 844 | 17 | No violation |

witness は 3 本で、どれも到達した (`witnessRegrantRetry`、`witnessEndFollowsIntent`、`witnessRegrantThenEnd`)。決定的な run は 4 つの module に 5 本ある。
この core の抽象化。動かない置き場所を並べていないので、`locksSame` はない (性質は、どれも、動く置き場所の中だけで言う)。移動は 1 回で、鎖と戻りはない。finalize の転送の失敗はない。読んだだけの行と書いた行を、1 つの取引に並べていない (2 つの core は別々である)。`STRIP` の印は、書いたら保存されるものとした (実装では、印を書いた unlock は、保存を待ってから答える必要がある)。

抽象化で落としたもの (読んだだけの行の core)。
時刻と lease はない (失われた終わりの先のロックが lease の期限で切れることは、M23e の `KEEP_LEASE` と M25 に任せた)。
行は 1 つで、取引は 1 つである (行ごとの記録と、2 つのシャードが互いへ運んだ記録を持つ形は、M23n が確かめた)。
unlock は、ロックを取ったシャードにだけ送る (実装の Worker は、読んだ範囲を持つシャードにも送る。送る先が増えても、終わりが早く届くだけである)。
受け取り中のシャードの再起動は入れていない (実装では、子が pull をやり直し、親は、そのときの写しからロックを載せ直す。モデルの pull の応答は 1 回きりである)。
finalize の重複した配達は、案 B の、失われた転送のやり直しでだけ起きる。
intent のある行 (取引が書いた行) は、上の 2 つめの core が見る。

### M23s `m23s_wait_on_handed.qnt` — 渡した行を、渡した側で待つ文 (未解決の問題 78 と、同じ不変条件の 2 つの形)

2026-11-24 に書いた。
実装より先に書いたモデルである (計画書の規則 3)。
設計は、[docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「渡した行を待つ文と、phase 2 の転送 (2026-11-24)」にある。

範囲の移動で行を渡すと、渡した側には、ack まで、行と intent (と行ロック) の写しが残る。
移動より前に着いた文が、渡した側で待っていることがある。
待ちの場所は 3 つあり、どれも、渡した行を相手に待ち続ける。
1 つめは、intent の決着 (`settleStep`) の繰り返しである。渡した行の写しを、自分では決着させないのに数えるので、10 回で諦めて `stuck:` で失敗する (問題 78。`test/open/settle-on-handed-intent.test.ts`)。
2 つめは、決着の手続きの中の転送である。動いていない行を読む文が、同じ取引の、動いた行の転送の答えを待ち、転送が失われると、その誤りで失敗する。
3 つめは、行の待ち (`waitForRow`) である。決まっていない取引の intent の後ろに並んだ書き込みを、渡した後は誰も起こさない (ack でも)。行ロックの写しの後ろの待ち手は、ack で起きる。
2 つめと 3 つめは、このモデルを書くときに見つけ、シミュレータで起きることを確かめた (番号はまだない)。

M5c の `resolve` は「渡した」印のない intent だけを決着させるが、決着を待つ文がない。
M23h (`readEnds`) と M23 (`yBlocks`) の読み手は、intent を移動と一緒に動かし、渡した側の写しを持たない。
M23e の待ち手 W は、写しを待ち、ack で起きる。

性質は 1 つにまとめられる。
**文は、渡した行のことでは、渡した側で待たない** (`waitsOnOwn`)。
渡した側の、渡した行の文は、どれも同期区間の入口で断られ、新しい持ち主で、届いた行と intent の上で答える。

舞台は、シャード 0、1、2 と、取引 W の決着を持つ動かない anchor、利用者の文 1 つである。
W は、0 で、動くグループ G と、動かないグループ H に intent を置いて prepare してある (`HOLD` = 0)。`HOLD` = 1 では、W は G の行のロックを持ち、新しい持ち主で終わる。
移動の列 (`ROUTE`) は、1 回、鎖 (0 → 1 → 2)、戻り (0 → 1 → 0)、HEAVY では 3 回である。
ack が遅れることと失われることは、ack の手が (いつまでも) 来ないこととして表す。活性の性質は、ack に公平性を置かない。
文は、触る行 (`ROW`) と種類 (`KIND`。読み取り時刻 T を進められない読み、最新の読み、書き込み) で分ける。
W は確定も中止もし、確定の時刻 c は T 以下か T より大きい。尋ねは、決まっていない c を T より上へ押す。
渡した側に着いた文の T は、渡した時刻 m より小さいので、c が T 以下なら、T は [c, m) にある。
新しい持ち主の、T の読みの答え (前の持ち主の土台と残した版) は、M23c と M23d が確かめたとおりとして、1 手にした。

| 規則の案 (`RULE`) | 中身 | 答えと書き込み (`m23sData`) | 失敗しない (`noMoveFail`) | 待たない (`waitsOnOwn`) | ack なしで答える (`reads`) |
|---|---|---|---|---|---|
| いまのコード | 写しを、自分の intent と同じに、決着させようとする | 正しい | 破れる (`stuck:`) | 破れる | 破れる |
| **案 a (採る)** | 決着させるのは、渡していない自分の intent だけ (`localIntents` と同じ集合) | 正しい | 守る | 守る | 守る |
| 案 b | 写しがなくなるまで、文の期限まで待ち、新しい持ち主へ行く | 正しい | 破れる (期限の後は、やり直せない) | 破れる | 破れる |
| 案 b' | 写しがなくなるまで、文の期限より短く待ち、新しい持ち主へ行く | 正しい | 守る | 破れる (渡した行の ack を待つ) | 守る (短い期限の後で) |
| 案 c | intent のある所 (新しい持ち主) で決着させ、その答えを待つ | 正しい | 破れる (転送が失われると) | 破れる (新しい持ち主の答えを待つ) | 破れる (転送が失われると。失われなければ守る) |

案 a の答えを守るのは、**同期区間の入口の、持っているかの確かめ** (`assertOwned`) である。
「渡した」印は、fence (move-start を適用して、自分のスナップショットの範囲表が区間を子に渡す) の後にだけ付くので、印のある行の文は、T に依らず、入口で断られる。
外すと、T が [c, m) の読みに、渡した側が、W を適用していない行で答える (`m23s_red_no_enter`)。

案 a だけでは足りない (`m23s_red_rule_only`)。次の 2 つも要る。

| 規則 (定数) | 中身 | 外した形 | 破れる性質 |
|---|---|---|---|
| `SETTLE_LOCAL` | 決着の手続き (読み、再駆動、表定義の適用が呼ぶもの) は、自分の intent だけを決着させ、転送しない。転送は、anchor の finalize と abort が運ぶ (M5e) | `m23s_red_today_own` (動かない行の読み)、`m23s_red_settle_fwd` | `waitsOnOwn`、`noMoveFail`、`readsOwn`、`reads` |
| `WAKE` = 渡したとき (2) か、fence (3) | 渡した行を待っている文を起こす。起きた文は、入口で断られ、新しい持ち主へ行く。2 つの形は、どちらも緑である | `m23s_red_no_wake` (いまの intent の待ち手)、`m23s_red_wake_ack` と `m23s_red_wake_ack_lock` (いまのロックの待ち手) | `waitsOnOwn`、`writes` |
| `ORPHAN_SKIP` | 再駆動も、渡した行の写しを尋ねない | `m23s_red_orphan_asks` | `noFalseTomb` (ack が記録の保持 1 時間より遅れると、確定した取引の中止の記録を、anchor に書かせる) |
| `RESETTLE` | 入口が、届いていないグループに当たって戻したら、届いた後に決着からやり直す (いまのコード) | `m23s_red_no_resettle` | `answerRight` |
| `ATOMIC` か `RECHECK` | 決着に残りがないと見てから入口までに何も挟まらないか、入口が、決着していない自分の intent を見たら戻す | `m23s_red_split_enter` (範囲が戻る列だけ) | `answerRight` |

`fewRounds`: 案 a では、1 つの決着の待ちの中で、同じ取引を決着させる回数は、1 + (範囲が戻ってきた回数) 以下である。`SETTLE_TRIES` (10) には、戻る移動が 10 回続かないかぎり届かない。`stuck:` は、症状の印として残してよい。
`noAskHanded`: 渡した行の取引を、渡した側から尋ねない (尋ねは c を押す)。

| モデル | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23s_green_snap_chain` / `_return` | `m23sSafe`、`reads` | T を進められない読み、鎖 / 戻り | 14,274 / 12,837 | No violation |
| `m23s_green_latest_chain` / `_return` | 同上 | 最新の読み | 14,368 / 12,941 | No violation |
| `m23s_green_write_chain` / `_return` | `m23sSafe`、`writes` | 書き込み | 15,267 / 13,670 | No violation |
| `m23s_green_own` / `m23s_green_own_write` | `m23sSafe`、`readsOwn` / `writes` | 動かない行の読み / 書き込み | 2,082 / 2,318 | No violation |
| `m23s_green_lock` / `m23s_green_lock_fence` | `m23sSafe`、`writes` | 行ロックの後ろ、戻り。渡したとき / fence で起こす | 1,200 / 1,212 | No violation |
| `m23s_green_fence_write` | `m23sSafe`、`writes` | 書き込み、戻り、fence で起こす | 13,682 | No violation |
| `m23s_green_recheck` / `m23s_green_recheck_write` | `m23sSafe`、`reads` / `writes` | 戻り、決着と入口の間に手が挟まる、入口が戻す | 16,059 / 16,934 | No violation |
| `m23s_green_*_return3` / `_chain3` (HEAVY) | `m23sSafe` (`reads`、`writes` も) | 移動 3 回 | 30,598 から 37,255 | No violation |
| `m23s_red_today` / `_latest` / `_write` | `m23sData` | いまのコード | 4,806 / 4,858 / 5,079 | No violation |
| `m23s_red_today` / `_write` | `noMoveFail`、`waitsOnOwn` | 同上 | 4,200、1,581 / 4,412、1,398 で反例 | 反例 |
| `m23s_red_today_own` | `noMoveFail`、`waitsOnOwn` | いまのコード、動かない行の読み、転送が失われる | 1,166、865 で反例 | 反例 |
| `m23s_red_rule_only`、`m23s_red_settle_fwd` | `waitsOnOwn`、`noMoveFail` | 案 a だけ / 決着が転送する | 1,318、1,861 / 1,413、1,857 で反例 | 反例 |
| `m23s_red_no_wake` / `_wake_ack` / `_wake_ack_lock` | `waitsOnOwn`、`writes` (時相) | 起こさない / ack で起こす (intent、ロック) | 2,141 / 2,077 / 235 で反例 | 反例 |
| `m23s_red_until_deadline` | `noMoveFail`、`waitsOnOwn`、`reads` | 案 b | 932、674 で反例 | 反例 (`m23sData` は No violation) |
| `m23s_red_bounded_wait` | `waitsOnOwn` | 案 b' | 657 で反例 | 反例 (`m23sData`、`noMoveFail`、`reads` は No violation) |
| `m23s_red_where_it_lives` / `m23s_red_where_snap` | `waitsOnOwn`、`noMoveFail` / (`noMoveFail`、`reads`、`m23sData` は No violation) | 案 c、転送が失われる / 失われない | 1,216、1,742 で反例 / 4,742 | 反例 / No violation |
| `m23s_red_no_enter` / `m23s_red_no_resettle` / `m23s_red_split_enter` | `answerRight` | 入口 / 決着のやり直し / 間の手 | 918 / 7,421 / 7,262 で反例 | 反例 |
| `m23s_red_orphan_asks` | `noFalseTomb` | 再駆動が写しを尋ねる | 1,406 で反例 | 反例 |
| `m23s_red_today` / `m23s_red_today_own` | `reads` / `readsOwn` (時相) | いまのコード | 4,806 / 2,210 | 反例 (答えない走り) |

`reads` は、ack と anchor の phase 2 に公平性を置かない (pull と受け取りは進む)。`readsOwn` は、移動も進まない走りで、動かない行の読みが答えることを言う。`writes` は、W が決まり、phase 2 が届けば、ack が来なくても、書き込みが答えることを言う。
witness は 10 種類 (11 行) で、どれも到達した (`witnessInWindow` は T が [c, m) の読み、`witnessReturned` は、戻ってきた intent を 0 で決着させる読みである)。決定的な run は 13 の module に 14 本ある (`m23s_red_today` は、`stuck:` と、ack が先に届く形)。
2026-11-24 に、TLC を 1 本ずつ、heap 2500m、worker 4 で、HEAVY も含めて流した (111 行、どれも予想どおり。1 本 13 秒ほど)。反例の状態数は、worker の数で少し変わる。

モデルにないもの。
W は 1 つで、行は 1 つずつである。時刻の値 (T、m、床、押した後の取り直し) と、期限の値 (文の 5 秒、行の待ちの 5 秒、`SETTLE_TRIES` の待ち時間) は持たない。期限は、案 b の「文の期限が来た」という手と、`TRIES` の数だけである。
前の持ち主への尋ねと、入口の尋ね直しの記録の比べ (M23g、M23p) は、1 手にした。前の持ち主の土台は、M23c が確かめた。
全表の読みは、1 行の文と同じとした (claim の全部を持っていなければ、同じ入口が断る。M23h)。
シャードの再起動、遅れた pull と ack (M5d)、取引が行を複数持つ形、待ち手が 2 人以上の順 (wound-wait)、`Reask` の回数の上限は入れていない。
W の中止した試みの後のやり直し (M24d の `KEEP_LOCKS`、M23r) と、行を渡した後の、W の unlock の転送 (M23e) は入れていない。

### M23f `m23f_statement_snapshot.qnt` — Worker の 1 つの文の要求は、どれも、その試みを計画した範囲表で区間を切る (未解決の問題 37 の続き)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「3 回目の実装の規則」にある。

取引の全表の読みは、範囲表で宛先のシャードを決め、シャードごとに、そのシャードが持つ区間 (claim) を付けた要求を並べて送る。
同じ文の中で、要求を送り直すことがある。
fresh を付けた要求が `moved at` で返ったとき (T を進める確かめの後)、応答を待つ間に並んだ別の要求が T を進めたとき (stale)、集める行の予算の取り分を超えたとき (over) の 3 つである。
範囲の移動をまたぐ取引では、T を進める確かめが `NotOwner` で断られると、取引は範囲表を取り直す (M23)。
文の途中で、取引の範囲表が替わる。
送り直す要求の claim を「いまの範囲表」で切ると、宛先は前の範囲表で決めたままなので、claim の和が文の区間を覆わない。
2 回目の実装 (main に入れていない) は、この形で、history の乱択に、全表の集計が行の一部しか返さない読みを見つけられた。

規則は 1 つである。
1 つの文の 1 回の試みは、範囲表のスナップショットを 1 つ持ち、宛先も、どの要求の claim も、そのスナップショットで決める。
取引の範囲表がそのスナップショットでなくなったら、次の要求を送る前に (最初の送信でも、送り直しでも)、試みを捨てて、文を新しい範囲表で計画し直す。
捨てた試みの答えは、1 つも使わない。

M19 との関係。
M19 の Worker は、claim を文の状態 (`askP`、`askC`) として持ち、断られた claim だけをちょうど分け直す。
区間を過不足なく覆うこと (`m19_red_gap`) と、1 つの文の答えが同じ T であること (`m19_red_mixed_t`) は、M19 が確かめている。
M19 に範囲表はなく、claim を範囲表から作り直す形も、T を進める確かめも、範囲表の取り直しもない。
M19 の規則は「claim は文のもの」で、ここで確かめるのは、範囲表から claim を作る実装が、その規則を守る条件である。
M19 にインスタンスを足すだけでは、この欠陥は書けない。

シャードは、次の約束のとおりに答えるものとして置いた (M23c と `m23h_wide_read.qnt` が確かめる)。
シャードは、要求の claim の全部を、自分のスナップショットでいま持っているときだけ答え、持っていなければ `NotOwner` で断る。
答えるのは、claim の中の行の、時刻 T の値だけである。

モデルの舞台は、シャード A、B、D と、区間 1、2、3 である。
最初の置き場所は 2 通りで (A が全部を持つ。A が区間 1 と 2、B が区間 3 を持つ)、D は文の宛先に入らない。
区間は 1 つずつ別のシャードへ動き (移動は 1 手)、別の接続の書き込みが、区間に時刻を付けて確定する。
取引は、前の文で区間 2 を読んでいて、次の文 (全表の読み) を実行する。
要求は、送る (`send`)、シャードが答える (`serve`)、Worker が受け取る (`recv`) の 3 手に分けた。
T を進める確かめは、記録した読みを取引の範囲表の持ち主へ送り、持ち主でなければ範囲表を取り直し (`advRefused`)、窓に確定がなければ T を進める (`advEnd`)。
同じ取引の別の読み (計画の途中の読み) が範囲表を取り直す手 (`otherSwap`) も置いた。

`stmtSafe` は次の 5 つである。

- `noRegionTwice`: 集めた答えに、同じ区間が 2 つない。
- `noRegionDropped`: 揃った文の答えは、どの区間も持つ。
- `readAtT`: 集めた答えは、取引の読み取り時刻 T の値である (T を進めた後も)。
- `priorHolds`: 前の文で読んだ値も、T の値である。読むだけの取引では、これと `readAtT` が直列化可能であることと同じである。
- `boundedRestarts`: 文を計画し直す回数は、移動の数以下である。

時相の性質 `stmtEnds` は、文がいつか揃うことである (Worker の手とシャードの答えに弱い公平性を置く)。
文を失敗させる手はモデルにないので、「移動で失敗しない」の中身は、答えが正しいことと、文が終わることである。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 要求の claim は、試みのスナップショットで切る (`SNAPSHOT` = 1 か 2) | `m23f_red_claim_at_send` (`SNAPSHOT` = 0。2 回目の実装) | 3 通りある。(1) 宛先が A だけで、A が `moved at` を返した後に区間 2 が D へ動く。確かめは範囲表を取り直して通らず、A へ送り直す claim は区間 1 と 3 になる。区間 2 は誰も読まない。(2) A が区間 1 と 2 を答えた後、区間 2 が B へ動く。B の `moved at` の確かめが範囲表を取り直して通り、B へ送り直す claim は区間 2 と 3 になる。区間 2 を A と B が答える。(3) A の応答を待つ間に区間 2 が D へ動き、B の `moved at` の確かめが T を進める。A の答えは古い T のものなので送り直し、その claim は区間 1 だけになる |
| 送る前の確かめは、最初の送信の前にも行う | `m23f_red_resend_only` (`SNAPSHOT` = 3) | A が区間 1 と 2 を答えた後、区間 2 が B へ動き、同じ取引の別の読みが範囲表を取り直す。B への最初の送信の claim は区間 2 と 3 になる。送り直しは 1 つもない |
| 計画し直すとき、それまでの答えを全部捨てる (`DROP_ON_RESTART`) | `m23f_red_keep_answers` | 同じ順序で、B の送信の前の確かめが計画し直すが、A の答え (区間 1 と 2) を残す。B の claim は区間 2 と 3 である |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23f_green` | `stmtSafe` | 送る前に確かめる。移動 1 回、書き込み 2 回、予算の超過 1 回、別の読みの取り直しあり | 934,584 | No violation |
| `m23f_green_plan` | `stmtSafe` | claim を試みのスナップショットで切り、計画し直すのは `NotOwner` のときだけ | 544,022 | No violation |
| `m23f_live` | `stmtEnds` (時相) | `m23f_green` と同じ | 934,584 | No violation |
| `m23f_green2` | `stmtSafe` | `m23f_green` で、移動 2 回 (HEAVY) | 28,957,615 (5 分) | No violation |
| `m23f_green_plan2` | `stmtSafe` | `m23f_green_plan` で、移動 2 回 (HEAVY) | 15,621,416 (3 分) | No violation |
| `m23f_red_claim_at_send` | `noRegionDropped` | 条件を 1 つ外す | 13,550 で反例 | 反例 |
| `m23f_red_claim_at_send` | `noRegionTwice` | 同上 | 37,771 で反例 | 反例 |
| `m23f_red_claim_at_send` | `readAtT` | 同上 | 603,005 | No violation |
| `m23f_red_resend_only` | `noRegionTwice` | 条件を 1 つ外す | 47,571 で反例 | 反例 |
| `m23f_red_keep_answers` | `noRegionTwice` | 条件を 1 つ外す | 69,101 で反例 | 反例 |

状態数は、4 workers、heap 2.5 GB で、1 本ずつ流して測った (同じ計算機で、別の `check.sh` が流れていた)。
赤の状態数は、TLC が反例を見つけるまでに数えた数で、流すたびに少し変わる。
`check.sh` の M23f の節 (HEAVY なし) は 18 件で、220 秒かかった。

witness は 5 つで、どれも `m23f_green` で到達した。

| witness | 内容 | 到達状態数 |
|---|---|---|
| `witnessRestartThenDone` | 計画し直した文が、2 つのシャードの答えで揃う | 81,212 |
| `witnessAdvancedAcrossSwap` | 範囲表を取り直した確かめが通って T が進み、文が揃う | 419,742 |
| `witnessDoneOnOldSnapshot` | 取引の範囲表が替わった後、送る要求が残っていなかったので、前のスナップショットの答えだけで揃う | 8,777 |
| `witnessFirstSendRestart` | 最初の送信の前の確かめで計画し直した文が揃う (送り直しのない道) | 29,578 |
| `witnessNotAdvanced` | T を進められなかった文が、古い T のまま、計画し直して揃う | 180,223 |

決定的な run は、`m23f_green` と `m23f_green_plan` に 1 本ずつ、`m23f_red_claim_at_send` に反例の 3 本、ほかの赤に 1 本ずつある。

わかったこと。

- 誤るのは、Worker の答えの合わせ方だけである。`m23f_red_claim_at_send` でも、シャードの答えは T の値である (`readAtT` は破れない)。読みの値を比べる検査は、落ちた行のある集計でしか気づかない。`noRegionDropped` と `noRegionTwice` は、シミュレータの試験に掛かっている全表の読みの区間の検査 (`test/sim.ts` の `checkTiling`。1 つの文にまとめた答えの claim が、1 つの範囲表で token の全体をちょうど覆うこと) が見る性質である。
- 条件の持ち方は 2 つあり、どちらも安全である。送る前に確かめて計画し直す形 (`m23f_green`) と、claim を試みのスナップショットで切って、計画し直すのをシャードの `NotOwner` に任せる形 (`m23f_green_plan`) である。後者は、取引の範囲表が替わった後も、前のスナップショットの claim を送り続けるので、シャードの約束 (claim の全部を持っていなければ断る) に頼る。
- 確かめは、送り直しの前だけでは足りない。同じ取引の別の読みが範囲表を取り直すと、送り直しが 1 つもなくても、後の最初の送信が混ざる。
- 取引の範囲表が替わっても、送る要求が残っていなければ、文は前のスナップショットの答えだけで揃ってよい。どの答えも、シャードが claim の全部を持っているときに答えたものである。
- T を進めた後に残す答えは、確かめが窓 (前の T, 新しい T] で変わっていないことを見たものだけである (M1b)。範囲表が替わらなければ、残してよい。

モデルにないもの。

- シャードの中の動き (受け取り中の待ち、渡したシャードの断り、古い読みの尋ねる列)。シャードは約束のとおりに 1 手で答える。M19、M23c、`m23h_wide_read.qnt` が扱う。
- 書く取引。溜めた書き込みの宛先の決め直し (`Txn.rehome`) と確定のやり直しは、M23 と M23b が扱う。
- 文の失敗。モデルの文は失敗しない。実装の、送り直す回数の上限 (`moved at` は 4 回、stale は 20 回) は置いていない。
- 3 回以上の移動。

### M23g `m23g_ask_then_enter.qnt` — 前の持ち主に尋ねてから同期区間に入る間に、範囲が戻ってくる (未解決の問題 37 の続き)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「3 回目の実装の規則」にある。

M23c は、尋ねる列の答えを 1 手で作った。
実装の持ち主は、尋ねる先を受け取りの記録から決めて RPC を送り、答えを待ってから、同期区間に入って自分の記録を読む。
待つ間に、範囲が別のシャードへ動いて戻ってくると (C → D → C)、戻った後の持ち主は、同期区間の入口の所有の確かめを通る。
D が受け持っていた間の確定は、持ち主の記録にも、尋ねた列の答えにもない。
確定の検証はその確定を見落とし、古い読みは、D で適用された T 以下の版を落とす。
範囲が戻ると、1 つのシャードが同じ区間を 2 度受け持つ。
M23c は、シャードの記録を確定の時刻 c で区切った (`c < up`)。
pull に乗った intent は、受け持ち始めた時刻より小さい c で適用されるので、c では、どの期間に適用した確定か分からない。

確かめた規則は 3 つである。

- `RECHECK`: 持ち主は、同期区間の入口で、尋ねたときの受け取りの記録 (区間ごとの、移動の epoch) が、いまも自分のいちばん新しい受け取りの記録であることを確かめる。違えば、いまの記録で尋ね直す。
- `HELD_WINDOW`: シャードは、変更ログの行に、適用したときの時計 (`at`) を残す。前の持ち主として答えるときは、尋ねられた移動で手放した期間に適用した確定だけを使う (土台を T まで戻すのにも、重ねる版にも)。
- `BASE_ONLY`: 前の持ち主は、T にその区間を持っていた部分には、渡した行を T まで戻した土台だけを答え、版を重ねない。重ねる版は、受け持ち始める前の c で適用した版 (M23d の残した版) で、時刻を持たない土台に勝つので、土台にある新しい確定を隠す。

モデルの舞台は、行 k が 1 つと、シャード P、C、D である。
k の範囲は、`SHAPE` の順に動く (0: P → C → P → C。1: P → C → D。2: P → C → D → C)。
移動は `pull` (手放す) と `recv` (受け取る) の 2 手で、時計は 1 つである。
書き手 W は autocommit で、Y は 2 相の取引である (intent は pull に乗り、phase 2 は、そのときの持ち主に届く)。
取引 X は、`MODE` 0 なら読むだけで、T を決めた後に k を T で読む。`MODE` 1 なら、k を読んで書き、確定の検証 (窓 (T, ∞)) を受ける。
持ち主は、尋ねる (`xAsk`)、答えが届く (`xAnswer`)、同期区間に入る (`xEnter`) の 3 手で答える。
尋ねる列の答えは 1 手で作るが、尋ねた後のいつでも作れる。

`m23gSafe` は次の 6 つである。

- `readConsistent`: 答えた読みは、時刻 T の、確定した版のうちいちばん新しいものである。
- `serializable`: 確定した X の書き込みの前に、X が読んだ後の別の取引の確定はない。
- `placementIndependent`: X が失敗するのは、読んだ行が読んだ後に別の取引に書かれたか、その行に別の取引の intent があったときだけである。
- `answerStable`: 同じ受け取りの記録についての、尋ねる列の答えは、作る時点に依らない。
- `boundedReasks`: 尋ね直す回数は、移動の数以下である。
- `boundedRefusals`: X が `NotOwner` で断られる回数は、移動の数以下である。

時相の性質 `xEnds` は、X がいつか確定するか失敗することである (X の手、`recv`、Y の phase 2 に弱い公平性を置く)。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 入口で受け取りの記録を確かめる (`RECHECK`) | `m23g_red_no_recheck` (読み) | Y が P で prepare し、X が T = 1 を決める。範囲と intent が C へ動き、C が P に尋ねる (答えは最初の行)。答えを待つ間に、範囲と intent が P へ戻り、Y が c = 1 で P に適用され、範囲が C へ戻る。C は、前の答えに自分の版を重ねて、最初の行を答える。T = 1 の値は Y である |
| 同上 | `m23g_red_no_recheck_validate` (確定の検証) | X が T = 0 で読む。範囲が C へ動き、C が P に (0, 1] を尋ねる。答えを待つ間に、範囲が P へ戻り、W が c = 3 で確定し、範囲が C へ戻る。C の記録にも、前の答えにも W はなく、X が確定する |
| 同上 | `m23g_red_no_recheck_d` | 同じ形で、範囲が D を回って戻る (P → C → D → C) |
| 受け持った期間で区切る (`HELD_WINDOW`) | `m23g_red_no_window` | X が T = 0 を決める。範囲が C へ動いて W1 が確定し、P へ戻って W2 が確定し、C へ戻る。P は、最初の期間の行 (最初の行) を、自分の変更ログの全部で T まで戻すので、W2 の before-image (W1) を答える。同じ問いの答えが、尋ねる時点でも変わる (`answerStable`) |
| T に持っていた部分は土台だけ (`BASE_ONLY`) | `m23g_red_held_overlaid` | Y の intent が C へ動き、c = 1 (C の到着の m = 2 より小さい) で適用される。W1 が c = 3 で C に確定し、X が T = 3 を決める。範囲が D へ動く。D に尋ねられた C は、T = 3 に持っていたので土台は W1 だが、残した版 Y (c = 1) も答え、D は、時刻のない土台より Y を新しいと見る |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23g_green_read` | `m23gSafe` | 読むだけの X。P → C → P → C。書き手 W 2 つと Y | 80,863 | No violation |
| `m23g_green_validate` | `m23gSafe` | 読んで書く X。同じ舞台 | 72,302 | No violation |
| `m23g_green_read_d` | `m23gSafe` | 読むだけの X。P → C → D → C | 75,715 | No violation |
| `m23g_green_validate_d` | `m23gSafe` | 読んで書く X。P → C → D → C | 67,506 | No violation |
| `m23g_forward_no_recheck` | `m23gSafe` | 入口の確かめなし。範囲は戻らない (P → C → D)。読むだけの X | 14,784 | No violation |
| `m23g_forward_no_recheck_validate` | `m23gSafe` | 同上、読んで書く X | 13,757 | No violation |
| `m23g_live` | `xEnds` (時相) | 読むだけの X。P → C → P → C。書き手 Y | 6,721 | No violation |
| `m23g_red_no_recheck` | `readConsistent` | 条件を 1 つ外す | 1,870 で反例 | 反例 |
| `m23g_red_no_recheck_validate` | `serializable` | 同上 | 699 で反例 | 反例 |
| `m23g_red_no_recheck_d` | `serializable` | 同上 | 916 で反例 | 反例 |
| `m23g_red_no_window` | `readConsistent` | 条件を 1 つ外す | 1,870 で反例 | 反例 |
| `m23g_red_no_window` | `answerStable` | 同上 | 1,233 で反例 | 反例 |
| `m23g_red_held_overlaid` | `readConsistent` | 条件を 1 つ外す | 5,540 で反例 | 反例 |

`check.sh` の M23g の節は 23 件で、185 秒かかった (測り方は M23f と同じ)。

witness は 4 つで、どれも到達した。

| witness | インスタンス | 内容 | 到達状態数 |
|---|---|---|---|
| `witnessReasked` | `m23g_green_read` | 尋ねてから入るまでに範囲が戻り、尋ね直して読みに答える | 3,558 |
| `witnessOverlaidAfterReask` | `m23g_green_read` | 尋ね直した答えが、ほかのシャードが受け持っていた間に、受け持ち始める前の c で適用された版である | 28,207 |
| `witnessThreeHops` | `m23g_green_read` | 3 つの期間をさかのぼる読み | 12,494 |
| `witnessConflictAfterReask` | `m23g_green_validate` | 尋ね直した確かめが、ほかの期間の確定を見つけて、X が競合で失敗する | 4,608 |

決定的な run は、`m23g_green_read` と `m23g_green_validate` に 1 本ずつ (尋ね直す順序)、`m23g_red_no_recheck`、`m23g_red_no_recheck_validate`、`m23g_red_no_window`、`m23g_red_held_overlaid` に反例の 1 本ずつがある。

わかったこと。

- 入口の確かめが要るのは、範囲が前の持ち主へ戻るときだけである。戻らなければ (P → C → D)、持ち主でなくなったシャードは入口で `NotOwner` を返し、確かめがなくても破れない (`m23g_forward_no_recheck`)。本番の入口 (Autoscaler と `/admin/split`) は、範囲を持たないシャードしか子にしないので、範囲は戻らない。戻す移動を作る入口を足すなら、この確かめが先に要る。
- 比べるのは、受け取りの記録の同一性 (区間ごとの、移動の epoch) である。記録の数や、いちばん新しい到着の m ではない。
- 同じ受け取りの記録についての答えは、いつ作っても同じである (`answerStable`)。前の持ち主の、終わった期間の記録は変わらないからで、M23c が尋ねる列を 1 手にした前提は、期間で区切れば成り立つ。区切らなければ成り立たない (`m23g_red_no_window`)。
- 確かめ (確定の検証と refresh) の尋ねる列は、期間で区切らなくてよい。前の持ち主が数えるのは、実際に確定した書き込みで、後の期間のものを数えても、窓の中の確定であることは変わらない。期間で区切らなければならないのは、古い読みの土台と重ねる版である。
- 重ねる版を「受け持ち始める前の c で適用した版」に限ると (M23d)、T に持っていた部分に重ねてはならない。土台の時刻は分からないからである。

モデルにないもの。

- 変更ログの切り詰め (M23c と M23d が扱う)。
- 尋ねる列の、シャードごとの手。答えは 1 手で作る (`answerStable` が、作る時点に依らないことを確かめる)。
- 全表の範囲 (複数のグループ)。受け取りの記録は、区間ごとに比べる (`m23h_wide_read.qnt`)。
- 受け取りの記録の選び方。範囲は 1 本の道を動くので、尋ねられたシャードの記録は、移動の順で決まる。時刻で選ぶ規則は M23b (`m23b_live_red_cycle`) が確かめた。
- 4 回以上の移動、時計のずれ。

### M23h `m23h_wide_read.qnt` — シャードの全表の読み。要求の claim の行だけを、時刻 T の値で答える (未解決の問題 37 の続き)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「3 回目の実装の規則」にある。

M23f は、Worker の側の規則を確かめ、シャードについては、次の約束を置いた。
シャードは、要求の claim の全部を、自分のスナップショットでいま持っているときだけ答え、持っていなければ `NotOwner` で断る。
答えるのは、claim の中の行の、時刻 T の値だけである。
M23h は、シャードがこの約束を守る条件を確かめる。
M23c の古い読みは、グループ 1 つ、claim なしで確かめた。
全表の読みは、複数のグループにまたがり、グループごとの到着を引かないので、閾値は範囲の床になる。

確かめた規則は 5 つである。

- `OWN_WHOLE`: シャードは、claim の全部を自分のスナップショットで持っていなければ、`NotOwner` で断る (M18、M19 と同じ)。
- `BY_CLAIM`: 答えるのは、claim の中の行だけである。本体の表にある行でも、claim の外の行と、もう自分のものでない行 (送り出して ack を待つ行、変更ログの before-image で戻った、渡した行) は答えない。Worker の範囲表のほうが新しいと、claim は、シャードが自分のスナップショットで持つ区間より狭い。
- `SPLIT`: 受け取った側は、claim を受け取りの記録ごとに分ける。記録ごとに、T が範囲の床より小さければ、その記録の渡した側に尋ね、床より前の c で自分が適用した版 (残した版) を重ねる。床以上なら、自分の行を、自分の変更ログで T まで戻す。
- `WAIT`: 受け取った側は、claim が受け取り中の範囲に掛かるなら、受け取り終える (範囲の床が決まる) まで待ってから答える。
- `PARENT_ANSWERS`: 送り出している側は、claim が送り出している範囲に掛からなければ、断らずに答える。

モデルの舞台は、シャード P (親) と C (子) と、区間 1、2、3 である。
区間 3 は P に残り、区間 1 と 2 は C へ動く。
`SCENE` 0 は 1 回の移動で 2 つの区間が動き (区間ごとに `pull`、`recv`、`ack`。全部届いたら `finish` で範囲の床が決まる)、`SCENE` 1 は 2 回の移動で 1 つずつ動く (受け取りの記録が 2 つになり、範囲の床が違う)。
Meta が move-start を記録し (`start`)、親がそれを適用して範囲を止める (`fence`)。
親は、move-start を適用するまで、自分のスナップショットでは範囲を持っていて、書き込みも受ける。
時計は 1 つである。
読みは 1 つで、宛先のシャード、claim (区間の任意の集まり)、T (今の時計以下) を任意に選ぶ。
Worker の範囲表は、古くても新しくてもよい。
前の持ち主の答えは、渡した行を、自分の変更ログで T まで戻したものである (M23c、M23g)。

`m23hSafe` は次の 4 つである。

- `answersClaim`: 答えは、claim の区間をちょうど持つ (claim の外の区間がなく、claim の区間が欠けない)。
- `answersAtT`: 答えた区間の値は、時刻 T の値である。
- `answeredOwned`: 答えたシャードは、答えた時点で、claim の全部を自分のスナップショットで持っている。
- `neverMigrating`: シャードは、移動の途中であることを理由に、読みを断らない。

時相の性質 `readEnds` は、読みが、いつか答えられるか `NotOwner` で断られることである (移動の手と、シャードの答えに、弱い公平性を置く)。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 答える行を claim で絞る (`BY_CLAIM`) | `m23h_red_ignore_claim` | 2 通りある。(1) Meta が move-start を記録し、親はまだ適用していない。新しい範囲表の Worker が、親に区間 3 だけを聞く。親は、本体の表の 3 つの行を全部答える (子も、区間 1 と 2 を答える)。(2) 親が区間 1 を渡して本体の表から消した後、区間 1 の確定より前の T の読みが、変更ログの before-image で区間 1 の行を戻し、答えに入れる |
| claim の全部を持たなければ断る (`OWN_WHOLE`) | `m23h_red_partial` | 親が move-start を適用した後、古い範囲表の Worker が、親に全部を聞く。親は区間 3 だけを答える (M18 の `m18_red_partial_answer` と同じ欠陥) |
| claim を受け取りの記録ごとに分ける (`SPLIT` = 0) | `m23h_red_newest_floor` (`SPLIT` = 1) | 区間 1 が動き (床 2)、子が区間 1 に時刻 3 で書き、区間 2 が動く (床 5)。T = 3 の claim {1, 2} を、いちばん新しい床 5 で決めて、区間 1 も親に尋ねる。親の渡した行に、子の書き込みはない |
| 同上 | `m23h_red_oldest_floor` (`SPLIT` = 2) | 区間 1 が動き (床 2)、親が区間 2 に時刻 3 で書き、区間 2 が動く (m = 4、床 5)。T = 2 の claim {1, 2} を、いちばん古い床 2 で決めて、区間 2 も自分の行で答える。受け取った行は、時刻 3 の書き込みを持つ |
| 受け取り終えるまで待つ (`WAIT` = 1) | `m23h_red_no_wait` (`WAIT` = 2) | 区間 1 だけが届いた子が、claim {1, 2} に答える。区間 2 の行がない |
| 同上 | `m23h_red_child_migrating` (`WAIT` = 0。前のコード) | 受け取り中の子が migrating で断る。答えは誤らないが、移動だけで文が失敗する |
| 送り出している親も答える (`PARENT_ANSWERS`) | `m23h_red_parent_migrating` (前のコード) | 送り出している親が、残る区間だけの claim も migrating で断る |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23h_green` | `m23hSafe` | 1 回の移動で区間 1 と 2 が動く。書き込み 2 回 | 319,397 | No violation |
| `m23h_green2` | `m23hSafe` | 2 回の移動で、区間 1、区間 2 の順に動く。書き込み 2 回 | 399,094 | No violation |
| `m23h_live` | `readEnds` (時相) | 1 回の移動。書き込み 1 回 | 43,538 | No violation |
| `m23h_red_ignore_claim` | `answersClaim` | 条件を 1 つ外す | 518 で反例 | 反例 |
| `m23h_red_partial` | `answersClaim` | 同上 | 549 で反例 | 反例 |
| `m23h_red_newest_floor` | `answersAtT` | 同上 | 124,810 で反例 | 反例 |
| `m23h_red_oldest_floor` | `answersAtT` | 同上 | 141,575 で反例 | 反例 |
| `m23h_red_no_wait` | `answersAtT` | 同上 | 547 で反例 | 反例 |
| `m23h_red_child_migrating` | `neverMigrating` | 同上 | 708 で反例 | 反例 |
| `m23h_red_parent_migrating` | `neverMigrating` | 同上 | 519 で反例 | 反例 |

`check.sh` の M23h の節は 21 件で、126 秒かかった (測り方は M23f と同じ)。

witness は 4 つで、どれも到達した。

| witness | インスタンス | 内容 | 到達状態数 |
|---|---|---|---|
| `witnessSplitAnswer` | `m23h_green2` | 子が、1 つの claim の中で、ある区間は親に尋ね、別の区間は自分の行で答える | 96,615 |
| `witnessWaitedThenAnswered` | `m23h_green` | 子が、受け取り終えるのを待ってから答える | 51,374 |
| `witnessParentDuringMove` | `m23h_green` | 親が、送り出している途中に、残る区間の claim に答える | 903 |
| `witnessNarrowClaim` | `m23h_green` | 親が、まだ適用していない move-start を知っている Worker の、狭い claim に答える | 485 |

決定的な run は、`m23h_green` に 2 本 (狭い claim と、子の待ち)、`m23h_green2` に 1 本 (claim を記録ごとに分ける)、`m23h_red_ignore_claim` に 2 本、ほかの赤 (migrating の 2 つを除く) に 1 本ずつある。

わかったこと。

- 「claim の中の行だけを答える」1 つが、3 つの場面を覆う。Worker の範囲表のほうが新しいとき、送り出して ack を待つ行が本体の表に残っているとき、渡した行が変更ログの before-image で戻るときである。絞るのは、行を T まで戻した後である。
- 子の待ちは、答えを誤らせない。待たずに答える形が誤るのは、全表の読みが、まだ届いていないグループを名指しして引き取れないからである。受け取り終えれば、範囲の床が決まり、届かなかったグループは行がないと分かる。
- 閾値は、受け取りの記録ごとに決める。claim に 1 つの閾値を使うと、どちらに寄せても誤る (新しい床に寄せれば子の書き込みを落とし、古い床に寄せれば、受け取った行で答える)。ただし、いまの Meta は、範囲を持つシャードを子にする移動を断るので (`child-owns`)、シャードが持つ区間は、1 つの受け取りの記録のものである。`SCENE` 1 の形 (`m23h_green2` と、`SPLIT` の 2 つの赤) は、その決まりを緩めたときの規則である。
- 親と子が migrating で断る前のコードは、答えを誤らないが、移動だけで文を失敗させる。断らずに答えるための条件は、上の 5 つで足りる。

モデルにないもの。

- intent と、尋ねる列が 2 段以上になる形 (M23c、M23b)、範囲が前の持ち主へ戻る形 (M23g)。
- 行のないグループ (M23c の `m23c_green_empty`)、変更ログの切り詰め。
- 子の待ちの上限。実装は移動を 8 回まで待つ。移動が進まなければ、読みは移動の誤りで失敗する。モデルは、移動の手に公平性を置いて、待ちが終わることだけを確かめる。
- piece に分けて動くテナント (M18、M19)。モデルの区間は、まるごと動く。
- 時計のずれ。読みの時刻でシャードの時計を進めることは、M19 の `noWriteBelowRead` が確かめている。

### M23i `m23i_guard_across_move.qnt` — 取引が読んだ表を DROP する前の確かめを、範囲の移動をまたいで通す (未解決の問題 37 の続き)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「3 回目の実装の規則」にある。

取引の中で表を作り直すとき、DROP は、写す取引が古い表を読んだ後に、別の接続がその表へ書いていないことを確かめる (M14、M21 の DROP の場面)。
DROP の prepare が表を書き込み禁止にし、シャードは prepare を適用した後で、読んだ範囲に、読んだ時刻より後の変更がないかを答える。
写す取引が読んだ後に、読んだ範囲が別のシャードへ動いていると、いまのコードは、確かめを読んだシャードへ送り、渡したシャードが `NotOwner` で断って、DROP が競合になる。
答えは誤らないが、移動だけで DROP が失敗する (規則 4)。
M21 の DROP の場面 (`m21_green_drop`、`m21_guard_green`) に移動はなく、M23 と M23b の確定の検証は、この入口を通らない。

規則は、確定の検証と同じである。

- `REHOME`: Worker は、読んだ範囲を、DROP の範囲表 (prepare の epoch のスナップショット) の持ち主へ分け直して送る。prepare から commit までの間は移動が開かない (M21) ので、この範囲表は変わらない。
- `ASK`: 持ち主は、prepare を適用した後で、読んだ時刻が受け持ち始めた時刻より前なら、前の持ち主に (読んだ時刻, 到着の m] を尋ねる。
- `OWN_FROM_T`: 持ち主は、自分の記録を、読んだ時刻から確かめる。到着の m からではない。

モデルは、M21 の `m21_guard_core` の DROP の進み (prepare の記録、シャードの適用、確かめ、commit の記録、期限切れ) に、移動を 1 回足したものである。
古い表の行のグループが 1 つあり、シャード P から C へ動く (`pull` と `recv`。prepare の前だけ)。
時計は 1 つである。
写す取引の確定の検証は、M23 の規則で正しく答えるものとして 1 手にした。
別の接続の書き込みは、autocommit の W (2 回まで) と、2 相の Y である。
確かめは、送る (`gSend`)、前の持ち主が答える (`gAnswer`)、持ち主が同期区間に入る (`gEnter`) の 3 手に分けた。

`m23iSafe` は次の 3 つである。

- `noLostWrite`: DROP が commit されたなら、写す取引が読んだ後の、別の接続の確定はない。
- `guardHolds`: 持ち主が「変わっていない」と答えた後、commit までの間に、読んだ範囲は変わらない。
- `placementIndependent`: DROP が abort になるのは、読んだ後に別の接続の確定があったときか、期限が切れたときだけである。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 確かめを、いまの持ち主へ送る (`REHOME`) | `m23i_red_no_rehome` (いまのコード) | 写す取引が P で読んで確定し、範囲が C へ動く。確かめは P へ行き、P が `NotOwner` で断って、DROP が abort になる。別の接続は何も書いていない (`placementIndependent`)。書き込みは失わない (`noLostWrite` は破れない) |
| 持ち主が、前の持ち主に尋ねる (`ASK`) | `m23i_red_no_ask` | 写す取引が読んだ後、W が P で確定し、範囲が C へ動く。C の記録に W はなく、DROP が commit される |
| 持ち主が、自分の記録を読んだ時刻から確かめる (`OWN_FROM_T`) | `m23i_red_from_arrival` | 写す取引が確定した後、Y が P で prepare する。intent が pull に乗り (m = 3)、C が c = 2 で適用する。C は自分の記録を m から見るので、Y を見ない。P の記録にも Y はなく、DROP が commit される |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23i_green` | `m23iSafe` | 規則のとおり。書き手 W 2 つと Y | 5,681 | No violation |
| `m23i_red_no_rehome` | `placementIndependent` | 条件を 1 つ外す | 411 で反例 | 反例 |
| `m23i_red_no_rehome` | `noLostWrite` | 同上 | 4,491 | No violation |
| `m23i_red_no_ask` | `noLostWrite` | 条件を 1 つ外す | 2,246 で反例 | 反例 |
| `m23i_red_from_arrival` | `noLostWrite` | 条件を 1 つ外す | 4,486 で反例 | 反例 |

witness は 3 つで、どれも `m23i_green` で到達した。

| witness | 内容 | 到達状態数 |
|---|---|---|
| `witnessDroppedAcrossMove` | 写す取引が読んだ後に範囲が動き、持ち主が前の持ち主に尋ねて、DROP が commit される | 2,708 |
| `witnessRefusedByFormerOwner` | 移動の前に、読んだシャードで確定した書き込みを、前の持ち主への尋ねが見つけて、DROP が abort になる | 2,404 |
| `witnessRefusedByCarriedIntent` | pull に乗った intent を、持ち主が受け持ち始める前の c で適用した確定を、持ち主の確かめが見つけて、DROP が abort になる | 3,920 |

決定的な run は、`m23i_green` に 2 本 (移動をまたいで DROP が通る順序と、前の持ち主への尋ねが W を見つける順序)、各赤に反例の 1 本がある。

わかったこと。

- この入口に要る規則は、確定の検証 (M23 の `m23_red_prepare_alone`、`m23_red_child_from_arrival`) と同じ 2 つと、Worker が確かめの宛先を決め直すことである。新しい仕組みは要らない。
- 尋ねてから同期区間に入るまでに、受け取りの記録は変わらない。prepare から commit までの間は移動が開かないからである。M23g の入口の確かめは、ここでは働かないが、同じ入口を通るので、外さない。
- 持ち主が prepare を適用してから確かめること、intent の決着を待つこと、commit が禁止の唯一の終わり方であることは、M21 が外して確かめている (`m21_red_drop_check_early`、`m21_red_drop_no_drain`、`m21_red_drop_untied`)。ここでは設計どおりに固定した。

モデルにないもの。

- 移動と表定義の遷移が重なること (M21 の `m21_red_ddl_during_move`、`m21_red_move_during_ddl`)。
- 読んだ範囲の一部だけが動くこと、2 回以上の移動 (尋ねる列は M23b)。
- 時計のずれ。確かめが比べる時刻 (読んだ時刻であって、確定の時刻ではない) は、M21 の `m21_guard_red_commit_ts` が確かめている。

### M23j `m23j_ddl_retained_images.qnt` — 残した行イメージと表定義の変更。表ごとの epoch の下で、古い読みが表定義の変更をまたぐ (未解決の問題 37 と 53 の境目)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「3 回目の実装の規則」にある。

古い読み (M23c) のために、シャードは行イメージを 2 か所に残す。
渡した行 (前の持ち主が、手放した区間の行を残す) と、残した版 (持ち主が、受け持ち始める前の c で適用した確定の after-image を残す。M23d) である。
どちらも、表定義の変更の前の形のイメージであり得る。
変更ログの行イメージも前の形だが、これは表定義の変更の床が守る。床より前の T の読みは、前の形の before-image を新しい形の表に戻すことになるので、断る (M24 の `m24_floor`)。
2 回目の実装 (main に入れていない) は、床を緩めた。
変更ログに確定のないシャードは、表定義の変更の commit を適用しても床を上げない。
分割で生まれた子が、生まれたときに表定義の記録を全部適用して床を上げ、生まれる前の T の読みを、どれも断ったからである。
緩めた後は、残したイメージに、床を通らずに届く読みがある。

表定義の版の規則は M24 のものを、次の形で置いた。
表は読みの epoch を持ち、その表の読みが返すものを変える DDL の commit でだけ進む。
要求は、計画が頼る表の epoch を運ぶ。
シャードは、要求のほうが新しければ commit を適用してから答え、古ければ断る。
取引の読み取り時刻 T は、計画の epoch と別に決まる。
DDL の後の計画の取引が、シャードが commit を適用した時刻より小さい T を持つ道は 2 つある。
T は、取引の最初の読みを受けたシャードの時計なので、時計のずれだけで起きる。
まだ何も読んでいない取引は、T を決めた後で文が古い表定義で断られると、新しい表定義へ移って、同じ T で文をやり直す (`test/ddl-old-reads.ts` の乱択が作る形)。
モデルの T は、今の時計以下の任意の値である。

確かめた規則は 3 つである。

- `RESHAPE`: シャードは、表定義の変更の commit を、本体の表と同じ書き込みで、渡した行と残した版にも当てる (RENAME TO は名前を付け替え、DROP TABLE は行を消し、ADD COLUMN は既定の値を足す)。
- `CHAIN_EPOCH`: 持ち主から前の持ち主への尋ねも、計画が頼る表の epoch を運ぶ。前の持ち主は、Worker の要求と同じく、自分が古ければ commit を適用してから答え、要求が古ければ断る。
- `FLOOR`: commit を適用したシャードが、その表の床を置く値。1 は 2 回目の実装の規則で、変更ログにその表の確定がなければ置かず、あれば適用した時刻に置く。3 は、変更ログにあるその表の確定の時刻の最大に置く (なければ置かない)。0 (いつも、適用した時刻) と 2 (置かない) は赤である。

床を見るのは、行を T まで戻すシャードである。
前の持ち主は、尋ねられたらいつも見る。
本体の表の読みは、T より後の確定があるときだけ見る。
古い読みの持ち主は、その区間の行を戻さない (残した版を重ねるだけ) ので、見ない。

モデルの舞台は、表 A の行が 1 つと、シャード P、C である。
行は P から C へ動くことがある (`pull` と `recv`)。
DDL は 1 つで、`KIND` で選ぶ。RENAME TO (1)、DROP TABLE の後に同じ名前で CREATE TABLE (2)、ADD COLUMN (3) である。
DDL は、Meta が prepare を記録し、各シャードが (intent を決着させてから) 適用して書き込みを止め、Meta が commit を記録し、各シャードが commit を、それぞれの時刻に適用する。
移動と DDL の遷移は重ならず (M21)、子は、行を受け取るときに、親の表定義に追いつく。
書き手 W は autocommit で、持ち主の行を、シャードのいまの表定義で書く。
Y は、DDL の前に P で prepare する 2 相の取引で、intent は pull に乗り、持ち主が受け持ち始める前の c で適用することがある。
取引 X は読むだけで、計画の epoch (DDL の commit の前か後) と T を決め、行を 1 回読む。
行イメージ、変更ログの行、確定した版は、形の印 (前か後か) を持つ。RENAME TO では、名前の違うイメージは、読みに見つからない。作り直しでは、後の計画が読むのは新しい表で、前の表の行は 1 つも見えてはならない。

不変条件は 5 つである。`m23jSafe` は初めの 4 つで、`m23jExact` は、それに `floorNeeded` を足したものである。

- `readAtT`: 答えた読みは、X の計画の表の、時刻 T の値である。
- `noRestoreAcross`: 表定義の変更の前の形の before-image を、後の形の計画の読みに戻さない (逆も)。
- `imagesMatch`: 読みに使った残したイメージの形は、X の計画の形である。
- `staleOnlyAfterCommit`: 計画が古いという理由で断られるのは、DDL の commit の前の計画が、commit の後に読んだときだけである。
- `floorNeeded`: 床が読みを断るのは、その読みが、計画と違う形の before-image を戻すことになるときだけである。

| 条件 (定数) | 外したインスタンス | 反例 |
|---|---|---|
| 残したイメージに変更を当てる (`RESHAPE`)。RENAME TO | `m23j_red_no_reshape_rename` | 行が C へ動いた後で RENAME TO が commit される。P は変更ログに確定がないので床を置かず、渡した行は前の名前のままである。DDL の後の計画の、移動の前の T の読みを C が P に尋ね、P は後の名前の行を見つけず、行なしと答える |
| 同上。作り直し | `m23j_red_no_reshape_recreate` | 同じ順序で、消した表の渡した行が P に残る。新しい表の読みに、前の表の行が出てくる |
| 同上。残した版 | `m23j_red_no_reshape_kept` | Y の intent が pull に乗り、C が受け持ち始める前の c で適用する。RENAME TO の後、C が重ねる版は前の名前のままで、見つからない |
| 同上。ADD COLUMN | `m23j_addcol_no_reshape` | 答えは変わらない (`readAtT` は破れない)。短いイメージの残りの列は既定の値になるからである。破れるのは `imagesMatch` だけである |
| 尋ねが表の epoch を運ぶ (`CHAIN_EPOCH`) | `m23j_red_no_chain_epoch` | 2 通りある。(1) C は commit を適用したが、P はまだである。DDL の後の計画の読みを C が P に尋ね、P は前の名前の行しか持たない。(2) P は commit を適用したが、C はまだである。commit の前の計画の読みを C が受け、P は、付け替えた行しか持たない |
| 床を置く (`FLOOR` ≠ 2) | `m23j_red_no_floor` | W が前の形で確定する。RENAME TO の後、DDL の後の計画の、W より前の T の読みが、W の before-image (前の形) を戻す (M24 の `m24_floor_red_no_floor` と同じ欠陥) |

床の置き方は、答えを誤らせないが、断る読みを変える。

| `FLOOR` | インスタンス | `m23jSafe` | `floorNeeded` | 断る読み |
|---|---|---|---|---|
| 0 (いつも、適用した時刻) | `m23j_always_rename` | 破れない | 破れる | 変更ログに確定のないシャード (行を受け取って生まれた子、確定せずに渡した前の持ち主) も、適用した時刻より前の T を断る。床を置かなかった前の持ち主が古い読みに答える道 (`witnessFormerBelowApply`) は、この形にはない |
| 1 (確定がなければ置かない。2 回目の実装) | `m23j_green_rename` ほか | 破れない | 破れる | 変更ログに確定のあるシャードが、前の形の最後の確定から、適用までの間の T を断る。戻す before-image は、後の形のものだけである |
| 3 (確定の時刻の最大) | `m23j_exact_rename`、`m23j_exact_recreate` | 破れない | 破れない | 前の形の before-image を戻すことになる読みだけ |

| インスタンス | 性質 | 定数 | 到達状態数 (distinct) | 結果 |
|---|---|---|---|---|
| `m23j_green_rename` | `m23jSafe` | RENAME TO。`FLOOR` = 1。書き手 W 2 つ、変更ログの切り詰め 1 回 | 34,871 | No violation |
| `m23j_green_rename_y` | `m23jSafe` | 同上で、書き手 Y も | 181,766 | No violation |
| `m23j_green_recreate` | `m23jSafe` | 作り直し。書き手 W 2 つと Y、切り詰め 1 回 | 181,766 | No violation |
| `m23j_green_addcol` | `m23jSafe` | ADD COLUMN。同じ書き手 | 181,766 | No violation |
| `m23j_exact_rename` | `m23jExact` | RENAME TO。`FLOOR` = 3。書き手 W 2 つ、切り詰め 1 回 | 34,711 | No violation |
| `m23j_exact_recreate` | `m23jExact` | 作り直し。`FLOOR` = 3。書き手 W 2 つと Y、切り詰め 1 回 | 180,356 | No violation |
| `m23j_always_rename` | `m23jSafe` | RENAME TO。`FLOOR` = 0 | 32,849 | No violation |
| `m23j_always_rename` | `witnessFormerBelowApply` | 同上 | 32,849 | No violation (届かない) |
| `m23j_always_rename` | `floorNeeded` | 同上 | 2,915 で反例 | 反例 |
| `m23j_green_rename` | `floorNeeded` | `FLOOR` = 1 | 4,454 で反例 | 反例 |
| `m23j_red_no_reshape_rename` | `readAtT` | 条件を 1 つ外す | 11,254 で反例 | 反例 |
| `m23j_red_no_reshape_recreate` | `readAtT` | 同上 | 8,332 で反例 | 反例 |
| `m23j_red_no_reshape_kept` | `readAtT` | 同上 (`FLOOR` = 3、書き手 Y だけ) | 956 で反例 | 反例 |
| `m23j_addcol_no_reshape` | `readAtT` | 同上 (ADD COLUMN) | 4,620 | No violation |
| `m23j_addcol_no_reshape` | `imagesMatch` | 同上 | 3,653 で反例 | 反例 |
| `m23j_red_no_chain_epoch` | `readAtT` | 条件を 1 つ外す | 6,253 で反例 | 反例 |
| `m23j_red_no_floor` | `noRestoreAcross` | 条件を 1 つ外す | 2,157 で反例 | 反例 |

`check.sh` の M23j の節は 30 件で、267 秒かかった (測り方は M23f と同じ)。

witness は 5 つで、どれも到達した。

| witness | インスタンス | 内容 | 到達状態数 |
|---|---|---|---|
| `witnessHandedAcrossDdl` | `m23j_green_rename` | DDL の後の計画の古い読みが、変更を当てた渡した行で答えられる | 8,061 |
| `witnessKeptAcrossDdl` | `m23j_green_rename_y` | 同上、残した版で | 84,328 |
| `witnessFormerBelowApply` | `m23j_green_rename` | 床を置かなかった前の持ち主が、自分が commit を適用した時刻より前の T の古い読みに答える | 5,128 |
| `witnessStaleAtFormerOwner` | `m23j_green_rename` | commit の前の計画の読みを、commit を適用していない持ち主が受け、適用した前の持ち主が断る | 6,870 |
| `witnessFloorRefuses` | `m23j_exact_rename` | 前の形の before-image を戻すことになる読みを、床が断る | 2,131 |

決定的な run は、`m23j_green_rename` に 2 本 (渡した行で答える順序と、この規則に残る要らない断り)、`m23j_exact_rename` に 1 本、`m23j_red_no_chain_epoch` に 2 本、ほかの赤と `m23j_addcol_no_reshape`、`m23j_always_rename` に 1 本ずつある。

わかったこと。

- 床を緩める規則 (変更ログに確定がなければ置かない) は、表ごとの epoch の下でも、答えを誤らせない。ただし、2 つの条件に頼る。残したイメージに表定義の変更を当てることと、前の持ち主への尋ねが表の epoch を運ぶことである。床を緩める前は、床が、残したイメージに届く読みを先に断っていたので、どちらも表に出なかった。
- 残したイメージで答えを変えるのは、RENAME TO と DROP TABLE である。ADD COLUMN は答えを変えない。答えを比べる乱択の検査は、ADD COLUMN の当て忘れを見つけられない (行イメージの形の検査だけが見る)。
- 前の持ち主が、要求より先に commit を適用していることがある。そのとき、持ち主が受けた古い計画の読みは、前の持ち主が断る。これは、頼る表を変える DDL が、計画の後に commit されたときだけに起き、置き場所では決まらない (`staleOnlyAfterCommit`、`witnessStaleAtFormerOwner`)。
- 床を、適用した時刻ではなく、変更ログにあるその表の確定の時刻の最大に置けば (`FLOOR` = 3)、床は、前の形の before-image を戻す読みだけを断る。2 回目の実装の規則は、その特別な場合 (確定がなければ置かない) である。適用した時刻に置く形では、DDL の後の計画の取引が、commit を適用したばかりのシャードを読むと、T より後の確定が 1 つでもあれば、T が適用の時刻より小さいので断られ、T を進める確かめに回る。M24 の `m24_floor` は適用した時刻を床にしているので、この選び方は持ち主の判断が要る (設計の文書の「持ち主の判断が要ること」)。

モデルにないもの。

- 表が 2 つ以上あること。表ごとの床と、関係のない表の DDL が読みを断らないことは、M24 の `m24_floor` が確かめている。ここでは、表は 1 つである。
- 同じシャードの、ほかの行。実装の本体の表の読みは、シャードのどの行でも、T より後の確定があれば床を見る。
- prepare でも epoch が進む形 (段 3 の実装)。M24 の規則 (commit だけで進む) を置いた。
- 2 回以上の移動、範囲が前の持ち主へ戻る形 (受け持った期間は M23g)。
- 取り消された DDL、2 つ以上の DDL。

### M23j2 `m23j2_floor_scope.qnt` — 表定義の変更の床の範囲と、床に断られた後の読み取り時刻 (未解決の問題 37 と 53 の境目。M23j の続き)

2026-11-18 に書いた。
不変条件 E の実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「不変条件 E の実装 (2026-11-18)」にある。

3 回目の実装の 2 つ目の切れ (不変条件 B、C、D) は、残した行イメージに表定義の変更を当てる規則 (M23j の `RESHAPE`) を入れる前に、古い読みの答える経路を開けた。
そこで、渡した行か残した版を持つシャードは、表の形を変える commit を適用したときに、その表の床を適用した時刻に置いた (イメージの床)。
ほかのシャードの床は、変更ログにあるその表の確定の時刻の最大 (`m23j_exact_*`) である。
この床は、そのシャードの、その表の読みの全部に掛かり、イメージを使わない読みと、T を進める確かめも断った。
その切れは、M23j に答えのない 2 つの問いを残した (設計の文書の「モデルに尋ねたいこと」の 1 と 4)。
このモデルは、その 2 つに答える。
M23j と M23f の本体を写し、定数を足した (M23l と同じ作り方。Quint は、取り込んだ module の手を差し替えられない)。

1 つ目の本体 `m23j2_core` (M23j の写し) に足した定数は、次のとおりである。

| 定数 | 意味 |
|---|---|
| `FLOOR` = 4 | 床をシャードごとに混ぜる。床を 2 つに分けて持つ。`floor` は変更ログの床 (`FLOOR` = 3 と同じ値)、`imgFloor` はイメージの床で、commit を適用したときに渡した行か残した版を持っていれば、適用した時刻に置く (`ccc1c85` の `applyStep`)。ほかの `FLOOR` では `imgFloor` は 0 のままで、M23j と同じである |
| `SCOPE` | 床を見る読み。0 は、どの読みも、そのシャードの 2 つの床の大きいほうを見る (`ccc1c85`)。1 は、イメージの床をイメージで答える読みだけが見る。前の持ち主は 2 つの床を、持ち主は尋ねた部分にイメージの床を、自分の行を戻す読みは変更ログの床だけを見る |
| `OWNER_CHECK` | 持ち主が、尋ねた部分に自分の床を見る (`ccc1c85` の `assertReadable`)。M23j の持ち主は見ない |
| `FORMER_CHECK` | 前の持ち主が、尋ねられたときに自分の床を見る。M23j の前の持ち主はいつも見る。false は赤 (欠陥のスイッチ `formerSkipsFloor`) |
| `ROWS0` | 行が初めに P にあるか。M23j では、いつもある。ないと、Y が行を作り、P はその行を渡した行として持たない (グループに行のない intent だけが運ばれる形)。P がイメージを持たないので、イメージの床は、持ち主の残した版にしか届かない |

2 つ目の本体 `m23j2_retake_core` (M23f の写し) に足したものは、次のとおりである。

| 足したもの | 意味 |
|---|---|
| シャードの床 `fl` と手 `raise(d)` | シャード d の、表の形を変える commit が、`fl(d)` をその時刻に上げる。シャードは、`fl(d)` より小さい T の読みを `read too old: moved at fl(d)` で断る (`K_FLOOR`)。T を進める確かめも、窓の下限が、記録した区間の持ち主の床より小さければ通らない (実装の refresh の床の確かめ)。`FLOORS_N` は上げる回数の上限 |
| Worker の扱い | `K_FLOOR` を、fresh を付けて送った要求なら moved at と同じに扱う (T を進める確かめを始め、進めても進められなくても送り直す。`Txn.call`)。fresh を付けずに送った要求の `K_FLOOR` は、文の失敗である |
| `RETAKE` | 文の失敗の代わりに T を取り直す (答えと、この文の記録した読みを捨て、T を今の時計にして計画し直す)。0 はいまのコード (失敗する)、1 は取引がこの文の前に何も読んでいないとき (`PRIOR` が空) だけ取り直す、2 は赤 (前の文で読んだ取引も、確かめずに取り直す) |

足した不変条件は、`boundedRetakes` (取り直す回数は床を上げた回数以下)、`pristineNeverFails` (何も読んでいない取引の文は、床で失敗しない) で、`retakeSafe` は M23f の `stmtSafe` と `boundedRetakes`、`retakeGreen` はそれと `pristineNeverFails` である。
読むだけの取引では、`readAtT` と `priorHolds` が直列化可能であることと同じである (M23f)。
時相の性質は、`stmtEnds` (文はいつか揃うか失敗する) と `stmtAnswers` (文はいつか揃う) である。

写しの確かめ。M23j と同じ定数にした `m23j2_calib_rename` は 34,871 状態、`m23j2_calib_exact` は 34,711 状態で、M23j の `m23j_green_rename` と `m23j_exact_rename` と同じである。床を上げない `m23j2_retake_calib` は 934,584 状態で、M23f の `m23f_green` と同じである。

2026-11-18 に、TLC (heap 2.5 GB、3 workers) で流した。load average は 7 前後だった。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23j2_mixed_rename`、`m23j2_mixed_recreate`、`m23j2_mixed_addcol` | `m23jSafe` | 各 361,418 | 問い (1) の前半。イメージに変更を当てない形で、床をシャードごとに混ぜる (`FLOOR` = 4、`SCOPE` = 0、持ち主も前の持ち主も見る)。書き手 W 2 つと Y、切り詰め 1 回、行が初めにある形とない形 |
| green | `m23j2_scope_rename`、`m23j2_scope_recreate`、`m23j2_scope_addcol` | `m23jSafe` | 各 361,418 | 問い (1) の後半。イメージの床を、イメージで答える読みにだけ掛ける (`SCOPE` = 1) |
| red | `m23j2_scope_red_owner_skips` | `readAtT` | 2,060 で反例 | 同上で、持ち主が尋ねた部分に自分の床を見ない。Y が P に行を作る intent を置き、intent だけが C へ運ばれ、C が受け持ち始める前の c で適用する (残した版)。RENAME TO の後、P は渡した行を持たないので床を置かず、C が重ねる版は前の名前のままで見つからない |
| red | `m23j2_mixed_red_owner_skips` | `readAtT` | 2,060 で反例 | 同上を、混ぜた形 (`SCOPE` = 0) で |
| red | `m23j2_mixed_red_former_skips` | `readAtT` | 6,258 で反例 | 前の持ち主が床を見ない。渡した行が前の名前のままで見つからない |
| witness | `m23j2_mixed_rename` | `witnessImageFloorRefuses` | 40,791 | イメージの床だけが読みを断る (変更ログの床だけなら答えた)。`ccc1c85` の、前は答えた読みが断られる形 |
| witness | `m23j2_scope_rename` | `witnessOwnBelowImageFloor` | 125,847 | イメージの床を持つシャードが、自分の行を戻す読みに、その床より前の T で答える |
| green | `m23j2_mixed_rename` | `witnessOwnBelowImageFloor` | 361,418 | 混ぜた形では、その読みも断られる (届かない) |
| green | `m23j2_exact_rename_y`、`m23j2_exact_addcol` | `m23jExact` | 各 360,712 | 不変条件 E の形。イメージに変更を当て (`RESHAPE`)、尋ねが表の epoch を運び (`CHAIN_EPOCH`)、床はどのシャードも変更ログの床 (`FLOOR` = 3) で、見るのは行を戻すシャードだけ (持ち主は尋ねた部分に見ない)。書き手 W 2 つと Y、行が初めにある形とない形。M23j の `m23j_exact_rename` (W だけ) と `m23j_exact_recreate` (W と Y) の残りの種類である |
| red | `m23j2_red_former_skips_floor` | `noRestoreAcross` | 6,935 で反例 | 前の持ち主が、渡した行を戻すときに床を見ない (`formerSkipsFloor`)。W が P で前の形で確定し、範囲が C へ動き、RENAME TO の後、W より前の T の読みを C が P に尋ねる。P は W の before-image (前の形) で、渡した行を戻す |
| red | `m23j2_red_former_skips_floor_recreate` | `readAtT` | 6,267 で反例 | 同上、作り直し。消した表の行の before-image が、新しい表の古い読みに出てくる |
| witness | `m23j2_exact_rename_y` | `witnessKeptAcrossDdl` | 132,694 | DDL の後の計画の古い読みが、変更を当てた残した版で答えられる |
| witness | `m23j2_exact_rename_y` | `witnessHandedAcrossDdl` | 43,677 | 同上、渡した行で (HEAVY) |
| witness | `m23j2_exact_addcol` | `witnessFloorRefuses` | 9,559 | 前の形の before-image を戻すことになる読みは、床が断る |
| green | `m23j2_exact_rename_y` | `witnessImageFloorRefuses` | 360,712 | 不変条件 E の形では、イメージの床がない (届かない。HEAVY) |
| green | `m23j2_retake_green` | `retakeGreen` | 3,352,632 | 問い (4)。何も読んでいない取引 (`PRIOR` が空) は、文の失敗の代わりに T を取り直す。シャード 2 つ (A が区間 1 と 2、B が区間 3)、移動 1 回、書き込み 1 回、床を上げる 2 回 |
| green | `m23j2_retake_seen` | `retakeSafe` | 2,812,349 | 同上で、前の文で区間 2 を読んだ取引は、取り直さずに失敗する |
| red | `m23j2_retake_today` | `pristineNeverFails` | 306,879 で反例 | いまのコード (`RETAKE` = 0)。A が T で答えた後、B と A の床が上がる。B の断りで T を進める確かめを始めるが、A の床が窓の下限より大きいので通らず、fresh を外す。fresh なしで送り直した要求を B が床で断り、何も読んでいない取引の文が失敗する。`retakeSafe` は破れない (3,186,783、HEAVY) |
| red | `m23j2_retake_red_seen` | `priorHolds` | 131,119 で反例 | 前の文で区間 2 を読んだ取引も、確かめずに取り直す。区間 2 が書かれた後、B が床で断り、取引は T を取り直す。前の文の値は、取り直した T の値ではない |
| witness | `m23j2_retake_today` | `witnessAdvancedPastFloor` | 315,945 | 床に断られた文が、取り直さずに、T を進める確かめで、後の T で揃う |
| witness | `m23j2_retake_green` | `witnessRetook` | 1,698,060 | 床に断られた文が、T を取り直して揃う (HEAVY) |
| witness | `m23j2_retake_seen` | `witnessFloorFails` | 79,032 | 前の文で読んだ取引の文は、床で失敗し得る (HEAVY) |
| live | `m23j2_retake_green` | `stmtAnswers` | 3,352,632 | 何も読んでいない取引の文は、いつか揃う (187 秒、HEAVY) |
| live | `m23j2_retake_seen` | `stmtEnds` | 2,812,349 | 文は、いつか揃うか失敗する (164 秒、HEAVY) |
| green | `m23j2_retake_green_wide` | `retakeGreen` | 24,695,868 | M23f の場面 (置き場所 2 通り、移動 1 回、書き込み 2 回、予算の超過 1 回、別の読みの取り直し) に、床を 1 回足す (321 秒、HEAVY) |
| green | `m23j2_retake_seen_wide` | `retakeSafe` | 19,601,045 | 同上で、前の文で読んだ取引 (260 秒、HEAVY) |

決定的な run は、`m23j2_mixed_rename` (`ccc1c85` の形が、変更ログの床だけなら答えた読みを断る)、`m23j2_scope_red_owner_skips`、`m23j2_red_former_skips_floor`、`m23j2_retake_today`、`m23j2_retake_green`、`m23j2_retake_red_seen` に 1 本ずつある。
`check.sh` の M23j2 の節 (HEAVY なし) は、TLC 21 件と `run` の試験 6 モジュールで、324 秒かかった (TLC は heap 2.5 GB、3 workers。乱択の検査と並べて流した)。反例の状態数は、TLC の worker の進み方で、流すたびに少し変わる (上の表は 1 回目の数)。
HEAVY=1 のときだけ流すもの: 写しの確かめ 3 つ、`_recreate` の 2 つ、`m23j2_retake_today` の `retakeSafe`、上の表で HEAVY と書いた witness と活性、M23f の場面 (置き場所 2 通り、予算の超過 1 回、別の読みの取り直し) に床を 1 回足した `m23j2_retake_green_wide` の `retakeGreen` と `m23j2_retake_seen_wide` の `retakeSafe`。

わかったこと。

- 問い (1)。イメージに変更を当てない形でも、床をシャードごとに混ぜた形 (`ccc1c85`) と、イメージの床をイメージで答える読みにだけ掛ける形は、どちらも `m23jSafe` を破らない。ただし、どちらも、持ち主が尋ねた部分に自分のイメージの床を見ることに頼る (`m23j2_scope_red_owner_skips`、`m23j2_mixed_red_owner_skips`)。前の持ち主は、行のないグループの intent だけを渡すと、イメージを持たないので床を置かず、持ち主の残した版を守るのは持ち主の床だけになる。イメージの床をイメージで答える読みにだけ掛ければ、自分の行を戻す読みは、イメージの床より前の T でも答える (`witnessOwnBelowImageFloor`)。
- 不変条件 E の規則 (`RESHAPE` と `CHAIN_EPOCH`) があれば、イメージの床は要らない。床は、どのシャードも変更ログの床だけで、見るのは行を T まで戻すシャード (前の持ち主と、自分の行を戻す読み) だけでよい (`m23j2_exact_*` の `m23jExact`。M23j の `m23j_exact_*` と合わせて、3 つの種類のどれも、書き手 Y を入れて確かめた)。前の持ち主が床を見なければ、答えを誤る (`m23j2_red_former_skips_floor`)。
- 問い (4)。床に断られた後に T を動かしてよいのは、2 つの場合だけである。T を進める確かめ (refresh) が通ったとき (いまのコードの moved at の扱い。どの取引でも安全)。または、取引がまだ何も読んでいないとき (`RETAKE` = 1。T を取り直すのは、取引を後で始めたのと同じである)。前の文で読んだ取引が確かめずに取り直すと、直列化可能でなくなる (`m23j2_retake_red_seen`)。いまのコードでは、確かめが通らないと、何も読んでいない取引の文も床で失敗し得る (`m23j2_retake_today`)。
- 実装では、イメージの床を外すと、生成器 7 の seed 1 から 1,200 の 3,600 の実行で、T を進められる読み手が床で失敗したものは 0 だった (確かめが通らない形に届かない)。そこで、`RETAKE` = 1 の Worker の手は入れていない (設計の文書の「不変条件 E の実装」の「残したもの」)。

モデルにないもの。

- 尋ねが 2 段以上になる形 (前の持ち主が、さらに前の持ち主に尋ねる)。M23j も M23j2 も、前の持ち主は最初からの持ち主である。実装の前の持ち主は、さらに尋ねる部分にも、いつも床を見る (狭めていない)。
- 表が 2 つ以上あること、取り消された DDL、2 つ以上の DDL (M23j と同じ)。
- 2 つ目の本体のシャードの床は、区間ごとではなく、シャードごとである。床の値は、上げた時刻で、変更ログの確定とは結んでいない。

### M23k `m23k_rehome_writes.qnt` — 取引が溜めた書き込みと savepoint を、範囲の移動をまたいで、いまの持ち主へ送る (未解決の問題 37 の続き。Worker 側の残り)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「Worker 側の残り (2026-11-17)」の 1 にある。

取引の書き込みは、COMMIT まで Worker に溜まり、溜める鍵は、文を答えたシャードである (`Txn.buffer(shard, change)`)。
不変条件 A の実装は、読んだ範囲を、確かめと確定に送るときに、いまの持ち主へ分け直すが、溜めた書き込みは分け直さない。
取引の範囲表を取り替えるとき (`Txn.follow`) に、書いた行が動いていれば、競合で断る (`Txn.assertInPlace`)。
そのため、書いた行が分割で動くと、誰も書いていなくても、取引は失敗する (未解決の問題 57、`test/rebuild-across-split.test.ts`)。
baton で組み立て直した取引 (`Txn.load`) は、follow を通らずに、いまの範囲表を持つので、断らずに、新しい持ち主へ送る文の overlay から、自分の書き込みを落とす (未解決の問題 49)。
M23 と M23b の書く取引は、書き込みを 1 つの行で確かめただけで、溜める鍵も savepoint も持たない。

決めた規則は、条件 3 つの積である。

| 条件 (定数) | 決定 | 外したインスタンス | 破れる不変条件 |
|---|---|---|---|
| `KEYS` = 1 | 溜めた書き込みは、行ごとに 1 つだけ持ち、鍵にシャードを入れない。宛先は、使うたびに、その使いのスナップショットで引く (文の overlay は文の試みの、確定の参加者は確定の試みのスナップショット)。savepoint の写しと baton の書き出しも、行ごとの集まりを写す | `m23k_red_today` (0。いまのコード)、`m23k_red_today_baton` (0)、`m23k_red_no_buffer_check` (0 から、不変条件 A の溜める前の確かめを外す)、`m23k_red_commit_only` (2。確定のときだけ分け直す)、`m23k_red_at_follow` (3。取り替えるときに分け直す) | `failsOnlyOnConflict` (0)、`ownWritesSeen` (baton、確かめなし、2、3)、`writeOnce` (2、3。HEAVY) |
| `KEEP_SINCE` | 分け直した書き込みの確かめの下限 (`since`。楽観では T) は変えない | `m23k_red_since` (分け直した時刻から確かめる) | `serializable` |
| `OWN_ABORTED` | 範囲の移動で断られた確定のやり直しの prepare は、同じ取引の、中止と決まった前の試みの intent を、競合に数えない (M24d と同じ規則) | `m23k_red_own_intent` | `failsOnlyOnConflict` |

シャードごとに溜める形 (`KEYS` が 1 でない) は、不変条件 A の溜める前の確かめ (`BUFFER_CHECK`。応答を待つ間に取引の範囲表が替わっていたら、溜めずに試みを捨てる) を持つものとして置いた。決めた形は、その確かめを持たずに確かめた。
シャードは、約束のとおりに答えるものとして置いた (M23、M23b、M23c が確かめる)。
持ち主は、時刻 T の読みに、移動をまたいでも T の値で答え、確定の検証の窓が移動をまたげば、前の持ち主の記録も合わせて確かめる。
`OLD_SHARD` は、いまのシャードで、受け持ち始めた時刻より前の T の読みと、下限の確かめを断る。

舞台は、シャード A と B、行 1 と 2 (最初は両方 A か、1 が A で 2 が B) である。
行は 1 つずつ、もう一方のシャードへ動く (移動は 1 手。時計を 1 つ進める。移動は 2 回まで)。
別の接続の autocommit の書き込みが、intent のない行を 1 増やして確定する (1 回)。
取引は楽観の取引 1 件で、T は始めの時刻である。
文は「行 r を 1 増やす」で、r の持ち主に、自分の書き込みを overlay に付けて読み、答えに 1 を足した値を溜める (文は 2 つまで)。
`SAVEPOINT` と `ROLLBACK TO` を 1 回ずつ、baton の組み立て直し (`reload`) を 1 回使える。
取引の範囲表は、文が `NotOwner` で断られたとき、ほかの道 (`swapOther`: T を進める確かめが通った、計画の途中の読みが断られた、並んだ別の文が取り替えた) で、確定が断られたときに取り替わる。
確定は、参加者ごとの prepare と、anchor の決着 (`decide`) と、後から届く abort (`clear`) に分けた。
中止した試みの intent は、行と一緒に、範囲の移動で運ばれる。

| 不変条件 | 意味 |
|---|---|
| `ownWritesSeen` | 文の答えは、T の値に、取引のいまの書き込みを重ねたものである (SQLite で、同じ接続の書き込みが見えること) |
| `writeOnce` | 確定したとき、取引が書いた行のどれにも、取引の書き込みがちょうど 1 つあり、その値は、T の値に取引の増分を足したものである。巻き戻した書き込みは確定しない |
| `serializable` | 確定した取引の書いた行は、T より後に別の接続に書かれていない (失われた更新がない) |
| `failsOnlyOnConflict` | 取引が失敗するのは、別の接続が、取引の書いた行を T より後に書いたときだけである (分割だけでは失敗しない) |
| `boundedRetries` | 確定をやり直す回数は、移動の数以下である |
| `rehomeSafe` | 上の 5 つの論理積。`rehomeSafeOld` は、`failsOnlyOnConflict` を除いたもので、いまのシャードの下で確かめる |

時相の性質 `txnEnds` は、COMMIT を送った取引が、いつか確定するか失敗することである (Worker の手とシャードの手に弱い公平性)。

2026-11-17 に、TLC (heap 2.5 GB、3 workers) で流した。ほかの作業が並んで動き、load average が 9 前後の計算機で測った。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23k_green` | `rehomeSafe` | 435,224 | 決めた規則。置き場所 2 通り、移動 2 回、別の接続の書き込み 1 回、文 2 つ、savepoint、baton |
| green | `m23k_today_shard` | `rehomeSafeOld` | 298,522 | 決めた規則と、いまのシャード。答えは誤らない |
| red | `m23k_today_shard` | `failsOnlyOnConflict` | 7,220 で反例 | 同上。移動より前に書いた行の確定を、新しい持ち主が `read too old` で断る |
| red | `m23k_red_today` | `failsOnlyOnConflict` | 13,295 で反例 | いまのコード。行 1 を書いた後に B へ動き、次の文が `NotOwner` で断られ、取り替えるところが競合で断る (問題 57) |
| red | `m23k_red_no_buffer_check` | `ownWritesSeen` | 9,427 で反例 | いまのコードから、不変条件 A の溜める前の確かめ (`Txn.wrote` の `assertCurrent`。スイッチ `claimAtSend` と `recheckResendsOnly` が外す) を外す。行 1 の文の応答を待つ間に、行 1 が動いて範囲表が取り替わる。応答の書き込みは A の鍵で溜まり、B への次の文の overlay にない。いまのコードは、溜めずに試みを捨てる |
| red | `m23k_red_today_baton` | `ownWritesSeen` | 7,346 で反例 | いまのコード。行 1 を書いた後に動き、baton で組み立て直した取引の文が、B で自分の書き込みを見ない (問題 49) |
| red | `m23k_red_commit_only` | `ownWritesSeen` | 28,663 で反例 | 確定のときだけ分け直す。取り替えた後の B への文の overlay が、A に溜めた書き込みを落とす |
| red | `m23k_red_at_follow` | `ownWritesSeen` | 41,474 で反例 | 取り替えるときに分け直す。savepoint の写しと baton の 2 つの道が、溜めたシャードの鍵を残す (run が 2 本。遅れた応答は、溜める前の確かめが捨てる) |
| red | `m23k_red_since` | `serializable` | 74,071 で反例 | 分け直した書き込みを、分け直した時刻から確かめる。T より後、移動より前に A で書かれた行 1 を、B での確定が上書きする |
| red | `m23k_red_own_intent` | `failsOnlyOnConflict` | 6,520 で反例 | 行 1 が A、行 2 が B。A が ok と答えた後、行 2 が A へ動き、B が `NotOwner` で断る。やり直しの prepare が、A に残った行 1 の自分の intent で断る |
| live | `m23k_green` | `txnEnds` | 435,224 | COMMIT を送った取引は終わる |

witness は 6 つで、どれも `m23k_green` で到達した。

| witness | 内容 | 到達状態数 |
|---|---|---|
| `witnessTwoFates` | 動いた行と動かない行を書き、2 つのシャードで確定する | 224,304 |
| `witnessLateCommit` | 範囲表が替わった後に届いた応答の書き込みで、確定する | 46,863 |
| `witnessRollbackAcross` | `ROLLBACK TO` で戻した書き込みの行が動いていて、確定する | 105,247 |
| `witnessOwnCleared` | 範囲の移動で断られた確定を、前の試みの intent を消してやり直し、確定する | 357,620 |
| `witnessReload` | baton の組み立て直しの後で、動いた行の書き込みで確定する | 38,270 |
| `witnessConflictAcross` | 前の持ち主での、T より後、移動より前の別の接続の書き込みを、新しい持ち主の検証が見つけ、取引は競合で失敗する | 33,988 |

`check.sh` の M23k の節 (HEAVY なし) は 26 件 (TLC 17 と `run` の試験 9 モジュール) で、239 秒かかった。
HEAVY=1 のときだけ流すもの: `m23k_red_today` の `rehomeSafeOld` (緑、112,626。いまのコードは、baton を使わなければ、答えを誤らない。断るだけである)、`m23k_red_commit_only` と `m23k_red_at_follow` の `writeOnce` (赤、92,241 と 236,575)、witness の `witnessRehomedCommit` (42,186) と `witnessCarried` (393,352。前の試みの intent が、範囲の移動で運ばれた後で、確定する)。
決定的な run は、`m23k_green` に 2 本 (問題 57 の形と、遅れた応答)、`m23k_green_one` に 1 本 (やり直しが自分の intent を消す)、`m23k_red_at_follow` に 2 本、ほかの赤に 1 本ずつある。

わかったこと。

- 溜めた書き込みの宛先は、どこか 1 か所で分け直せば足りる、というものではない。使う場所が 5 つある (次の文の overlay、確定の参加者、savepoint への巻き戻し、範囲表が替わった後に届いた応答、baton の組み立て直し)。確定のときだけ分け直すと overlay で、取り替えるときに分け直すと savepoint への巻き戻しと baton で、自分の書き込みが落ちる (届いた応答は、不変条件 A の溜める前の確かめが捨てる。その確かめを外すと、そこでも落ちる)。行ごとに持てば、分け直す手そのものがなくなる。
- 確定の参加者の 1 つが範囲の移動で断った試みは、ok と答えた参加者に intent を残す (abort は後から届く)。やり直しは中身が違うので別の 2PC の ID になり、いまの `validate` は、それを別の取引の intent として断る。いまのコードでも、読んだ範囲だけが動いた確定のやり直しで起き得る (決まった順の再現はない)。
- いまのシャードの下でも、規則は答えを誤らない。移動より前に書いた行の確定は、新しい持ち主が断るので、問題 57 の再現は、不変条件 B と D の後で通る。
- シャードごとに溜める形は、範囲表が替わった後に届いた応答の書き込みを、溜める前の確かめ (不変条件 A) で捨て、文を計画し直す。行ごとに溜める形には、その確かめは要らない (`m23k_green` は確かめなしで緑。あっても安全で、往復が 1 つ増えるだけである)。

モデルにないもの。

- 悲観の取引と行ロック。書き込みの下限は F になり、同じ規則で確かめる。ロックを運ぶこと (M23e) と、やり直しの間ロックを守ること (M24d の `KEEP_LOCKS`) は、それぞれのモデルが扱う。
- 1 つの文の、複数の要求 (M23f)。文の要求は 1 つである。
- 読んだだけの範囲。書いた行の確かめが、その行の読みを兼ねる。読んだ範囲の分け直しは、M23f と M23i が扱う。
- 3 つ以上のシャード、行 3 つ以上、取引 2 件、RPC の喪失と再送。

### M23o `m23o_rehome_locked_reads.qnt` — ロックを取って読んだ範囲と溜めた書き込みを、範囲の移動をまたいで、いまの持ち主へ移して続ける (不変条件 F の Worker の側。未解決の問題 37 の続き)

2026-11-18 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「不変条件 F の残り (2026-11-18)」にある。

シャードは行ロックを行と一緒に運ぶ (M23e、M23n) が、取引そのものは、分割の後に続けられない。
Worker が範囲表を取り替えるとき (`Txn.follow`)、ロックを取って読んだ範囲 (since のある範囲) が動いていれば、競合で断るからである (`Txn.assertInPlace`)。
再現は `test/locked-read-commit-across-split.test.ts` である。
M23e の Worker は、移動を知らず、移動の後も働いて確定するものとして置いた。M23k は書き込みを分け直すが、行ロックを持たない。

| 条件 (定数) | 決定 | 外したインスタンス | 破れる不変条件 |
|---|---|---|---|
| `REFUSE` = false | 範囲表を取り替えるとき、ロックを取って読んだ範囲が動いていても断らない | `m23o_red_today` (いまのコード) | `outcomeSame`、`failsOnlyOnConflict` |
| `AT_USE` | 範囲と溜めた書き込みは、記録したシャードのまま持ち、使うたびに、その使いの範囲表で分け直す (M23k の `KEYS` = 1) | `m23o_red_at_follow` (取り替えるときにだけ分け直す。`ROLLBACK TO` が戻した書き込みが残る) | `outcomeSame` |
| `SINCE` = 0 | 分け直しても since を変えない (M23k の `KEEP_SINCE`) | `m23o_red_since_t` (1。since を落とし、シャードが T から確かめる)、`m23o_red_since_now` (2。分け直した時刻から) | `outcomeSame` (1)、`serializable` (2) |
| `TARGETS` = 0 | 延長と unlock の宛先から、ロックを取ったシャードを外さない (1: 新しい持ち主を足すのも安全) | `m23o_red_replace_targets` (2。親を新しい持ち主で置き換える) | `stmtKeeps` |
| `CHECK` = 1 | 新しい持ち主は、窓 (since, いま] を確かめ、受け持ち始める前の部分を前の持ち主に尋ねる。運ばれたロックは求めも信じもしない | `m23o_red_own` (0。自分の記録だけ)、`m23o_red_trust_lock` (2。ロックがあれば尋ねない)、`m23o_red_need_lock` (3。ロックを求める) | `serializable` (0、2)、`outcomeSame` (3) |

シャードの側は、M23e の 6 つの規則のとおりに固定した。
移動は 1 回 (P から C へ) で、1 刻みの中で終わり、転送は M23e と同じく手の中で済ませる。
取引 (悲観、`BEGIN IMMEDIATE`) は、x をロックを取って読み (`readX`。2 回まで)、読んだ値から x を書き (`writeX`)、別のシャードで働き (`stmtY`)、`SAVEPOINT` と `ROLLBACK TO` を 1 回ずつ使い (どちらも lease を延ばす。写すのは書き込みだけで、`Txn.rollbackTo` と同じく、読んだ範囲は戻さない)、COMMIT か ROLLBACK する。
T は取引の最初の文の時刻で、最初の文が `stmtY` なら、x を読む時刻 F より前になる。
M の Worker は、x の文が `NotOwner` で断られたとき、確定が断られたとき、ほかの道 (`swapOther`。T を進める確かめ) で、範囲表を取り替える。fence の後なら、pull の応答が飛んでいる間にも取り替わる。
COMMIT の試みは、取引の範囲表 1 つで、参加者と分け直す先を決める (M23f)。`NotOwner` なら、取り直した範囲表で試み全体を計画し直す。
故障は P の再起動 1 回と、取引を放っておくこと (lease が切れる) である。
刻みは lease のためだけにあり、同じ刻みの中の、記録と W の書き込みの前後は、記録ごとの印で持つ。

| 不変条件 | 意味 |
|---|---|
| `serializable` | x の値は、確定した書き込みの数と同じである (失われた更新がない) |
| `noWriteBetween` | 確定した取引が最初に x を読んでから COMMIT までの間に、ほかの接続は x を書いていない |
| `lockProtects` | 持ち主に取引のロックがある間は、x は、そのロックを取った後に、ほかの接続に書かれていない |
| `stmtKeeps`、`idleLoses`、`endReleases`、`movedNoWorse` | M23e と同じ。再起動のある走りでも |
| `failsOnlyOnConflict` | 取引が失敗するのは、ほかの接続が、取引が最初に x を読んだ後に x を書いたときだけである |
| `locksSame`、`outcomeSame` | 故障のない走りで。`outcomeSame` は、W の結果、取引の結果、読み直した値を比べる |
| `m23oSafe` | 上の 10 個の論理積 |

2026-11-18 に、M23n と同じ計算機と設定で流した。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23o_green` | `m23oSafe` | 511,632 | 決めた規則。P の再起動 1 回 |
| red | `m23o_red_today` | `outcomeSame` | 1,074 で反例 | いまのコード。x を P で読み、範囲が C へ動き、読み直しが `NotOwner` で断られ、取り替えるところが競合で断る (再現と同じ形) |
| red | `m23o_red_own` | `serializable` | 12,606 で反例 | 取引を放っておき、lease が切れ、W が P で書き、範囲が動く。C は自分の記録だけで確かめ、取引が W を上書きする |
| red | `m23o_red_trust_lock` | `serializable` | 23,960 で反例 | 同じ順序で、取引が読み直してロックを取り直し、取り直したロックが運ばれる。C はロックを信じて尋ねない |
| red | `m23o_red_need_lock` | `outcomeSame` | 5,770 で反例 | lease が切れ、誰も書かずに範囲が動く。C にロックがないので、分割した置き場所でだけ断る |
| red | `m23o_red_since_t` | `outcomeSame` | 7,910 で反例 | 取引の最初の文が別の行で、W が x を書いた後に、取引が x をロックを取って読む。since を落とした範囲を、C が T から確かめ、W を競合に数える |
| red | `m23o_red_since_now` | `serializable` | 11,819 で反例 | `m23o_red_own` と同じ順序。分け直した時刻から確かめ、W を見落とす |
| red | `m23o_red_at_follow` | `outcomeSame` | 102,562 で反例 | x を書いた後の SAVEPOINT の写しが P のまま残り、`ROLLBACK TO` で戻した書き込みの COMMIT が P に断られる |
| red | `m23o_red_replace_targets` | `stmtKeeps` | 18,460 で反例 | fence の後に取り替え、応答が飛んでいる間の延長が C に直に行き、届いたロックが最初の lease で切れる |

witness は 6 つで、どれも `m23o_green` で到達した。

| witness | 内容 | 到達状態数 |
|---|---|---|
| `witnessRehomedCommit` | P で読み、範囲が動き、C で読み直して確定する。W はどちらの置き場所でも SQLITE_BUSY | 13,355 |
| `witnessWriteRehomed` | 移動の前に溜めた書き込みが、C へ分け直されて確定する | 8,355 |
| `witnessAskFinds` | C が、前の持ち主に尋ねて、受け持ち始める前の W を見つけ、COMMIT が競合になる (分割しない置き場所と同じ) | 29,052 |
| `witnessIdleCommits` | lease の切れた取引が、C にロックがなくても、誰も書いていなければ確定する | 14,555 |
| `witnessRestored` | `ROLLBACK TO` が P の書き込みに戻し、COMMIT がそれを C へ分け直して確定する | 203,834 |
| `witnessFlightRollback` | 新しい範囲表を知った取引の、pull の応答が飛んでいる間の ROLLBACK の後に、W がどちらの置き場所でも書く | 4,702 |

HEAVY=1 のときだけ流すもの: `m23o_green_extend` の `m23oSafe` (緑、510,664。取り替えるときに、宛先に新しい持ち主を足す形)、`m23o_red_replace_targets` の `endReleases` (緑、79,678。unlock は範囲を記録した親にも行くので届く) と `outcomeSame` (赤、21,726)。

`check.sh` の M23n と M23o の節 (HEAVY なし) は、合わせて 54 件 (TLC 36 と `run` の試験 18 モジュール) で、538 秒かかった (3 workers、heap 2.5 GB、load average 7 から 8)。
決定的な run は、`m23o_green` に 2 本 (再現の形と、前の持ち主に尋ねて見つける形)、ほかの赤に 1 本ずつある。

わかったこと。

- 断らずに分け直せば、取引は分割をまたいで続き、結果は分割しない置き場所と同じである (`m23o_green` の `m23oSafe`)。要るのは、新しい持ち主が、窓を since から始めて、受け持ち始める前の部分を前の持ち主に尋ねることで、シャードはもうそうしている (`windowsOf` と `checkAsks`)。Worker に残るのは、`assertInPlace` の範囲の条件と、`rehomeSpans` の、since のある範囲を読んだシャードに残す分岐である。
- 運ばれたロックは、新しい持ち主の確かめの代わりにならず、条件にもならない。信じると、lease の切れた後に書かれ、取り直されたロックが運ばれた形で、最初の読みの後の書き込みを見落とす。求めると、lease の切れた取引が、誰も書いていなくても、分割した置き場所でだけ断られる (分割しない置き場所では、確定の検証が通る)。
- since を落とすと、シャードは窓を T から始め、取引がロックを取る前の書き込みを競合に数える。分け直した時刻から確かめると、lease の切れた後の書き込みを見落とす (M23k の `m23k_red_since` と同じ形)。
- 延長の宛先は、取り替えても親を残す。応答が飛んでいる間の延長は、親だけが、先に届いた転送として子に覚えさせられる。unlock は、範囲を記録したシャードにも送るので、置き換えても届く (`m23o_red_replace_targets` の `endReleases` は緑。HEAVY)。

モデルにないもの。

- 行 2 つ以上と、区間が 2 つ以上ある文 (M23f)。M23f の規則は、ここでは、参加者と分け直す先が同じスナップショットから出る、という形でだけ現れる。
- T を進める確かめと、T を進めた後に、ロックを取って読んだ範囲を記録する形 (1 つの取引の文を並べる、確かめと並んで応答が届く)。シャードが窓の下限を since から始める限り、T の位置は尋ねる部分を変えない。
- 範囲がもう一度動く形と、刻みをまたぐ pull (M23n が扱う)。baton の組み立て直し (follow を通らない道。M23k が書き込みで扱う)。

### M23l `m23l_swap_on_pass.qnt` — T を進める確かめが断られたとき、取引の範囲表を取り替えるのは、分け直した確かめが通ったときだけ (未解決の問題 37 の続き。Worker 側の残り)

2026-11-17 に書いた。
不変条件 A の実装の形を確かめるモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「確かめが通らないときは、範囲表を取り替えない」と、「Worker 側の残り (2026-11-17)」の 2 にある。

M23f の `advRefused` は、T を進める確かめが `NotOwner` で断られたところで、取引の範囲表を取り替える。
実装 (`Txn.refreshTo`) は、取り直した範囲表で分け直した確かめが通ったときだけ取り替え、通らなければ、前の範囲表のまま、古い T で読み続ける。
断られたところで取り替える形を先に入れて数えたところ、生成器 1 で `read too old` で断られる文が増えたからである。
M23f のインスタンスは、この形を覆わない (`m23f_green_plan` も、`advRefused` で取り替える)。
既にあるモデルのファイルは変えないので、M23f の本体を写して、定数を 2 つ足した。

| 定数 | 意味 |
|---|---|
| `SWAP_AT` | 取引の範囲表を取り替える時期。0 は確かめが断られたとき (M23f)、1 は分け直した確かめが通ったときだけ (実装)、2 は確かめでは取り替えない |
| `OLD_SHARD` | いまのシャード。新しい持ち主は、区間を受け持ち始めた時刻より前の T の読みと確かめを `read too old` で断る。移動は時計を 1 つ進め、文は失敗し得る。false は M23f と同じ、約束どおりに答えるシャード |

`SWAP_AT` = 0 かつ `OLD_SHARD` = false で、足した ghost の欄 (`failedSwap`、`sentAfterFail`、`sawNotOwner`) を止めた写しは、`m23f_green` と同じ 934,584 状態になる (2026-11-17 に流して確かめた)。

不変条件は、M23f の `stmtSafe` に、`failsOnlyWhenRefused` を足した `swapSafe` である。
`failsOnlyWhenRefused` は、文が `read too old` で失敗するのは、その取引の要求が、前の範囲表の claim を `NotOwner` で断られたことがあるとき (同じ取引の別の読みの取り直しを含む) だけである、という性質である。
いまのシャードの下で、取り替える時期の 2 つの形を比べるためのもので、置き場所に依らないことではない。
置き場所に依らないことは、約束どおりのシャードの下の `stmtSafe` と、時相の性質 `stmtEnds` が言う。

2026-11-17 に、TLC (heap 2.5 GB、3 workers) で流した。load average は 9 前後だった。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23l_green` | `swapSafe` | 985,780 | 実装の形。約束どおりのシャード。M23f と同じ場面 (移動 1 回、書き込み 2 回、予算の超過 1 回、別の読みの取り直し) |
| green | `m23l_today` | `swapSafe` | 1,967,606 | 同じ形と、いまのシャード |
| red | `m23l_red_swap_at_refusal` | `failsOnlyWhenRefused` | 230,053 で反例 | M23f の形と、いまのシャード。A が区間 1 と 2 を答えた後、区間 2 が D へ動く。B の `moved at` の確かめが範囲表を取り直して通らず、取り替えた範囲表で計画し直した文を、D が `read too old` で断る。前の範囲表のままなら、A の答えと B の送り直しで揃った |
| red | `m23l_red_claim_at_send` | `noRegionTwice` | 51,956 で反例 | M23f の条件を、実装の形で外す。claim を送るときの範囲表で切る |
| red | `m23l_red_resend_only` | `noRegionTwice` | 49,737 で反例 | 送り直しの前だけ確かめる |
| red | `m23l_red_keep_answers` | `noRegionTwice` | 52,785 で反例 | 計画し直すとき、答えを残す |
| live | `m23l_live` | `stmtEnds` | 985,780 | 文はいつか揃う |
| witness | `m23l_green` | `witnessKeptSnapshot` | 346,973 | 範囲表を取り直した確かめが通らなかった後、計画し直さずに、前のスナップショットの答えで揃う |
| witness | `m23l_green` | `witnessAdvancedAcrossSwap` | 430,498 | 範囲表を取り直した確かめが通って T が進み、文が揃う |
| witness | `m23l_green` | `witnessFailedThenRestart` | 524,676 | 通らなかった後、前の claim を `NotOwner` で断られ、計画し直して揃う |
| witness | `m23l_today` | `witnessTooOld` | 39,730 | いまのシャードでは、文が `read too old` で失敗し得る |

`check.sh` の M23l の節 (HEAVY なし) は 15 件 (TLC 11 と `run` の試験 4 モジュール) で、225 秒かかった。
HEAVY=1 のときだけ流すもの: `m23l_green_never` の `stmtSafe` (緑、962,006。確かめでは取り替えない形も安全)、`m23l_at_refusal` の `witnessKeptSnapshot` (緑、940,512。M23f の形では届かない)、`m23l_red_swap_at_refusal` の `stmtSafe` (緑、1,935,818。M23f の形といまのシャードでも、答えは誤らない)、`m23l_red_claim_at_send` の `noRegionDropped` (赤、17,154)、witness の `m23l_today` の `witnessKeptSnapshot` (604,908) と `m23l_green` の `witnessNotAdvanced` (210,943)、移動 2 回の `m23l_green2` の `swapSafe` (緑、31,822,237。440 秒)。
決定的な run は、`m23l_green` に 2 本、`m23l_today` と `m23l_red_swap_at_refusal` に 1 本ずつ、`m23l_red_claim_at_send` に 2 本ある。

わかったこと。

- 実装の形は、M23f の不変条件と活性を破らない。約束どおりのシャードの下では、確かめで取り替えるかどうかは、往復の数だけを変える。
- いまのシャードの下では、M23f の形は、前のスナップショットで揃う文まで、計画し直して `read too old` にする。実装の形の文が失敗するのは、前の claim を `NotOwner` で断られた (前のスナップショットでは揃わない) ときだけである。それでも、移動より前の T の読みは分割だけで失敗し、不変条件 B と D がそれを閉じる。
- 通らなかった確かめの後に、前のスナップショットのまま揃う道 (`witnessKeptSnapshot`) は、実装の形にだけある。

モデルにないもの: M23f と同じ (シャードの中の動き、書く取引、3 回以上の移動)。溜めた書き込みは M23k が扱う。

### M23m `m23m_retry_deadline.qnt` — 範囲の移動で断られた文のやり直しを、回数ではなく、5 秒の期限で抑える (未解決の問題 37 の続き。Worker 側の残り)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「Worker 側の残り (2026-11-17)」の 3 にある。

取引の文は、範囲の移動で断られると、範囲表を取り直して計画し直す。
断られてよい回数は `REROUTES` (3 回) で、送る前の確かめで試みを捨てた回数は `REPLANS` (8 回) で数え、超えた断りは利用者に返る。
受け取り中の範囲に掛かる取引の文は、`migrating` で断られ、やり直さない。
どれも、文の成否が、文の間に起きた移動の数で決まる (`test/whole-table-read-refused-by-four-moves.test.ts`)。

| 条件 (定数) | 決定 | 外したインスタンス | 破れる性質 |
|---|---|---|---|
| `POLICY` = 1 | やり直しを、文を始めてからの 5 秒 (busy_timeout と同じ) の期限で抑え、期限で SQLITE_BUSY にする。期限は文の全体に掛かる (応答を待つ間、受け取り中の子に待たされる間も) | `m23m_red_count` (0。いまの回数)、`m23m_red_count_migrating` (0。`migrating` ですぐに失敗する)、`m23m_red_unbounded` (2。抑えない) | `noRouteFailure` (0)、`stmtEnds` (2) |
| `PROGRESS` | すぐにやり直すのは、断りが、より新しい範囲表を運ぶときだけ。新しい範囲表のない断りでは、待ってから尋ね直す | `m23m_red_spin` | `stmtEnds` (時刻が進まない) |
| `WAIT_CHILD` | 受け取り中の子は、届くまで待たせる (不変条件 B の規則)。false は、いまの全表の span の `migrating` | 緑の `m23m_green_migrating` (false でも、Worker の規則で失敗しない) | なし |

時刻は刻みで、期限は 2 刻み (M24 と同じ)。内部の手 (Worker の送信と断りの扱い、子の受け取りの終わり) は刻みより先に起きる。
範囲の移動は、移動を始める手 (Meta が新しい持ち主を記録し、前の持ち主が断り始める) と、子が受け取り終える手に分けた。
次の移動は、子が受け取り終えるまで始まらない。
場面の定数は 4 つである。1 刻みに始まる移動の数の上限 (`MOVE_RATE`、`K`)、網が要求の配達を刻みをまたいで遅らせるか (`DELAY`)、子の受け取りが刻みをまたぐか (`PULL_TICKS`)。
移動の数そのものに上限はない。時刻が上限に着いた後も、刻みは、時計を進めずに、その刻みの移動の数を戻すので、移動は限りなく続き得る。

| 不変条件 | 意味 |
|---|---|
| `noRouteFailure` | 文は、範囲の移動のために、`not owner` でも `migrating` でも失敗しない |
| `busyOnlyAtDeadline` | 文が SQLITE_BUSY になるのは、期限が来た後だけである |
| `busyNeedsMove` | 文が SQLITE_BUSY になるのは、文の間に範囲が動いたか、網が要求を刻みをまたいで遅らせたときだけである |
| `neverBusy` | 文は SQLITE_BUSY にならない |
| `retrySafe` | 上の 3 つの論理積。`retrySafeFast` は、それに `neverBusy` を足したもの |

時相の性質 `stmtEnds` は、文がいつか答えるか失敗することである (Worker の手、配達、子の受け取りの終わり、刻みに弱い公平性。移動には置かない)。

2026-11-17 に、TLC (heap 2.5 GB、3 workers) で流した。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23m_green` | `retrySafeFast` | 582 | 決めた規則。移動は 1 刻みに 4 回まで、要求は送った刻みのうちに届き、受け取りも刻みのうちに終わる。文は、移動では失敗せず、SQLITE_BUSY にもならない |
| green | `m23m_green_slow` | `retrySafe` | 75 | 受け取りが刻みをまたぐ。子は届くまで待たせる |
| green | `m23m_green_migrating` | `retrySafe` | 142 | 受け取りが刻みをまたぎ、子は `migrating` で断る。Worker は待ってから尋ね直す |
| green | `m23m_green_delay` | `retrySafe` | 472 | 網が要求を刻みをまたいで遅らせる。移動は 1 刻みに 1 回まで |
| red | `m23m_red_count` | `noRouteFailure` | 586 で反例 | いまの `REROUTES`。同じ刻みの 4 回の移動が、文の要求を追い越し、4 回目の断りで `not owner` |
| red | `m23m_red_count_migrating` | `noRouteFailure` | 28 で反例 | いまの取引の文。受け取り中の子の `migrating` で、すぐに失敗する |
| live | `m23m_green` | `stmtEnds` | 582 | |
| live | `m23m_green_delay` | `stmtEnds` | 472 | |
| live | `m23m_green_migrating` | `stmtEnds` | 142 | |
| live red | `m23m_red_unbounded` | `stmtEnds` | 1,126 で反例 | 抑えない。網が要求を遅らせ、移動がそれを追い越し続けると、文は終わらない |
| live red | `m23m_red_spin` | `stmtEnds` | 32 で反例 | 新しい範囲表のない断りで、待たずに尋ね直す。受け取りが刻みをまたぐと、同じ刻みの中で断られ続け、時刻が進まない |
| live red | `m23m_red_zeno` | `stmtEnds` | 229 で反例 | 1 刻みに始まる移動の数に上限がない。時間で抑えても、時刻が進まない |
| live red | `m23m_zeno_count` | `stmtEnds` | 301 で反例 | 同じ形を、回数で抑えても終わらない。受け取り中の子に待たされた要求は、断りに数えないので、範囲が 2 つのシャードを行き来し続けると、待たされては尋ね直されるのが続く |
| witness | `m23m_green` | `witnessDoneAfterMoves` | 481 | 再現の形。同じ刻みの移動に 3 回以上断られた後で、答える |
| witness | `m23m_green_slow` | `witnessDoneAfterWait` | 30 | 受け取り中の子に待たされた後で、次の刻みに答える |
| witness | `m23m_green_delay` | `witnessBusy` | 89 | 移動が、遅れた要求を追い越し続け、期限に SQLITE_BUSY になる |
| witness | `m23m_green_slow` | `witnessBusy` | 49 | 受け取りが刻みをまたぎ、移動が続くと、網が遅れなくても、期限に SQLITE_BUSY になる |

`check.sh` の M23m の節は 20 件 (TLC 17 と `run` の試験 3 モジュール) で、94 秒かかった。どれも数百状態で、1 回の起動の 5 秒ほどで終わる。
決定的な run は、`m23m_green` (同じ刻みの 4 回の移動の後に答える)、`m23m_green_delay` (期限の SQLITE_BUSY)、`m23m_red_count` (4 回目の断りの `not owner`) に 1 本ずつある。

わかったこと。

- 期限で抑えれば、移動が速くても、文は移動では失敗しない。要求が、同じ範囲の次の移動より先に届き、受け取りが刻みのうちに終わるなら、SQLITE_BUSY にもならず、1 つのシャードと同じ結果になる (`m23m_green`)。いまの回数の上限は、同じ形で、4 回の移動を失敗に変える (`m23m_red_count`)。
- 受け取りが 2.5 秒を超えるか、網が要求を同じだけ遅らせ、そのうえ範囲が動き続ければ、期限に SQLITE_BUSY になる。期限より前には失敗せず、移動も網の遅れもなければ起きない。1 つのシャードでは起きないので、規則 4 の資源の限りとして書く。
- 回数の上限は、活性のためにも要らない。文が終わるのは、期限が来るからで、期限が来るのは、移動に時間が掛かるからである。移動がいくらでも速いと、時間の期限も、回数の上限も、文を終わらせない (`m23m_red_zeno`、`m23m_zeno_count`)。
- 新しい範囲表のない断りで、待たずに尋ね直すと、受け取りが終わるまでの間、Worker が刻みを止める (モデルでは、時刻が進まない。実際には、RPC を無駄に回す)。

モデルにないもの。

- 文が読む範囲は 1 つで、シャードは 2 つである。複数の範囲を読む文は、範囲ごとに同じ形を繰り返す。
- 文の中身 (claim の分け直しと答えの合わせ方は M23f)。答えは、届いた持ち主が答えたかどうかだけを見る。
- `Txn.call` の `moved at` (4 回) と stale (20 回) の回数、`LOCK_WAITS`、autocommit の `retries`。`moved at` の回数は、ほかの接続の書き込みと、文が読むシャードの時計に依る。同じ期限にそろえることを勧めるが、確かめていない。
- 進みの確かめ (範囲表の epoch が真に大きいこと) の誤り。モデルの断りは、新しい範囲表があるかどうかを正しく運ぶ。
- 送る前の確かめが試みを捨てる道 (`REPLANS` で数える道)。モデルにはなく、議論だけで扱った。捨てるのは、取引のスナップショットが試みのものより新しいときだけなので、捨てる回数も、期限のあいだの範囲表の取り替え (移動) の数で抑えられる。

### M23p `m23p_enter_reask.qnt`、`m23p_wait_deadline.qnt`、`m23p_commit_resend.qnt` — 文の期限と、シャードの中の待ち、確定のやり直しの ID と baton の再送、入口の尋ね直し (未解決の問題 37 の続き。Worker 側の残り)

2026-11-18 に書いた。
実装より先に書いたモデルである。
問いは [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「Worker 側の残りの実装 (2026-11-18)」の「モデルが要る問い」の 1、2、3、4、6 で、答えと、規則ごとのスイッチと生成器は、同じ文書の「期限と入口の尋ね直し (2026-11-18)」にある。

中心のモジュールが 3 つあり、1 つずつファイルに分けた。
検査の 1 回の起動は、ファイルの全部のモジュールを読む。1 つのファイルに 53 のモジュールを置くと、1 回の起動が 13 から 18 秒掛かり (M23m のファイルの `m23m_green` は 4 から 6 秒。どちらも load average 7 ほど)、既定の行が 10 分を超えたからである。分けた後は 6 から 10 秒である。

| ファイル | 中心 | 写したもの | 問い |
|---|---|---|---|
| `m23p_enter_reask.qnt` | `m23p_enter_core` | M23g の `m23g_core` | 6 の安全性。入口が、戻る移動のまだ届いていないグループに当たる |
| `m23p_wait_deadline.qnt` | `m23p_wait_core` | M23m の `m23m_core` | 2、3、4 と、6 の上限。シャードの中の待ちと尋ね直し、期限で待ちを切る形、悲観の書き込みの行ロック、autocommit の書き込み、COMMIT の試み |
| `m23p_commit_resend.qnt` | `m23p_id_core` | M17 の舞台 | 1。範囲の移動で断られた確定のやり直し (試みごとの 2PC の ID) と、COMMIT の全体の再送 |

写しは、足した条件を外した形 (`m23p_enter_calib` と `m23p_wait_calib`) が、もとのモデルと同じ状態数になる (80,863 は `m23g_green_read` と、582 は `m23m_green` と同じ)。

#### `m23p_enter_core` (問い 6 の安全性)

M23g は、移動が飛んでいる間 (pull の後、recv の前) の持ち主を 0 とし、入口は `NotOwner` で断るとした。
実装では、戻る移動の受け取り中のシャードは、自分のスナップショットで範囲を持つので、所有の確かめが `group not arrived` の競合を返す (`test/ask-across-move-and-back-while-receiving.test.ts`)。
足した条件は `ENTER_NA` 1 つで、入口が、飛んでいる移動の宛先が自分であると知ったときの扱いである。

| `ENTER_NA` | 形 | インスタンス | 破れる性質 |
|---|---|---|---|
| 1 | 直す形。尋ね直し、グループの到着の待ちからやり直す | `m23p_enter_green_*` | なし |
| 0 | いまのコード。`group not arrived` の競合 | `m23p_enter_today_read`、`m23p_enter_today_validate_d` | `placementIndependent` |
| 2 | 尋ね直すが、到着を待たずに、いまの記録ですぐに尋ねる (anchor の `driveStep` と `unchangedStep` の Reask の形) | `m23p_enter_red_reask_at_once` | `boundedReasks` |
| 3 | M23g の形 (`NotOwner`)。写しの確かめ | `m23p_enter_calib` | なし |

不変条件と活性は M23g のもの (`m23gSafe`、`xEnds`) である。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23p_enter_green_read` | `m23gSafe` | 94,410 | 読むだけの X。P → C → P → C |
| green | `m23p_enter_green_validate_d` | `m23gSafe` | 75,988 | 読んで書く X。P → C → D → C (C → D → C の受け取り中) |
| live | `m23p_enter_live` | `xEnds` | 7,815 | `m23g_live` と同じ場面 |
| red | `m23p_enter_today_read` | `placementIndependent` | 103 で反例 | C が P に尋ねる間に、範囲が P へ戻り、また C へ動き始める。答えが返ると、入口が競合で断る |
| red | `m23p_enter_red_reask_at_once` | `boundedReasks` | 276 で反例 | 戻る移動の受け取りの間、尋ね直しが続き、移動の数を超える |
| witness | `m23p_enter_green_read` | `witnessNotArrivedDone` | 4,964 | 届いていないグループに当たって尋ね直し、読みに答える |

HEAVY=1 のときだけ流すもの (どれも予想どおりの答え)。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23p_enter_calib` | `m23gSafe` | 80,863 | 写しの確かめ。`m23g_green_read` と同じ状態数 |
| green | `m23p_enter_green_validate` | `m23gSafe` | 84,721 | 読んで書く X。P → C → P → C |
| green | `m23p_enter_green_read_d` | `m23gSafe` | 84,668 | 読むだけの X。P → C → D → C |
| red | `m23p_enter_today_validate_d` | `placementIndependent` | 130 で反例 | 確定の検証。書き手のない場面で、確定が失敗する |
| witness | `m23p_enter_green_validate_d` | `witnessNotArrivedDone` | 25,854 | 届いていないグループに当たって尋ね直し、確定する |
| witness | `m23p_enter_green_validate_d` | `witnessNotArrivedConflict` | 34,485 | 尋ね直した確かめが、ほかの期間の確定を見つけて競合になる |

決定的な run は、`m23p_enter_green_read` (尋ね直す順序) と `m23p_enter_today_read` (いまの競合) に 1 本ずつある。

#### `m23p_wait_core` (問い 2、3、4 と、問い 6 の上限)

M23m の期限は、応答を待つ間と、受け取り中の子に待たされる間にも掛かり、期限の後に届いた答えは使わない (`expire`)。
実装は、断りの後にやり直すかを決めるところでだけ期限を見る。

| 条件 (定数) | 意味 | 値 |
|---|---|---|
| `KIND` | 文の種類 | 0 取引の全表の読み (M23m の文)、1 悲観の書き込み (答えるときにロックを取り、Worker は書き込みを溜める)、2 autocommit の 1 シャードの書き込み (答えるときに適用する)、3 取引の COMMIT (2PC の試み)、4 複数のシャードに書く autocommit の文 (中の文と中の確定) |
| `CUT` | 期限で何を切るか | 0 実装 (断りの後にだけ見る)、1 M23m の形 (Worker が待っている要求を捨てる。捨てた要求はシャードで続く)、2 シャードの期限 (要求が期限を運び、シャードは期限に待ちと尋ねを終えて `migrating` で答える) |
| `MW` | 受け取り中の子が 1 つの要求を待たせる回数 (MOVE_WAITS) | -1 は上限なし |
| `ASKS`、`NA`、`RX`、`OVER` | シャードが前の持ち主に尋ね、入口で尋ね直す。`NA` は、届いていないグループに当たったとき (0 競合、1 到着の待ちから、2 すぐに)。`RX` は REASKS、`OVER` は超えたときの答え (0 競合、1 `migrating`) | |
| `LATE` | 赤: 捨てた要求の遅れた答えを使う | |
| `REG_SEND` | ロックを取る要求を、送る前に unlock の宛先に数える (false はいまの `Txn.dml`: 答えで数える) | |
| `OWN`、`NEWID` | COMMIT の試みの、M24d の `OWN_ABORTED` と `NEW_ID` | |
| `SHARED`、`COUNTED`、`CONF` | `KIND` 4: 中の確定が外の文の期限を分け合うか、移動による断りを、外の文の競合のやり直し (`retries`、モデルでは `CONF` 回) に数えるか | |
| `MAXMOVES` | 文の間に始まる移動の数の上限 (-1 は上限なし) | |

COMMIT の試みの参加者は、動く範囲の持ち主 (要求の宛先で、anchor) と、動かないシャード P である。
anchor は、自分の待ちと尋ねを済ませてから P に prepare を送り、P の答えの後で自分の入口に入る (`driveStep`)。
anchor が範囲の移動で断ると、中止を記録して Worker に答え、P の intent を消す abort は後から届く。
シャードが前の持ち主に尋ねるのは、文の間に範囲が動いたときだけとした。
時刻、移動、網は M23m と同じで、取引は文の後に終わる (`txnEnd`。unlock は、Worker が数えたシャードにだけ届く)。

| 不変条件 | 意味 |
|---|---|
| `noRouteFailure` | M23m のもの。ほかの接続は書かないので、競合も、移動だけが起こしたものとして数える |
| `busyOnlyAtDeadline`、`busyNeedsMove` | M23m のもの |
| `busyNoEffect` | SQLITE_BUSY で終わった文は、何も効かせていない (溜めた書き込み、適用した autocommit の書き込み、確定した試みがない) |
| `noOrphanLock` | 取引が終わった後に、取引の行ロックが残らない |
| `retriesInDeadline` | Worker は、外の文の期限の後に、やり直しを決めない |
| `endsByDeadline` | 文は、期限の刻みを越えて続かない |
| `waitSafe` | 上の 6 つの論理積。`waitSafeTimely` は、それに `endsByDeadline` を足したもの |

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23p_wait_impl` | `waitSafe` | 45 | 問い 2 (a)。実装の形 (MW = 2)。受け取りが 3 刻み掛かる |
| live | `m23p_wait_impl_delay` | `stmtEnds` | 870 | 網が要求を遅らせ、範囲が子を出て戻っても、MOVE_WAITS 回で終わる |
| live red | `m23p_wait_red_no_bound` | `stmtEnds` | 424 で反例 | 待つ回数に上限がない。遅れた要求が、また受け取り始めた子に待たされ続ける |
| witness | `m23p_wait_impl` | `witnessDoneLate` | 32 | 1 回の待ちが期限の刻みを越え、その後に答える |
| green | `m23p_wait_shard` | `waitSafeTimely` | 58 | 問い 2 (b)。シャードの期限。MOVE_WAITS の上限なし |
| witness | `m23p_wait_shard` | `witnessShardCut` | 32 | シャードの期限が、受け取り中の子の待ちを終えて断る |
| red | `m23p_lock_worker_cut` | `noOrphanLock` | 149 で反例 | Worker が待ちを捨てる (遅れた答えは使わず、送る前に unlock の宛先に数える)。利用者が ROLLBACK した後に、捨てた要求がロックを取る |
| red | `m23p_lock_red_late` | `busyNoEffect` | 78 で反例 | 同上で、遅れた答えを使う |
| green | `m23p_lock_shard` | `waitSafeTimely` | 100 | シャードの期限で、悲観の書き込み |
| witness | `m23p_lock_shard` | `witnessShardCut` | 53 | 同上、シャードの期限が待ちを終えて断る |
| red | `m23p_auto_red_cut` | `busyNoEffect` | 77 で反例 | 問い 4。Worker が待ちを捨て、SQLITE_BUSY と答えた 1 シャードの書き込みが、後で適用される |
| green | `m23p_auto2_impl` | `waitSafe` | 214 | 複数のシャードに書く文。いまの形 (1 つの期限、移動の断りは数えない) と `OWN_ABORTED` |
| red | `m23p_auto2_red_fresh_deadline` | `retriesInDeadline` | 183 で反例 | 中の確定が自分の期限を持つ |
| red | `m23p_auto2_red_counted` | `noRouteFailure` | 64 で反例 | 移動の断りを、競合のやり直しの回数に数える (`2c2d423` より前) |
| green | `m23p_commit_impl` | `waitSafe` | 139 | 問い 3。不変条件 B の後の形 (親は新しい範囲表を運ぶ `not owner`、子は待つ)。`OWN_ABORTED` と `NEW_ID` |
| live | `m23p_commit_impl` | `stmtEnds` | 139 | abort とやり直しの prepare が P で競っても終わる |
| green | `m23p_commit_pre_b` | `waitSafe` | 355 | 問いの前提の形 (移動の全体のあいだ `migrating`) |
| red | `m23p_commit_red_own` | `noRouteFailure` | 88 で反例 | `OWN_ABORTED` がない (`intent on`) |
| red | `m23p_commit_red_same_id` | `noRouteFailure` | 56 で反例 | `NEW_ID` がない。MOVE_WAITS を使い切った後 (`MW` = 0) の `migrating` のやり直しに、anchor が記録した中止を答える |
| red | `m23p_commit_red_cut` | `busyNoEffect` | 120 で反例 | Worker が COMMIT の待ちを捨てる。SQLITE_BUSY と答えた取引が後で確定する |
| green | `m23p_reask_bounded` | `waitSafe` | 299 | 問い 6 の上限。到着の待ちから尋ね直し、REASKS (モデルでは 1) を超えたら `migrating` |
| live | `m23p_reask_bounded` | `stmtEnds` | 299 |  |
| live red | `m23p_reask_red_unbounded` | `stmtEnds` | 295 で反例 | 上限がなく、期限も見ない。範囲が出て行って戻り続けると、シャードの中の尋ね直しが終わらない |
| red | `m23p_reask_red_conflict` | `noRouteFailure` | 261 で反例 | いまの REASKS の競合 |
| red | `m23p_reask_red_anchor` | `noRouteFailure` | 210 で反例 | anchor の形 (`NA` = 2)。移動 3 回 (`MAXMOVES` = 3) で REASKS を使い切る |
| green | `m23p_reask_three_moves` | `waitSafe` | 365 | 同じ 3 回の移動で、到着の待ちから尋ね直す形は、いまの REASKS の競合のままでも、使い切らない |

HEAVY=1 のときだけ流すもの (どれも予想どおりの答え)。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23p_wait_calib` | `retrySafeFast` | 582 | 写しの確かめ。`m23m_green` と同じ状態数 |
| live | `m23p_wait_impl` | `stmtEnds` | 45 |  |
| red | `m23p_wait_impl` | `endsByDeadline` | 30 で反例 | いまの形。1 回の待ちが期限の刻みを越える |
| green | `m23p_wait_impl_delay` | `waitSafe` | 870 |  |
| live | `m23p_wait_shard` | `stmtEnds` | 58 |  |
| green | `m23p_wait_shard_delay` | `waitSafe` | 466 |  |
| live | `m23p_wait_shard_delay` | `stmtEnds` | 466 | シャードの期限なら、MOVE_WAITS がなくても、網の遅れの形で終わる |
| green | `m23p_lock_impl` | `waitSafe` | 93 | 悲観の書き込み、実装の形 |
| green | `m23p_lock_worker_cut` | `busyNoEffect` | 157 | 遅れた答えを使わなければ、SQLITE_BUSY の文は何も効かせない (残るのはロックだけ) |
| green | `m23p_auto_impl` | `waitSafe` | 53 | 1 シャードの書き込み、実装の形 |
| green | `m23p_auto_shard` | `waitSafeTimely` | 58 | シャードの期限で、1 シャードの書き込み |
| live | `m23p_auto2_impl` | `stmtEnds` | 214 |  |
| red | `m23p_auto2_red_own` | `noRouteFailure` | 172 で反例 | `OWN_ABORTED` がない。中の確定のやり直しも、外の文の新しい取引も、中止した試みの intent に当たる |
| witness | `m23p_auto2_impl` | `witnessOwnIgnored` | 163 | 中の確定のやり直しが、自分の中止した試みの intent を数えずに確定する |
| witness | `m23p_auto2_impl` | `witnessBusy` | 155 | 複数のシャードに書く文が、期限に SQLITE_BUSY になる |
| live | `m23p_commit_pre_b` | `stmtEnds` | 355 |  |
| green | `m23p_commit_shard` | `waitSafeTimely` | 159 | シャードの期限で、COMMIT |
| witness | `m23p_commit_impl` | `witnessOwnIgnored` | 88 | やり直しの prepare が、P で、自分の中止した試みの intent を数えずに確定する |
| witness | `m23p_commit_pre_b` | `witnessBusy` | 172 | 移動の全体が期限より長く、COMMIT が期限に SQLITE_BUSY になる |
| red | `m23p_reask_today` | `noRouteFailure` | 129 で反例 | いまのコードの group not arrived (`m23p_enter_today_read` の、時刻のある形) |
| green | `m23p_reask_shard` | `waitSafeTimely` | 119 | シャードの期限で、尋ね直し |
| live | `m23p_reask_shard` | `stmtEnds` | 119 | シャードの期限があれば、REASKS の上限がなくても終わる |
| witness | `m23p_reask_bounded` | `witnessReaskDone` | 184 | シャードが尋ね直した後で答える |
| witness | `m23p_reask_three_moves` | `witnessReaskDone` | 290 | 同上、移動 3 回の場面 |

決定的な run は、`m23p_wait_impl` (1 回の待ちが期限を越える) と `m23p_lock_worker_cut` (捨てた要求が、ROLLBACK の後にロックを取る) に 1 本ずつある。

#### `m23p_id_core` (問い 1)

取引は 1 つで、続きも 1 つである (同じ baton の COMMIT を、Worker 1 と、送り直しの Worker 2 が実行する)。ほかの接続は書かない。
行 x1 は P にあって動かず、行 x2 は範囲の移動 1 回で Q から R へ動く。範囲表は Q か R で、移動の途中は、Q は `not owner`、R は受け取り中として断る。
試みは、anchor での始まり (記録があれば、それを答える。同じ ID の実行は 1 つずつ。M17 の SERIALIZE)、参加者ごとの prepare、決着に分けた。決着は、全部の参加者の答えを待つ (`driveStep` は prepare を並べて送り、全部の答えを受けてから決める)。中止した試みの intent は abort が届くまで残り、確定した試みの intent は phase 2 で適用される。
Worker は、範囲の移動による断りの後、いまの範囲表に取り替えて次の試みを送り、試みは 3 回まで (使い切ったら SQLITE_BUSY) とした。
Worker 2 は、`RESEND` に従って始まり、範囲表は古いこともある。

| 条件 (定数) | 意味 | 外したインスタンス | 破れる性質 |
|---|---|---|---|
| `RESEND` | 0 送り直さない。1 Worker 1 が答えた後に送り直す (応答を失った利用者)。2 Worker 1 が始めた後のいつでも (並んで走る) | | |
| `NEWID` | やり直しは新しい 2PC の ID で行う (M24d の `NEW_ID`。入っている) | `m23p_id_red_same_id` | `noRouteFailure` |
| `OWNA` = 1 | `OWN_ABORTED` は、Worker が中止と答えられた試みの ID だけを数えず、消してから確かめる | `m23p_id_red_own_prefix` (2。取引の ID が同じなら数えない)、`m23p_id_red_abort_prefix` (3。数えないが消さない。`ABORT_PREFIX` と組で) | `writeOnce` (2)、`noLostAck` (3 と `ABORT_PREFIX`) |
| `ABORT_PREFIX` = false | 参加者の abort は、その ID の intent だけを消す | `m23p_id_red_abort_prefix` (`OWNA` = 3 と組で。どちらか 1 つだけなら破れない) | `noLostAck` |
| `OWNC`、`REC_MOVED` | (提案) 参加者は、同じ続きの別の試みの版と intent を、続きのものとして扱う。anchor は、範囲の移動で中止した記録の ID に、移動による断りを答える | `m23p_id_today_seq` (どちらもない)、`m23p_id_red_cont_only` (`OWNC` だけ)、`m23p_id_red_rec_only` (`REC_MOVED` と、同じ中身のやり直しの回数で数える ID `IDK` = 1) | `noWrongRefusal` |

| 不変条件 | 意味 |
|---|---|
| `writeOnce` | 1 つの続きの試みは、高々 1 つ確定する |
| `noLostAck` | 確定と答えた続きの書き込みは、intent が残っていなければ、確定した 1 つの試みの値で、両方の行に適用されている (M17) |
| `noForeignApply` | 適用された値は、確定した試みのものだけである (M17) |
| `noWrongRefusal` | 競合か中止を答えるのは、そのとき、続きのどの試みも確定しておらず、同じ続きを実行しているほかの Worker もないときだけである (M17 のものを、試みと送り直しに広げた。答えの後に始まった送り直しが確定するのは、利用者が COMMIT をやり直したのと同じで、前の答えを誤りにしない) |
| `noWrongBusy` | 同じく、SQLITE_BUSY を答えるのは、そのときだけである |
| `noRouteFailure` | 利用者に、競合も中止も答えない |
| `idSafe` | `writeOnce`、`noLostAck`、`noForeignApply` の論理積。`idGreen` は、それに `noWrongRefusal` と `noRouteFailure` を、`idGreenSeq` は、さらに `noWrongBusy` を足したもの |

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23p_id_alone` | `idGreenSeq` | 81 | 送り直しなし。いまの規則 |
| green | `m23p_id_today` | `idSafe` | 2,530 | 送り直しが並んで走っても、2 つの試みが確定することはない |
| red | `m23p_id_today_seq` | `noWrongRefusal` | 140 で反例 | 答えの後の送り直しが、確定した続きに失敗を答える |
| red | `m23p_id_red_own_prefix` | `writeOnce` | 737 で反例 | 送り直しの試みが、確定する前の試みの intent を数えずに確定する |
| red | `m23p_id_red_abort_prefix` | `noLostAck` | 96 で反例 | 中止した試みの abort が、確定した試みの intent を phase 2 の前に消す |
| green | `m23p_id_green_cont` | `idGreen` | 1,582 | 提案の形。送り直しが並んで走っても、競合も中止も答えない |
| red | `m23p_id_green_cont` | `noWrongBusy` | 773 で反例 | 提案に残る限り。同じ COMMIT の 2 つの実行が並んで走り、一方が範囲の移動に断られ続けて試みを使い切り、SQLITE_BUSY を答えたとき、もう一方はまだ走っていて、確定し得る |
| green | `m23p_id_green_cont_seq` | `idGreenSeq` | 292 | 提案の形で、答えの後の送り直し |
| red | `m23p_id_red_cont_only` | `noWrongRefusal` | 131 で反例 | 古い範囲表の送り直しの試み 0 に、anchor が記録した中止を答える |
| red | `m23p_id_red_rec_only` | `noWrongRefusal` | 151 で反例 | Worker 1 が移動の前に確定し、範囲が動いた後の送り直しの ID が合わない |

HEAVY=1 のときだけ流すもの (どれも予想どおりの答え)。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| red | `m23p_id_today` | `noWrongRefusal` | 133 で反例 | 並んで走る送り直しでも同じ |
| red | `m23p_id_red_same_id` | `noRouteFailure` | 58 で反例 | 受け取り中の R に断られた試みのやり直しが同じ ID になる |
| green | `m23p_id_keep_intents` | `idGreenSeq` | 143 | 中止した試みの intent を消さなくても、abort が ID の intent だけを消せば破れない |
| witness | `m23p_id_today` | `witnessTwoContents` | 540 | 範囲表の違う 2 つの試みの一方が確定し、もう一方が、その版か intent との競合で断られる |
| witness | `m23p_id_green_cont_seq` | `witnessResendCommitted` | 170 | Worker 1 がやり直した試みで確定した後、送り直しも確定と答える |
| witness | `m23p_id_green_cont` | `witnessResendConcurrent` | 573 | 送り直しが Worker 1 と並んで走り、やり直した後に確定と答える |

決定的な run は、`m23p_id_today` (Worker 1 が 2 回断られて 3 回目で確定し、送り直しが競合を答える) に 1 本ある。

`check.sh` の M23p の節 (HEAVY なし) は 47 件 (TLC 42 と `run` の試験 5 モジュール) で、372 秒かかった (3 workers、heap 2.5 GB、load average 7 から 8)。

わかったこと。

- 問い 6。尋ね直す形は、M23g の `NotOwner` と同じ手を踏むので、M23g の不変条件と活性がそのまま成り立つ。いまのコードは、その場面を競合に変えていた。尋ね直しが移動の数で抑えられるのは、呼び出し側が到着の待ちからやり直すときだけで、anchor の `driveStep` と `unchangedStep` は、そうしていない。REASKS を超えたときに競合で断ると、範囲が動き続ける間の文が、移動だけで失敗する。
- 問い 2。MOVE_WAITS は待つ回数を抑えるので、期限で待ちを切らなくても文は終わる。上限がないと終わらない形には、網が遅らせた要求が、また受け取り始めた子に届くことが要る。1 回の待ちの長さは抑えないので、文は 5 秒より長く掛かって答える。Worker が待ちを捨てる形は、遅れた答えを使わなくても、取引の終わりの後のロックと、SQLITE_BUSY の後の適用と確定を残す。シャードが期限で待ちを終える形は、どれも残さず、MOVE_WAITS と REASKS がなくても終わる。
- 問い 3。COMMIT でも `busyOnlyAtDeadline` と `busyNeedsMove` は成り立ち、SQLITE_BUSY の COMMIT は確定していない。`OWN_ABORTED` を入れた後、abort とやり直しの prepare が競っても終わる。問いの前提 (親が移動の全体のあいだ断る) は、不変条件 B の前のものである。
- 問い 4。複数のシャードに書く autocommit の文は、いまの形 (1 つの期限、移動の断りは数えない) で成り立つ。中の確定のやり直しにも `OWN_ABORTED` が要る。
- 問い 1。2 つの試みが確定することはない。後の試みは、先の試みの intent か版と競合する。しかし、送り直しは試みを 0 から数え直し、自分の範囲表で中身を作るので、確定した続きに失敗を答える。参加者が同じ続きの試みを見分け、記録した移動の中止に断りを答えれば、答えの後の送り直しには、動いていない参加者が 1 つでもある限り、正しく答える (決着は全部の参加者の答えを待つので、その参加者が、確定した試みの版か intent を見つける)。並んで走る送り直しの SQLITE_BUSY は残る。続きの参加者が全部、期限より長く受け取り中なら、答えの後の送り直しも SQLITE_BUSY を答える (この舞台の P は動かないので、その形はない)。`OWN_ABORTED` が中止した試みの intent を消すので、abort が消す intent の範囲は、安全性に効かない。

モデルにないもの。

- `m23p_wait_core` の文の要求は 1 つで、シャードは 2 つである (M23m と同じ)。1 つの claim に掛かる複数の範囲が、続けて受け取られる形は置いていない。
- 行ロックの待ち (`LOCK_WAITS`、`LOCK_WAIT_MS`) と、待ちで断られた要求が取ったロック。悲観の書き込みは、答えるときにだけロックを取る。
- COMMIT の試みの参加者は 2 つで、P は anchor ではない。anchor が自分の prepare を最後にすることは、P の prepare が anchor の入口より先に起きる、という形でだけ現れる。
- 尋ねない入口 (`lockedExec` と `execAuto` の `at: null` の入口) が、到着の待ちの後の待ちの間に、届いていないグループに当たる形。`m23p_enter_core` は、尋ねた要求だけを置く。
- `m23p_id_core` の続きは 1 つで、時刻がない (試みは 3 回までで、使い切ったら SQLITE_BUSY)。中身の違う 2 つの続き (M17) と、`OWNC` の待ちの活性は確かめていない。1 シャードの確定 (`commitLocal`) と、続きの参加者が全部動く形も置いていない。

### M23q `m23q_resend_id.qnt` — 確定の再送と、2PC の ID の形 (未解決の問題 66)

2026-11-18 に書いた。
実装より先に書いたモデルである。
問いと答え、規則ごとのスイッチと生成器は、[docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「確定の再送と index の作成の期限 (2026-11-18)」にある。

M23p の `m23p_id_core` の舞台を写した。取引は 1 つで、行 x1 は P にあって動かず、行 x2 は範囲の移動 1 回で Q から R へ動く。Worker 1 が COMMIT を始め、Worker 2 が同じ baton の COMMIT を送り直す。
足したものは 4 つである。

- ID の形を、続きの指紋 (`FP`) と試みの印 (`MARK`) に分けた。
- anchor の置き場所 (`ANCHOR`)。記録の鍵は (anchor のシャード, ID) で、記録は範囲と一緒には動かない。
- 中身の違う、もう 1 つの続き (`CONT2`。Worker 3。M17 の続き 2)。
- 実行ごとの期限 (`DL` = 2 刻み、時刻は 0〜3)。刻みは、内部の手がどれもできないときにだけ進む。受け取り中のシャードに断られ、新しい範囲表がなければ、次の刻みまで待ってやり直す。期限は、断りの後にやり直すかを決めるところで見る (M23p の問い 3)。`DL` が負なら M23p と同じく、試みの数 (`KMAX`) で抑える。

写しの確かめ (`m23q_calib_*`。時刻なし、M23p の ID と 1 つの anchor) は、M23p の 4 つの緑と同じ状態数になる (`m23p_id_alone` の 81、`m23p_id_today` の 2,530、`m23p_id_green_cont` の 1,582、`m23p_id_green_cont_seq` の 292)。

| 条件 (定数) | 意味 |
|---|---|
| `FP` | ID の中身の指紋。0 範囲表に依る中身だけ (いまの形)。1 続きの指紋と、範囲表に依る中身 (M23p の提案の前提)。2 続きの指紋だけ |
| `MARK` | 試みの印。0 回数 (送り直しは 0 から)。2 実行ごとに違う印と回数 |
| `ANCHOR` | 記録のあるシャード。0 x2 の持ち主 (範囲表で替わる。いまの選び方の、悪いほうの場合)。1 P (取引に 1 つの home)。2 1 つ (M23p) |
| `OWNC`、`SIB_TXN` | 参加者が、続きの別の試みの版と intent を見分ける (M23p のもの)。`SIB_TXN` は赤で、取引の ID だけで見分ける |
| `ORDER` | 決まっていない、続きの別の試みの intent に当たったとき。0 決まるまで待つ (M23p)。1 wait-die (古い試みは待ち、新しい試みは断って、古い試みの決着を待ってからやり直す)。2 競合として断る |
| `REC_MOVED` | anchor は、範囲の移動 (と `ORDER` = 1 の断り) で中止した記録の鍵の COMMIT に、やり直せる断りを答える |
| `RECDL` | 赤: 記録をたどる 1 歩ごとに期限を見る (決めた形は、たどった先で新しい試みを始めるところでだけ見る) |
| `OWNA`、`ABORT_PREFIX` | M23p のまま (`OWNA` = 1 と `ABORT_PREFIX` = false が、いまの規則) |
| `RESEND` | 0 送り直さない。1 Worker 1 が答えた後。2 Worker 1 が始めた後のいつでも (同じ刻みでもよい)。3 Worker 1 が始めた刻みより後の刻み |

決めた規則の案 (案 A) は `FP` = 2、`MARK` = 0、`ANCHOR` = 1、`REC_MOVED` で、参加者は変えない (`OWNC` なし)。比べた案 B は `FP` = 2、`MARK` = 2、`ANCHOR` = 0、`OWNC`、`ORDER` = 1 である。

| 不変条件 | 意味 |
|---|---|
| `writeOnce`、`noLostAck`、`noForeignApply` | M23p のもの (続きごと) |
| `noWrongRefusal` | M23p のもの。失敗を答えるのは、そのとき、続きのどの試みも確定しておらず、同じ続きを実行しているほかの Worker もないときだけ |
| `refusalFinal` | M17 の `noWrongRefusal` のもとの形。失敗を答えた続きは、その前にも後にも確定しない |
| `noWrongBusy` | M23p のもの (SQLITE_BUSY について同じ) |
| `busyStands` | 結果で見る形。SQLITE_BUSY を答えたとき、続きは確定しておらず、そのとき同じ続きを実行していたほかの Worker も、後で確定しない。`busyStandsResend` は Worker 2 の答えだけについて言う。`busyNotAfterCommit` は、確定の後に SQLITE_BUSY を答えないことだけを言う |
| `noRouteFailure` | 利用者に、競合も中止も答えない (`CONT2` のない舞台) |
| `noCap` | 試みの数の上限 (状態を有限にするためのもの) に届かない |
| `seqGreen` | `noWrongRefusal`、`noRouteFailure`、`noWrongBusy`、`refusalFinal`、`busyStands` と M23p の 3 つ。`resendGreen` は `noWrongBusy` と `busyStands` の代わりに `busyStandsResend` と `busyNotAfterCommit`。`contGreen` は `idSafe`、`refusalFinal`、`noCap` (`CONT2` の舞台では、続き 2 が確定した後の続き 1 の競合を、M23p の `noWrongRefusal` は、別の実行が走っていれば誤りに数えるので、見ない)。`contGreenPar` は、それに `busyStandsResend` と `busyNotAfterCommit` |
| `waitEnds` (活性) | 内部の手、刻み、移動の終わり、abort と phase 2 の配達に弱い公平性を置くと、始めた実行は、いつか答える。参加者での待ちには期限がないので、待ちを終えるのは、待っている試みの決着だけである |

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23q_green_seq` | `seqGreen` | 237 | 案 A。答えの後の送り直し |
| green | `m23q_green` | `resendGreen` | 541 | 案 A。後の刻みの、並んで走る送り直し |
| live | `m23q_green` | `waitEnds` | 541 | home での待ち (同じ鍵の実行は 1 つずつ) は終わる |
| green | `m23q_green_cont2` | `contGreenPar` | 12,557 | 案 A。中身の違う続きと、並んで走る送り直し |
| red | `m23q_green` | `noWrongBusy` | 361 で反例 | 案 A の限り (M23p の形)。元の実行が期限に SQLITE_BUSY を答えた時、送り直しはまだ走っている |
| red | `m23q_green` | `busyStands` | 498 で反例 | 同上、結果で見る形。その送り直しが、後で確定する |
| red | `m23q_green_same_tick` | `busyStandsResend` | 1,476 で反例 | 同じ刻みに始めた送り直しの SQLITE_BUSY の後に、元の実行の、期限の前に決めた試みが確定する |
| green | `m23q_green_same_tick` | `busyNotAfterCommit` | 1,647 | 同じ刻みでも、確定の後に SQLITE_BUSY を答えない |
| red | `m23q_red_anchor_moves` | `noWrongRefusal` | 179 で反例 | anchor を、いまのとおり参加者から選ぶ。送り直しの anchor に記録がなく、確定した試みの版と競合する |
| red | `m23q_red_no_rec` | `noWrongRefusal` | 140 で反例 | `REC_MOVED` がない。送り直しの試み 0 に、home が記録した移動の中止を答える |
| red | `m23q_red_rec_deadline` | `busyNotAfterCommit` | 1,272 で反例 | 記録をたどる 1 歩ごとに期限を見る。後の試みの確定の記録の手前で、SQLITE_BUSY を答える |
| red | `m23q_red_fp_routing` | `noWrongRefusal` | 166 で反例 | ID が範囲表に依る中身を含む。範囲表の違う送り直しの鍵に記録がない |
| red | `m23q_red_unique_cont2` | `refusalFinal` | 769 で反例 | 印が実行ごとに違う。競合で失敗した続きを、答えの後の送り直しが確定させる |
| red | `m23q_today_seq` | `noWrongRefusal` | 153 で反例 | いまの形 (`m23p_id_today_seq` の、時刻のある形) |
| red | `m23q_today_cont2_seq` | `refusalFinal` | 1,027 で反例 | いまの形。範囲表の違う送り直しは、失敗を答えた続きを確定させ得る |
| witness | `m23q_green_seq` | `witnessResendStepped` | 160 | 送り直しが、home の記録で移動の中止を越えて、確定と答える |
| green | `m23q_green_seq_wide` | `seqGreen` | 555 | 時刻を 0〜5 に広げた形。0〜3 では、送り直しは刻み 1 までに始まり、元の実行は刻み 2 より前に SQLITE_BUSY を答えないので、SQLITE_BUSY の後の送り直しと、刻み 2 より後の確定の後の送り直しは、ここでだけ見る |
| witness | `m23q_green_seq_wide` | `witnessResendAfterBusy` | 482 | 元の実行が SQLITE_BUSY を答えた後に始めた送り直しが、確定する (0〜3 の時刻の `m23q_green_seq` では届かない) |
| green | `m23q_parts` | `resendGreen` | 3,042 | 案 B。後の刻みの、並んで走る送り直し |
| live | `m23q_parts` | `waitEnds` | 3,042 | wait-die の待ちは終わる |
| live red | `m23q_parts_red_wait` | `waitEnds` | 1,155 で反例 | 「決まるまで待つ」(M23p)。移動の終わった後、2 つの実行の試みが、P と R で互いの intent を待つ |
| red | `m23q_parts_cont2_seq` | `refusalFinal` | 4,695 で反例 | 案 B に残る穴。失敗した続きの痕がどこにもなく、答えの後の送り直しが確定させる |

HEAVY=1 のときだけ流すもの (どれも予想どおりの答え)。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23q_calib_alone` | `idGreenSeq` | 81 | 写しの確かめ。`m23p_id_alone` と同じ |
| green | `m23q_calib_today` | `idSafe` | 2,530 | 同じく `m23p_id_today` |
| green | `m23q_calib_cont` | `idGreen` | 1,582 | 同じく `m23p_id_green_cont` |
| green | `m23q_calib_cont_seq` | `idGreenSeq` | 292 | 同じく `m23p_id_green_cont_seq` |
| green | `m23q_green_cont2_seq` | `contGreen` | 7,498 | 案 A。中身の違う続きと、答えの後の送り直し |
| green | `m23q_green_wide` | `resendGreen` | 1,114 | 時刻を 0〜5 に広げた、並んで走る送り直し (始める刻みが 1 から 3 まで) |
| green | `m23q_green_cont2_seq_wide` | `contGreen` | 13,563 | 時刻を 0〜5 に広げた、中身の違う続きと、答えの後の送り直し |
| red | `m23q_red_unique` | `noWrongRefusal` | 184 で反例 | 印が実行ごとに違う。送り直しが記録に当たらず、確定した版と競合する |
| green | `m23q_parts_seq` | `seqGreen` | 472 | 案 B。答えの後の送り直し |
| red | `m23q_parts_red_sib_conflict` | `noWrongRefusal` | 356 で反例 | 決まっていない別の試みを、競合として断る |
| red | `m23q_parts_red_sib_txn` | `noLostAck` | 732 で反例 | 取引の ID だけで見分ける。続き 2 が、続き 1 の版を自分のものとして確定と答える |
| red | `m23q_parts_red_no_ownc` | `noWrongRefusal` | 184 で反例 | 見分けない |
| red | `m23q_parts_red_fp_routing` | `noWrongRefusal` | 196 で反例 | 続きの指紋がない (いまの指紋)。見分けられない |
| red | `m23q_parts_red_own_count` | `noWrongRefusal` | 176 で反例 | 印を回数だけにして、`REC_MOVED` がない。送り直しが、記録した中止に当たる |
| green | `m23q_parts_count` | `resendGreen` | 1,295 | M23p の提案 (`OWNC` と `REC_MOVED`) を、続きの指紋と回数の ID で |
| red | `m23q_parts_count_cont2_seq` | `refusalFinal` | 3,834 で反例 | 同上でも、範囲表の違う送り直しは、失敗した続きを確定させ得る |
| witness | `m23q_green_seq` | `witnessResendCommitted` | 152 | 元の実行がやり直した試みで確定した後、送り直しも確定と答える |
| witness | `m23q_green_cont2_seq` | `witnessOneContinuation` | 575 | 中身の違う 2 つの続きの一方が確定し、もう一方が競合で断られる |
| witness | `m23q_green` | `witnessBusyThenResendCommits` | 503 | 元の実行が SQLITE_BUSY を答え、並んで走る送り直しが、その後で確定する |
| witness | `m23q_parts` | `witnessSiblingWait` | 939 | 送り直しの試みが、元の決まっていない試みに当たって断り、その決着を待って、確定と答える |

決定的な run は、`m23q_green_seq` の `resendStepsTest` (元の COMMIT が 2 回断られて 3 回目で確定し、古い範囲表の送り直しが、home の記録で移動の中止を 2 つ越えて、確定と答える) と、`m23q_today_seq` の `todayResendTest` (同じ順序で、いまの形の送り直しが、記録した中止を答えられる) の 2 本である。

#### 1 シャードの確定と、参加者でない home (2026-11-24)

実装より先に足した。下の「モデルにないもの」にあった、1 シャードの確定 (`commitLocal`) と、home が参加者でない形を、同じ本体に入れた。
足した定数を外す (`SINGLE` = 0、`LOCAL` = 0) と、もとのインスタンスの状態数は変わらない (`m23q_green_seq` の 237、`m23q_green` の 541、`m23q_green_cont2` の 12,557、`m23q_calib_today` の 2,530、`m23q_calib_alone` の 81 を流して確かめた)。

| 条件 (定数) | 意味 |
|---|---|
| `SINGLE` | 続き 1 が書く行。0 両方 (もとの舞台)。1 x1 だけ (P。動かない)。2 x2 だけ (Q から R へ動く)。続き 2 は、いつも両方を書く 2PC |
| `ANCHOR` = 3 | home は Q (取引に 1 つ。x2 を持つのは移動の前だけ) |
| `LOCAL` | 参加者が 1 つの続きの確定。0 いつも 2PC (モデルの anchor は記録を持つだけで、自分では prepare しないので、参加者でない home は、この形でそのまま表せる)。1 いつも 1 シャードの確定 (いまの `commitLocal`。2PC の ID も記録も使わない)。2 案 A: 参加者の持ち主が home のときだけ 1 シャードの確定で、そうでなければ home を anchor にした 2PC。3 赤 (下の `m23q_local_red_skip`) |
| `LOCAL_REC` | 1 シャードの確定は、確定を、続きの鍵 (2PC と同じ「取引の ID # 続きの指紋 # 試みの回数」) の記録として home に残す |
| `LOCAL_TOMB` | 1 シャードの確定は、やり直せない断りを、鍵の中止の記録として残してから答える |
| `HOME3` | 続き 2 (Worker 3) の home。0 続き 1 と同じ。1 P、2 Q、3 R。home を、取引が最初にシャードに触れた後の baton に載せる形では、何も触れていない baton (BEGIN だけ) から分かれた 2 つの続きが、別の home を持ち得る。同じ続きの送り直しは、同じ baton から来るので、同じ home を持つ。記録の鍵は続きごとなので、2 つの続きの記録は交わらない |

規則。

- 1 シャードの確定も、2PC と同じ鍵の列を使い、先に home の記録を見る (確定なら確定、移動の中止なら次の番号へ、ほかの中止なら同じ失敗)。同じ鍵の 2PC の実行が home で走っていれば、その決着を待つ。
- 確かめと適用は、home の 1 つの同期区間である。通れば、確定を鍵の記録として残す。
- やり直せない断りは、鍵の中止の記録として残してから答える。
- 範囲の移動で断られた 1 シャードの確定は、記録を残さない。Worker は、範囲表を取り替えて、同じ番号でやり直す。試みの番号は、home が記録した中止だけで進む。
- 参加者が home でなければ、home を anchor にした 2PC にする。home は prepare せず、参加者の prepare の後で c を決め、記録する。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m23q_out_seq` | `seqGreen` | 151 | home (P) は参加者でない (続き 1 は x2 だけ)。答えの後の送り直し |
| witness | `m23q_out_seq` | `witnessHomeOutside` | 21 | 参加者でない home を anchor にした 2PC が確定する |
| green | `m23q_out` | `resendGreen` | 305 | 同じく、並んで走る送り直し |
| live | `m23q_out` | `waitEnds` | 305 | 活性 |
| green | `m23q_out_cont2` | `contGreenPar` | 3,538 | 同じく、中身の違う続きと送り直し |
| green | `m23q_local_seq` | `seqGreen` | 133 | home (Q) は移動の前だけ参加者。前の範囲表では 1 シャードの確定、後の範囲表では home を anchor にした 2PC (参加者 R) |
| witness | `m23q_local_seq` | `witnessLocalThenResend` | 57 | 1 シャードの確定の後、移動の後の範囲表の送り直しが、home の記録で確定と答える |
| green | `m23q_local` | `resendGreen` | 285 | 並んで走る送り直し |
| live | `m23q_local` | `waitEnds` | 285 | 活性 |
| green | `m23q_local_same_tick` | `busyNotAfterCommit` | 616 | 同じ刻みの送り直し |
| green | `m23q_local_cont2` | `contGreenPar` | 3,174 | 中身の違う続きと送り直し |
| green | `m23q_local_seq_wide` | `seqGreen` | 368 | 時刻を 0〜5 に広げた形 |
| green | `m23q_local_p_cont2_seq` | `contGreen` | 1,218 | home (P) で、いつも 1 シャードの確定 (続き 1 は x1 だけ)。続き 2 の intent で断られた続きは、後でも確定しない |
| witness | `m23q_local_p_cont2_seq` | `witnessLocalRefusedTwice` | 138 | 断られた 1 シャードの確定の送り直しが、記録した中止を答える |
| green | `m23q_local_p_cont2` | `contGreenPar` | 626 | 同じく、並んで走る送り直し |
| green | `m23q_green_cont2_homes` | `contGreenPar` | 12,557 | 続きごとに home が違う (`HOME3` = Q。続き 1 の home は P)。両方の行を書く 2 つの続きと、並んで走る送り直し |
| green | `m23q_green_cont2_homes_seq` | `contGreen` | 7,498 | 同じく、続き 2 の home が R で、答えの後の送り直し |
| green | `m23q_local_cont2_homes` | `contGreenPar` | 3,174 | 続き 1 は x2 だけで home は Q、続き 2 の home は P |
| green | `m23q_local_p_cont2_homes_seq` | `contGreen` | 1,218 | 続き 1 は x1 だけで home は P、続き 2 の home は Q |
| red | `m23q_local_red_no_rec` | `noWrongRefusal` | 53 で反例 | 確定の記録を残さない。2PC の形で届いた送り直しが、確定した版と競合する |
| red | `m23q_local_red_no_tomb` | `refusalFinal` | 373 で反例 | 断りの記録を残さない。理由だった intent が移動の中止で消えた後、送り直しが確定する |
| red | `m23q_local_red_skip` | `noWrongRefusal` | 132 で反例 | 移動で断られた 1 シャードの確定が、記録のない番号を飛ばす。送り直しが、その番号で別の試みを始める |
| red | `m23q_local_red_away` | `noWrongRefusal` | 46 で反例 | 参加者が home でなくても 1 シャードの確定にする (「いまの穴を残す」案)。home に記録がない |
| red | `m23q_local_today_seq` | `noWrongRefusal` | 46 で反例 | いまの形。範囲の移動がなくても、送り直しは、自分が確定した版と競合する (`todayLocalTest`) |
| red | `m23q_local_today_cont2_seq` | `refusalFinal` | 29 で反例 | いまの形。断られた 1 シャードの確定が、送り直しで確定する |

決まった順の run は `m23q_local_seq` の `localResendTest` と `localMovedTest`、`m23q_local_p_cont2_seq` の `localRefusedTest`、`m23q_local_today_seq` の `todayLocalTest` である。
この 21 件と、home の違う 4 件は、1 件ずつ流した (4 workers、heap 2.5 GB。合わせて 20 分ほど)。`check.sh` を通しては流していない。下の件数と時間は、この 21 件を足す前のものである。

この節のモデルにないもの。

- 同じ鍵の 2PC の実行が走っている間に届く 1 シャードの確定。この舞台では起きない (2PC の形になるのは移動が始まった後の範囲表で、そのとき Q は 1 シャードの確定を移動で断る)。範囲が home へ戻る形で起き得るので、実装は待たせるが、モデルは戻る移動を持たない。
- 書き込みのない 1 シャードの確定 (行ロックを取って読んだだけの取引)。
- 記録の寿命 (1 シャードの確定の記録を何で持ち、いつまで残すか)。

`check.sh` の M23q の節 (HEAVY なし) は 24 件 (TLC 22 と `run` の試験 2 モジュール) で、272 秒かかった (3 workers、heap 2.5 GB)。HEAVY を含めると 44 件で、516 秒である。
反例までの状態数は、3 workers の走りごとに少し変わる (緑の状態数は変わらない)。

わかったこと。

- 送り直しは、anchor が取引に 1 つに決まっていれば、試みの番号を anchor の記録から知れる。記録をたどれば、どの実行も 1 つの試みの列を分け合い、元の COMMIT と同じ答えになる。参加者の側の仕組み (`OWNC`、待ち) は要らない。いまの anchor は参加者から選ぶので、範囲表で替わり、記録は分かれる。
- 確定した続きに失敗を答えない向き (M23p の `noWrongRefusal`) だけを見ると、案 A と案 B は同じに見える。失敗を答えた続きが後で確定しない向き (M17 の `noWrongRefusal` のもとの形) で、分かれる。案 B では、失敗した続きの痕がどこにも残らない。いまの形も、範囲表の違う送り直しで、この向きを破る。
- M23p の「決まるまで待つ」は、並んで走る 2 つの実行で、互いの参加者で待ち合う (デッドロック)。wait-die で終わる。
- 並んで走る COMMIT の SQLITE_BUSY のうち、後に始めた送り直しの答えは、元の実行が自分の期限の後に試みを始めないので、結果と合う。残るのは、元の実行の SQLITE_BUSY と、同じ刻みに始めた 2 つの実行である。送り直しが待っても、元の答えは変わらない。
- 記録をたどるのは試みではない。1 歩ごとに期限を見ると、確定の記録の手前で SQLITE_BUSY を答える (`m23q_red_rec_deadline`。最初に書いた形で、同じ刻みの舞台の反例を読んで見つけた)。

モデルにないもの。

- 続きの参加者が全部動く形 (P は動かない)。1 シャードの確定 (`commitLocal`) と、home が参加者でない形は、2026-11-24 に足した (上の「1 シャードの確定と、参加者でない home」)。
- 記録と版の寿命 (M10 の GC、変更ログの保持)。ほかの接続の書き込み。
- 試みの間にいる実行を anchor が覚える仕組み (元の実行の SQLITE_BUSY を消す形)。

### M24 `m24_table_epochs.qnt` — 表ごとの epoch。DDL が取引を古くするのは、取引が頼る表を変えて確定したときだけ (未解決の問題 53)

2026-11-16 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-catalog-epoch.md](../docs/design-catalog-epoch.md) の「表ごとの epoch (2026-11-16)」にある。

段 3 の取引は、表定義全体の epoch を 1 つ名乗り、それは prepare、commit、abort のどれでも進む。
そのため、関係のない表の `CREATE TABLE` も、失敗した DDL も、開いている取引を全部古くする。
決めた設計では、表と view が、それぞれ epoch を持つ (表は読みの epoch と書き込みの epoch の 2 つ)。
epoch は commit だけで進み、要求は、計画が頼るもの (読む表、書く表、view とその元の表) と、その epoch を運ぶ。
シャードは、運ばれたものだけを比べる。

本体 (`m24_core`) は M21 の本体を写したもので、表定義のものを 4 つ (表 A、A の上の view V、別の表 B、まだない表 N) にした。
A は M21 の表 (行 1 はシャード P、行 2 は Q) で、index は A の上の、シャードをまたぐ UNIQUE (`BUILD`) である。
DDL は M21 の 3 つ (`BUILD`、`CHECK`、`DROP`。どれも A のもの) と移動 (`SPLIT`) に、2 つを足した。
`NEWT` (`CREATE TABLE N`。fence はない) と、`ALTB` (B の、行で失敗し得る DDL。B の行の値が 2 なら Q の試しが通らずに abort、そうでなければ commit) である。
取引は、A の 1 行を書き、書き込みの計画が B を読むことがあり (`VIA_B`)、確定の前に A か V を読む文を 1 つ実行できる (`TXN_READ`、`VIA_V`)。
書き込み禁止の表への書き込みは、断らずに待つ (M21 は断る。いまの実装の `TableLocked` の待ちに合わせた)。
M21 の設計の条件は、設計どおりに固定した (外した形は M21 が確かめている)。

時刻、行ロック、取引の中の DDL は、小さなモデルで確かめる。

- `m24_floor_*`: シャードの DDL の床。シャード 1 つ、表 A と B、時計 0〜5。別の接続の書き込みと、B の形を変える DDL の commit の後で、取引が古い T で A か B を読む (読み戻し。refresh と述語の検証も同じ規則)。
- `m24_lock_*`: 行ロックと DDL の待ち。表 X の行 2 つ (P と Q)、悲観の取引 1 件 (P に書き、Q に書き、確定する)、X の DDL 1 回。ロックは、利用者の待ちで切れるか (`idleExpire`)、書き込み禁止で待っている間に切れる (`blockedExpire`)。取り消させた DDL はやり直さずに失敗するので、DDL の成否が行の置き場所で決まる。取引の側の 2 つの条件と、ロックの TTL を確かめるものとして残す。
- `m24_retry_*`: 取り消させた DDL のやり直し (決めた設計)。`m24_lock` に、時刻と、行の置き場所 (P と Q の 4 通りを init が選ぶ) と、進める側のやり直しを足した。下の「取り消させた DDL のやり直し」。
- `m24_boundary_*`: M13 の本体に、ほかの接続の DDL が区切りの表に触るかを足したもの。

決めたこと 6 (epoch を commit だけで進める) は、M21 の本体を、M21 のインスタンスと同じ定数で `SCHEMA_ON_PREPARE = false` にして確かめ直した (`m24b_m21_commit_only.qnt` の `m24_m21_*`。M21 を読み込むので、M24 の検査のたびに読まないよう、ファイルを分けた)。
M21 のファイルは変えていない (`test/catalog-m21.test.ts` が、その sha256 を確かめている)。

不変条件は、M21 のもの (`noServeBelowAck` と `pinned` を除く。`m21Safe`) と、新しい 3 つである。

| 不変条件 | 意味 |
|---|---|
| `planMatches` | シャードが要求を受け付けるとき、要求が本当に頼るどのものの表定義も、計画のときと同じである (M21 の `noServeBelowAck` と `pinned` を、ものごとに言い直したもの) |
| `noRefusalUnrelated` | 頼るものに触る表定義の記録が計画の後にないのに、持ち主が版の理由で断ることはない (「表 A の取引は、表 B の DDL で断られない」。M21 の `pinnedSurvives` を、ものごとにしたもの) |
| `noRefusalWithoutChange` | 頼るものの表定義が計画の後に変わっていない (確定した DDL がない) のに、持ち主が版の理由で断ることはない (失敗した DDL は、触った表の取引も断らない) |
| `noRestoreAcross` (`m24_floor`) | 形を変える DDL より前の行の image を、新しい形の表に戻さない |
| `holderSurvives` (`m24_lock`) | 行を書いた取引は、ロックが利用者の待ちで切れていなければ、DDL のために断られない |
| `retrySafe` (`m24_retry`) | 次の 5 つと `holderSurvives` と `txnNotRefused` (取引は断られない。まだ何も書いていなければ計画し直す) の論理積 |
| `asSqlite` (`m24_retry`) | DDL の結果は、利用者の時刻だけで決まり、SQLite (busy_timeout 5 秒) と同じである (上の「取り消させた DDL のやり直し」) |
| `holderNotDelayed` (`m24_retry`) | ロックを持つ取引の文は、DDL を待って時刻をまたがない (SQLite では、ロックを持つ側は DDL を待たない) |
| `noReblock` (`m24_retry`) | 取引は、同じシャードで、同じ DDL の書き込み禁止に 2 度当たらない |
| `checkSawRows` (`m24_retry`) | DDL の commit が頼る ok は、どれも、そのシャードがその後で行の書き込みを受けていないものである (シャードの確かめが、DDL の確定する行を全部見た) |
| `boundarySafeAll` (`m24_boundary`) | M13 の `boundarySafe` と、区切りの表に触る DDL がないのに版の理由で断られないこと |

`m24Safe` は `m21Safe` と新しい 3 つの論理積である。
`noServeBelowAck` は、commit だけで進める形では定義から成り立たない (M21 の `m21_alt_commit_only_*` と同じ)。
`pinned` は、名乗り直す手がないので、いつも成り立つ。

2026-11-16 に、TLC (heap 2.5 GB、4 workers) で流した。
既定の 56 個 (緑、赤、witness) と `run` の試験 23 モジュール (27 本) が、期待どおりだった。
HEAVY の 38 個 (M21 の 3 つの場面と、M21 の赤の 35 本) は、表の下に書いた。M21 の赤のうち 2 本には、commit だけで進める形では反例がなかったので、`check.sh` では緑として確かめる。
赤と witness の状態数は、TLC が最初の反例を見つけた所で止まるので、流すたびに少し変わる。表は最後に流したものである。
既定の節 (TLC の 56 個) は 1,093 秒、`run` の試験は 1 分ほどだった。ほかの作業が試験を流していて、load average が 6.5〜7 の計算機で測った。

| 種類 | インスタンス | invariant | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m24_green_unrelated` | `m24Safe` | 273,599 | 関係のない `CREATE TABLE` と、B の DDL (確定か失敗)。A だけに頼る取引と、B を読んで A を書く取引。取引 1 件 |
| green | `m24_green_build` | `m24Safe` | 493,011 | A の index の作成と、関係のない `CREATE TABLE`。index の commit より前の計画の読みは通り、書き込みは断られる |
| green | `m24_green_check` | `m24Safe` | 391,605 | A の、行で失敗し得て形を変える DDL と、関係のない `CREATE TABLE` |
| green | `m24_green_drop` | `m24Safe` | 131,090 | DROP TABLE A と、関係のない `CREATE TABLE`。V を通る読みも断られる |
| green | `m24_green_split` | `m24Safe` | 272,399 | 移動と、関係のない `CREATE TABLE` |
| red | `m24_red_global` | `noRefusalUnrelated` | 558 | 段 3 の形: 表定義全体の epoch 1 つを、どの記録でも進める。`CREATE TABLE N` の prepare で、A の取引が断られる |
| red | `m24_red_global_commit_only` | `noRefusalUnrelated` | 28,699 | 全体の epoch 1 つを、commit だけで進める。`CREATE TABLE N` の commit で、A の取引が断られる |
| red | `m24_red_prepare_advances` | `noRefusalWithoutChange` | 754 | 表ごとだが、prepare と abort でも進める。失敗する B の DDL の prepare で、B を読んだ取引が断られる |
| red | `m24_red_read_deps` | `planMatches` | 29,508 | 書き込みの計画が読んだ表 (B) を、要求が運ばない |
| red | `m24_red_apply_all` | `noRefusalUnrelated` | 146 | 段 3 の `schemaChanging`: 記録の適用中に、どの要求も断る |
| red | `m24_red_apply_touched` | `noRefusalWithoutChange` | 273 | 記録の適用中に、記録が触る表に頼る要求を、待たせずに断る |
| red | `m24_red_index` | `indexMatches` | 94,609 | index の DDL を、表とは別のものとして数える (`m21_red_stale` と同じ形) |
| red | `m24_red_index` | `planMatches` | 60,452 | |
| red | `m24_red_write_epoch` | `indexMatches` | 94,649 | 書き込みが、表の読みの epoch を比べる |
| red | `m24_red_view` | `readConsistent` | 12,956 | view を通る計画が、元の表を運ばない。A の DROP の後で、V を通る読みに答える |
| red | `m24_red_view` | `planMatches` | 12,810 | |
| witness | `m24_green_unrelated` | `witnessAcrossUnrelated` | 167,641 | 取引が、計画の後の関係のない `CREATE TABLE` の commit と、関係のない DDL の abort を、両方とも適用したシャードで受け付けられ、確定する |
| witness | `m24_green_unrelated` | `witnessAcrossFailedRead` | 10,176 | B を読んだ計画の書き込みが、B の DDL の abort の後で、計画し直さずに確定する |
| witness | `m24_green_unrelated` | `witnessRefusedChanged` | 31,646 | B の DDL が確定すれば、B を読んだ計画は断られる |
| witness | `m24_green_check` | `witnessAcrossFailedTouched` | 18,912 | A の DDL の prepare より前の計画の書き込みが、禁止の間は待ち、DDL の abort の後で確定する |
| witness | `m24_green_check` | `witnessTrialRejectedThenWrite` | 21,092 | |
| witness | `m24_green_check` | `witnessCheckCommittedThenWrite` | 131,224 | |
| witness | `m24_green_build` | `witnessReadAcrossIndex` | 60,431 | index の commit より前に計画した読みが、commit を適用したシャードで答えられる |
| witness | `m24_green_build` | `witnessPublicThenWrite` | 99,768 | |
| witness | `m24_green_drop` | `witnessDroppedAfterWrites` | 39,470 | |
| witness | `m24_green_split` | `witnessServedWhileDriverDead` | 6,887 | |
| witness | `m24_green_split` | `witnessPinnedSurvives` | 364 | |
| witness | `m24_green_split` | `witnessParentAnswersUncut` | 234 | |
| green | `m24_red_global` | `witnessAcrossUnrelated` | 163,707 | 同じ witness は、段 3 の形では届かない |
| green | `m24_red_global_commit_only` | `witnessAcrossUnrelated` | 267,282 | 全体の epoch を commit だけで進めても届かない |
| green | `m24_red_prepare_advances` | `witnessAcrossFailedRead` | 242,702 | prepare でも進めると、B の DDL が失敗しても、B を読んだ取引は確定できない |
| green | `m24_floor_green` | `floorSafe` | 1,903 | 床を表ごとに持ち、形を変えた表にだけ置き、読む表の行だけを読み戻す |
| red | `m24_floor_red_global` | `noRefusalUnrelated` | 483 | 段 3 の形: 床がシャードに 1 つ |
| red | `m24_floor_red_restore_all` | `noRefusalUnrelated` | 554 | 床は表ごとだが、読み戻すのは、すべての表の行 |
| red | `m24_floor_red_no_floor` | `noRestoreAcross` | 637 | 形を変えた表に床を置かない |
| witness | `m24_floor_green` | `witnessServedBelow` | 488 | B の DDL より古い T で、T より後に確定のある A を読み戻して答える |
| witness | `m24_floor_green` | `witnessRefusedB` | 641 | B の DDL より前の B の確定を読み戻す読みは、断られる |
| green | `m24_lock_green` | `holderSurvives` | 648 | prepare は行ロックを待ち、書き込み禁止に当たったロックを持つ取引は、遷移を取り消させる |
| red | `m24_lock_red_no_wait` | `holderSurvives` | 735 | prepare が行ロックを待たない |
| red | `m24_lock_red_no_wound` | `holderSurvives` | 86 | 書き込み禁止に当たった、ロックを持つ取引が、遷移を取り消させない |
| witness | `m24_lock_green` | `witnessDdlAfterTxn` | 636 | 書いた取引が確定し、DDL は、その後で確定する |
| witness | `m24_lock_green` | `witnessWoundThenCommit` | 430 | 別のシャードの書き込み禁止に当たった取引が、DDL を取り消させて確定する |
| witness | `m24_lock_green` | `witnessDdlBusy` | 207 | シャードのロックの待ちが上限を過ぎて DDL が失敗し、取引が確定する |
| green | `m24_boundary_green` | `boundarySafeAll` | 127 | M13 の設計を、表ごとに比べる形で |
| red | `m24_boundary_red_main` | `prefixOfScript` | 9 | M13 の `m13_red_main` |
| red | `m24_boundary_red_pin_only` | `ownDdlVisible` | 17 | M13 の `m13_red_pin_only` |
| red | `m24_boundary_red_repin` | `pinned` | 87 | M13 の `m13_red_repin` |
| red | `m24_boundary_red_retry_whole` | `prefixOfScript` | 121 | M13 の `m13_red_retry_whole` |
| red | `m24_boundary_red_ddl_anyway` | `prefixOfScript` | 18 | M13 の `m13_red_ddl_anyway` |
| red | `m24_boundary_red_global` | `noRefusalUnrelated` | 79 | すべての DDL の版と比べる (M13 と段 3 の形) |
| witness | `m24_boundary_green` | `witnessUnrelatedNoRetry` | 125 | 関係のない DDL が区切りの途中に入っても、やり直さずに終わる |
| witness | `m24_boundary_green` | `witnessRetriedAndDone` | 111 | |
| witness | `m24_boundary_green` | `witnessOtherDdlThenDone` | 92 | |
| green | `m24_boundary_red_global` | `witnessUnrelatedNoRetry` | 138 | 同じ witness は、すべての DDL の版と比べると届かない |
| green | `m24_m21_green_split_txns` | `epochSafeCommitOnly` | 75,003 | M21 の `m21_green_split_txns` を、commit だけで進める形で |
| green | `m24_m21_green_split` | `epochSafeCommitOnly` | 195,824 | M21 の `m21_green_split` を、commit だけで進める形で |

HEAVY=1 のときだけ流すもの。

| 種類 | インスタンス | invariant | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m24_m21_green_drop` | `epochSafeCommitOnly` | 723,604 | M21 の `m21_green_drop` を、commit だけで進める形で |
| green | `m24_m21_green_ddl2` | `epochSafeCommitOnly` | 525,350 | M21 の `m21_green_ddl2` を、同じく |
| green | `m24_m21_green_split_build` | `epochSafeCommitOnly` | 1,613,382 | M21 の `m21_green_split_build` を、同じく (725 秒) |
| red | `m24_m21_red_online` | `indexMatches` | 264,150 | M21 の赤を、commit だけで進める形で。以下同じ |
| red | `m24_m21_red_online` | `notRelied` | 264 | |
| red | `m24_m21_red_no_fence` | `indexMatches` | 231,053 | |
| red | `m24_m21_red_visible` | `notRelied` | 251 | |
| red | `m24_m21_red_no_drain` | `noWriteWhileFenced` | 9,226 | |
| red | `m24_m21_red_stale` | `indexMatches` | 214,606 | |
| red | `m24_m21_red_two_exits` | `oneExit` | 73,108 | |
| red | `m24_m21_red_two_exits` | `indexMatches` | 76,436 | |
| red | `m24_m21_red_repin` | `indexMatches` | 272,304 | |
| red | `m24_m21_red_repin` | `pinned` | 210,540 | |
| red | `m24_m21_red_scan_early` | `indexMatches` | 97,676 | |
| red | `m24_m21_red_no_recheck` | `indexMatches` | 693,961 | |
| red | `m24_m21_red_early_commit` | `indexMatches` | 318 | |
| red | `m24_m21_red_trial_no_fence` | `commitApplies` | 314,472 | |
| red | `m24_m21_red_trial_missing_ack` | `commitApplies` | 7,977 | |
| red | `m24_m21_red_trial_early` | `commitApplies` | 250,603 | |
| red | `m24_m21_red_trial_no_drain` | `commitApplies` | 290,508 | |
| red | `m24_m21_red_drop_no_fence` | `guardHolds` | 90,387 | |
| red | `m24_m21_red_drop_no_check` | `guardHolds` | 53,448 | |
| red | `m24_m21_red_drop_check_early` | `guardHolds` | 37,746 | |
| red | `m24_m21_red_drop_no_drain` | `guardHolds` | 81,102 | |
| red | `m24_m21_red_drop_no_drain` | `noResurrect` | 69,843 | |
| red | `m24_m21_red_drop_untied` | `guardHolds` | 89,290 | |
| red | `m24_m21_red_drop_missing_ack` | `noLostAfterReturn` | 1,568 | |
| red | `m24_m21_red_two_open` | `commitApplies` | 119,929 | |
| green | `m24_m21_red_ddl_during_move` | `servable` | 565,944 | 反例がない。移動の途中に prepare を記録しても、prepare は要求を古くせず、DDL が移動の終わりまで待つだけになる (設計の文書の「移動の途中の prepare」) |
| green | `m24_m21_red_ddl_during_move` | `epochSafeCommitOnly` | 565,944 | 同じインスタンスで、`noServeBelowAck` を除く M21 の不変条件の全部 (check.sh には入れていない) |
| red | `m24_m21_red_move_during_ddl` | `servable` | 24,924 | 逆向きは、この形でも破れる。移動の前に ok と答えたシャードの分で commit が記録され、移動の途中のシャードが適用できない |
| green | `m24_m21_red_end_early` | `servable` | 367,636 | 反例がない。理由は `ddl_during_move` と同じ |
| green | `m24_m21_red_end_early` | `epochSafeCommitOnly` | 367,636 | 同じインスタンスで、M21 の不変条件の全部 (check.sh には入れていない) |
| red | `m24_m21_red_pull_unfenced` | `moveKeepsWrites` | 1,230 | |
| red | `m24_m21_red_pull_unfenced` | `readConsistent` | 2,145 | |
| red | `m24_m21_red_pull_unfenced` | `sameShape` | 21,284 | |
| red | `m24_m21_red_fence_first` | `servable` | 58 | |
| red | `m24_m21_red_owner_unchecked` | `moveKeepsWrites` | 2,007 | |
| red | `m24_m21_red_owner_unchecked` | `readConsistent` | 2,674 | |
| red | `m24_m21_red_strict_epoch` | `pinnedSurvives` | 151 | |

M24 の本体の場面は、取引 1 件である。取引 2 件の場面 (M21 の index の作成、CHECK、DROP と同じ数) は、この作業の計算機では、取引 1 件の場面の数十倍を超えて 5 分で終わらなかったので、インスタンスを置いていない。
取引 2 件が index の項目を取り合う形は、M21 の場面を commit だけで進める形 (`m21_alt_commit_only_build`、`m24_m21_green_drop` など) が確かめる。表ごとの比べ方と取引 2 件の組み合わせは、確かめていない。

モデルにないもの。

- 時刻と、読みの答えの中身。本体の読みは、確定した最新の値を答えたかだけを見る。index の DDL の後で古い計画の読みに答えてよいことは、読みの経路が index と UNIQUE を使わない、という、計画と範囲のコードを読んだ結果に依る。モデルはそれを前提にしている (`changes` の表)。
- 名前の作り直し (DROP の後の CREATE、RENAME)。DROP は消すところまでである。
- 2PC の取引と、2 つ以上の表に書く取引。本体の取引は A の 1 行を書く。
- 記録の適用の活性。ほかの表の intent のために適用が飢えないことは、時相の性質としては確かめていない。
- `m24_lock` の取引は 1 件で、ロックを持つ取引どうしの順序 (wound-wait) は M9 が受け持つ。

#### 取り消させた DDL のやり直し (`m24_retry_*`)

2026-11-16 に足した。
`m24_lock` では、ロックを持つ取引が別のシャードで書き込み禁止に当たると、DDL を取り消させ、DDL は `SQLITE_BUSY` で失敗する。
行が 1 つのシャードにあれば、同じ時刻の並びで、DDL は 5 秒まで待ち、取引が確定すれば通る。DDL の成否が行の置き場所で決まり、規則 4 に反する。
`m24_retry_red_no_retry` (やり直さない、行は 2 つのシャード) は `asSqlite` を破り、同じ条件で行を 1 つのシャードに置いた `m24_retry_no_retry_same` は緑である。

決めた設計は、条件 6 つの積である。

| 条件 | 決定 | 外したときの赤 | 破れる不変条件 |
|---|---|---|---|
| `WAIT_LOCKS` | シャードは、開いている試みの prepare を、表の行のロックがある間は適用しない (`m24_lock` のまま) | `m24_retry_red_no_wait` | `holderSurvives` |
| `WOUND` | ロックを持つ取引の文が、開いている試みの書き込み禁止に当たったら、Worker が Meta に、その試みを取り消させる (`m24_lock` のまま) | `m24_retry_red_no_wound` | `holderNotDelayed` |
| `HOLD` | 禁止に当たったシャードは、その書き込みを断る (`TableLocked`) ときに、行のロックを取引に与える (書かずに) | `m24_retry_red_no_hold` | `noReblock`、活性 `ddlTerminates` |
| `RETRY` | 進める側は、取り消された DDL を、新しい試みでやり直す | `m24_retry_red_no_retry` | `asSqlite` |
| `KEEP_BUDGET` | やり直しも、DDL を始めたときの待ちの期限 (5 秒。遷移ごとの lease とは別で、進める側が持つ) の中で行う。期限が来たら、開いている試みを取り消し、DDL は `SQLITE_BUSY` で失敗する | `m24_retry_red_restart` | `asSqlite` |
| `FRESH_EPOCH` | やり直しは、新しい epoch の prepare を記録し、全部のシャードの ok を集め直す | `m24_retry_red_same_epoch` | `checkSawRows` |

やり直すだけでは足りない。
`HOLD` がないと、取り消しの後で、禁止に当たったシャードが、取引の書き込みより先に、やり直しの prepare を適用し得る。
取引はまた禁止に当たり、取り消しとやり直しが繰り返す。
モデルでは、内部の手は時刻を使わないので、これは同じ刻みの中で限りなく続く (`ddlTerminates` の反例)。
実際の時刻では、繰り返しが期限まで続き、DDL が `SQLITE_BUSY` で失敗し、取引の書き込みはそれまで待つ。行が 1 つのシャードにあれば起きないので、置き場所で決まる失敗である。
`noReblock` (取引は、同じシャードで、同じ DDL の禁止に 2 度当たらない) は、この繰り返しを、不変条件として捕まえるための代わりの性質である。本来の性質は、時刻が上限まで進むこと (`retryLive` の中の `timeAdvances`) である。

時刻は、刻み (`tick`) で進む。刻みは、内部の手 (シャードの適用と ok、進める側の commit とやり直しと期限、禁止に当たったロックと取り消させる手、送られた文の実行) がどれもできないときにだけ進む。RPC が 5 秒に比べて十分に速い、という仮定である。
利用者の手 (取引の文を送る、DDL を始める) は、いつでもよい。期限は 2 刻み、時刻は 0〜4 である。
試みの記録は、シャードごとに、いまの試みについての位置と、前の試みの禁止がまだ残っているかだけで表した。閉じた試みの prepare と終わりは待たずに続けて適用するので、1 手にまとめた。やり直しの回数に上限を置かずに、状態は有限になる。

`asSqlite` は、DDL の結果を、利用者の時刻 (x1 の書き込みを送った刻み、`COMMIT` を送った刻み、DDL を始めた刻み) だけで決める。
DDL が `SQLITE_BUSY` になるのは、x1 を DDL より前の刻みに送り、期限の刻みまでに `COMMIT` を送らなかったときだけで、それも期限より前には失敗しない。そうでなければ確定する。DDL は期限までに終わる。
決め方に置き場所を使わないので、どの置き場所でも結果が同じになる。
同じ刻みの競り (x1 を DDL を始めた刻みに送る、`COMMIT` を期限の刻みに送る) は、SQLite でもどちらが先にロックを取るかで決まるので、両方の結果を許す。
witness は競りのない時刻だけで書き、置き場所 (同じシャード、別のシャード) ごとに、確定と `SQLITE_BUSY` の 4 つが届くことを確かめた。

2026-11-16 に、TLC (heap 2.5 GB、4 workers) で流した。
TLC の 14 個 (緑 2、赤 6、witness 4、活性 2) は合わせて 191 秒、`run` の試験 8 モジュール (9 本) も通った。load average が 3〜4 の計算機で測った。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m24_retry_green` | `retrySafe` | 6,210 | 決めた設計。行の置き場所は 4 通り |
| green | `m24_retry_no_retry_same` | `retrySafe` | 1,956 | やり直さない形でも、行が 1 つのシャードにあれば SQLite と同じ |
| red | `m24_retry_red_no_retry` | `asSqlite` | 663 | やり直さない (`m24_lock` の形)。行が 2 つのシャードにあると、DDL が期限より前に `SQLITE_BUSY` で失敗する |
| red | `m24_retry_red_restart` | `asSqlite` | 3,598 | やり直すたびに期限を数え直す。DDL が最初の期限を過ぎても終わらない |
| red | `m24_retry_red_same_epoch` | `checkSawRows` | 4,720 | やり直しが、取り消された試みの prepare の epoch と ok を使う。取引の x2 より前の Q の ok が、commit に数えられる |
| red | `m24_retry_red_no_hold` | `noReblock` | 1,625 | 禁止に当たった取引に、シャードがロックを与えない。取り消しの後で Q がやり直しの prepare を先に適用し、取引がまた当たる |
| red | `m24_retry_red_no_wait` | `holderSurvives` | 2,686 | prepare が行ロックを待たない |
| red | `m24_retry_red_no_wound` | `holderNotDelayed` | 852 | 取引が DDL を取り消させない。x2 は Q の禁止で、P の prepare は取引のロックで待ち、期限まで時刻が進む |
| witness | `m24_retry_green` | `witnessWoundRetryCommit` | 5,917 | 行が 2 つのシャード。取り消し、やり直し、取引が期限のうちに確定し、DDL が確定する |
| witness | `m24_retry_green` | `witnessSplitBusy` | 6,210 | 行が 2 つのシャード。取引が期限を過ぎてロックを持ち、やり直した DDL が期限に失敗し、取引はその後で確定する |
| witness | `m24_retry_green` | `witnessSameCommit` | 3,650 | 行が 1 つのシャード。DDL は取引を待ち、その確定の後で確定する |
| witness | `m24_retry_green` | `witnessSameBusy` | 4,860 | 行が 1 つのシャード。取引が期限を過ぎてロックを持ち、DDL が期限に失敗する |
| live | `m24_retry_green` | `retryLive` | 6,210 | 始めた DDL は終わり、時刻は上限まで進み、送られた文は答えを得る (内部の手と刻みに弱い公平性) |
| live red | `m24_retry_red_no_hold` | `ddlTerminates` | 7,780 | 取り消しとやり直しが、同じ刻み (時刻 0) の中で限りなく続く |

既定の節は、これで TLC の 70 個 (M24 の節の緑、赤、witness 66 個と活性 2 個、`m24b` の緑 2 個) と、`run` の試験 31 モジュール (35 本。2026-11-16 に全部流して数えた。足す前の 23 モジュールは 26 本だった) になる。上の 56 個と 23 モジュールの結果は、足す前に流したものである。

`m24_retry` にないもの。

- ロックの TTL。`asSqlite` は、ロックが切れない取引についての性質である (TTL は `m24_lock` にある)。TTL はシャードごとで、そのシャードで文を実行したときだけ延びるので、ロックが切れるかどうかは、取引のほかの文がどのシャードに行くかでも変わる (設計の文書の「持ち主の判断が要ること」の 6)。
- `COMMIT` が書き込み禁止に当たる形。ロックを持つシャードでは prepare がロックを待つので、TTL がなければ起きない。`HOLD` は x2 の書き込みが当たる形だけを持つ。
- 取引 2 件以上が、順に DDL を取り消させる形。取引は 1 件で、取り消させるのは高々 1 回である。`m24_retry_red_restart` が示すのは、DDL の結果が期限を過ぎてから決まることで、限りなく延びることではない。
- 進める側が止まる形 (DDL の文を受けた Worker が落ちる)。
- `m24_retry_red_same_epoch` は、取り消された試みの ok を使い続ける形だけである。シャードが同じ epoch の prepare を重複として読み飛ばす形は、モデルにない。
- 行で失敗する DDL (CHECK の試し、UNIQUE の重複)。その abort はやり直さない、という設計の規則は確かめていない。

### M24c `m24c_lock_holders.qnt` — DDL が待つ表の集合と、ロックを与える 1 つの判断 (不変条件 16)

2026-11-17 に、実装より先に書いた。設計は [docs/design-catalog-epoch.md](../docs/design-catalog-epoch.md) の「ロックを与える判断と fence」にある。

M24 の `m24_retry` は、悲観の取引 1 件と、書き込みのロックだけを持つ。表ごとの epoch を実装した後で、見直しと生成器 (`test/ddl-lock-holders.ts`) が、同じ場所に欠陥を 3 つ見つけた。

| | 欠陥 | `m24_retry` に現れなかった理由 |
|---|---|---|
| D1 | ロックを取る読み (`BEGIN IMMEDIATE` の主キーの読み) が、書き込み禁止の表でロックを得る。全シャードが prepare を適用した後に始めた取引が、DDL を取り消させる | ロックを取る読みがない |
| D2 | 一意でない `CREATE INDEX` と `DROP INDEX` は、表の書きの epoch を進めるのに、fence が空で、行ロックの持ち主を待たない | X の DDL は X を fence に持つものとしていた |
| D3 | シャードが行ロックの持ち主を待っている間に、新しい取引がロックを得る。その取引がロックを持ち続けると、DDL は失敗する。行が、もう prepare を適用したシャードにあれば、取引は待ち、DDL は確定する (規則 4) | 取引が 1 件 |

M24c は、`m24_retry` の時刻の数え方 (刻みは、内部の手がどれもできないときにだけ進む。期限は 2 刻み、時刻は 0〜4) をそのまま使い、取引を 2 件にしたモデルである。M24 のファイルは変えていない。
取引は、ロックを取る文を 2 つ実行して `COMMIT` する。行の置き場所は init が選ぶ (取引 1 の 1 つ目の行は P。対称なので、置き場所は 8 通り)。取引の形は 4 つある。

- `WRITER`: SQL の `BEGIN`。文は 2 つとも書き込み。
- `IMMEDIATE`: `BEGIN IMMEDIATE`。1 つ目の文は、主キーで読んでロックを取る読み、2 つ目は書き込み。
- `READER`: 素の `BEGIN` で、DDL より前に X をロックなしで読んだ。文は 2 つとも書き込み。DDL の確定の後に、計画し直せない (SQLite の `SQLITE_BUSY_SNAPSHOT`)。
- `OPTIMISTIC`: 楽観の取引 (Worker の中の `Db.begin()`)。行ロックを取らない。文は `COMMIT` の 1 つで、溜めた 1 行の書き込みを、行のシャードへ送る。待たない。X が書き込み禁止か、表定義が古ければ、競合になる。

シャードの、いまの試みについての位置は 4 つである。`UNSEEN` (prepare を見ていない)、`PENDING` (見たが、X の行ロックがあるので適用を待っている)、`FENCED` (適用した。書き込み禁止)、`ENDED` (終わりを適用した)。
`m24_retry` の条件のうち `WAIT_LOCKS`、`WOUND`、`HOLD`、`KEEP_BUDGET`、`FRESH_EPOCH` は、決めたとおりに固定した。`RETRY` は、下の `ONE_RESTART` に替えた。

決めた設計は、条件 5 つの積である。

| 条件 | 決定 | 外したときの赤 | 破れる不変条件 |
|---|---|---|---|
| `ANY_DEP` | シャードは、行ロックを与えるかを、1 つの判断で決める。要求が表に書き込みとして頼るか、読みとして頼るか (ロックを取る読み) を見ない | `m24c_red_reads` (D1) | `asSqlite`、`preparedStays` |
| `FENCE_COVERS` | DDL が書きの epoch を進める表は、その DDL の fence に入る (prepare は、その表の行ロックを待ち、書き込みを止める) | `m24c_red_fence` (D2) | `holderSurvives` |
| `CLOSE_WINDOW` | シャードは、prepare の適用を待ち始めた時 (`PENDING`) から、X の新しいロックを、X のロックを持たない取引に与えず、その取引の書き込みも受けない (適用した後の書き込み禁止と、同じ 1 つの判断) | `m24c_red_window` (D3) | `asSqlite`、`placementFree`、`optimisticOutcome` |
| `ONE_RESTART` | ロックを持つ取引が書き込み禁止に当たって試みを取り消させるとき、Meta は、取り消しと、やり直しの prepare (新しい epoch、同じ期限) を、1 手で記録する。DDL が始まってから終わるまで、開いている試みのない時がない | `m24c_red_gap` | `asSqlite` |
| `HOLDS_ANYWHERE` | 「X のロックを持つ取引」は、X のロックをどのシャードに持っていてもよい (要求が運ぶ。`m24_retry` の `HOLD` と同じ) | `m24c_red_holder_here` | `holderNotDelayed` |

**待つ間の新しいロックの要求の扱い**。断らずに、DDL の後ろで待たせる。待ちは DDL が終わるまでで、DDL は期限 (5 秒) までに終わる。
`SQLITE_BUSY` で断る案は採らない。SQLite では、DDL が書き込みのロックを待つ間に来た書き手は、busy_timeout まで待ち、DDL が終われば通る。すぐに断ると、SQLite では通る文が失敗する。
`BEGIN IMMEDIATE` の取引と、書き込みから始める取引は、何も読んでいないので、DDL が確定した後の表定義で計画し直して通る (`writersSurvive`)。
DDL の前に読んだ取引 (`READER`) は、DDL が確定していれば断られ、失敗していれば通る (`readerOutcome`)。SQLite でも、読んだ後に別の接続が確定した取引の書き込みは `SQLITE_BUSY_SNAPSHOT` になる。
ロックを取らない書き込み (`OPTIMISTIC` の `COMMIT`) は、待たない。DDL が進んでいる間は、適用を待っているシャードでも、prepare を適用したシャードでも、競合になる (`optimisticOutcome`。楽観の取引の `COMMIT` が DDL のために競合になるのは、前からある SQLite との違いである)。

**許す結果**。SQLite の書き込みのロックに、公平な列はない。持ち主 H が確定した時、待っていた DDL と、待っていた新しい書き手 R の、どちらが先にロックを取るかは決まっていない。R が先に取って期限まで持てば、DDL は `SQLITE_BUSY` になる。
D∞ は、そのうちの片方だけを起こす。DDL を始めた刻みより後の刻みに最初のロックを求めた取引は、いつも DDL の後ろになる。
だから DDL の結果は、DDL より前の刻みにロックを求めた取引の時刻だけで決まる (`asSqlite`)。そういう取引が期限の刻みまでに `COMMIT` を送らなかったときだけ `SQLITE_BUSY` で、期限より前には失敗しない。DDL は期限までに終わる。
同じ刻みの競り (最初のロックを DDL を始めた刻みに求める、`COMMIT` を期限の刻みに送る) は、SQLite と同じく、両方を許す。
`placementFree` は、競りのない予定では、終わった DDL の結果が、利用者の時刻だけの関数と等しいことである。行の置き場所も、取引の形も、使わない。1 つのシャードと 2 つのシャードで、結果が同じになる。

**提案されていた不変条件から直したところ** (モデルが示したもの)。

1. 禁止は、試みごとではなく、DDL が終わるまで続かなければならない。`m24_retry` の形 (進める側が、取り消しを知ってからやり直す) では、取り消しを適用したシャードは、やり直しの prepare を見るまで、禁止も待ちもない。DDL の後ろで待っていた取引が、その間にロックを得て、持ち続けると、DDL は失敗する (`m24c_red_gap`)。取り消させる手は、行が 2 つのシャードにあるときだけ起きるので、行が 1 つのシャードにあれば緑である (`m24c_gap_one_shard`)。`CLOSE_WINDOW` だけでは、規則 4 が残る。`ONE_RESTART` は、取り消しとやり直しの prepare を Meta の 1 手にして、間をなくす。
2. 「ロックを持たない取引」は、そのシャードではなく、どのシャードにも X のロックを持たない取引でなければならない。そのシャードで見ると、P にロックを持つ取引の、Q (別の取引を待っている) への書き込みが、DDL の期限まで待たされる (`m24c_red_holder_here`。行が 1 つのシャードにあれば待たない、`m24c_holder_here_one_shard`)。
3. 止めるのは、ロックだけでなく、書き込みもである。適用を待っているシャードが、ロックを取らない書き込みを受けると、楽観の取引の `COMMIT` は、行が 1 つのシャードにあれば通り、prepare を適用したシャードにあれば競合になる (`m24c_red_window` の `optimisticOutcome`。`m24c_window_apart` は緑)。書き込みの禁止と、ロックを与える判断を、1 つにする。
4. fence に入れるのは、いまある利用者の表だけである (モデルの外。設計の文書に理由を書いた)。内部の表 (`__gidx_<index>`) を止めると、行ロックを持つ取引の `COMMIT` が、index の項目のシャードで断られ、成否が項目の置き場所で決まる。

不変条件は `lockSafe` にまとめた。

- `asSqlite`、`placementFree`: 上のとおり。
- `holderSurvives`: X の行ロックを持つ取引は、DDL のために断られない。
- `writersSurvive`: 断られるのは `READER` と `OPTIMISTIC` だけである。
- `readerOutcome`: DDL より後の刻みに最初の書き込みを求めた `READER` は、DDL が確定したときにだけ断られる。
- `optimisticOutcome`: DDL より後の刻みに `COMMIT` を送った `OPTIMISTIC` が確定するのは、DDL が、その刻みまでに失敗して終わっていたときだけである。
- `holderNotDelayed`: ロックを持つ取引の文は、時刻をまたいで待たない。
- `waitsOnlyForDdl`: 文が時刻をまたいで待つのは、DDL が進んでいる間だけである。
- `preparedStays`: 全シャードが prepare を適用して ok と答えた試みは、取引に取り消されない。
- `noReblock`、`checkSawRows`: `m24_retry` と同じ。

2026-11-17 に、TLC (heap 2.5 GB、3 workers) で流した。`check.sh` の節は、TLC の 23 個 (緑 7、赤 7、witness 8、活性 1) と `run` の試験 8 モジュール (12 本) で、327 秒だった。ほかの作業が並んで動いていて、load average が 9 から 11 の計算機で測った (TLC の 1 回の起動に、状態の数に依らず 10 秒ほどかかるので、行の数で決まる)。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m24c_green` | `lockSafe` | 1,479,176 | 決めた設計。取引 2 件 (`WRITER` か `IMMEDIATE`)、置き場所 8 通り |
| green | `m24c_green_reader` | `lockSafe` | 324,939 | 取引 2 が `READER` |
| green | `m24c_green_optimistic` | `lockSafe` | 80,880 | 取引 2 が `OPTIMISTIC` |
| red | `m24c_red_reads` | `asSqlite` | 76,499 | D1。後から来た `BEGIN IMMEDIATE` の取引の読みが、禁止の表でロックを得る。続く書き込みが試みを取り消させ、やり直しはその取引を待って、期限に失敗する |
| red | `m24c_red_reads` | `preparedStays` | 10,843 | 同上。全シャードが ok と答えた試みが、取り消される |
| red | `m24c_red_fence` | `holderSurvives` | 24,114 | D2。prepare は行ロックを待たず、DDL はすぐに確定し、行を書いた取引の次の書き込みが断られる |
| red | `m24c_red_window` | `placementFree` | 25,164 | D3。行は全部 1 つのシャード。待つ間に来た取引がロックを持ち続け、DDL は、前からの取引が期限のうちに確定しても失敗する (`asSqlite` も破れる) |
| red | `m24c_red_window` | `optimisticOutcome` | 3,406 | 同上。待っているシャードが、楽観の取引の `COMMIT` を受ける |
| green | `m24c_window_apart` | `lockSafe` | 59,699 | 同じ形 (待つ間も与える) でも、2 つの取引の行が別のシャードにあれば SQLite と同じ。上の赤と合わせて、成否が置き場所で決まる |
| red | `m24c_red_gap` | `asSqlite` | 291,454 | やり直しを、進める側が後から記録する。取り消しとやり直しの間に、待っていた取引がロックを得る |
| green | `m24c_gap_one_shard` | `lockSafe` | 26,844 | 同じ形でも、行が 1 つのシャードにあれば、取り消しが起きず、SQLite と同じ |
| red | `m24c_red_holder_here` | `holderNotDelayed` | 9,957 | 待っているシャードが、そのシャードにロックを持つ取引にだけ与える |
| green | `m24c_holder_here_one_shard` | `lockSafe` | 26,844 | 同じ形でも、行が 1 つのシャードにあれば待たされない |
| witness | `m24c_green_one` | `witnessLateWaitsOne` | 93,713 | 行が 1 つのシャード。待つ間に来た `BEGIN IMMEDIATE` の取引が待ち、DDL が確定し、取引も確定する |
| witness | `m24c_green_apart` | `witnessLateWaitsTwo` | 101,277 | 同じ予定で、後から来た取引の行が、prepare を適用したシャードにある |
| witness | `m24c_green_one` | `witnessLateBlockedPending` | 5,490 | 後から来た取引が、待っているシャードで、与えられずに待っている |
| witness | `m24c_green_cross` | `witnessRestartKeepsWaiting` | 84,504 | 取り消しとやり直しをまたいで、後から来た取引が待ち続け、DDL が確定する |
| witness | `m24c_green_cross` | `witnessBusyThenLate` | 61,850 | 持ち主が期限を過ぎてロックを持ち、DDL が期限に失敗し、待っていた取引はその後で通る |
| witness | `m24c_green_cross` | `witnessTwoHolders` | 42,889 | 2 つの持ち主。片方の、もう片方を待つシャードへの書き込みが、取り消させずに通る |
| witness | `m24c_green_reader` | `witnessReaderRefused` | 131,064 | DDL の前に読んだ取引は、DDL の確定の後で断られる |
| witness | `m24c_green_optimistic` | `witnessOptimisticBusyPending` | 10,801 | 楽観の取引の `COMMIT` が、待っているシャードで競合になる |
| green | `m24c_red_window` | `witnessLateBlockedPending` | 58,086 | 同じ witness は、待つ間も与える形では届かない |
| live | `m24c_green_cross` | `lockLive` | 86,724 | 始めた DDL は終わり、時刻は上限まで進み、送られた文は答えを得る (内部の手と刻みに弱い公平性) |

`m24c_green_one`、`m24c_green_apart`、`m24c_green_cross` は、`m24c_green` の置き場所の 1 つで、witness を速く見つけるための場面である (`m24c_green_cross` は、活性の場面でもある)。
`check.sh` の行の数を抑えるために、次の 6 つは、`check.sh` に入れていない。2026-11-17 に 1 度流して、期待どおりだった: `m24c_green_cross` の `lockSafe` (緑、86,724。`m24c_green` に含まれる)、`m24c_red_window` の `asSqlite` (赤、18,376)、witness の `witnessLateBlockedFenced` (`m24c_green_cross`、3,255)、`witnessReaderPasses` (`m24c_green_reader`、208,597)、`witnessOptimisticBusyFenced` (`m24c_green_optimistic`、10,608)、`witnessOptimisticAfterBusy` (同、25,093)。
赤と witness の状態数は、反例が見つかるまでに調べた数で、実行ごとに少し変わる。
`run` の試験は、赤ごとの反例の手順と、同じ利用者の時刻で置き場所だけを変えた緑の手順である (`m24c_red_window` の `windowTest` と `windowOptimisticTest`、`m24c_window_apart` の `apartTest` と `apartOptimisticTest`、`m24c_red_gap` の `gapTest` と `m24c_gap_one_shard` の `oneShardTest`)。

M24c にないもの。

- ロックの寿命 (M25 の取引の lease)。`asSqlite` は、ロックが切れない取引についての性質である。
- 行ロックの取り合い。2 つの取引の行は別である。行を待っていた要求が、DDL が始まった後に起こされる形は、モデルにない。実装は、ロックを与える判断を、起こされた後の、与える直前に置く。
- autocommit の書き込み。ロックを取らず、止められれば、待って、新しい表定義で通る (`OPTIMISTIC` と違って、送り直せる)。成否は変わらない。
- 全シャードが prepare を適用した後の仕事 (index の行の走査など) の長さ。モデルの DDL は、全シャードが ok と答えれば、同じ刻みで確定する。実装では、その間の書き込みとロックの要求は、今の書き込み禁止の待ちの上限 (30 秒) まで待つ。
- 取引 3 件以上、シャード 3 つ以上。
- `COMMIT` が書き込み禁止に当たる形 (未解決の問題 59)、進める側が止まる形、行で失敗する DDL。`m24_retry` と同じ。
- fence に入れる表の選び方 (内部の表、まだない名前)。モデルの表は X の 1 つである。

### M24d `m24d_commit_at_fence.qnt` — 行ロックを再起動で失った取引の COMMIT が、表の書き込み禁止に当たる (未解決の問題 59)

2026-11-17 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「Worker 側の残り (2026-11-17)」の 4 にある。
[docs/design-catalog-epoch.md](../docs/design-catalog-epoch.md) の「表ごとの epoch」は、X の行のロックを持つ取引の書き込みか COMMIT が書き込み禁止に当たったら、シャードがロックを与え、Worker が DDL を取り消させる、と約束している。
実装したのは書き込みの文の形だけで、M24 の `m24_retry` と M24c も、書き込みの文だけを持つ。

ロックを持つシャードでは、prepare がロックを待つので、ロックが生きている取引の COMMIT は、書き込み禁止に当たらない。
当たるのは、ロックを故障で失ったときである。
取引が x1 (P) と x2 (Q) を書き、P が再起動して、メモリの x1 のロックが消える。
X の DDL を始めると、P は prepare を適用し、Q は x2 のロックを待つ。
取引の COMMIT は、P で書き込み禁止に当たる (`test/commit-hits-fence-after-lock-loss.test.ts`。いまは、取引が SQLITE_BUSY で失敗する)。

COMMIT を 1 手にすると、要るものが見えない。
M24d は、COMMIT を、参加者ごとの prepare と、anchor の決着と、後から届く abort に分けた。
いまの `prepareSync` は、どの出口でも、取引の行ロックを放す。anchor は、中止を記録すると Worker にすぐ答え、参加者の intent を消す abort は後から届く (`decideAbort`)。
Q が先に prepare を通すと、x2 のロックは放され、P が断り、中止が Q の intent を消す。Q で DDL の prepare を待たせるものがなくなる。

決めた規則は、COMMIT を、X の行ロックを持つ取引の文として、書き込みの文と同じに扱うことで、条件 6 つの積である。DDL の規則は、M24c の決めた設計に固定した。

| 条件 (定数) | 決定 | 外したインスタンス | 破れる不変条件 |
|---|---|---|---|
| `HOLD_COMMIT` | COMMIT の書き込みが、開いている試みの書き込み禁止に当たったシャードは、断るときに、その行のロックを取引に与える | `m24d_red_no_hold` | `noReblock` |
| `VALIDATE_FIRST` | そのシャードは、与える前に、その書き込みを確かめる。取引が書いた後に別の接続が書いた行なら、競合で断り、ロックを与えない | `m24d_red_unvalidated` | `lockProtects` |
| `WOUND_COMMIT` = 1 | Worker は、COMMIT が書き込み禁止だけで断られたら、Meta に開いている試みを取り消させ (M24c の `ONE_RESTART`)、COMMIT をやり直す | `m24d_red_today` (0。いまのコード)、`m24d_red_wait` (2。禁止が解けるのを待つ) | `holderSurvives` (0)、`asSqlite` (2) |
| `KEEP_LOCKS` = 1 か 2 | 中止された試みの後も、取引の行は、ロックか intent に守られ続ける。1 は、prepare がロックを放さない (intent と並べて持つ)。2 は、prepare はいまと同じく放し、やり直す中止の abort が、消す intent の行のロックを与え直す | `m24d_red_release` (0。いまの `prepareSync`) | `holderSurvives` |
| `OWN_ABORTED` | やり直しの prepare は、同じ取引の、中止と決まった前の試みの intent を、競合に数えない (M23k と同じ規則) | `m24d_red_own_intent` | `holderSurvives` |
| `NEW_ID` | やり直しは、新しい 2PC の ID で行う (ID は中身の指紋で、DDL を取り消させただけでは同じ ID になる) | `m24d_red_same_id` | `holderSurvives` |

持ち主の判断が要る選択肢が 1 つある。
`WOUND_PREPARED` が true なら、全部のシャードが ok と答えた試みも取り消させ、false なら Meta が断り、COMMIT は失敗する。
全部のシャードが ok と答えられるのは、取引が、書いたときのロックを全部失っていたときだけである。

時刻、内部の手、刻みは `m24_retry` と同じである (刻みは、内部の手がどれもできないときにだけ進む。期限は 2 刻み、時刻は 0〜4)。
場面は、表 X、行 x1 と x2 (置き場所は init が 4 通りから選ぶ)、悲観の取引 1 件 (x1 を書き、x2 を書き、COMMIT する)、X の DDL 1 回、別の接続の autocommit の書き込み (取引が書いた行を、ロックも intent もないときに書く) である。
故障はシャードの再起動で、メモリの行ロックが消え、intent と DDL の列の適用は残る。COMMIT の prepare が飛んでいる間には起こさない。

| 不変条件 | 意味 |
|---|---|
| `asSqlite` | `m24_retry` と同じ。ただし、DDL が、取引がロックを持ち続けたはずの間に確定してよいのは、その時、取引が書いたときのロックを全部失っていたときだけである |
| `holderSurvives` | 取引が失敗するのは、別の接続が取引の書いた行を書いたときか、取引が書いたときのロックを全部失っていて DDL に当たったときだけである。自分の前の試みの intent や、同じ ID の記録では失敗しない |
| `faultFree` | 再起動のない走りでは、取引は失敗せず、COMMIT は書き込み禁止に当たらない |
| `holderNotDelayed`、`noReblock`、`checkSawRows` | `m24_retry` と同じ。`noReblock` は、禁止で断ったシャードが、取り消させるまでに再起動して、与えたロックが消えていた取り消しを数えない |
| `serializable` | 確定した取引の書いた行は、取引が書いた後に別の接続に書かれていない |
| `lockProtects` | 取引がロックを持つ行は、取引が書いた後に別の接続に書かれていない (M25 と同じ) |
| `preparedStays` | 全部のシャードが ok と答えた試みを取り消させるのは、書いたときのロックを全部失った取引だけである (`preparedStaysStrict` は M24c のまま、全く取り消さない) |
| `commitSafe` | 上の論理積 (`preparedStaysStrict` を除く) |

時相の性質 `commitLive` は、始めた DDL が終わり、時刻が上限まで進み、送られた文が答えを得ることである。

2026-11-17 に、TLC (heap 2.5 GB、3 workers) で流した。load average は 9 前後だった。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m24d_green` | `commitSafe` | 132,560 | 決めた規則 (`KEEP_LOCKS` は形 1。形は持ち主の判断。`WOUND_PREPARED` = true)。再起動 1 回、別の接続の書き込み、置き場所 4 通り |
| green | `m24d_green_regrant` | `commitSafe` | 132,560 | `KEEP_LOCKS` の形 2。到達状態の数は、この場面では形 1 と同じだった |
| green | `m24d_green_guarded` | `commitSafe` | 116,428 | `WOUND_PREPARED` = false |
| green | `m24d_green_no_fault` | `commitSafe` | 8,638 | 再起動なし。COMMIT は書き込み禁止に当たらず、取引は失敗しない |
| red | `m24d_red_today` | `holderSurvives` | 14,087 で反例 | いまのコード。x1 のロックを失った取引の COMMIT が P の禁止に当たり、競合で失敗する。x2 のロックは持ち続けていた |
| red | `m24d_red_wait` | `asSqlite` | 43,380 で反例 | 取り消させずに、禁止が解けるのを待つ。DDL は Q で取引のロックを待ち、互いに期限まで待って、DDL が SQLITE_BUSY になる |
| red | `m24d_red_no_hold` | `noReblock` | 38,727 で反例 | P がロックを与えない。取り消しの後、P がやり直しの prepare を先に適用し、やり直した COMMIT が P でまた当たる |
| red | `m24d_red_release` | `holderSurvives` | 113,385 で反例 | Q の prepare が x2 のロックを放す。中止が Q の intent を消すと、Q が DDL の prepare を適用し、DDL が確定し、やり直した COMMIT は古い計画として断られる |
| red | `m24d_red_own_intent` | `holderSurvives` | 44,809 で反例 | やり直しの prepare が、Q に残った前の試みの intent で断る |
| red | `m24d_red_same_id` | `holderSurvives` | 15,236 で反例 | やり直しが同じ ID を使い、anchor が記録した中止を答える |
| red | `m24d_red_unvalidated` | `lockProtects` | 7,298 で反例 | x1 のロックが消えた後に別の接続が x1 を書き、P が確かめずに x1 のロックを与える |
| witness | `m24d_green` | `witnessCommitAtFence` | 119,555 | 問題 59 の形。行が 2 つのシャード。ロックを 1 つ失った取引の COMMIT が、DDL の後の刻みに禁止に当たり、取り消させて確定し、DDL もその後で確定する |
| witness | `m24d_green` | `witnessBusyThenCommit` | 66,312 | 同じく、取引が期限を過ぎて COMMIT を送る。DDL は期限に SQLITE_BUSY になり、取引はその後で確定する |
| witness | `m24d_green` | `witnessLostAllWound` | 84,289 | ロックを全部失った取引が、全部のシャードが ok と答えた試みを取り消させて確定する |
| witness | `m24d_green` | `witnessOwnIntent` | 44,325 | やり直しの prepare が、前の試みの intent を消して通り、確定する |
| live | `m24d_green` | `commitLive` | 132,560 | |

`check.sh` の M24d の節 (HEAVY なし) は 25 件 (TLC 16 と `run` の試験 9 モジュール) で、207 秒かかった。
HEAVY=1 のときだけ流すもの: 再起動 2 回の `m24d_green2` の `commitSafe` (緑、599,226)、`m24d_green_guarded` の `preparedStaysStrict` (緑、116,428)、witness の `witnessLostAllRefused` (`m24d_green_guarded`、11,114。ロックを全部失った取引が DDL のために失敗する) と `witnessConflictNoWound` (`m24d_green`、31,066。別の接続がロックの消えた行を書き、COMMIT は禁止のシャードの確かめで競合になり、DDL は取り消されない)。
決定的な run は、`m24d_green` (問題 59 の再現の順序) と `m24d_green_regrant` に 1 本ずつ、赤に 1 本ずつある。

わかったこと。

- COMMIT が禁止に当たる形を直すには、書き込みの文の規則 (HOLD と WOUND) を COMMIT に広げるだけでは足りない。COMMIT は 2PC なので、中止された試みが、参加者に何を残すかが要る。いまの `prepareSync` はロックを放し、中止は intent を消すので、取り消させる前に DDL が確定する (`m24d_red_release`)。やり直しは、自分の残った intent (`OWN_ABORTED`) と、同じ ID の中止の記録 (`NEW_ID`) に当たる。
- `KEEP_LOCKS` の 2 つの形は、どちらも緑で、到達状態の数は、この場面では同じだった。DDL の prepare を待たせるのは、ロックと intent のどちらでもよいからだと読んでいるが、同じ振る舞いであることを確かめたわけではない (決着と abort の間にシャードが再起動すると、形 1 は残したロックを失い、形 2 は abort がロックを与え直す)。
- ロックを与える前の確かめ (`VALIDATE_FIRST`) は、M25 の `EXTEND_ONLY` と同じ理由で要る。COMMIT の行は、取引がもう書いた行で、ロックが消えていた間に別の接続が書いたかもしれない。
- 故障のない走りでは、COMMIT は書き込み禁止に当たらない (`faultFree`)。置き場所をまたぐ性質は、M24c と同じく、その走りについて言う。故障のある走りでは、取引が失敗し得るのは、ロックを全部失ったときだけで、行が 1 つのシャードにあれば 1 回の再起動で全部を失う。
- `noReblock` は、最初の形では、禁止で断ったシャードが、取り消させる前にもう一度再起動した走り (再起動 2 回) で破れた。そこでは、与えたロックが消えたので、もう一度当たるのは正しい。数えるのは、与えたロックが残っているうちの取り消しだけにした。

モデルにないもの。

- `KEEP_LOCKS` = 1 は、1 つの行にロックと intent を並べて持つ。行ロックの待ちと wound-wait (M9) が、その形を見ていない。取引は 1 件なので、このモデルも見ない。
- 取引 2 件、prepare が飛んでいる間の再起動、RPC の喪失と再送。
- anchor の prepare の順序 (anchor は最後に prepare する)。参加者の prepare は、順に依らない手にした。
- ロックの寿命 (M25 の lease)。ロックは、再起動のほかでは消えない。

### M24e `m24e_build_wound.qnt` — index を作っている最中の DDL を、ロックを全部失った取引が取り消させる (未解決の問題 67)

2026-11-18 に書いた。
実装より先に書いたモデルである。
問いと答え、規則ごとのスイッチと生成器は、[docs/design-refresh-across-move.md](../docs/design-refresh-across-move.md) の「確定の再送と index の作成の期限 (2026-11-18)」にある。
再現は `test/open/build-withdrawn-past-its-wait.test.ts` で、生成器 13 が見つけた (OPEN=1 で seed 1 から 200 の 12 個)。

M24d の `m24d_core` を写し、M24d の 7 つの条件は定数のまま、決めた形で使った。足したものは 3 つである。

- index の作成。進める側は、全部のシャードの ok を集めた後、`BT` 刻みのあいだ作り、その後で commit を記録する。時刻は `MAXT` (4) で止まる。作成が `MAXT` より後に終わるはずのときは、`MAXT` で終わったとする (地平)。
- 進める側の知らない取り消し (`gone`)。作成の最中に取引が取り消させると、Meta は、取り消しとやり直しの prepare を 1 手で記録する (M24c の `ONE_RESTART`)。進める側は、作成の最中のいつか (ページの間の確かめ) か、遅くとも作成の終わり (最後の読みの答え) に知る (`learn`)。
- 3 つの時刻。取り消しの時刻、進める側が知る時刻、シャードの待ちが期限で切れる時刻。

写しの確かめ (`m24e_calib`。`BT` = 0、M24d の決めた規則と場面) は、`m24d_green` と同じ 132,560 状態になる。性質は M24d の `commitSafe` (`asSqlite` は M24d の形) である。

| 条件 (定数) | 意味 | 外したインスタンス | 破れる性質 |
|---|---|---|---|
| `BT` | index の作成の長さ (刻み)。既定は 3 (期限 B の 2 より長い。再現の 6 秒と 5 秒)。0 は M24d | | |
| `DECIDE` = 1 | 取り消された DDL をやり直すかは、取り消しの時刻で決める。Meta は、期限より前の取り消しならやり直しの prepare を記録し、後なら取り消しだけを記録する (進める側が作っている最中でも、ok を集めている間でも)。進める側は、知ったときに、記録されたやり直しがあれば、時刻に依らず引き継ぐ。ok を集めている間なら、次の問いの答えで、すぐに知る | `m24e_red_today`、`m24e_red_learn_time` (0。知った時刻で決める。いまのコード) | `busyInTime` |
| `EXPIRE` = 1 | 待ちの期限が止めるのは、行ロックを待つ prepare だけ。期限に、まだロックを待っていたシャードは、その後でロックが空いても適用しない (期限で待ちを終える) | `m24e_red_lazy` (2。尋ねられた時にロックがあれば断る。いまの `kernel.ts`)、`m24e_red_cut_build` (0。進める側が、作成の最中でも期限で止める。M24d の形) | `okOnlyIfReleased` (2)、`busyInTime` (0) |
| `PAUSE` = false | 赤 (比べた案): 予算に、ロックを待つ時間だけを数える。作成に掛かった時間だけ、期限をずらしてから、やり直すかを決める | `m24e_red_pause` | `okOnlyIfReleased` |
| `RESTART_BUDGET` = false | 赤: 取り消しのたびに期限を数え直す (M24 の `m24_retry_red_restart` の写し) | `m24e_red_restart` (M24 の赤と同じ場面と判断。行は 2 つのシャード、再起動なし、作成なし、`DECIDE` = 0) | `waitBounded` |

| 不変条件 | 意味 |
|---|---|
| `busyInTime` | SQLITE_BUSY は、期限 (DDL を始めた時刻 + B) より前には答えず、取引が期限のうちにロックを放したときには答えない (M24d のまま) |
| `okOnlyIfReleased` | DDL が、取引がロックを持ち続けたはずの間に確定してよいのは、確定の時か、その試みの全部のシャードの ok がそろった時 (作成を始めた時) に、取引が書いたときのロックを全部失っていたときだけである。M24d のものを、ロックを得た時でも見るようにした (作成の後の commit は、取引が終わった後のことがある) |
| `waitBounded` | 期限より後の刻みに、進める側が、行ロックを待つシャードの ok を待っていない (ただちに止めるときを除く)。DDL の commit は、ロックを待った後、期限より後の刻みに prepare を適用したシャードに頼らない |
| `asSqlite` | 上の 3 つの論理積。M24d の 3 つ目 (DDL は期限までに終わる) は、作成に時間があると成り立たないので、`waitBounded` に置き換えた。M24d の形は `asSqliteM24d` として残した |
| `buildSafe` | `asSqlite` と、M24d のほかの性質 (`holderSurvives`、`faultFree`、`holderNotDelayed`、`noReblock`、`checkSawRows`、`serializable`、`lockProtects`、`preparedStays`) の論理積 |
| `commitLive` (活性) | M24d のまま。始めた DDL は終わり、時刻は上限まで進み、送られた文は答えを得る |

既定の場面は、再現と同じく、行を同じシャードに置き (`PLACES` = 1)、再起動 1 回、別の接続の書き込みなしである。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m24e_green` | `buildSafe` | 24,308 | 決めた規則の案。作成は 3 刻み |
| live | `m24e_green` | `commitLive` | 24,308 | |
| green | `m24e_green_short` | `buildSafe` | 21,680 | 作成が期限より短い (1 刻み) |
| red | `m24e_red_today` | `busyInTime` | 20,537 で反例 | いまのコード。期限より前の取り消しを、作成の終わり (期限の後) に知り、取引は期限のうちに確定したのに、SQLITE_BUSY |
| red | `m24e_red_learn_time` | `busyInTime` | 17,468 で反例 | 同上、シャードは期限で待ちを終える形でも |
| red | `m24e_red_lazy` | `okOnlyIfReleased` | 28,987 で反例 | 取引の書き込みが期限より前に取り消させ、与えられたロックを期限の後まで持つ。期限の後、進める側が尋ねる前にロックが空き、シャードがやり直しの prepare を適用して、DDL が確定する |
| red | `m24e_red_cut_build` | `busyInTime` | 1,831 で反例 | 期限より長い作成が、ロックを持つ取引がなくても、期限で SQLITE_BUSY になる |
| red | `m24e_red_pause` | `okOnlyIfReleased` | 25,525 で反例 | 作成の時間だけ期限をずらすと、期限を過ぎてロックを持った取引の後で、ずらした期限のうちにロックが空き、DDL が確定する |
| red | `m24e_red_restart` | `waitBounded` | 3,487 で反例 | 期限を数え直したやり直しが、期限の後も行ロックを待つ |
| witness | `m24e_green` | `witnessBuildWoundCommit` | 23,343 | 問題 67 の形を直した後。期限より前の取り消しを期限の後に知り、やり直して確定する。取引は期限のうちに確定している |
| witness | `m24e_green` | `witnessBuildWoundBusy` | 12,765 | 期限より前の取り消しの後、取引が期限を過ぎてロックを持ち、SQLITE_BUSY |
| witness | `m24e_green` | `witnessWoundAfterDeadline` | 7,373 | 期限の後の取り消し。やり直さず、SQLITE_BUSY |
| witness | `m24e_green` | `witnessLongBuild` | 2,479 | 取り消しのない作成は、期限より長く掛かっても確定する |

HEAVY=1 のときだけ流すもの (どれも予想どおりの答え)。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m24e_calib` | `commitSafe` | 132,560 | 写しの確かめ。`m24d_green` と同じ |
| green | `m24e_green_wide` | `buildSafe` | 146,610 | 置き場所 4 通りと、別の接続の書き込み |
| live | `m24e_green_wide` | `commitLive` | 146,610 | |
| red | `m24e_red_lazy` | `waitBounded` | 19,910 で反例 | 同じ赤の、待ちの部分 |

決定的な run は、`m24e_green` の `buildWithdrawnTest` (再現の COMMIT の形。取引が x1 と x2 を書き、P が再起動してロックを全部失い、DDL が index を作り始め、期限より前の COMMIT が取り消させて確定し、進める側が作成の終わりに知って、やり直して確定する) と、`m24e_red_today` の `todayTest` (同じ順序で、いまのコードは SQLITE_BUSY) の 2 本である。

`check.sh` の M24e の節 (HEAVY なし) は 15 件 (TLC 13 と `run` の試験 2 モジュール) で、110 秒かかった (3 workers、heap 2.5 GB)。HEAVY を含めると 19 件で、163 秒である。
反例までの状態数は、3 workers の走りごとに少し変わる (緑の状態数は変わらない)。

わかったこと。

- 作成の最中の取り消しは、取り消しの時刻で判断すれば、SQLite の答えに合う。期限より前の取り消しは、SQLite では、DDL がまだ取引を待っている時のことなので、やり直す。期限の後の取り消しは、取引が期限を過ぎてロックを持っていたことなので、SQLITE_BUSY である。
- 「予算に数えるのは、ロックを待つ時間だけ」を、作成の時間だけ期限をずらす形に読むと、誤る。予算は、DDL を始めてから 5 秒の時刻で、止めるのが行ロックの待ちだけである。
- やり直すかの判断を直しても、いまのシャードの待ち (尋ねられた時にロックがあれば断る) では足りない。進める側が作成の最中で尋ねない間に、期限の後でロックが空くと、シャードは、期限を過ぎて待った prepare を適用する。シャードは、期限で待ちを終えたことを覚える。
- M24d の `ddlPastLost` を確定の時だけで見ると、作成のある場面で誤る。ロックを全部失った取引の後で、別の接続がその行を書き、取引の COMMIT が検証の競合で失敗し、その後で、作成を終えた DDL が確定する走りは、確定の時に取引がもう終わっている。ロックを得た時 (作成を始めた時) で見るようにした (`m24e_green_wide` で見つけた)。
- 決めた規則の下では、期限の数え直し (`RESTART_BUDGET`) は、刻みの粒度では見えない。やり直す取り消しは期限より前に限られ、数え直した期限は、期限の 1 刻み後までしか延びず、その刻みで期限が切れるからである。赤 (`m24e_red_restart`) は、M24 の赤と同じ場面と判断 (作成なし、Meta はいつもやり直しを記録する: `DECIDE` = 0) で作った。
- 最初に書いた形は、取り消しの時刻の判断を、作成の最中の取り消しだけに掛けていた。Meta は進める側の段を知らないので、ok を集めている間の取り消しにも掛け、進める側が次の問いで知る手を足した。

モデルにないもの。

- 作成の中身 (index の行の走査と書き込み、ページの間の確かめの回数)。作成は時間だけを持つ。
- Meta と進める側とシャードの時計のずれ。どれも 1 つの刻みで数える。
- 取引 2 件と、作成の最中に始めた取引 (M24c の場面)。
- 取り消させた後、やり直しを引き継ぐまでに、Meta の期限 (lease) でやり直しが取り消される形。

### M25 `m25_txn_lock_lease.qnt` — 行ロックの寿命を取引のものにする (取引の lease)

2026-11-16 に書いた。
実装より先に書いたモデルである。
設計は [docs/design-lock-lease.md](../docs/design-lock-lease.md) にある。

いまの行ロックは、5 秒の TTL で切れ、TTL は、取引がそのシャードで文を実行したときだけ延びる。
取引が別のシャードで働き続ける間に、ロックが切れる。行が 1 つのシャードにあれば切れないので、切れた後に起きること (ほかの接続の書き込みが待たずに書く、取引の `COMMIT` が競合になる) が、行の置き場所で決まる (規則 4。M24 の設計の文書の「持ち主の判断が要ること」の 6)。
決めた設計では、lease は取引のもので、Worker が持つ。取引のどの文も、lease の残りが TTL を切っていれば、lease を延ばし (版を 1 つ進め)、文が触らない、ロックを持つシャードへ延長を送る。要求は lease の版と残りを運び、シャードは、版が大きいときだけ延ばす。

場面は、悲観の取引 1 件 (行 x を書き、行 y で何度でも働き、`COMMIT` か `ROLLBACK` するか、放っておかれる。文は 1 刻みに 1 つまで) と、ほかの接続の autocommit の書き込み W (x を書く。x のロックがあれば、空くか、待ちの上限の 2 刻みまで待つ) である。
W の待ちは、x の表の DDL の prepare が x のロックを待つ形 (M24 の `WAIT_LOCKS`) と同じである。
x と y の置き場所 (シャード P と Q の 4 通り) を、同じ利用者の手の並びで、並べて動かす (`cp`)。
規則 4 は、置き場所の間で結果とロックを比べる不変条件 (`outcomeSame`、`locksSame`) として、直に書いた。
そのため、RPC は TTL に比べて十分に速いとして、文の実行、延長の配達、ロックの解放、待っている W のやり直しを、手の中で済ませた。利用者の手の並びが決まれば、置き場所ごとの結果は 1 つに決まる。
時刻は刻みで、TTL と W の待ちは 2 刻み、延長の余裕 R は 1 刻み (lease の長さ L = TTL + R は 3 刻み) である。利用者は時刻 4 までに手を出し、時刻は 4 + L まで進む (最後の文の lease が、時刻の上限までに必ず切れる)。
故障は 3 つで、x のシャードの再起動 (メモリのロックが消える)、取引の終わりの unlock があるシャードに届かないこと、延長の再配達 (ランタイムの再試行。いつでも、何度でも) である。

| 不変条件 | 意味 |
|---|---|
| `serializable` | x の値は、確定した書き込みの数と同じである (失われた更新がない) |
| `stmtKeeps` | ロックが期限で切れるのは、取引が終わったか、最後の文から TTL 以上経ったときだけである |
| `idleLoses` | ロックが生きているのは、取引の最後の文から L のうちだけである (終わった取引の、unlock の届かなかったロックも) |
| `lockProtects` | 取引が x のロックを持つ間は、x は、取引が読んだ後に、ほかの接続に書かれていない |
| `locksSame` | 故障 (再起動か、届かない unlock) のない走りで、取引のどの行のロックが生きているかは、どの置き場所でも同じである |
| `outcomeSame` | 同じく、W の結果 (確定か `SQLITE_BUSY`、その時刻) と取引の結果は、どの置き場所でも同じである (規則 4) |
| `leaseSafe` | 上の 6 つの論理積 |

決めた設計は、条件 5 つの積である。

| 条件 | 決定 | 外したときの赤 | 破れる不変条件 (6 つを全部流した) |
|---|---|---|---|
| `TXN_LEASE` | 取引のどの文も、取引の全部のロックを延ばす。延ばすときは、文が触らない、ロックを持つシャードへ延長を送る | `m25_red_per_shard` (今の形: 文を受けたシャードだけが now + TTL に延ばす) | `stmtKeeps`、`locksSame`、`outcomeSame` |
| `SHARED_LEASE` | 文を受けたシャードも、要求が運ぶ lease で延ばし、自分で延ばさない | `m25_red_local_lease` (受けるたびに now + L に延ばす) | `locksSame`、`outcomeSame` |
| `EPOCH_CHECK` | シャードは、受けたことのある版の lease では延ばさない | `m25_red_no_epoch` (届くたびに、受けた時刻 + 残りに延ばす) | `idleLoses`、`locksSame`、`outcomeSame`、活性 `locksReleased` |
| `EXTEND_ONLY` | 延長は、生きているロックの期限だけを延ばし、ロックを作らない | `m25_red_regrant` (延長が、書いた行のロックを取り直す) | `lockProtects` |
| `VALIDATE` | `COMMIT` は、lease を信じずに検証する | `m25_red_trust_lease` (lease が一度も切れていないと Worker が信じれば、検証を省く) | `serializable` |

赤は、それぞれ表に書いた不変条件だけを破り、`leaseSafe` のほかの不変条件は守った。
`m25_red_per_shard` は、今の形で、y で働く取引の、別のシャードにある x のロックが、x の文から TTL で切れる。同じ条件で、行を 1 つのシャードに置く置き場所だけにした `m25_per_shard_same` は緑で、2 つが合わせて、今の形の成否が置き場所で決まることを示す。行が 2 つのシャードにあって、y で働き続ける取引のロックが切れずに残る witness (`witnessBusyKeeps`) は、今の形では届かない (緑として確かめた)。
`m25_red_local_lease` は、R が 0 でないときだけ意味がある。文を受けたシャードが自分で延ばすと、延長を送らない文の分だけ、行が 1 つのシャードにある取引のロックが長く残る。
`m25_red_no_epoch` は、`ROLLBACK` の unlock が届かずに残ったロックが、延長の再配達のたびに延び、時刻の上限を越えて残る (取り消した取引のロックが、いつまでも残る)。`locksReleased` の反例は、時刻の上限でロックが残ったまま止まる走りである。決めた設計では、どの lease も、時刻の上限までに切れる。
`m25_red_regrant` は、延長を、書いた行のロックを取り直す要求 (`Txn.lockWritten` の形) で済ませた形である。放っておかれて切れた x のロックの後で W が書き、取引の次の文の延長が、x のロックを取り直す。取引の `COMMIT` は検証で競合になるが、それまでは、読んだ後に書かれた行のロックを持つ。
`m25_red_trust_lease` は、lease が正確になっても、検証を省けないことを示す。再起動でロックが消えた後の W の書き込みを、取引が上書きする。実装の `trustLocks` の欠陥と同じ形である。

2026-11-16 に、TLC (heap 2.5 GB、3 workers) で流した。
`check.sh` の M25 の節の TLC の 19 個 (緑 3、赤 6、witness 6、witness が届かないことの緑 1、活性 2、活性の赤 1) は、どれも 10 秒以内に終わった (load average が 6〜7 の計算機で測った)。`run` の試験 8 モジュール (11 本) も通った。
赤と witness の状態数は、TLC が最初の反例を見つけた所で止まるので、流すたびに少し変わる。

| 種類 | インスタンス | 性質 | 到達状態数 (distinct) | 確かめること |
|---|---|---|---|---|
| green | `m25_green` | `leaseSafe` | 8,000 | 決めた設計 (R = 1)。4 つの置き場所 |
| green | `m25_green_exact` | `leaseSafe` | 9,473 | 文ごとに延ばす形 (R = 0)。ロックは、最後の文からちょうど TTL で切れる |
| green | `m25_per_shard_same` | `leaseSafe` | 6,158 | 今の形でも、行が 1 つのシャードにあれば、どの文もロックを延ばす |
| red | `m25_red_per_shard` | `outcomeSame` | 149 | 今の形。(P, Q) では x のロックが切れて W が書き、(P, P) では W が待つ |
| red | `m25_red_per_shard` | `stmtKeeps` | 135 | 同じ形で、y で働き続ける取引の x のロックが、TTL のうちに切れる |
| red | `m25_red_local_lease` | `outcomeSame` | 520 | 文を受けたシャードが、受けるたびに now + L に延ばす |
| red | `m25_red_no_epoch` | `idleLoses` | 2,627 | 届かなかった unlock のロックが、延長の再配達で延び続ける |
| red | `m25_red_regrant` | `lockProtects` | 367 | 延長が、切れた後に W が書いた x のロックを取り直す |
| red | `m25_red_trust_lease` | `serializable` | 161 | 再起動でロックが消えた後の W の書き込みを、検証を省いた COMMIT が上書きする |
| witness | `m25_green` | `witnessBusyKeeps` | 2,671 | 行が 2 つのシャード。y で働き続ける取引の x のロックは切れず、x の文から TTL 後に送った W が `SQLITE_BUSY` になり、取引が確定する |
| witness | `m25_green` | `witnessIdleLoses` | 792 | 放っておかれた取引の x のロックが切れて W が書き、取引の `COMMIT` が競合になる (4 つの置き場所のどれでも) |
| witness | `m25_green` | `witnessRenew` | 833 | 文が触らないシャードへ延長が届き、取引が確定する |
| witness | `m25_green` | `witnessLeftover` | 361 | unlock の届かなかったロックは lease の期限で切れ、待っていた W がその後で書く |
| witness | `m25_green` | `witnessRestartCaught` | 165 | 再起動で消えたロックの後の W の書き込みを、lease が一度も切れていない取引の `COMMIT` の検証が見つける |
| witness | `m25_green_exact` | `witnessBusyKeeps` | 6,471 | R = 0 でも同じ |
| green | `m25_red_per_shard` | `witnessBusyKeeps` | 8,140 | 同じ witness は、今の形では届かない |
| live | `m25_green` | `leaseLive` | 8,000 | ロックはいつか全部切れたままになり、待つ W は終わり、時刻は上限まで進む (刻みに弱い公平性。利用者の手と故障には置かない) |
| live | `m25_green_exact` | `leaseLive` | 9,473 | 同じ |
| live red | `m25_red_no_epoch` | `locksReleased` | 14,448 | 再配達で延び続けるロックが、時刻の上限で残る |

`m25` にないもの。

- 取引の文が、別の取引の行ロックを待つ形。モデルの取引は待たない (W は autocommit で、ロックを持たない)。行ロックの待ちは 5 秒までで、文を送ったときの lease の残りは 5 秒以上なので、待つ間はロックが切れないが、ちょうど 5 秒の待ちでは、待ちの終わりと lease の終わりが重なる。どの置き場所でも同じである。
- 表の DDL と組み合わせた形。W の待ちは、DDL の prepare がロックを待つ形と同じなので、ロックが生きているかが置き場所に依らなければ、DDL が進むかどうかも依らない、という読みに留まる。M24 の `m24_retry` の `asSqlite` は、ロックが切れない取引についての性質である。
- wound-wait (M9)。古い取引が若い取引の行を奪う形は、lease と関わらない。
- 取引 2 件、W 2 件以上。再配達は、各シャードに最後に送った延長だけで、古い版の延長が新しい版の後に届く形は、版を比べるので延びないという読みに留まる。
- 新しい版の延長の、最初の配達の遅れ。モデルの最初の配達は、送った刻みのうちに届く。大きく遅れて初めて届くと、受けた時刻 + 残りで延ばすので、そのシャードのロックが遅れの分だけ長く残る。
- ロックを取らない文 (読み、シャードに行かない文)。モデルの文は、どれもロックを取る書き込みである。設計では、どの文も lease を延ばす。
- Worker の側の規則 (終わった取引と、Worker が送らずに断る取引 (`Txn.doom`) の文は延ばさない) は、モデルでは作りで成り立つ (終わった取引は文を出さない) ので、条件にも赤にもしていない。取り消した取引のロックが残り続ける形は、`m25_red_no_epoch` (届かない unlock と再配達) が持つ。
- baton の使い回し (M17) と、Worker とシャードの時計のずれ。

