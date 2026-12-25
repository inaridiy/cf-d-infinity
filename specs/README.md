# D∞ v2 Formal Models (Quint + TLC)

v2 (`TiKV-DO + TiFlash-R2`) の中核分散プロトコルを、実装に先立って形式検証する (AGENTS.md 規則 3)。
v1 の 54 本のパッチ型モデルを廃止し、直交する 6 モデル＋複合モデル 1 本（および分析 MPP モデル 1 本、取引内 DDL のモデル 1 本）に整理する。
`q3b_split_trigger.qnt` は、自動 Split を誰がいつ始めるかのモデル。

| モデル | 対象 | 状態 |
|---|---|---|
| `q1_mvcc_storage_gc.qnt` | `latest` + `undo_<gen>` + `wal_<gen>(seq, c, batch)` の MVCC 可視性、逆順 `c` 適用下の `seq` フラッシュ、`DROP TABLE` 世代 GC、`born_ts`、墓標と `ended_txns` の GC、静かな Region の時間有界物理消去 (`q1_bounded_erasure`) | Phase 0・2 検査対象 |
| `q2_txdo_2pc_serializable.qnt` | 1PC ＋ 固定 `TxDO` 2PC ＋ 短命永続 `Read-Intent` ＋ `Sync Finalize` ＋ HLC 再起動復旧 ＋ 時計のずれの下での不確実性窓と Read-Refresh | Phase 0・2 検査対象 |
| `q2b_single_writer_fence.qnt` | 単一書込 Region (W) ＋ 複数読取専用 Region (R_i) の HLC Read-Fence (`prepareSingleWriter` → `R_i.refresh` → `commitSingleWriter`, `TxDO` RPC 0 回) と Split Drain / 非オンライン DDL 柵 | 検査対象 |
| `q2c_implicit_txdo_reg.qnt` | 3-RTT 2PC (`TxDO` 暗黙登録・`commitAndFinalize` 統合・ピギーバック `forget`・永続単調時計による期限合意・`aborted` 墓標保持) | 検査対象 |
| `q2d_fifo_lock_queue.qnt` | 正規キー昇順の有界 FIFO 揮発ロックキュー (デッドロック不在・`lockFloorTs` 引き渡し・TTL 失効・確定/中止/Split 時のゼロリーク解放) | 検査対象 |
| `q2e_known_input_unit_retry.qnt` | 入力が全て手元にある仕事 (自動確定の 1 文・D1 の batch・1 つの要求の中の `BEGIN … COMMIT`) のやり直し。ちょうど 1 回の適用、覚えたロックのキーの累積、接続の状態、オンライン DDL の続き (`q2e_online_ddl`)、やり直してよい範囲の境目 (`q2e_boundary`)。待機列・TTL・Split は Q2d に任せる | 検査対象 |
| `q3_split_lr_cutover.qnt` | `P → L, R` ページに分けた `.sst` の書き出し ＋ R2 事前水和 ＋ `seq` 追従 ＋ Drain ＋ `MetaDO` 2相 `SPLIT_COMMIT / SPLIT_ABORT` | Phase 0・3 検査対象 |
| `q3b_split_trigger.qnt` | Split を「誰が、いつ、始めるか」: Region の希望と運用者の希望、MetaDO のアラームの中の調整役とその消失、アラームの時刻、DDL との待ち合いと譲り、分割できない Region、分割が分割を呼ばないための下限。Split の手順は Q3 のまま | 検査対象 |
| `q4_f1_online_ddl.qnt` | 不変 ID カタログ ＋ F1 式 4 段階オンライン DDL ＋ backfill の取消 ＋ 外した索引と落とした表の掃除 ＋ 一意索引および部分一意索引のオンライン作成 (非一意の部分索引は `p=false` を「索引から見て行なし」と読めば `ddl` に帰着する) | Phase 2・3 検査対象 |
| `q5_unique_secondary_kv.qnt` | 統一キー空間 (`d/`・`g/`・`u/`) におけるセカンダリ／クロス Region `UNIQUE` 索引および部分一意索引 | Phase 2 検査対象 |
| `q6_r2_snapshot_mpp.qnt` | R2 `.sst` (ページに分けた書き出しを含む) + `.wal` + 未フラッシュ `seq` 末尾の共通スナップショットと GC 非干渉 | Phase 3 検査対象 |
| `q7_composite_system.qnt` | **複合モデル**：`TxDO 2PC × Read/Write Intent × P→L,R Split × DDL (F1 の 2 版の窓と非オンライン) × DO 再起動 × 1PC の再送` の同時検証 | Phase 0・2 検査対象 |
| `q8_mpp_exchange.qnt` | MPP の再実行時の冪等性、結果の原子的な公開、R2 Exchange の GC | Phase 3 検査対象 |
| `q9_txn_staged_ddl.qnt` | 明示的な取引の中の DDL。Drizzle の表の作り直し (`CREATE → INSERT SELECT → DROP → RENAME`) の確定と中止。取引の外の `CREATE TRIGGER` と、古い版で計画した書込 | Phase 3 検査対象 |
| `q10_fts_bm25.qnt` | FTS5 `f/` 転置索引 (posting・doclen・16 ストライプ統計) の 2PC 原子更新・直列化読取・Split 跨ぎ掃除 | 検査対象 |
| `q11_multipart_wal_toast.qnt` | Multi-part WAL (`wal_<gen>(seq, part)`)・`commit()` 限定事前ステージ (`staged_writes`)・`latest.seq <= flushedSeq` による定数メモリ墓標回収・同一 `slot16` 共置 TOAST (`0xffff_ffff`) と `K_main ⊔ K_overflow` 物理分離 | 検査対象 |

## 実行方法

```sh
cd specs && ./check.sh
```

Quint 0.33.1 と JDK 21 で確認する。作業ツリーではローカルの依存、次に本体の
`/home/inaridiy/newsqloncf/specs` にある依存を使う。新規環境ではこのディレクトリで
`npm ci` を実行し、Java を PATH に置く。検査スクリプトは空きポートの選択に Python 3 を使う。

- **green** は各モデルの全不変条件の論理積を TLC で全探索する。出力の `distinct states` は到達状態数、
  `TLC` は Quint が計測した TLC 実行時間、`total` は変換と JVM 起動を含む概算秒数。
- **red** は 1 個の故障を有効にし、指定した不変条件に対する反例が出たときだけ成功とする。
  **witness** は目的の状態の否定を検査し、反例から到達可能性を確かめる。どちらも最初の反例で探索を
  打ち切るので、表示される状態数はワーカーの実行順で変わる。
- **test** は `quint test` で各モデル内の決定的な実行列を検査する。検査器の異常終了、反例の欠落、
  テスト 0 件はいずれも失敗となる。
- Q2、Q7 と Q8、Q4 と Q9、Q10 と Q11 の 4 組は、残りのモデルと並行して検査し、結果を最後に表示する。
  全 238 件は 16 コアで実行する (以前の全 108 件は 6 分 49 秒、他の作業と並行し負荷平均 23 で実測)。JVM が使うメモリは合計で最大 10 GB ほどになる。

全探索の状態数と TLC の実行時間は次のとおり。時間は、上の全件検査の中で他の組と並行して測った。

| green | 状態数 | TLC |
|---|---|---|
| `q1_mvcc_storage_gc` | 9,892 | 1.6 秒 |
| `q1_bounded_erasure` | 4,682 | 1.0 秒 |
| `q2_txdo_2pc_serializable` | 5,895,033 | 154.6 秒 |
| `q3_split_lr_cutover` | 43,401 | 3.0 秒 |
| `q3b_split_trigger` | 1,213,617 | 20.8 秒 (単独で、他の作業と並行して実測) |
| `q3b_second_generation` | 1,240,392 | 18.5 秒 (同上) |
| `q4_f1_online_ddl` | 182,908 | 9.5 秒 |
| `q4_drop_table_sweep` | 14,252 | 3.2 秒 |
| `q4_unique_index` | 97,383 | 3.2 秒 |
| `q4_unique_partial_index` | 564,871 | 25.9 秒 |
| `q5_unique_secondary_kv` | 152,433 | 13.0 秒 |
| `q5_partial_unique_kv` | 654,096 | 28.5 秒 |
| `q6_r2_snapshot_mpp` | 92,450 | 2.0 秒 |
| `q6_paged_sst` | 565,552 | 6.7 秒 |
| `q7_composite_system` | 2,191,545 | 84.7 秒 |
| `q7_offline_ddl` | 327,504 | 9.9 秒 |
| `q8_mpp_exchange` | 27,254 | 2.7 秒 |
| `q9_txn_staged_ddl` | 105,632 | 4.3 秒 |
| `q10_fts_bm25` | 84,447 | 11 秒 |
| `q10_fts_drop_sweep` | 300 | 6 秒 |
| `q11_multipart_wal` | 1,300 | 0.7 秒 |
| `q11_toast_overflow` | 3,801 | 0.9 秒 |
| `q2b_single_writer_fence` | 4,200 | 0.8 秒 |
| `q2c_implicit_txdo_reg` | 26,410 | 0.9 秒 |
| `q2d_fifo_lock_queue` | 1,042,282 | 12 秒 |
| `q2e_green` | 149,121 | 47 秒 (負荷平均 50 で実測) |
| `q2e_online_ddl` | 16 | 1.9 秒 |
| `q2e_boundary` | 242 | 2.8 秒 |

単独で確認する場合は Java と Quint を PATH に置いて次のように実行する。最後の例は反例の手順を表示して非 0 で終了する。

```sh
quint test q2_txdo_2pc_serializable.qnt
quint verify --backend=tlc --verbosity=3 --invariant=compositeSafe q7_composite_system.qnt
quint verify --backend=tlc --verbosity=3 --main=q2_wide_skew --invariant=safe q2_txdo_2pc_serializable.qnt
quint verify --backend=tlc --verbosity=3 --main=q7_wide --invariant=compositeSafe q7_composite_system.qnt
quint verify --backend=tlc --verbosity=3 --main=q2_red_read_through_intent \
  --invariant=serializable q2_txdo_2pc_serializable.qnt
```

## 探索の範囲と実装への条件

有限の入力と操作の下で、手数の上限を置かずに安全性を調べる。各 action は 1 回の原子的な操作を表す。
障害は揮発状態の消失と永続状態からの復旧、通信遅延・欠落は配送の順序と再送で表す。
永久に配送されない実行の進捗、任意数のノードや取引、実装の永続化境界はこの検査だけでは保証できない。

### Q1 — I1、RegionDO の MVCC と R2 WAL

3 キー、初期行 1 件、4 バッチ、2 バッチずつの 2 世代、読取 1 件を扱う。同一キー内では `c` 順に適用する。
別キーへの `c=1` は `c=2,3` より後にも届く。削除と再挿入、複数キーへの 1 バッチ、行が無いキーの削除を含む。
R2 PUT の直後に応答を失えば同一 `seq` を再送する。世代を落とすには全 WAL の永続化が必要で、
旧版を**上書きした時刻**の最大値まで `lowWater` を進められることを読取 pin と保持期間から確認する。

`born_ts` は、回収されずに残る履歴の中でキーが最初に現れた時刻である。更新と削除では引き継ぎ、行が無いか
墓標を回収済みのキーへの書込で新しくなる。`t < born_ts` の読取は `undo` を見ずに不在と答える。

`snapshotExact` は GC に依存しない適用履歴に照らして、全キーの `lowWater` 以上の全時刻を確認する。対象は、
`latest` から辿る RegionDO の読取、`latest` と `undo` の版を区別せずに集める `.sst`・分析の読取、
「`t` より後に変更があったか」という確定時の検証の 3 つ。未適用の確定書込を読取時にどう解決するかは Q2 が扱う。
`walComplete` は公開済みの全バッチを R2 と照合し、未公開分も含めてローカルと R2 の和から失われていないことを確認する。
`appliedOnce` は、応答を失った確定を再送しても適用が 1 回であることを確認する。`noLateRead` の反例は
逆順適用、全量フラッシュ、最初の世代の GC 後にも時刻 2 で両キーを読める実行である。

墓標は、`c <= lowWater` で、WAL が R2 に到達してから回収する。

- **`c <= lowWater` は省けない。** `c` より前の時刻の読取は、`latest` の墓標を起点に旧版を探す。先に消すと、
  見えるはずの行が消え、確定時の検証と Q4 の backfill は削除があったことを見落とす。
  「墓標を書いた世代を落とした」ことは代わりの条件にならない。行が無いキーの削除 (Q4 の `delete_only` が残す墓標) は
  旧版を持たず、世代を落としても `lowWater` が `c` に届かないことがある。
- **墓標が隠していた旧版は、`undo` に残っていてもよい。** `lowWater` は別キーの上書きでも進むので、小さい `c` の
  削除が遅れて届くと、旧版は後の世代に残る。`latest` から辿る読取では再挿入時の `born_ts` が、版を集める読取では
  上書きされた時刻 (`until_ts`) が、この旧版を除く。`until_ts` を見ずに版を集めると、消した行が復活する。
- WAL の条件は、外しても `safe` は保たれる (10,108 状態)。`.sst` と墓標の対応を扱っていないので、条件として残す。

`ended_txns` は、確定時刻が保持期間を外れた分をまとめて消す。モデルは、その前に呼出側が再送を諦めると仮定する。
実装では、**保持期間を、呼出側が再送を諦めるまでの時間に Region 間の時計のずれを足したものより長くして**
この仮定を満たす。短いと再送を新しい取引とみなして 2 回適用する。
R2 到達を待つ条件は `appliedOnce` には要らず、取引 ID が WAL に載る前に結果を捨てないための余裕である。
対象は確定結果だけで、中止の記録は扱わない。

`q1_bounded_erasure` は、上書きや削除の後に件数上限 (`genMax`, `sstEvery`) に達しないまま静まった Region でも、DO SQLite (`latest` 墓標・`undo_<gen>`・`wal_<gen>`) と R2 (`.sst`・`.wal`) の両方から消去済みバイト列が時間有界 (`DEFAULT_ERASE_RETENTION_MS = OLTP_RETENTION_MS` + 非現行 `.sst` 猶予 + アクティブ pin 解放後) に完全消滅すること (`physicalErasureComplete`) を `snapshotExact` と同時に全探索する。実装の 4 条件はすべて外すと赤変種で反例が出る。

1. **時間封鎖 (`sealActiveGeneration`)**: 件数上限未満でも消去期限が来たら稼働中世代 (Split で水和された旧版のみを持つ初期世代を含む) を閉じる (`q1_red_erase_no_time_seal`)。
2. **盲目墓標の `lowWater` 前進 (`advanceLowWaterForTombstones`)**: 旧版を持たず `undo` を生まない削除墓標だけでも、R2 フラッシュ済みかつ保持期間・pin 未満の墓標時刻まで `lowWater` を進めて `latest` から回収する (`q1_red_erase_undo_only_low_water`)。
3. **DO 側消去完了後の `.sst` 再構築 (`isDoErasedThrough`)**: DO SQLite 側の対象旧世代と墓標が消え切る前に `.sst` を再構築してはならない (`q1_red_erase_sst_before_do_gc`)。
4. **非現行 `.sst` 回収完了までの休止抑止**: 新しい `.sst` を登録した後も、旧 `.sst` の猶予 (`keep_until_ms`) と pin が切れて R2 から旧 `.sst` と古い `.wal` を回収し終えるまでは保守アラームを止めない (`q1_red_erase_settle_before_r2_sweep`)。なお Cloudflare DO SQLite 自体にはプラットフォーム側の 30 日 PITR 保持がある。

### Q2 — I2、固定 TxDO と RegionDO

2 Region を各 1 つのキー範囲で代表する。更新取引 2 件は、互いに別のキーを読む write skew、その一方が
空範囲のケース、共有読取同士、両行を更新する 2PC と 1 行の 1PC、別々の Region に閉じた 1PC 2 件の 5 通り。
読取専用の第 3 取引は両 Region を任意順に 1 つずつ読む。1 つの action が触れる Region は常に 1 つで、
開始時にも MetaDO や未読の Region へ時刻を配らない。

HLC は物理部と論理部を 1 つの整数にまとめ、発行のたびに永続化する。物理時計は Region ごとに 1 から 3 まで進み、
差は `maxOffset = 1` 以下に保つ。`check.sh` では、片方の Region だけで確定できる 2 つの負荷でずれを動かす。
5 つの負荷の全てで動かす `q2_wide_skew` も、37,559,486 状態 (約 4 分) を探索して違反がないことを確かめた。

1 Region で閉じる読取と 1PC は、その Region の時計だけで決まる。複数 Region の読取は次の手順で進める。

1. 最初に触れた Region の時計で `readTs` を決め、不確実性窓の上端 `maxReadTs` を固定する。
2. 次の Region では `prep_ts < readTs` の Write-Intent だけを解決する。確定時刻は `prep_ts` より後なので、
   `prep_ts >= readTs` の書込は `readTs` 以下では確定しない。
3. `(readTs, maxReadTs]` に版があれば、開始前に OK を返した確定かもしれない。値は返さず、その時刻 `c` を返す。
4. 読取済みの Region で `(readTs, c]` を検証する。通れば読んだ値を保ったまま `readTs` を `c` に上げ (Read-Refresh)、
   通らなければ `c` から全てを読み直す。値を利用者に返した後は読み直せない。

`prepare` は空範囲を含む `(readTs, prep_ts]` の変更を検査し、共有読取・排他書込の intent を永続化する。
競合時は即時中止する。

- `serializable` は確定した更新を C 順に再生して各取引の読取値と比べる。読取専用は `readTs` 以下の書込の直後に置く。
  Region を共有する更新同士には同一 C を許さない。
- `strictExternalOrder` は、最初の読取より前に OK を返した取引の書込が、どの Region から読み始めても見えることと、
  同じ Region に触れた取引の C が実時間の順になることを検査する。
- `postCommitVisible` は OK 後、参加者自身の HLC で読める版が確定版以上であることを検査する。
  `atomicOutcome` は決定と各参加者の結果、実データを照合する。
- `clockBounded` は窓の前提で、どの HLC の物理部も、最も進んだ物理時計を超えないことを検査する。
- `noVisibleCommit` は ACK 喪失から復旧した 2PC、後続 1PC、両方の結果を含む読取に到達する。
  `noAbort` は両者の prepare 後、決定前に障害が起きて両方が中止する経路を確認する。
  `noReadRefresh` は、時計の遅れた Region から読み始め、進んだ Region で先に終わった確定を Read-Refresh で読む。

実装は次の条件を満たす必要がある。1 から 5 は、外すと反例が出る。

1. **窓の上端は、物理部に `maxOffset` を足し、論理部を最大値にする。** 論理部の大小は Region 間で比べられない。
2. **窓の判定には、最新版の下にある旧版と墓標も含める。** 最新版が窓より後でも、窓の中に OK 済みの確定が残り得る。
   同じ理由で、複数 Region の読取が Q1 の `born_ts` で不在と答えてよいのは `maxReadTs < born_ts` のときに限る。
   この組合せは 2 つのモデルにまたがるため、直接には検査していない。
3. **Read-Refresh は、版に加えて `prep_ts < c` の Write-Intent も検査する。** 読取時には無視できた予約も、
   引き上げた後の時刻以下で確定し得る。
4. **Read-Refresh は、読取済みの Region の時計を `c` まで進める。** 進めないと、後から `c` 以下の確定が入る。
   `c` を返した Region は `c` を適用済みなので、改めて進める必要はない。
5. **HLC が物理時計より先に進む幅を、窓に含める。** 再起動時に余裕を持たせた上限から再開すると、窓を超えた時刻で
   確定し、OK 済みの書込を見落とす。先行する幅が一定なら、`maxOffset` をその分広げれば足りる (27,755,605 状態)。
   再起動のたびに幅が積み重なる実装では、どの `maxOffset` でも足りない。
   このとき破れるのは `strictExternalOrder` で、`serializable` は保たれる (26,595,106 状態)。
6. **最初の Region では、対象キーの Write-Intent を必ず解決する。** 読取時刻がその Region の全 `prep_ts` より後に
   なるので、`prep_ts >= readTs` の予約は存在しない。決定前の予約に当たった読取は、決定を待つか中止させる。

実装はさらに次の 4 点を本体モデルへ組み込み、`q2_txdo_2pc_serializable`（5,895,033 状態、`check.sh` 常設）および拡張 `q2_wide_skew`（254,438,355 状態）で `safe` を全探索確認した。

- **初回接触の 1 回窓検査 (`met`)**: ある Region の窓を一度調べた後は、以後の接触で再検査しない（その後に現れる版は開始後の確定）。
- **値受け渡し前の窓探索 (`probe`)**: 走査が 4 Region を超えるとき、最初の行を呼出元へ渡す前に残りの Region の窓だけを調べ終えておく。
- **初回 Region での `readTs` 固定 (`pinned`)**: 最初の Region で Write-Intent に阻まれても発行した `readTs` を保ち、同じ時刻で送り直す。
- **未読書込先の版検査省略**: 読んでいない書込先では `(readTs, prep_ts]` の変更検査を省く。残すと、時計の進んだ Region への書込が開始前に終わった確定を競合とみなして中止することがある。

加えて、窓の上端をその Region を初めて訪れた時点の時計まで狭める最適化もモデルを一時的に変えて安全性を確認した (2,239,400 状態)。

**保証するのは直列化可能性と、OK 済みの書込を読み落とさないことであり、実時間順の直列化 (strict serializability) ではない。**
別々の Region に閉じた取引 A、B では、A の OK 後に B を始めても `C_A > C_B` になり得る。両方と並行する読取には
B だけが見える。`causalReverseTest` がこの実行である。B の `readTs` を A の確定時刻より後から始めれば、この逆転は
起こらない (1,263,487 状態)。同じ利用者の取引を順に実行する場合は、前の確定時刻を次の開始時刻の下限として渡す。

### Q3 — I3、MetaDO による親の退役

2 キーを L と R に 1 つずつ分ける。親は `.sst` を 3 ページに分けて書き出し、ページの間も確定と GC を続ける。
各子は目録が置かれた `.sst` を取り込み、担当外の更新も含めて `seq` を追う。親では共有読取 1 件と各キーへの書込
1 件ずつを扱う。Drain 中は既存の intent の解決を続ける。凍結時の最終 `F` と時計下限 `H` を両方の子が確認し、
MetaDO が経路を公開する。親への通知は遅れてよい。`safe` の全探索は **43,401 状態**。

`singleOwner` は同一キーを受け付ける所有者が最大 1 つ、`zeroLiveStateMoved` は切替時に未解決の intent が 0 件、
`historyAndClockPreserved` は両子が F まで追いついて H を継ぎ、自分の `lowWater` 以降のどの時刻でも親の履歴と同じ版を
返すことを検査する。`noCommit` は両書込を含む退役、`noResume` は凍結後の SPLIT_ABORT と親での新規書込を確認する。
`noFuzzySplit` は、後から確定した `seq=4` の版が写り、先に確定した `seq=3` の版は写っていない `.sst` から分割を終える。

この `.sst` はどの時点の状態とも一致しない。それでも次の 3 つを守れば、WAL を重ねた子は親と同じ履歴になる。
どれを外しても反例が出る (`q3_red_fuzzy_sst_*`)。

- **最新版を全て出してから旧版を出す。** 逆にすると、その間に上書きされた版は、旧版のページにも最新版のページにもない。
  書かれた時刻は再生の始まりより前なので、WAL からも補えない。
- **再生は、最初のページを写した時点の `seq` の次から始める。** 最後のページの時点の `seq` を使うと、写し終えたキーへの
  確定が漏れる。`.sst` と WAL の両方にある版は、キーと時刻が同じなので 1 つとみなす。
- **子の `lowWater` は、最後のページを写した時点の値にする。** 最初のページの値を使うと、途中で GC された旧版を、
  まだ読めるものとして扱う。

### Q3b — I3、Split を誰がいつ始めるか

Split の手順 (Q3) は変えない。ここでは 1 つの Split を `reserved → draining → frozen → ready → committed → 通知` の粗い段の列として扱い、
「誰が、いつ、始めるか」だけを調べる。数字の根拠は `packages/cf-d-infinity/scripts/measure-split.mjs` の測定。

- **始めるのは MetaDO のアラームだけ。** きっかけは 2 種類の希望で、どちらも MetaDO に記録される。
  - **Region の希望。** 保守が自分の大きさを見て、条件を満たせば送る。Region は自分では分割しない。希望は遅れても、何度届いても
    よい。失敗すれば間を置いてやり直し、`maxTries` 回で冷却に入る。冷却が明ければ MetaDO が自分でやり直す (止まっている Region は
    保守が動かないので、送り直しに頼らない)。
  - **運用者の `splitRegion`。** 呼んだ側の `splitId` を持ち、閾値・下限・冷却を通らない。試すのは 1 度だけで、結果 (確定か、理由つきの
    中止) は `splitId` で残る。同じ `splitId` で呼び直せば同じ結果が返る。
- **アラーム**は、(1) 自分の残した Split を片付け、(2) 希望を 1 つ選んで、アラームの実行の中で調整役を動かす。調整役はどの段でも
  消え得る。同じ DO のアラームは重ならないので、アラームが始まったときに決着していない Split は、消えた調整役のものと決まる。
  始める者が 1 人で、片付けが先なので、同じ Region の Split が 2 つ予約される道は無い (それでも重なれば Q3 の `reserveSplit` が断る)。
- **アラームの時刻**は、すぐ < 失敗の後の待ち < 冷却 < 予約なし の 4 段で表す。
- **非オンライン DDL** (取引の中の DDL を含む) は、予約中の Split があれば待つ。DDL の予約中は Split を始めない (どちらも前からの
  `MetaKernel` のまま)。足したのは 2 つ: 待っている DDL があればアラームは新しい Split を始めず (費用が無いので数えない)、Drain に
  入る前の Split は DDL に譲って中止する (書き出しを捨てるので、1 回の試行に数える)。DDL が待つのは、既に Drain に入った 1 つの
  切替の間だけになる。待っていた DDL が諦める筋もある。
- **オンライン DDL** (索引の作成) は Split と排他にしない。親が書込を断る間だけ、段を進めるのを待つ。

大きさは「行数 × 1 行の重さ + 履歴」で表す。`T = 4` が物理の大きさ (`databaseBytes`) の閾値、`F = 3` が生きた行の大きさの下限。
分割は、内側のどこかで行を 2 つに分け、履歴はどちらの子にも偏り得る。最初の Region は、1 つの大きい行 (内側のキーがない)、履歴だけで
閾値を超える Region、下限ちょうど、閾値ちょうどの 5 通り。`q3b_second_generation` は閾値を大きく超えた Region から始め、子の分割までを
調べる (運用者の希望とオンライン DDL は除く)。全探索は **1,213,617 状態** と **1,240,392 状態**。

検査する性質。

- `routesExact`: 経路は、どの時点でもキー空間をちょうど 1 度ずつ覆う。
- `noSpin`: 1 つの Region が捨てる書き出しは、冷却が明けるまで `maxTries` 回まで。理由 (失敗・調整役の消失・DDL への譲り) に依らず、
  同じ希望が何度届いても増えない。
- `ddlNotStarved`: 待っている DDL を、Split は追い越さない。
- `wishSettled` (`noStaleWish`・`alarmOnTime`・`noOrphanFreeze`・`deadSplitRecovered`): 希望は、分割されるか、理由 (退役した・縮んだ・
  内側のキーがない・失敗を重ねた) を残して捨てられる。アラームは、残っている仕事の最も早い期限より遅くない。読み書きを断っている
  Region には、決着していない Split が必ずある。自分の残した Split は、次のアラームが片付ける。
- `operatorOnce`: 運用者の 1 つの希望は 1 度しか試さず、決着した結果は変わらない。
- `noEndlessSplit` (`noSplitBelowFloor`・`childrenSmaller`): 生きた行が下限に足りない Region は分割しない。どの子の生きた行も、
  育つまでは親より少ない。

進捗 (いつか分割される) は、手数の上限を置かない安全性に言い換えて調べている。永久に配送されない実行での進捗は、この検査では
保証しない。`noServedAfterCrash`・`noDdlWaitsCutover`・`noOperatorCommit`・`noOperatorAbortInCooldown`・`noCooldownAlarm`・
`noOnlineAcrossSplit`・`noSecondSplit` は、調整役の消失の後のやり直し、切替を待つ DDL、運用者の希望の確定と中止、冷却の時刻に置いた
アラーム、索引の作成をまたぐ公開、子の分割に、それぞれ到達できることを確かめる。

**子の大きさ。** モデルは「半分」を仮定しない。実装 (`src/split/boundary.ts`) は、どちらの子も生きた大きさ (行 + TOAST) の 10% 以上を
持つ範囲から、半分に最も近い slot の頭を選ぶ。だから子は親の 90% 以下で、割り続けても `log(全体 / F) / log(1 / 0.9)` 世代ほどで
終わる。普通は半分に近いので、親の生きた大きさが `T` 未満だった子は `F` に届かない。1 つの slot が大きいと、子は半分から最大で
その slot の分だけずれ、`F` を超えた子は、物理の大きさが `T` に達すればもう 1 度割れる。

実装への条件:

1. **希望の条件は 3 つとも要る。** `databaseBytes ≥ T`、生きた大きさ (`liveBytes + overflowBytes`) `≥ F`、内側の分割キーがある。
   `databaseBytes` だけで決めると、履歴や未回収の WAL だけで大きく見える Region が、1 行ずつになるまで割れる (`q3b_red_trigger_on_total_only`)。
2. **分割キーは、どちらの子も空にしない。** 片方の子が親の全てを持つ分割は、何も減らさずに繰り返される (`q3b_red_border_at_edge`)。
3. **アラームは、始める直前に同じ条件を Region に確かめ直す。** 希望の後に縮んだか、内側のキーがなくなっていれば、理由を残して捨てる。
4. **同じ希望は、試行の数も待ちも変えない** (`q3b_red_rewish_resets_backoff`)。
5. **書き出しを捨てたら、理由に依らず 1 回に数える。** DDL に譲った回を数えないと、DDL が続く限り書き出しを捨て続ける
   (`q3b_red_yield_not_counted`)。
6. **希望の記録はアラームを予約する** (`q3b_red_wish_does_not_arm`)。調整役を動かす前にも、次のアラームを予約しておく。
7. **仕事を受けたら、既にある予約が期限より遅ければ前へ動かす。** 予約が 1 つあれば時刻に依らず戻る作りだと、冷却の 1 時間先の
   予約の陰で、新しい希望・運用者の要求・途中のオンライン DDL が眠る (`q3b_red_alarm_stays_late`)。期限は、全ての種類の仕事を
   1 つの関数で数える。
8. **経路の公開は親の希望を消し、経路にない Region の希望は受け取らない** (`q3b_red_keep_wish_of_retired`)。
9. **アラームは、希望より先に、自分の残した Split を片付ける** (`q3b_red_resume_without_recover`)。未決定なら `SPLIT_ABORT` を経て親を
   再開させ、決定済みなら通知を配り直す (`SplitCoordinator.recover`)。
10. **待っている DDL があれば、アラームは始めず、Drain の前の Split は譲る** (`q3b_red_alarm_ignores_waiting_ddl`)。
11. **運用者の希望は 1 度だけ試し、同じ `splitId` の呼び直しでは開き直さない** (`q3b_red_operator_retries_same_id`)。

### Q4 — I4、MetaDO の epoch と Worker の版

2 行、スロット 2 つ、非一意索引 1 本を扱う。スロットは epoch を借りた Worker か、書込を予約した取引のどちらかを表す。
epoch 1〜5 で索引を `absent → delete_only → write_only → reorg → public` と進め、その後は次の 3 通りに分かれる。
`safe` の全探索は **182,908 状態**。

- `rename`：T を U に改名し、次の epoch で新しい T を作る。
- `recreate`：同名の表の DROP と CREATE を 1 つの epoch で公開する。旧表と新表が F1 の窓の中で隣り合う。
- `index`：索引を `public → write_only → delete_only → absent` と外し、残ったエントリを掃除する。

どの計画でも、`reorg` の backfill を終える前なら `cancel` に移れる。大きすぎるエントリのように、何度やり直しても
書けない行が見つかった場合である。途中まで書いたエントリを残したまま、`public` にはせずに
`write_only → delete_only → absent` と外して掃除する。取消を知らない協調側の backfill は、その後も届く。

DML は Q2 により確定時に原子的とみなし、書込集合を作った epoch の版に従って索引を更新する。

`f1WindowSafe` は最新の epoch と、全スロットが持つ epoch の差が 1 以内であることを検査する。
`publicIndexExact` は最新版か、まだ有効な 1 つ前の版で `public` の索引を、確定済みの行と過不足なく照合する。
`noCrossTableCorruption` は、現在の名前から引ける表の行が全てその世代の表に向けて書かれたことを、`tableId` とは別の印で確かめる。
`absentIndexEmpty` は、`absent` の公開後に掃除を終えたら、その索引のエントリが 1 件も残っていないことを検査する。
その時点では 1 つ前の `delete_only` の保持者がまだ残っていて、後から行を消すことがある。
`noPublicWithConcurrentDml` は、両方の行をスナップショットに含む backfill と、その後の行の更新・削除、改名、
同名の表の再作成を 1 回の実行で確認する。`noCancelledCleanup` は、取り消した索引のエントリを実際に消して掃除を終えた後に、
`delete_only` で予約した DELETE がまだ確定を待つ状態に到達する。

実装は次の条件を満たす必要がある。どれを外しても `publicIndexExact` の反例が出ることを、モデルを一時的に変えて確かめた。

- **epoch の保持者には、Worker の借用だけでなく未決定の intent も数える。** Worker が消えても取引は後から確定できる。
- **backfill の時刻 S は、`delete_only` の保持者が全て消えた後に取る。** 残っていれば、S の後に行だけを追加できる。
  ここでは `reorg` の公開を、保持者が消えたことの確認に使う。
- **索引エントリの削除は、エントリがまだ無くても墓標を残す。** backfill の適用前に行が消えた場合、
  索引キーの不在だけを見る検査では、消えた行のエントリを書き戻してしまう。
- **S より新しい墓標は、backfill の再送が止まるまで GC しない。** S を読取 pin と同様に `lowWater` の下限とする。

索引を外して掃除する側の条件は次のとおり。どれを外しても `absentIndexEmpty` の反例が出ることを、同じ方法で確かめた。

- **掃除は `absent` の公開後に始める。** それより前は `write_only` の保持者が残っているので、読み終えた範囲に
  エントリが増える。`absent` を公開できるのは、その保持者の借用と予約が全て消えた後である。
- **掃除の時刻 `sweepTs` も、`write_only` の保持者が消えた後に決める。** 走査だけを遅らせても、1 段早く決めた時刻の墓標は、
  それより新しいエントリに負けて消せない。
- **外す側でも `delete_only` を省かない。** `write_only` から直接 `absent` に進むと、`absent` の公開後も
  `write_only` の保持者がエントリを書く。取り消した `reorg` から直接 `absent` に進む場合も同じである。
- **backfill は `absent` の公開までに閉じる。** 取消を知らない協調側の再送が掃除の後に届くと、まだ書かれたことのない
  エントリは墓標もないので書き込まれてしまう。公開と同時に閉じれば足りる (238,972 状態)。
  実装は、各 Region が `reorg` の次の版を開く時点で閉じる。

取消では、`write_only` を省いて `reorg` から `delete_only` に進んでも `safe` は保たれる (216,017 状態)。
公開したことのない索引を読む版はないためである。実装は段数を減らさず、公開済みの索引を外す場合と同じ道を通る。

失効した epoch の予約・索引読取・backfill の再送は、RegionDO が epoch を見て拒否すると仮定する。

F1 の窓が保証するのは行と索引の一致だけで、DDL を含む直列化は保証しない。`recreateTest` では、新しい T の公開後に
旧版の Worker の INSERT が旧表へ確定し、新しい版からは見えない。改名・DROP・CREATE で応答済みの書込を
失わないためには、Q7 の DDL のように旧 epoch の予約を止め、既存の intent を解決してから公開する必要がある。
DROP と CREATE は次の `q4_drop_table_sweep`、改名は Q9 で、この手順に従った場合を検査する。

#### 落とした表の掃除 (`q4_drop_table_sweep`)

`DROP TABLE` は、確定のときに行も索引も消さず、`tableId` を `table_sweeps` に加えるだけで終わる。
このモジュールは、公開済みの索引を持つ T の DROP、同じ名前の T の CREATE、新しい T への DML を進めながら、
旧表の行と索引を 1 か所ずつ消す。DROP と CREATE は非オンライン DDL で、予約が全て決着してから公開し、
1 つ前の版を全て失効させる。`safe` の全探索は **14,252 状態**。

`droppedTableEmpty` は、掃除を終えた表の行と索引が 1 件も残らず、後から増えもしないことを検査する。新しい T に旧表の行が
現れず、掃除が新しい T を消しもしないことは、`noCrossTableCorruption` と `publicIndexExact` で確かめる。
`noDropSweepWithDml` は、旧表の行と索引がどちらも一部だけ残り、新しい T の更新が終わって次の書込も予約されている状態に到達する。

- **DROP は F1 の窓で公開しない。** 1 つ前の版の保持者が残ると、読み終えた範囲に行が増え、掃除を終えても残る。
  非オンラインなら、表を知る版の書込は DROP の確定までに全て決着する。`sweepTs` は DROP の確定時刻でよい。
- **落とした表の `tableId` は使い回さない。** 確定のときに行を消さないので、使い回すと掃除を終えるまで旧表の行が新しい表に見える。
  使い回さない限り、掃除は後の DDL がどの版まで進んでいても並行してよい。

#### 一意索引のオンライン作成 (`q4_unique_index`)

一意でない索引のキーには pk が含まれるので、1 つのキーを書くのは 1 つの行だけである。`u/` のキーは列の値だけなので、
複数の行が 1 つのキーを取り合う。墓標を見ても、どの行が残したものかは分からない。
そのため、時刻 S の版として書いて新しい版に負ける既存の backfill は、そのままでは使えない。

2 行、値 2 通り、スロット 2 つで、索引を `public` にするまでと、公開後に外すまでを調べる。重複が見つかれば取り消して
`absent` に戻す。`safe` の全探索は **97,383 状態**。3 行に広げた 1,557,797 状態でも違反がないことを確かめた。

- `uniqueEnforced` は、最新版か、まだ有効な 1 つ前の版で索引が `public` の間、同じ値の行が 2 つないことを検査する。
  外し始めた後に `public` の版の保持者が残る間も含む。
- `entriesSound` は、エントリが公開の前でも必ず実在する行を指すことを検査する。DML を制約違反で断るときと作成を取り消すときには、
  実際に同じ値の行が 2 つあったことになる。
- `noDuplicateRollback` は、重複で取り消し、途中まで書いたエントリを全て消した後も、2 行がそのまま残っている状態に到達する。

重複を見落とさないための条件は次のとおり。1 と 2 は backfill、3 から 5 は DML が守る。どれを外しても `uniqueEnforced` か
`publicIndexExact` の反例が出る。

1. **backfill は、行を読んだ時刻の後に `u/` のキーが変わっていないことを、書くときに検証する。** 変わっていれば、
   その行を新しい時刻で読み直す。変わっておらず、別の pk の生きたエントリがあれば重複なので、作成を取り消す。
2. **backfill は、`u/` のキーの予約を全て待ち、S ではなく新しい確定時刻で書く。** S の版は、`u/` に行がないことを S より後に
   読んだ DML の検証 (`commit_ts > readTs`) に掛からない。その DML は重複に気付かずにエントリを上書きする。
3. **エントリを書く版の DML は、新しいキーに別の pk のエントリがあれば制約違反で断る。** この読取は確定時に検証する。
   外し始めた `write_only` でも断り続ける。値が変わらない更新では調べなくてよい。
4. **`write_only` と `reorg` の DML は、旧キーの持ち主を読み、別の pk のエントリなら消さない。** 重複した 2 行の片方だけが
   エントリを持つことがあり、エントリのない行を消した取引が、残る行のエントリまで消してしまう。この読取も確定時に検証する。
   `public` では必ず自分のエントリなので、調べずに消してよい。
5. **旧キーにエントリがなければ、墓標を残す。** 条件 1 の検証は、この墓標で行が変わったことを知る。

条件 1 をより単純な規則で置き換えられるかも、モデルを一時的に変え、重複がないのに取り消したことを記録して調べた
(`check.sh` には含めていない)。どの規則でも、自分の pk のエントリがあればその行は済んでいる。

| それ以外の場合の規則 | 見落とし | 誤った取消 |
|---|---|---|
| 別の pk のエントリなら時刻を問わず取り消し、行を読んだ後の墓標には負ける | あり | あり |
| 別の pk のエントリなら時刻を問わず取り消し、行を読んだ後の墓標なら読み直す | なし | あり |
| 行を読んだ後の版なら何であれ読み直し、それより前からある別の pk のエントリなら取り消す (採用) | なし | なし |

- 1 行目の見落としは、読んだ後に別の行が同じ値で加わってから消え、その墓標に負ける実行で起きる。元の行はエントリのないまま
  公開され、次の重複を断れない。
- 2 行目の誤った取消は、元の行が値を変えた後に別の行がその値を使う実行で起きる。重複は 1 度も生じていない。

実装に向けて、次の点を補う。

- 条件 1 と 2 は、`u/` の Region に閉じた普通の 1PC で満たせる。読んだ時刻を `readTs`、`u/` のキーを Read-Span とし、
  別の pk があれば書かずに重複を報告する。`d/` の行を Read-Span に加える必要はない。行を変えた DML は、条件 4 で
  残す場合を除いて必ず同じ `u/` のキーを書く。残す場合は、読んだ時刻に 2 行が重複していた。
  Region が `reorg` の次の版を開いた後に遅れて届いても、検証に通る限り書いてよい (105,575 状態)。
- 検証に使う時刻が `lowWater` を下回れば、通常の取引と同じく断られるので読み直す (Q1)。S を固定して墓標の GC を止める
  必要はない。
- 作成中は、まだ公開していない索引のために INSERT や UPDATE が制約違反で断られることがある。作成が後で取り消されても、
  断った文は戻らない。PostgreSQL の `CREATE UNIQUE INDEX CONCURRENTLY` と同じ振る舞いである。
- 作成中の `INSERT OR REPLACE` が別の pk のエントリに当たった場合の扱いは、モデルに含めていない。

### Q5 — I5、行と索引の原子的な更新

`d/` を Region 1、`g/` と `u/` を Region 2 に置き、INSERT、UPDATE、DELETE、UPSERT (`ON CONFLICT (uniq) DO UPDATE`)、
REPLACE を 2 つのスロットで並行に実行する。pk は 3 通り、`uniq` は NULL と 2 つの値を取る。
開始時の表は INSERT だけで作れる 2 行以下の全ての場合で、pk と `uniq` の値の入れ替えで重なるものを除いた 6 通り。
各スロットは 1 文を確定するまで何度でもやり直せる。文は時刻 T の表から読取集合と書込集合を作り、
両 Region の予約、決定、Region ごとの適用を任意の順に挟む。応答、再送、時計の復旧は Q2 で扱う。

不変条件は、確定済みで未適用の書込を解決した表について調べる。物理的な `d/` と `g/`・`u/` は、適用の途中では一致しない。
`indexConsistent` は索引エントリの集合が行から作り直したものと等しいこと、`uniqueEnforced` は NULL を除いて
`uniq` が重複しないこと、`lookupMatchesScan` は索引で pk を集めて `d/` を点読取した結果が全表走査と等しいことを検査する。
`noMultiNullAndUpsert` は NULL の 2 行と、UPDATE または UPSERT で更新した非 NULL の行が並ぶ状態に到達する。

- **`u/` に行がないという読取も、予約時に検証する。** 書込同士の競合だけでは、先着の適用が終わった後に
  届いた予約を防げない。`q5_red_no_unique_read_check` の反例はこの順序である。
- **旧索引キーを計算するために読んだ `d/` の行も読取集合に含める。** UPSERT と REPLACE が `u/` から見つけた行も同様で、
  外すと古い値から作ったキーを消し、現在の `g/` エントリが残る。
- 検証後の共有予約を外しても、ここでの条件は破れない。索引の一致は読取の検証と書込同士の排他で決まる。
  共有予約を決定まで保持するのは直列化のためで、その反例は `q2_red_no_read_intent` が示す。

### Q6 — I7-a、Split と GC をまたぐ共通スナップショット

初期行 a, b に対し、a の削除 (`c=1`) と b の更新 (`c=2`) を任意順で適用し、a を再挿入する
(`c=3`)。Tier 2/3 の走査 1 件が `T=0..3` のいずれかを読む。Q1 の `latest` と `undo` は版の集合で表し、
先頭 2 バッチを回収すると `lowWater` が 0 から 2 に進む。`safe` の全探索は **92,450 状態**。

Q3 の親の凍結から退役までを 1 手にまとめ、`F=2,3` で P から L(a), R(b) に 1 回切り替えられる。
両子は親の `.sst` と F までの差分から担当キーの履歴を取り込む。以後の更新は L の再挿入だけなので、
両子の入力範囲を共通の `seq` で表し、R では担当外の更新を読み飛ばす。子ごとに別の WAL が伸びる場合や、
複数 Region の pin を順に取得する途中の競合は扱わない。

`.sst` の作り方は 2 通りを別々に調べる。`q6_r2_snapshot_mpp` は R2 の `.sst` と WAL から一度に再構築する。
`q6_paged_sst` は RegionDO が自分の表を 3 ページに分けて書き出し、その間も確定、フラッシュ、GC、走査、Split が進む。
後者の `safe` の全探索は **565,552 状態**。

- `snapshotEquivalence` は GC しない確定履歴から T で見える版を求め、結果の内容と行数を照合する。
  親と子から同じ行が届いても出所を残す。`SnapshotTooOld` を許すのは `T < lowWater` で出力が空のときだけ。
- `noSeqGap` は現行の `.sst` 以降の R2 と DO の各区間、固定した入力、読取済みの `seq` に欠番がないことを検査する。
- `gcNonInterference` は pin 中の全所有者の `.sst`、必要な R2 WAL、読取可能な時刻の下限を検査する。
  `noMixedScan` の反例では親の `.sst` (`seq=1`)、R2 WAL (2)、DO 末尾 (3) を固定し、
  親の退役後に GC が不要なオブジェクトを消しても、T=3 で a と b が正しく返る。
- `noFuzzyScan` の反例では、a を写した後に a の削除と再挿入が確定し、GC も済む。`.sst` には削除だけが写っているが、
  最初のページの `seq` から WAL を重ねるので、T=3 で再挿入した a が返る。

実装では次の順序を守る。

1. Q2 で T 以下になり得る書込を解決し、以後 T 以下の確定が増えないようにする。
   モデルでは既知の全バッチのうち `c <= T` の適用を待つ。最大の適用済み `c` だけでは遅れた確定を見落とす。
2. 経路の世代、単一階層の `.sst` の識別子 (`sstSeq`, `sstLowWater` を含む)、
   `r2FlushedSeq` と `tailSeq` を固定する。R2 から `(sstSeq, r2FlushedSeq]` を読み、
   DO の `(r2FlushedSeq, tailSeq]` は pin 取得時に退避する。PUT 再送は同じ内容を同じキーへ書き、
   永続化を確認してから連続した範囲だけを公開する。未公開の PUT と末尾を二重に取り込まない。
3. 再構築では、上書き時刻が下限を超える旧版を残す。読取では墓標も含めて T 以下の最新版を選んだ後に削除を除く。
4. 親の退役後も `pinSst` と対応する WAL を保護し、`lowWater` は `pinTs` を超えないようにする。
   pin が失効した試行の出力は全て捨て、同じ T で取得し直す。旧経路と新経路の結果を足し合わせない。
5. ページに分けた `.sst` では、目録の `seq` (最初のページを写した時点) を `sstSeq` とする。`through` は使わない。
   WAL を消してよいのも `sstSeq` までである。`.sst` には `sstSeq` より後の版も写っていることがあるので、T で絞り、
   キーと時刻が同じ版を 1 つとみなす。書き出しはフラッシュを追い越せるので、DO の末尾は
   `sstSeq` と `r2FlushedSeq` の大きい方の次から退避する。
   最新版を出し終える前に旧版を出すと、Q3 と同じ理由で `snapshotEquivalence` が破れることも確かめた。

**オンライン DDL と並行する走査の契約。** 上の順序は、`tailSeq` を固定した後に `pinTs` 以下の版が届かないことに依存する。
索引のキーだけは、この前提が成り立たない。F1 の `reorg` の backfill (`installBackfillInTransaction`、一意索引を除く) は時刻 S の版を、
`absent` の掃除 (`eraseInTransaction`) は時刻 `sweepTs` の墓標を、どちらも過去の時刻のまま新しい `seq` で書く。
`tailSeq` の固定より後に届けば、`pinTs` で見えるはずの版が固定した入力から漏れる。
そこで Tier 2/3 の走査は、必ず次の順で始める。

1. **`CatalogSnapshot(E)` を最初に取る。** 時刻を先に決めると、その後に `public` になった索引を使ってしまう。
   S が `pinTs` より後なら、backfill したエントリは `pinTs` では見えず、行がないものと取り違える。
2. **E で `public` の索引と、`d/` の行 (`kind=0`) だけを計画し、読む。** E にある表の行が、過去の時刻で書かれることはない。
   ローカル索引は行と同じ `d/` の区間に並ぶので、`.sst` と WAL を区間ごと読む場合も `kind` で選り分ける。
   E で `reorg` や `absent` の索引には、`pinTs` を決めた後も S や `sweepTs` の版が届くので、以下の検査では守れない。
3. **`pinTs` と `tailSeq` を取る全ての Region で E を検査する。** Region は E を開くときに backfill を閉じ、
   時計を `drainedTs(E)` まで進める。`drainedTs(E)` は S より後の時刻なので、E を受け付けた Region が発行する時刻は
   `pinTs >= drainedTs(E) > S` を満たす。E で `public` の索引へ過去の時刻で書く要求は、`tailSeq` を固定した後には届かない。
   Split の子も、凍結した親の版の範囲と時計を継ぐので同じことが言える (Q7)。

E を締め切った Region は要求を断る。この検査を省くと、外して掃除まで終えた索引を `public` とみなして読み、
エントリがないことを行がないことと取り違える。1 つの Region でも断れば、取得済みの pin と出力を全て捨て、カタログから取り直す。
pin を取る Region は自分の時計を `pinTs` まで進める。E の検査を通った後に DDL が進んで索引を外しても、
`sweepTs` は全 Region の時計より後に決まるので `pinTs < sweepTs` となり、掃除の墓標は `pinTs` の結果を変えない。
過去の時刻を指定して読む場合は、`pinTs >= drainedTs(E)` を別に確かめ、満たさなければ索引を使わずに行を読む。

この契約は Q4 の段階と Q7 の範囲の継承から導いたもので、索引も DDL も持たない Q6 のモデルでは検査していない。

**`.sst` の書き出しと R2 の回収の順序。** 書き出しは最初のページの前に `leaseSst` (`claimSst`) で Region へ名乗ってページごとに猶予を延ばし、目録を置いた後に `registerSst` で登録する。
回収は必ず R2 の `LIST` の後に `r2Retention` を尋ね、答えにない `.sst` だけを消す (`gcRegionR2Objects`)。`retainSsts` が忘れた書き出しは延長も登録もできず、`registerSst` は猶予が切れたか消えた名乗りを断るので、欠けた `.sst` は登録されない。
この順序は Q6 のモデルでは扱わず、`test/q6-q8-mpp-replays.test.ts` の「目録まで置いてから止まった書き出しは、猶予が切れれば登録できず…」で確かめる。

### Q7 — I2・I3・I4、取引と保守操作の組合せ

P に x,z、Q に y を置き、P を L(x) と R(z) に分ける。取引 1 は y を読み x,y を書く。
取引 2 は x を読み y を書く。両取引が Q に書くため C の順序を決定順で表せる。
取引 3 は z だけを書く 1PC で、決定を覚える TxDO を持たない。
Q2 の検証区間を読んだ版集合の一致、Q3 の水和と追従を凍結時の最終像のコピーに縮約する。
`compositeSafe` の全探索は **2,191,545 状態**。

各 Region は、epoch が `[minSchema, schema]` の要求だけを受け付ける。DDL は最大 2 回で、毎回どちらかを選ぶ。

- **非オンライン DDL** は新規 prepare を止め、既存の intent が全て解決してから、所有者とカタログを
  `minSchema = schema` の新しい版へ一斉に進める。予約中の Split とも、オンライン DDL とも相互に排除する。
- **オンライン DDL** は F1 の 1 段で、Split のどの時点とも並行する。E から E+1 へは、全区間の `fence`
  (E より前の版を締め切り、その版の予約が残っていれば応じたことにしない)、全区間の `open` (E+1 を受け付け始める)、
  カタログの公開の順に進む。索引の中身は Q4 で扱い、ここでは受け付ける版の範囲だけを追う。

Worker は公開済みのどの版でも要求を送れる。借用の期限は仮定せず、古い版を断るのは Region だけとする。
DDL の協調側が覚えるのは、どの区間が応じたかだけである。凍結前の P の応答は L と R の分も兼ね、子の状態を確かめ直さない。

`compositeSafe` は次の 6 条件を同時に検査する。

| 条件 | 照合対象 |
|---|---|
| `serializable` | 各読取と、それより先に確定した書込の集合 |
| `atomicOutcome` | 各確定書込の実在、または未適用 intent を解決する元の所有者の存在。1PC の適用回数と応答した確定時刻 |
| `noDuplicateRowOwnership` | 古い経路を含め、各キーの行を返すノードがちょうど 1 つ |
| `schemaMonotonic` | 公開中の版を全所有者が受け付け、カタログが締め切った版は所有者も受け付けず、その版の予約も残っていない |
| `f1WindowSafe` | 全所有者が受け付ける版、公開中の版、未解決の予約の版が、隣り合う 2 つに収まる。子の範囲が凍結した親より戻らず、締め切った版の 1PC も確定しない |
| `postCommitVisible` | 経路を引き直し、現所有者の時計で読める最新の確定順 |

`noOnlineSplit` は、P が `[1, 2]` のまま凍結し、子がそれを継いで `[2, 3]` まで進み、カタログが 3 になった後も
L に版 2 の予約が残る状態に到達する。`noJourney` は取引 1 の ACK 喪失、TxDO と RegionDO の再起動、Split、
非オンライン DDL、子を使う取引 2 の成功を同じ実行で確認する。状態数を抑えるため、オンライン DDL を除いた
`q7_offline_ddl` で調べる。この構成だけの `compositeSafe` も常設で全探索する (327,504 状態)。

常設の検査では、以後の動作に影響しない履歴 (再起動の記録、終わった取引の版と経路) を残さず、DDL の協調側の再開も省く。
両方を含む `q7_wide` も 24,446,965 状態 (約 6 分) を探索して違反がないことを確かめた。

版の範囲について、実装は次の条件を満たす必要がある。1 つずつ外すと、`compositeSafe` の反例が出る。

- **子は、凍結した親の `minSchema` と `schema` の両方を継ぐ。** 子を作るときに渡す予約時の epoch や、水和した時点の値は
  使えない。その後に P が応じた `fence` と `open` は送り直されないので、子だけが締め切った版を受け付ける。
  `q7_red_split_loses_f1_window` の `noStaleWrite` では、カタログが 3 になった後に、版 1 の 1PC が R で確定する。
  片方だけを継いでも破れる。
- **凍結した親は `fence` も `open` も断る。** 子が範囲を継いだ後に親だけが応じると、その応答は子の分を兼ねられない。
- **`fence` には、締め切った版の予約が全て解決してから応じる。** 受付を断つだけでは、予約済みの取引が後から確定する。
- **全区間が `fence` に応じてから `open` を送り、全区間が `open` に応じてからカタログを公開する。**

退役した親は `deleteAll()` で行も `ended_txns` も消すので、応答を失った取引の結果は別の場所で確かめる。

- **1PC の結果は子が引き継ぐ。** P は行と結果を同じトランザクションで残し、`.sst` と WAL の取引 ID を通じて、
  両方の子が `ended_txns` に取り込む。P は凍結後も削除されるまで再送に答え、その後は z の所有者 R が、適用せずに
  最初の確定時刻を返す。引き継がなければ R は未適用と区別できない。検証で競合として断っても、利用者が実行し直すので
  2 回適用される。`atomicOutcome` は適用が 1 回以下で、応答が最初の確定時刻であることを検査する。
- **2PC の重複 finalize には、MetaDO の退役記録が答えになる。** Drain が P の予約を全て解決してから凍結するので、
  退役は適用済みを意味する。

1PC が L と R の両方のキーを書いていた場合、分割後の再送は 2PC になる。2PC を始める前に、子へ元の取引 ID の結果を
照会する必要がある。この手順はモデルでは扱っていない。

### Q8 — I7-b、QueryDO の勝者決定と結果公開

1 クエリ、Map 2 タスク（各 2 試行まで）、Reduce 1 タスクを扱う。入力の値は 10 と 20。
各 Map 試行は R2 Exchange に 1 オブジェクトを書く。試行 1,2 が前者、3,4 が後者を担当し、
元の試行と再試行は並行してよい。PUT 送信後に Map が停止しても、書込は取消や GC の後にも届く。
Reduce は任意順に 1 タスク分ずつ読み、停止後は部分和を捨てて再実行する。同時に動く Reduce は 1 つに限る。
QueryDO の停止中もワーカーは進み、再開時には永続 manifest から応答を復元する。
`safe` の全探索は **27,254 状態**。

- `exactlyOnceContribution` は成功結果に各タスクがちょうど 1 回寄与し、出所が勝者と一致し、合計が 30 になることを検査する。
  値だけでは、同じ入力を処理した別の試行による上書きを区別できない。
- `atomicResultPublish` は成功時の全タスクの確定と結果への反映、失敗・取消時に部分結果がないこと、
  復旧した応答と過去に返した全応答が永続結果と一致することを検査する。
- `exchangeSafeGc` は再実行の可能性がある間は勝者の全パスが存在し、終端では遅着分も含め全件が回収対象になることを検査する。
  実際に GC がいつか走ることは保証しない。
- `noRecovery` の反例では、停止した試行 1 の PUT が再試行 2 の勝者登録後に届き、QueryDO も再起動する。
  試行 2 と 3 の結果だけを集計して利用者に返す。

実装では次の条件が要る。

1. `(queryId, stage, task, attemptId)` ごとに不変の出力を置く。PUT 成功後に QueryDO が空いている勝者枠を
   原子的に確保する。完了通知の再送や別試行の遅着で勝者を変えない。
2. 全タスクの勝者が揃ってから、manifest が指定するオブジェクトだけを Reduce に渡す。
   勝者の確定前には、完了通知だけが遅れているオブジェクトを GC しない。
3. 成功・取消・上流失敗は同じ未決定状態から一度だけ確定させる。終端状態と結果を一緒に永続化してから応答する。
   結果を R2 に置く場合は、Exchange の回収後も再応答できるよう結果本体を別に保持する。
4. 終端への遷移で Reduce の読取・公開権を失効させる。回収後に届く PUT も再び回収できるようにする。

### Q9 — I2・I4、取引の中の DDL

Drizzle の移行は、SQLite で表の定義を変えるために、次の文を 1 つの取引で実行する。

```sql
BEGIN;
CREATE TABLE N (...);
INSERT INTO N SELECT ... FROM T;
DROP TABLE T;
ALTER TABLE N RENAME TO T;
COMMIT; -- または ROLLBACK
```

この取引 M を、2 つの Region に 1 行ずつ置いた T で実行する。M と並行して、T の両方の行を書く取引 W、
1 つの版と時刻で両方の Region を順に読む R、もう 1 つの DDL (取引内の `CREATE TABLE X` か、F1 のオンライン DDL の 1 段)、
落とした表の掃除を進める。`safe` の全探索は **105,632 状態**。

M は次の順に進む。どの時点で中止しても、Worker が消えてもよい。

1. 最初の DDL で MetaDO の `pending_ddl` を取り、`tableId` を採番する。以後の DDL は手元のカタログだけを変え、
   取引内の文は手元のカタログで名前を引く。他の取引は公開済みのカタログを使い続ける。
2. `INSERT SELECT` は T を読み、新しい `tableId` の行を書く。行は予約と一緒に書いても、確定の前に書いてもよい。
   モデルは Region ごとにどちらも選ぶ。
3. 確定では、Q7 の非オンライン DDL と同じく、全 Region が全ての予約と排他で応じ、読んだ区間を検証する。
   決定の後、Region ごとに epoch を E から E+1 へ進めて 1 つ前の版を締め切る。
4. 全 Region の適用後に、MetaDO がカタログの公開、`pending_ddl` の解放、旧表の `table_sweeps` への追加を 1 度に行う。
   中止なら、全 Region が中止を記録した後に、採番した `tableId` を `table_sweeps` に加えて解放する。

| 条件 | 照合対象 |
|---|---|
| `atomicSchemaAndData` | 公開済みのどの版でも T が引けて N は見えないこと。R がその版の T を欠けずに読むこと。終わった DDL の成果がカタログに全て残り、作ったばかりの X に行がないこと |
| `noUncommittedVisibility` | 決定前か中止した取引の `tableId` が、公開済みのどの版からも引けないこと |
| `readYourOwnDdl` | M の新しい表に、M が書いた行だけがあること |
| `serializableMigration` | 今の T (M の決定後は新しい表) が、確定した全ての書込を含むこと |
| `cleanRollback` | 終わった DDL が予約を残さないこと。`tableId` を使い回さないこと。どの版からも引けない行が、掃除の対象に必ず入っていること |
| `schemaMonotonic` | 1 つの epoch を公開する DDL が 1 つだけで、Region の版が戻らないこと |

`noMigration` は、W の書込を引き継いで T を作り直し、オンライン DDL と旧表の掃除も終えて、新しい版の R が両方の行を読む状態に
到達する。`noRollback` は、新しい表に書いた M が中止し、その行が残っているうちに次の取引内 DDL が別の `tableId` で確定し、
新しい版の W も書き終えた状態に到達する。

実装は次の条件を満たす必要がある。括弧内は、外したときに破れる条件である。

1. **読んだ T の区間は、空の範囲も含めて全ての Region で検証し、書込の予約とも排他にする** (`serializableMigration`)。
   書込の多い表では M が競合で中止しやすい。中止すれば T は元のまま残り、利用者は移行を最初からやり直せる。
2. **確定は非オンライン DDL とし、F1 の 2 版の窓を使わない** (`serializableMigration`)。1 つ前の版を受け付けると、
   確定後の書込が旧表に入って失われる。
3. **旧表の掃除は、全 Region の適用後に始める** (`atomicSchemaAndData`)。未適用の Region は E の読取を受け付けているので、
   先に消すと旧表の行が欠けて見える。
4. **`pending_ddl` は最初の DDL から持ち続け、オンライン DDL と排他にする** (`atomicSchemaAndData`、`schemaMonotonic`)。
   オンライン DDL の `openSchemaEpoch` は Region の DDL の予約に妨げられない。両方が E+1 を公開すると、後の方が先の変更を消す。
5. **`tableId` は採番した時点で永続化し、中止しても戻さない** (`atomicSchemaAndData`)。確定前に書いた行が、
   次に同じ ID を受け取った表に現れる。中止した側の掃除が、次の表の行を消すこともある。
6. **中止は全 Region に記録し、記録した Region は遅れて届く書込を断る。`pending_ddl` の解放と掃除はその後に行う**
   (`cleanRollback`)。先に掃除すると、その後に届いた行がどこからも参照されずに残る。掃除の時刻 `sweepTs` も、
   全 Region が中止を記録した後に決める。それより前の時刻の墓標は、後から届いた行に負ける。
   モデルは中止の記録を消さない。実装の `ended_txns` は保持期間を過ぎると回収されるので、書込の再送をそれより前に諦める (Q1)。

相手が取引内の DDL だけなら、条件 4 の排他がなくても安全性は保たれる (335,230 状態)。Region の予約と版の検査により、
後から確定する側が必ず中止になるためである。この場合の `pending_ddl` の役割は、長い移行が最後に無駄になるのを防ぐことにある。

今の実装 (`planDdl`、`reserveDdl`、`encodeBatch`) からは、次の変更が要る。

- `planDdl` は候補の中でだけ `nextTableId` を進めるので、中止すると同じ ID をまた配る。採番を `pending_ddl` の記録と同じ
  トランザクションで永続化し、`finishDdl` の中止の経路でその ID を `table_sweeps` に加える。
- `pending_ddl` は確定の直前ではなく最初の DDL で取る。Split の予約中とオンライン DDL の進行中に断ることは、今の
  `reserveDdl` と同じである。確定のときは、同じ取引がまだ持っていることを確かめて候補を差し替える。
- **TxDO への登録は `pending_ddl` より先に済ませる。** `pushToResolve` は、登録のない取引を中止とみなして
  `finishDdl(txId, null)` を呼ぶので、逆の順では、生きている移行の予約を他の DDL が外せてしまう。
  参加者が空のまま中止した場合も Region を経ずに `finishDdl` へ進み、条件 6 を満たさない。登録の時点で参加者を
  全 Region にするか、中止を全 Region に配ってから解放する。
- 今の `register` は参加者の一覧と期限を後から変えられない。長い対話的な取引のために、期限を延ばせる形にする。
  持ち主が消えれば、期限切れを TxDO が中止と決め、上の手順で解放する。
- 1 つの Region に書ける量は WAL の 1 バッチ (約 2 MB) までなので、それより大きな表の `INSERT SELECT` は、新しい `tableId` の行を
  確定の前に分けて書くしかない。この書込も取引 ID を載せて送り、同じバッチの再送を 1 回だけ適用する。
- 先に書いた行の確定時刻は M の `readTs` より後になる。M 自身が新しい表を読むときは `readTs` ではなく新しい時刻を使う。
  この表に書くのは M だけなので、検証は要らない。

次の点は検査していない。

- **Split との並行。** 予約から公開までの Split との排他は、Q7 の非オンライン DDL で検査済みである。今の `reserveSplit` は
  `pending_ddl` がある間ずっと断るので、長い移行の間は分割できない。確定の段階だけに排他を狭める場合は、Q9 に Split を
  加えて検証してから変える。
- **取引内の `CREATE INDEX` と `SAVEPOINT`。** 新しい表の索引は他の取引から見えないので行と同じに扱えるが、公開済みの表への
  索引作成を同じ取引に含めた場合は扱っていない。

## 故障スイッチと反例

| モジュール | 破れる条件 | 意図的な変更 |
|---|---|---|
| `q1_red_flush_by_c` | `walComplete` | `c` の上限を使い、遅れた小さい `c` を除外 |
| `q1_red_gc_early` | `snapshotExact` | 古い読取を残して undo 世代を削除 |
| `q1_red_ignore_tombstone` | `snapshotExact` | 最新版を選ぶ前に削除を除外 |
| `q1_red_gc_tombstone_early` | `snapshotExact` | `lowWater` より新しい墓標を回収し、まだ読める旧版と削除の記録を失う |
| `q1_red_wrong_born_ts` | `snapshotExact` | 更新と削除のたびに `born_ts` を上書きし、残っている旧版を不在とみなす |
| `q1_red_gc_ended_early` | `appliedOnce` | 再送が届き得る間に `ended_txns` を削除 |
| `q2_red_no_read_intent` | `serializable` | 共有予約を省略 |
| `q2_red_async_finalize` | `postCommitVisible` | 全参加者の適用前に OK を返す（#77） |
| `q2_red_no_hlc_ceiling` | `serializable` | 再起動で時計が巻き戻る |
| `q2_red_gc_before_ack` | `atomicOutcome` | 片側の ACK だけで決定を削除 |
| `q2_red_no_empty_check` | `serializable` | 空範囲への挿入を検査しない |
| `q2_red_read_through_intent` | `serializable` | 読取時に `prep_ts < readTs` の未解決の書込も無視 |
| `q2_red_skip_uncertainty_refresh` | `strictExternalOrder` | 不確実性窓の版を見ても `readTs` のまま読む |
| `q2_red_window_ignores_logical` | `strictExternalOrder` | 窓の上端を、論理部を残した `readTs + maxOffset` にする |
| `q2_red_window_latest_only` | `strictExternalOrder` | 最新版だけで窓を判定し、その下にある窓の中の版を見落とす |
| `q2_red_hlc_ahead_of_wall` | `strictExternalOrder` | 再起動で、物理時計より窓の幅を超えて先の時刻から再開 |
| `q2_red_refresh_ignores_intent` | `serializable` | Read-Refresh で版だけを検査し、`prep_ts < c` の予約を無視 |
| `q2_red_refresh_no_clock` | `serializable` | Read-Refresh で読取済みの Region の時計を進めない |
| `q3_red_parent_self_unfence` | `singleOwner` | 親がタイムアウトだけで再開（CE-1） |
| `q3_red_drain_skips_read_intent` | `zeroLiveStateMoved` | 共有予約を残して凍結（CE-2） |
| `q3_red_no_clock_inherit` | `historyAndClockPreserved` | H を子の時計に反映しない（CE-5） |
| `q3_red_no_history_sst` | `historyAndClockPreserved` | 最新版だけを水和 |
| `q3_red_duplicate_split` | `singleOwner` | 同じ親・epoch に 2 つの splitId を発行（CE-8） |
| `q3_red_fuzzy_sst_undo_first` | `historyAndClockPreserved` | 旧版のページを最新版より先に書き出し、その間に上書きされた版を失う |
| `q3_red_fuzzy_sst_first_low_water` | `historyAndClockPreserved` | 子の `lowWater` に最初のページの値を使い、途中で GC された旧版を読めるものとして扱う |
| `q3_red_fuzzy_sst_wrong_start_seq` | `historyAndClockPreserved` | 最後のページの `seq` から再生し、写し終えたキーへの確定を失う |
| `q3b_red_rewish_resets_backoff` | `noSpin` | 同じ希望が届くたびに、試行の数と待ちを最初に戻す |
| `q3b_red_yield_not_counted` | `noSpin` | DDL に譲って書き出しを捨てた回を、試行に数えない |
| `q3b_red_alarm_ignores_waiting_ddl` | `ddlNotStarved` | DDL が待っていても次の Split を始め、Drain の前でも譲らない |
| `q3b_red_keep_wish_of_retired` | `noStaleWish` | 経路の公開で親の希望を消さず、経路にない Region の希望も受け取る |
| `q3b_red_wish_does_not_arm` | `alarmOnTime` | 希望を記録してもアラームを予約しない |
| `q3b_red_alarm_stays_late` | `alarmOnTime` | 予約が 1 つでもあれば、その時刻に依らず、仕事を受けても予約を見直さない |
| `q3b_red_resume_without_recover` | `deadSplitRecovered` | 調整役が消えた後のアラームが、自分の残した Split を片付けずに希望へ進む |
| `q3b_red_operator_retries_same_id` | `operatorOnce` | 中止で決着した運用者の希望を、同じ `splitId` の呼び直しでもう一度開く |
| `q3b_red_trigger_on_total_only` | `noSplitBelowFloor` | 生きた行の下限を見ず、物理の大きさだけで望み、始める |
| `q3b_red_border_at_edge` | `childrenSmaller` | 分割キーを最初の行の手前に置き、片方の子が親の全てを持つ |
| `q4_red_skip_delete_only` | `publicIndexExact` | `absent` から `write_only` に直接進み、旧版の DELETE が索引を残す |
| `q4_red_two_step_epoch_drift` | `f1WindowSafe`、`publicIndexExact` | 旧 epoch の保持者を待たずに次の版を公開 |
| `q4_red_backfill_clobbers_delete` | `publicIndexExact` | S より新しい墓標を無視して書き戻す |
| `q4_red_reuse_table_id` | `noCrossTableCorruption` | 再作成で `tableId` を再利用し、旧版の書込が新しい表に入る |
| `q4_red_sweep_before_absent` | `absentIndexEmpty` | `write_only` の保持者が残る `delete_only` の公開時に掃除を始め、読み終えた範囲に後からエントリが増える |
| `q4_red_drop_in_f1_window` | `droppedTableEmpty` | DROP TABLE を F1 の 1 段として公開し、1 つ前の版の書込が掃除の済んだ範囲に行を足す |
| `q4_red_drop_reuses_table_id` | `noCrossTableCorruption` | 掃除が残るうちに `tableId` を使い回し、旧表の行が新しい表に現れる |
| `q4_red_unique_backfill_misses_dup` | `uniqueEnforced` | 一意でない索引の backfill をそのまま使い、読んだ後に書かれた別の行のエントリや墓標に負ける |
| `q4_red_unique_backfill_in_the_past` | `uniqueEnforced` | 予約を待たずに S の版を書き、`u/` が空だと読んだ DML の検証に掛からない |
| `q4_red_unique_deletes_foreign_entry` | `uniqueEnforced` | 旧キーの墓標を、エントリの持ち主を確かめずに書く |
| `q5_red_no_unique_read_check` | `uniqueEnforced` | `u/` の読取を記録も検証もしない |
| `q5_red_null_collides` | `lookupMatchesScan` | NULL の `u/` キーに pk を付けない |
| `q5_red_forgot_old_index_delete` | `lookupMatchesScan` | UPDATE が古い `g/`・`u/` を消さない |
| `q5_red_non_atomic_commit` | `indexConsistent` | Region 1 が決定を待たずに `d/` を確定 |
| `q6_red_skip_unflushed_tail` | `snapshotEquivalence` | DO 末尾を読まず、R2 に未反映の確定を見落とす |
| `q6_red_gc_drops_pinned_sst` | `gcNonInterference` | pin 中の旧 `.sst` や WAL も回収 |
| `q6_red_tombstone_ignored_in_merge` | `snapshotEquivalence` | 最新版を選ぶ前に墓標を除外し、削除済みの行を復活させる |
| `q6_red_split_double_or_miss` | `snapshotEquivalence` | 退役した親の結果に新経路の子の結果を足す |
| `q6_red_fuzzy_sst_wrong_start_seq` | `snapshotEquivalence` | 目録に最後のページの `seq` を載せ、写し終えたキーへの確定を WAL から重ねない |
| `q7_red_cutover_with_intent` | `atomicOutcome` | 未解決のまま切替。別途 `noLostHalf` で Q だけに書かれた状態も確認（#85） |
| `q7_red_ddl_ignores_split` | `schemaMonotonic` | 予約中に DDL を公開し古い epoch の子が稼働（CE-7） |
| `q7_red_split_loses_f1_window` | `f1WindowSafe` | 子が凍結した親の範囲を継がず、予約時の epoch のまま受け付ける。別途 `noStaleWrite` で 2 つ前の版の書込が確定することも確認 |
| `q7_red_stale_route_double_read` | `noDuplicateRowOwnership` | 親と子が同時に行を返す（#83） |
| `q7_red_lost_1pc_outcome_on_split` | `atomicOutcome` | 子が 1PC の結果を引き継がず、再送を 2 回目として適用 |
| `q8_red_unscoped_exchange_path` | `exactlyOnceContribution` | パスから `attemptId` を省き、別試行の PUT が勝者の出力を上書き |
| `q8_red_double_count_retry` | `exactlyOnceContribution` | タスクの全試行の出力を集計 |
| `q8_red_publish_before_all_tasks` | `atomicResultPublish` | 勝者が揃う前に Reduce を開始し、部分和を公開 |
| `q8_red_gc_active_attempt` | `exchangeSafeGc` | Reduce がまだ読んでいない勝者の出力を削除 |
| `q9_red_leak_uncommitted_ddl` | `atomicSchemaAndData`、`noUncommittedVisibility` | 取引内の DDL を、確定を待たずにそのつど公開 |
| `q9_red_lost_concurrent_write` | `serializableMigration` | `INSERT SELECT` が読んだ区間を検証せず、その後に確定した書込が新しい表に入らない |
| `q9_red_concurrent_ddl_race` | `atomicSchemaAndData`、`schemaMonotonic` | `pending_ddl` の排他だけを外し、オンライン DDL と同じ epoch を公開して一方の変更を失う |
| `q9_red_trigger_online` | `triggerComplete` | `CREATE TRIGGER` を 1 つ前の版も受け付ける窓で公開し、TRIGGER を知らない Worker の書込が確定する |
| `q9_red_reuse_rolled_back_id` | `atomicSchemaAndData` | 中止した取引の `tableId` を次の表に使い、残った行が現れるか、掃除が新しい行を消す |
| `q9_red_late_staged_write` | `cleanRollback` | 中止を記録した Region が遅れて届いた書込を受け付け、どの表にも属さない行が残る |
| `q11_red_partial_wal_part_flush` | `walPartsComplete` | R2 フラッシュで `part = 0` だけを読み、後続パートの書込を欠損させる |
| `q11_red_commit_missing_staged_chunk` | `atomicMultiPartApply` | 事前ステージチャンクの欠損を検査せず部分適用する |
| `q11_red_gc_prepared_staged_chunk` | `atomicMultiPartApply` | `prepared` 保護中の `staged_writes` を TTL GC で消して `finalize2pc` の書込を欠損させる |
| `q11_red_gc_unflushed_tombstone` | `tombstoneFlushedBeforeGc` | `latest.seq <= flushedSeq` を検査せず R2 未到達の墓標を回収する |
| `q11_red_toast_shared_blob_id` | `uniqueBlobOwnership`、`snapshotExact` | `INSERT ... SELECT` で既存 `blobId` を使い回し、元行削除でコピー先チャンクを破壊する |
| `q11_red_toast_leak_on_delete` | `noOrphanOverflow` | 行削除・本文更新で旧オーバーフローチャンクを削除せず孤立させる |
| `q11_red_toast_drop_skips_overflow` | `noOrphanOverflow` | `DROP TABLE` 掃除で `overflow_latest` を飛ばしてチャンクを残す |
| `q11_red_toast_stale_slot_move` | `snapshotExact` | `slot16` 移動を伴う PK UPDATE でチャンクを移動せず不達にする |
| `q11_red_toast_no_mid_slot_fallback` | `snapshotExact` | 敵対的 mid-`slot16` 分割でローカル読取フォールバックを行わず欠損させる |
| `q2b_red_sw_wait_cycle` | `noWaitCycle` | 交差 Single-Writer の `refresh` 待機に決定的 ID 優先順を入れず待機循環を起こす |
| `q2c_red_forgotten_looks_open` | `noForgottenOpenStall` | ピギーバック `forget` 済み取引への照会を `"unknown"` でなく `"open"` で返し読取を 5 秒停滞させる |
| `q2c_red_reject_clock_not_persisted` | `noCommitAfterExpiryReject` | 期限切れ拒否で `max_now_ms` をロールバックしてしまい再起動＋時計逆行後に遅着確定を通す |
| `q2d_red_skip_occ_on_fallback` | `serializableOk` | ロック取得失敗の楽観フォールバックで OCC 検証を省き書込を直列化違反させる |
| `q2e_red_retry_unknown` | `exactlyOnce` | 成否の分からない `COMMIT` をやり直し、適用済みの単位を 2 度適用する |
| `q2e_red_forget_learnt_keys` | `boundedConflicts` | 覚えたロックのキーを最後の競合のもので置き換え、2 つのキーで交互に負け続ける |
| `q2e_red_reuse_reads` | `counterExact` | 前の回の読取から作った書込を新しい時刻で送り直し、間の更新を失う |
| `q2e_red_keep_connection_state` | `connectionFresh` | `last_insert_rowid()`・`changes()` を戻さずにやり直し、失敗した回の値を書く |
| `q2e_red_unordered_acquire` | `noDeadlock` | 覚えた複数のキーを昇順でなく取り、2 つの単位が待ち合う |
| `q2e_red_fresh_job_id` | `jobExact` | オンライン DDL をやり直すたびに新しい番号を付け、自分の作った索引を「既にある」と断られる |
| `q2e_red_restart_request` | `noStepTwice` | 単位の始めでなく要求の始めからやり直し、自動確定した段を 2 度実行する |
| `q2e_red_retry_open_txn` | `openUntouched` | 要求の前から開いていた取引の中の段をやり直す |
| `q2e_red_stale_step_results` | `lastRunOnly` | 前の回の結果を残し、段の条件が古い成功を見る |
