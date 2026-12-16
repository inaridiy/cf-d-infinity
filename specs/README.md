# D∞ v2 Formal Models (Quint + TLC)

v2 (`TiKV-DO + TiFlash-R2`) の中核分散プロトコルを、実装に先立って形式検証する (AGENTS.md 規則 3)。
v1 の 54 本のパッチ型モデルを廃止し、直交する 6 モデル＋複合モデル 1 本（および分析 MPP モデル 1 本）に整理する。

| モデル | 対象 | 状態 |
|---|---|---|
| `q1_mvcc_storage_gc.qnt` | `latest` + `undo_<gen>` + `wal_<gen>(seq, c, batch)` の MVCC 可視性、逆順 `c` 適用下の `seq` フラッシュ、`DROP TABLE` 世代 GC | Phase 0 検査対象 |
| `q2_txdo_2pc_serializable.qnt` | 1PC ＋ 固定 `TxDO` 2PC ＋ 短命永続 `Read-Intent` ＋ `Sync Finalize` ＋ HLC 再起動復旧 | Phase 0 検査対象 |
| `q3_split_lr_cutover.qnt` | `P → L, R` R2 事前水和 ＋ `seq` 追従 ＋ Drain ＋ `MetaDO` 2相 `SPLIT_COMMIT / SPLIT_ABORT` | Phase 0 検査対象 |
| `q4_f1_online_ddl.qnt` | 不変 ID カタログ ＋ F1 式 4 段階オンライン DDL | Phase 2 検査対象 |
| `q5_unique_secondary_kv.qnt` | 統一キー空間 (`d/`・`g/`・`u/`) におけるセカンダリ／クロス Region `UNIQUE` 索引 | Phase 2 検査対象 |
| `q6_r2_snapshot_mpp.qnt` | R2 `.sst` + `.wal` + 未フラッシュ `seq` 末尾の共通スナップショットと GC 非干渉 | Phase 3 予定 |
| `q7_composite_system.qnt` | **複合モデル**：`TxDO 2PC × Read/Write Intent × P→L,R Split × DDL Epoch × DO 再起動` の同時検証 | Phase 0 検査対象 |
| `q8_mpp_exchange.qnt` | MPP の at-least-once 再実行冪等性と結果公開 | Phase 3 予定 |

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

単独で確認する場合は Java と Quint を PATH に置いて次のように実行する。最後の例は反例の手順を表示して非 0 で終了する。

```sh
quint test q2_txdo_2pc_serializable.qnt
quint verify --backend=tlc --verbosity=3 --invariant=compositeSafe q7_composite_system.qnt
quint verify --backend=tlc --verbosity=3 --main=q2_red_read_through_intent \
  --invariant=serializable q2_txdo_2pc_serializable.qnt
```

## 探索の範囲と実装への条件

有限の入力と操作の下で、手数の上限を置かずに安全性を調べる。各 action は 1 回の原子的な操作を表す。
障害は揮発状態の消失と永続状態からの復旧、通信遅延・欠落は配送の順序と再送で表す。
永久に配送されない実行の進捗、任意数のノードや取引、実装の永続化境界はこの検査だけでは保証できない。

### Q1 — I1、RegionDO の MVCC と R2 WAL

2 キー、初期行 1 件、4 バッチ、2 バッチずつの 2 世代、読取 1 件を扱う。同一キー内では `c` 順に適用する。
別キーへの `c=1` は `c=2,3` より後にも届く。削除と再挿入、複数キーへの 1 バッチを含む。
R2 PUT の直後に応答を失えば同一 `seq` を再送する。世代を落とすには全 WAL の永続化が必要で、
旧版を**上書きした時刻**の最大値まで `lowWater` を進められることを読取 pin と保持期間から確認する。

`snapshotExact` は GC に依存しない適用履歴に照らして、両キーの `lowWater` 以上の全時刻で値を確認する。
未適用の確定書込を読取時にどう解決するかは Q2 が扱う。`walComplete` は公開済みの全バッチを R2 と照合し、
未公開分も含めてローカルと R2 の和から失われていないことを確認する。`noLateRead` の反例は
逆順適用、全量フラッシュ、最初の世代の GC 後にも時刻 2 で両キーを読める実行である。

### Q2 — I2、固定 TxDO と RegionDO

2 Region を各 1 つのキー範囲で代表する。更新取引 2 件は、互いに別のキーを読む write skew、その一方が
空範囲のケース、共有読取同士、両行を更新する 2PC と 1 行の 1PC の 4 通り。読取専用の第 3 取引は
共通時刻 T を両者に伝えて、任意順に 2 回の RPC で読む。HLC は整数に縮約し、発行時刻を都度永続化する。

- `prepare` は空範囲を含む `(T, prep_ts]` の変更を検査し、共有読取・排他書込の intent を永続化する。
  競合時は即時中止する。**読取時にも対象の Write-Intent を解決するか読取を拒否する必要がある。**
  先に一方が finalize して T が既に C に達した場合、他方で未適用の C を読み飛ばすと、後の区間検証で拾えない。
- `serializable` は確定した更新を C 順に再生して各取引の読取値と比べる。読取専用は T 以下の書込の直後に置く。
  全負荷で更新同士に競合があるので同一 C は許さない。`postCommitVisible` は OK 後、参加者自身の HLC で
  読める版が確定版以上であることを検査する。`atomicOutcome` は決定と各参加者の結果、実データを照合する。
- `noVisibleCommit` は ACK 喪失から復旧した 2PC、後続 1PC、両方の結果を含む読取に到達する。
  `noAbort` は両者の prepare 後、決定前に障害が起きて両方が中止する経路を確認する。

### Q3 — I3、MetaDO による親の退役

2 キーを L と R に 1 つずつ分ける。各子は `S=2, G=1` の SST を取り込み、担当外の更新も含めて
`seq` を追う。親では共有読取 1 件と各キーへの書込 1 件ずつを扱う。Drain 中は既存の intent の解決を続ける。
凍結時の最終 `F` と時計下限 `H` を両方の子が確認し、MetaDO が経路を公開する。親への通知は遅れてよい。

`singleOwner` は同一キーを受け付ける所有者が最大 1 つ、`zeroLiveStateMoved` は切替時に未解決の intent が 0 件、
`historyAndClockPreserved` は両子で G 以上の履歴・F・H が保たれることを検査する。`noCommit` は
両書込を含む退役、`noResume` は凍結後の SPLIT_ABORT と親での新規書込を確認する。

### Q4 — I4、MetaDO の epoch と Worker の版

2 行、スロット 2 つ、非一意索引 1 本を扱う。スロットは epoch を借りた Worker か、書込を予約した取引のどちらかを表す。
epoch 1〜5 で索引を `absent → delete_only → write_only → reorg → public` と進め、その後は次の 3 通りに分かれる。

- `rename`：T を U に改名し、次の epoch で新しい T を作る。
- `recreate`：同名の表の DROP と CREATE を 1 つの epoch で公開する。旧表と新表が F1 の窓の中で隣り合う。
- `index`：索引を `public → write_only → delete_only → absent` と外す。

DML は Q2 により確定時に原子的とみなし、書込集合を作った epoch の版に従って索引を更新する。

`f1WindowSafe` は最新の epoch と、全スロットが持つ epoch の差が 1 以内であることを検査する。
`publicIndexExact` は最新版か、まだ有効な 1 つ前の版で `public` の索引を、確定済みの行と過不足なく照合する。
`noCrossTableCorruption` は、現在の名前から引ける表の行が全てその世代の表に向けて書かれたことを、`tableId` とは別の印で確かめる。
`noPublicWithConcurrentDml` は、両方の行をスナップショットに含む backfill と、その後の行の更新・削除、改名、
同名の表の再作成を 1 回の実行で確認する。

実装は次の条件を満たす必要がある。どれを外しても `publicIndexExact` の反例が出ることを、モデルを一時的に変えて確かめた。

- **epoch の保持者には、Worker の借用だけでなく未決定の intent も数える。** Worker が消えても取引は後から確定できる。
- **backfill の時刻 S は、`delete_only` の保持者が全て消えた後に取る。** 残っていれば、S の後に行だけを追加できる。
  ここでは `reorg` の公開を、保持者が消えたことの確認に使う。
- **索引エントリの削除は、エントリがまだ無くても墓標を残す。** backfill の適用前に行が消えた場合、
  索引キーの不在だけを見る検査では、消えた行のエントリを書き戻してしまう。
- **S より新しい墓標は、backfill の再送が止まるまで GC しない。** S を読取 pin と同様に `lowWater` の下限とする。

失効した epoch の予約・索引読取・backfill の再送は、RegionDO が epoch を見て拒否すると仮定する。次の 3 点は検査していない。

- **DDL を含む直列化。** F1 の窓が保証するのは行と索引の一致だけである。`recreateTest` では、新しい T の公開後に
  旧版の Worker の INSERT が旧表へ確定し、新しい版からは見えない。改名・DROP・CREATE で応答済みの書込を
  失わないためには、Q7 の DDL のように旧 epoch の予約を止め、既存の intent を解決してから公開する必要がある。
- **UNIQUE 索引の構築。** 既存の行と新しい行の重複は、backfill が同じ `u/` キーに別の pk を見つけて初めて分かる。
  墓標と同じ時刻順の適用では新しい版に負けて重複を見落とすので、構築を失敗させる手順を別に検証する。
- **旧表と外した索引の物理削除。** 索引を外す側の `delete_only` を省いても上の条件は破れない。
  この段階が要るのは残ったエントリを回収するためで、その手順は扱っていない。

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

### Q7 — I2・I3・I4、取引と保守操作の組合せ

P に x,z、Q に y を置き、P を L(x) と R(z) に分ける。取引 1 は y を読み x,y を書く。
取引 2 は x を読み y を書く。両取引が Q に書くため C の順序を決定順で表せる。
Q2 の検証区間を読んだ版集合の一致、Q3 の水和と追従を凍結時の最終像のコピーに縮約する。
DDL は 1 回だけ新規 prepare を止め、既存の intent が解決してから所有者とカタログの epoch を進める。
予約中の Split と DDL は相互に排除する。F1 の各段階は Q4 で扱う。

`compositeSafe` は次の 5 条件を同時に検査する。

| 条件 | 照合対象 |
|---|---|
| `serializable` | 各読取と、それより先に確定した書込の集合 |
| `atomicOutcome` | 各確定書込の実在、または未適用 intent を解決する元の所有者の存在 |
| `noDuplicateRowOwnership` | 古い経路を含め、各キーの行を返すノードがちょうど 1 つ |
| `schemaMonotonic` | 所有者とカタログの epoch、取引の開始時と決定時の epoch |
| `postCommitVisible` | 経路を引き直し、現所有者の時計で読める最新の確定順 |

`noJourney` は取引 1 の ACK 喪失、TxDO と RegionDO の再起動、Split、DDL、子を使う取引 2 の成功を同じ実行で確認する。
重複 finalize は適用済みの結果を再確認できると仮定する。退役した親のデータを削除する実装では、
応答喪失時にその結果をどう再確認するかを別途検証する必要がある。

## 故障スイッチと反例

| モジュール | 破れる条件 | 意図的な変更 |
|---|---|---|
| `q1_red_flush_by_c` | `walComplete` | `c` の上限を使い、遅れた小さい `c` を除外 |
| `q1_red_gc_early` | `snapshotExact` | 古い読取を残して undo 世代を削除 |
| `q1_red_ignore_tombstone` | `snapshotExact` | 最新版を選ぶ前に削除を除外 |
| `q2_red_no_read_intent` | `serializable` | 共有予約を省略 |
| `q2_red_async_finalize` | `postCommitVisible` | 全参加者の適用前に OK を返す（#77） |
| `q2_red_no_hlc_ceiling` | `serializable` | 再起動で時計が巻き戻る |
| `q2_red_gc_before_ack` | `atomicOutcome` | 片側の ACK だけで決定を削除 |
| `q2_red_no_empty_check` | `serializable` | 空範囲への挿入を検査しない |
| `q2_red_read_through_intent` | `serializable` | 読取時に未解決の書込を無視 |
| `q3_red_parent_self_unfence` | `singleOwner` | 親がタイムアウトだけで再開（CE-1） |
| `q3_red_drain_skips_read_intent` | `zeroLiveStateMoved` | 共有予約を残して凍結（CE-2） |
| `q3_red_no_clock_inherit` | `historyAndClockPreserved` | H を子の時計に反映しない（CE-5） |
| `q3_red_no_history_sst` | `historyAndClockPreserved` | 最新版だけを水和 |
| `q3_red_duplicate_split` | `singleOwner` | 同じ親・epoch に 2 つの splitId を発行（CE-8） |
| `q4_red_skip_delete_only` | `publicIndexExact` | `absent` から `write_only` に直接進み、旧版の DELETE が索引を残す |
| `q4_red_two_step_epoch_drift` | `f1WindowSafe`、`publicIndexExact` | 旧 epoch の保持者を待たずに次の版を公開 |
| `q4_red_backfill_clobbers_delete` | `publicIndexExact` | S より新しい墓標を無視して書き戻す |
| `q4_red_reuse_table_id` | `noCrossTableCorruption` | 再作成で `tableId` を再利用し、旧版の書込が新しい表に入る |
| `q5_red_no_unique_read_check` | `uniqueEnforced` | `u/` の読取を記録も検証もしない |
| `q5_red_null_collides` | `lookupMatchesScan` | NULL の `u/` キーに pk を付けない |
| `q5_red_forgot_old_index_delete` | `lookupMatchesScan` | UPDATE が古い `g/`・`u/` を消さない |
| `q5_red_non_atomic_commit` | `indexConsistent` | Region 1 が決定を待たずに `d/` を確定 |
| `q7_red_cutover_with_intent` | `atomicOutcome` | 未解決のまま切替。別途 `noLostHalf` で Q だけに書かれた状態も確認（#85） |
| `q7_red_ddl_ignores_split` | `schemaMonotonic` | 予約中に DDL を公開し古い epoch の子が稼働（CE-7） |
| `q7_red_stale_route_double_read` | `noDuplicateRowOwnership` | 親と子が同時に行を返す（#83） |
