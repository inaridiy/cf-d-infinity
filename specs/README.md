# D∞ v2 Formal Models (Quint + TLC)

v2 (`TiKV-DO + TiFlash-R2`) の中核分散プロトコルを、実装に先立って形式検証する (AGENTS.md 規則 3)。
v1 の 54 本のパッチ型モデルを廃止し、直交する 6 モデル＋複合モデル 1 本（および分析 MPP モデル 1 本）に整理する。

| モデル | 対象 | 状態 |
|---|---|---|
| `q1_mvcc_storage_gc.qnt` | `latest` + `undo_<gen>` + `wal_<gen>(seq, c, batch)` の MVCC 可視性、逆順 `c` 適用下の `seq` フラッシュ、`DROP TABLE` 世代 GC | Phase 0 着手中 |
| `q2_txdo_2pc_serializable.qnt` | 1PC ＋ 固定 `TxDO` 2PC ＋ 短命永続 `Read-Intent` ＋ `Sync Finalize` ＋ HLC 再起動復旧 | Phase 0 着手中 |
| `q3_split_lr_cutover.qnt` | `P → L, R` R2 事前水和 ＋ `seq` 追従 ＋ Drain ＋ `MetaDO` 2相 `SPLIT_COMMIT / SPLIT_ABORT` | Phase 0 着手中 |
| `q4_f1_online_ddl.qnt` | 不変 ID カタログ ＋ F1 式 4 段階オンライン DDL | Phase 2 予定 |
| `q5_unique_secondary_kv.qnt` | 統一キー空間 (`d/`・`g/`・`u/`) におけるセカンダリ／クロス Region `UNIQUE` 索引 | Phase 2 予定 |
| `q6_r2_snapshot_mpp.qnt` | R2 `.sst` + `.wal` + 未フラッシュ `seq` 末尾の共通スナップショットと GC 非干渉 | Phase 3 予定 |
| `q7_composite_system.qnt` | **複合モデル**：`TxDO 2PC × Read/Write Intent × P→L,R Split × DDL Epoch × DO 再起動` の同時検証 | Phase 0 着手中 |
| `q8_mpp_exchange.qnt` | MPP の at-least-once 再実行冪等性と結果公開 | Phase 3 予定 |

## 実行方法

```sh
cd specs && ./check.sh
```
