// I1 × I2 × I3 (DINF-R3a): Multi-part WAL (`wal_${g}(seq, part)`)・`commit()` 時限定事前ステージング
// (`staged_writes`)・`latest.seq <= flushedSeq` による定数メモリ墓標回収。
//
// - 1 コミットの書込バッチを自己完結した複数パート `(seq, part)` に分けて同一トランザクション内で永続化し、
//   R2 アップロードと Split 子リプレイでは論理 `seq` 単位で全パートを欠損なく統合する。
// - 大規模コミットは `commit()` 開始後に `staged_writes` へ事前送出し、1PC は `ended_txns` を先に検査して
//   応答喪失再送の冪等性を保つ。2PC は `prepared` 登録中は `staged_writes` を TTL 回収から守り、
//   `finalize2pc` で直接消費して SQLite 二重書込を避ける。
// - Split の Drain は未 `prepare` の `staged_writes` を待たず、以後の新規ステージ・予約を拒否する。
module multipartWal {
  const fault: str

  type Op = { key: str, c: int, value: int, deleted: bool }
  type Latest = { key: str, c: int, value: int, deleted: bool, seq: int, born: int }
  type Undo = { gen: int, key: str, c: int, value: int, deleted: bool, until: int }
  type WalPart = { seq: int, part: int, gen: int, c: int, ops: Set[Op], txId: str }
  type R2Entry = { seq: int, c: int, ops: Set[Op] }
  type HistEntry = { seq: int, c: int, ops: Set[Op], txId: str }
  type StagedChunk = { txId: str, chunk: int, ops: Set[Op] }
  type Ended = { txId: str, decision: str, c: int }

  pure val rowKeys = Set("a", "b", "c")
  pure val txIds = Set("t1", "t2", "t3", "orphan")
  pure def putOp(k: str, t: int): Op = { key: k, c: t, value: 10 + t, deleted: false }
  pure def delOp(k: str, t: int): Op = { key: k, c: t, value: 0, deleted: true }
  pure def larger(x: int, y: int): int = if (x > y) x else y

  // t1: 1PC 2チャンク書込 (a@1, c@1)
  // t2: 2PC 2チャンク書込 (a@3 削除墓標, b@3) -> gen 1 破棄で lowWater=3 を引き上げる
  // t3: 1PC インライン 1 チャンク書込 (c@2 削除墓標: t2 より低い commitTs だが後着 seq=3 で未フラッシュ)
  // orphan: 1 チャンクだけステージして放置される未 prepare 取引 (Split Drain は待たない)
  pure def expectedChunks(id: str): Set[int] =
    if (id == "t1" or id == "t2") Set(0, 1)
    else if (id == "t3") Set(0)
    else Set(0, 1)

  pure def chunkOps(id: str, ch: int): Set[Op] =
    if (id == "t1" and ch == 0) Set(putOp("a", 1))
    else if (id == "t1" and ch == 1) Set(putOp("c", 1))
    else if (id == "t2" and ch == 0) Set(delOp("a", 3))
    else if (id == "t2" and ch == 1) Set(putOp("b", 3))
    else if (id == "t3" and ch == 0) Set(delOp("c", 2))
    else if (id == "orphan" and ch == 0) Set(putOp("b", 4))
    else Set()

  pure def expectedOps(id: str): Set[Op] =
    expectedChunks(id).map(ch => chunkOps(id, ch)).flatten()

  pure def txCommitTs(id: str): int =
    if (id == "t1") 1 else if (id == "t2") 3 else if (id == "t3") 2 else 4

  // 世代境界: seq 1..2 が gen 1、seq 3 以降が gen 2。同一 seq の全 part は常に同一 gen に入る。
  pure def genOf(s: int): int = if (s <= 2) 1 else 2

  var history: Set[HistEntry]
  var db: {
    mode: str,
    seq: int,
    flushedSeq: int,
    lowWater: int,
    dropped: int,
    latest: Set[Latest],
    undo: Set[Undo],
    wal: Set[WalPart],
    staged: Set[StagedChunk],
    prepared: Set[str],
    ended: Set[Ended],
  }
  var r2: Set[R2Entry]
  var child: { seq: int, rows: Set[Op] }
  var retriedAfterDelete: bool
  var sweptTombstones: Set[{ key: str, seq: int }]

  action init = all {
    history' = Set(),
    db' = {
      mode: "active",
      seq: 0,
      flushedSeq: 0,
      lowWater: 0,
      dropped: 0,
      latest: Set(),
      undo: Set(),
      wal: Set(),
      staged: Set(),
      prepared: Set(),
      ended: Set(),
    },
    r2' = Set(),
    child' = { seq: 0, rows: Set() },
    retriedAfterDelete' = false,
    sweptTombstones' = Set(),
  }

  def isEnded(id: str): bool = db.ended.exists(e => e.txId == id)
  val committedIds: Set[str] = history.map(h => h.txId)
  def stagedChunksOf(id: str): Set[StagedChunk] = db.staged.filter(s => s.txId == id)
  def stagedIdxOf(id: str): Set[int] = stagedChunksOf(id).map(s => s.chunk)

  // 1. commit() 内の事前ステージング (active 時のみ受理、draining/frozen は拒否)。
  action stageChunk(id: str, ch: int): bool = all {
    db.mode == "active",
    expectedChunks(id).contains(ch),
    not(isEnded(id)),
    not(db.prepared.contains(id)),
    not(stagedIdxOf(id).contains(ch)),
    // 単調な時刻順 (t1 -> t2 -> t3) のため、先行の同一キー更新が未適用なら t2/t3 は待たせる。
    id != "t2" or committedIds.contains("t1"),
    id != "t3" or committedIds.contains("t2"),
    db' = { ...db, staged: db.staged.union(Set({ txId: id, chunk: ch, ops: chunkOps(id, ch) })) },
    history' = history, r2' = r2, child' = child,
    retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
  }

  // 2. staged_writes の TTL GC: prepared で保護中のチャンクは消してはならない。
  action expireStaged(id: str, ch: int): bool = {
    val target = db.staged.filter(s => s.txId == id and s.chunk == ch)
    all {
      target != Set(),
      not(db.prepared.contains(id)) or fault == "gcPreparedStaged",
      db' = { ...db, staged: db.staged.exclude(target) },
      history' = history, r2' = r2, child' = child,
      retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
    }
  }

  // 内部共通: 集まったパート集合を 1 論理 seq の multi-part WAL + latest(seq 付) + undo へ原子適用。
  def applyParts(id: str, chunks: Set[StagedChunk], removePrep: bool): {
    nextDb: {
      mode: str, seq: int, flushedSeq: int, lowWater: int, dropped: int,
      latest: Set[Latest], undo: Set[Undo], wal: Set[WalPart],
      staged: Set[StagedChunk], prepared: Set[str], ended: Set[Ended],
    },
    histEntry: HistEntry,
  } = {
    val n = db.seq + 1
    val g = genOf(n)
    val c = txCommitTs(id)
    val ops = chunks.map(ch => ch.ops).flatten()
    val replaced = db.latest.filter(l => ops.exists(w => w.key == l.key))
    def bornOf(k) = replaced.filter(l => l.key == k).fold(c, (h, l) => l.born)
    val newLatest = db.latest.exclude(replaced).union(
      ops.map(w => { key: w.key, c: w.c, value: w.value, deleted: w.deleted, seq: n, born: bornOf(w.key) })
    )
    val newUndo = db.undo.union(
      replaced.map(l => { gen: g, key: l.key, c: l.c, value: l.value, deleted: l.deleted, until: c })
    )
    val newParts = chunks.map(ch => {
      seq: n, part: ch.chunk, gen: g, c: c, ops: ch.ops, txId: if (ch.chunk == 0) id else ""
    })
    val nextDb = {
      ...db,
      seq: n,
      latest: newLatest,
      undo: newUndo,
      wal: db.wal.union(newParts),
      staged: db.staged.exclude(stagedChunksOf(id)),
      prepared: if (removePrep) db.prepared.exclude(Set(id)) else db.prepared,
      ended: db.ended.union(Set({ txId: id, decision: "commit", c: c })),
    }
    { nextDb: nextDb, histEntry: { seq: n, c: c, ops: ops, txId: id } }
  }

  // 3. 1PC 確定 (t1: 事前ステージ済み 2 チャンク、t3: インライン 1 チャンク)。
  action commit1pc(id: str): bool = all {
    id == "t1" or id == "t3",
    if (isEnded(id)) all {
      // 応答喪失再送: staged_writes 削除後や draining/frozen 中でも ended_txns で冪等に返す。
      db.ended.exists(e => e.txId == id and e.decision == "commit"),
      stagedChunksOf(id) == Set(),
      retriedAfterDelete' = true,
      db' = db, history' = history, r2' = r2, child' = child, sweptTombstones' = sweptTombstones,
    } else {
      val chunks =
        if (id == "t3") Set({ txId: "t3", chunk: 0, ops: chunkOps("t3", 0) })
        else stagedChunksOf(id)
      val allPresent =
        if (id == "t3") true
        else stagedIdxOf(id) == expectedChunks(id)
      val res = applyParts(id, chunks, false)
      all {
        db.mode == "active",
        id != "t3" or committedIds.contains("t2"),
        allPresent or (fault == "missingStagedChunk" and chunks != Set()),
        db' = res.nextDb,
        history' = history.union(Set(res.histEntry)),
        r2' = r2, child' = child,
        retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
      }
    }
  }

  // 4. 2PC prepare (t2): staged_writes をコピーせず prepared で保護。
  action prepare2pc(id: str): bool = all {
    id == "t2",
    db.mode == "active",
    not(isEnded(id)),
    not(db.prepared.contains(id)),
    stagedIdxOf(id) == expectedChunks(id) or (fault == "missingStagedChunk" and stagedChunksOf(id) != Set()),
    db' = { ...db, prepared: db.prepared.union(Set(id)) },
    history' = history, r2' = r2, child' = child,
    retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
  }

  // 5. 2PC finalize (commit / abort): staged_writes を直接消費して削除。
  action finalize2pc(id: str, commit: bool): bool = all {
    id == "t2",
    not(isEnded(id)),
    db.prepared.contains(id),
    db.mode != "frozen",
    if (commit) {
      val chunks = stagedChunksOf(id)
      val res = applyParts(id, chunks, true)
      all {
        db' = res.nextDb,
        history' = history.union(Set(res.histEntry)),
        r2' = r2, child' = child,
        retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
      }
    } else all {
      db' = {
        ...db,
        staged: db.staged.exclude(stagedChunksOf(id)),
        prepared: db.prepared.exclude(Set(id)),
        ended: db.ended.union(Set({ txId: id, decision: "abort", c: 0 })),
      },
      history' = history, r2' = r2, child' = child,
      retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
    }
  }

  // 6. R2 フラッシュ: 1 論理 seq の全 part を束ねて 1 エントリとして R2 に置く。
  action flushNextSeq: bool = {
    val nextSeq = db.flushedSeq + 1
    val parts = db.wal.filter(p => p.seq == nextSeq and (fault != "partialWalPartFlush" or p.part == 0))
    val c = parts.fold(0, (h, p) => larger(h, p.c))
    val ops = parts.map(p => p.ops).flatten()
    all {
      nextSeq <= db.seq,
      parts != Set(),
      r2' = r2.union(Set({ seq: nextSeq, c: c, ops: ops })),
      db' = { ...db, flushedSeq: nextSeq },
      history' = history, child' = child,
      retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
    }
  }

  // 7. 世代 GC (gen 1 の全 seq が flushedSeq 以下になった後)。
  action dropGen1: bool = {
    val expired = db.undo.filter(u => u.gen == 1)
    val floor = expired.fold(db.lowWater, (h, u) => larger(h, u.until))
    all {
      db.dropped == 0,
      db.seq >= 2,
      db.flushedSeq >= 2,
      db' = {
        ...db,
        dropped: 1,
        lowWater: floor,
        undo: db.undo.exclude(expired),
        wal: db.wal.filter(p => p.gen > 1),
      },
      history' = history, r2' = r2, child' = child,
      retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
    }
  }

  // 8. O(1) メモリ墓標回収: latest.seq <= flushedSeq で未フラッシュ保護 (WAL 読取ゼロ)。
  action gcTombstone(k: str): bool = {
    val dead = db.latest.filter(l =>
      l.key == k and l.deleted and l.c <= db.lowWater and
      (l.seq <= db.flushedSeq or fault == "gcUnflushedTombstone"))
    all {
      dead != Set(),
      db' = { ...db, latest: db.latest.exclude(dead) },
      sweptTombstones' = sweptTombstones.union(dead.map(l => { key: l.key, seq: l.seq })),
      history' = history, r2' = r2, child' = child, retriedAfterDelete' = retriedAfterDelete,
    }
  }

  // 9. Split Drain & Freeze: 未 prepare の staged_writes は待たず、prepared のみ空を待つ。
  action beginDrain: bool = all {
    db.mode == "active",
    db.seq >= 1,
    db' = { ...db, mode: "draining" },
    history' = history, r2' = r2, child' = child,
    retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
  }
  action freeze: bool = all {
    db.mode == "draining",
    db.prepared == Set(),
    // 凍結時に未 prepare の staged_writes は破棄されてよい (確定不能)。
    db' = { ...db, mode: "frozen", staged: Set() },
    history' = history, r2' = r2, child' = child,
    retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
  }

  // 10. Split 子リプレイ: R2 WAL を seq 順に 1 件ずつ取り込む。
  action childReplay: bool = {
    val nextSeq = child.seq + 1
    val entries = r2.filter(e => e.seq == nextSeq)
    all {
      entries != Set(),
      child' = { seq: nextSeq, rows: child.rows.union(entries.map(e => e.ops).flatten()) },
      db' = db, history' = history, r2' = r2,
      retriedAfterDelete' = retriedAfterDelete, sweptTombstones' = sweptTombstones,
    }
  }

  action step = any {
    flushNextSeq, dropGen1, beginDrain, freeze, childReplay,
    nondet id = txIds.oneOf()
    any {
      commit1pc(id), prepare2pc(id),
      finalize2pc(id, true), finalize2pc(id, false),
      nondet ch = Set(0, 1).oneOf()
      any { stageChunk(id, ch), expireStaged(id, ch) },
    },
    nondet k = rowKeys.oneOf()
    gcTombstone(k),
  }

  // ---- 不変条件 ----

  // 1. 確定した全取引は期待される全チャンク分の Op を欠損なく適用している。
  val atomicMultiPartApply = history.forall(h => h.ops == expectedOps(h.txId))

  // 2. R2 の全 seq は history と Op 集合が完全一致し、未破棄世代の WAL パート和集合も history と一致する。
  val walPartsComplete = and {
    r2.forall(e => history.exists(h => h.seq == e.seq and h.ops == e.ops)),
    history.forall(h =>
      val parts = db.wal.filter(p => p.seq == h.seq)
      parts == Set() or and {
        parts.map(p => p.gen).size() == 1,
        parts.map(p => p.ops).flatten() == h.ops,
      }
    ),
  }

  // 3. 読取スナップショット整合性 (RegionDO latest+undo ＆ Split 子リプレイ)。
  pure def newest(candidates: Set[Op], t: int): Set[Op] = {
    val seen = candidates.filter(v => v.c <= t)
    seen.filter(v => v.c == seen.fold(-1, (h, w) => larger(h, w.c)) and not(v.deleted))
  }
  def readAt(k: str, t: int): Set[Op] =
    db.latest.filter(l => l.key == k and t >= l.born).map(l =>
      newest(
        db.undo.filter(u => u.key == k).map(u => { key: u.key, c: u.c, value: u.value, deleted: u.deleted })
          .union(Set({ key: l.key, c: l.c, value: l.value, deleted: l.deleted })),
        t,
      )
    ).flatten()

  val allCommittedOps = history.map(h => h.ops).flatten()
  def expectedAt(k: str, t: int): Set[Op] = newest(allCommittedOps.filter(v => v.key == k), t)

  val snapshotAndChildExact = and {
    rowKeys.forall(k => db.lowWater.to(3).forall(t => readAt(k, t) == expectedAt(k, t))),
    child.seq != db.seq or rowKeys.forall(k =>
      0.to(3).forall(t => newest(child.rows.filter(v => v.key == k), t) == expectedAt(k, t))),
  }

  // 4. R2 に届く前に墓標が回収されていないこと。
  val tombstoneFlushedBeforeGc = sweptTombstones.forall(s => r2.exists(e => e.seq == s.seq))

  // 5. 応答喪失再送でも二重適用しないこと。
  val appliedOnce = history.size() == committedIds.size()

  val safe = and {
    atomicMultiPartApply,
    walPartsComplete,
    snapshotAndChildExact,
    tombstoneFlushedBeforeGc,
    appliedOnce,
  }

  // ---- 到達可能性 (witness) ----
  val noFullJourney = not(and {
    db.mode == "frozen",
    child.seq == 3,
    committedIds == Set("t1", "t2", "t3"),
    sweptTombstones != Set(),
  })
  val noIdempotentRetry = not(retriedAfterDelete and db.mode == "frozen")
}

module q11_multipart_wal {
  import multipartWal(fault = "none").*

  run fullFlowTest = init
    .then(stageChunk("t1", 0)).then(stageChunk("t1", 1)).then(commit1pc("t1"))
    .then(commit1pc("t1")) // staged 削除後の冪等再送
    .then(stageChunk("t2", 0)).then(stageChunk("t2", 1)).then(prepare2pc("t2"))
    .then(stageChunk("orphan", 0)) // 未 prepare の放置チャンク
    .then(beginDrain)
    .then(finalize2pc("t2", true))
    .then(freeze) // orphan staged チャンクがあっても凍結可能
    .then(flushNextSeq).then(flushNextSeq)
    .then(dropGen1).then(gcTombstone("a"))
    .then(childReplay).then(childReplay)
    .expect(safe and retriedAfterDelete and sweptTombstones != Set() and child.seq == 2)
}

module q11_red_partial_wal_part_flush { import multipartWal(fault = "partialWalPartFlush").* }
module q11_red_commit_missing_staged_chunk { import multipartWal(fault = "missingStagedChunk").* }
module q11_red_gc_prepared_staged_chunk { import multipartWal(fault = "gcPreparedStaged").* }
module q11_red_gc_unflushed_tombstone { import multipartWal(fault = "gcUnflushedTombstone").* }

// ===========================================================================
// Part 2 (DINF-R3b + Bundle A): 同一 slot16 共置 TOAST (`DATA_KIND_OVERFLOW = 0xffff_ffff`) と
// `MvccStore` の `K_main ⊔ K_overflow` 物理 B-tree 分離・区間表選択・Tier-2 狭域水和・GC。
//
// - 本体行は `latest`/`undo`、オーバーフローチャンクは `overflow_latest`/`overflow_undo` へ分離格納する。
// - 各 `blobId` は 1 対 1 不変所有とし、メタ列のみ UPDATE ではチャンクを読書きせずポインタを維持する。
// - `INSERT ... SELECT` や `slot16` 変更を伴う PK UPDATE では必ず新規 `blobId` を発番し旧チャンクを削除する。
// - `DROP TABLE` は `latest` と `overflow_latest` の両方を掃除する。
// - 敵対的な mid-`slot16` 分割 (kind=1 / overflow 先頭 / チャンク途中) でも:
//   (1) 区間全体が単一 slot16 の overflow に収まるときのみ `overflow_latest` を選ぶ (`isPureOverflowSpan`)。
//   (2) Tier-2 の狭域 PK 走査は本体区間ではなくポインタが指すチャンクキーで水和する。
//   (3) クロス Region フォールバックと lowWater GC の下で全スナップショット読取が一致する。
// ===========================================================================
module toastOverflow {
  const fault: str

  type MainVer = { pk: str, slot: int, c: int, meta: int, ptr: str, deleted: bool }
  type ChunkVer = { slot: int, blobId: str, chunk: int, c: int, data: str, deleted: bool }
  type RefVer = { pk: str, c: int, meta: int, body: str, deleted: bool }

  pure val allPks = Set("p1", "p2", "p3")
  pure def slotOf(pk: str): int = if (pk == "p3") 1 else 0
  pure def larger(x: int, y: int): int = if (x > y) x else y

  // チャンク 0 とチャンク 1 で異なるペイロードを持ち、順序入れ替え・欠損を検出する。
  pure def chunkData(body: str, ch: int): str =
    if (body == "v1") (if (ch == 0) "v1a" else "v1b")
    else (if (ch == 0) "v2a" else "v2b")

  pure def assembleBody(c0: str, c1: str): str =
    if (c0 == "v1a" and c1 == "v1b") "v1"
    else if (c0 == "v2a" and c1 == "v2b") "v2"
    else "CORRUPT"

  // 統一キー空間の数値モデル:
  //   slot 0: main p1=10, p2=11, local kind=1=15, overflow [20, 30) (ch0=20, ch1=25)
  //   slot 1: main p3=30, overflow [40, 50) (ch0=40, ch1=45)
  pure def mainKeyOf(pk: str): int = if (pk == "p1") 10 else if (pk == "p2") 11 else 30
  pure def chunkKeyOf(sl: int, ch: int): int = if (sl == 0) (if (ch == 0) 20 else 25) else (if (ch == 0) 40 else 45)
  pure def isOvKey(k: int): bool = (k >= 20 and k < 30) or (k >= 40 and k < 50)
  pure def ovSlotEnd(k: int): int = if (k >= 20 and k < 30) 30 else 50
  pure def isPureOverflowSpan(s: int, e: int): bool = isOvKey(s) and e <= ovSlotEnd(s)
  pure def cutKeyOf(cut: str): int =
    if (cut == "midSlot0Kind1") 15
    else if (cut == "midSlot0OvStart") 20
    else if (cut == "midSlot0OvChunk1") 25
    else 50

  var ts: int
  var lowWater: int
  var mainVers: Set[MainVer]
  var overflowVers: Set[ChunkVer]
  var refHist: Set[RefVer]
  var splitCut: str
  var dropped: bool
  var doneOps: Set[str]
  var metaUpdatedWithoutTouch: bool
  var readOldAfterUpdate: bool

  action init = all {
    ts' = 0,
    lowWater' = 1,
    mainVers' = Set(),
    overflowVers' = Set(),
    refHist' = Set(),
    splitCut' = "none",
    dropped' = false,
    doneOps' = Set(),
    metaUpdatedWithoutTouch' = false,
    readOldAfterUpdate' = false,
  }

  // 時刻 t で見える本体行版 (存在しないか削除済みなら空集合)
  def visibleMainAt(pk: str, t: int): Set[MainVer] = {
    val seen = mainVers.filter(m => m.pk == pk and m.c <= t)
    val maxC = seen.fold(-1, (h, m) => larger(h, m.c))
    seen.filter(m => m.c == maxC and not(m.deleted))
  }
  def visibleChunkAt(sl: int, bid: str, ch: int, t: int): Set[ChunkVer] = {
    val seen = overflowVers.filter(o => o.slot == sl and o.blobId == bid and o.chunk == ch and o.c <= t)
    val maxC = seen.fold(-1, (h, o) => larger(h, o.c))
    seen.filter(o => o.c == maxC and not(o.deleted))
  }
  def visibleRefAt(pk: str, t: int): Set[RefVer] = {
    val seen = refHist.filter(r => r.pk == pk and r.c <= t)
    val maxC = seen.fold(-1, (h, r) => larger(h, r.c))
    seen.filter(r => r.c == maxC and not(r.deleted))
  }

  val liveMainRows: Set[MainVer] = allPks.map(pk => visibleMainAt(pk, ts)).flatten()
  def liveOverflowAt(t: int): Set[ChunkVer] = {
    val chunkKeys = overflowVers.map(o => { slot: o.slot, blobId: o.blobId, chunk: o.chunk })
    chunkKeys.map(k => visibleChunkAt(k.slot, k.blobId, k.chunk, t)).flatten()
  }

  pure def makeChunks(sl: int, bid: str, c: int, body: str): Set[ChunkVer] =
    Set(0, 1).map(ch => { slot: sl, blobId: bid, chunk: ch, c: c, data: chunkData(body, ch), deleted: false })

  pure def delChunks(sl: int, bid: str, c: int): Set[ChunkVer] =
    Set(0, 1).map(ch => { slot: sl, blobId: bid, chunk: ch, c: c, data: "", deleted: true })

  // 1. 大行の初回 INSERT (p1, slot 0, blobId "b1")
  action insertP1: bool = {
    val nextTs = ts + 1
    all {
      not(dropped),
      not(doneOps.contains("ins1")),
      ts' = nextTs,
      lowWater' = lowWater,
      mainVers' = mainVers.union(Set({ pk: "p1", slot: 0, c: nextTs, meta: 1, ptr: "b1", deleted: false })),
      overflowVers' = overflowVers.union(makeChunks(0, "b1", nextTs, "v1")),
      refHist' = refHist.union(Set({ pk: "p1", c: nextTs, meta: 1, body: "v1", deleted: false })),
      doneOps' = doneOps.union(Set("ins1")),
      splitCut' = splitCut, dropped' = dropped,
      metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch, readOldAfterUpdate' = readOldAfterUpdate,
    }
  }

  // 2. 非水和メタ列のみ UPDATE: p1 の meta を更新し、既存 ptr を維持してチャンクには一切触れない。
  action updateMetaP1: bool = {
    val cur = visibleMainAt("p1", ts)
    val refCur = visibleRefAt("p1", ts)
    val nextTs = ts + 1
    all {
      not(dropped),
      not(doneOps.contains("updMeta")),
      cur != Set(),
      refCur != Set(),
      ts' = nextTs,
      lowWater' = lowWater,
      mainVers' = mainVers.union(cur.map(m => { ...m, c: nextTs, meta: 2 })),
      overflowVers' = overflowVers, // チャンク書込・削除ゼロ
      refHist' = refHist.union(refCur.map(r => { ...r, c: nextTs, meta: 2 })),
      doneOps' = doneOps.union(Set("updMeta")),
      metaUpdatedWithoutTouch' = true,
      splitCut' = splitCut, dropped' = dropped, readOldAfterUpdate' = readOldAfterUpdate,
    }
  }

  // 3. 本体列の置換 UPDATE: 旧 blobId を削除し新 blobId "b2" を発番。
  action updateBodyP1: bool = {
    val cur = visibleMainAt("p1", ts)
    val refCur = visibleRefAt("p1", ts)
    val nextTs = ts + 1
    val dels = if (fault == "leakOnDelete") Set() else cur.map(m => delChunks(m.slot, m.ptr, nextTs)).flatten()
    all {
      not(dropped),
      not(doneOps.contains("updBody")),
      cur != Set(),
      refCur != Set(),
      ts' = nextTs,
      lowWater' = lowWater,
      mainVers' = mainVers.union(cur.map(m => { ...m, c: nextTs, ptr: "b2" })),
      overflowVers' = overflowVers.union(dels).union(makeChunks(0, "b2", nextTs, "v2")),
      refHist' = refHist.union(refCur.map(r => { ...r, c: nextTs, body: "v2" })),
      doneOps' = doneOps.union(Set("updBody")),
      splitCut' = splitCut, dropped' = dropped,
      metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch, readOldAfterUpdate' = readOldAfterUpdate,
    }
  }

  // 4. INSERT ... SELECT による大行コピー (p1 -> p2): 新規 blobId "b3" を必ず発番。
  action copyP1ToP2: bool = {
    val cur = visibleMainAt("p1", ts)
    val refCur = visibleRefAt("p1", ts)
    val nextTs = ts + 1
    all {
      not(dropped),
      not(doneOps.contains("copy")),
      cur != Set(),
      refCur != Set(),
      ts' = nextTs,
      lowWater' = lowWater,
      if (fault == "sharedBlobId") all {
        mainVers' = mainVers.union(cur.map(m => { pk: "p2", slot: 0, c: nextTs, meta: m.meta, ptr: m.ptr, deleted: false })),
        overflowVers' = overflowVers,
      } else all {
        mainVers' = mainVers.union(cur.map(m => { pk: "p2", slot: 0, c: nextTs, meta: m.meta, ptr: "b3", deleted: false })),
        overflowVers' = overflowVers.union(refCur.map(r => makeChunks(0, "b3", nextTs, r.body)).flatten()),
      },
      refHist' = refHist.union(refCur.map(r => { pk: "p2", c: nextTs, meta: r.meta, body: r.body, deleted: false })),
      doneOps' = doneOps.union(Set("copy")),
      splitCut' = splitCut, dropped' = dropped,
      metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch, readOldAfterUpdate' = readOldAfterUpdate,
    }
  }

  // 5. p1 の DELETE: 本体と所有チャンクを原子的に削除。
  action deleteP1: bool = {
    val cur = visibleMainAt("p1", ts)
    val nextTs = ts + 1
    val dels = if (fault == "leakOnDelete") Set() else cur.map(m => delChunks(m.slot, m.ptr, nextTs)).flatten()
    all {
      not(dropped),
      not(doneOps.contains("del1")),
      cur != Set(),
      ts' = nextTs,
      lowWater' = lowWater,
      mainVers' = mainVers.union(Set({ pk: "p1", slot: 0, c: nextTs, meta: 0, ptr: "", deleted: true })),
      overflowVers' = overflowVers.union(dels),
      refHist' = refHist.union(Set({ pk: "p1", c: nextTs, meta: 0, body: "", deleted: true })),
      doneOps' = doneOps.union(Set("del1")),
      splitCut' = splitCut, dropped' = dropped,
      metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch, readOldAfterUpdate' = readOldAfterUpdate,
    }
  }

  // 6. slot16 移動を伴う PK UPDATE (p2 @ slot 0 -> p3 @ slot 1): チャンクを slot 1 へ新 blobId "b4" で移し旧チャンクを削除。
  action moveP2ToP3: bool = {
    val cur = visibleMainAt("p2", ts)
    val refCur = visibleRefAt("p2", ts)
    val nextTs = ts + 1
    all {
      not(dropped),
      not(doneOps.contains("move")),
      cur != Set(),
      refCur != Set(),
      ts' = nextTs,
      lowWater' = lowWater,
      if (fault == "staleSlotMove") all {
        mainVers' = mainVers
          .union(Set({ pk: "p2", slot: 0, c: nextTs, meta: 0, ptr: "", deleted: true }))
          .union(cur.map(m => { pk: "p3", slot: 1, c: nextTs, meta: m.meta, ptr: m.ptr, deleted: false })),
        overflowVers' = overflowVers,
      } else all {
        mainVers' = mainVers
          .union(Set({ pk: "p2", slot: 0, c: nextTs, meta: 0, ptr: "", deleted: true }))
          .union(cur.map(m => { pk: "p3", slot: 1, c: nextTs, meta: m.meta, ptr: "b4", deleted: false })),
        overflowVers' = overflowVers
          .union(cur.map(m => delChunks(m.slot, m.ptr, nextTs)).flatten())
          .union(refCur.map(r => makeChunks(1, "b4", nextTs, r.body)).flatten()),
      },
      refHist' = refHist
        .union(Set({ pk: "p2", c: nextTs, meta: 0, body: "", deleted: true }))
        .union(refCur.map(r => { pk: "p3", c: nextTs, meta: r.meta, body: r.body, deleted: false })),
      doneOps' = doneOps.union(Set("move")),
      splitCut' = splitCut, dropped' = dropped,
      metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch, readOldAfterUpdate' = readOldAfterUpdate,
    }
  }

  // 7. 敵対的 mid-slot16 分割: kind=1・overflow 先頭・overflow チャンク途中の 3 境界のいずれかで切る。
  action triggerMidSlotSplit(cut: str): bool = all {
    not(dropped),
    splitCut == "none",
    ts >= 1,
    splitCut' = cut,
    ts' = ts, lowWater' = lowWater, mainVers' = mainVers, overflowVers' = overflowVers, refHist' = refHist,
    dropped' = dropped, doneOps' = doneOps,
    metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch, readOldAfterUpdate' = readOldAfterUpdate,
  }

  // 8. 過去スナップショット読取の到達確認 (updBody 後に旧時刻の v1 を読む)
  action witnessHistoricalRead: bool = all {
    doneOps.contains("updBody"),
    not(readOldAfterUpdate),
    lowWater == 1,
    readOldAfterUpdate' = true,
    ts' = ts, lowWater' = lowWater, mainVers' = mainVers, overflowVers' = overflowVers, refHist' = refHist,
    splitCut' = splitCut, dropped' = dropped, doneOps' = doneOps,
    metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch,
  }

  // 9. 世代 GC (lowWater 前進と旧版オーバーフローの回収): lowWater より前に上書き/削除されたチャンクだけ捨てる。
  action gcOldOverflow: bool = {
    val nextLow = ts
    // fault == "gcEarlyOverflow" のとき、lowWater を進めないまま現在時点以前の旧チャンクを消して過去スナップショットを壊す。
    val effectiveLow = if (fault == "gcEarlyOverflow") lowWater else nextLow
    val deadChunks = overflowVers.filter(o =>
      overflowVers.exists(newer =>
        newer.slot == o.slot and newer.blobId == o.blobId and newer.chunk == o.chunk
          and newer.c > o.c and newer.c <= nextLow
      )
    )
    all {
      not(dropped),
      not(doneOps.contains("gc")),
      doneOps.contains("updBody"),
      deadChunks != Set(),
      lowWater' = effectiveLow,
      overflowVers' = overflowVers.exclude(deadChunks),
      doneOps' = doneOps.union(Set("gc")),
      ts' = ts, mainVers' = mainVers, refHist' = refHist,
      splitCut' = splitCut, dropped' = dropped,
      metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch, readOldAfterUpdate' = readOldAfterUpdate,
    }
  }

  // 10. DROP TABLE 掃除: latest と overflow_latest の両方を消す。
  action dropTableSweep: bool = {
    val nextTs = ts + 1
    val mainDels = liveMainRows.map(m => { pk: m.pk, slot: m.slot, c: nextTs, meta: 0, ptr: "", deleted: true })
    val ovDels =
      if (fault == "dropSkipsOverflow") Set()
      else liveOverflowAt(ts).map(o => { slot: o.slot, blobId: o.blobId, chunk: o.chunk, c: nextTs, data: "", deleted: true })
    val refDels = allPks.filter(pk => visibleRefAt(pk, ts) != Set())
      .map(pk => { pk: pk, c: nextTs, meta: 0, body: "", deleted: true })
    all {
      not(dropped),
      ts >= 1,
      ts' = nextTs,
      lowWater' = lowWater,
      dropped' = true,
      mainVers' = mainVers.union(mainDels),
      overflowVers' = overflowVers.union(ovDels),
      refHist' = refHist.union(refDels),
      splitCut' = splitCut, doneOps' = doneOps,
      metaUpdatedWithoutTouch' = metaUpdatedWithoutTouch, readOldAfterUpdate' = readOldAfterUpdate,
    }
  }

  action step = any {
    insertP1, updateMetaP1, updateBodyP1, copyP1ToP2, deleteP1,
    moveP2ToP3, witnessHistoricalRead, gcOldOverflow, dropTableSweep,
    nondet cut = Set("midSlot0Kind1", "midSlot0OvStart", "midSlot0OvChunk1").oneOf()
    triggerMidSlotSplit(cut),
  }

  // ---- 読取解像・区間表選択・Tier-2 狭域水和と不変条件 ----

  // Region の区間 [rStart, rEnd) に対するテーブル範囲走査 (本体行 PK 集合)。
  def regionMainScanAt(rStart: int, rEnd: int, t: int): Set[str] = {
    val readsOverflow =
      if (fault == "startKeyOnlyTableSelect") isOvKey(rStart)
      else isPureOverflowSpan(rStart, rEnd)
    if (readsOverflow) Set()
    else allPks.filter(pk =>
      mainKeyOf(pk) >= rStart and mainKeyOf(pk) < rEnd and visibleMainAt(pk, t) != Set()
    )
  }

  def fullRangeScanAt(t: int): Set[str] =
    if (splitCut == "none") regionMainScanAt(10, 50, t)
    else {
      val cut = cutKeyOf(splitCut)
      regionMainScanAt(10, cut, t).union(regionMainScanAt(cut, 50, t))
    }

  // 時刻 t に pk を読んだ結果 (meta, body)。
  // - mid-slot 分割時にフォールバックを欠くと L 側の局所読取で R 側のチャンクを取りこぼす。
  // - Tier-2 狭域 PK 走査で本体区間 [k, k+1) でチャンクを絞ると常に欠損する (narrowSpanOverflowMiss)。
  def resolveRowAt(pk: str, t: int): Set[{ meta: int, body: str }] =
    visibleMainAt(pk, t).map(m => {
      val cut = cutKeyOf(splitCut)
      val pkKey = mainKeyOf(pk)
      val c0Key = chunkKeyOf(m.slot, 0)
      val c1Key = chunkKeyOf(m.slot, 1)
      val c0LocalFail = splitCut != "none" and fault == "noMidSlotFallback" and ((pkKey < cut) != (c0Key < cut))
      val c1LocalFail = splitCut != "none" and fault == "noMidSlotFallback" and ((pkKey < cut) != (c1Key < cut))
      val c0NarrowFail = fault == "narrowSpanOverflowMiss" and not(c0Key >= pkKey and c0Key < pkKey + 1)
      val c1NarrowFail = fault == "narrowSpanOverflowMiss" and not(c1Key >= pkKey and c1Key < pkKey + 1)
      val c0 = if (c0LocalFail or c0NarrowFail) Set() else visibleChunkAt(m.slot, m.ptr, 0, t)
      val c1 = if (c1LocalFail or c1NarrowFail) Set() else visibleChunkAt(m.slot, m.ptr, 1, t)
      val body =
        if (c0.size() == 1 and c1.size() == 1)
          assembleBody(c0.fold("", (_, o) => o.data), c1.fold("", (_, o) => o.data))
        else "MISSING"
      { meta: m.meta, body: body }
    })

  def expectedRowAt(pk: str, t: int): Set[{ meta: int, body: str }] =
    visibleRefAt(pk, t).map(r => { meta: r.meta, body: r.body })

  // 1. lowWater..ts の全時刻・全 PK で、TOAST 解像結果 (点読取 & Tier-2 狭域読取) が論理履歴と完全一致する。
  val snapshotExact =
    lowWater.to(ts).forall(t => allPks.forall(pk => resolveRowAt(pk, t) == expectedRowAt(pk, t)))

  // 2. 分割位置 (kind=1 / overflow 先頭 / チャンク途中) を問わず、全表範囲走査が正しい生存 PK 集合を返す (P0-1)。
  val rangeScanExact =
    lowWater.to(ts).forall(t => fullRangeScanAt(t) == allPks.filter(pk => visibleRefAt(pk, t) != Set()))

  // 3. 最新状態において孤立オーバーフローチャンクが存在せず、DROP TABLE 後は空になる。
  val noOrphanOverflow = and {
    liveOverflowAt(ts).forall(o => liveMainRows.exists(m => m.slot == o.slot and m.ptr == o.blobId)),
    not(dropped) or (liveMainRows == Set() and liveOverflowAt(ts) == Set()),
  }

  // 4. 2 つの生存行が同じ blobId を共有しない (厳格 1 対 1 所有)。
  val uniqueBlobOwnership =
    liveMainRows.forall(a => liveMainRows.forall(b => a.pk == b.pk or a.ptr != b.ptr))

  val safe = and {
    snapshotExact,
    rangeScanExact,
    noOrphanOverflow,
    uniqueBlobOwnership,
  }

  // ---- 到達可能性 (witness) ----
  val noToastFullJourney = not(and {
    dropped,
    splitCut == "midSlot0OvStart",
    metaUpdatedWithoutTouch,
    doneOps == Set("ins1", "updMeta", "updBody", "copy", "del1", "move", "gc"),
  })
  val noHistoricalReadAfterUpdate = not(readOldAfterUpdate and dropped)
}

module q11_toast_overflow {
  import toastOverflow(fault = "none").*

  run toastFullFlowTest = init
    .then(insertP1)
    .then(updateMetaP1)
    .then(copyP1ToP2)
    .then(updateBodyP1)
    .then(witnessHistoricalRead)
    .then(triggerMidSlotSplit("midSlot0OvStart"))
    .then(deleteP1)
    .then(moveP2ToP3)
    .then(gcOldOverflow)
    .then(dropTableSweep)
    .expect(safe and dropped and splitCut == "midSlot0OvStart" and metaUpdatedWithoutTouch and readOldAfterUpdate)
}

module q11_red_toast_shared_blob_id { import toastOverflow(fault = "sharedBlobId").* }
module q11_red_toast_leak_on_delete { import toastOverflow(fault = "leakOnDelete").* }
module q11_red_toast_drop_skips_overflow { import toastOverflow(fault = "dropSkipsOverflow").* }
module q11_red_toast_stale_slot_move { import toastOverflow(fault = "staleSlotMove").* }
module q11_red_toast_no_mid_slot_fallback { import toastOverflow(fault = "noMidSlotFallback").* }
module q11_red_toast_start_key_only_scan { import toastOverflow(fault = "startKeyOnlyTableSelect").* }
module q11_red_toast_narrow_span_mpp_miss { import toastOverflow(fault = "narrowSpanOverflowMiss").* }
module q11_red_toast_gc_early_overflow { import toastOverflow(fault = "gcEarlyOverflow").* }
