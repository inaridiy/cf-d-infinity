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

  // 2. R2 の全 seq は history と Op 集合が完全一致し、同一 seq の WAL パートは単一世代に属する。
  val walPartsComplete = and {
    r2.forall(e => history.exists(h => h.seq == e.seq and h.ops == e.ops)),
    db.wal.forall(p => db.wal.forall(q => p.seq != q.seq or p.gen == q.gen)),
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
