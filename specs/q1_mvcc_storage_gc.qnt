// I1 (RegionDO)。seq はこの DO での適用順、c は TxDO が決めた確定時刻。
// 1 と 2,3 は別キーであり、1 の finalize だけが遅れてよい。
module storage {
  const fault: str
  type Version = { key: str, c: int, value: int, deleted: bool }
  type Entry = { seq: int, c: int, batch: Set[Version] }
  // born は、回収されずに残る履歴の中でキーが最初に現れた時刻。それより前の読取は undo を見ずに不在と答える。
  type Latest = { row: Version, born: int }
  type Undo = { gen: int, old: Version, until: int }

  pure val rowKeys = Set("a", "b", "i")
  pure def wrote(k: str, t: int): Version = { key: k, c: t, value: 10 + t, deleted: false }
  pure def erased(k: str, t: int): Version = { ...wrote(k, t), deleted: true }
  pure val initial = Set(wrote("a", 0))
  // a は削除後に再挿入、b は新規挿入後に 2 回更新。i は行が無いキーの削除で、上書きした旧版を持たない
  // (Q4 の delete_only が索引に残す墓標)。
  pure val batches = Map(1 -> Set(erased("a", 1)), 2 -> Set(wrote("b", 2), erased("i", 2)),
                         3 -> Set(wrote("b", 3)), 4 -> Set(wrote("a", 4), wrote("b", 4)))
  pure def gen(n) = if (n <= 2) 1 else 2
  pure def larger(x, y) = if (x > y) x else y

  // history は消さない照合用ログ。GC・読取・フラッシュには使わない。
  var history: Set[Entry]
  // ended は確定結果 (ended_txns)。取引 ID を確定時刻で代表する。
  var db: { seq: int, latest: Set[Latest], undo: Set[Undo], wal: Set[Entry],
            ended: Set[int], lowWater: int, dropped: int, flushed: int }
  var r2: Set[Entry]
  var receipt: int
  // 保持期間の始まり。これ以前に確定した取引の再送と、これより前の時刻の読取は、もう始まらない。
  var retention: int
  var pin: int

  action init = all {
    history' = Set(),
    db' = { seq: 0, latest: initial.map(v => { row: v, born: 0 }), undo: Set(), wal: Set(),
            ended: Set(), lowWater: 0, dropped: 0, flushed: 0 },
    r2' = Set(), receipt' = 0, retention' = 0, pin' = 5,
  }
  val applied = history.map(e => e.c)
  action apply(t: int): bool = {
    val batch = batches.get(t)
    val replaced = db.latest.filter(l => batch.exists(w => w.key == l.row.key))
    val n = db.seq + 1
    val entry = { seq: n, c: t, batch: batch }
    // 墓標を含む先の行があれば born を引き継ぐ。行が無いか墓標を回収済みなら、この確定で生まれる。
    def bornOf(k) = replaced.filter(l => l.row.key == k and fault != "wrongBorn").fold(t, (h, l) => l.born)
    all {
      history' = history.union(Set(entry)),
      db' = { ...db, seq: n, ended: db.ended.union(Set(t)),
              latest: db.latest.exclude(replaced).union(batch.map(w => { row: w, born: bornOf(w.key) })),
              undo: db.undo.union(replaced.map(l => { gen: gen(n), old: l.row, until: t })),
              wal: db.wal.union(Set(entry)) },
      r2' = r2, receipt' = receipt, retention' = retention, pin' = pin,
    }
  }
  action install(t: int): bool = all {
    not(applied.contains(t)),
    t != 3 or applied.contains(2),
    t != 4 or Set(1, 3).subseteq(applied),
    apply(t),
  }
  // 応答を失った確定の再送。結果があれば同じ答えを返すだけで、なければ新しい取引として適用してしまう。
  // 呼出側は、自分の確定が保持期間を外れる前に再送を諦める。
  action retry(t: int): bool = all {
    applied.contains(t), t > retention, not(db.ended.contains(t)), apply(t),
  }

  // R2 への PUT とカーソル永続化は別。応答を失ったら同じ seq を再 PUT する。
  action upload = {
    val nextSeq = db.flushed + 1
    val highC = r2.fold(0, (h, e) => larger(h, e.c))
    all {
      nextSeq <= db.seq, receipt == 0,
      r2' = r2.union(db.wal.filter(e =>
        e.seq == nextSeq and (fault != "byC" or e.c > highC))),
      receipt' = nextSeq, db' = db, history' = history, retention' = retention, pin' = pin,
    }
  }
  action checkpoint = all {
    receipt > 0, db' = { ...db, flushed: receipt }, receipt' = 0,
    r2' = r2, history' = history, retention' = retention, pin' = pin,
  }
  action restart = all {
    receipt' = 0, db' = db, r2' = r2, history' = history,
    retention' = retention, pin' = pin,
  }

  // 旧版が最後に必要なのは「上書きした c」の直前。旧版の c を境界にしない。
  action drop = {
    val g = db.dropped + 1
    val expired = db.undo.filter(u => u.gen == g)
    val floor = expired.fold(db.lowWater, (h, u) => larger(h, u.until))
    all {
      2 * g <= db.flushed, floor <= retention,
      floor <= pin or fault == "early",
      db' = { ...db, dropped: g, undo: db.undo.exclude(expired),
              wal: db.wal.filter(e => gen(e.seq) > g),
              lowWater: if (fault == "early" and floor > pin) db.lowWater else floor },
      r2' = r2, receipt' = receipt, history' = history, retention' = retention, pin' = pin,
    }
  }
  val flushedC = r2.filter(e => e.seq <= db.flushed).map(e => e.c)
  // 墓標は、lowWater 以前の削除で、R2 に届いてから回収する。それより前の時刻の読取と検証には、まだ墓標が要る。
  // lowWater は別キーの上書きでも進むので、隠していた旧版が後の世代の undo に残っていることがある。
  action gcTombstone(k: str): bool = {
    val dead = db.latest.filter(l => l.row.key == k and l.row.deleted and
      (l.row.c <= db.lowWater or fault == "tombstone") and flushedC.contains(l.row.c))
    all {
      dead != Set(), db' = { ...db, latest: db.latest.exclude(dead) },
      r2' = r2, receipt' = receipt, history' = history, retention' = retention, pin' = pin,
    }
  }
  // 確定結果は、再送が届き得る間と、R2 の WAL に取引 ID が載るまで残す。
  action gcEndedTxn = {
    val expired = db.ended.filter(t => flushedC.contains(t) and (t <= retention or fault == "ended"))
    all {
      expired != Set(), db' = { ...db, ended: db.ended.exclude(expired) },
      r2' = r2, receipt' = receipt, history' = history, retention' = retention, pin' = pin,
    }
  }
  action advance(t: int): bool = all {
    t > retention, retention' = t,
    db' = db, r2' = r2, receipt' = receipt, history' = history, pin' = pin,
  }
  // 5 は読取なし。pin は読取側が保持し、ストレージの再起動を跨ぐ。
  action reader(t: int): bool = all {
    t >= db.lowWater, pin == 5 or t == 5, pin' = t,
    db' = db, r2' = r2, receipt' = receipt, history' = history, retention' = retention,
  }
  action step = any {
    nondet t = 1.to(4).oneOf()
    any { install(t), retry(t), advance(t) },
    upload, checkpoint, restart, drop, gcEndedTxn,
    nondet k = rowKeys.oneOf()
    gcTombstone(k),
    nondet p = 0.to(5).oneOf()
    reader(p),
  }

  // 削除も候補に入れて最新の 1 件を選んでから不在に変換する。
  def newest(candidates, t) = {
    val seen = candidates.filter(v => v.c <= t and (fault != "skipDelete" or not(v.deleted)))
    seen.filter(v => v.c == seen.fold(-1, (h, w) => larger(h, w.c)) and not(v.deleted))
  }
  // RegionDO の読取。latest から辿り、行が無ければ undo を見ない。t < born も undo を見ずに不在。
  def readAt(k, t) = db.latest.filter(l => l.row.key == k and t >= l.born).map(l =>
    newest(db.undo.map(u => u.old).filter(v => v.key == k).union(Set(l.row)), t)).flatten()
  // .sst や分析の読取。latest を起点にせずに版を集める。t までに上書きされた旧版は、上書きした版が無くても除く。
  def mergeAt(k, t) = newest(db.undo.filter(u => t < u.until).map(u => u.old)
    .union(db.latest.map(l => l.row)).filter(v => v.key == k), t)
  val committed = history.fold(initial, (vs, e) => vs.union(e.batch))
  def expected(k, t) = committed.filter(v =>
    v.key == k and v.c <= t and not(v.deleted) and
    not(committed.exists(w => w.key == k and v.c < w.c and w.c <= t)))
  // 読取に加えて、t より後に変更があったかの検証 (changedSince) も、墓標の回収の前後で変わらない。
  val snapshotExact = and {
    db.lowWater <= pin, db.lowWater <= retention,
    rowKeys.forall(k => db.lowWater.to(4).forall(t => and {
      readAt(k, t) == expected(k, t), mergeAt(k, t) == expected(k, t),
      db.latest.exists(l => l.row.key == k and l.row.c > t) == committed.exists(v => v.key == k and v.c > t),
    })),
  }
  val walComplete = and {
    history.filter(e => e.seq <= db.flushed).subseteq(r2),
    history == db.wal.union(r2),
    2 * db.dropped <= db.flushed,
  }
  // 応答を失って再送しても、適用は 1 回だけ。
  val appliedOnce = history.size() == applied.size()
  val safe = snapshotExact and walComplete and appliedOnce
  val noLateRead = not(and {
    r2.exists(e => e.seq == 2 and e.c == 1), db.flushed == 4, db.dropped == 1,
    pin == 2, readAt("a", pin) == Set(), readAt("b", pin) == Set(wrote("b", 2)),
  })
}

module q1_mvcc_storage_gc {
  import storage(fault = "none").*
  run delayedTest = init.then(install(2)).then(upload).then(restart).then(upload).then(checkpoint)
    .then(install(1)).then(upload).then(checkpoint).then(reader(2)).then(advance(4)).then(drop)
    .then(install(3)).then(upload).then(checkpoint).then(install(4)).then(upload).then(checkpoint)
    .then(restart).expect(safe and not(noLateRead) and readAt("a", 3) == Set())
    .then(reader(5)).then(drop).then(restart).expect(safe and db.lowWater == 4)
  // 墓標を回収した後の再挿入は新しい born を持ち、更新だけの b は挿入時の born を保つ。
  // 同じ世代を落としても、上書きした旧版を持たない i の墓標は c が lowWater を超えるので残る。
  run rebornTest = init.then(install(2)).then(upload).then(checkpoint).then(install(1)).then(upload)
    .then(checkpoint).then(advance(2)).then(drop).then(gcTombstone("a")).then(gcEndedTxn)
    .expect(safe and db.ended == Set() and db.latest.map(l => l.row) == Set(wrote("b", 2), erased("i", 2)))
    .then(install(3)).then(install(4)).expect(and {
      safe, db.ended == Set(3, 4), db.latest.contains({ row: wrote("a", 4), born: 4 }),
      db.latest.contains({ row: wrote("b", 4), born: 2 }), readAt("b", 2) == Set(wrote("b", 2)),
    })
  // 小さい c の削除が遅れて届き、lowWater が先に進んでいる。墓標を回収しても旧版 a@0 は undo に残るが、
  // 再挿入の前も後も復活しない。
  run survivorTest = init.then(install(2)).then(install(3)).then(upload).then(checkpoint).then(upload)
    .then(checkpoint).then(advance(3)).then(drop).then(install(1)).then(upload).then(checkpoint)
    .then(gcTombstone("a")).expect(safe and db.undo.exists(u => u.old == wrote("a", 0)))
    .then(install(4)).expect(safe and db.undo.exists(u => u.old == wrote("a", 0)) and readAt("a", 3) == Set())
}
module q1_red_flush_by_c { import storage(fault = "byC").* }
module q1_red_gc_early { import storage(fault = "early").* }
module q1_red_ignore_tombstone { import storage(fault = "skipDelete").* }
module q1_red_gc_tombstone_early { import storage(fault = "tombstone").* }
module q1_red_wrong_born_ts { import storage(fault = "wrongBorn").* }
module q1_red_gc_ended_early { import storage(fault = "ended").* }

// I1 + I7 時間有界の物理消去 (Bounded Physical Erasure)。
// 確定件数が世代上限 (genMax = 4) に届かない静かな Region でも、上書きされた旧版 (a@0, b@2)・削除されたキー (a)・
// 旧版を持たない盲目墓標 (i@2) が、期限到来後に DO SQLite (latest / undo / wal) と R2 (.sst / .wal) の両方から完全に消える。
module boundedErasure {
  const fault: str
  type Version = { key: str, c: int, value: int, deleted: bool }
  type Entry = { seq: int, c: int, batch: Set[Version] }
  type Latest = { row: Version, born: int, seq: int }
  type Undo = { gen: int, old: Version, until: int }
  type SstImage = { seq: int, lowWater: int, latest: Set[Version], undo: Set[Undo], leaseOpen: bool }

  pure val rowKeys = Set("a", "b", "i")
  pure val genMax = 4
  pure def wrote(k: str, t: int): Version = { key: k, c: t, value: 10 + t, deleted: false }
  pure def erased(k: str, t: int): Version = { ...wrote(k, t), deleted: true }
  pure def larger(x, y) = if (x > y) x else y

  pure val initial = Set(wrote("a", 0))
  // 合計 3 バッチ (< genMax = 4) で書込が止まる静かな Region:
  //   1: a を削除 (undo に a@0 until=1, latest に墓標 a@1)
  //   2: b を挿入し、旧版のない i に盲目墓標を書く (Q4 delete_only / 一意索引キー墓標)
  //   3: b を上書き (undo に b@2 until=3, latest は生きた b@3)
  pure val batches = Map(
    1 -> Set(erased("a", 1)),
    2 -> Set(wrote("b", 2), erased("i", 2)),
    3 -> Set(wrote("b", 3))
  )

  var history: Set[Entry]
  var db: {
    seq: int, activeGen: int, genStart: int, dropped: int, flushed: int,
    lowWater: int, dirtySeq: int, erasedSstSeq: int,
    latest: Set[Latest], undo: Set[Undo],
    wal: Set[{ gen: int, entry: Entry }]
  }
  var r2: { currentSstSeq: int, ssts: Set[SstImage], wal: Set[Entry] }
  var retention: int
  var pin: int
  var eraseDue: bool

  action init = all {
    history' = Set(),
    db' = {
      seq: 0, activeGen: 1, genStart: 1, dropped: 0, flushed: 0,
      lowWater: 0, dirtySeq: 0, erasedSstSeq: 0,
      latest: initial.map(v => { row: v, born: 0, seq: 0 }),
      undo: Set(), wal: Set()
    },
    // R2 に最初から a@0 を含む初期 .sst (seq=0) がある状態から始める。
    r2' = {
      currentSstSeq: 0,
      ssts: Set({ seq: 0, lowWater: 0, latest: initial, undo: Set(), leaseOpen: true }),
      wal: Set()
    },
    retention' = 0, pin' = 5, eraseDue' = false,
  }

  val applied = history.map(e => e.c)
  action install(t: int): bool = {
    val batch = batches.get(t)
    val replaced = db.latest.filter(l => batch.exists(w => w.key == l.row.key))
    val n = db.seq + 1
    val g = db.activeGen
    val entry = { seq: n, c: t, batch: batch }
    val destructive = replaced != Set() or batch.exists(w => w.deleted)
    val full = (n - db.genStart + 1) >= genMax
    def bornOf(k) = replaced.filter(l => l.row.key == k).fold(t, (h, l) => l.born)
    all {
      not(applied.contains(t)),
      t != 3 or applied.contains(2),
      // 期限後の静かな収束も検査できるよう、eraseDue 発火後は新規書込を止める。
      not(eraseDue),
      history' = history.union(Set(entry)),
      db' = {
        ...db,
        seq: n,
        activeGen: if (full) g + 1 else g,
        genStart: if (full) n + 1 else db.genStart,
        dirtySeq: if (destructive) n else db.dirtySeq,
        latest: db.latest.exclude(replaced).union(batch.map(w => { row: w, born: bornOf(w.key), seq: n })),
        undo: db.undo.union(replaced.map(l => { gen: g, old: l.row, until: t })),
        wal: db.wal.union(Set({ gen: g, entry: entry }))
      },
      r2' = r2, retention' = retention, pin' = pin, eraseDue' = eraseDue,
    }
  }

  action flushNext = {
    val nextSeq = db.flushed + 1
    val entries = db.wal.filter(w => w.entry.seq == nextSeq).map(w => w.entry)
    all {
      nextSeq <= db.seq,
      db' = { ...db, flushed: nextSeq },
      r2' = { ...r2, wal: r2.wal.union(entries) },
      history' = history, retention' = retention, pin' = pin, eraseDue' = eraseDue,
    }
  }

  action advance(t: int): bool = all {
    t > retention, retention' = t,
    db' = db, r2' = r2, history' = history, pin' = pin, eraseDue' = eraseDue,
  }

  action reader(p: int): bool = all {
    p >= db.lowWater, pin == 5 or p == 5, pin' = p,
    db' = db, r2' = r2, history' = history, retention' = retention, eraseDue' = eraseDue,
  }

  action triggerEraseDeadline = all {
    not(eraseDue),
    db.dirtySeq > db.erasedSstSeq,
    eraseDue' = true,
    db' = db, r2' = r2, history' = history, retention' = retention, pin' = pin,
  }

  // 条件 1: 消去期限が来たら、件数 genMax 未満でも稼働中世代を時間閉鎖する。
  val canSealForErasure = and {
    eraseDue, fault != "noTimeSeal",
    db.dirtySeq > db.erasedSstSeq,
    db.seq >= db.genStart,
    db.genStart <= db.dirtySeq,
  }
  action sealForErasure = all {
    canSealForErasure,
    db' = { ...db, activeGen: db.activeGen + 1, genStart: db.seq + 1 },
    r2' = r2, history' = history, retention' = retention, pin' = pin, eraseDue' = eraseDue,
  }

  val canDrop = {
    val g = db.dropped + 1
    val expiredUndo = db.undo.filter(u => u.gen == g)
    val genWal = db.wal.filter(w => w.gen == g)
    val floor = expiredUndo.fold(db.lowWater, (h, u) => larger(h, u.until))
    and {
      g < db.activeGen,
      genWal.forall(w => w.entry.seq <= db.flushed),
      floor <= retention,
      floor <= pin,
    }
  }
  action drop = {
    val g = db.dropped + 1
    val expiredUndo = db.undo.filter(u => u.gen == g)
    val floor = expiredUndo.fold(db.lowWater, (h, u) => larger(h, u.until))
    all {
      canDrop,
      db' = {
        ...db,
        dropped: g,
        undo: db.undo.exclude(expiredUndo),
        wal: db.wal.filter(w => w.gen > g),
        lowWater: floor
      },
      r2' = r2, history' = history, retention' = retention, pin' = pin, eraseDue' = eraseDue,
    }
  }

  // 条件 2: 旧版を持たない盲目墓標 (i@2 等) も回収できるよう、R2 フラッシュ済みかつ保持期間・pin 未満の墓標時刻まで lowWater を進める。
  val liftableTombstones = db.latest.filter(l =>
    l.row.deleted and l.seq <= db.flushed and l.row.c > db.lowWater and l.row.c <= retention and l.row.c < pin
  )
  val canAdvanceTombstoneLowWater = and {
    eraseDue, fault != "undoOnlyLowWater",
    liftableTombstones != Set(),
  }
  action advanceTombstoneLowWater = {
    val newLow = liftableTombstones.fold(db.lowWater, (h, l) => larger(h, l.row.c))
    all {
      canAdvanceTombstoneLowWater,
      db' = { ...db, lowWater: newLow },
      r2' = r2, history' = history, retention' = retention, pin' = pin, eraseDue' = eraseDue,
    }
  }

  def collectibleTombstone(k) = db.latest.filter(l =>
    l.row.key == k and l.row.deleted and l.row.c <= db.lowWater and l.row.c < pin and l.seq <= db.flushed
  )
  action gcTombstone(k: str): bool = {
    val dead = collectibleTombstone(k)
    all {
      dead != Set(),
      db' = { ...db, latest: db.latest.exclude(dead) },
      r2' = r2, history' = history, retention' = retention, pin' = pin, eraseDue' = eraseDue,
    }
  }

  // 条件 3: DO SQLite 側の dirtySeq 以下の世代 (undo/wal) と墓標が全て消えてから .sst を再構築する。
  val doErasedThroughDirty = and {
    db.flushed >= db.dirtySeq,
    db.wal.forall(w => w.entry.seq > db.dirtySeq),
    db.undo.forall(u => u.until > db.lowWater),
    not(db.wal.exists(w => w.gen <= db.dropped)),
    db.genStart > db.dirtySeq,
    db.dropped + 1 == db.activeGen,
    not(db.latest.exists(l => l.row.deleted and l.seq <= db.dirtySeq)),
  }
  val canRebuildEraseSst = and {
    eraseDue,
    db.dirtySeq > db.erasedSstSeq,
    db.flushed >= db.dirtySeq,
    if (fault == "sstBeforeDoGc") true else doErasedThroughDirty,
  }
  action rebuildEraseSst = {
    val exportedUndo = db.undo.filter(u => u.until > db.lowWater)
    val img = {
      seq: db.flushed,
      lowWater: db.lowWater,
      latest: db.latest.map(l => l.row),
      undo: exportedUndo,
      leaseOpen: true
    }
    all {
      canRebuildEraseSst,
      r2' = { ...r2, currentSstSeq: db.flushed, ssts: r2.ssts.union(Set(img)) },
      db' = { ...db, erasedSstSeq: db.flushed },
      history' = history, retention' = retention, pin' = pin, eraseDue' = eraseDue,
    }
  }

  // 条件 4: 非現行 .sst のリースが残っている間は保守を止めず、リース満了後に R2 の旧 .sst と旧 .wal を回収する。
  val nonCurrentOpenSsts = r2.ssts.filter(s => s.seq != r2.currentSstSeq and s.leaseOpen)
  val canExpireOldSstLease = and {
    fault != "settleBeforeR2Sweep",
    nonCurrentOpenSsts != Set(),
  }
  action expireOldSstLease = all {
    canExpireOldSstLease,
    r2' = {
      ...r2,
      ssts: r2.ssts.map(s => if (s.seq != r2.currentSstSeq) { ...s, leaseOpen: false } else s)
    },
    db' = db, history' = history, retention' = retention, pin' = pin, eraseDue' = eraseDue,
  }

  val retainedSsts = r2.ssts.filter(s =>
    s.seq == r2.currentSstSeq or s.leaseOpen or (pin < 5 and pin >= s.lowWater)
  )
  val minRetainedSstSeq = retainedSsts.fold(r2.currentSstSeq, (m, s) => if (s.seq < m) s.seq else m)
  val prunedWal = r2.wal.filter(e => e.seq > minRetainedSstSeq)
  val canSweepR2 = and {
    fault != "settleBeforeR2Sweep",
    retainedSsts != r2.ssts or prunedWal != r2.wal,
  }
  action sweepR2 = all {
    canSweepR2,
    r2' = { ...r2, ssts: retainedSsts, wal: prunedWal },
    db' = db, history' = history, retention' = retention, pin' = pin, eraseDue' = eraseDue,
  }

  action step = any {
    nondet t = 1.to(3).oneOf()
    install(t),
    nondet r = 1.to(4).oneOf()
    advance(r),
    nondet p = 0.to(5).oneOf()
    reader(p),
    flushNext,
    triggerEraseDeadline,
    sealForErasure,
    drop,
    advanceTombstoneLowWater,
    nondet k = rowKeys.oneOf()
    gcTombstone(k),
    rebuildEraseSst,
    expireOldSstLease,
    sweepR2,
  }

  def newest(candidates, t) = {
    val seen = candidates.filter(v => v.c <= t)
    seen.filter(v => v.c == seen.fold(-1, (h, w) => larger(h, w.c)) and not(v.deleted))
  }
  def readAt(k, t) = db.latest.filter(l => l.row.key == k and t >= l.born).map(l =>
    newest(db.undo.map(u => u.old).filter(v => v.key == k).union(Set(l.row)), t)).flatten()
  def mergeAt(k, t) = newest(db.undo.filter(u => t < u.until).map(u => u.old)
    .union(db.latest.map(l => l.row)).filter(v => v.key == k), t)
  // R2 の現行 .sst + R2 差分 WAL + DO 未フラッシュ末尾からの Q6 読取。
  def readR2At(k, t) = {
    val curSsts = r2.ssts.filter(s => s.seq == r2.currentSstSeq)
    val sstVers = curSsts.map(s => s.latest.union(s.undo.filter(u => t < u.until).map(u => u.old))).flatten()
    val r2Delta = r2.wal.filter(e => e.seq > r2.currentSstSeq).map(e => e.batch).flatten()
    val doTail = db.wal.filter(w => w.entry.seq > db.flushed).map(w => w.entry.batch).flatten()
    newest(sstVers.union(r2Delta).union(doTail).filter(v => v.key == k), t)
  }

  val committed = history.fold(initial, (vs, e) => vs.union(e.batch))
  def expected(k, t) = committed.filter(v =>
    v.key == k and v.c <= t and not(v.deleted) and
    not(committed.exists(w => w.key == k and v.c < w.c and w.c <= t)))

  val snapshotExact = and {
    db.lowWater <= pin,
    db.lowWater <= retention,
    rowKeys.forall(k => db.lowWater.to(3).forall(t => and {
      readAt(k, t) == expected(k, t),
      mergeAt(k, t) == expected(k, t),
      readR2At(k, t) == expected(k, t),
      db.latest.exists(l => l.row.key == k and l.row.c > t) == committed.exists(v => v.key == k and v.c > t),
    })),
  }

  // 保守が全て完了した静止状態では、上書きされた旧版も削除されたキー/墓標も DO SQLite・R2 のどこにも一切残らない。
  val maintenanceEnabled = or {
    db.flushed < db.seq,
    canSealForErasure,
    canDrop,
    canAdvanceTombstoneLowWater,
    rowKeys.exists(k => collectibleTombstone(k) != Set()),
    canRebuildEraseSst,
    canExpireOldSstLease,
    canSweepR2,
  }
  // 現在生きていてよい版は committed の各キー最新の非削除版のみ。
  val liveExpected = rowKeys.map(k => expected(k, 3)).flatten()
  val doStoredVersions = db.latest.map(l => l.row)
    .union(db.undo.map(u => u.old))
    .union(db.wal.map(w => w.entry.batch).flatten())
  val r2StoredVersions = r2.ssts.map(s => s.latest.union(s.undo.map(u => u.old))).flatten()
    .union(r2.wal.map(e => e.batch).flatten())

  val physicalErasureComplete = not(eraseDue and retention == 4 and pin == 5 and not(maintenanceEnabled)) or and {
    doStoredVersions == liveExpected,
    r2StoredVersions == liveExpected,
    r2.wal == Set(),
    r2.ssts.size() == 1,
  }

  val safe = snapshotExact and physicalErasureComplete
  val noQuietFullErasure = not(and {
    applied == Set(1, 2, 3),
    eraseDue, retention == 4, pin == 5, not(maintenanceEnabled),
    doStoredVersions == Set(wrote("b", 3)),
    r2StoredVersions == Set(wrote("b", 3)),
  })
}

module q1_bounded_erasure {
  import boundedErasure(fault = "none").*
  run quietFullEraseTest = init
    .then(install(1)).then(install(2)).then(install(3))
    .then(flushNext).then(flushNext).then(flushNext)
    .then(triggerEraseDeadline).then(advance(4))
    .then(sealForErasure).then(drop)
    .then(gcTombstone("a")).then(gcTombstone("i"))
    .then(rebuildEraseSst).then(expireOldSstLease).then(sweepR2)
    .expect(safe and not(noQuietFullErasure))
  // 旧版を 1 件も持たない盲目墓標 (i@2) のみの世代でも、lowWater 前進により DO と R2 から完全に消える。
  run blindTombstoneEraseTest = init
    .then(install(2)).then(flushNext)
    .then(triggerEraseDeadline).then(advance(4))
    .then(sealForErasure).then(drop)
    .then(advanceTombstoneLowWater).then(gcTombstone("i"))
    .then(rebuildEraseSst).then(expireOldSstLease).then(sweepR2)
    .expect(safe and doStoredVersions == Set(wrote("a", 0), wrote("b", 2)) and r2StoredVersions == Set(wrote("a", 0), wrote("b", 2)))
}
module q1_red_erase_no_time_seal { import boundedErasure(fault = "noTimeSeal").* }
module q1_red_erase_undo_only_low_water { import boundedErasure(fault = "undoOnlyLowWater").* }
module q1_red_erase_sst_before_do_gc { import boundedErasure(fault = "sstBeforeDoGc").* }
module q1_red_erase_settle_before_r2_sweep { import boundedErasure(fault = "settleBeforeR2Sweep").* }
