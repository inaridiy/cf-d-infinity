// I1 (RegionDO)。seq はこの DO での適用順、c は TxDO が決めた確定時刻。
// 1 と 2,3 は別キーであり、1 の finalize だけが遅れてよい。
module storage {
  const fault: str
  type Version = { key: str, c: int, value: int, deleted: bool }
  type Entry = { seq: int, c: int, batch: Set[Version] }
  type Undo = { gen: int, old: Version, until: int }

  pure def row(k: str, t: int): Version = { key: k, c: t, value: 10 + t, deleted: t == 3 }
  pure val initial = Set(row("a", 0))
  pure val batches = Map(1 -> Set(row("b", 1)), 2 -> Set(row("a", 2)),
                         3 -> Set(row("a", 3)), 4 -> Set(row("a", 4), row("b", 4)))
  pure def gen(n) = if (n <= 2) 1 else 2
  pure def larger(x, y) = if (x > y) x else y

  // history は消さない照合用ログ。GC・読取・フラッシュには使わない。
  var history: Set[Entry]
  var db: { seq: int, latest: Set[Version], undo: Set[Undo], wal: Set[Entry],
            lowWater: int, dropped: int, flushed: int }
  var r2: Set[Entry]
  var receipt: int
  var retention: int
  var pin: int

  action init = all {
    history' = Set(),
    db' = { seq: 0, latest: initial, undo: Set(), wal: Set(),
            lowWater: 0, dropped: 0, flushed: 0 },
    r2' = Set(), receipt' = 0, retention' = 0, pin' = 5,
  }
  val applied = history.map(e => e.c)
  action install(t: int): bool = {
    val batch = batches.get(t)
    val replaced = db.latest.filter(v => batch.exists(w => w.key == v.key))
    val n = db.seq + 1
    val entry = { seq: n, c: t, batch: batch }
    all {
      not(applied.contains(t)),
      t != 3 or applied.contains(2),
      t != 4 or Set(1, 3).subseteq(applied),
      history' = history.union(Set(entry)),
      db' = { ...db, seq: n, latest: db.latest.exclude(replaced).union(batch),
              undo: db.undo.union(replaced.map(v => { gen: gen(n), old: v, until: t })),
              wal: db.wal.union(Set(entry)) },
      r2' = r2, receipt' = receipt, retention' = retention, pin' = pin,
    }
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
    install(t),
    upload, checkpoint, restart, drop,
    nondet h = 1.to(4).oneOf()
    advance(h),
    nondet p = 0.to(5).oneOf()
    reader(p),
  }

  // 実装側は latest と undo から探索。削除も候補に入れてから不在に変換する。
  def readAt(k, t) = {
    val candidates = db.latest.union(db.undo.map(u => u.old))
      .filter(v => v.key == k and v.c <= t and (fault != "skipDelete" or not(v.deleted)))
    val newest = candidates.fold(-1, (h, v) => larger(h, v.c))
    candidates.filter(v => v.c == newest and not(v.deleted))
  }
  val committed = history.fold(initial, (vs, e) => vs.union(e.batch))
  def expected(k, t) = committed.filter(v =>
    v.key == k and v.c <= t and not(v.deleted) and
    not(committed.exists(w => w.key == k and v.c < w.c and w.c <= t)))
  val snapshotExact = and {
    db.lowWater <= pin, db.lowWater <= retention,
    Set("a", "b").forall(k => db.lowWater.to(4).forall(t => readAt(k, t) == expected(k, t))),
  }
  val walComplete = and {
    history.filter(e => e.seq <= db.flushed).subseteq(r2),
    history == db.wal.union(r2),
    2 * db.dropped <= db.flushed,
  }
  val safe = snapshotExact and walComplete
  val noLateRead = not(and {
    r2.exists(e => e.seq == 2 and e.c == 1), db.flushed == 4, db.dropped == 1,
    pin == 2, readAt("a", pin) == Set(row("a", 2)), readAt("b", pin) == Set(row("b", 1)),
  })
}

module q1_mvcc_storage_gc {
  import storage(fault = "none").*
  run delayedTest = init.then(install(2)).then(upload).then(restart).then(upload).then(checkpoint)
    .then(install(1)).then(upload).then(checkpoint).then(reader(2)).then(advance(4)).then(drop)
    .then(install(3)).then(upload).then(checkpoint).then(install(4)).then(upload).then(checkpoint)
    .then(restart).expect(safe and not(noLateRead) and readAt("a", 3) == Set())
    .then(reader(5)).then(drop).then(restart).expect(safe and db.lowWater == 4)
}
module q1_red_flush_by_c { import storage(fault = "byC").* }
module q1_red_gc_early { import storage(fault = "early").* }
module q1_red_ignore_tombstone { import storage(fault = "skipDelete").* }
