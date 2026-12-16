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
