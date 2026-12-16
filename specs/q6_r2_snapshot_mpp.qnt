// I7-a。Q1 の確定済みの版を、同じ T で Tier 2/3 から読む。Q3 の切替は
// 凍結時の F までの取込み、経路公開、親の退役を一手に縮約する。
module analyticalScan {
  const fault: str
  type Version = { key: str, c: int, value: int, deleted: bool }
  type Entry = { seq: int, c: int, batch: Set[Version] }
  type Base = { generation: int, sstSeq: int, sstLowWater: int }
  type Image = { id: Base, owner: str, data: Set[Version] }
  type Output = { source: str, row: Version }

  pure val rowKeys = Set("a", "b")
  pure def wrote(k: str, t: int): Version = { key: k, c: t, value: 10 + t, deleted: false }
  pure val initial = rowKeys.map(k => wrote(k, 0))
  pure val batches = Map(1 -> Set({ ...wrote("a", 1), deleted: true }),
                         2 -> Set(wrote("b", 2)), 3 -> Set(wrote("a", 3)))
  pure val first = { generation: 0, sstSeq: 0, sstLowWater: 0 }
  pure def owners(g) = if (g == 0) Set("P") else Set("L", "R")
  pure def owns(o, k) = o == "P" or (o == "L" and k == "a") or (o == "R" and k == "b")
  pure def images(id: Base, vs: Set[Version]): Set[Image] = owners(id.generation).map(o =>
    { id: id, owner: o, data: vs.filter(v => owns(o, v.key)) })
  pure def between(entries, lo, hi) = entries.filter(e => lo < e.seq and e.seq <= hi)
  pure def versions(entries) = entries.map(e => e.batch).flatten()
  pure def seqs(entries) = entries.map(e => e.seq)

  // history は照合専用。Q1 の latest と undo は .sst に書き出す版の集合で表す。
  var history: Set[Entry]
  var db: { seq: int, wal: Set[Entry], lowWater: int, resolved: Set[int] }
  var r2: { base: Base, ssts: Set[Image], wal: Set[Entry], r2FlushedSeq: int }
  type Scan = { phase: str, pinTs: int, pinSst: Base, flushed: int, tailSeq: int,
              tail: Set[Entry], seen: Set[int], pending: Set[str], rows: Set[Output], swept: bool }
  var scan: Scan
  pure def emptyScan(t: int): Scan = { phase: "waiting", pinTs: t, pinSst: first, flushed: 0, tailSeq: 0,
    tail: Set(), seen: Set(), pending: Set(), rows: Set(), swept: false }
  action init = all {
    history' = Set(), db' = { seq: 0, wal: Set(), lowWater: 0, resolved: Set() },
    r2' = { base: first, ssts: images(first, initial), wal: Set(), r2FlushedSeq: 0 },
    scan' = { ...emptyScan(0), phase: "idle" },
  }
  // 1 と 2 は別キーで、どちらの finalize が遅れてもよい。3 は削除後の再挿入。
  action install(t: int): bool = {
    val e = { seq: db.seq + 1, c: t, batch: batches.get(t) }
    all {
      not(db.resolved.contains(t)), t != 3 or db.seq == 2,
      db' = { ...db, seq: e.seq, wal: db.wal.union(Set(e)), resolved: db.resolved.union(Set(t)) },
      history' = history.union(Set(e)), r2' = r2, scan' = scan,
    }
  }
  // PUT の応答を失うと、カーソルを進めずに同じ内容を何度でも送る。
  val nextSeq = r2.r2FlushedSeq + 1
  action upload = all {
    nextSeq <= db.seq,
    r2' = { ...r2, wal: r2.wal.union(db.wal.filter(e => e.seq == nextSeq)) },
    db' = db, history' = history, scan' = scan,
  }
  action checkpoint = all {
    seqs(r2.wal).contains(nextSeq), r2' = { ...r2, r2FlushedSeq: nextSeq },
    db' = db, history' = history, scan' = scan,
  }
  val pinned = scan.phase == "reading"
  // Q1 の先頭 2 バッチで上書きされた旧版の until は 1,2。
  action drop = all {
    db.lowWater == 0, r2.r2FlushedSeq >= 2, not(pinned) or scan.pinTs >= 2,
    db' = { ...db, lowWater: 2, wal: db.wal.filter(e => e.seq > 2) },
    r2' = r2, history' = history, scan' = scan,
  }
  def baseRows(id) = r2.ssts.filter(s => s.id == id).map(s => s.data).flatten()
  // undo のうち上書き時刻が下限以下の版を捨てる。
  pure def compact(vs, floor) = vs.filter(v =>
    not(vs.exists(w => w.key == v.key and v.c < w.c and w.c <= floor)))
  // 再構築は公開済みの範囲まで。Split では親の末尾も含めて両子が F を引き継ぐ。
  // F >= 2 なので以降に書けるのは L の 3 だけ。R は F の像のままでよい。
  action rebuild(split: bool): bool = {
    val f = if (split) db.seq else r2.r2FlushedSeq
    val id = { generation: if (split) 1 else r2.base.generation, sstSeq: f, sstLowWater: db.lowWater }
    val delta = between(r2.wal, r2.base.sstSeq, r2.r2FlushedSeq)
      .union(between(db.wal, r2.r2FlushedSeq, f))
    val data = compact(baseRows(r2.base).union(versions(delta)), db.lowWater)
    all {
      if (split) r2.base.generation == 0 and f >= 2 else f > r2.base.sstSeq,
      seqs(delta) == (r2.base.sstSeq + 1).to(f),
      r2' = { ...r2, base: id, ssts: r2.ssts.union(images(id, data)), r2FlushedSeq: f },
      db' = if (split) { ...db, wal: Set() } else db,
      history' = history, scan' = scan,
    }
  }
  def needsWal(n) = scan.pinSst.sstSeq < n and n <= scan.flushed
  action sweep = {
    val keep = pinned and fault != "gc"
    val ssts = r2.ssts.filter(s => s.id == r2.base or (keep and s.id == scan.pinSst))
    val wal = r2.wal.filter(e => e.seq > r2.base.sstSeq or (keep and needsWal(e.seq)))
    all {
      r2' = { ...r2, ssts: ssts, wal: wal },
      scan' = { ...scan, swept: scan.swept or (pinned and r2.base.generation == 1 and (ssts != r2.ssts or wal != r2.wal)) },
      db' = db, history' = history,
    }
  }

  // Q2 で T 以下の intent を解決し、以後 T 以下での確定を許さない。
  // pin と同時に末尾を退避するので、親の deleteAll() 後に親へ戻る必要がない。
  action acquire(t: int): bool = {
    val hi = if (fault == "skipTail") r2.r2FlushedSeq else db.seq
    all {
      scan.phase == "idle" or (scan.phase == "waiting" and scan.pinTs == t),
      1.to(t).subseteq(db.resolved),
      scan' = if (t < db.lowWater) { ...emptyScan(t), phase: "SnapshotTooOld" }
        else { ...emptyScan(t), phase: "reading", pinSst: r2.base,
          flushed: r2.r2FlushedSeq, tailSeq: db.seq, tail: between(db.wal, r2.r2FlushedSeq, hi),
          pending: owners(r2.base.generation) },
      db' = db, history' = history, r2' = r2,
    }
  }
  // 失効した試行の部分結果は返さない。同じ T で取り直し、下限を割ったら失敗する。
  action expire = all {
    pinned, scan' = emptyScan(scan.pinTs), db' = db, history' = history, r2' = r2,
  }
  def visible(vs, t) = {
    val candidates = vs.filter(v => v.c <= t and (fault != "tombstone" or not(v.deleted)))
    rowKeys.map(k => {
      val rows = candidates.filter(v => v.key == k)
      val latest = rows.fold(-1, (h, v) => if (h > v.c) h else v.c)
      rows.filter(v => v.c == latest and not(v.deleted))
    }).flatten()
  }
  val inputs = between(r2.wal, scan.pinSst.sstSeq, scan.flushed).union(scan.tail)
  val required = (scan.pinSst.sstSeq + 1).to(scan.tailSeq)
  action fetch(o: str): bool = {
    val sst = r2.ssts.filter(s => s.id == scan.pinSst and s.owner == o)
    val data = sst.map(s => s.data).flatten().union(versions(inputs).filter(v => owns(o, v.key)))
    val endSeq = if (fault == "skipTail") scan.flushed else scan.tailSeq
    all {
      pinned, scan.pending.contains(o), sst != Set(),
      seqs(inputs) == (scan.pinSst.sstSeq + 1).to(endSeq),
      scan' = { ...scan, pending: scan.pending.exclude(Set(o)), seen: seqs(inputs),
        rows: scan.rows.union(visible(data, scan.pinTs).map(v => { source: o, row: v })) },
      db' = db, history' = history, r2' = r2,
    }
  }
  // 故障時は親の結果を残したまま、経路を引き直して子にも同じ範囲を発注する。
  action finish = all {
    pinned, scan.pending == Set(),
    scan' = if (fault == "split" and scan.pinSst.generation != r2.base.generation)
      { ...scan, pinSst: r2.base, flushed: r2.r2FlushedSeq, tailSeq: db.seq,
        tail: between(db.wal, r2.r2FlushedSeq, db.seq), pending: owners(r2.base.generation) }
      else { ...scan, phase: "done" },
    db' = db, history' = history, r2' = r2,
  }
  action step = any {
    nondet t = 1.to(3).oneOf()
    install(t),
    upload, checkpoint, drop, rebuild(false), rebuild(true), sweep, expire, finish,
    nondet t = 0.to(3).oneOf()
    acquire(t),
    nondet o = Set("P", "L", "R").oneOf()
    fetch(o),
  }

  val committed = initial.union(versions(history))
  val expected = committed.filter(v => not(v.deleted) and v.c <= scan.pinTs and
    not(committed.exists(w => v.key == w.key and v.c < w.c and w.c <= scan.pinTs)))
  val snapshotEquivalence = and {
    scan.phase != "done" or (scan.rows.map(x => x.row) == expected and scan.rows.size() == expected.size()),
    scan.phase != "SnapshotTooOld" or (scan.pinTs < db.lowWater and scan.rows == Set()),
  }
  val noSeqGap = and {
    seqs(between(r2.wal, r2.base.sstSeq, r2.r2FlushedSeq)) == (r2.base.sstSeq + 1).to(r2.r2FlushedSeq),
    seqs(between(db.wal, r2.r2FlushedSeq, db.seq)) == (r2.r2FlushedSeq + 1).to(db.seq),
    not(pinned) or seqs(inputs) == required,
    scan.phase != "done" or scan.seen == required,
  }
  val gcNonInterference = not(pinned) or and {
    scan.pinTs >= db.lowWater, scan.pinTs >= scan.pinSst.sstLowWater,
    r2.ssts.filter(s => s.id == scan.pinSst).map(s => s.owner) == owners(scan.pinSst.generation),
    (scan.pinSst.sstSeq + 1).to(scan.flushed).subseteq(seqs(r2.wal)),
  }
  val safe = snapshotEquivalence and noSeqGap and gcNonInterference
  val noMixedScan = not(and {
    scan.phase == "done", scan.pinTs == 3, scan.pinSst.generation == 0, scan.pinSst.sstSeq == 1,
    scan.flushed == 2, scan.tailSeq == 3, scan.swept, db.lowWater == 2, r2.base.generation == 1,
    scan.rows.map(x => x.row) == Set(wrote("a", 3), wrote("b", 2)),
  })
}

module q6_r2_snapshot_mpp {
  import analyticalScan(fault = "none").*
  run mixedTest = init.then(install(2)).then(upload).then(upload).then(checkpoint).then(rebuild(false))
    .then(install(1)).then(upload).then(checkpoint).then(install(3)).then(acquire(3))
    .then(drop).then(rebuild(true)).then(sweep).then(fetch("P")).then(finish)
    .expect(safe and not(noMixedScan))
  run expiredTest = init.then(install(1)).then(install(2)).then(rebuild(true)).then(acquire(1))
    .then(fetch("R")).then(expire).then(drop).then(acquire(1))
    .expect(safe and scan.phase == "SnapshotTooOld")
  run childrenTest = init.then(install(2)).then(install(1)).then(rebuild(true)).then(acquire(2))
    .then(fetch("L")).then(install(3)).then(upload).then(checkpoint).then(drop).then(rebuild(false))
    .then(sweep).then(fetch("R")).then(finish)
    .expect(safe and scan.rows.map(x => x.row) == Set(wrote("b", 2)))
}
module q6_red_skip_unflushed_tail { import analyticalScan(fault = "skipTail").* }
module q6_red_gc_drops_pinned_sst { import analyticalScan(fault = "gc").* }
module q6_red_tombstone_ignored_in_merge { import analyticalScan(fault = "tombstone").* }
module q6_red_split_double_or_miss { import analyticalScan(fault = "split").* }
