// I3 (MetaDO, RegionDO)。子の ID は (splitId, side)。side=1 が L、2 が R。
// 親の .sst を書き出して子へ渡し、その前後の更新を親の WAL で追う。
// 書き出しは 3 ページに分かれ、ページの間も親は確定と GC を続ける。写した全体は一時点の状態にならない。
module cutover {
  const fault: str
  pure val sides = Set(1, 2)
  pure val ids = Set(1, 2)
  type Row = { key: int, c: int, seq: int }
  type Image = { seq: int, floor: int, clock: int, data: Set[Row], ready: bool }
  pure val blank = { seq: 0, floor: 0, clock: 0, data: Set(), ready: false }
  // 各キーに c=1,2 の 2 版がある。lowWater は 1 で、2 に進むと c=1 の旧版を回収する。
  pure val old = sides.map(k => { key: k, c: 1, seq: 1 }).union(sides.map(k => { key: k, c: 2, seq: 2 }))
  var children: int -> (int -> Image)
  var meta: { pending: Set[int], committed: Set[int], aborted: Set[int], epoch: int }
  var parent: { mode: str, seq: int, clock: int, floor: int, wal: Set[Row], issued: Set[int], live: Set[int] }
  var frozen: { f: int, h: int }
  // 書き出し中か、目録まで置き終えた (page = 3) .sst。seq と floor は目録に載せる値。
  var sst: { page: int, seq: int, floor: int, data: Set[Row] }

  action init = all {
    children' = ids.mapBy(i => sides.mapBy(k => blank)),
    meta' = { pending: Set(), committed: Set(), aborted: Set(), epoch: 1 },
    parent' = { mode: "active", seq: 2, clock: 3, floor: 1, wal: Set(), issued: Set(), live: Set() },
    frozen' = { f: 0, h: 0 }, sst' = { page: 0, seq: 0, floor: 0, data: Set() },
  }

  // 同じ親・epoch への二重予約を拒む。対称な最初の ID を 1 に固定。
  action reserve(i: int): bool = all {
    parent.mode == "active", meta.epoch == 1, meta.aborted == Set(),
    i == meta.pending.size() + 1, meta.pending == Set() or fault == "duplicate",
    meta' = { ...meta, pending: meta.pending.union(Set(i)) },
    children' = children, parent' = parent, frozen' = frozen, sst' = sst,
  }
  // 親の latest は各キーの最新版、undo はそれより古い版のうち、lowWater より後に上書きされたもの。
  // c は全キーで単調に増えるので、上書きした時刻は同じキーの次の c になる。
  val versions = old.union(parent.wal)
  val latest = versions.filter(v => not(versions.exists(w => w.key == v.key and v.c < w.c)))
  val undo = versions.exclude(latest).filter(v => v.c >= parent.floor)
  // 最新版を 1 キーずつ 2 ページで出し、旧版を最後のページで出す。再生を始める seq は最初のページの値、
  // 子の lowWater は最後のページの値にする。
  action exportPage = {
    val n = if (fault == "undoFirst") (sst.page + 2) % 3 else sst.page
    all {
      sst.page < 3, parent.mode == "active", meta.pending != Set(),
      sst' = { page: sst.page + 1,
        seq: if (sst.page == 0 or fault == "lastSeq") parent.seq else sst.seq,
        floor: if (sst.page == 0 or fault != "firstFloor") parent.floor else sst.floor,
        data: sst.data.union(if (n == 2) undo else latest.filter(v => v.key == n + 1)) },
      children' = children, meta' = meta, parent' = parent, frozen' = frozen,
    }
  }
  action gc = all {
    parent.floor == 1, parent.mode == "active" or parent.mode == "draining",
    parent' = { ...parent, floor: 2 },
    children' = children, meta' = meta, frozen' = frozen, sst' = sst,
  }
  action copyTo(i: int, k: int, image: Image): bool = all {
    meta.pending.contains(i),
    children' = children.set(i, children.get(i).set(k, image)),
    meta' = meta, parent' = parent, frozen' = frozen, sst' = sst,
  }
  action hydrate(i: int, k: int): bool = all {
    children.get(i).get(k).seq == 0, sst.page == 3,
    copyTo(i, k, { ...blank, seq: sst.seq, floor: sst.floor, data: sst.data.filter(v => v.key == k and
      (fault != "latestOnly" or not(sst.data.exists(w => w.key == k and v.c < w.c)))) }),
  }
  // 自分のキーが無いバッチでもウォーターマークを進める。書き出しの途中で確定した版は .sst にも WAL にもある。
  // どちらも同じキーと時刻を持つので、重なった分は 1 つになる。
  action catchUp(i: int, k: int): bool = {
    val child = children.get(i).get(k)
    val n = child.seq + 1
    all {
      child.seq > 0, n <= parent.seq,
      copyTo(i, k, { ...child, seq: n,
        data: child.data.union(parent.wal.filter(v => v.seq == n and v.key == k)) }),
    }
  }

  // 0 は共有 Read-Intent、1 と 2 は各キーの Write-Intent。旧取引の解決は Drain 中も続ける。
  action prepare(j: int): bool = all {
    parent.mode == "active", not(parent.issued.contains(j)),
    not((j == 0 and parent.live.contains(1)) or (j == 1 and parent.live.contains(0))),
    parent' = { ...parent, live: parent.live.union(Set(j)), issued: parent.issued.union(Set(j)),
                clock: parent.clock + 1 },
    children' = children, meta' = meta, frozen' = frozen, sst' = sst,
  }
  action resolve(j: int, commit: bool): bool = {
    val write = commit and j != 0
    val row = { key: j, c: parent.clock + 1, seq: parent.seq + 1 }
    all {
      parent.live.contains(j), parent.mode == "active" or parent.mode == "draining",
      parent' = { ...parent, live: parent.live.exclude(Set(j)),
        seq: if (write) row.seq else parent.seq, clock: if (commit) row.c else parent.clock,
        wal: if (write) parent.wal.union(Set(row)) else parent.wal },
      children' = children, meta' = meta, frozen' = frozen, sst' = sst,
    }
  }
  action drain = all {
    parent.mode == "active",
    meta.pending.exists(i => sides.forall(k => children.get(i).get(k).seq == parent.seq)),
    parent' = { ...parent, mode: "draining" },
    children' = children, meta' = meta, frozen' = frozen, sst' = sst,
  }
  action freeze = all {
    parent.mode == "draining",
    parent.live == Set() or (fault == "skipRead" and parent.live == Set(0)),
    parent' = { ...parent, mode: "frozen" }, frozen' = { f: parent.seq, h: parent.clock },
    children' = children, meta' = meta, sst' = sst,
  }
  action confirm(i: int, k: int): bool = {
    val child = children.get(i).get(k)
    all {
      parent.mode == "frozen", child.seq == frozen.f,
      copyTo(i, k, { ...child, ready: true, clock: if (fault == "noClock") child.clock else frozen.h }),
    }
  }

  // Meta の経路公開と親への通知を分離。決定後に通知が届かなくても親は凍結したまま。
  action publish(i: int): bool = all {
    meta.pending.contains(i), sides.forall(k => children.get(i).get(k).ready),
    meta' = { ...meta, pending: meta.pending.exclude(Set(i)), epoch: meta.epoch + 1,
              committed: meta.committed.union(Set(i)) },
    children' = children, parent' = parent, frozen' = frozen, sst' = sst,
  }
  action abortSplit = all {
    meta.pending != Set(), meta.committed == Set(),
    meta' = { ...meta, aborted: meta.pending, pending: Set() },
    children' = children, parent' = parent, frozen' = frozen, sst' = sst,
  }
  action deliver = all {
    meta.committed != Set() or meta.aborted != Set(),
    parent' = { ...parent, mode: if (meta.committed != Set()) "retired" else "active" },
    children' = children, meta' = meta, frozen' = frozen, sst' = sst,
  }
  action timeout = all {
    parent.mode == "frozen",
    parent' = if (fault == "selfResume") { ...parent, mode: "active" } else parent,
    children' = children, meta' = meta, frozen' = frozen, sst' = sst,
  }
  action step = any {
    exportPage, gc, drain, freeze, abortSplit, deliver, timeout,
    nondet j = 0.to(2).oneOf()
    any { prepare(j), resolve(j, true), resolve(j, false) },
    nondet i = ids.oneOf()
    any {
      reserve(i), publish(i),
      nondet k = sides.oneOf()
      any { hydrate(i, k), catchUp(i, k), confirm(i, k) },
    },
  }

  // 公開された split はそれぞれ両キーに所有者を一つずつ持つ。
  val singleOwner = meta.committed.size() + (if (parent.mode == "active") 1 else 0) <= 1
  val zeroLiveStateMoved = meta.committed == Set() or parent.live == Set()
  // 子は、自分の lowWater 以降のどの時刻でも、GC していない親の履歴と同じ版を返す。下限は親より先に進まない。
  pure def readAt(vs, t) = vs.filter(v => v.c <= t and not(vs.exists(w => w.key == v.key and v.c < w.c and w.c <= t)))
  val historyAndClockPreserved = meta.committed.forall(i => sides.forall(k => {
    val child = children.get(i).get(k)
    and {
      1 <= child.floor, child.floor <= parent.floor, child.clock >= frozen.h, child.seq == frozen.f,
      child.floor.to(frozen.h).forall(t => readAt(child.data, t) == readAt(versions, t).filter(v => v.key == k)),
    }
  }))
  val safe = singleOwner and zeroLiveStateMoved and historyAndClockPreserved
  val noCommit = not(parent.mode == "retired" and frozen.f == 4 and parent.issued.contains(0))
  // 先に確定した 3 は写っていないのに、後から確定した 4 は写っている .sst。GC も書き出しの途中に進んでいる。
  // どの時点の状態とも一致しないが、3 から再生して分割を終えている。
  val noFuzzySplit = not(and {
    meta.committed != Set(), sst.seq == 2, sst.floor == 2,
    sst.data.exists(v => v.seq == 4), not(sst.data.exists(v => v.seq == 3)),
  })
  val noResume = not(meta.aborted != Set() and frozen.f > 0 and parent.seq > frozen.f)
}

module q3_split_lr_cutover {
  import cutover(fault = "none").*
  action exportAll = exportPage.then(exportPage).then(exportPage)
  run commitTest = init.then(reserve(1)).then(exportAll).then(hydrate(1, 1)).then(prepare(0)).then(resolve(0, true))
    .then(prepare(2)).then(resolve(2, true)).then(hydrate(1, 2))
    .then(catchUp(1, 1)).then(catchUp(1, 2)).then(prepare(1)).then(drain)
    .then(resolve(1, true)).then(freeze).then(catchUp(1, 2)).then(catchUp(1, 1))
    .then(confirm(1, 2)).then(confirm(1, 1)).then(publish(1)).then(timeout)
    .expect(safe and parent.mode == "frozen").then(deliver).expect(safe and not(noCommit))
  run abortTest = init.then(reserve(1)).then(exportAll).then(hydrate(1, 1)).then(hydrate(1, 2))
    .then(drain).then(freeze).then(timeout).then(abortSplit).then(deliver)
    .then(prepare(2)).then(resolve(2, true)).expect(safe and not(noResume))
  run fuzzyTest = init.then(prepare(1)).then(prepare(2)).then(reserve(1)).then(exportPage)
    .then(resolve(1, true)).then(resolve(2, true)).then(exportPage).then(gc).then(exportPage)
    .then(hydrate(1, 1)).then(hydrate(1, 2)).expect(children.get(1).get(1).data.map(v => v.seq) == Set(2))
    .then(catchUp(1, 1)).then(catchUp(1, 1)).then(catchUp(1, 2)).then(catchUp(1, 2)).then(drain).then(freeze)
    .then(confirm(1, 1)).then(confirm(1, 2)).then(publish(1))
    .expect(safe and not(noFuzzySplit) and children.get(1).get(2).data.map(v => v.seq) == Set(2, 4))
}
module q3_red_parent_self_unfence { import cutover(fault = "selfResume").* }
module q3_red_drain_skips_read_intent { import cutover(fault = "skipRead").* }
module q3_red_no_clock_inherit { import cutover(fault = "noClock").* }
module q3_red_no_history_sst { import cutover(fault = "latestOnly").* }
module q3_red_duplicate_split { import cutover(fault = "duplicate").* }
module q3_red_fuzzy_sst_undo_first { import cutover(fault = "undoFirst").* }
module q3_red_fuzzy_sst_first_low_water { import cutover(fault = "firstFloor").* }
module q3_red_fuzzy_sst_wrong_start_seq { import cutover(fault = "lastSeq").* }
