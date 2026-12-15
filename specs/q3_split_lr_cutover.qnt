// I3 (MetaDO, RegionDO)。子の ID は (splitId, side)。side=1 が L、2 が R。
// S=2, G=1 の R2 ファイルを固定し、予約前後の更新を親の WAL で追う。
module cutover {
  const fault: str
  pure val sides = Set(1, 2)
  pure val ids = Set(1, 2)
  type Row = { key: int, c: int, seq: int }
  type Image = { seq: int, floor: int, clock: int, data: Set[Row], ready: bool }
  pure val blank = { seq: 0, floor: 0, clock: 0, data: Set(), ready: false }
  pure val sst = sides.map(k => { key: k, c: 1, seq: 1 })
    .union(sides.map(k => { key: k, c: 2, seq: 2 }))
  var children: int -> (int -> Image)
  var meta: { pending: Set[int], committed: Set[int], aborted: Set[int], epoch: int }
  var parent: { mode: str, seq: int, clock: int, wal: Set[Row], issued: Set[int], live: Set[int] }
  var frozen: { f: int, h: int }

  action init = all {
    children' = ids.mapBy(i => sides.mapBy(k => blank)),
    meta' = { pending: Set(), committed: Set(), aborted: Set(), epoch: 1 },
    parent' = { mode: "active", seq: 2, clock: 3, wal: Set(), issued: Set(), live: Set() },
    frozen' = { f: 0, h: 0 },
  }

  // 同じ親・epoch への二重予約を拒む。対称な最初の ID を 1 に固定。
  action reserve(i: int): bool = all {
    parent.mode == "active", meta.epoch == 1, meta.aborted == Set(),
    i == meta.pending.size() + 1, meta.pending == Set() or fault == "duplicate",
    meta' = { ...meta, pending: meta.pending.union(Set(i)) },
    children' = children, parent' = parent, frozen' = frozen,
  }
  action copyTo(i: int, k: int, image: Image): bool = all {
    meta.pending.contains(i),
    children' = children.set(i, children.get(i).set(k, image)),
    meta' = meta, parent' = parent, frozen' = frozen,
  }
  action hydrate(i: int, k: int): bool = all {
    children.get(i).get(k).seq == 0,
    copyTo(i, k, { ...blank, seq: 2, floor: 1,
      data: sst.filter(v => v.key == k and (fault != "latestOnly" or v.c == 2)) }),
  }
  // 自分のキーが無いバッチでもウォーターマークを進める。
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
    children' = children, meta' = meta, frozen' = frozen,
  }
  action resolve(j: int, commit: bool): bool = {
    val write = commit and j != 0
    val row = { key: j, c: parent.clock + 1, seq: parent.seq + 1 }
    all {
      parent.live.contains(j), parent.mode == "active" or parent.mode == "draining",
      parent' = { ...parent, live: parent.live.exclude(Set(j)),
        seq: if (write) row.seq else parent.seq, clock: if (commit) row.c else parent.clock,
        wal: if (write) parent.wal.union(Set(row)) else parent.wal },
      children' = children, meta' = meta, frozen' = frozen,
    }
  }
  action drain = all {
    parent.mode == "active",
    meta.pending.exists(i => sides.forall(k => children.get(i).get(k).seq == parent.seq)),
    parent' = { ...parent, mode: "draining" },
    children' = children, meta' = meta, frozen' = frozen,
  }
  action freeze = all {
    parent.mode == "draining",
    parent.live == Set() or (fault == "skipRead" and parent.live == Set(0)),
    parent' = { ...parent, mode: "frozen" }, frozen' = { f: parent.seq, h: parent.clock },
    children' = children, meta' = meta,
  }
  action confirm(i: int, k: int): bool = {
    val child = children.get(i).get(k)
    all {
      parent.mode == "frozen", child.seq == frozen.f, child.floor == 1,
      copyTo(i, k, { ...child, ready: true, clock: if (fault == "noClock") child.clock else frozen.h }),
    }
  }

  // Meta の経路公開と親への通知を分離。決定後に通知が届かなくても親は凍結したまま。
  action publish(i: int): bool = all {
    meta.pending.contains(i), sides.forall(k => children.get(i).get(k).ready),
    meta' = { ...meta, pending: meta.pending.exclude(Set(i)), epoch: meta.epoch + 1,
              committed: meta.committed.union(Set(i)) },
    children' = children, parent' = parent, frozen' = frozen,
  }
  action abortSplit = all {
    meta.pending != Set(), meta.committed == Set(),
    meta' = { ...meta, aborted: meta.pending, pending: Set() },
    children' = children, parent' = parent, frozen' = frozen,
  }
  action deliver = all {
    meta.committed != Set() or meta.aborted != Set(),
    parent' = { ...parent, mode: if (meta.committed != Set()) "retired" else "active" },
    children' = children, meta' = meta, frozen' = frozen,
  }
  action timeout = all {
    parent.mode == "frozen",
    parent' = if (fault == "selfResume") { ...parent, mode: "active" } else parent,
    children' = children, meta' = meta, frozen' = frozen,
  }
  action step = any {
    drain, freeze, abortSplit, deliver, timeout,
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
  val historyAndClockPreserved = meta.committed.forall(i => sides.forall(k => {
    val child = children.get(i).get(k)
    and {
      child.floor == 1, child.clock >= frozen.h, child.seq == frozen.f,
      child.data == sst.union(parent.wal).filter(v => v.key == k and v.c >= 1),
    }
  }))
  val safe = singleOwner and zeroLiveStateMoved and historyAndClockPreserved
  val noCommit = not(parent.mode == "retired" and frozen.f == 4 and parent.issued.contains(0))
  val noResume = not(meta.aborted != Set() and frozen.f > 0 and parent.seq > frozen.f)
}

module q3_split_lr_cutover {
  import cutover(fault = "none").*
  run commitTest = init.then(reserve(1)).then(hydrate(1, 1)).then(prepare(0)).then(resolve(0, true))
    .then(prepare(2)).then(resolve(2, true)).then(hydrate(1, 2))
    .then(catchUp(1, 1)).then(catchUp(1, 2)).then(prepare(1)).then(drain)
    .then(resolve(1, true)).then(freeze).then(catchUp(1, 2)).then(catchUp(1, 1))
    .then(confirm(1, 2)).then(confirm(1, 1)).then(publish(1)).then(timeout)
    .expect(safe and parent.mode == "frozen").then(deliver).expect(safe and not(noCommit))
  run abortTest = init.then(reserve(1)).then(hydrate(1, 1)).then(hydrate(1, 2))
    .then(drain).then(freeze).then(timeout).then(abortSplit).then(deliver)
    .then(prepare(2)).then(resolve(2, true)).expect(safe and not(noResume))
}
module q3_red_parent_self_unfence { import cutover(fault = "selfResume").* }
module q3_red_drain_skips_read_intent { import cutover(fault = "skipRead").* }
module q3_red_no_clock_inherit { import cutover(fault = "noClock").* }
module q3_red_no_history_sst { import cutover(fault = "latestOnly").* }
module q3_red_duplicate_split { import cutover(fault = "duplicate").* }
