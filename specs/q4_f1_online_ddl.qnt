// I4 (MetaDO、Worker、backfill)。カタログの内容は epoch だけで決まり、公開後は変えない。
// DML は Q2 により確定時に原子的とみなし、どの epoch の版で書込集合を作ったかだけを追う。
module ddl {
  const fault: str
  pure val workers = Set(1, 2)
  pure val pks = Set(1, 2)
  pure def values(pk) = if (pk == 1) Set(0, 1, 2) else Set(0, 1)
  type Entry = { table: int, pk: int, v: int }
  // born は書き手が意図した表の世代。実装は持たない照合用の印で、tableId とは独立に付ける。
  type Row = { table: int, pk: int, v: int, born: int }
  // epoch=0 は失効。born=0 は借用中の Worker、それ以外は書込を予約した取引 (v=0 は削除)。
  type Slot = { epoch: int, born: int, pk: int, v: int }
  pure def lease(e: int): Slot = { epoch: e, born: 0, pk: 0, v: 0 }
  pure def entry(r: Row): Entry = { table: r.table, pk: r.pk, v: r.v }

  // epoch 1..5 で世代 1 の表に索引を作る。6 以降は計画ごとに異なる公開済みの変更。
  //   rename:   6 で T を U に改名し、7 で新しい T を作る。
  //   recreate: 6 で DROP と CREATE を同時に公開する。旧表と新表が同じ名前で隣り合う。
  //   index:    6..8 で索引を逆順に外し、8 の公開後に残ったエントリを掃除する。
  //   cancel:   初期状態では選ばない。4 (reorg) の backfill を終えられないと分かった計画の行き先で、
  //             public にはせずに 5..7 で索引を逆順に外し、7 の公開後に掃除する。
  pure val last = Map("rename" -> 7, "recreate" -> 6, "index" -> 8, "cancel" -> 7)
  pure val build = Map(1 -> "absent", 2 -> if (fault == "skip") "write_only" else "delete_only",
                       3 -> "write_only", 4 -> "reorg", 5 -> "public")
  pure val remove = Map(6 -> "write_only", 7 -> "delete_only", 8 -> "absent")
  // reorg と write_only は DML にとって同じなので、取消は公開済みの索引を外す道へ 1 段早く合流する。
  pure def stage(p, e, b) =
    if (b == 2) "public" else if (p == "cancel" and e >= 5) remove.get(e + 1)
    else if (e <= 5) build.get(e) else if (p == "index") remove.get(e) else "public"
  pure def bind(p, e, name) =
    if (e <= 5 or p == "index" or p == "cancel") (if (name == "T") 1 else 0)
    else if (p == "recreate") (if (name == "T") 2 else 0)
    else if (name == "U") 1 else if (e == 7) 2 else 0

  var plan: str
  var epoch: int
  var slots: int -> Slot
  var rows: Set[Row]
  var index: Set[Entry]
  // snap は時刻 S の行、tomb は S より新しい削除が残る索引キー。
  // raced は到達性用。S で読んだ行が全て変わったまま索引を公開できたことを記録する。
  var fill: { taken: bool, snap: Set[Entry], todo: Set[int], tomb: Set[Entry], raced: bool }
  pure val noFill = { taken: false, snap: Set(), todo: Set(), tomb: Set(), raced: false }
  // 外した索引の掃除。todo はまだ読んでいない範囲、fresh は掃除の時刻 sweepTs より新しいエントリ。
  // hit は到達性用で、エントリを実際に消したことを記録する。
  var sweep: { todo: Set[int], fresh: Set[Entry], hit: bool }
  pure val noSweep = { todo: pks, fresh: Set(), hit: false }
  // 再利用する変種も、旧表が残る改名では新しい ID を使う。
  def tableId(b) = if (fault == "reuse" and plan == "recreate") 1 else b

  action setup(p: str): bool = all {
    plan' = p, epoch' = 1, slots' = workers.mapBy(w => lease(1)),
    rows' = Set({ table: 1, pk: 1, v: 1, born: 1 }), index' = Set(), fill' = noFill, sweep' = noSweep,
  }
  action init = {
    nondet p = Set("rename", "recreate", "index").oneOf()
    setup(p)
  }

  // 最新版を借り直す。書込を予約した取引は、元の Worker が消えても epoch の保持者として残る。
  action renew(w: int): bool = all {
    slots.get(w).born == 0, slots' = slots.set(w, lease(epoch)),
    plan' = plan, epoch' = epoch, rows' = rows, index' = index, fill' = fill, sweep' = sweep,
  }
  // 失効後の予約と索引読取は RegionDO の epoch fence が拒否する。
  action expire(w: int): bool = all {
    slots.get(w).born == 0, slots' = slots.set(w, lease(0)),
    plan' = plan, epoch' = epoch, rows' = rows, index' = index, fill' = fill, sweep' = sweep,
  }
  action prepare(w: int, name: str, pk: int, v: int): bool = {
    val e = slots.get(w).epoch
    val b = bind(plan, e, name)
    all {
      e > 0, slots.get(w).born == 0, b > 0, values(pk).contains(v),
      not(workers.exists(o => slots.get(o).born > 0 and slots.get(o).pk == pk and
        tableId(slots.get(o).born) == tableId(b))),
      v > 0 or rows.exists(r => r.table == tableId(b) and r.pk == pk),
      slots' = slots.set(w, { epoch: e, born: b, pk: pk, v: v }),
      plan' = plan, epoch' = epoch, rows' = rows, index' = index, fill' = fill, sweep' = sweep,
    }
  }
  // 行は予約で固定されているので、旧索引キーは確定時の行から求めても同じ。
  // delete_only 以降の削除は、索引エントリがまだ無くても墓標を書く。
  action commit(w: int): bool = {
    val op = slots.get(w)
    val s = stage(plan, op.epoch, op.born)
    val old = rows.filter(r => r.table == tableId(op.born) and r.pk == op.pk)
    val new = if (op.v == 0) Set()
              else Set({ table: tableId(op.born), pk: op.pk, v: op.v, born: op.born })
    val puts = if (s == "absent" or s == "delete_only") Set() else new.map(r => entry(r))
    val dels = if (s == "absent") Set() else old.map(r => entry(r)).exclude(puts)
    all {
      op.born > 0,
      rows' = rows.exclude(old).union(new),
      index' = index.exclude(dels).union(puts),
      fill' = if (fill.taken) { ...fill, tomb: fill.tomb.union(dels).exclude(puts) } else fill,
      sweep' = if (sweeping) { ...sweep, fresh: sweep.fresh.exclude(dels).union(puts) } else sweep,
      slots' = slots.set(w, lease(op.epoch)), plan' = plan, epoch' = epoch,
    }
  }
  action abort(w: int): bool = all {
    slots.get(w).born > 0, slots' = slots.set(w, lease(slots.get(w).epoch)),
    plan' = plan, epoch' = epoch, rows' = rows, index' = index, fill' = fill, sweep' = sweep,
  }

  // reorg の公開時点で delete_only の保持者はいない。S 以後の変更は全て索引にも届く。
  action snapshot = all {
    epoch == 4, not(fill.taken),
    fill' = { ...fill, taken: true, snap: rows.map(r => entry(r)), todo: rows.map(r => r.pk) },
    plan' = plan, epoch' = epoch, slots' = slots, rows' = rows, index' = index, sweep' = sweep,
  }
  // 索引側の Region だけで適用を決める。S の版として書くので、S より新しい墓標には負ける。
  // 再送は epoch 4 が締め切られるまで届きうる。その間は S より新しい墓標を GC できない。実装はさらに早く、
  // 各 Region が epoch 5 を開く時点で backfill を閉じる。取消を知らない協調側の再送もここに含まれる。
  action backfill(pk: int): bool = {
    val found = fill.snap.filter(x => x.pk == pk)
    all {
      fill.taken, found != Set(),
      index' = index.union(if (fault == "clobber") found else found.exclude(fill.tomb)),
      fill' = { ...fill, todo: fill.todo.exclude(Set(pk)) },
      plan' = plan, epoch' = epoch, slots' = slots, rows' = rows, sweep' = sweep,
    }
  }
  // 大きすぎるエントリなど、何度やり直しても書けない行が見つかった。走査を終える前にだけ、途中まで書いた
  // エントリを残したまま向きを変える。
  action cancel = all {
    epoch == 4, plan != "cancel", not(fill.taken and fill.todo == Set()), plan' = "cancel",
    epoch' = epoch, slots' = slots, rows' = rows, index' = index, fill' = fill, sweep' = sweep,
  }

  // 掃除してよいのは、エントリを書く版 (write_only) の保持者が消えた absent の公開後だけ。
  // sweepTs は公開の直前に決まり、それまでに確定した全てのエントリより新しい。
  def unlinked(s) = epoch >= 6 and stage(plan, epoch, 1) == s
  val sweeping = unlinked("absent") or (fault == "sweep" and unlinked("delete_only"))
  // 1 ページ分を読み、生きているエントリへ sweepTs の墓標を書く。sweepTs より新しい版には負ける。
  // 掃除の済んだ範囲への再送は何度でも届くが、読み直しはしない。
  action clean(pk: int): bool = {
    val dead = index.filter(x => x.table == tableId(1) and x.pk == pk).exclude(sweep.fresh)
    all {
      sweeping, index' = index.exclude(dead),
      sweep' = { ...sweep, todo: sweep.todo.exclude(Set(pk)), hit: sweep.hit or dead != Set() },
      plan' = plan, epoch' = epoch, slots' = slots, rows' = rows, fill' = fill,
    }
  }

  val held = workers.map(w => slots.get(w).epoch).filter(e => e > 0)
  // 直前の epoch の保持者が、借用も未決定の書込も含めて消えてから次を公開する。
  // ID を再利用する変種には、再作成時に旧表の行と索引を全て消す有利な仮定を置く。
  action publish = {
    val n = epoch + 1
    val kept = n != 6 or tableId(1) != tableId(2)
    val raced = plan == "rename" and fill.snap.map(x => x.pk) == pks and fill.snap.subseteq(fill.tomb) and
      rows.map(r => (r.pk, r.v)) == Set((1, 2))
    all {
      n <= last.get(plan), held.subseteq(Set(epoch)) or fault == "drift",
      epoch != 4 or plan == "cancel" or (fill.taken and fill.todo == Set()),
      epoch' = n, fill' = if (n == 6) { ...noFill, raced: raced } else fill,
      rows' = if (kept) rows else Set(), index' = if (kept) index else Set(),
      plan' = plan, slots' = slots, sweep' = sweep,
    }
  }
  action step = any {
    snapshot, cancel, publish,
    nondet pk = pks.oneOf()
    any { backfill(pk), clean(pk) },
    nondet w = workers.oneOf()
    any {
      renew(w), expire(w), commit(w), abort(w),
      nondet name = Set("T", "U").oneOf()
      nondet pk = pks.oneOf()
      nondet v = 0.to(2).oneOf()
      prepare(w, name, pk, v),
    },
  }

  val f1WindowSafe = held.union(Set(epoch)).forall(a =>
    held.union(Set(epoch)).forall(b => a - b <= 1))
  // 最新版だけでなく、まだ有効な 1 つ前の版で索引を読む Worker にも正確でなければならない。
  val publicIndexExact = held.union(Set(epoch)).forall(e => Set(1, 2).forall(b =>
    stage(plan, e, b) != "public" or
      index.filter(x => x.table == tableId(b)) ==
        rows.filter(r => r.table == tableId(b)).map(r => entry(r))))
  val noCrossTableCorruption = Set("T", "U").forall(name => {
    val b = bind(plan, epoch, name)
    b == 0 or rows.filter(r => r.table == tableId(b)).forall(r => r.born == b)
  })
  // 索引を外す仕事は、absent を公開して掃除を終えたときに閉じる。1 つ前の delete_only の保持者はまだ残っていて、
  // 後から行を消すことがある。それでもエントリは 1 件も残らず、二度と増えない。
  val closed = unlinked("absent") and sweep.todo == Set()
  val absentIndexEmpty = not(closed) or index.filter(x => x.table == tableId(1)) == Set()
  val safe = f1WindowSafe and publicIndexExact and noCrossTableCorruption and absentIndexEmpty
  // 行 2 の INSERT と DELETE、行 1 の更新、backfill、改名、同名の表の再作成を全て終えた状態。
  val noPublicWithConcurrentDml = not(and {
    fill.raced, plan == "rename", epoch == 7, stage(plan, epoch, 1) == "public",
    index.contains({ table: 1, pk: 1, v: 2 }), index.contains({ table: 2, pk: 1, v: 1 }),
  })
  // 取り消した索引のエントリを実際に消して仕事を閉じた後に、delete_only で予約した DELETE がまだ確定を待つ状態。
  val noCancelledCleanup = not(and {
    plan == "cancel", closed, sweep.hit,
    workers.exists(w => { val op = slots.get(w) and { op.epoch == 6, op.born == 1, op.v == 0 } }),
  })
}

module q4_f1_online_ddl {
  import ddl(fault = "none").*
  // 索引を作る間は 1 が新しい版、2 が 1 つ前の版で書く。改名後は両方の表に書く。
  run renameTest = setup("rename").then(publish).then(renew(1)).then(prepare(1, "T", 2, 1))
    .then(commit(1)).expect(rows.size() == 2 and index == Set())
    .then(renew(2)).then(publish).then(renew(1)).then(prepare(2, "T", 1, 1)).then(commit(2))
    .then(renew(2)).then(publish).then(snapshot).then(prepare(1, "T", 2, 0)).then(commit(1))
    .then(backfill(2)).expect(index == Set()).then(renew(1)).then(backfill(1))
    .then(prepare(2, "T", 1, 2)).then(commit(2)).then(renew(2)).then(publish)
    .then(backfill(1)).then(backfill(2)).expect(safe and index == Set({ table: 1, pk: 1, v: 2 }))
    .then(renew(1)).then(renew(2)).then(publish).then(renew(1)).then(expire(2)).then(publish)
    .then(renew(2)).then(prepare(2, "T", 1, 1)).then(commit(2))
    .then(prepare(1, "U", 2, 1)).then(commit(1))
    .expect(safe and not(noPublicWithConcurrentDml))
  // 旧版の Worker が消えた後も予約は残る。旧表への確定は新しい T に現れない。
  run recreateTest = setup("recreate").then(expire(2)).then(publish).then(renew(1)).then(publish)
    .then(renew(1)).then(publish).then(snapshot).then(backfill(1)).then(renew(1)).then(publish)
    .then(renew(1)).then(prepare(1, "T", 2, 1)).then(publish).then(renew(2))
    .then(prepare(2, "T", 2, 1)).then(commit(2)).then(commit(1))
    .expect(safe and rows.filter(r => r.pk == 2).map(r => (r.table, r.born)) == Set((1, 1), (2, 2)))
  // 索引を外す間、1 つ前の public で読む Worker と、次の版で書く Worker が共存する。
  run dropIndexTest = setup("index").then(expire(2)).then(publish).then(renew(1)).then(publish)
    .then(renew(1)).then(publish).then(snapshot).then(backfill(1)).then(renew(1)).then(publish)
    .then(renew(1)).then(publish).then(renew(2)).then(prepare(2, "T", 1, 2)).then(commit(2))
    .expect(safe and index == Set({ table: 1, pk: 1, v: 2 }))
    .then(renew(1)).then(publish).then(renew(1)).then(prepare(1, "T", 1, 0)).then(commit(1))
    .then(renew(2)).then(publish).expect(safe and rows == Set() and index == Set())
  // write_only の INSERT は delete_only の公開後に確定する。その保持者が消えるまで absent を公開できないので、
  // 掃除は必ずこのエントリを見つける。delete_only の DELETE は、掃除の途中と後に 1 件ずつ確定する。
  run sweepTest = setup("index").then(expire(2)).then(publish).then(renew(1)).then(publish)
    .then(renew(1)).then(publish).then(snapshot).then(backfill(1)).then(renew(1)).then(publish)
    .then(renew(1)).then(publish).then(renew(1)).then(prepare(1, "T", 2, 1)).then(publish)
    .expect(stage(plan, epoch, 1) == "delete_only" and held == Set(6) and not(sweeping))
    .then(commit(1)).then(renew(1)).then(renew(2))
    .then(prepare(1, "T", 1, 0)).then(prepare(2, "T", 2, 0)).then(publish)
    .expect(safe and index.map(x => x.pk) == pks)
    .then(clean(2)).then(commit(1)).then(clean(1)).expect(safe and closed and index == Set())
    .then(commit(2)).then(clean(2)).expect(safe and rows == Set() and index == Set())
  // 行 1 のエントリを書いた後、行 2 のエントリを書けずに取り消す。取消を知らない協調側の再送と、
  // reorg の版の書込が後から届いても、外し終えればエントリは残らない。
  run cancelTest = setup("rename").then(prepare(2, "T", 2, 1)).then(commit(2)).then(expire(2))
    .then(publish).then(renew(1)).then(publish).then(renew(1)).then(publish).then(renew(1))
    .then(snapshot).then(backfill(1)).then(cancel).then(prepare(1, "T", 2, 1)).then(publish)
    .expect(safe and stage(plan, epoch, 1) == "write_only" and index == Set({ table: 1, pk: 1, v: 1 }))
    .then(backfill(1)).then(commit(1)).then(renew(1)).then(publish).expect(not(fill.taken))
    .then(renew(1)).then(renew(2)).then(prepare(2, "T", 1, 0)).then(publish)
    .expect(safe and not(closed) and index.map(x => x.pk) == pks)
    .then(clean(1)).then(clean(2)).expect(safe and not(noCancelledCleanup))
    .then(commit(2)).then(renew(2)).then(prepare(2, "T", 1, 1)).then(commit(2))
    .expect(safe and closed and rows.size() == 2 and index == Set())
}
module q4_red_skip_delete_only { import ddl(fault = "skip").* }
module q4_red_two_step_epoch_drift { import ddl(fault = "drift").* }
module q4_red_backfill_clobbers_delete { import ddl(fault = "clobber").* }
module q4_red_reuse_table_id { import ddl(fault = "reuse").* }
module q4_red_sweep_before_absent { import ddl(fault = "sweep").* }
