// I4 (MetaDO、Worker、backfill)。カタログの内容は epoch だけで決まり、公開後は変えない。
// DML は Q2 により確定時に原子的とみなし、どの epoch の版で書込集合を作ったかだけを追う。
// ddl は一意でない索引と表の改名・再作成・削除、uniqueDdl は一意索引の作成と削除を扱う。
module phases {
  // epoch 1..5 で索引を作り、6..8 で逆順に外す。作成を取り消すと、public にはせずに 4 (reorg) の次から
  // 外す側へ 1 段早く合流する。reorg と write_only は DML にとって同じなので、段を飛ばしたことにはならない。
  pure val phases = Map(1 -> "absent", 2 -> "delete_only", 3 -> "write_only", 4 -> "reorg", 5 -> "public",
                        6 -> "write_only", 7 -> "delete_only", 8 -> "absent")
  pure def phaseAt(e: int, cancelled: bool): str = phases.get(if (cancelled and e >= 5) e + 1 else e)
}

module ddl {
  import phases.*
  const fault: str
  // online は書込を止めない計画だけ、drop は非オンラインの DROP TABLE と CREATE TABLE だけを調べる。
  const scope: str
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
  //   drop:     5 から始める。6 で DROP TABLE T、7 で新しい T を作る。どちらも Q7 の非オンライン DDL で、
  //             予約が全て決着してから、全 Region が 1 つ前の版を締め切る。確定の時点では行も索引も消さず、
  //             6 の公開後に、後の DDL や DML と並行して少しずつ掃除する。
  pure val last = Map("rename" -> 7, "recreate" -> 6, "index" -> 8, "cancel" -> 7, "drop" -> 7)
  pure def stage(p, e, b) =
    if (b == 2) "public" else if (p == "drop" and e >= 6) "dropped"
    else if (fault == "skip" and e == 2) "write_only"
    else if (e <= 5 or p == "index" or p == "cancel") phaseAt(e, p == "cancel") else "public"
  pure def bind(p, e, name) =
    if (e <= 5 or p == "index" or p == "cancel") (if (name == "T") 1 else 0)
    else if (p == "recreate") (if (name == "T") 2 else 0)
    else if (p == "drop") (if (name == "T" and e == 7) 2 else 0)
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
  // 外した索引か、落とした表の掃除。todo はまだ読んでいない範囲で、1 回に 1 か所を消す。落とした表では行 (d) も
  // 索引 (g) も消す。fresh は掃除の時刻 sweepTs より新しい版。hit は到達性用で、実際に消したことを記録する。
  type Range = { space: str, pk: int }
  var sweep: { todo: Set[Range], fresh: Set[Entry], hit: bool }
  pure def ranges(p) = (if (p == "drop") Set("d", "g") else Set("g"))
    .map(s => pks.map(pk => { space: s, pk: pk })).flatten()
  // 再利用する変種も、旧表が残る改名では新しい ID を使う。
  def tableId(b) = if (fault == "reuse" and (plan == "recreate" or plan == "drop")) 1 else b

  action setup(p: str): bool = {
    val e = if (p == "drop") 5 else 1
    val row = { table: 1, pk: 1, v: 1, born: 1 }
    all {
      plan' = p, epoch' = e, slots' = workers.mapBy(w => lease(e)),
      rows' = Set(row), index' = if (p == "drop") Set(entry(row)) else Set(), fill' = noFill,
      sweep' = { todo: ranges(p), fresh: Set(), hit: false },
    }
  }
  action init = {
    nondet p = (if (scope == "drop") Set("drop") else Set("rename", "recreate", "index")).oneOf()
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
      sweep' = if (not(sweeping)) sweep
        else { ...sweep, fresh: sweep.fresh.exclude(dels).union(puts.filter(x => x.table == tableId(1))) },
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

  // 索引を掃除してよいのは、エントリを書く版 (write_only) の保持者が消えた absent の公開後だけ。
  // sweepTs は公開の直前に決まり、それまでに確定した全てのエントリより新しい。
  // 表は DROP の公開後すぐに掃除できる。その版を知る書込はもう現れないので、sweepTs は DROP の確定時刻でよい。
  def unlinked(s) = epoch >= 6 and stage(plan, epoch, 1) == s
  val sweeping = unlinked("absent") or unlinked("dropped") or (fault == "sweep" and unlinked("delete_only"))
  // 1 ページ分を読み、生きている版へ sweepTs の墓標を書く。sweepTs より新しい版には負ける。
  // 掃除の済んだ範囲への再送は何度でも届くが、読み直しはしない。
  action clean(space: str, pk: int): bool = {
    def old(x) = x.table == tableId(1) and x.pk == pk and not(sweep.fresh.contains(x))
    val deadRows = if (space == "d") rows.filter(r => old(entry(r))) else Set()
    val dead = if (space == "g") index.filter(x => old(x)) else Set()
    all {
      sweeping, ranges(plan).contains({ space: space, pk: pk }),
      rows' = rows.exclude(deadRows), index' = index.exclude(dead),
      sweep' = { ...sweep, todo: sweep.todo.exclude(Set({ space: space, pk: pk })),
                 hit: sweep.hit or dead != Set() or deadRows != Set() },
      plan' = plan, epoch' = epoch, slots' = slots, fill' = fill,
    }
  }

  val held = workers.map(w => slots.get(w).epoch).filter(e => e > 0)
  // 直前の epoch の保持者が、借用も未決定の書込も含めて消えてから次を公開する。
  // 非オンライン DDL は、予約が 1 つもなくなってから公開し、借用中の版を全て失効させる。
  // ID を再利用する変種には、再作成時に旧表の行と索引を全て消す有利な仮定を置く。
  action publish = {
    val n = epoch + 1
    val kept = n != 6 or plan == "drop" or tableId(1) != tableId(2)
    val offline = plan == "drop" and fault != "window"
    val raced = plan == "rename" and fill.snap.map(x => x.pk) == pks and fill.snap.subseteq(fill.tomb) and
      rows.map(r => (r.pk, r.v)) == Set((1, 2))
    all {
      n <= last.get(plan), held.subseteq(Set(epoch)) or fault == "drift" or offline,
      not(offline) or workers.forall(w => slots.get(w).born == 0),
      slots' = if (offline) workers.mapBy(w => lease(0)) else slots,
      epoch != 4 or plan == "cancel" or (fill.taken and fill.todo == Set()),
      epoch' = n, fill' = if (n == 6) { ...noFill, raced: raced } else fill,
      rows' = if (kept) rows else Set(), index' = if (kept) index else Set(),
      plan' = plan, sweep' = sweep,
    }
  }
  action step = any {
    snapshot, cancel, publish,
    nondet pk = pks.oneOf()
    any { backfill(pk), clean("d", pk), clean("g", pk) },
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
  // 落とした表の掃除も同じ。終えた後は行も索引も残らず、同じ名前で作り直した表への書込があっても増えない。
  val droppedTableEmpty = not(unlinked("dropped") and sweep.todo == Set()) or
    rows.map(r => entry(r)).union(index).filter(x => x.table == tableId(1)) == Set()
  val safe = and {
    f1WindowSafe, publicIndexExact, noCrossTableCorruption, absentIndexEmpty, droppedTableEmpty,
  }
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
  // 旧表の行と索引をどちらも一部だけ消した時点で、同じ名前の新しい表の行を更新し終え、次の書込も予約している状態。
  val noDropSweepWithDml = not(and {
    epoch == 7, Set("d", "g").forall(s => sweep.todo.filter(r => r.space == s).size() == 1),
    rows.exists(r => r.born == 1), index.exists(x => x.table == 1), rows.contains({ table: 2, pk: 1, v: 2, born: 2 }),
    workers.exists(w => slots.get(w).born == 2),
  })
}

module q4_f1_online_ddl {
  import ddl(fault = "none", scope = "online").*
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
    .then(clean("g", 2)).then(commit(1)).then(clean("g", 1)).expect(safe and closed and index == Set())
    .then(commit(2)).then(clean("g", 2)).expect(safe and rows == Set() and index == Set())
  // 行 1 のエントリを書いた後、行 2 のエントリを書けずに取り消す。取消を知らない協調側の再送と、
  // reorg の版の書込が後から届いても、外し終えればエントリは残らない。
  run cancelTest = setup("rename").then(prepare(2, "T", 2, 1)).then(commit(2)).then(expire(2))
    .then(publish).then(renew(1)).then(publish).then(renew(1)).then(publish).then(renew(1))
    .then(snapshot).then(backfill(1)).then(cancel).then(prepare(1, "T", 2, 1)).then(publish)
    .expect(safe and stage(plan, epoch, 1) == "write_only" and index == Set({ table: 1, pk: 1, v: 1 }))
    .then(backfill(1)).then(commit(1)).then(renew(1)).then(publish).expect(not(fill.taken))
    .then(renew(1)).then(renew(2)).then(prepare(2, "T", 1, 0)).then(publish)
    .expect(safe and not(closed) and index.map(x => x.pk) == pks)
    .then(clean("g", 1)).then(clean("g", 2)).expect(safe and not(noCancelledCleanup))
    .then(commit(2)).then(renew(2)).then(prepare(2, "T", 1, 1)).then(commit(2))
    .expect(safe and closed and rows.size() == 2 and index == Set())
}
module q4_drop_table_sweep {
  import ddl(fault = "none", scope = "drop").*
  // 旧表への予約が決着してから DROP を公開する。掃除の途中で同じ名前の表を作り、行を更新して消す。
  // 済んだ範囲への再送が後から届いても、新しい表には触れない。
  run dropTableTest = setup("drop").then(prepare(1, "T", 2, 1)).then(commit(1)).then(publish)
    .expect(safe and held == Set() and rows.size() == 2 and index.size() == 2)
    .then(clean("d", 1)).then(clean("g", 2)).then(publish).then(renew(1)).then(renew(2))
    .then(prepare(1, "T", 1, 1)).then(commit(1)).then(prepare(1, "T", 1, 2)).then(commit(1))
    .then(prepare(2, "T", 2, 1)).expect(safe and not(noDropSweepWithDml))
    .then(clean("d", 2)).then(commit(2)).then(clean("g", 1)).then(clean("d", 1))
    .then(prepare(1, "T", 1, 0)).then(commit(1)).then(clean("g", 1))
    .expect(safe and sweep.todo == Set() and rows == Set({ table: 2, pk: 2, v: 1, born: 2 }) and
      index == Set({ table: 2, pk: 2, v: 1 }))
}
module q4_red_skip_delete_only { import ddl(fault = "skip", scope = "online").* }
module q4_red_two_step_epoch_drift { import ddl(fault = "drift", scope = "online").* }
module q4_red_backfill_clobbers_delete { import ddl(fault = "clobber", scope = "online").* }
module q4_red_reuse_table_id { import ddl(fault = "reuse", scope = "online").* }
module q4_red_sweep_before_absent { import ddl(fault = "sweep", scope = "online").* }
// DROP TABLE を F1 の 1 段として公開し、1 つ前の版を締め切らないまま掃除を始める。
module q4_red_drop_in_f1_window { import ddl(fault = "window", scope = "drop").* }
// 掃除が残っているうちに、落とした表の tableId を新しい表に使う。
module q4_red_drop_reuses_table_id { import ddl(fault = "reuse", scope = "drop").* }

// 一意索引 1 本のオンライン作成と、公開後に外すまで。u/ のキーは列の値だけで、pk はエントリの値に入る。
// 1 つのキーを複数の行が取り合うので、ddl の「S の版として書き、S より新しい版には負ける」backfill は使えない。
// 負けた相手が別の行のエントリや、別の行が残した墓標でありうるためである。
module uniqueDdl {
  import phases.*
  const fault: str
  pure val workers = Set(1, 2)
  pure val pks = Set(1, 2)
  // 一意列の値。0 は行なし、エントリなしを表し、どの表でも 0 のまま変えない。NULL は Q5 で扱う。
  pure val vals = Set(1, 2)
  type Row = { pk: int, v: int }
  // epoch=0 は失効。pk=0 は借用中の Worker、それ以外は書込を予約した取引 (v=0 は削除)。
  type Slot = { epoch: int, pk: int, v: int }
  pure def lease(e: int): Slot = { epoch: e, pk: 0, v: 0 }
  pure def enforces(s: str): bool = Set("write_only", "reorg", "public").contains(s)

  var epoch: int
  var cancelled: bool
  var slots: int -> Slot
  var rows: int -> int
  // 一意列の値から pk への写像。墓標と不在は区別しない。両者の違いは fill.page の無効化だけに現れる。
  var entries: int -> int
  // page は読んだ行のうち、読んだ時刻から後に u/ のキーが 1 度も書かれていないもの。todo は済んでいない行。
  var fill: { todo: Set[int], page: Set[Row] }
  // 外した索引の掃除。hit は到達性用で、エントリを実際に消したことを記録する。
  var sweep: { todo: Set[int], hit: bool }
  def stage(e) = phaseAt(e, cancelled)

  action init = all {
    epoch' = 1, cancelled' = false, slots' = workers.mapBy(w => lease(1)),
    rows' = Map(0 -> 0, 1 -> 1, 2 -> 0), entries' = 0.to(2).mapBy(k => 0),
    fill' = { todo: Set(), page: Set() }, sweep' = { todo: vals, hit: false },
  }
  // 最新の版 (e = epoch) を借り直すか、失効させる (e = 0)。
  action renew(w: int, e: int): bool = all {
    slots.get(w).pk == 0, slots' = slots.set(w, lease(e)),
    epoch' = epoch, cancelled' = cancelled, rows' = rows, entries' = entries, fill' = fill, sweep' = sweep,
  }
  // 行を old から v に変える取引が、読んで検証し、予約する u/ のキー。delete_only では旧キーだけになる。
  pure def touched(s, old, v) =
    (if (s == "absent") Set() else if (s == "delete_only") Set(old) else Set(old, v)).exclude(Set(0))
  def locks(w) = {
    val op = slots.get(w)
    if (op.pk == 0) Set() else touched(stage(op.epoch), rows.get(op.pk), op.v)
  }
  // エントリを書く版では、値が変わる行について新しいキーの持ち主を調べ、別の行がいれば制約違反で断る。
  // まだ backfill していない行との重複は、ここでは見えない。
  action prepare(w: int, pk: int, v: int): bool = {
    val s = stage(slots.get(w).epoch)
    val old = rows.get(pk)
    all {
      slots.get(w).epoch > 0, slots.get(w).pk == 0, v > 0 or old > 0,
      workers.forall(o => slots.get(o).pk != pk and locks(o).intersect(touched(s, old, v)) == Set()),
      not(enforces(s)) or v == old or entries.get(v) == 0,
      slots' = slots.set(w, { epoch: slots.get(w).epoch, pk: pk, v: v }),
      epoch' = epoch, cancelled' = cancelled, rows' = rows, entries' = entries, fill' = fill, sweep' = sweep,
    }
  }
  // u/ のキーを書くと、それより前に読んだページの検証は以後必ず落ちる。
  // 故障時は ddl の backfill と同じく新しい版に負け、その行を済んだことにする。
  def overwritten(ks) = {
    val stale = fill.page.filter(x => ks.contains(x.v))
    { page: fill.page.exclude(stale),
      todo: if (fault == "timeOrder") fill.todo.exclude(stale.map(x => x.pk)) else fill.todo }
  }
  // エントリがまだ無い旧キーにも墓標を書く。ただし別の行のエントリがあるキーには触れない。重複した行の片方だけが
  // エントリを持つことがあるためである。delete_only ではこの区別が要らない。消しすぎた分は、後から backfill が書く。
  action commit(w: int): bool = {
    val op = slots.get(w)
    val s = stage(op.epoch)
    val old = rows.get(op.pk)
    def own(k) = entries.get(k) == 0 or entries.get(k) == op.pk
    val puts = Set(op.v).filter(k => k > 0 and enforces(s) and own(k))
    val dels = Set(old).filter(k =>
      k > 0 and (s == "delete_only" or (enforces(s) and k != op.v and (own(k) or fault == "foreign"))))
    all {
      op.pk > 0, slots' = slots.set(w, lease(op.epoch)), rows' = rows.set(op.pk, op.v),
      entries' = 0.to(2).mapBy(k => if (puts.contains(k)) op.pk else if (dels.contains(k)) 0 else entries.get(k)),
      fill' = overwritten(puts.union(dels)), epoch' = epoch, cancelled' = cancelled, sweep' = sweep,
    }
  }
  action abort(w: int): bool = all {
    slots.get(w).pk > 0, slots' = slots.set(w, lease(slots.get(w).epoch)),
    epoch' = epoch, cancelled' = cancelled, rows' = rows, entries' = entries, fill' = fill, sweep' = sweep,
  }

  // reorg の公開後の任意の時刻に 1 行ずつ読む。検証に落ちた行は、済むまで新しい時刻で読み直す。
  // 行が無ければ済んだことにしてよい。以後の INSERT は全て自分でエントリを書く。
  action read(pk: int): bool = {
    val v = rows.get(pk)
    all {
      epoch == 4, fill.todo.contains(pk),
      fill' = if (v == 0) { ...fill, todo: fill.todo.exclude(Set(pk)) }
              else { ...fill, page: fill.page.union(Set({ pk: pk, v: v })) },
      epoch' = epoch, cancelled' = cancelled, slots' = slots, rows' = rows, entries' = entries, sweep' = sweep,
    }
  }
  // u/ の Region だけで閉じる普通の書込。ページを読んだ時刻の後に u/ のキーが変わっていないことを検証し、予約があれば
  // 待ち、新しい確定時刻で書く。行が今もその値かは確かめない。行を変えた DML は、別の行のエントリがある場合を除いて
  // 必ず同じキーを書く。別の行のエントリがあれば、ページを読んだ時刻に 2 行が重複していたことになる。
  // 取消を知らない協調側の要求も、epoch 4 が締め切られるまで届く。
  action install(x: Row): bool = {
    val now = entries.get(x.v)
    val clash = now != 0 and now != x.pk and fault != "timeOrder"
    val done = if (now == x.pk) fill else overwritten(Set(x.v))
    all {
      epoch == 4, fill.page.contains(x),
      workers.forall(w => not(locks(w).contains(x.v))) or fault == "past",
      cancelled' = (cancelled or clash), entries' = if (clash) entries else entries.set(x.v, x.pk),
      fill' = if (clash) fill else { ...done, todo: done.todo.exclude(Set(x.pk)) },
      epoch' = epoch, slots' = slots, rows' = rows, sweep' = sweep,
    }
  }
  val sweeping = epoch >= 6 and stage(epoch) == "absent"
  action clean(k: int): bool = all {
    sweeping, entries' = entries.set(k, 0),
    sweep' = { todo: sweep.todo.exclude(Set(k)), hit: sweep.hit or entries.get(k) != 0 },
    epoch' = epoch, cancelled' = cancelled, slots' = slots, rows' = rows, fill' = fill,
  }
  val held = workers.map(w => slots.get(w).epoch).filter(e => e > 0)
  action publish = {
    val n = epoch + 1
    all {
      n <= (if (cancelled) 7 else 8), held.subseteq(Set(epoch)),
      epoch != 4 or cancelled or fill.todo == Set(),
      epoch' = n, fill' = { todo: if (n == 4) pks else Set(), page: Set() },
      cancelled' = cancelled, slots' = slots, rows' = rows, entries' = entries, sweep' = sweep,
    }
  }
  action step = any {
    publish,
    nondet k = vals.oneOf()
    clean(k),
    nondet pk = pks.oneOf()
    nondet v = vals.oneOf()
    any { read(pk), install({ pk: pk, v: v }) },
    nondet w = workers.oneOf()
    any {
      renew(w, epoch), renew(w, 0), commit(w), abort(w),
      nondet pk = pks.oneOf()
      nondet v = 0.to(2).oneOf()
      prepare(w, pk, v),
    },
  }

  // まだ有効な 1 つ前の版も含め、どこかで public の間は、重複がなく、索引と行が過不足なく一致する。
  // 索引を外し始めた後も、public の版の保持者が残る間は同じ保証が続く。
  def valid(s) = held.union(Set(epoch)).exists(e => stage(e) == s)
  val duplicated = pks.exists(p => pks.exists(q => p < q and rows.get(p) > 0 and rows.get(p) == rows.get(q)))
  val uniqueEnforced = not(valid("public") and duplicated)
  // エントリは、公開の前でも必ず実在する行を指す。重複とみなして断るか取り消すときは、本当に 2 行ある。
  val entriesSound = stage(epoch) == "absent" or
    vals.forall(k => entries.get(k) == 0 or rows.get(entries.get(k)) == k)
  val publicIndexExact = not(valid("public")) or
    (entriesSound and pks.forall(pk => rows.get(pk) == 0 or entries.get(rows.get(pk)) == pk))
  val closed = sweeping and sweep.todo == Set()
  val absentIndexEmpty = not(closed) or vals.forall(k => entries.get(k) == 0)
  val safe = uniqueEnforced and entriesSound and publicIndexExact and absentIndexEmpty
  // 重複で取り消し、途中まで書いたエントリを消し終えても、2 行はそのまま残っている状態。
  val noDuplicateRollback = not(cancelled and closed and sweep.hit and duplicated)
}

module q4_unique_index {
  import uniqueDdl(fault = "none").*
  action lead(n: int): bool = all { epoch == n - 1, publish }
  // 行 1 を読んだ後に、値 1 の持ち主が行 1 から行 2 へ移る。別の pk のエントリがあっても重複ではないので、
  // 取り消さずに読み直して公開する。公開後は、外し始めた後の書込も含めて重複を断り続ける。
  run handoverTest = init.then(renew(2, 0)).then(lead(2)).then(renew(1, 2)).then(lead(3)).then(renew(1, 3))
    .then(lead(4)).then(renew(1, 4)).then(read(1)).then(prepare(1, 1, 2)).then(commit(1))
    .expect(fill.page == Set() and fill.todo == pks).then(prepare(1, 2, 1)).then(commit(1))
    .expect(entries.get(1) == 2 and entries.get(2) == 1).then(read(1)).then(read(2))
    .then(install({ pk: 1, v: 2 })).then(install({ pk: 2, v: 1 })).then(lead(5))
    .expect(safe and not(cancelled)).then(renew(1, 5)).then(lead(6)).then(renew(2, 6))
    .then(prepare(2, 2, 0)).then(commit(2)).then(prepare(1, 2, 1)).then(commit(1))
    .expect(safe and valid("public") and entries.get(1) == 2)
  // 読んだ後に別の行が同じ値で加わり、消えて、もう 1 度加わる。新しい版は別の行の墓標とエントリなので、
  // 負けたことにすると重複を見落とす。読み直せば見つかり、取り消して元に戻す。
  run duplicateTest = init.then(renew(2, 0)).then(lead(2)).then(renew(1, 2)).then(lead(3)).then(renew(1, 3))
    .then(lead(4)).then(read(1)).then(prepare(1, 2, 1)).then(commit(1)).then(prepare(1, 2, 0)).then(commit(1))
    .expect(entries.get(1) == 0 and fill.page == Set()).then(prepare(1, 2, 1)).then(commit(1))
    .then(read(1)).then(install({ pk: 1, v: 1 })).expect(safe and cancelled and duplicated)
    .then(renew(1, 4)).then(lead(5)).then(renew(1, 5)).then(lead(6)).then(renew(1, 6)).then(lead(7))
    .then(clean(1)).then(clean(2)).expect(safe and not(noDuplicateRollback))
  // 作り始める前から 2 行が重複している。先に済んだ行のエントリが、もう 1 行の検証を落とし、読み直すと見つかる。
  run existingDuplicateTest = init.then(prepare(1, 2, 1)).then(commit(1)).then(renew(2, 0)).then(lead(2))
    .then(renew(1, 2)).then(lead(3)).then(renew(1, 3)).then(lead(4)).then(renew(1, 0)).then(read(1)).then(read(2))
    .then(install({ pk: 1, v: 1 })).expect(not(cancelled) and fill.todo == Set(2) and fill.page == Set())
    .then(read(2)).then(install({ pk: 2, v: 1 })).expect(safe and cancelled).then(lead(5)).then(lead(6))
    .then(lead(7)).then(clean(1)).then(clean(2)).expect(safe and not(noDuplicateRollback))
  // 値 1 のエントリは後から入った行 2 のもの。重複していた行 1 を消しても、行 2 のエントリは残す。
  run foreignEntryTest = init.then(renew(2, 0)).then(lead(2)).then(renew(1, 2)).then(lead(3)).then(renew(1, 3))
    .then(lead(4)).then(read(2)).then(prepare(1, 2, 1)).then(commit(1)).then(prepare(1, 1, 0)).then(commit(1))
    .then(read(1)).then(renew(1, 4)).then(lead(5)).expect(safe and entries.get(1) == 2)
}
// 既存の backfill をそのまま使う。読んだ時刻より新しい版があればその行を済んだことにし、古い版は上書きする。
module q4_red_unique_backfill_misses_dup { import uniqueDdl(fault = "timeOrder").* }
// 予約を待たずに過去の時刻で書く。「キーが空いている」と読んだ DML は、その版を検証で見つけられない。
module q4_red_unique_backfill_in_the_past { import uniqueDdl(fault = "past").* }
// 旧キーの墓標を、エントリの持ち主を確かめずに書く。
module q4_red_unique_deletes_foreign_entry { import uniqueDdl(fault = "foreign").* }

// 部分一意索引 1 本のオンライン作成と取消・削除。
// uniqueDdl の各行に述語真偽 p を加える (v=0 は行なしで p=false に正規化)。
// 非一意の部分索引は p=false を「索引から見て行なし」と読めば上の ddl モジュールに帰着する。
module uniquePartialDdl {
  import phases.*
  const fault: str
  pure val workers = Set(1, 2)
  pure val pks = Set(1, 2)
  pure val vals = Set(1, 2)
  type RowState = { v: int, p: bool }
  type FillRow = { pk: int, v: int }
  type Slot = { epoch: int, pk: int, v: int, p: bool }
  pure val absentRow: RowState = { v: 0, p: false }
  pure def lease(e: int): Slot = { epoch: e, pk: 0, v: 0, p: false }
  pure def enforces(s: str): bool = Set("write_only", "reorg", "public").contains(s)
  // 索引に入るキー (0 は非該当または行なし)。
  pure def keyOf(v: int, p: bool): int = if (v > 0 and p) v else 0

  var epoch: int
  var cancelled: bool
  var slots: int -> Slot
  var rows: int -> RowState
  var entries: int -> int
  var fill: { todo: Set[int], page: Set[FillRow] }
  var sweep: { todo: Set[int], hit: bool }
  def stage(e) = phaseAt(e, cancelled)

  action init = all {
    epoch' = 1, cancelled' = false, slots' = workers.mapBy(w => lease(1)),
    rows' = Map(0 -> absentRow, 1 -> { v: 1, p: true }, 2 -> absentRow),
    entries' = 0.to(2).mapBy(k => 0),
    fill' = { todo: Set(), page: Set() }, sweep' = { todo: vals, hit: false },
  }
  action renew(w: int, e: int): bool = all {
    slots.get(w).pk == 0, slots' = slots.set(w, lease(e)),
    epoch' = epoch, cancelled' = cancelled, rows' = rows, entries' = entries, fill' = fill, sweep' = sweep,
  }
  pure def touched(s, oldK, newK) =
    (if (s == "absent") Set() else if (s == "delete_only") Set(oldK) else Set(oldK, newK)).exclude(Set(0))
  def locks(w) = {
    val op = slots.get(w)
    val old = rows.get(op.pk)
    if (op.pk == 0) Set() else touched(stage(op.epoch), keyOf(old.v, old.p), keyOf(op.v, op.p))
  }
  action prepare(w: int, pk: int, v: int, p: bool): bool = {
    val s = stage(slots.get(w).epoch)
    val old = rows.get(pk)
    val oldK = keyOf(old.v, old.p)
    val newK = keyOf(v, p)
    // dml.ts:325 の自己同一キー除外ガード。故障時は old.p を確認せず v == old.v だけでスキップする。
    val sameKeySkip =
      if (s != "public" and fault == "sameValueSkipsCheck") (v == old.v)
      else (newK == oldK)
    all {
      slots.get(w).epoch > 0, slots.get(w).pk == 0,
      v > 0 or not(p),
      v > 0 or old.v > 0,
      workers.forall(o => slots.get(o).pk != pk and locks(o).intersect(touched(s, oldK, newK)) == Set()),
      not(enforces(s)) or newK == 0 or sameKeySkip or entries.get(newK) == 0,
      slots' = slots.set(w, { epoch: slots.get(w).epoch, pk: pk, v: v, p: p }),
      epoch' = epoch, cancelled' = cancelled, rows' = rows, entries' = entries, fill' = fill, sweep' = sweep,
    }
  }
  def overwritten(ks) = {
    val stale = fill.page.filter(x => ks.contains(x.v))
    { page: fill.page.exclude(stale), todo: fill.todo }
  }
  action commit(w: int): bool = {
    val op = slots.get(w)
    val s = stage(op.epoch)
    val old = rows.get(op.pk)
    val oldK = keyOf(old.v, old.p)
    val newK = keyOf(op.v, op.p)
    def own(k) = entries.get(k) == 0 or entries.get(k) == op.pk
    val puts = Set(newK).filter(k => k > 0 and enforces(s) and own(k))
    val skipDel = fault == "writeOnlySkipDel" and (s == "write_only" or s == "reorg") and
      old.p and not(op.p) and op.v == old.v
    val dels = Set(oldK).filter(k =>
      k > 0 and not(skipDel) and (s == "delete_only" or (enforces(s) and k != newK and own(k))))
    all {
      op.pk > 0, slots' = slots.set(w, lease(op.epoch)),
      rows' = rows.set(op.pk, { v: op.v, p: op.p }),
      entries' = 0.to(2).mapBy(k => if (puts.contains(k)) op.pk else if (dels.contains(k)) 0 else entries.get(k)),
      fill' = overwritten(puts.union(dels)), epoch' = epoch, cancelled' = cancelled, sweep' = sweep,
    }
  }
  action abort(w: int): bool = all {
    slots.get(w).pk > 0, slots' = slots.set(w, lease(slots.get(w).epoch)),
    epoch' = epoch, cancelled' = cancelled, rows' = rows, entries' = entries, fill' = fill, sweep' = sweep,
  }
  action read(pk: int): bool = {
    val r = rows.get(pk)
    val include = r.v > 0 and (r.p or fault == "backfillExcluded")
    all {
      epoch == 4, fill.todo.contains(pk),
      fill' = if (not(include)) { ...fill, todo: fill.todo.exclude(Set(pk)) }
              else { ...fill, page: fill.page.union(Set({ pk: pk, v: r.v })) },
      epoch' = epoch, cancelled' = cancelled, slots' = slots, rows' = rows, entries' = entries, sweep' = sweep,
    }
  }
  action install(x: FillRow): bool = {
    val now = entries.get(x.v)
    val clash = now != 0 and now != x.pk
    val done = if (now == x.pk) fill else overwritten(Set(x.v))
    all {
      epoch == 4, fill.page.contains(x),
      workers.forall(w => not(locks(w).contains(x.v))),
      cancelled' = (cancelled or clash), entries' = if (clash) entries else entries.set(x.v, x.pk),
      fill' = if (clash) fill else { ...done, todo: done.todo.exclude(Set(x.pk)) },
      epoch' = epoch, slots' = slots, rows' = rows, sweep' = sweep,
    }
  }
  val sweeping = epoch >= 6 and stage(epoch) == "absent"
  action clean(k: int): bool = all {
    sweeping, entries' = entries.set(k, 0),
    sweep' = { todo: sweep.todo.exclude(Set(k)), hit: sweep.hit or entries.get(k) != 0 },
    epoch' = epoch, cancelled' = cancelled, slots' = slots, rows' = rows, fill' = fill,
  }
  val held = workers.map(w => slots.get(w).epoch).filter(e => e > 0)
  action publish = {
    val n = epoch + 1
    all {
      n <= (if (cancelled) 7 else 8), held.subseteq(Set(epoch)),
      epoch != 4 or cancelled or fill.todo == Set(),
      epoch' = n, fill' = { todo: if (n == 4) pks else Set(), page: Set() },
      cancelled' = cancelled, slots' = slots, rows' = rows, entries' = entries, sweep' = sweep,
    }
  }
  action step = any {
    publish,
    nondet k = vals.oneOf()
    clean(k),
    nondet pk = pks.oneOf()
    nondet v = vals.oneOf()
    any { read(pk), install({ pk: pk, v: v }) },
    nondet w = workers.oneOf()
    any {
      renew(w, epoch), renew(w, 0), commit(w), abort(w),
      nondet pk = pks.oneOf()
      nondet v = 0.to(2).oneOf()
      nondet p = Bool.oneOf()
      prepare(w, pk, v, p),
    },
  }

  def valid(s) = held.union(Set(epoch)).exists(e => stage(e) == s)
  val duplicated = pks.exists(p => pks.exists(q =>
    p < q and keyOf(rows.get(p).v, rows.get(p).p) > 0 and
    keyOf(rows.get(p).v, rows.get(p).p) == keyOf(rows.get(q).v, rows.get(q).p)))
  val uniqueEnforced = not(valid("public") and duplicated)
  val entriesSound = stage(epoch) == "absent" or
    vals.forall(k => entries.get(k) == 0 or
      keyOf(rows.get(entries.get(k)).v, rows.get(entries.get(k)).p) == k)
  val publicIndexExact = not(valid("public")) or
    (entriesSound and pks.forall(pk =>
      keyOf(rows.get(pk).v, rows.get(pk).p) == 0 or
      entries.get(keyOf(rows.get(pk).v, rows.get(pk).p)) == pk))
  val closed = sweeping and sweep.todo == Set()
  val absentIndexEmpty = not(closed) or vals.forall(k => entries.get(k) == 0)
  val safe = uniqueEnforced and entriesSound and publicIndexExact and absentIndexEmpty
  // witness: 同じ値 v を持つ p=true 行と p=false 行が共存したまま public に到達する。
  val noPublicWithFlip = not(stage(epoch) == "public" and not(cancelled) and
    rows.get(1).v > 0 and rows.get(1).v == rows.get(2).v and rows.get(1).p != rows.get(2).p)
  // witness: p=true 同士の重複で取り消し、掃除後に 2 行が残る。
  val noPartialDupCancel = not(cancelled and closed and sweep.hit and duplicated)
}

module q4_unique_partial_index {
  import uniquePartialDdl(fault = "none").*
  action lead(n: int): bool = all { epoch == n - 1, publish }
  // reorg 中に行 1 を読んだ後、行 1 が true->false に反転し、行 2 が同じ v=1 で p=true に入る。
  // 行 1 の墓標で page が無効化され、読み直しで行 1 はスキップされて public に到達する。
  run flipDuringReorgTest = init.then(renew(2, 0)).then(lead(2)).then(renew(1, 2)).then(lead(3))
    .then(renew(1, 3)).then(lead(4)).then(renew(1, 4)).then(read(1))
    .then(prepare(1, 1, 1, false)).then(commit(1))
    .expect(fill.page == Set() and entries.get(1) == 0)
    .then(prepare(1, 2, 1, true)).then(commit(1))
    .expect(entries.get(1) == 2)
    .then(read(1)).then(read(2)).then(install({ pk: 2, v: 1 })).then(lead(5))
    .expect(safe and not(noPublicWithFlip) and entries.get(1) == 2)
  // p=true 同士の重複は cancel され、掃除後に 2 行とも残る。
  run partialDupCancelTest = init.then(prepare(1, 2, 1, true)).then(commit(1))
    .then(renew(2, 0)).then(lead(2)).then(renew(1, 2)).then(lead(3)).then(renew(1, 3))
    .then(lead(4)).then(renew(1, 0)).then(read(1)).then(read(2))
    .then(install({ pk: 1, v: 1 })).then(read(2)).then(install({ pk: 2, v: 1 }))
    .expect(safe and cancelled).then(lead(5)).then(lead(6)).then(lead(7))
    .then(clean(1)).then(clean(2)).expect(safe and not(noPartialDupCancel))
  // write_only 中に同値の p=true 行が既にあるとき、p=false 行の false->true 反転は一意制約で断られる。
  run flipToTrueRejectedTest = init.then(prepare(1, 2, 1, false)).then(commit(1))
    .then(renew(2, 0)).then(lead(2)).then(renew(1, 2)).then(lead(3)).then(renew(1, 3))
    .then(lead(4)).then(renew(1, 4)).then(read(1)).then(install({ pk: 1, v: 1 }))
    .expect(entries.get(1) == 1)
    .then(read(2)).then(lead(5))
    .expect(safe and not(noPublicWithFlip))
}
// backfill が p=false の行を索引に入れてしまう。
module q4_red_partial_backfill_includes_excluded { import uniquePartialDdl(fault = "backfillExcluded").* }
// write_only/reorg 中の true->false 反転で旧エントリの削除を落とす。
module q4_red_partial_write_only_skips_delete_on_flip { import uniquePartialDdl(fault = "writeOnlySkipDel").* }
// dml.ts:325 の自己同一キー除外が old.p を確認せず、false->true の同値反転で一意検査を飛ばす。
module q4_red_partial_same_value_skips_check { import uniquePartialDdl(fault = "sameValueSkipsCheck").* }
