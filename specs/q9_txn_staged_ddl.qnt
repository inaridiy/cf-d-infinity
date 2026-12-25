// I2 × I4 (Worker、MetaDO、RegionDO)。明示的な取引の中の DDL。Drizzle の表の作り直しを 1 つの取引として確定する。
//   BEGIN; CREATE N; INSERT INTO N SELECT ... FROM T; DROP T; ALTER N RENAME TO T; COMMIT または ROLLBACK
// 取引の中の DDL は、手元のカタログだけを変える。確定は Q7 の非オンライン DDL と同じ 2PC で、全 Region が予約し、
// 決定が下り、Region ごとに適用し、最後に MetaDO がカタログを公開する。その途中に、他の取引の読み書き、
// もう 1 つの DDL、落とした表の掃除を挟む。もう 1 つの DDL は T の TRIGGER も作るので、W の書く中身が版で変わる。
module stagedDdl {
  const fault: str
  // Region n は、どの表でも pk = n の行を持つ。
  pure val regions = Set(1, 2)
  // 表の名前 T と N が指す tableId。0 は表なし。x はもう 1 つの DDL の成果で、オンライン DDL の 1 段なら -1 になる。
  // 取引なら CREATE TABLE X と「T に 1 行書くたびに X へ 1 行書く」CREATE TRIGGER で、x は X の tableId を表す。
  // その TRIGGER は、表の作り直し M も引き継ぐ (作り直しの手順は、最後に TRIGGER を作り直す)。
  type Catalog = { t: int, n: int, x: int }
  // v=0 は最初からある行、v=3 は取引 W の書込。同じ表と pk に両方あれば、3 の方が新しい版になる。
  type Row = { table: int, pk: int, v: int }

  // epoch ごとのカタログは公開後に変えない。pending は DDL の予約。sweeps は消し終えていない表と Region。
  var meta: { epoch: int, cats: int -> Catalog, nextId: int, pending: Set[int], sweeps: Set[(int, int)] }
  // Region は epoch が [min, max] の要求だけを受け付ける。
  var local: int -> { min: int, max: int }
  var kv: Set[Row]

  // 1 は表の作り直し M、2 はもう 1 つの DDL で、取引内の CREATE TABLE X と CREATE TRIGGER か、F1 のオンライン DDL の 1 段のどちらか。
  // step は M では 1 (CREATE)、2 (DROP)、3 (RENAME) まで済んだこと、オンライン DDL では 1 (fence)、2 (open)。
  // read は T を読み終えた Region と、読んだ行 seen。put は新しい表の行を確定前に書き終えた Region。
  // held は予約した Region、ended は決定を適用した Region。オンライン DDL では ended が段階ごとの応答を表す。
  type Ddl = { state: str, base: int, cat: Catalog, step: int, id: int, read: Set[int], seen: Set[Row],
               put: Set[int], held: Set[int], ended: Set[int], order: int }
  pure val noTable: Catalog = { t: 0, n: 0, x: 0 }
  pure val noDdl: Ddl = { state: "idle", base: 0, cat: noTable, step: 0, id: 0, read: Set(), seen: Set(),
                          put: Set(), held: Set(), ended: Set(), order: 0 }
  var ddl: int -> Ddl
  // 取引 W は T の両方の行を書く (pk=1 は更新、pk=2 は挿入)。名前も TRIGGER も、借りている版のカタログで引く。
  // audit は TRIGGER が書く先の X で、借りている版に TRIGGER がなければ 0 になる。
  var w: { state: str, epoch: int, table: int, audit: int, held: Set[int], order: int }
  // 読取 R は、1 つの版と 1 つの時刻で両方の Region を順に読む。
  var r: { epoch: int, ts: int, visited: Set[int], rows: Set[(int, int)] }
  pure val noRead = { epoch: 0, ts: 0, visited: Set(), rows: Set() }
  pure val noWrite = { state: "idle", epoch: 0, table: 0, audit: 0, held: Set(), order: 0 }

  action init = all {
    meta' = { epoch: 1, cats: Map(1 -> { ...noTable, t: 1 }, 2 -> noTable, 3 -> noTable), nextId: 2,
              pending: Set(), sweeps: Set() },
    local' = regions.mapBy(n => { min: 1, max: 1 }), kv' = Set({ table: 1, pk: 1, v: 0 }),
    ddl' = Map(1 -> noDdl, 2 -> noDdl), w' = noWrite, r' = noRead,
  }
  // 確定した取引の C 順。
  val now = Set(w.order, ddl.get(1).order, ddl.get(2).order).fold(0, (h, c) => if (c > h) c else h)
  val catalog = meta.cats.get(meta.epoch)
  def rowsOf(table, n) = kv.filter(x => x.table == table and x.pk == n)
  // 同じ表と pk では新しい版だけを残す。
  pure def newest(rows) = rows.filter(x => not(rows.exists(y => y.table == x.table and y.pk == x.pk and y.v > x.v)))

  // ---- 取引内の DDL ----

  // 最初の DDL で MetaDO の予約を取り、確定か中止が行き渡るまで放さない。tableId の採番はその場で永続化する。
  action begin(i: int): bool = {
    val id = if (fault == "reuseId") Set(catalog.t, catalog.x).fold(1, (h, c) => if (c > h) c else h) + 1
             else meta.nextId
    val cat = if (i == 1) { ...catalog, n: id } else { ...catalog, x: id }
    all {
      ddl.get(i).state == "idle", meta.pending == Set() or fault == "race",
      ddl' = ddl.set(i, { ...noDdl, state: "open", base: meta.epoch, cat: cat, step: 1, id: id }),
      meta' = leaked(i, cat, { ...meta, nextId: id + 1, pending: meta.pending.union(Set(i)) }),
      local' = if (fault == "leak" and i == 1) regions.mapBy(n => { min: meta.epoch + 1, max: meta.epoch + 1 })
               else local,
      kv' = kv, w' = w, r' = r,
    }
  }
  // 故障時は、手元のカタログを変えるたびに公開する。
  def leaked(i, cat, m) =
    if (fault != "leak" or i != 1) m
    else { ...m, epoch: 2, cats: m.cats.set(2, cat) }
  // INSERT SELECT の読取。読んだ区間は、空の範囲も含めて確定時に検証する。
  action scanOld(n: int): bool = {
    val m = ddl.get(1)
    all {
      m.state == "open", m.step == 1, not(m.read.contains(n)),
      ddl' = ddl.set(1, { ...m, read: m.read.union(Set(n)), seen: m.seen.union(newest(rowsOf(1, n))) }),
      meta' = meta, local' = local, kv' = kv, w' = w, r' = r,
    }
  }
  def copies(n) = ddl.get(1).seen.filter(x => x.pk == n).map(x => { ...x, table: ddl.get(1).id })
  // 大きな表では 1 回の予約に載り切らないので、まだ誰も知らない tableId の行として、確定の前に書いてよい。
  // 送った後に中止されても届くことがある。中止を記録した Region は、以後の書込を断る。
  action putEarly(n: int): bool = {
    val m = ddl.get(1)
    all {
      m.state == "open" or m.state == "aborted" or (fault == "lateWrite" and m.state == "rolledback"),
      m.read.contains(n), not(m.put.contains(n)), not(m.held.contains(n)),
      not(m.ended.contains(n)) or fault == "lateWrite",
      kv' = kv.union(copies(n)), ddl' = ddl.set(1, { ...m, put: m.put.union(Set(n)) }),
      meta' = meta, local' = local, w' = w, r' = r,
    }
  }
  action dropOld = {
    val m = ddl.get(1)
    val cat = { ...m.cat, t: 0 }
    all {
      m.state == "open", m.step == 1, m.read == regions,
      ddl' = ddl.set(1, { ...m, step: 2, cat: cat }), meta' = leaked(1, cat, meta),
      local' = local, kv' = kv, w' = w, r' = r,
    }
  }
  action renameNew = {
    val m = ddl.get(1)
    val cat = { ...m.cat, t: m.id, n: 0 }
    all {
      m.state == "open", m.step == 2,
      ddl' = ddl.set(1, { ...m, step: 3, cat: cat }), meta' = leaked(1, cat, meta),
      local' = local, kv' = kv, w' = w, r' = r,
    }
  }

  // ---- 確定と中止 ----

  // 全ての予約と排他で、自分の版が最新の Region だけが応じる。M は読んだ行が変わっていないことも検証する。
  // 先に書いていない行は、ここで Write-Intent として予約する。
  action prepare(i: int, n: int): bool = {
    val d = ddl.get(i)
    all {
      d.state == "open", d.step == (if (i == 1) 3 else 1), not(d.held.contains(n)),
      local.get(n).max == d.base, not(w.held.contains(n)), not(ddl.get(3 - i).held.contains(n)),
      i == 2 or fault == "noValidate" or newest(rowsOf(1, n)) == d.seen.filter(x => x.pk == n),
      ddl' = ddl.set(i, { ...d, held: d.held.union(Set(n)) }),
      meta' = meta, local' = local, kv' = kv, w' = w, r' = r,
    }
  }
  action decide(i: int): bool = {
    val d = ddl.get(i)
    all {
      d.state == "open", d.held == regions,
      ddl' = ddl.set(i, { ...d, state: "committed", order: now + 1 }),
      meta' = meta, local' = local, kv' = kv, w' = w, r' = r,
    }
  }
  // 利用者の ROLLBACK、検証の失敗、期限切れ、Worker の消失。決定の前ならいつでも起きる。
  action rollback(i: int): bool = {
    val d = ddl.get(i)
    all {
      d.state == "open", ddl' = ddl.set(i, { ...d, state: "aborted" }),
      meta' = meta, local' = local, kv' = kv, w' = w, r' = r,
    }
  }
  // Region ごとに決定を適用する。確定なら 1 つ前の版を締め切る (故障時は、オンライン DDL のように残す)。中止なら予約を解き、遅れて届く書込を断る印を残す。
  action finish(i: int, n: int): bool = {
    val d = ddl.get(i)
    val commit = d.state == "committed"
    all {
      commit or d.state == "aborted", not(d.ended.contains(n)),
      ddl' = ddl.set(i, { ...d, held: d.held.exclude(Set(n)), ended: d.ended.union(Set(n)) }),
      local' = if (commit) local.set(n, { min: if (fault == "triggerOnline" and i == 2) d.base else d.base + 1, max: d.base + 1 })
               else local,
      kv' = if (commit and i == 1 and not(d.put.contains(n))) kv.union(copies(n)) else kv,
      meta' = meta, w' = w, r' = r,
    }
  }
  // 全 Region の適用後に公開し、予約を放す。確定なら落とした表を、中止なら採番した表を掃除の対象に加える。
  // 確定した側の候補は予約の時点のカタログから作ってあり、公開はそれでまるごと置き換える。
  action settle(i: int): bool = {
    val d = ddl.get(i)
    val commit = d.state == "committed"
    val dead = if (not(commit)) d.id else if (i == 1) 1 else 0
    all {
      commit or d.state == "aborted", d.ended == regions,
      meta' = { ...meta, pending: meta.pending.exclude(Set(i)),
        epoch: if (commit) d.base + 1 else meta.epoch,
        cats: if (commit) meta.cats.set(d.base + 1, d.cat) else meta.cats,
        sweeps: if (dead == 0) meta.sweeps else meta.sweeps.union(regions.map(n => (dead, n))) },
      ddl' = ddl.set(i, { ...noDdl, state: if (commit) "done" else "rolledback", id: d.id, order: d.order,
        read: if (fault == "lateWrite") d.read else Set(), seen: if (fault == "lateWrite") d.seen else Set(),
        put: if (fault == "lateWrite") d.put else Set() }),
      local' = local, kv' = kv, w' = w, r' = r,
    }
  }
  action sweep(table: int, n: int): bool = all {
    meta.sweeps.contains((table, n)), meta' = { ...meta, sweeps: meta.sweeps.exclude(Set((table, n))) },
    kv' = kv.exclude(rowsOf(table, n)), ddl' = ddl, local' = local, w' = w, r' = r,
  }

  // ---- オンライン DDL の 1 段 (Q4、Q7)。予約を取らずに進み、Region では DDL の予約にも妨げられない ----

  action startOnline = all {
    ddl.get(2).state == "idle", meta.pending == Set() or fault == "race",
    ddl' = ddl.set(2, { ...noDdl, state: "online", base: meta.epoch, step: 1 }),
    meta' = { ...meta, pending: meta.pending.union(Set(2)) }, local' = local, kv' = kv, w' = w, r' = r,
  }
  action advanceOnline(n: int): bool = {
    val d = ddl.get(2)
    val acks = d.ended.union(Set(n))
    val l = local.get(n)
    val older = (w.held.contains(n) and w.epoch < d.base) or
      (ddl.get(1).held.contains(n) and ddl.get(1).base < d.base)
    all {
      d.state == "online", not(d.ended.contains(n)), not(older),
      local' = local.set(n, if (d.step == 1) { ...l, min: if (l.min < d.base) d.base else l.min }
                            else { ...l, max: if (l.max > d.base) l.max else d.base + 1 }),
      ddl' = ddl.set(2, if (acks == regions and d.step == 1) { ...d, step: 2, ended: Set() }
                        else { ...d, ended: acks }),
      meta' = meta, kv' = kv, w' = w, r' = r,
    }
  }
  // MetaDO の今のカタログのうち、自分の索引の状態だけを変える。
  action publishOnline = {
    val d = ddl.get(2)
    all {
      d.state == "online", d.step == 2, d.ended == regions,
      meta' = { ...meta, pending: meta.pending.exclude(Set(2)), epoch: d.base + 1,
                cats: meta.cats.set(d.base + 1, { ...catalog, x: -1 }) },
      ddl' = ddl.set(2, { ...noDdl, state: "done", id: -1 }), local' = local, kv' = kv, w' = w, r' = r,
    }
  }

  // ---- 他の取引 ----

  def admits(n, e) = local.get(n).min <= e and e <= local.get(n).max
  // 公開済みのどの版を持っていてもよい。古い版を断るのは Region だけとする。中止した取引は何度でもやり直せる。
  action beginWrite(e: int): bool = all {
    w.state == "idle", e <= meta.epoch, meta.cats.get(e).t > 0,
    w' = { ...noWrite, state: "open", epoch: e, table: meta.cats.get(e).t,
           audit: if (meta.cats.get(e).x > 0) meta.cats.get(e).x else 0 },
    meta' = meta, local' = local, kv' = kv, ddl' = ddl, r' = r,
  }
  action prepareWrite(n: int): bool = all {
    w.state == "open", not(w.held.contains(n)), admits(n, w.epoch),
    not(Set(1, 2).exists(i => ddl.get(i).held.contains(n))),
    w' = { ...w, held: w.held.union(Set(n)) }, meta' = meta, local' = local, kv' = kv, ddl' = ddl, r' = r,
  }
  action decideWrite(commit: bool): bool = all {
    w.state == "open", not(commit) or w.held == regions,
    w' = if (commit) { ...w, state: "committed", order: now + 1 } else noWrite,
    meta' = meta, local' = local, kv' = kv, ddl' = ddl, r' = r,
  }
  def written(n) = Set(w.table, w.audit).filter(t => t > 0).map(t => { table: t, pk: n, v: 3 })
  action finishWrite(n: int): bool = all {
    w.state == "committed", w.held.contains(n), kv' = kv.union(written(n)),
    w' = { ...w, held: w.held.exclude(Set(n)) }, meta' = meta, local' = local, ddl' = ddl, r' = r,
  }

  // 時刻は最初に触れた時点で決める。その時刻までに確定した書込の予約が残っていれば、適用されるまで待つ。
  // DDL の予約は T の行への Write-Intent を持たないので、読取を妨げない。
  action readRow(e: int, n: int): bool = {
    val ts = if (r.visited == Set()) now else r.ts
    val seen = newest(rowsOf(meta.cats.get(e).t, n).filter(x => x.v == 0 or w.order <= ts))
    all {
      e <= meta.epoch, r.visited == Set() or r.epoch == e, not(r.visited.contains(n)), admits(n, e),
      not(w.state == "committed" and w.order <= ts and w.held.contains(n)),
      r' = { epoch: e, ts: ts, visited: r.visited.union(Set(n)), rows: r.rows.union(seen.map(x => (x.pk, x.v))) },
      meta' = meta, local' = local, kv' = kv, ddl' = ddl, w' = w,
    }
  }
  action endRead = all {
    r.visited != Set(), r' = noRead, meta' = meta, local' = local, kv' = kv, ddl' = ddl, w' = w,
  }

  action step = any {
    dropOld, renameNew, startOnline, publishOnline, endRead, decideWrite(true), decideWrite(false),
    nondet i = Set(1, 2).oneOf()
    any {
      begin(i), decide(i), rollback(i), settle(i),
      nondet n = regions.oneOf()
      any { prepare(i, n), finish(i, n) },
    },
    nondet n = regions.oneOf()
    any {
      scanOld(n), putEarly(n), advanceOnline(n), prepareWrite(n), finishWrite(n),
      nondet e = 1.to(3).oneOf()
      readRow(e, n),
      nondet table = 1.to(3).oneOf()
      sweep(table, n),
    },
    nondet e = 1.to(3).oneOf()
    beginWrite(e),
  }

  // ---- 不変条件 ----

  pure val both = Set(1, 2)
  // C が ts 以下の取引だけを実行した後の T の内容。M は中身を変えない。
  def truth(ts) = if (w.order > 0 and w.order <= ts) Set((1, 3), (2, 3)) else Set((1, 0))
  // どの版のカタログでも T が引け、作りかけの N は見えない。読取は、その版の T を欠けずに読む。公開中のカタログは、
  // 終わった DDL の成果を全て含み、終わっていない DDL の成果を含まない。X には TRIGGER の行しかない。
  val atomicSchemaAndData = and {
    1.to(meta.epoch).forall(e => meta.cats.get(e).t > 0 and meta.cats.get(e).n == 0),
    r.rows == truth(r.ts).filter(x => r.visited.contains(x._1)),
    catalog.t == (if (ddl.get(1).state == "done") ddl.get(1).id else 1),
    catalog.x == (if (ddl.get(2).state == "done") ddl.get(2).id else 0), 
    kv.forall(x => x.table != catalog.x or (x.v == 3 and w.audit == catalog.x)),
  }
  // 決定前か中止した取引の tableId は、公開済みのどの版からも引けない。
  val noUncommittedVisibility = both.forall(i => ddl.get(i).order > 0 or ddl.get(i).state == "done" or
    1.to(meta.epoch).forall(e => {
      val c = meta.cats.get(e)
      ddl.get(i).id == 0 or not(Set(c.t, c.n, c.x).contains(ddl.get(i).id))
    }))
  // 決定前の取引は、自分が先に書いた行だけを新しい表から読む。
  val readYourOwnDdl = {
    val m = ddl.get(1)
    m.state != "open" or kv.filter(x => x.table == m.id) == m.put.map(n => copies(n)).flatten()
  }
  // 今の T は、確定した全ての書込を含む。M の決定後は新しい表が T になる。適用待ちの分は解決してから比べる。
  val serializableMigration = {
    val m = ddl.get(1)
    val table = if (m.order > 0) m.id else 1
    val waiting = (if (w.state == "committed") w.held.map(n => written(n)).flatten() else Set())
      .union(if (m.state == "committed") m.held.filter(n => not(m.put.contains(n))).map(n => copies(n)).flatten()
             else Set())
    newest(kv.union(waiting).filter(x => x.table == table)).map(x => (x.pk, x.v)) == truth(now)
  }
  // 終わった DDL は予約を残さない。tableId は中止しても使い回さない。どの版からも引けない表の行は、
  // 終わっていない DDL のものか、掃除を待つものに限る。
  val cleanRollback = and {
    meta.pending.forall(i => not(Set("done", "rolledback").contains(ddl.get(i).state))),
    ddl.get(1).id == 0 or ddl.get(1).id != ddl.get(2).id,
    kv.forall(x => x.table == catalog.t or x.table == catalog.x or meta.sweeps.contains((x.table, x.pk)) or
      both.exists(i => ddl.get(i).id == x.table and not(Set("done", "rolledback").contains(ddl.get(i).state)))),
  }
  // TRIGGER を作った後に確定した W は、書いた行の全てについて X の行を伴う。それより前に確定した W は 1 行も伴わない。
  // 欠けた行を後から補う仕組みはないので、適用待ちの分を解決すれば、どの時点でもちょうどこうなっていなければならない。
  val triggerComplete = {
    val d = ddl.get(2)
    val fired = 0 < d.order and d.order < w.order
    val waiting = if (w.state == "committed") w.held.map(n => written(n)).flatten() else Set()
    d.id <= 0 or kv.union(waiting).filter(x => x.table == d.id).map(x => x.pk) == (if (fired) regions else Set())
  }
  // 1 つの epoch を公開する DDL は 1 つだけ。Region の版は公開中の版より 1 つまで先に進み、戻らない。
  val schemaMonotonic = and {
    meta.epoch == 1 + both.filter(i => ddl.get(i).state == "done").size(),
    regions.forall(n => local.get(n).min <= local.get(n).max and
      meta.epoch <= local.get(n).max and local.get(n).max <= meta.epoch + 1),
  }
  val safe = and {
    atomicSchemaAndData, noUncommittedVisibility, readYourOwnDdl, serializableMigration, cleanRollback,
    schemaMonotonic, triggerComplete,
  }
  // W の書込を引き継いだ表へ作り直し、新しい版の読取が両方の行を読み、旧表の掃除とオンライン DDL も終えた状態。
  val noMigration = not(and {
    ddl.get(1).state == "done", 0 < w.order, w.order < ddl.get(1).order, w.held == Set(), meta.epoch == 3,
    ddl.get(2).state == "done", catalog.x == -1, r.epoch == 3, r.visited == regions, meta.sweeps == Set(),
    not(kv.exists(x => x.table == 1)),
  })
  // 新しい表に書いた後で ROLLBACK し、その行が残っているうちに、次の取引内 DDL が別の tableId で確定し、
  // 新しい版で始めた W も T に書き終えた状態。
  val noRollback = not(and {
    ddl.get(1).state == "rolledback", kv.exists(x => x.table == 2), ddl.get(2).state == "done", catalog.x == 3,
    w.order > ddl.get(2).order, w.epoch == 2, w.held == Set(),
  })
  // TRIGGER を作った後に W が書き、その行と X の行を残したまま、T を作り直した状態。
  val noTrigger = not(and {
    ddl.get(2).state == "done", 0 < ddl.get(2).order, ddl.get(2).order < w.order, w.order < ddl.get(1).order,
    ddl.get(1).state == "done", regions.forall(n => kv.contains({ table: catalog.x, pk: n, v: 3 })),
  })
}
module q9_txn_staged_ddl {
  import stagedDdl(fault = "none").*
  action commitAll(i: int): bool =
    prepare(i, 1).then(prepare(i, 2)).then(decide(i)).then(finish(i, 1)).then(finish(i, 2)).then(settle(i))
  action writeAll(e: int): bool =
    beginWrite(e).then(prepareWrite(1)).then(prepareWrite(2)).then(decideWrite(true))
      .then(finishWrite(1)).then(finishWrite(2))
  // 片方の行は確定前に書き、もう片方は予約と一緒に書く。適用の途中で古い版の読取が続いても、作り直す前の T を
  // 欠けずに読む。公開後は新しい版だけが通り、掃除とオンライン DDL が並行して進む。
  run migrationTest = init.then(beginWrite(1)).then(begin(1)).then(prepareWrite(2)).then(prepareWrite(1))
    .then(decideWrite(true)).then(finishWrite(2)).then(finishWrite(1)).then(scanOld(2)).then(scanOld(1))
    .then(putEarly(1)).then(dropOld).then(renameNew).expect(safe and catalog == { t: 1, n: 0, x: 0 })
    .then(prepare(1, 2)).then(prepare(1, 1)).then(decide(1)).then(readRow(1, 2)).then(finish(1, 2))
    .then(readRow(1, 1)).expect(safe and r.rows == Set((1, 3), (2, 3)) and not(admits(2, 1)))
    .then(endRead).then(finish(1, 1)).then(settle(1)).expect(safe and catalog == { t: 2, n: 0, x: 0 })
    .then(startOnline).then(sweep(1, 1)).then(advanceOnline(1)).then(advanceOnline(2)).then(advanceOnline(2))
    .then(sweep(1, 2)).then(advanceOnline(1)).then(publishOnline).then(readRow(3, 1)).then(readRow(3, 2))
    .expect(safe and not(noMigration))
  // 新しい表に書いた後で中止する。Region 1 が中止を記録した後に、Region 2 へ遅れた書込が届く。
  // 次の DDL は別の tableId を使い、残った行は掃除で消える。
  run rollbackTest = init.then(begin(1)).then(scanOld(1)).then(scanOld(2)).then(putEarly(1)).then(dropOld)
    .then(renameNew).then(prepare(1, 1)).then(rollback(1)).then(finish(1, 1)).then(putEarly(2)).then(finish(1, 2))
    .expect(meta.pending == Set(1)).then(settle(1)).expect(safe and catalog == { t: 1, n: 0, x: 0 })
    .then(begin(2)).then(commitAll(2)).then(writeAll(2)).expect(safe and not(noRollback))
    .then(sweep(2, 2)).then(sweep(2, 1)).then(readRow(2, 1)).then(readRow(2, 2))
    .expect(safe and r.rows == Set((1, 3), (2, 3)) and kv.forall(x => Set(1, 3).contains(x.table)))
  // 読み終えた範囲が変わった後では、M は予約できない。空だった範囲への挿入も同じ。
  run conflictTest = init.then(begin(1)).then(scanOld(1)).then(scanOld(2)).then(dropOld).then(renameNew)
    .then(writeAll(1)).expect(safe).then(prepare(1, 2).fail())
  // M の確定後に、古い版で T を引いた取引は予約できない。新しい版でやり直せば、作り直した表に書く。
  run staleWriteTest = init.then(begin(1)).then(scanOld(1)).then(scanOld(2)).then(dropOld).then(renameNew)
    .then(beginWrite(1)).then(commitAll(1)).expect(not(admits(1, w.epoch)) and not(admits(2, w.epoch)))
    .then(decideWrite(false)).then(writeAll(2)).expect(safe and w.table == 2)
  // CREATE TRIGGER の後では、TRIGGER を知らない版で始めた取引は予約できない。新しい版でやり直せば、X にも書く。
  // CREATE TRIGGER より先に予約した取引は、DDL の予約を待たせ、先に確定するので、X に書かなくてよい。
  run triggerTest = init.then(begin(2)).then(beginWrite(1)).then(commitAll(2))
    .expect(not(admits(1, w.epoch)) and not(admits(2, w.epoch))).then(decideWrite(false)).then(writeAll(2))
    .expect(safe and w.audit == 2 and Set(1, 2).forall(n => kv.contains({ table: 2, pk: n, v: 3 })))
  run writeBeforeTriggerTest = init.then(begin(2)).then(beginWrite(1)).then(prepareWrite(1)).then(prepare(2, 2))
    .expect(safe).then(prepare(2, 1).fail())
}
// 取引内の DDL を、確定を待たずにそのつど公開する。
module q9_red_leak_uncommitted_ddl { import stagedDdl(fault = "leak").* }
// INSERT SELECT が読んだ T の区間を、確定時に検証しない。
module q9_red_lost_concurrent_write { import stagedDdl(fault = "noValidate").* }
// MetaDO の予約による排他を外す。Region の予約と版の検査は残してある。
module q9_red_concurrent_ddl_race { import stagedDdl(fault = "race").* }
// tableId を、確定したときにだけ進める。中止した取引の行が次に作る表に現れ、その掃除が次の表の行を消す。
module q9_red_reuse_rolled_back_id { import stagedDdl(fault = "reuseId").* }
// 中止を記録した Region が、遅れて届いた書込を受け付ける。掃除の後に、どの表にも属さない行が残る。
module q9_red_late_staged_write { import stagedDdl(fault = "lateWrite").* }
// CREATE TRIGGER を、1 つ前の版も受け付ける 2 版の窓で公開する。TRIGGER を知らない書込が、その後に確定する。
module q9_red_trigger_online { import stagedDdl(fault = "triggerOnline").* }
