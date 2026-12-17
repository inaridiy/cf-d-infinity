// I2 × I3 × I4。P は x,z を所有し、分割後は L が x、R が z を所有する。Q は y。
// 取引 1 は y を読んで x,y を更新、取引 2 は x を読んで y を更新する。
// 取引 3 は z だけを更新する 1PC で、TxDO を持たない。応答を失った適用の結果は Region だけが知っている。
// 2 つの固定 TxDO の決定・参加者別の適用・応答の間に Split と DDL を挿入する。
// DDL は最大 2 回で、毎回どちらかを選ぶ。非オンラインは全参加者を止めて旧版を残さない。オンラインは F1 の 1 段で、
// 書込を止めずに隣り合う 2 版を共存させる。索引の中身は Q4 で扱い、ここでは受け付ける版の範囲だけを追う。
module system {
  const fault: str
  // standard は常設の検査用。offline はオンライン DDL を除く。wide は DDL の協調側の再開も含む。
  // 以後の動作に影響しない履歴 (再起動の記録と、終わった取引の版や経路) は、standard では残さない。
  const scope: str
  pure val ids = Set(1, 2)
  pure val nodes = Set("P", "L", "R", "Q")
  pure val rowKeys = Set("x", "y", "z")
  type Row = { key: str, writer: int }
  pure def row(k, i) = { key: k, writer: i }
  pure def readKey(i) = if (i == 1) "y" else "x"
  pure def writes(i, k) = k == "y" or (i == 1 and k == "x")
  pure val lastSchema = 3
  type Tx = { state: str, left: str, schema: int, seen: Set[Row], held: Set[str],
              order: int, ack: Set[str], ok: bool }
  pure val fresh = { state: "idle", left: "", schema: 0, seen: Set(), held: Set(),
                     order: 0, ack: Set(), ok: false }
  var tx: int -> Tx
  var db: str -> Set[Row]
  // Region は epoch が [minSchema, schema] の要求だけを受け付ける。meta の同名の組は公開済みのカタログのもの。
  var local: str -> { minSchema: int, schema: int, clock: int }
  // ddl は none、offline、オンラインの段階 (fence、open) のいずれか。acks はその段階の要求に応じた所有者で、
  // 協調側が覚えているのはこれだけ。
  var meta: { split: str, minSchema: int, schema: int, ddl: str, acks: Set[str] }
  // 1PC。ended は各ノードの ended_txns にある取引 3 の確定時刻 (0 はなし)。reply は利用者への応答。
  // stale は照合用で、カタログが締め切った版の書込を適用したことを記録する。
  var single: { ended: str -> int, reply: int, stale: bool }
  // 到達性用。確定後の TxDO 再起動、次いで参加者再起動を記録する。
  var reboot: int
  // 中止を全参加者で終えた取引と、応答済みの取引。読んだ版は serializable の照合に使う。
  def settle(x) = if (scope != "standard" or not(x.ok or (x.state == "abort" and x.held == Set()))) x
    else { ...fresh, state: x.state, order: x.order, ok: x.ok, seen: if (x.ok) x.seen else Set() }

  action init = all {
    tx' = ids.mapBy(i => fresh),
    db' = Map("P" -> Set(row("x", 0), row("z", 0)), "Q" -> Set(row("y", 0)),
              "L" -> Set(), "R" -> Set()),
    local' = nodes.mapBy(n => { minSchema: 1, schema: 1, clock: 0 }),
    meta' = { split: "none", minSchema: 1, schema: 1, ddl: "none", acks: Set() }, reboot' = 0,
    single' = { ended: nodes.mapBy(n => 0), reply: 0, stale: false },
  }

  val splitDone = meta.split == "published" or meta.split == "retired"
  val leftOwner = if (splitDone) "L" else "P"
  val owners = if (splitDone) Set("L", "R", "Q") else Set("P", "Q")
  def participants(i) = Set(tx.get(i).left, "Q")
  def nodeFor(k) = if (k == "y") "Q" else if (k == "z" and splitDone) "R" else leftOwner
  def versions(k) = db.get(nodeFor(k)).filter(v => v.key == k)
  def busy(n) = ids.exists(i => tx.get(i).held.contains(n))
  def accepts(n) = owners.contains(n) and
    (n != "P" or meta.split == "none" or meta.split == "reserved")
  def admits(n, e) = local.get(n).minSchema <= e and e <= local.get(n).schema

  // Worker は公開済みのどの版を持っていてもよい。借用の期限は待ち時間を決めるだけで、断るのは Region である。
  action begin(i: int, e: int): bool = {
    val k = readKey(i)
    all {
      tx.get(i).state == "idle", meta.split != "frozen", not(busy(nodeFor(k))),
      e <= meta.schema, admits(nodeFor(k), e),
      tx' = tx.set(i, { ...fresh, state: "open", left: leftOwner, schema: e, seen: versions(k) }),
      db' = db, meta' = meta, local' = local, reboot' = reboot, single' = single,
    }
  }
  // ここでは各ノード上で少なくとも一方が書き手。Q2 の区間検証を読んだ版集合の一致に縮約。
  action prepare(i: int, n: str): bool = {
    val x = tx.get(i)
    val k = readKey(i)
    all {
      x.state == "open", participants(i).contains(n), accepts(n), meta.ddl != "offline",
      admits(n, x.schema), not(busy(n)),
      nodeFor(k) != n or versions(k) == x.seen,
      tx' = tx.set(i, { ...x, held: x.held.union(Set(n)) }),
      db' = db, meta' = meta, local' = local, reboot' = reboot, single' = single,
    }
  }
  // 両者が Q に書くため C 順は決定順と同じ。
  action decide(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "open", x.held == participants(i),
      tx' = tx.set(i, { ...x, state: "committed", order: if (tx.get(3 - i).order > 0) 2 else 1 }),
      db' = db, meta' = meta, local' = local, reboot' = reboot, single' = single,
    }
  }

  // 未決定時の障害・失敗は presumed abort。決定後は揮発性の確認だけ失い再送する。
  action recoverTx(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "open" or (x.state == "committed" and not(x.ok)),
      tx' = tx.set(i, settle({ ...x, state: if (x.state == "open") "abort" else x.state, ack: Set() })),
      reboot' = if (scope != "standard" and i == 1 and x.ack != Set() and reboot == 0) 1 else reboot,
      db' = db, meta' = meta, local' = local, single' = single,
    }
  }
  // Region 再起動で送信中の応答が消える場合。intent・適用結果・凍結は永続。
  action restart(n: str): bool = all {
    tx' = ids.mapBy(i => {
      val x = tx.get(i)
      if (x.ok) x else { ...x, ack: x.ack.exclude(Set(n)) }
    }),
    reboot' = if (reboot == 1 and tx.get(1).held.contains(n)) 2 else reboot,
    db' = db, meta' = meta, local' = local, single' = single,
  }
  // RPC は任意順。初回は intent のある元の参加者でのみ適用可能。
  // 同一 ID の再送は過去の適用結果への照会に縮約し、行を書き戻さない。結果ごと削除された P の分は、
  // MetaDO の退役記録が代わりになる。Drain が P の予約を全て解決してから凍結するので、退役は適用済みを意味する。
  action finish(i: int, n: str): bool = {
    val x = tx.get(i)
    val k = if (n == "Q") "y" else "x"
    val first = x.held.contains(n)
    val commit = x.state == "committed"
    all {
      (commit and not(x.ok)) or (x.state == "abort" and first),
      participants(i).contains(n),
      not(first) or (owners.contains(n) and (n != "P" or meta.split != "frozen")),
      tx' = tx.set(i, settle({ ...x, held: x.held.exclude(Set(n)),
                               ack: if (commit) x.ack.union(Set(n)) else x.ack })),
      db' = if (first and commit and writes(i, k)) db.set(n, db.get(n).union(Set(row(k, i)))) else db,
      local' = if (first and commit and local.get(n).clock < x.order)
        local.set(n, { ...local.get(n), clock: x.order }) else local,
      meta' = meta, reboot' = reboot, single' = single,
    }
  }
  action reply(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "committed", x.ack == participants(i), not(x.ok),
      tx' = tx.set(i, settle({ ...x, ok: true })),
      db' = db, meta' = meta, local' = local, reboot' = reboot, single' = single,
    }
  }

  // 1PC の適用。行と確定結果を同じトランザクションで残す。確定時刻は適用のたびに新しく発行される。
  // 再送先に結果がなければ未適用と区別できず、同じ取引がもう一度ここを通る。読取の検証で競合として断っても、
  // 利用者は失敗とみなして実行し直すので、適用が 2 回になることは変わらない。
  action commitOne(n: str, e: int): bool = {
    val c = versions("z").size()
    all {
      single.reply == 0, single.ended.get(n) == 0, nodeFor("z") == n, accepts(n), meta.ddl != "offline",
      e <= meta.schema, admits(n, e),
      db' = db.set(n, db.get(n).union(Set(row("z", 2 + c)))),
      single' = { ...single, ended: single.ended.set(n, c), stale: single.stale or e < meta.minSchema },
      tx' = tx, meta' = meta, local' = local, reboot' = reboot,
    }
  }
  // 適用の応答、または同じ ID の再送への応答。P は Drain・凍結中も削除されるまで答え、その後は子が答える。
  action answerOne(n: str): bool = all {
    single.reply == 0, single.ended.get(n) > 0, n == "P" or owners.contains(n),
    single' = { ...single, reply: single.ended.get(n) },
    tx' = tx, db' = db, meta' = meta, local' = local, reboot' = reboot,
  }

  // Q3 の予約から最終差分取込まで。親の intent は子にコピーしない。予約を断るのは非オンライン DDL だけで、
  // オンライン DDL は Split のどの時点とも並行して進む。子は予約時の epoch で作られる。
  action reserve = {
    val born = { minSchema: meta.schema, schema: meta.schema, clock: 0 }
    all {
      meta.split == "none", meta.ddl != "offline",
      meta' = { ...meta, split: "reserved" }, local' = local.set("L", born).set("R", born),
      tx' = tx, db' = db, reboot' = reboot, single' = single,
    }
  }
  action drain = all {
    meta.split == "reserved", meta' = { ...meta, split: "draining" },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }
  // 凍結した親は fence も open も受けないので、この時点の時計と版の範囲が最終値になる。両方の子がそのまま継ぐ。
  action freeze = all {
    meta.split == "draining", not(busy("P")) or fault == "moveLive",
    meta' = { ...meta, split: "frozen" },
    db' = db.set("L", db.get("P").filter(v => v.key == "x"))
            .set("R", db.get("P").filter(v => v.key == "z")),
    local' = Set("L", "R").fold(local, (m, n) => m.set(n,
      if (fault == "loseWindow" or fault == "overlap") { ...m.get(n), clock: m.get("P").clock } else m.get("P"))),
    // .sst と WAL に載った取引 ID から、両方の子が確定結果を引き継ぐ。
    single' = if (fault == "lostOutcome") single else
      { ...single, ended: single.ended.set("L", single.ended.get("P")).set("R", single.ended.get("P")) },
    tx' = tx, reboot' = reboot,
  }
  action publish = all {
    meta.split == "frozen", meta' = { ...meta, split: "published" },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }

  // 退役の通知は公開の後に遅れて届く。deleteAll() は行も確定結果も消す。
  action retire = all {
    meta.split == "published", meta' = { ...meta, split: "retired" },
    db' = if (fault == "stale") db else db.set("P", Set()),
    single' = { ...single, ended: single.ended.set("P", 0) },
    tx' = tx, local' = local, reboot' = reboot,
  }

  // 非オンライン DDL。新規 prepare を止め、旧 epoch の既存参加者が全て解決してから、所有者ごと旧版を締め切る。
  // 予約中の Split とも、オンライン DDL とも排他にする。
  action startDDL = all {
    meta.schema < lastSchema, meta.ddl == "none",
    meta.split == "none" or splitDone or fault == "overlap",
    meta' = { ...meta, ddl: "offline" },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }
  action commitDDL = {
    val e = meta.schema + 1
    all {
      meta.ddl == "offline", nodes.forall(n => not(busy(n))),
      local' = nodes.mapBy(n =>
        if (owners.contains(n)) { ...local.get(n), minSchema: e, schema: e } else local.get(n)),
      meta' = { ...meta, ddl: "none", minSchema: e, schema: e },
      tx' = tx, db' = db, reboot' = reboot, single' = single,
    }
  }

  // オンライン DDL の 1 段。E = meta.schema から E + 1 へ、次の順で進む。要求は 1 Region ずつ届く。
  //   fence:   E より前の版を締め切らせる。受付済みの予約が残る Region は、まだ応じたことにならない。
  //   open:    全区間が fence に応じた後、E + 1 を開かせる。E の書込はその間も受け付ける。
  //   advance: 全区間が open に応じた後、カタログを公開する。
  // 応答は「以後ずっと成り立つこと」だけを伝えるので、P の応答は、後から P に代わる L と R の分も兼ねる。
  // 経路が変わっても、協調側は届いていない区間だけを送り直し、子の状態を確かめ直しはしない。
  pure def covers(s) = s.contains("Q") and (s.contains("P") or Set("L", "R").subseteq(s))
  def reachable(n) = owners.contains(n) and (n != "P" or meta.split != "frozen")
  def olderIntent(n, e) = ids.exists(i => tx.get(i).held.contains(n) and tx.get(i).schema < e)
  action startOnline = all {
    scope != "offline", meta.schema < lastSchema, meta.ddl == "none", meta' = { ...meta, ddl: "fence" },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }
  action fence(n: str): bool = {
    val e = meta.schema
    val l = local.get(n)
    val acks = if (olderIntent(n, e)) meta.acks else meta.acks.union(Set(n))
    all {
      meta.ddl == "fence", reachable(n), e <= l.schema,
      local' = local.set(n, { ...l, minSchema: if (l.minSchema < e) e else l.minSchema }),
      meta' = if (covers(acks)) { ...meta, ddl: "open", acks: Set() } else { ...meta, acks: acks },
      tx' = tx, db' = db, reboot' = reboot, single' = single,
    }
  }
  action open(n: str): bool = {
    val e = meta.schema
    val l = local.get(n)
    all {
      meta.ddl == "open", reachable(n), l.schema > e or (l.minSchema == e and not(olderIntent(n, e))),
      local' = local.set(n, { ...l, schema: if (l.schema > e) l.schema else e + 1 }),
      meta' = { ...meta, acks: meta.acks.union(Set(n)) },
      tx' = tx, db' = db, reboot' = reboot, single' = single,
    }
  }
  action advance = all {
    meta.ddl == "open", covers(meta.acks),
    meta' = { ...meta, ddl: "none", acks: Set(), minSchema: meta.schema, schema: meta.schema + 1 },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }
  // 協調側が消えるか応答を失うと、集めた応答を忘れて fence からやり直す。応じた Region への再送は何も変えないので、
  // 到達する所有者とカタログの状態は、応答を失わない実行と同じになる。
  action recoverDDL = all {
    scope == "wide", meta.ddl == "fence" or meta.ddl == "open",
    meta' = { ...meta, ddl: "fence", acks: Set() },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }

  action step = any {
    reserve, drain, freeze, publish, retire, startDDL, commitDDL, startOnline, advance, recoverDDL,
    nondet n = nodes.oneOf()
    any {
      restart(n), answerOne(n), fence(n), open(n),
      nondet e = 1.to(lastSchema).oneOf()
      commitOne(n, e),
    },
    nondet i = ids.oneOf()
    any {
      decide(i), recoverTx(i), reply(i),
      nondet e = 1.to(lastSchema).oneOf()
      begin(i, e),
      nondet n = Set("P", "L", "Q").oneOf()
      any { prepare(i, n), finish(i, n) },
    },
  }

  // 読んだ版集合が逐次実行の全先行書込と一致する。適用中の物理配置には依存しない。
  val serializable = ids.forall(i => {
    val x = tx.get(i)
    val k = readKey(i)
    val prior = ids.filter(j => tx.get(j).order > 0 and tx.get(j).order < x.order and writes(j, k))
    x.order == 0 or x.seen == Set(row(k, 0)).union(prior.map(j => row(k, j)))
  })
  // 片側適用中も、未適用の確定書込には解決可能な元の参加者が必要。
  // 1PC は Split を跨いで再送しても高々 1 回だけ適用され、応答は最初の適用の確定時刻になる。
  val atomicOutcome = versions("z").size() <= 2 and
    (single.reply == 0 or (single.reply == 1 and versions("z").contains(row("z", 3)))) and ids.forall(i => {
    val x = tx.get(i)
    Set("x", "y").forall(k => {
      val n = if (k == "y") "Q" else x.left
      val applied = versions(k).contains(row(k, i))
      if (x.order == 0 or not(writes(i, k))) not(applied)
      else if (x.held.contains(n)) not(applied) and owners.contains(n)
      else applied
    })
  })
  // 古い経路と新しい経路が混ざった走査で、同一キーを返すノードを実データから数える。
  def serves(n) = owners.contains(n) or (fault == "stale" and n == "P")
  val noDuplicateRowOwnership = rowKeys.forall(k =>
    nodes.filter(n => serves(n) and db.get(n).exists(v => v.key == k)).size() == 1)
  // 公開中の版は全所有者が受け付け、カタログが締め切った版はどの所有者も受け付けず、予約も残っていない。
  // 予約は決定の直前にも残っているので、決定した取引の版がその時点のカタログで有効なことも含む。
  // 非オンライン DDL の直後は minSchema = schema なので、有効な版は 1 つだけになる。
  val holders = ids.filter(i => tx.get(i).held != Set()).map(i => tx.get(i).schema)
  val schemaMonotonic = and {
    owners.forall(n => admits(n, meta.schema) and meta.minSchema <= local.get(n).minSchema),
    holders.forall(e => meta.minSchema <= e and e <= meta.schema),
  }
  // Q4 の f1WindowSafe を Region ごとの範囲で見る。どこかの所有者が受け付ける版、公開中の版、未解決の予約の版を
  // 合わせても、隣り合う 2 つに収まる。カタログの minSchema は公開のときにしか進まず、次の段の open の間は
  // 所有者より遅れるので、ここには含めない。切替では、子の範囲が凍結した親より前に戻らない。
  val f1WindowSafe = {
    val live = owners.map(n => local.get(n).minSchema).union(owners.map(n => local.get(n).schema))
      .union(holders).union(Set(meta.schema))
    val parent = local.get("P")
    and {
      live.forall(a => live.forall(b => a - b <= 1)), meta.schema - meta.minSchema <= 1, not(single.stale),
      not(Set("frozen", "published", "retired").contains(meta.split)) or Set("L", "R").forall(n =>
        parent.minSchema <= local.get(n).minSchema and parent.schema <= local.get(n).schema),
    }
  }
  // 現在の経路を引き直す。新しい所有者で読める最新の版が OK 済みの版より古くない。
  def visibleOrder(k) = {
    val t = local.get(nodeFor(k)).clock
    ids.fold(0, (h, j) => {
      val c = tx.get(j).order
      if (c > h and c <= t and versions(k).contains(row(k, j))) c else h
    })
  }
  val postCommitVisible = ids.forall(i => not(tx.get(i).ok) or
    rowKeys.forall(k => not(writes(i, k)) or visibleOrder(k) >= tx.get(i).order))
  val compositeSafe = and {
    serializable, atomicOutcome, noDuplicateRowOwnership, schemaMonotonic, f1WindowSafe, postCommitVisible,
  }
  // 非オンライン DDL を挟む。
  val noJourney = not(and {
    reboot == 2, tx.get(1).ok, tx.get(1).left == "P", tx.get(1).schema == 1,
    tx.get(2).ok, tx.get(2).left == "L", tx.get(2).schema == 2, meta.minSchema == 2, meta.schema == 2,
  })
  // オンライン DDL の 1 段目の途中か公開後に切り替える。子は親の [1, 2] を継いで [2, 3] へ進み、
  // その公開後も、1 つ前の版で子に予約した取引が残っている。
  val noOnlineSplit = not(and {
    meta.split == "retired", meta.minSchema == 2, meta.schema == 3,
    local.get("P").minSchema == 1, local.get("P").schema == 2,
    tx.get(2).held.contains("L"), tx.get(2).schema == 2,
  })
}

module q7_composite_system { import system(fault = "none", scope = "standard").* }
module q7_offline_ddl { import system(fault = "none", scope = "offline").* }
module q7_wide {
  import system(fault = "none", scope = "wide").*
  run journeyTest = init.then(begin(1, 1)).then(prepare(1, "Q")).then(reserve)
    .then(prepare(1, "P")).then(drain).then(decide(1)).then(finish(1, "Q"))
    .then(recoverTx(1)).then(restart("P")).then(finish(1, "P")).then(freeze)
    .then(publish).then(startDDL).then(commitDDL).then(finish(1, "Q")).then(reply(1))
    .then(begin(2, 2)).then(prepare(2, "L")).then(prepare(2, "Q")).then(decide(2))
    .then(finish(2, "Q")).then(finish(2, "L")).then(reply(2))
    .expect(compositeSafe and not(noJourney))
  run concurrentTest = init.then(begin(2, 1)).then(begin(1, 1)).then(prepare(2, "P"))
    .then(prepare(1, "Q")).then(reserve).then(drain).then(recoverTx(2))
    .then(finish(2, "P")).then(freeze).then(publish).then(recoverTx(1)).then(finish(1, "Q"))
    .expect(compositeSafe and not(busy("Q")))
  // 応答を失った 1PC を、親の deleteAll() の後に子へ再送する。
  run splitRetryTest = init.then(reserve).then(commitOne("P", 1)).then(drain).then(freeze).then(publish)
    .then(retire).expect(compositeSafe and single.reply == 0 and single.ended.get("P") == 0)
    .then(answerOne("R")).expect(compositeSafe and single.reply == 1 and versions("z").size() == 2)
  // 予約から凍結までに 1 段を公開し、次の段の fence を親だけが受けた所で切り替える。親は版 1 の予約が残る間は
  // 応じたことにならず、応じた後は、その応答が子の分も兼ねる。子は予約時の [1, 1] ではなく親の [2, 2] を継ぐので、
  // fence を送り直さなくても版 1 を断り、版 3 を開ける。
  run onlineSplitTest = init.then(begin(1, 1)).then(reserve)
    .then(startOnline).then(fence("P")).then(fence("Q")).then(open("P")).then(prepare(1, "P"))
    .then(open("Q")).then(advance).then(prepare(1, "Q")).expect(compositeSafe and meta.schema == 2)
    .then(startOnline).then(fence("P")).expect(meta.acks == Set() and not(admits("P", 1)))
    .then(drain).then(decide(1)).then(finish(1, "P")).then(finish(1, "Q")).then(reply(1))
    .then(fence("P")).then(freeze).expect(compositeSafe and local.get("L") == local.get("P"))
    .then(fence("Q")).then(open("Q")).then(publish).then(retire)
    .expect(compositeSafe and not(admits("R", 1)) and not(covers(meta.acks)))
    .then(begin(2, 2)).then(prepare(2, "L")).then(open("L")).then(recoverDDL).then(fence("L"))
    .then(fence("Q")).then(fence("R")).then(open("R")).then(open("L")).then(open("Q")).then(advance)
    .then(prepare(2, "Q")).expect(compositeSafe and meta.schema == 3)
    .then(decide(2)).then(finish(2, "L")).then(finish(2, "Q")).then(reply(2)).then(commitOne("R", 3))
    .expect(compositeSafe and tx.get(2).schema == 2 and versions("z").size() == 2)
}
module q7_red_cutover_with_intent {
  import system(fault = "moveLive", scope = "standard").*
  // #85 と同様、Q に片側が実在し、他方を適用できない経路まで到達させる。
  val noLostHalf = not(splitDone and versions("y").contains(row("y", 1)) and
    tx.get(1).held.contains("P") and not(versions("x").contains(row("x", 1))))
}
// オンライン DDL は Split と並行してよいので、排他を外した影響だけが現れるように非オンラインに限る。
module q7_red_ddl_ignores_split { import system(fault = "overlap", scope = "offline").* }
// 子が、凍結した親の最終値ではなく、予約時の epoch のまま受け付けを始める。
module q7_red_split_loses_f1_window {
  import system(fault = "loseWindow", scope = "standard").*
  // 範囲が戻るだけでなく、2 つ前の版の書込が子で実際に確定する経路まで到達させる。
  val noStaleWrite = not(single.stale)
}
module q7_red_stale_route_double_read { import system(fault = "stale", scope = "standard").* }
module q7_red_lost_1pc_outcome_on_split { import system(fault = "lostOutcome", scope = "standard").* }
