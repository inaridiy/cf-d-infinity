// I2 × I3 × I4。P は x,z を所有し、分割後は L が x、R が z を所有する。Q は y。
// 取引 1 は y を読んで x,y を更新、取引 2 は x を読んで y を更新する。
// 取引 3 は z だけを更新する 1PC で、TxDO を持たない。応答を失った適用の結果は Region だけが知っている。
// 2 つの固定 TxDO の決定・参加者別の適用・応答の間に Split と DDL を挿入する。
module system {
  const fault: str
  pure val ids = Set(1, 2)
  pure val nodes = Set("P", "L", "R", "Q")
  pure val rowKeys = Set("x", "y", "z")
  type Row = { key: str, writer: int }
  pure def row(k, i) = { key: k, writer: i }
  pure def readKey(i) = if (i == 1) "y" else "x"
  pure def writes(i, k) = k == "y" or (i == 1 and k == "x")
  type Tx = { state: str, left: str, schema: int, seen: Set[Row], held: Set[str],
              order: int, decisionSchema: int, ack: Set[str], ok: bool }
  pure val fresh = { state: "idle", left: "", schema: 0, seen: Set(), held: Set(),
                     order: 0, decisionSchema: 0, ack: Set(), ok: false }
  var tx: int -> Tx
  var db: str -> Set[Row]
  var local: str -> { schema: int, clock: int }
  var meta: { split: str, reserved: int, schema: int, ddl: bool }
  // 1PC。ended は各ノードの ended_txns にある取引 3 の確定時刻 (0 はなし)。reply は利用者への応答。
  var single: { ended: str -> int, reply: int }
  // 到達性用。確定後の TxDO 再起動、次いで参加者再起動を記録する。
  var reboot: int

  action init = all {
    tx' = ids.mapBy(i => fresh),
    db' = Map("P" -> Set(row("x", 0), row("z", 0)), "Q" -> Set(row("y", 0)),
              "L" -> Set(), "R" -> Set()),
    local' = nodes.mapBy(n => { schema: 1, clock: 0 }),
    meta' = { split: "none", reserved: 0, schema: 1, ddl: false }, reboot' = 0,
    single' = { ended: nodes.mapBy(n => 0), reply: 0 },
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

  action begin(i: int): bool = {
    val k = readKey(i)
    all {
      tx.get(i).state == "idle", meta.split != "frozen", not(busy(nodeFor(k))),
      tx' = tx.set(i, { ...fresh, state: "open", left: leftOwner,
                        schema: meta.schema, seen: versions(k) }),
      db' = db, meta' = meta, local' = local, reboot' = reboot, single' = single,
    }
  }
  // ここでは各ノード上で少なくとも一方が書き手。Q2 の区間検証を読んだ版集合の一致に縮約。
  action prepare(i: int, n: str): bool = {
    val x = tx.get(i)
    val k = readKey(i)
    all {
      x.state == "open", participants(i).contains(n), accepts(n), not(meta.ddl),
      x.schema == local.get(n).schema, not(busy(n)),
      nodeFor(k) != n or versions(k) == x.seen,
      tx' = tx.set(i, { ...x, held: x.held.union(Set(n)) }),
      db' = db, meta' = meta, local' = local, reboot' = reboot, single' = single,
    }
  }
  // 両者が Q に書くため C 順は決定順と同じ。決定時のカタログは照合専用。
  action decide(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "open", x.held == participants(i),
      tx' = tx.set(i, { ...x, state: "committed", decisionSchema: meta.schema,
                        order: if (tx.get(3 - i).order > 0) 2 else 1 }),
      db' = db, meta' = meta, local' = local, reboot' = reboot, single' = single,
    }
  }

  // 未決定時の障害・失敗は presumed abort。決定後は揮発性の確認だけ失い再送する。
  action recoverTx(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "open" or (x.state == "committed" and not(x.ok)),
      tx' = tx.set(i, { ...x, state: if (x.state == "open") "abort" else x.state, ack: Set() }),
      reboot' = if (i == 1 and x.ack != Set() and reboot == 0) 1 else reboot,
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
      tx' = tx.set(i, { ...x, held: x.held.exclude(Set(n)),
                        ack: if (commit) x.ack.union(Set(n)) else x.ack }),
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
      tx' = tx.set(i, { ...x, ok: true }),
      db' = db, meta' = meta, local' = local, reboot' = reboot, single' = single,
    }
  }

  // 1PC の適用。行と確定結果を同じトランザクションで残す。確定時刻は適用のたびに新しく発行される。
  // 再送先に結果がなければ未適用と区別できず、同じ取引がもう一度ここを通る。読取の検証で競合として断っても、
  // 利用者は失敗とみなして実行し直すので、適用が 2 回になることは変わらない。
  action commitOne(n: str): bool = {
    val c = versions("z").size()
    all {
      single.reply == 0, single.ended.get(n) == 0, nodeFor("z") == n, accepts(n), not(meta.ddl),
      db' = db.set(n, db.get(n).union(Set(row("z", 2 + c)))),
      single' = { ...single, ended: single.ended.set(n, c) },
      tx' = tx, meta' = meta, local' = local, reboot' = reboot,
    }
  }
  // 適用の応答、または同じ ID の再送への応答。P は Drain・凍結中も削除されるまで答え、その後は子が答える。
  action answerOne(n: str): bool = all {
    single.reply == 0, single.ended.get(n) > 0, n == "P" or owners.contains(n),
    single' = { ...single, reply: single.ended.get(n) },
    tx' = tx, db' = db, meta' = meta, local' = local, reboot' = reboot,
  }

  // Q3 の予約から最終差分取込まで。親の intent は子にコピーしない。
  action reserve = all {
    meta.split == "none", not(meta.ddl),
    meta' = { ...meta, split: "reserved", reserved: meta.schema },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }
  action drain = all {
    meta.split == "reserved", meta' = { ...meta, split: "draining" },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }
  action freeze = all {
    meta.split == "draining", not(busy("P")) or fault == "moveLive",
    meta' = { ...meta, split: "frozen" },
    db' = db.set("L", db.get("P").filter(v => v.key == "x"))
            .set("R", db.get("P").filter(v => v.key == "z")),
    local' = local.set("L", { schema: meta.reserved, clock: local.get("P").clock })
                  .set("R", { schema: meta.reserved, clock: local.get("P").clock }),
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

  // 1 回の DDL。新規 prepare を止め、旧 epoch の既存参加者が全て解決してから公開。
  action startDDL = all {
    meta.schema == 1, not(meta.ddl),
    meta.split == "none" or splitDone or fault == "overlap",
    meta' = { ...meta, ddl: true },
    tx' = tx, db' = db, local' = local, reboot' = reboot, single' = single,
  }
  action commitDDL = all {
    meta.ddl, nodes.forall(n => not(busy(n))),
    local' = nodes.mapBy(n => if (owners.contains(n)) { ...local.get(n), schema: 2 } else local.get(n)),
    meta' = { ...meta, ddl: false, schema: 2 },
    tx' = tx, db' = db, reboot' = reboot, single' = single,
  }
  action step = any {
    reserve, drain, freeze, publish, retire, startDDL, commitDDL,
    nondet n = nodes.oneOf()
    any { restart(n), commitOne(n), answerOne(n) },
    nondet i = ids.oneOf()
    any {
      begin(i), decide(i), recoverTx(i), reply(i),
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
  val schemaMonotonic = and {
    owners.forall(n => local.get(n).schema == meta.schema),
    ids.forall(i => tx.get(i).order == 0 or tx.get(i).schema == tx.get(i).decisionSchema),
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
    serializable, atomicOutcome, noDuplicateRowOwnership, schemaMonotonic, postCommitVisible,
  }
  val noJourney = not(and {
    reboot == 2, tx.get(1).ok, tx.get(1).left == "P", tx.get(1).schema == 1,
    tx.get(2).ok, tx.get(2).left == "L", tx.get(2).schema == 2,
  })
}

module q7_composite_system {
  import system(fault = "none").*
  run journeyTest = init.then(begin(1)).then(prepare(1, "Q")).then(reserve)
    .then(prepare(1, "P")).then(drain).then(decide(1)).then(finish(1, "Q"))
    .then(recoverTx(1)).then(restart("P")).then(finish(1, "P")).then(freeze)
    .then(publish).then(startDDL).then(commitDDL).then(finish(1, "Q")).then(reply(1))
    .then(begin(2)).then(prepare(2, "L")).then(prepare(2, "Q")).then(decide(2))
    .then(finish(2, "Q")).then(finish(2, "L")).then(reply(2))
    .expect(compositeSafe and not(noJourney))
  run concurrentTest = init.then(begin(2)).then(begin(1)).then(prepare(2, "P"))
    .then(prepare(1, "Q")).then(reserve).then(drain).then(recoverTx(2))
    .then(finish(2, "P")).then(freeze).then(publish).then(recoverTx(1)).then(finish(1, "Q"))
    .expect(compositeSafe and not(busy("Q")))
  // 応答を失った 1PC を、親の deleteAll() の後に子へ再送する。
  run splitRetryTest = init.then(reserve).then(commitOne("P")).then(drain).then(freeze).then(publish)
    .then(retire).expect(compositeSafe and single.reply == 0 and single.ended.get("P") == 0)
    .then(answerOne("R")).expect(compositeSafe and single.reply == 1 and versions("z").size() == 2)
}
module q7_red_cutover_with_intent {
  import system(fault = "moveLive").*
  // #85 と同様、Q に片側が実在し、他方を適用できない経路まで到達させる。
  val noLostHalf = not(splitDone and versions("y").contains(row("y", 1)) and
    tx.get(1).held.contains("P") and not(versions("x").contains(row("x", 1))))
}
module q7_red_ddl_ignores_split { import system(fault = "overlap").* }
module q7_red_stale_route_double_read { import system(fault = "stale").* }
module q7_red_lost_1pc_outcome_on_split { import system(fault = "lostOutcome").* }
