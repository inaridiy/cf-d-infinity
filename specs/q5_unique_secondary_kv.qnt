// I5。d/ は Region 1、g/ と u/ は Region 2 に置く。行も索引も同じ KV として 2PC で書く。
// 文は時刻 T の表から読取集合と書込集合を作る。予約・決定・Region ごとの適用は任意に交錯する。
module indexes {
  const fault: str
  pure val ids = Set(1, 2)
  pure val regions = Set(1, 2)
  pure val pks = Set(1, 2, 3)
  pure val uniqs = Set(0, 1, 2)
  // uniq=0 は NULL。v には最後に書いた文の種類が残る。1 は INSERT、2 は UPDATE と UPSERT の
  // 更新側、3 は REPLACE。rekey は v を変えずに uniq だけを更新する UPDATE。
  type Row = { pk: int, v: int, uniq: int }
  type Key = { space: str, a: int, b: int }
  type Cell = { key: Key, x: int, y: int }

  pure def dKey(pk: int): Key = { space: "d", a: pk, b: 0 }
  // NULL 同士は衝突しないので、NULL のときだけ pk を続けて別のキーにする (0x01 + enc(pk))。
  pure def uKey(uniq: int, pk: int): Key =
    { space: "u", a: uniq, b: if (uniq == 0 and fault != "nullCollides") pk else 0 }
  pure def indexCells(r: Row): Set[Cell] = Set(
    { key: { space: "g", a: r.v, b: r.pk }, x: r.pk, y: 0 },
    { key: uKey(r.uniq, r.pk), x: r.pk, y: 0 })
  pure def cells(r: Row): Set[Cell] = indexCells(r).union(Set({ key: dKey(r.pk), x: r.v, y: r.uniq }))
  pure def rowsIn(cs: Set[Cell]): Set[Row] =
    cs.filter(c => c.key.space == "d").map(c => { pk: c.key.a, v: c.x, uniq: c.y })
  pure def keysOf(cs: Set[Cell]): Set[Key] = cs.map(c => c.key)
  pure def region(k: Key): int = if (k.space == "d") 1 else 2

  type Tx = { state: str, reads: Set[Key], seen: Set[Cell], puts: Set[Cell], dels: Set[Key],
              prep: Set[int], done: Set[int] }
  pure val fresh = { state: "idle", reads: Set(), seen: Set(), puts: Set(), dels: Set(),
                     prep: Set(), done: Set() }
  var store: Set[Cell]
  var tx: int -> Tx

  pure def writes(x: Tx): Set[Key] = keysOf(x.puts).union(x.dels)
  pure def apply(cs: Set[Cell], x: Tx, r: int): Set[Cell] =
    cs.filter(c => region(c.key) != r or not(writes(x).contains(c.key)))
      .union(x.puts.filter(c => region(c.key) == r))
  // 確定済みの未適用分を解決した表。読取は Q2 の規則でこの内容を見る。
  val view = ids.fold(store, (cs, i) => regions.fold(cs, (ds, r) =>
    if (tx.get(i).state == "committed" and not(tx.get(i).done.contains(r))) apply(ds, tx.get(i), r) else ds))

  // 行 1,2 の uniq を渡す。-1 は行なし。1 つのキーに 2 行を書く表からは始めない。
  action setup(q1: int, q2: int): bool = all {
    q1 < 0 or uKey(q1, 1) != uKey(q2, 2),
    store' = Set((1, q1), (2, q2)).filter(((pk, q)) => q >= 0)
      .map(((pk, q)) => cells({ pk: pk, v: 1, uniq: q })).flatten(),
    tx' = ids.mapBy(i => fresh),
  }
  // pk 同士と uniq の 1,2 は入れ替えても同じなので、INSERT だけで作れる 2 行以下の表は
  // この 6 通りで尽きる。各スロットは 1 文を確定するまで、読み直して何度でもやり直せる。
  action init = {
    nondet q = Set((-1, -1), (0, -1), (1, -1), (0, 0), (0, 1), (1, 2)).oneOf()
    setup(q._1, q._2)
  }
  // 制約違反と対象なしは書込のない文なので始めない。
  action begin(i: int, kind: str, pk: int, uniq: int): bool = {
    val now = view
    val own = rowsIn(now).filter(r => r.pk == pk)
    // u/ を引き、その pk で d/ を読む。
    val hit = now.filter(c => uniq != 0 and c.key == uKey(uniq, pk)).map(c => c.x)
    val clash = rowsIn(now).filter(r => hit.contains(r.pk))
    val doUpdate = kind == "upsert" and clash != Set()
    val old = if (doUpdate) clash else if (kind == "replace") own.union(clash) else own
    val new = if (kind == "delete") Set()
              else if (doUpdate) clash.map(r => { ...r, v: 2 })
              else if (kind == "rekey") own.map(r => { ...r, uniq: uniq })
              else Set({ pk: pk, uniq: uniq,
                         v: if (kind == "update") 2 else if (kind == "replace") 3 else 1 })
    val puts = new.map(r => cells(r)).flatten()
    val gone = keysOf(old.map(r => cells(r)).flatten()).exclude(keysOf(puts))
    val reads = Set(dKey(pk)).union(old.map(r => dKey(r.pk)))
      .union(if (uniq == 0 or fault == "noUniqueRead") Set() else Set(uKey(uniq, pk)))
    val update = kind == "update" or kind == "rekey"
    all {
      tx.get(i).state == "idle", i == 1 or tx.get(1).state != "idle",
      kind != "insert" or own.union(clash) == Set(),
      not(update) or (own != Set() and clash.subseteq(own)),
      kind != "delete" or (own != Set() and uniq == 0),
      kind != "upsert" or (uniq != 0 and (doUpdate or own == Set())),
      tx' = tx.set(i, { ...fresh, state: "open", reads: reads,
        seen: now.filter(c => reads.contains(c.key)), puts: puts,
        dels: if (fault == "forgot" and update) Set() else gone }),
      store' = store,
    }
  }
  // 共有読取・排他書込の intent を取り、T 以後に読取値が変わっていないことを確かめる。
  // 「行がない」「u/ が空いている」という読取も、同じキーの検証で守る。
  def valid(i, r) = {
    val x = tx.get(i)
    val y = tx.get(3 - i)
    def here(ks) = ks.filter(k => region(k) == r)
    and {
      not(y.prep.contains(r)) or y.done.contains(r) or and {
        here(writes(x)).intersect(writes(y).union(y.reads)) == Set(),
        here(x.reads).intersect(writes(y)) == Set(),
      },
      here(x.reads).forall(k => store.filter(c => c.key == k) == x.seen.filter(c => c.key == k)),
    }
  }
  action prepare(i: int, r: int): bool = all {
    tx.get(i).state == "open", not(tx.get(i).prep.contains(r)), valid(i, r),
    tx' = tx.set(i, { ...tx.get(i), prep: tx.get(i).prep.union(Set(r)) }), store' = store,
  }
  action abort(i: int): bool = all {
    tx.get(i).state == "open", tx' = tx.set(i, fresh), store' = store,
  }
  action decide(i: int): bool = all {
    tx.get(i).state == "open", tx.get(i).prep == regions,
    tx' = tx.set(i, { ...tx.get(i), state: "committed" }), store' = store,
  }
  action finalize(i: int, r: int): bool = {
    val x = tx.get(i)
    val done = x.done.union(Set(r))
    all {
      x.state == "committed" or (fault == "nonAtomic" and r == 1 and x.prep.contains(1)),
      not(x.done.contains(r)), store' = apply(store, x, r),
      tx' = tx.set(i, if (done == regions) { ...fresh, state: "done" } else { ...x, done: done }),
    }
  }
  action step = {
    nondet i = ids.oneOf()
    any {
      abort(i), decide(i),
      nondet r = regions.oneOf()
      any { prepare(i, r), finalize(i, r) },
      nondet kind = Set("insert", "update", "rekey", "delete", "upsert", "replace").oneOf()
      nondet pk = pks.oneOf()
      nondet uniq = uniqs.oneOf()
      begin(i, kind, pk, uniq),
    }
  }

  val rows = rowsIn(view)
  val indexConsistent = {
    val now = view
    now.filter(c => c.key.space != "d") == rowsIn(now).map(r => indexCells(r)).flatten()
  }
  val uniqueEnforced = {
    val scan = rows
    scan.forall(r => scan.forall(s => r.uniq == 0 or r.uniq != s.uniq or r.pk == s.pk))
  }
  // 索引の範囲走査で pk を集め、d/ を点読取した結果を全表走査と比べる。
  def lookup(cs, space, a) = {
    val found = cs.filter(c => c.key.space == space and c.key.a == a).map(c => c.x)
    rowsIn(found.map(pk => cs.filter(c => c.key == dKey(pk))).flatten())
  }
  val lookupMatchesScan = {
    val now = view
    val scan = rowsIn(now)
    0.to(3).forall(a => and {
      lookup(now, "g", a) == scan.filter(r => r.v == a),
      lookup(now, "u", a) == scan.filter(r => r.uniq == a),
    })
  }
  val safe = indexConsistent and uniqueEnforced and lookupMatchesScan
  val noMultiNullAndUpsert = not(rows.filter(r => r.uniq == 0).size() == 2 and
    rows.exists(r => r.uniq != 0 and r.v == 2))
}

module q5_unique_secondary_kv {
  import indexes(fault = "none").*
  // 2 つの 2PC が交錯し、片側だけ適用した間も、未適用分を解決した表では索引と行が一致する。
  run multiNullTest = setup(0, 1).then(begin(1, "upsert", 1, 1)).then(begin(2, "insert", 3, 0))
    .then(prepare(1, 1)).then(prepare(2, 2)).then(prepare(2, 1)).then(prepare(1, 2))
    .then(decide(2)).then(finalize(2, 1)).then(decide(1)).then(finalize(1, 2))
    .expect(safe and store != view and not(noMultiNullAndUpsert))
    .then(finalize(1, 1)).then(finalize(2, 2)).expect(safe and store == view)
  // 遅れた INSERT は u/ の不在の検証で落ち、読み直した UPSERT は先着の行を更新する。
  run uniqueRaceTest = setup(-1, -1).then(begin(1, "insert", 1, 1)).then(begin(2, "insert", 2, 1))
    .then(prepare(1, 2)).expect(not(valid(2, 2))).then(prepare(1, 1)).then(decide(1))
    .then(finalize(1, 2)).then(prepare(2, 1)).expect(not(valid(2, 2))).then(abort(2))
    .then(finalize(1, 1)).then(begin(2, "upsert", 2, 1)).then(prepare(2, 1)).then(prepare(2, 2))
    .then(decide(2)).then(finalize(2, 1)).then(finalize(2, 2))
    .expect(safe and rows == Set({ pk: 1, v: 2, uniq: 1 }))
  // pk と uniq で別々の 2 行に衝突する REPLACE は、両方の行と索引を消してから書く。
  run replaceTest = setup(1, 2).then(begin(1, "replace", 2, 1)).then(begin(2, "rekey", 1, 0))
    .then(prepare(1, 1)).expect(not(valid(2, 1))).then(prepare(1, 2)).then(decide(1))
    .then(finalize(1, 1)).then(finalize(1, 2)).expect(not(valid(2, 1)))
    .then(abort(2)).expect(safe and rows == Set({ pk: 2, v: 3, uniq: 1 }) and store.size() == 3)
}
module q5_red_no_unique_read_check { import indexes(fault = "noUniqueRead").* }
module q5_red_null_collides { import indexes(fault = "nullCollides").* }
module q5_red_forgot_old_index_delete { import indexes(fault = "forgot").* }
module q5_red_non_atomic_commit { import indexes(fault = "nonAtomic").* }

// I5 (部分一意索引)。各行に述語真偽 p を持たせ、p=true の行だけを g/・u/ に書く。
// 初期行は p=true のみ許可する (初期行に p=false を許すと 200 万状態を超えるため)。
module partialIndexes {
  const fault: str
  pure val ids = Set(1, 2)
  pure val regions = Set(1, 2)
  pure val pks = Set(1, 2, 3)
  pure val uniqs = Set(0, 1, 2)
  // uniq=0 は NULL。v: 1=INSERT、2=UPDATE/UPSERT、3=REPLACE。rekey は v を保ち uniq・p を変える。
  type Row = { pk: int, v: int, uniq: int, p: bool }
  type Key = { space: str, a: int, b: int }
  type Cell = { key: Key, x: int, y: int, z: bool }

  pure def dKey(pk: int): Key = { space: "d", a: pk, b: 0 }
  pure def uKey(uniq: int, pk: int): Key =
    { space: "u", a: uniq, b: if (uniq == 0) pk else 0 }
  pure def indexCells(r: Row): Set[Cell] =
    if (r.p) Set(
      { key: { space: "g", a: r.v, b: r.pk }, x: r.pk, y: 0, z: false },
      { key: uKey(r.uniq, r.pk), x: r.pk, y: 0, z: false })
    else Set()
  pure def cells(r: Row): Set[Cell] =
    indexCells(r).union(Set({ key: dKey(r.pk), x: r.v, y: r.uniq, z: r.p }))
  pure def rowsIn(cs: Set[Cell]): Set[Row] =
    cs.filter(c => c.key.space == "d").map(c => { pk: c.key.a, v: c.x, uniq: c.y, p: c.z })
  pure def keysOf(cs: Set[Cell]): Set[Key] = cs.map(c => c.key)
  pure def region(k: Key): int = if (k.space == "d") 1 else 2

  type Tx = { state: str, reads: Set[Key], seen: Set[Cell], puts: Set[Cell], dels: Set[Key],
              prep: Set[int], done: Set[int], clashOk: bool }
  pure val fresh = { state: "idle", reads: Set(), seen: Set(), puts: Set(), dels: Set(),
                     prep: Set(), done: Set(), clashOk: true }
  var store: Set[Cell]
  var tx: int -> Tx

  pure def writes(x: Tx): Set[Key] = keysOf(x.puts).union(x.dels)
  pure def apply(cs: Set[Cell], x: Tx, r: int): Set[Cell] =
    cs.filter(c => region(c.key) != r or not(writes(x).contains(c.key)))
      .union(x.puts.filter(c => region(c.key) == r))
  val view = ids.fold(store, (cs, i) => regions.fold(cs, (ds, r) =>
    if (tx.get(i).state == "committed" and not(tx.get(i).done.contains(r))) apply(ds, tx.get(i), r) else ds))

  action setup(q1: int, q2: int): bool = all {
    q1 < 0 or uKey(q1, 1) != uKey(q2, 2),
    store' = Set((1, q1), (2, q2)).filter(((pk, q)) => q >= 0)
      .map(((pk, q)) => cells({ pk: pk, v: 1, uniq: q, p: true })).flatten(),
    tx' = ids.mapBy(i => fresh),
  }
  action init = {
    nondet q = Set((-1, -1), (0, -1), (1, -1), (0, 0), (0, 1), (1, 2)).oneOf()
    setup(q._1, q._2)
  }
  // upsert は部分一意索引 `WHERE p` を対象にした句を表す。
  action begin(i: int, kind: str, pk: int, uniq: int, p: bool): bool = {
    val now = view
    val own = rowsIn(now).filter(r => r.pk == pk)
    val checksU = kind != "delete" and uniq != 0 and (p or fault == "checksExcluded")
    val hit = now.filter(c => checksU and c.key == uKey(uniq, pk)).map(c => c.x)
    val clash = rowsIn(now).filter(r => hit.contains(r.pk))
    val scanClash = rowsIn(now).filter(r => kind != "delete" and p and uniq != 0 and r.p and r.uniq == uniq)
    val doUpdate = kind == "upsert" and clash != Set()
    val old = if (doUpdate) clash else if (kind == "replace") own.union(clash) else own
    val new = if (kind == "delete") Set()
              else if (doUpdate) clash.map(r => { ...r, v: 2 })
              else if (kind == "rekey") own.map(r => { ...r, uniq: uniq, p: p })
              else Set({ pk: pk, uniq: uniq, p: p,
                         v: if (kind == "update") 2 else if (kind == "replace") 3 else 1 })
    val puts = new.map(r => cells(r)).flatten()
    val gone = keysOf(old.map(r => cells(r)).flatten()).exclude(keysOf(puts))
    val reads = Set(dKey(pk)).union(old.map(r => dKey(r.pk)))
      .union(if (checksU) Set(uKey(uniq, pk)) else Set())
    val update = kind == "update" or kind == "rekey"
    val forgotDel = fault == "forgotOnFalse" and update and not(p) and old.exists(r => r.p)
    all {
      tx.get(i).state == "idle", i == 1 or tx.get(1).state != "idle",
      kind != "insert" or own.union(clash) == Set(),
      not(update) or (own != Set() and clash.subseteq(own)),
      kind != "delete" or (own != Set() and uniq == 0 and not(p)),
      kind != "upsert" or (uniq != 0 and (doUpdate or own == Set())),
      tx' = tx.set(i, { ...fresh, state: "open", reads: reads,
        seen: now.filter(c => reads.contains(c.key)), puts: puts,
        dels: if (forgotDel) Set() else gone,
        clashOk: clash == scanClash }),
      store' = store,
    }
  }
  def valid(i, r) = {
    val x = tx.get(i)
    val y = tx.get(3 - i)
    def here(ks) = ks.filter(k => region(k) == r)
    and {
      not(y.prep.contains(r)) or y.done.contains(r) or and {
        here(writes(x)).intersect(writes(y).union(y.reads)) == Set(),
        here(x.reads).intersect(writes(y)) == Set(),
      },
      here(x.reads).forall(k => store.filter(c => c.key == k) == x.seen.filter(c => c.key == k)),
    }
  }
  action prepare(i: int, r: int): bool = all {
    tx.get(i).state == "open", not(tx.get(i).prep.contains(r)), valid(i, r),
    tx' = tx.set(i, { ...tx.get(i), prep: tx.get(i).prep.union(Set(r)) }), store' = store,
  }
  action abort(i: int): bool = all {
    tx.get(i).state == "open", tx' = tx.set(i, fresh), store' = store,
  }
  action decide(i: int): bool = all {
    tx.get(i).state == "open", tx.get(i).prep == regions,
    tx' = tx.set(i, { ...tx.get(i), state: "committed" }), store' = store,
  }
  action finalize(i: int, r: int): bool = {
    val x = tx.get(i)
    val done = x.done.union(Set(r))
    all {
      x.state == "committed",
      not(x.done.contains(r)), store' = apply(store, x, r),
      tx' = tx.set(i, if (done == regions) { ...fresh, state: "done" } else { ...x, done: done }),
    }
  }
  action step = {
    nondet i = ids.oneOf()
    any {
      abort(i), decide(i),
      nondet r = regions.oneOf()
      any { prepare(i, r), finalize(i, r) },
      nondet kind = Set("insert", "update", "rekey", "delete", "upsert", "replace").oneOf()
      nondet pk = pks.oneOf()
      nondet uniq = uniqs.oneOf()
      nondet p = Bool.oneOf()
      begin(i, kind, pk, uniq, p),
    }
  }

  val rows = rowsIn(view)
  val indexConsistent = {
    val now = view
    now.filter(c => c.key.space != "d") == rowsIn(now).map(r => indexCells(r)).flatten()
  }
  val uniqueEnforced = {
    val scan = rows
    scan.forall(r => scan.forall(s =>
      not(r.p) or not(s.p) or r.uniq == 0 or r.uniq != s.uniq or r.pk == s.pk))
  }
  def lookup(cs, space, a) = {
    val found = cs.filter(c => c.key.space == space and c.key.a == a).map(c => c.x)
    rowsIn(found.map(pk => cs.filter(c => c.key == dKey(pk))).flatten())
  }
  val lookupMatchesScan = {
    val now = view
    val scan = rowsIn(now)
    0.to(3).forall(a => and {
      lookup(now, "g", a) == scan.filter(r => r.p and r.v == a),
      lookup(now, "u", a) == scan.filter(r => r.p and r.uniq == a),
    })
  }
  // u/ 引きの衝突集合が、d/ の行走査から求めた衝突集合と一致すること (過剰衝突の検出用)。
  val conflictMatchesScan = ids.forall(i => tx.get(i).clashOk)
  val safe = indexConsistent and uniqueEnforced and lookupMatchesScan and conflictMatchesScan
  // witness: true->false に反転済みの行と同じ uniq を、別の p=true 行が再利用できる。
  val noFlipAndReuse = not(rows.exists(r => rows.exists(s =>
    r.pk != s.pk and r.uniq != 0 and r.uniq == s.uniq and not(r.p) and s.p)))
  // witness: p=false の行が共存する状態で p=true の行が v=2 へ更新される (upsert 自体は下の run で検証)。
  val noPartialUpsert = not(rows.exists(r => r.uniq != 0 and r.p and r.v == 2) and
    rows.exists(r => r.uniq != 0 and not(r.p)))
}

module q5_partial_unique_kv {
  import partialIndexes(fault = "none").*
  // p=true を p=false へ反転した直後に、同じ uniq の p=true 行を追加できる。
  run flipAndReuseTest = setup(1, -1).then(begin(1, "rekey", 1, 1, false))
    .then(prepare(1, 1)).then(prepare(1, 2)).then(decide(1))
    .then(finalize(1, 1)).then(finalize(1, 2))
    .expect(safe and store.filter(c => c.key.space != "d") == Set())
    .then(begin(2, "insert", 2, 1, true)).then(prepare(2, 1)).then(prepare(2, 2))
    .then(decide(2)).then(finalize(2, 1)).then(finalize(2, 2))
    .expect(safe and not(noFlipAndReuse))
  // p=false の INSERT は p=true の同一 uniq 行と衝突せず、WHERE p の UPSERT は p=true 行だけを更新する。
  run partialUpsertTest = setup(1, -1).then(begin(1, "insert", 2, 1, false))
    .then(prepare(1, 1)).then(prepare(1, 2)).then(decide(1))
    .then(finalize(1, 1)).then(finalize(1, 2))
    .then(begin(2, "upsert", 3, 1, true)).then(prepare(2, 1)).then(prepare(2, 2))
    .then(decide(2)).then(finalize(2, 1)).then(finalize(2, 2))
    .expect(safe and not(noPartialUpsert) and rows == Set(
      { pk: 1, v: 2, uniq: 1, p: true }, { pk: 2, v: 1, uniq: 1, p: false }))
}
// true->false 更新時に旧索引キーの削除を落とす。
module q5_red_partial_forgot_delete_on_false { import partialIndexes(fault = "forgotOnFalse").* }
// p=false の行でも u/ を引いて衝突を誤検出する。
module q5_red_partial_checks_excluded_row { import partialIndexes(fault = "checksExcluded").* }
