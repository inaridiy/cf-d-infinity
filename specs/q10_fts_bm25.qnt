// Q10: FTS5 転置索引 (f/) の 2PC 整合性・Serializable 読取 (I2/I3/I5) と DROP TABLE / staged DDL 掃除 (I4)。
//
// モジュール 1 (`ftsKv`):
//   d/・f/0x01(term=1)・f/0x03(stripe=0) を Region 1 に、f/0x01(term=2)・f/0x02・f/0x03(stripe=1) を Region 2 に置く。
//   既存の TxDO 2PC (Q2) と Read-Intent をそのまま使い、プロトコル拡張なしで以下を検査する:
//   - postings / doclen / 16 (ここでは 2) ストライプ統計が d/ の再トークン化と常に一致すること。
//   - 空文書 (トークン数 0) でも docCount に数え、doclen キーと空ストライプは書かない (正規形)。
//   - 同一ストライプの並行更新は f/0x03[stripe] の読取検証で直列化され、異ストライプは並行確定できること。
//   - BM25 付き MATCH (query_write) が f/0x01[term] (不在キー含む) と全 f/0x03[*] を読むことで、
//     確定時点の (N, totalTokens, df) が直列化可能であること。
//
// モジュール 2 (`ftsDropSweep`):
//   DROP TABLE による d/・f/ 掃除 (途中の Region Split 移動を含む) と、
//   取引内 CREATE VIRTUAL TABLE → DROP / savepoint 巻き戻し時の commitStaged フィルタ (header) を検査する。
module ftsKv {
  const fault: str
  pure val ids = Set(1, 2)
  pure val regions = Set(1, 2)
  pure val pks = Set(1, 2, 3)
  // 0: 空文書 [], 1: [1], 2: [2], 3: [1, 2]
  pure val docs = Set(0, 1, 2, 3)
  pure val terms = Set(1, 2)
  pure val stripes = Set(0, 1)

  type Row = { pk: int, doc: int }
  type Key = { space: str, a: int, b: int }
  // d: (doc, 0), fp: (tf, 0), fl: (len, 0), fs: (docCount, totalTokens)
  type Cell = { key: Key, x: int, y: int }

  pure def stripeOf(pk: int): int = pk % 2
  pure def docLen(doc: int): int = if (doc == 0) 0 else if (doc == 3) 2 else 1
  pure def docTf(doc: int, term: int): int =
    if (doc == 3 or doc == term) 1 else 0
  pure def docCountDelta(doc: int): int =
    if (fault == "statsSkipEmpty" and doc == 0) 0 else 1

  pure def dKey(pk: int): Key = { space: "d", a: pk, b: 0 }
  pure def pKey(term: int, pk: int): Key = { space: "fp", a: term, b: pk }
  pure def lKey(pk: int): Key = { space: "fl", a: pk, b: 0 }
  pure def sKey(s: int): Key = { space: "fs", a: s, b: 0 }

  // d/・fp(1)・fs(0) を Region 1、fp(2)・fl・fs(1) を Region 2 へ分散させる。
  pure def region(k: Key): int =
    if (k.space == "d") 1
    else if (k.space == "fp") (if (k.a == 1) 1 else 2)
    else if (k.space == "fl") 2
    else (if (k.a == 0) 1 else 2)

  pure def rowPostingCells(r: Row): Set[Cell] =
    terms.filter(t => docTf(r.doc, t) > 0)
      .map(t => { key: pKey(t, r.pk), x: docTf(r.doc, t), y: 0 })

  pure def rowDoclenCells(r: Row): Set[Cell] =
    if (docLen(r.doc) > 0) Set({ key: lKey(r.pk), x: docLen(r.doc), y: 0 }) else Set()

  pure def rowOwnCells(r: Row): Set[Cell] =
    Set({ key: dKey(r.pk), x: r.doc, y: 0 }).union(rowPostingCells(r)).union(rowDoclenCells(r))

  pure def rowsIn(cs: Set[Cell]): Set[Row] =
    cs.filter(c => c.key.space == "d").map(c => { pk: c.key.a, doc: c.x })

  pure def keysOf(cs: Set[Cell]): Set[Key] = cs.map(c => c.key)

  pure def readStripe(cs: Set[Cell], s: int): (int, int) = {
    val hit = cs.filter(c => c.key == sKey(s))
    hit.fold((0, 0), (acc, c) => (acc._1 + c.x, acc._2 + c.y))
  }

  pure def expectedStatsCells(rs: Set[Row]): Set[Cell] =
    stripes.fold(Set(), (acc, s) => {
      val sub = rs.filter(r => stripeOf(r.pk) == s)
      val cnt = sub.size()
      val tot = sub.fold(0, (n, r) => n + docLen(r.doc))
      if (cnt == 0 and tot == 0) acc else acc.union(Set({ key: sKey(s), x: cnt, y: tot }))
    })

  pure def buildStore(rs: Set[Row]): Set[Cell] =
    rs.map(r => rowOwnCells(r)).flatten().union(expectedStatsCells(rs))

  pure def globalStatsFromRows(rs: Set[Row], term: int): (int, int, int) = (
    rs.size(),
    rs.fold(0, (n, r) => n + docLen(r.doc)),
    rs.filter(r => docTf(r.doc, term) > 0).size()
  )

  pure def globalStatsFromFts(cs: Set[Cell], term: int): (int, int, int) = {
    val s0 = readStripe(cs, 0)
    val s1 = readStripe(cs, 1)
    val df = cs.filter(c => c.key.space == "fp" and c.key.a == term).size()
    (s0._1 + s1._1, s0._2 + s1._2, df)
  }

  type Tx = {
    state: str,
    reads: Set[Key],
    seen: Set[Cell],
    puts: Set[Cell],
    dels: Set[Key],
    prep: Set[int],
    done: Set[int],
    // query_write 観測値 (obsTerm == 0 のときは未使用)
    obsTerm: int,
    obsN: int,
    obsTot: int,
    obsDf: int,
    snapOk: bool,
  }
  pure val fresh: Tx = {
    state: "idle", reads: Set(), seen: Set(), puts: Set(), dels: Set(),
    prep: Set(), done: Set(), obsTerm: 0, obsN: 0, obsTot: 0, obsDf: 0, snapOk: true,
  }

  var store: Set[Cell]
  var tx: int -> Tx
  var committedStripes: Set[int]
  var sawUpdate: bool
  var sawReplace: bool

  pure def writes(x: Tx): Set[Key] = keysOf(x.puts).union(x.dels)
  pure def apply(cs: Set[Cell], x: Tx, r: int): Set[Cell] =
    cs.filter(c => region(c.key) != r or not(writes(x).contains(c.key)))
      .union(x.puts.filter(c => region(c.key) == r))

  // 確定済みかつ未適用の書込を反映した論理ビュー (Q2)。
  val view = ids.fold(store, (cs, i) => regions.fold(cs, (ds, r) =>
    if (tx.get(i).state == "committed" and not(tx.get(i).done.contains(r))) apply(ds, tx.get(i), r) else ds))

  action setup(d1: int, d2: int): bool = {
    val rs = Set((1, d1), (2, d2)).filter(((_, d)) => d >= 0).map(((pk, d)) => { pk: pk, doc: d })
    all {
      store' = buildStore(rs),
      tx' = ids.mapBy(i => fresh),
      committedStripes' = Set(),
      sawUpdate' = false,
      sawReplace' = false,
    }
  }

  action init = {
    nondet q = Set((-1, -1), (0, -1), (1, -1), (2, -1), (3, -1), (1, 2)).oneOf()
    setup(q._1, q._2)
  }

  action beginDml(i: int, kind: str, pk: int, doc: int, qTerm: int): bool = {
    val now = view
    val own = rowsIn(now).filter(r => r.pk == pk)
    val hasOld = own != Set()
    val oldDoc = own.fold(0, (_, r) => r.doc)
    val isQuery = kind == "query"
    val isDelete = kind == "delete"
    val isUpdate = kind == "update"
    val isReplace = kind == "replace"
    val newRows = if (isDelete) Set() else Set({ pk: pk, doc: doc })
    val newOwnCells = newRows.map(r => rowOwnCells(r)).flatten()
    val oldOwnKeys = keysOf(own.map(r => rowOwnCells(r)).flatten())
    val goneOwn = oldOwnKeys.exclude(keysOf(newOwnCells))
    val goneOwnFiltered =
      if (fault == "forgotOldPosting" and isUpdate) goneOwn.filter(k => k.space != "fp")
      else goneOwn

    val s = stripeOf(pk)
    val subOld = hasOld and not(fault == "replaceDoubleCount" and isReplace)
    val dCnt = (if (isDelete) 0 else docCountDelta(doc)) - (if (subOld) docCountDelta(oldDoc) else 0)
    val dTot = (if (isDelete) 0 else docLen(doc)) - (if (subOld) docLen(oldDoc) else 0)
    val statsChanged = dCnt != 0 or dTot != 0
    val curS = readStripe(now, s)
    val nextCnt = curS._1 + dCnt
    val nextTot = curS._2 + dTot
    val statsPuts =
      if (statsChanged and (nextCnt != 0 or nextTot != 0)) Set({ key: sKey(s), x: nextCnt, y: nextTot })
      else Set()
    val statsDels =
      if (statsChanged and nextCnt == 0 and nextTot == 0) Set(sKey(s))
      else Set()

    val baseReads = Set(dKey(pk))
    val statWriteReads =
      if (statsChanged and fault != "statsNoRead") Set(sKey(s))
      else Set()
    // query_write は f/0x01[qTerm] (不在キー含む全 pk) と全 f/0x03[*] を読む。
    val queryPostingReads = if (isQuery) pks.map(p => pKey(qTerm, p)) else Set()
    val queryStatsReads =
      if (isQuery and fault != "querySkipsStats") stripes.map(st => sKey(st))
      else Set()
    val reads = baseReads.union(statWriteReads).union(queryPostingReads).union(queryStatsReads)
    val obs = if (isQuery) globalStatsFromFts(now, qTerm) else (0, 0, 0)

    all {
      tx.get(i).state == "idle",
      i == 1 or tx.get(1).state != "idle",
      kind != "insert" or not(hasOld),
      not(isUpdate) or hasOld,
      not(isDelete) or (hasOld and doc == 0),
      not(isQuery) or (not(hasOld) and doc == 1),
      isQuery or qTerm == 0,
      not(isQuery) or terms.contains(qTerm),
      tx' = tx.set(i, {
        ...fresh,
        state: "open",
        reads: reads,
        seen: now.filter(c => reads.contains(c.key)),
        puts: newOwnCells.union(statsPuts),
        dels: goneOwnFiltered.union(statsDels),
        obsTerm: if (isQuery) qTerm else 0,
        obsN: obs._1,
        obsTot: obs._2,
        obsDf: obs._3,
        snapOk: true,
      }),
      store' = store,
      committedStripes' = committedStripes,
      sawUpdate' = sawUpdate,
      sawReplace' = sawReplace,
    }
  }

  def valid(i: int, r: int): bool = {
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
    tx.get(i).state == "open",
    not(tx.get(i).prep.contains(r)),
    valid(i, r),
    tx' = tx.set(i, { ...tx.get(i), prep: tx.get(i).prep.union(Set(r)) }),
    store' = store,
    committedStripes' = committedStripes,
    sawUpdate' = sawUpdate,
    sawReplace' = sawReplace,
  }

  action abort(i: int): bool = all {
    tx.get(i).state == "open",
    tx' = tx.set(i, fresh),
    store' = store,
    committedStripes' = committedStripes,
    sawUpdate' = sawUpdate,
    sawReplace' = sawReplace,
  }

  action decide(i: int): bool = {
    val x = tx.get(i)
    val nowRows = rowsIn(view)
    val cur = if (x.obsTerm > 0) globalStatsFromRows(nowRows, x.obsTerm) else (0, 0, 0)
    val ok = x.obsTerm == 0 or (x.obsN == cur._1 and x.obsTot == cur._2 and x.obsDf == cur._3)
    val touchedStripes = writes(x).filter(k => k.space == "fs").map(k => k.a)
    val isUpd = x.puts.exists(c => c.key.space == "d") and x.dels.exists(k => k.space == "fp")
    val isRep = x.puts.exists(c => c.key.space == "d" and c.x == 0) and nowRows.exists(r =>
      x.puts.contains({ key: dKey(r.pk), x: 0, y: 0 }))
    all {
      x.state == "open",
      x.prep == regions,
      tx' = tx.set(i, { ...x, state: "committed", snapOk: ok }),
      store' = store,
      committedStripes' = committedStripes.union(touchedStripes),
      sawUpdate' = (sawUpdate or isUpd),
      sawReplace' = (sawReplace or isRep),
    }
  }

  action finalize(i: int, r: int): bool = {
    val x = tx.get(i)
    val done = x.done.union(Set(r))
    all {
      x.state == "committed" or (fault == "nonAtomic" and r == 1 and x.prep.contains(1)),
      not(x.done.contains(r)),
      store' = apply(store, x, r),
      tx' = tx.set(i, if (done == regions) { ...fresh, state: "done", snapOk: x.snapOk } else { ...x, done: done }),
      committedStripes' = committedStripes,
      sawUpdate' = sawUpdate,
      sawReplace' = sawReplace,
    }
  }

  action step = {
    nondet i = ids.oneOf()
    any {
      abort(i),
      decide(i),
      nondet r = regions.oneOf()
      any { prepare(i, r), finalize(i, r) },
      nondet kind = Set("insert", "update", "delete", "replace").oneOf()
      nondet pk = pks.oneOf()
      nondet doc = docs.oneOf()
      beginDml(i, kind, pk, doc, 0),
      nondet pk = pks.oneOf()
      nondet qt = terms.oneOf()
      beginDml(i, "query", pk, 1, qt),
    }
  }

  val postingsConsistent = {
    val now = view
    now.filter(c => c.key.space == "fp") == rowsIn(now).map(r => rowPostingCells(r)).flatten()
  }

  val doclenConsistent = {
    val now = view
    now.filter(c => c.key.space == "fl") == rowsIn(now).map(r => rowDoclenCells(r)).flatten()
  }

  val statsConsistent = {
    val now = view
    now.filter(c => c.key.space == "fs") == expectedStatsCells(rowsIn(now))
  }

  val statsNonNegative =
    view.filter(c => c.key.space == "fs").forall(c => c.x >= 0 and c.y >= 0)

  val matchMatchesScan = {
    val now = view
    val rs = rowsIn(now)
    terms.forall(t => {
      val ftsPostings = now.filter(c => c.key.space == "fp" and c.key.a == t)
        .map(c => (c.key.b, c.x))
      val scanPostings = rs.filter(r => docTf(r.doc, t) > 0)
        .map(r => (r.pk, docTf(r.doc, t)))
      val dlOk = ftsPostings.forall(((pk, _)) => {
        val ftsDl = now.filter(c => c.key == lKey(pk)).fold(0, (_, c) => c.x)
        val scanDl = rs.filter(r => r.pk == pk).fold(0, (_, r) => docLen(r.doc))
        ftsDl == scanDl
      })
      and {
        ftsPostings == scanPostings,
        dlOk,
        globalStatsFromFts(now, t) == globalStatsFromRows(rs, t),
      }
    })
  }

  val querySnapshotExact = ids.forall(i => tx.get(i).snapOk)

  val safe = and {
    postingsConsistent,
    doclenConsistent,
    statsConsistent,
    statsNonNegative,
    matchMatchesScan,
    querySnapshotExact,
  }

  // witness: 異ストライプ 2 取引が並行確定する状態。
  val noParallelCrossStripe = not(committedStripes == stripes and
    ids.forall(i => tx.get(i).state == "committed" or tx.get(i).state == "done"))

  // witness: UPDATE と空文書 REPLACE がどちらも完了して整合する状態。
  val noUpdateAndReplace = not(sawUpdate and sawReplace and safe)
}

module q10_fts_bm25 {
  import ftsKv(fault = "none").*

  // 異ストライプ (pk=1 -> stripe 1, pk=2 -> stripe 0) の並行 INSERT は競合せず同時確定する。
  run crossStripeParallelTest = setup(-1, -1)
    .then(beginDml(1, "insert", 1, 1, 0))
    .then(beginDml(2, "insert", 2, 2, 0))
    .then(prepare(1, 1)).then(prepare(2, 1))
    .then(prepare(1, 2)).then(prepare(2, 2))
    .then(decide(1)).then(decide(2))
    .then(finalize(1, 1)).then(finalize(2, 2))
    .expect(safe and not(noParallelCrossStripe))
    .then(finalize(1, 2)).then(finalize(2, 1))
    .expect(safe and store == view)

  // 同ストライプ (pk=1, pk=3 -> stripe 1) の並行 INSERT は fs(1) の読取検証で競合する。
  run sameStripeRaceTest = setup(-1, -1)
    .then(beginDml(1, "insert", 1, 1, 0))
    .then(beginDml(2, "insert", 3, 2, 0))
    .then(prepare(1, 1)).then(prepare(1, 2)).then(decide(1))
    .then(finalize(1, 1)).then(finalize(1, 2))
    .then(prepare(2, 1)).expect(not(valid(2, 2))).then(abort(2))
    .then(beginDml(2, "insert", 3, 2, 0))
    .then(prepare(2, 1)).then(prepare(2, 2)).then(decide(2))
    .then(finalize(2, 1)).then(finalize(2, 2))
    .expect(safe and globalStatsFromFts(store, 1) == (2, 2, 1))

  // UPDATE と空文書 REPLACE の後、旧 posting・doclen が消え docCount は保持される。
  run updateAndEmptyReplaceTest = setup(1, -1)
    .then(beginDml(1, "update", 1, 2, 0))
    .then(prepare(1, 1)).then(prepare(1, 2)).then(decide(1))
    .then(finalize(1, 1)).then(finalize(1, 2))
    .then(beginDml(2, "replace", 1, 0, 0))
    .then(prepare(2, 1)).then(prepare(2, 2)).then(decide(2))
    .then(finalize(2, 1)).then(finalize(2, 2))
    .expect(safe and not(noUpdateAndReplace) and store.size() == 2)

  // 空文書 INSERT → DELETE で f/0x03 ストライプも完全に消える。
  run emptyDocDeleteTest = setup(-1, -1)
    .then(beginDml(1, "insert", 1, 0, 0))
    .then(prepare(1, 1)).then(prepare(1, 2)).then(decide(1))
    .then(finalize(1, 1)).then(finalize(1, 2))
    .expect(safe and globalStatsFromFts(store, 1) == (1, 0, 0))
    .then(beginDml(2, "delete", 1, 0, 0))
    .then(prepare(2, 1)).then(prepare(2, 2)).then(decide(2))
    .then(finalize(2, 1)).then(finalize(2, 2))
    .expect(safe and store == Set())

  // query_write は別ストライプへの並行 INSERT が fs(0) を更新すると競合して弾かれる。
  run queryStatsRaceTest = setup(-1, -1)
    .then(beginDml(1, "insert", 2, 1, 0))
    .then(beginDml(2, "query", 3, 1, 2))
    .then(prepare(1, 1)).then(prepare(1, 2)).then(decide(1))
    .then(finalize(1, 1)).then(finalize(1, 2))
    .expect(not(valid(2, 1)))
    .then(abort(2)).expect(safe)
}

module q10_red_forgot_old_posting_delete { import ftsKv(fault = "forgotOldPosting").* }
module q10_red_stats_no_read_intent { import ftsKv(fault = "statsNoRead").* }
module q10_red_stats_skips_empty_doc { import ftsKv(fault = "statsSkipEmpty").* }
module q10_red_replace_double_counts_stats { import ftsKv(fault = "replaceDoubleCount").* }
module q10_red_non_atomic_commit { import ftsKv(fault = "nonAtomic").* }
module q10_red_query_skips_stats_read { import ftsKv(fault = "querySkipsStats").* }

module ftsDropSweep {
  const fault: str
  // 0: d/, 1: fp(1), 2: fp(2), 3: fl/, 4: fs/ (昇順キー位置)
  pure val slots = Set(0, 1, 2, 3, 4)
  pure def isData(s: int): bool = s == 0
  pure def spanOf(s: int): str = if (s == 0) "d" else "f"

  type Entry = { region: int, tbl: int, slot: int }

  var store: Set[Entry]
  var splitAt: int // 0 は未分割 (全キー Region 1)、1..4 は [0..splitAt-1] が Region 1、[splitAt..4] が Region 2
  var dropped: bool
  // sweepTable が完了したスロット (tableSpans の区間 [d/] または [d/, f/] を昇順に走査)
  var sweptD: int // 0..1 (1 で d/ 完了)
  var sweptF: int // 1..5 (5 で f/ 完了)
  var sweepDone: bool

  // staged DDL: 取引内で tbl=2 (FTS) を作成→書込→DROP または savepoint 巻き戻し→commitStaged
  var staged: Set[int] // 取引が書いた tbl=2 の slot
  var stagedState: str // "none" | "created" | "dropped" | "committed"
  var stagedAlive: bool

  pure def ownerOf(s: int, sp: int): int =
    if (sp == 0 or s < sp) 1 else 2

  pure def headerKnown(s: int): bool =
    if (fault == "stagedLeakF") isData(s) else true

  pure val targetSpans =
    if (fault == "omitFSpan") Set("d") else Set("d", "f")

  action init = all {
    store' = slots.map(s => { region: 1, tbl: 1, slot: s }),
    splitAt' = 0,
    dropped' = false,
    sweptD' = 0,
    sweptF' = 1,
    sweepDone' = false,
    staged' = Set(),
    stagedState' = "none",
    stagedAlive' = false,
  }

  action dropTable1 = all {
    not(dropped),
    dropped' = true,
    store' = store, splitAt' = splitAt, sweptD' = sweptD, sweptF' = sweptF, sweepDone' = sweepDone,
    staged' = staged, stagedState' = stagedState, stagedAlive' = stagedAlive,
  }

  // f/ の途中を含む任意境界での Region Split。
  action split(at: int): bool = all {
    splitAt == 0,
    1 <= at, at <= 4,
    splitAt' = at,
    store' = store.map(e => { ...e, region: ownerOf(e.slot, at) }),
    dropped' = dropped, sweptD' = sweptD, sweptF' = sweptF, sweepDone' = sweepDone,
    staged' = staged, stagedState' = stagedState, stagedAlive' = stagedAlive,
  }

  // sweepTable は区間ごとに現在のルータで担当 Region を引いて昇順に削除する。
  action sweepNextD = {
    val s = sweptD
    val r = ownerOf(s, splitAt)
    all {
      dropped, targetSpans.contains("d"), s < 1,
      store' = store.exclude(Set({ region: r, tbl: 1, slot: s })),
      sweptD' = s + 1,
      splitAt' = splitAt, dropped' = dropped, sweptF' = sweptF, sweepDone' = sweepDone,
      staged' = staged, stagedState' = stagedState, stagedAlive' = stagedAlive,
    }
  }

  action sweepNextF = {
    val s = sweptF
    val r = ownerOf(s, splitAt)
    all {
      dropped, targetSpans.contains("f"), s < 5,
      store' = store.exclude(Set({ region: r, tbl: 1, slot: s })),
      sweptF' = s + 1,
      splitAt' = splitAt, dropped' = dropped, sweptD' = sweptD, sweepDone' = sweepDone,
      staged' = staged, stagedState' = stagedState, stagedAlive' = stagedAlive,
    }
  }

  action finishSweep = all {
    dropped, not(sweepDone),
    not(targetSpans.contains("d")) or sweptD == 1,
    not(targetSpans.contains("f")) or sweptF == 5,
    sweepDone' = true,
    store' = store, splitAt' = splitAt, dropped' = dropped, sweptD' = sweptD, sweptF' = sweptF,
    staged' = staged, stagedState' = stagedState, stagedAlive' = stagedAlive,
  }

  action stagedCreateAndWrite = all {
    stagedState == "none",
    staged' = slots,
    stagedState' = "created",
    stagedAlive' = true,
    store' = store, splitAt' = splitAt, dropped' = dropped, sweptD' = sweptD, sweptF' = sweptF, sweepDone' = sweepDone,
  }

  // 取引内 DROP TABLE または savepoint 巻き戻しで tbl=2 を落とす。
  action stagedDropOrRollback = all {
    stagedState == "created",
    stagedState' = "dropped",
    stagedAlive' = false,
    staged' = staged,
    store' = store, splitAt' = splitAt, dropped' = dropped, sweptD' = sweptD, sweptF' = sweptF, sweepDone' = sweepDone,
  }

  // commitStaged は header(op.key) で tbl=2 と分かった書込のうち破棄済みのものを落とす。
  action commitStaged = {
    val kept =
      if (stagedAlive) staged
      else staged.filter(s => not(headerKnown(s)))
    all {
      stagedState == "created" or stagedState == "dropped",
      stagedState' = "committed",
      staged' = Set(),
      store' = store.union(kept.map(s => { region: ownerOf(s, splitAt), tbl: 2, slot: s })),
      splitAt' = splitAt, dropped' = dropped, sweptD' = sweptD, sweptF' = sweptF, sweepDone' = sweepDone,
      stagedAlive' = stagedAlive,
    }
  }

  action step = any {
    dropTable1,
    sweepNextD,
    sweepNextF,
    finishSweep,
    stagedCreateAndWrite,
    stagedDropOrRollback,
    commitStaged,
    nondet at = Set(1, 2, 3, 4).oneOf()
    split(at),
  }

  val droppedTableEmpty = and {
    not(sweepDone) or not(store.exists(e => e.tbl == 1)),
    not(stagedState == "committed" and not(stagedAlive)) or not(store.exists(e => e.tbl == 2)),
  }

  val noDropSweepAcrossSplit = not(and {
    sweepDone, splitAt > 0, stagedState == "committed", not(stagedAlive),
    store == Set(),
  })
}

module q10_fts_drop_sweep {
  import ftsDropSweep(fault = "none").*

  run dropAcrossSplitTest = init
    .then(dropTable1)
    .then(sweepNextD)
    .then(sweepNextF)
    .then(split(3))
    .then(sweepNextF).then(sweepNextF).then(sweepNextF)
    .then(finishSweep)
    .then(stagedCreateAndWrite).then(stagedDropOrRollback).then(commitStaged)
    .expect(droppedTableEmpty and not(noDropSweepAcrossSplit))
}

module q10_red_drop_omits_f_span { import ftsDropSweep(fault = "omitFSpan").* }
module q10_red_staged_drop_leaks_f { import ftsDropSweep(fault = "stagedLeakF").* }
