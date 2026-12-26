// I8。クラスタ全体の時刻 T のバックアップを R2 に置き、空の接頭辞へ復元する。
//
// 3 つの独立な問いに分ける。つなぐのは部品の中身と目録だけで、どちらも一度決まれば変わらない。
//   backupCut   : 1 回の試行が写す部品は、どの時点で写しても、時刻 T の表のその区間と一致するか。
//   backupStore : 複数の試行の部品と遅れた PUT の中から、目録がちょうど 1 つの試行の、隙間も重なりもない組を指すか。
//   restoreInto : 目録の指す部品が、利用者に途中を見せずに、新しい接頭辞のデータベースになるか。
// 試行ごとに T が違うので、backupStore では部品の中身を (試行, 区間) だけで表す。別の試行の部品が混ざることは、
// 時刻の違う表が混ざることと同じである。
//
// 既にあるモデルが示したことは前提にして、ここでは繰り返さない。
//   Q1・Q6: 固定がある間、R2 の .sst と WAL と末尾から、T の版を欠けも重なりもなく読める。固定が切れた読取は失敗する。
//   Q2    : 確定時刻は全参加者の prep_ts より後。全参加者に適用してから成功を返す。
//   Q3・Q7: Split の子は親の版・時計・固定・版の窓を継ぐ。水和は同じページを何度入れても同じ。
//   Q4    : public の索引は、その版を受け付ける Region の時刻では行と一致する。古い版の予約が残る間は版を締め切らない。
//   Q8    : 試行ごとに分けた出力と、勝者を 1 度だけ決める記録。
//
// backupCut は、実装の次の 2 つに依る。どちらかが変われば、このモデルは成り立たない。
//   - 成功を返すのは、全参加者に確定を適用した後である (docs/overview.md の "Several Regions"、TxDO の commitAndFinalize)。
//     だから、始まる前に成功を返した確定の時刻は、その Region の時計以下になる。
//   - 行の rowid は、明示された値も含めて、確定の前に MetaDO の採番に含める (worker-cache.ts の RowidBlocks.cover。
//     txn-client.ts の確定の直前に呼ぶ)。だから、固定の後に読んだ採番は、T 以前の全ての行の rowid 以上になる。

// 元のクラスタ。Region A がキー 1、Region B がキー 2 と 3 を持つ。Split の後の子は B の時計と固定を継ぐので、
// 時刻については B のままで表す。
module backupCut {
  const fault: str
  pure val regions = Set("A", "B")
  pure def regionOf(k: int): str = if (k == 1) "A" else "B"
  pure def later(a: int, b: int): int = if (a > b) a else b
  // ix は、この版の索引のエントリが見え始める時刻。0 はエントリがない。
  type Version = { key: int, c: int, ix: int }
  type Row = { key: int, c: int }
  type Part = { region: str, rows: Set[Row], ix: Set[int] }
  // acked・waited・ahead は照合用。acked は、試行が始まる前に成功を返した確定。
  type Job = { phase: str, e: int, t: int, counter: int, pins: Set[str], parts: Set[Part],
               acked: Set[Row], waited: bool, ahead: bool }
  pure val idle: Job = { phase: "idle", e: 0, t: 0, counter: 0, pins: Set(), parts: Set(),
                         acked: Set(), waited: false, ahead: false }

  var clock: str -> int
  // Region に適用済みの版 (Q1 の latest と undo)。
  var store: Set[Version]
  // キー 1 と 2 を書く 2PC。prep は各 Region の prep_ts (0 は未予約)、commitTs は 0 が未決定、-1 が中止。
  var tx: { prep: str -> int, commitTs: int, applied: Set[str] }
  // Region B への 1PC の INSERT (キー 3)。rowid は MetaDO から受け取った範囲。
  var ins: { rowid: int, c: int }
  // epoch 1 は索引が write_only、2 は public、3 は外している途中。min は全 Region がまだ受け付ける最も古い版。
  // 3 で min が 2 の間は write_only (全ての書込がまだ索引を保つ)、min が 3 になれば delete_only 以降。
  // fence・dropTs・dropped は、索引を一度に外す DDL (取引の中の DROP INDEX や DROP TABLE。Q9) の 2PC。fence は各 Region の prep_ts、
  // dropTs は 0 が未決定、-1 が中止、dropped は適用して E を締め切った Region。
  var meta: { counter: int, epoch: int, min: int, sweepTs: int, fence: str -> int, dropTs: int, dropped: Set[str] }
  var job: Job

  action init = all {
    clock' = regions.mapBy(r => 0),
    store' = Set({ key: 1, c: 0, ix: 0 }, { key: 2, c: 0, ix: 0 }),
    tx' = { prep: regions.mapBy(r => 0), commitTs: 0, applied: Set() },
    ins' = { rowid: 0, c: 0 },
    meta' = { counter: 2, epoch: 1, min: 1, sweepTs: 0, fence: regions.mapBy(r => 0), dropTs: 0, dropped: Set() },
    job' = idle,
  }
  val now = later(clock.get("A"), clock.get("B"))
  // write_only・public の版が開いている間は、書込が自分のエントリを同じ時刻で書く。
  def entry(r: str, c: int): int = if (meta.min < 3 and not(meta.dropped.contains(r))) c else 0
  // 一度に外す DDL の予約は、書込の予約を持たないことがある。後から来た書込と DDL は、その決着を待つ。
  def fenced(r: str): bool = meta.fence.get(r) > 0 and meta.dropTs >= 0 and not(meta.dropped.contains(r))

  // ---- 利用者の書込 ----
  action allocate = all {
    ins.rowid == 0,
    meta' = { ...meta, counter: meta.counter + 1 }, ins' = { ...ins, rowid: meta.counter + 1 },
    clock' = clock, store' = store, tx' = tx, job' = job,
  }
  action insert = {
    val c = clock.get("B") + 1
    all {
      ins.rowid != 0, ins.c == 0, not(fenced("B")),
      ins' = { ...ins, c: c }, clock' = clock.set("B", c),
      store' = store.union(Set({ key: 3, c: c, ix: entry("B", c) })),
      tx' = tx, meta' = meta, job' = job,
    }
  }
  action prepare(r: str): bool = {
    val p = clock.get(r) + 1
    all {
      tx.prep.get(r) == 0, tx.commitTs == 0, not(fenced(r)),
      tx' = { ...tx, prep: tx.prep.set(r, p) }, clock' = clock.set(r, p),
      store' = store, ins' = ins, meta' = meta, job' = job,
    }
  }
  action decide = all {
    tx.commitTs == 0, regions.forall(r => tx.prep.get(r) > 0),
    tx' = { ...tx, commitTs: later(tx.prep.get("A"), tx.prep.get("B")) + 1 },
    clock' = clock, store' = store, ins' = ins, meta' = meta, job' = job,
  }
  // 期限の切れた予約は、待たされた側が中止に倒せる。
  action abort = all {
    tx.commitTs == 0, regions.exists(r => tx.prep.get(r) > 0),
    tx' = { ...tx, commitTs: -1 },
    clock' = clock, store' = store, ins' = ins, meta' = meta, job' = job,
  }
  action apply(r: str): bool = all {
    tx.commitTs > 0, not(tx.applied.contains(r)),
    store' = store.union(Set({ key: if (r == "A") 1 else 2, c: tx.commitTs, ix: entry(r, tx.commitTs) })),
    clock' = clock.set(r, later(clock.get(r), tx.commitTs)),
    tx' = { ...tx, applied: tx.applied.union(Set(r)) },
    ins' = ins, meta' = meta, job' = job,
  }
  def unresolved(r: str): bool = tx.prep.get(r) > 0 and tx.commitTs >= 0 and not(tx.applied.contains(r))
  def blocked(r: str, t: int): bool = unresolved(r) and tx.prep.get(r) < t

  // ---- 索引のオンライン DDL (Q4 を 3 つの版に縮めたもの) ----
  // backfill は時刻 S の版としてエントリを書く。public の版を開く Region は、時計を S より後へ進める。
  action publishIndex = {
    val s = now + 1
    all {
      meta.epoch == 1,
      store' = store.map(v => if (v.ix == 0) { ...v, ix: s } else v),
      clock' = regions.mapBy(r => s + 1), meta' = { ...meta, epoch: 2 },
      tx' = tx, ins' = ins, job' = job,
    }
  }
  // 実装は、締め切る版より古い版の予約だけを待つ。書込のエントリは予約のときに決まるが、ここでは適用のときに決めるので、
  // 全ての予約を待つ形に強めて、2 つを同じにしてある。
  action close = all {
    meta.min < meta.epoch, regions.forall(r => not(unresolved(r))),
    meta' = { ...meta, min: meta.epoch },
    clock' = clock, store' = store, tx' = tx, ins' = ins, job' = job,
  }
  action dropIndex = all {
    meta.epoch == 2, meta.min == 2, meta.dropTs == -1 or regions.forall(r => meta.fence.get(r) == 0), meta' = { ...meta, epoch: 3 },
    clock' = clock, store' = store, tx' = tx, ins' = ins, job' = job,
  }
  // 掃除の墓標の時刻は、全 Region の時計より後に決まる。DROP TABLE の掃除も、表の版を締め切った後に同じ形で進む。
  action sweepIndex = all {
    meta.epoch == 3, meta.min == 3, meta.sweepTs == 0,
    meta' = { ...meta, sweepTs: now + 1 }, clock' = regions.mapBy(r => now + 1),
    store' = store, tx' = tx, ins' = ins, job' = job,
  }

  // ---- 索引を一度に外す DDL (Q9) ----
  // 全 Region で 2PC の予約を取り、確定時刻 c に E を締め切る。掃除の墓標も時刻 c に書く。c は予約の時刻だけで決まるので、
  // 予約より後に進んだ時計や、その時計で選んだ T より前になりうる。
  action fence(r: str): bool = {
    val p = clock.get(r) + 1
    all {
      meta.epoch == 2, meta.min == 2, meta.dropTs == 0, meta.fence.get(r) == 0, not(unresolved(r)),
      meta' = { ...meta, fence: meta.fence.set(r, p) }, clock' = clock.set(r, p),
      store' = store, tx' = tx, ins' = ins, job' = job,
    }
  }
  action decideDrop = all {
    meta.dropTs == 0, regions.forall(r => meta.fence.get(r) > 0),
    meta' = { ...meta, dropTs: later(meta.fence.get("A"), meta.fence.get("B")) + 1 },
    clock' = clock, store' = store, tx' = tx, ins' = ins, job' = job,
  }
  action abortDrop = all {
    meta.dropTs == 0, regions.exists(r => meta.fence.get(r) > 0), meta' = { ...meta, dropTs: -1 },
    clock' = clock, store' = store, tx' = tx, ins' = ins, job' = job,
  }
  // 物理時計は、要求がなくても進む。DDL の予約が残る間に確定時刻を追い越せる分だけ進める (ほかの操作は書込が時計を進める)。
  action tick = all {
    fenced("B"), clock.get("B") < meta.fence.get("B") + 2, clock' = clock.set("B", clock.get("B") + 1),
    meta' = meta, store' = store, tx' = tx, ins' = ins, job' = job,
  }
  // 最後の Region に適用したら、次の版を公開して掃除する。
  action applyDrop(r: str): bool = {
    val dropped = meta.dropped.union(Set(r))
    all {
      meta.dropTs > 0, not(meta.dropped.contains(r)),
      meta' = if (dropped == regions) { ...meta, dropped: dropped, epoch: 3, min: 3, sweepTs: meta.dropTs }
              else { ...meta, dropped: dropped },
      clock' = clock.set(r, later(clock.get(r), meta.dropTs)),
      store' = store, tx' = tx, ins' = ins, job' = job,
    }
  }

  // ---- バックアップの 1 回の試行 ----
  val ackedNow: Set[Row] = (if (ins.c > 0) Set({ key: 3, c: ins.c }) else Set())
    .union(if (tx.applied == regions) Set({ key: 1, c: tx.commitTs }, { key: 2, c: tx.commitTs }) else Set())
  action begin = all {
    job.phase == "idle",
    job' = { ...job, phase: "began", acked: ackedNow, e: if (fault == "catalogLate") 0 else meta.epoch,
             counter: if (fault == "counterEarly") meta.counter else 0 },
    clock' = clock, store' = store, tx' = tx, ins' = ins, meta' = meta,
  }
  action pickT = all {
    job.phase == "began",
    job' = { ...job, phase: "pinning", t: if (fault == "ownClock") clock.get("A") else now,
             ahead: clock.get("B") > clock.get("A") },
    clock' = clock, store' = store, tx' = tx, ins' = ins, meta' = meta,
  }
  // Region は E を締め切っていれば断り、試行はそこで終わる。固定は時計を T まで進めるので、以後の予約は T より後になる。
  // T より前に予約した DDL があれば、固定はまだ成立しない。その DDL は T 以前の時刻で確定しうるからである。中止なら成立し、確定なら
  // E の検査で断られる。待っている間も時計は T へ進む (knock)。
  def awaitsDrop(r: str): bool = fenced(r) and meta.fence.get(r) < job.t
  action knock(r: str): bool = all {
    job.phase == "pinning", not(job.pins.contains(r)), awaitsDrop(r), clock.get(r) < job.t,
    clock' = clock.set(r, job.t), job' = job, store' = store, tx' = tx, ins' = ins, meta' = meta,
  }
  action pin(r: str): bool = all {
    job.phase == "pinning", not(job.pins.contains(r)),
    fault == "noEpochCheck" or fault == "catalogLate" or (job.e >= meta.min and not(meta.dropped.contains(r) and job.e < 3)),
    fault == "ignoreFence" or not(awaitsDrop(r)),
    clock' = clock.set(r, later(clock.get(r), job.t)),
    job' = { ...job, pins: job.pins.union(Set(r)), waited: job.waited or blocked(r, job.t) },
    store' = store, tx' = tx, ins' = ins, meta' = meta,
  }
  // 全 Region を固定した後に採番を写す。カタログは最初に読んだ E のものを使い、読み直さない。
  action settle = all {
    job.phase == "pinning", job.pins == regions,
    job' = { ...job, phase: "exporting", counter: if (fault == "counterEarly") job.counter else meta.counter,
             e: if (fault == "catalogLate") meta.epoch else job.e },
    clock' = clock, store' = store, tx' = tx, ins' = ins, meta' = meta,
  }
  val listed = job.e == 2 or (fault == "writeOnlyIndex" and job.e == 1)
  def partOf(r: str): Part = {
    val own = store.filter(v => regionOf(v.key) == r)
    val seen = own.filter(v => v.c <= job.t and not(own.exists(w => w.key == v.key and v.c < w.c and w.c <= job.t)))
    val entries = seen.filter(v => v.ix != 0 and v.ix <= job.t and (meta.sweepTs == 0 or job.t < meta.sweepTs))
    { region: r, rows: seen.map(v => { key: v.key, c: v.c }), ix: if (listed) entries.map(v => v.key) else Set() }
  }
  // T より前の予約が決着するまで、その Region は写せない。写すのはいつでもよく、Split や .sst の作り直しの前でも後でもよい。
  action exportPart(r: str): bool = all {
    job.phase == "exporting", not(job.parts.exists(p => p.region == r)),
    fault == "ignoreIntent" or not(blocked(r, job.t)),
    job' = { ...job, parts: job.parts.union(Set(partOf(r))) },
    clock' = clock, store' = store, tx' = tx, ins' = ins, meta' = meta,
  }
  action finish = all {
    job.phase == "exporting", job.parts.map(p => p.region) == regions,
    job' = { ...job, phase: "done" },
    clock' = clock, store' = store, tx' = tx, ins' = ins, meta' = meta,
  }
  action step = any {
    allocate, insert, decide, abort, publishIndex, close, dropIndex, sweepIndex, decideDrop, abortDrop, tick, begin, pickT, settle, finish,
    nondet r = regions.oneOf()
    any { prepare(r), apply(r), fence(r), applyDrop(r), knock(r), pin(r), exportPart(r) },
  }

  // 決定済みの確定。Region への適用の進み具合に依らない。
  val committed: Set[Row] = Set({ key: 1, c: 0 }, { key: 2, c: 0 })
    .union(if (ins.c > 0) Set({ key: 3, c: ins.c }) else Set())
    .union(if (tx.commitTs > 0) Set({ key: 1, c: tx.commitTs }, { key: 2, c: tx.commitTs }) else Set())
  val truth = committed.filter(v => v.c <= job.t and
    not(committed.exists(w => w.key == v.key and v.c < w.c and w.c <= job.t)))
  // 写した後に T 以前の確定が増えれば、ここで破れる。取引の片方だけが写ることもない。
  val exactCut = job.parts.forall(p => p.rows == truth.filter(v => regionOf(v.key) == p.region))
  val ackedIncluded = job.parts.forall(p => job.acked.forall(a =>
    regionOf(a.key) != p.region or p.rows.exists(v => v.key == a.key and v.c >= a.c)))
  def rowidOf(v: Row): int = if (v.key == 3) ins.rowid else v.key
  val counterCovers = job.parts.forall(p => p.rows.forall(v => rowidOf(v) <= job.counter))
  val indexExact = job.parts.forall(p => p.ix == (if (listed) p.rows.map(v => v.key) else Set()))
  val safe = exactCut and ackedIncluded and counterCovers and indexExact

  // A の予約を待って T 以前の確定を両方の Region から写し、始まる前に B の進んだ時計で確定した INSERT も入っている。
  val noWaitedCut = not(and {
    job.phase == "done", job.waited, job.ahead, tx.commitTs > 0, tx.commitTs <= job.t,
    job.acked == Set({ key: 3, c: ins.c }), job.counter == 3,
  })
  // public の版で固定した後に索引が外され、掃除も済んだ。部品は掃除の後に写したが、T の索引は行と一致している。
  val noCutAcrossDrop = not(and {
    job.phase == "done", job.e == 2, meta.sweepTs > 0,
    job.parts.forall(p => p.ix != Set() and p.ix == p.rows.map(v => v.key)),
  })
  // T より前に予約した DDL の決着を待って固定し、その DDL が中止された。
  val noCutAfterAbortedDrop = not(job.phase == "done" and job.e == 2 and meta.dropTs == -1 and
    regions.exists(r => meta.fence.get(r) > 0 and meta.fence.get(r) < job.t))
  // 固定の後に予約した DDL が索引を一度に外し、掃除も済んだ後に写した。T の索引は行と一致している。
  val noCutBesideDrop = not(and {
    job.phase == "done", job.e == 2, meta.dropTs > job.t, meta.dropped == regions,
    job.parts.forall(p => p.ix != Set() and p.ix == p.rows.map(v => v.key)),
  })
  // 索引が public になる前のカタログで始めた試行は、途中で public になっても、索引をカタログにも部品にも入れない。
  val noCutBeforePublic = not(job.phase == "done" and job.e == 1 and meta.epoch == 2 and
    store.exists(v => v.ix != 0 and v.ix <= job.t))
}

// backups/<id>/ の下の R2 のオブジェクト。同じ id を 2 つの進行役が進める。部品の切れ目は Split で変わる。
module backupStore {
  const fault: str
  pure val allKeys = Set(1, 2, 3)
  pure val drivers = Set(1, 2)
  // 中身は (試行, 区間) で決まる。試行ごとに T が違うので、別の試行の同じ区間は別の中身である。
  type Part = { attempt: int, lo: int, hi: int }
  // キーは試行と、区間の両端 (実装では Region の ID) で決まる。親と子の区間は先頭のキーが同じになる。
  pure def path(p: Part): int =
    (if (fault == "unscoped") 0 else p.attempt * 100) + p.lo * 10 + (if (fault == "startKeyPath") 0 else p.hi)
  pure def tiles(ps: Set[Part]): bool = allKeys.forall(k => ps.filter(p => p.lo <= k and k <= p.hi).size() == 1)
  pure def covers(ps: Set[Part]): bool = allKeys.forall(k => ps.exists(p => p.lo <= k and k <= p.hi))

  var split: bool
  var runs: int -> { phase: str, sent: Set[Part] }
  // 送った PUT は、進行役が消えた後にも、目録や削除の後にも届く。
  var inflight: Set[Part]
  var r2: Set[Part]
  // state は none・complete・deleted。deleted は消した印で、以後この id の目録は置けない。
  var manifest: { state: str, parts: Set[Part] }
  // 照合用。written はこれまでに置いた目録の全て。
  var written: Set[Set[Part]]
  var events: { late: bool, wiped: bool }

  action init = all {
    split' = false, runs' = drivers.mapBy(d => { phase: "idle", sent: Set() }),
    inflight' = Set(), r2' = Set(), manifest' = { state: "none", parts: Set() }, written' = Set(),
    events' = { late: false, wiped: false },
  }
  val layout = if (split) Set((1, 1), (2, 2), (3, 3)) else Set((1, 1), (2, 3))
  action start(d: int): bool = all {
    runs.get(d).phase == "idle", manifest.state == "none",
    runs' = runs.set(d, { ...runs.get(d), phase: "exporting" }),
    split' = split, inflight' = inflight, r2' = r2, manifest' = manifest, written' = written, events' = events,
  }
  action splitRegion = all {
    not(split), split' = true,
    runs' = runs, inflight' = inflight, r2' = r2, manifest' = manifest, written' = written, events' = events,
  }
  action send(d: int, span: (int, int)): bool = {
    val p = { attempt: d, lo: span._1, hi: span._2 }
    all {
      runs.get(d).phase == "exporting", layout.contains(span), not(runs.get(d).sent.contains(p)),
      runs' = runs.set(d, { ...runs.get(d), sent: runs.get(d).sent.union(Set(p)) }),
      inflight' = inflight.union(Set(p)),
      split' = split, r2' = r2, manifest' = manifest, written' = written, events' = events,
    }
  }
  action deliver(p: Part): bool = all {
    inflight.contains(p), inflight' = inflight.exclude(Set(p)),
    r2' = r2.filter(q => path(q) != path(p)).union(Set(p)),
    events' = { ...events, late: events.late or (runs.get(p.attempt).phase == "dead" and manifest.state == "complete") },
    split' = split, runs' = runs, manifest' = manifest, written' = written,
  }
  action crash(d: int): bool = all {
    runs.get(d).phase == "exporting", runs' = runs.set(d, { ...runs.get(d), phase: "dead" }),
    split' = split, inflight' = inflight, r2' = r2, manifest' = manifest, written' = written, events' = events,
  }
  // 進行役が目録に載せるのは、自分が送って応答を受け取った部品のうち、隙間も重なりもない 1 組。R2 を LIST して決めない。
  // 目録は「無ければ書く」で置く。消した印があるときも置けない。
  action commit(d: int, parts: Set[Part]): bool = {
    val sent = runs.get(d).sent
    val acked = sent.exclude(inflight)
    all {
      runs.get(d).phase == "exporting",
      parts.subseteq(if (fault == "manifestFirst") sent else acked),
      if (fault == "listAll") parts == acked and covers(parts) else tiles(parts),
      manifest.state == "none" or fault == "unconditional",
      manifest' = { state: "complete", parts: parts }, written' = written.union(Set(parts)),
      runs' = runs.set(d, { ...runs.get(d), phase: "done" }),
      split' = split, inflight' = inflight, r2' = r2, events' = events,
    }
  }
  // 先に置かれた目録を見つけた進行役は、それを自分の答えにする。
  action adopt(d: int): bool = all {
    runs.get(d).phase == "exporting", manifest.state == "complete",
    runs' = runs.set(d, { ...runs.get(d), phase: "done" }),
    split' = split, inflight' = inflight, r2' = r2, manifest' = manifest, written' = written, events' = events,
  }
  // バックアップが終わっても何も消さない。負けた試行の部品も、遅れて届いた部品も、deleteBackup まで残る。
  // 消してよいのは消した印がある間だけで、そのときは全てが対象になる。sweep は deleteBackup の後半で、何度呼んでもよい。
  val garbage = if (manifest.state == "deleted") r2 else Set()
  action sweep = all {
    garbage != Set(), r2' = r2.exclude(garbage),
    split' = split, runs' = runs, inflight' = inflight, manifest' = manifest, written' = written, events' = events,
  }
  // 終わっていないバックアップも消せる。印を先に置き、backups/<id>/ の下の印の他の全てを sweep が消す。
  action deleteBackup = all {
    manifest.state != "deleted", not(events.wiped),
    manifest' = { state: if (fault == "noTombstone") "none" else "deleted", parts: Set() },
    r2' = if (fault == "noTombstone") Set() else r2, events' = { ...events, wiped: true },
    split' = split, runs' = runs, inflight' = inflight, written' = written,
  }
  action step = any {
    splitRegion, sweep, deleteBackup,
    nondet d = drivers.oneOf()
    any {
      start(d), crash(d), adopt(d),
      nondet span = Set((1, 1), (2, 3), (2, 2), (3, 3)).oneOf()
      send(d, span),
      nondet parts = runs.get(d).sent.powerset().oneOf()
      commit(d, parts),
    },
    nondet p = inflight.oneOf()
    deliver(p),
  }

  // 目録があれば、指す部品は全て R2 にあり、1 つの試行のもので、全てのキーをちょうど 1 度ずつ覆う。
  val completeOnly = manifest.state != "complete" or and {
    tiles(manifest.parts), manifest.parts.subseteq(r2), manifest.parts.map(p => p.attempt).size() == 1,
  }
  val oneManifest = written.size() <= 1 and (manifest.state != "complete" or written == Set(manifest.parts))
  val safe = completeOnly and oneManifest

  // 試行 1 は Split の前に (2,3) を写して消え、その PUT は試行 2 の目録の後に届いた。目録は Split の後の 3 つの部品を指し、
  // 遅れて届いた部品は、目録に指されないまま残っている。
  val noLateLoser = not(and {
    manifest.state == "complete", manifest.parts == Set((1, 1), (2, 2), (3, 3)).map(s => { attempt: 2, lo: s._1, hi: s._2 }),
    events.late, runs.get(1).phase == "dead", r2 == manifest.parts.union(Set({ attempt: 1, lo: 2, hi: 3 })),
  })
  // 1 つの試行が Split をまたぎ、親の (2,3) と子の (2,2) の両方を持ったまま、重なりのない組を選んで終えた。
  val noMixedLayout = not(manifest.state == "complete" and
    drivers.exists(d => runs.get(d).phase == "done" and runs.get(d).sent.exclude(inflight).size() == 4))
  // 部品が全て揃った試行が残っているのに消され、その試行は目録を置けない。
  val noDeleteRace = not(manifest.state == "deleted" and written == Set() and r2 == Set() and
    drivers.exists(d => runs.get(d).phase == "exporting" and tiles(runs.get(d).sent.exclude(inflight))))
}

// 空の接頭辞への復元。元のクラスタの状態はこのモジュールに現れない (復元は元を読みも書きもしない)。
// B(1) は消されることがある。B(2) は、同じ接頭辞への 2 つ目の復元のためだけにある。
module restoreInto {
  const fault: str
  pure val ids = Set(1, 2)
  pure val allKeys = Set(1, 2, 3)
  pure def pinTs(id: int): int = id + 1
  // 目録が持つ採番。B の rowid はキーと同じ 1..3。
  pure val counter = 3
  pure val parts = Set(1, 2)
  pure def partKeys(p: int): Set[int] = if (p == 1) Set(1) else Set(2, 3)
  // 復元先の Region は、部品とは違う切れ目にする。
  pure val names = Set("X", "Y")
  pure def span(r: str): Set[int] = if (r == "X") Set(1, 2) else Set(3)
  pure def needs(r: str): Set[int] = parts.filter(p => partKeys(p).intersect(span(r)) != Set())
  pure def later(a: int, b: int): int = if (a > b) a else b
  // from は行の出所。バックアップの id か、復元の後の書込 (9)。
  type Row = { key: int, c: int, from: int }
  type Region = { data: Set[Row], parts: Set[(int, int)], clock: int, ready: bool }
  type Obs = { status: str, exact: bool, wrote: bool }

  var backup: { deleted: bool, parts: Set[int] }
  var meta: { phase: str, id: int, counter: int }
  var region: str -> Region
  // 進行役の手元の記憶。消えれば無くなる。
  var known: Set[str]
  var client: { wrote: bool, rowid: int }
  // 照合用。
  var observed: Set[Obs]
  var events: { crashed: bool }

  action init = all {
    backup' = { deleted: false, parts: parts }, meta' = { phase: "empty", id: 0, counter: 0 },
    region' = names.mapBy(r => { data: Set(), parts: Set(), clock: 0, ready: false }),
    known' = Set(), client' = { wrote: false, rowid: 0 }, observed' = Set(), events' = { crashed: false },
  }
  // MetaDO が、空であることの検査と「復元中」の記録を 1 つのトランザクションで行う。同じ id の呼び直しは続きを進めるだけ。
  action begin(id: int): bool = all {
    meta.phase == "empty" or (fault == "usedPrefix" and meta.id != id),
    id != 1 or not(backup.deleted),
    meta' = { ...meta, phase: if (fault == "routesFirst") "published" else "restoring", id: id }, known' = Set(),
    backup' = backup, region' = region, client' = client, observed' = observed, events' = events,
  }
  val open = meta.phase == "restoring" or (fault == "routesFirst" and meta.phase == "published")
  action hydrate(r: str, p: int): bool = {
    val at = region.get(r)
    val present = meta.id != 1 or backup.parts.contains(p)
    val rows = partKeys(p).intersect(span(r)).map(k => { key: k, c: pinTs(meta.id), from: meta.id })
    all {
      open, not(at.ready), needs(r).contains(p), not(at.parts.contains((meta.id, p))),
      present or fault == "skipMissing",
      region' = region.set(r, { ...at, data: if (present) at.data.union(rows) else at.data,
                                parts: at.parts.union(Set((meta.id, p))) }),
      backup' = backup, meta' = meta, known' = known, client' = client, observed' = observed, events' = events,
    }
  }
  // 要る部品を全て入れた Region だけが、時計の下限 T を継いで要求を受け付け始める。済んでいれば、そう答えるだけ。
  action confirm(r: str): bool = {
    val at = region.get(r)
    all {
      open, at.ready or needs(r).forall(p => at.parts.contains((meta.id, p))),
      region' = region.set(r, { ...at, ready: true,
        clock: if (at.ready or fault == "noFloor") at.clock else later(at.clock, pinTs(meta.id)) }),
      known' = known.union(Set(r)),
      backup' = backup, meta' = meta, client' = client, observed' = observed, events' = events,
    }
  }
  // カタログ・採番・経路を 1 つのトランザクションで公開する。
  action publish = all {
    meta.phase == "restoring", known == names,
    meta' = { ...meta, phase: "published", counter: if (fault == "dropCounter") meta.counter else counter },
    backup' = backup, region' = region, known' = known, client' = client, observed' = observed, events' = events,
  }
  action crash = all {
    meta.phase == "restoring", known != Set(), not(events.crashed),
    known' = Set(), events' = { crashed: true },
    backup' = backup, meta' = meta, region' = region, client' = client, observed' = observed,
  }

  // ---- 利用者 ----
  val rows = names.map(r => region.get(r).data).flatten()
  val newest = rows.filter(v => not(rows.exists(w => w.key == v.key and v.c < w.c)))
  val expected = allKeys.map(k => (k, if (k == 1 and client.wrote) 9 else meta.id))
  action read = {
    val obs = if (meta.phase == "published")
        { status: "ok", exact: newest.map(v => (v.key, v.from)) == expected and newest.size() == allKeys.size(),
          wrote: client.wrote }
      else { status: if (meta.phase == "empty") "empty" else "unavailable", exact: true, wrote: false }
    all {
      observed' = observed.union(Set(obs)),
      backup' = backup, meta' = meta, region' = region, known' = known, client' = client, events' = events,
    }
  }
  action write = {
    val at = region.get("X")
    all {
      meta.phase == "published", at.ready, not(client.wrote),
      region' = region.set("X", { ...at, clock: at.clock + 1,
                                  data: at.data.union(Set({ key: 1, c: at.clock + 1, from: 9 })) }),
      client' = { ...client, wrote: true },
      backup' = backup, meta' = meta, known' = known, observed' = observed, events' = events,
    }
  }
  action allocate = all {
    meta.phase == "published", client.rowid == 0,
    meta' = { ...meta, counter: meta.counter + 1 }, client' = { ...client, rowid: meta.counter + 1 },
    backup' = backup, region' = region, known' = known, observed' = observed, events' = events,
  }
  // 消した印を置いてから、部品を 1 つずつ消す。復元が読んでいる最中でもよい。
  action deleteBackup = all {
    not(backup.deleted), backup' = { ...backup, deleted: true },
    meta' = meta, region' = region, known' = known, client' = client, observed' = observed, events' = events,
  }
  action deletePart(p: int): bool = all {
    backup.deleted, backup.parts.contains(p), backup' = { ...backup, parts: backup.parts.exclude(Set(p)) },
    meta' = meta, region' = region, known' = known, client' = client, observed' = observed, events' = events,
  }
  action step = any {
    publish, crash, read, write, allocate, deleteBackup,
    nondet id = ids.oneOf()
    begin(id),
    nondet p = parts.oneOf()
    any {
      deletePart(p),
      nondet r = names.oneOf()
      hydrate(r, p),
    },
    nondet r = names.oneOf()
    confirm(r),
  }

  // 利用者が見るのは、空のデータベース (復元の前)、使えない (復元中)、B の全てとその後の自分の書込、のどれか。
  val restoreAtomic = observed.forall(o => o.exact)
  val afterRestore = and {
    rows.forall(v => v.from != 9 or v.c > pinTs(meta.id)),
    not(client.wrote) or newest.exists(v => v.key == 1 and v.from == 9),
    client.rowid == 0 or client.rowid > counter,
  }
  val safe = restoreAtomic and afterRestore

  // 進行役が途中で消え、その間に利用者は「使えない」を見た。続きを進めて公開した後、上書きと新しい rowid が正しく見えた。
  val noResumedRestore = not(and {
    meta.phase == "published", events.crashed, client.rowid == counter + 1,
    observed.contains({ status: "unavailable", exact: true, wrote: false }),
    observed.contains({ status: "ok", exact: true, wrote: true }),
  })
  // X が部品 1 を入れた後にバックアップが消され、部品 2 が無くなった。復元は公開できないまま残る。
  val noDeletedMidway = not(meta.phase == "restoring" and backup.parts == Set(1) and
    region.get("X").parts == Set((1, 1)) and observed.contains({ status: "unavailable", exact: true, wrote: false }))
}

module q12_backup_cut {
  import backupCut(fault = "none").*
  // 両方の予約 (1) は T=2 より前。B は INSERT で時計が進んでいる。固定は予約の決着を待ち、確定 (2) は両方の部品に入る。
  run waitedTest = init.then(allocate).then(prepare("A")).then(prepare("B")).then(insert).then(begin).then(pickT)
    .then(pin("A")).then(pin("B")).then(settle).then(decide).then(apply("B")).then(exportPart("B"))
    .then(apply("A")).then(exportPart("A")).then(finish)
    .expect(safe and not(noWaitedCut) and job.t == 2 and
      job.parts.map(p => p.rows).flatten() == Set({ key: 1, c: 2 }, { key: 2, c: 2 }, { key: 3, c: 2 }))
  // B を固定した後に B が予約すれば、確定は T より後になり、どちらの部品にも入らない。
  run afterPinTest = init.then(prepare("A")).then(begin).then(pickT).then(pin("B")).then(prepare("B")).then(pin("A"))
    .then(settle).then(decide).then(apply("A")).then(apply("B")).then(exportPart("A")).then(exportPart("B")).then(finish)
    .expect(safe and tx.commitTs > job.t and job.parts.map(p => p.rows).flatten() == Set({ key: 1, c: 0 }, { key: 2, c: 0 }))
  // public の版で固定した後なら、索引を外して掃除まで済んでも、T の索引は行と一致する。
  run dropTest = init.then(publishIndex).then(close).then(begin).then(dropIndex).then(pickT).then(pin("A")).then(pin("B"))
    .then(settle).then(close).then(sweepIndex).then(exportPart("A")).then(exportPart("B")).then(finish)
    .expect(safe and not(noCutAcrossDrop))
  // DDL の予約 (3) は、進んだ B の時計で選んだ T=5 の前にあり、4 で確定しうる。両方の Region が決着を待ち、中止なら固定できる。
  run abortedDropTest = init.then(publishIndex).then(close).then(fence("A")).then(fence("B")).then(tick).then(tick).then(begin).then(pickT)
    .then(knock("A")).then(abortDrop).then(pin("A")).then(pin("B")).then(settle).then(exportPart("A")).then(exportPart("B")).then(finish)
    .expect(safe and job.t == 5 and not(noCutAfterAbortedDrop))
  // 4 で確定したなら、E は締め切られていて、固定は断られる。
  run committedDropTest = init.then(publishIndex).then(close).then(fence("A")).then(fence("B")).then(tick).then(tick).then(begin).then(pickT)
    .then(decideDrop).then(applyDrop("A")).then(applyDrop("B"))
    .then(all { assert(meta.dropTs == 4 and job.t == 5), pin("A") }).fail()
  // 固定の後の予約は T より後になる。DDL が確定して掃除まで済んでも、T の索引は残る。
  run besideDropTest = init.then(publishIndex).then(close).then(begin).then(pickT).then(pin("A")).then(pin("B")).then(settle)
    .then(fence("A")).then(fence("B")).then(decideDrop).then(applyDrop("A")).then(applyDrop("B"))
    .then(exportPart("A")).then(exportPart("B")).then(finish)
    .expect(safe and not(noCutBesideDrop))
}
module q12_backup_store {
  import backupStore(fault = "none").*
  pure def part(a: int, lo: int, hi: int): Part = { attempt: a, lo: lo, hi: hi }
  run lateTest = init.then(start(1)).then(send(1, (2, 3))).then(crash(1)).then(start(2)).then(splitRegion)
    .then(send(2, (1, 1))).then(send(2, (2, 2))).then(send(2, (3, 3)))
    .then(deliver(part(2, 1, 1))).then(deliver(part(2, 2, 2))).then(deliver(part(2, 3, 3)))
    .then(commit(2, Set(part(2, 1, 1), part(2, 2, 2), part(2, 3, 3)))).then(deliver(part(1, 2, 3)))
    .expect(safe and not(noLateLoser) and garbage == Set())
    .then(deleteBackup).expect(safe and garbage == r2 and r2.size() == 4).then(sweep).expect(safe and r2 == Set())
  // 消した後は、部品が揃っている試行も、遅れて届く PUT も、目録を作れない。遅れて届いた部品は、もう一度消せば無くなる。
  run deleteTest = init.then(start(1)).then(send(1, (1, 1))).then(send(1, (2, 3))).then(deliver(part(1, 1, 1)))
    .then(deleteBackup).then(sweep).then(deliver(part(1, 2, 3)))
    .expect(safe and manifest.state == "deleted" and garbage == Set(part(1, 2, 3))).then(sweep)
    .expect(safe and r2 == Set())
}
module q12_restore {
  import restoreInto(fault = "none").*
  run resumeTest = init.then(read).then(begin(1)).then(hydrate("X", 1)).then(hydrate("Y", 2)).then(confirm("Y"))
    .then(crash).then(read).then(hydrate("X", 2)).then(confirm("X")).then(confirm("Y")).then(publish)
    .then(write).then(allocate).then(read).then(deleteBackup).then(deletePart(1)).then(read)
    .expect(safe and not(noResumedRestore) and region.get("X").clock == 3 and
      observed.contains({ status: "empty", exact: true, wrote: false }))
  run deletedTest = init.then(begin(1)).then(hydrate("X", 1)).then(deleteBackup).then(deletePart(2)).then(read)
    .expect(safe and not(noDeletedMidway) and known == Set())
}

// 固定した Region の、T より前の未決定の予約を待たずに写す。後で T 以前に確定し、取引の片方だけが写る。
module q12_red_export_ignores_intent { import backupCut(fault = "ignoreIntent").* }
// T を 1 つの時計だけで決める。先に進んだ Region で、始まる前に成功を返した確定が入らない。
module q12_red_own_clock_only { import backupCut(fault = "ownClock").* }
// 採番を固定の前に写す。その後に範囲を受け取って T 以前に確定した行の rowid を、戻した DB がもう一度配る。
module q12_red_counter_before_pin { import backupCut(fault = "counterEarly").* }
// write_only の索引を public として写す。backfill の済んでいない行のエントリが無い。
module q12_red_write_only_index_as_public { import backupCut(fault = "writeOnlyIndex").* }
// カタログを固定の後に読む。T より後に backfill された索引を public とみなす。
module q12_red_catalog_after_pin { import backupCut(fault = "catalogLate").* }
// 固定のときに E を確かめない。外して掃除まで済んだ索引を public とみなす。
module q12_red_pin_skips_epoch_check { import backupCut(fault = "noEpochCheck").* }
// T より前に予約した DDL の決着を待たずに固定する。DDL が T 以前の時刻で確定し、カタログにある索引や表の中身を、掃除が消した後に写す。
module q12_red_pin_ignores_ddl_fence { import backupCut(fault = "ignoreFence").* }

// 部品の PUT の応答を待たずに目録を置く。
module q12_red_manifest_before_parts { import backupStore(fault = "manifestFirst").* }
// 部品のキーに試行を入れない。消えた試行の遅れた PUT が、目録の指す部品を置き換える。
module q12_red_unscoped_part_path { import backupStore(fault = "unscoped").* }
// 部品のキーを区間の先頭だけで決める。Split をまたいだ試行の中で、子の部品が親の部品を置き換える。
module q12_red_part_path_by_start_key { import backupStore(fault = "startKeyPath").* }
// 自分の部品を全て目録に載せる。Split をまたいだ試行は、親と子の区間を二重に載せる。
module q12_red_manifest_lists_all_parts { import backupStore(fault = "listAll").* }
// 目録を無条件の PUT で置く。2 つ目の進行役が、既に返した答えを別の T のもので置き換える。
module q12_red_unconditional_manifest { import backupStore(fault = "unconditional").* }
// 消すときに印を残さない。部品を消された試行が、後から目録を置く。
module q12_red_delete_without_tombstone { import backupStore(fault = "noTombstone").* }

// 経路を水和の前に公開する。
module q12_red_routes_before_hydration { import restoreInto(fault = "routesFirst").* }
// 無い部品を空として扱う。消されている途中のバックアップから、一部だけの表を公開する。
module q12_red_restore_skips_missing_part { import restoreInto(fault = "skipMissing").* }
// 空でない接頭辞への復元を断らない。
module q12_red_restore_into_used_prefix { import restoreInto(fault = "usedPrefix").* }
// 時計の下限 T を継がない。新しい確定が T より前の時刻になり、戻した行に隠れる。
module q12_red_no_clock_floor { import restoreInto(fault = "noFloor").* }
// 採番を戻さない。新しい行が、戻した行の rowid を受け取る。
module q12_red_restore_drops_counter { import restoreInto(fault = "dropCounter").* }
