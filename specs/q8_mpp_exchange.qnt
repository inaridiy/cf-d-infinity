// I7-b。QueryDO が 2 つの Map の勝者を永続化し、Reduce の結果を一度だけ公開する。
module exchange {
  const fault: str
  pure val tasks = Set(1, 2)
  // queryId と stage は固定。試行 1,2 がタスク 1、3,4 がタスク 2。
  pure val attempts = Set(1, 2, 3, 4)
  pure def task(a) = if (a <= 2) 1 else 2
  pure def path(a) = if (fault == "unscoped") task(a) else a
  // 同じ入力から作る値は全試行で同一。出所を残し、値だけでは分からない差し替えも検出する。
  type Part = { attempt: int, value: int }
  pure def part(a: int): Part = { attempt: a, value: 10 * task(a) }
  type Answer = { status: str, parts: Set[Part], total: int }
  pure def empty(status: str): Answer = { status: status, parts: Set(), total: 0 }
  type Reducer = { active: bool, todo: Set[int], parts: Set[Part], total: int }
  pure val idle: Reducer = { active: false, todo: Set(), parts: Set(), total: 0 }

  // manifest は永続。ワーカーと送信中の PUT は QueryDO の停止中も進む。
  var manifest: { winners: Set[int], answer: Answer }
  var workers: int -> str
  var r2: Set[Part]
  var reduce: Reducer
  var coordinator: { online: bool, answer: Answer }
  // 照合用に利用者への応答を、到達性の確認用に障害の順序を記録する。
  var observed: Set[Answer]
  var events: { recovered: bool, late: bool }

  action init = all {
    manifest' = { winners: Set(), answer: empty("running") },
    workers' = attempts.mapBy(a => if (a == 1 or a == 3) "running" else "idle"),
    r2' = Set(), reduce' = idle, coordinator' = { online: true, answer: empty("running") }, observed' = Set(),
    events' = { recovered: false, late: false },
  }
  val online = coordinator.online
  val running = manifest.answer.status == "running"
  val committed = manifest.winners.map(a => task(a))
  // タイムアウトは失敗の証拠にならない。元の試行が動いていても再発注できる。
  action retry(a: int): bool = all {
    online, running, workers.get(a) == "idle", not(committed.contains(task(a))),
    workers' = workers.set(a, "running"), manifest' = manifest, r2' = r2,
    reduce' = reduce, coordinator' = coordinator, observed' = observed, events' = events,
  }
  // PUT 送信直後に停止した場合、R2 には届き得るが勝者登録の要求は届かない。
  action crashMap(a: int): bool = all {
    workers.get(a) == "running", workers' = workers.set(a, "crashed"),
    manifest' = manifest, r2' = r2, reduce' = reduce, coordinator' = coordinator,
    observed' = observed, events' = events,
  }
  action deliver(a: int): bool = {
    val crashed = workers.get(a) == "crashed"
    all {
      workers.get(a) == "running" or crashed,
      r2' = r2.filter(p => path(p.attempt) != path(a)).union(Set(part(a))),
      workers' = workers.set(a, if (crashed) "lost" else "stored"),
      events' = { ...events, late: events.late or
        (a == 1 and crashed and manifest.winners.contains(2) and running) },
      manifest' = manifest, reduce' = reduce, coordinator' = coordinator, observed' = observed,
    }
  }
  // 完了通知は何度届いても、空いている枠を最初に確保した試行だけが残る。
  action commit(a: int): bool = all {
    online, running, workers.get(a) == "stored", not(committed.contains(task(a))),
    manifest' = { ...manifest, winners: manifest.winners.union(Set(a)) },
    workers' = workers, r2' = r2, reduce' = reduce, coordinator' = coordinator,
    observed' = observed, events' = events,
  }
  action start = all {
    online, running, not(reduce.active),
    committed == tasks or (fault == "early" and committed != Set()),
    reduce' = { ...idle, active: true, todo: committed },
    manifest' = manifest, workers' = workers, r2' = r2, coordinator' = coordinator,
    observed' = observed, events' = events,
  }
  action consume(k: int): bool = {
    val paths = manifest.winners.filter(a => task(a) == k).map(a => path(a))
    val parts = r2.filter(p => if (fault == "all") task(p.attempt) == k else paths.contains(path(p.attempt)))
    all {
      reduce.active, reduce.todo.contains(k), parts != Set(),
      reduce' = { ...reduce, todo: reduce.todo.exclude(Set(k)), parts: reduce.parts.union(parts),
        total: parts.fold(reduce.total, (s, p) => s + p.value) },
      manifest' = manifest, workers' = workers, r2' = r2, coordinator' = coordinator,
      observed' = observed, events' = events,
    }
  }
  // Reduce が途中で停止したときは、部分和を使わずに先頭から再実行する。
  action crashReduce = all {
    reduce.active, reduce' = idle, manifest' = manifest, workers' = workers, r2' = r2,
    coordinator' = coordinator, observed' = observed, events' = events,
  }
  // 公開・取消・失敗は同じ未決定枠を取り合う。終端への遷移で読取権も失効する。
  action closeWith(answer: Answer): bool = all {
    online, running, manifest' = { ...manifest, answer: answer }, reduce' = idle,
    workers' = workers, r2' = r2, coordinator' = { ...coordinator, answer: answer }, observed' = observed, events' = events,
  }
  action publish = all {
    reduce.active, reduce.todo == Set(),
    closeWith({ status: "ok", parts: reduce.parts, total: reduce.total }),
  }
  action failUpstream = all {
    committed != Set(), committed != tasks,
    tasks.exists(k => not(committed.contains(k)) and
      attempts.filter(a => task(a) == k).forall(a => Set("crashed", "lost").contains(workers.get(a)))),
    closeWith(empty("failed")),
  }
  action cancel = closeWith(empty("cancelled"))
  action reply = all {
    online, not(running), observed' = observed.union(Set(coordinator.answer)),
    manifest' = manifest, workers' = workers, r2' = r2, reduce' = reduce, coordinator' = coordinator, events' = events,
  }
  // 停止と再開を分離。復旧に使えるのは永続 manifest だけで、ワーカーの進捗は巻き戻さない。
  action toggle = all {
    coordinator' = { online: not(online), answer: if (online) empty("running") else manifest.answer },
    manifest' = manifest, workers' = workers, r2' = r2, reduce' = reduce,
    observed' = observed, events' = { ...events, recovered: events.recovered or
      (not(online) and running and manifest.winners.contains(2)) },
  }

  // 勝者未定の枠には、完了通知だけが遅れているオブジェクトもある。
  val garbage = r2.filter(p => not(running) or
    (committed.contains(task(p.attempt)) and not(manifest.winners.contains(p.attempt))) or
    (fault == "gc" and reduce.todo.contains(task(p.attempt))))
  action sweep = all {
    r2' = r2.exclude(garbage), workers' = workers, manifest' = manifest, reduce' = reduce,
    coordinator' = coordinator, observed' = observed, events' = events,
  }
  action step = any {
    nondet a = attempts.oneOf()
    any { retry(a), crashMap(a), deliver(a), commit(a) },
    nondet k = tasks.oneOf()
    consume(k),
    start, crashReduce, publish, failUpstream, cancel, reply, toggle, sweep,
  }

  val result = manifest.answer
  val exactlyOnceContribution = result.status != "ok" or and {
    tasks.forall(k => result.parts.filter(p => task(p.attempt) == k).size() == 1),
    result.parts == manifest.winners.map(a => part(a)), result.total == 30,
  }
  val atomicResultPublish = and {
    not(online) or coordinator.answer == result,
    observed.subseteq(Set(result)), running or not(reduce.active),
    if (result.status == "ok") committed == tasks and result.parts.map(p => task(p.attempt)) == tasks
      else result == empty(result.status),
  }
  val exchangeSafeGc = if (running)
    manifest.winners.forall(a => r2.exists(p => path(p.attempt) == path(a)))
    else garbage == r2
  val safe = exactlyOnceContribution and atomicResultPublish and exchangeSafeGc
  val noRecovery = not(and {
    events.late, events.recovered, result.status == "ok", observed.contains(result),
    result.total == 30, result.parts == Set(part(2), part(3)),
  })
}

module q8_mpp_exchange {
  import exchange(fault = "none").*
  run recoveryTest = init.then(crashMap(1)).then(retry(2)).then(deliver(2)).then(commit(2))
    .then(toggle).then(deliver(1)).then(deliver(3)).then(toggle).then(commit(3))
    .then(start).then(consume(1)).then(crashReduce).then(start).then(consume(2)).then(sweep)
    .then(consume(1)).then(publish).then(reply).then(toggle).then(sweep).then(toggle).then(reply)
    .expect(safe and not(noRecovery) and r2 == Set())
  run cancelTest = init.then(retry(2)).then(deliver(1)).then(commit(1)).then(deliver(3)).then(commit(3))
    .then(start).then(consume(1)).then(cancel).then(sweep).then(deliver(2)).then(reply)
    .expect(safe and r2 == Set(part(2))).then(sweep).then(toggle).then(toggle).then(reply)
    .expect(safe and observed == Set(empty("cancelled")) and r2 == Set())
  run failureTest = init.then(deliver(1)).then(commit(1)).then(crashMap(3)).then(retry(4))
    .then(crashMap(4)).then(failUpstream).then(reply).then(deliver(3)).then(deliver(4)).then(sweep)
    .expect(safe and observed == Set(empty("failed")) and r2 == Set())
}
module q8_red_unscoped_exchange_path { import exchange(fault = "unscoped").* }
module q8_red_double_count_retry { import exchange(fault = "all").* }
module q8_red_publish_before_all_tasks { import exchange(fault = "early").* }
module q8_red_gc_active_attempt { import exchange(fault = "gc").* }
