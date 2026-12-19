// Q2d: 正規キー順有界 FIFO 揮発ロックキュー (DINF-R2B-2, 不変条件 I2)。
//
// 目的:
//   高競合ホット行で複数の並行取引が同じ古い readTs で読んで確定時に OCC 競合雪崩を起こすのを防ぐため、
//   Region DO メモリ内に「正規キー昇順 (K1 < K2) の有界 FIFO 揮発ロックキュー」を置く。
//   ロックはあくまで性能・活性のための助言機構であり、直列化安全性 (I2) は常に MVCC/OCC 検証が担保する。
//
// 検証する性質:
//   - noDeadlock: 厳密な正規キー昇順取得により、待機グラフに閉路 (2 循環・3 循環) が一切生じない。
//   - mutualExclusion: 同一キーの保持者は常に高々 1 取引で、保持集合と矛盾しない。
//   - boundedQueue: キーごとの待機列長は常に MAX_WAITERS 以下で、重複登録も起きない。
//   - noStaleReadOnLockedHandoff: ロック引き渡し時に前回確定時刻 lockFloorTs を渡すことで、
//     TTL 失効・フォールバックを経ない正常引き渡しでは後続取引が古い版を読まない。
//   - noLockLeakOnTerminal: 確定・中止した取引が保持者や待機列に残留しない。
//   - splitClearsLocks: Split Drain 開始時に全揮発ロックと全待機者が即座に解放され、Drain を妨げない。
//   - serializableAlways: TTL 失効やキュー満杯フォールバック時も含め、確定が古い readTs で上書きしない。

module q2d_fifo_lock_queue {
  type Waiter = { tx: str, waitExpiry: int }

  type KeyLock = {
    holder: str,
    holdExpiry: int,
    waiters: List[Waiter],
    lastCommitTs: int,
  }

  type TxState = {
    phase: str,                  // "idle" | "acquiring" | "running" | "committed" | "aborted"
    wantKeys: List[int],         // 取得対象キー列 (正常系は厳密昇順)
    lockIdx: int,                // 取得済みキー数
    heldKeys: Set[int],          // 現在保持中のキー集合
    waitingOn: int,              // 待機中キー (0 = 非待機)
    readTs: int,                 // 確定スナップショット下限時刻
    usedOptimisticFallback: bool,// キュー満杯・タイムアウト・Split・TTL 失効で楽観経路へ落ちたか
    observedStale: bool,         // ロック保持のまま古い版を読んでしまったか (lockFloorTs 欠落検出)
  }

  const BUG_UNORDERED: bool
  const BUG_NO_FLOOR_TS: bool
  const BUG_LEAK_ON_COMMIT: bool
  const BUG_SPLIT_LEAKS_LOCKS: bool
  const BUG_UNBOUNDED_QUEUE: bool
  const BUG_SKIP_OCC_ON_FALLBACK: bool

  pure val TXS: Set[str] = Set("T1", "T2", "T3")
  pure val KEYS: Set[int] = Set(1, 2)
  pure val HOLD_TTL: int = 2
  pure val WAIT_TTL: int = 3
  pure val MAX_WAITERS: int = 1
  pure val MAX_T: int = 4

  var now: int
  var globalTs: int
  var regionDraining: bool
  var locks: int -> KeyLock
  var txs: str -> TxState
  var everFifoHandoff: bool
  var everSplitWakeup: bool
  var serializableOk: bool

  pure def maxInt(a: int, b: int): int = if (a >= b) a else b

  pure def removeTxFromWaiters(ws: List[Waiter], t: str): List[Waiter] =
    ws.foldl([], (acc, w) => if (w.tx == t) acc else acc.append(w))

  pure def hasWaiter(ws: List[Waiter], t: str): bool =
    ws.foldl(false, (acc, w) => acc or w.tx == t)

  pure def tailWaiters(ws: List[Waiter]): List[Waiter] =
    if (ws.length() <= 1) [] else ws.slice(1, ws.length())

  pure def validWantKeys(t: str): Set[List[int]] =
    if (BUG_UNORDERED and t == "T2") Set([1], [2], [2, 1])
    else Set([1], [2], [1, 2])

  pure def emptyKeyLock: KeyLock = {
    holder: "",
    holdExpiry: 0,
    waiters: [],
    lastCommitTs: 0,
  }

  pure def idleTx: TxState = {
    phase: "idle",
    wantKeys: [],
    lockIdx: 0,
    heldKeys: Set(),
    waitingOn: 0,
    readTs: 0,
    usedOptimisticFallback: false,
    observedStale: false,
  }

  action init = all {
    now' = 0,
    globalTs' = 0,
    regionDraining' = false,
    locks' = KEYS.mapBy(_ => emptyKeyLock),
    txs' = TXS.mapBy(_ => idleTx),
    everFifoHandoff' = false,
    everSplitWakeup' = false,
    serializableOk' = true,
  }

  // キー k を解放し、待機列の先頭がいれば FIFO で引き渡す。
  pure def releaseKeyInState(
    curLocks: int -> KeyLock,
    curTxs: str -> TxState,
    k: int,
    leaver: str,
    releaseTs: int,
    curNow: int,
    markEvicted: bool,
  ): { lks: int -> KeyLock, ts: str -> TxState, handedOff: bool } = {
    val kl = curLocks.get(k)
    val cleanedWaiters = removeTxFromWaiters(kl.waiters, leaver)
    val tsAfterLeaver =
      if (kl.holder == leaver)
        val lt = curTxs.get(leaver)
        curTxs.set(leaver, {
          ...lt,
          heldKeys: lt.heldKeys.exclude(Set(k)),
          usedOptimisticFallback: lt.usedOptimisticFallback or markEvicted,
        })
      else
        curTxs
    if (kl.holder != leaver) {
      {
        lks: curLocks.set(k, { ...kl, waiters: cleanedWaiters }),
        ts: tsAfterLeaver,
        handedOff: false,
      }
    } else if (cleanedWaiters.length() > 0) {
      val nextW = cleanedWaiters[0]
      val restW = tailWaiters(cleanedWaiters)
      val nt = tsAfterLeaver.get(nextW.tx)
      val nextReadTs = if (BUG_NO_FLOOR_TS) nt.readTs else maxInt(nt.readTs, releaseTs)
      val staleAtHandoff = nextReadTs < kl.lastCommitTs
      {
        lks: curLocks.set(k, {
          ...kl,
          holder: nextW.tx,
          holdExpiry: curNow + HOLD_TTL,
          waiters: restW,
        }),
        ts: tsAfterLeaver.set(nextW.tx, {
          ...nt,
          lockIdx: nt.lockIdx + 1,
          heldKeys: nt.heldKeys.union(Set(k)),
          waitingOn: 0,
          readTs: nextReadTs,
          observedStale: nt.observedStale or staleAtHandoff,
        }),
        handedOff: true,
      }
    } else {
      {
        lks: curLocks.set(k, { ...kl, holder: "", holdExpiry: 0, waiters: [] }),
        ts: tsAfterLeaver,
        handedOff: false,
      }
    }
  }

  pure def releaseAllOfTx(
    curLocks: int -> KeyLock,
    curTxs: str -> TxState,
    leaver: str,
    releaseTs: int,
    curNow: int,
  ): { lks: int -> KeyLock, ts: str -> TxState, handedOff: bool } = {
    val r1 = releaseKeyInState(curLocks, curTxs, 1, leaver, releaseTs, curNow, false)
    val r2 = releaseKeyInState(r1.lks, r1.ts, 2, leaver, releaseTs, curNow, false)
    { lks: r2.lks, ts: r2.ts, handedOff: r1.handedOff or r2.handedOff }
  }

  action startTx(t: str, ks: List[int]): bool = all {
    not(regionDraining),
    txs.get(t).phase == "idle",
    txs' = txs.set(t, { ...idleTx, phase: "acquiring", wantKeys: ks }),
    now' = now,
    globalTs' = globalTs,
    regionDraining' = regionDraining,
    locks' = locks,
    everFifoHandoff' = everFifoHandoff,
    everSplitWakeup' = everSplitWakeup,
    serializableOk' = serializableOk,
  }

  action requestNextLock(t: str): bool = {
    val st = txs.get(t)
    all {
      st.phase == "acquiring",
      st.waitingOn == 0,
      st.lockIdx < st.wantKeys.length(),
      val k = st.wantKeys[st.lockIdx]
      val kl = locks.get(k)
      if (regionDraining) all {
        // Split Drain 中はロックを取らず楽観経路へ落ちる。
        txs' = txs.set(t, { ...st, phase: "running", usedOptimisticFallback: true }),
        locks' = locks,
        now' = now,
        globalTs' = globalTs,
        regionDraining' = regionDraining,
        everFifoHandoff' = everFifoHandoff,
        everSplitWakeup' = everSplitWakeup,
        serializableOk' = serializableOk,
      } else if (kl.holder == "" or kl.holder == t) {
        val nextReadTs = if (BUG_NO_FLOOR_TS) st.readTs else maxInt(st.readTs, kl.lastCommitTs)
        val staleAtGrant = nextReadTs < kl.lastCommitTs
        all {
          locks' = locks.set(k, { ...kl, holder: t, holdExpiry: now + HOLD_TTL }),
          txs' = txs.set(t, {
            ...st,
            lockIdx: st.lockIdx + 1,
            heldKeys: st.heldKeys.union(Set(k)),
            readTs: nextReadTs,
            observedStale: st.observedStale or staleAtGrant,
          }),
          now' = now,
          globalTs' = globalTs,
          regionDraining' = regionDraining,
          everFifoHandoff' = everFifoHandoff,
          everSplitWakeup' = everSplitWakeup,
          serializableOk' = serializableOk,
        }
      } else if (BUG_UNBOUNDED_QUEUE or kl.waiters.length() < MAX_WAITERS) all {
        locks' = locks.set(k, {
          ...kl,
          waiters: kl.waiters.append({ tx: t, waitExpiry: now + WAIT_TTL }),
        }),
        txs' = txs.set(t, { ...st, waitingOn: k }),
        now' = now,
        globalTs' = globalTs,
        regionDraining' = regionDraining,
        everFifoHandoff' = everFifoHandoff,
        everSplitWakeup' = everSplitWakeup,
        serializableOk' = serializableOk,
      } else all {
        // 待機列上限: 楽観経路へフォールバックして無制限待機を防ぐ。
        txs' = txs.set(t, { ...st, phase: "running", usedOptimisticFallback: true }),
        locks' = locks,
        now' = now,
        globalTs' = globalTs,
        regionDraining' = regionDraining,
        everFifoHandoff' = everFifoHandoff,
        everSplitWakeup' = everSplitWakeup,
        serializableOk' = serializableOk,
      }
    }
  }

  action finishAcquiring(t: str): bool = {
    val st = txs.get(t)
    all {
      st.phase == "acquiring",
      st.waitingOn == 0,
      st.lockIdx == st.wantKeys.length(),
      txs' = txs.set(t, { ...st, phase: "running" }),
      now' = now,
      globalTs' = globalTs,
      regionDraining' = regionDraining,
      locks' = locks,
      everFifoHandoff' = everFifoHandoff,
      everSplitWakeup' = everSplitWakeup,
      serializableOk' = serializableOk,
    }
  }

  action commitTx(t: str): bool = {
    val st = txs.get(t)
    all {
      st.phase == "running",
      val conflict = st.wantKeys.foldl(false, (acc, k) => acc or locks.get(k).lastCommitTs > st.readTs)
      if (conflict and not(BUG_SKIP_OCC_ON_FALLBACK)) {
        // OCC 検証が古い読取を必ず弾く (ロック失効・フォールバック時でも I2 直列化を守る)。
        val rel = releaseAllOfTx(locks, txs.set(t, { ...st, phase: "aborted", waitingOn: 0 }), t, globalTs, now)
        all {
          locks' = rel.lks,
          txs' = rel.ts,
          now' = now,
          globalTs' = globalTs,
          regionDraining' = regionDraining,
          everFifoHandoff' = (everFifoHandoff or rel.handedOff),
          everSplitWakeup' = everSplitWakeup,
          serializableOk' = serializableOk,
        }
      } else {
        val nextTs = globalTs + 1
        val updatedLocks = st.wantKeys.foldl(locks, (acc, k) =>
          acc.set(k, { ...acc.get(k), lastCommitTs: nextTs })
        )
        val committedTxs = txs.set(t, { ...st, phase: "committed", waitingOn: 0 })
        // 真の I2 検証: どの確定取引も、古い readTs のまま新しい確定を上書き (lost update) してはならない。
        val commitSafe = not(conflict)
        if (BUG_LEAK_ON_COMMIT) all {
          locks' = updatedLocks,
          txs' = committedTxs,
          now' = now,
          globalTs' = nextTs,
          regionDraining' = regionDraining,
          everFifoHandoff' = everFifoHandoff,
          everSplitWakeup' = everSplitWakeup,
          serializableOk' = (serializableOk and commitSafe),
        } else {
          val rel = releaseAllOfTx(updatedLocks, committedTxs, t, nextTs, now)
          all {
            locks' = rel.lks,
            txs' = rel.ts,
            now' = now,
            globalTs' = nextTs,
            regionDraining' = regionDraining,
            everFifoHandoff' = (everFifoHandoff or rel.handedOff),
            everSplitWakeup' = everSplitWakeup,
            serializableOk' = (serializableOk and commitSafe),
          }
        }
      }
    }
  }

  action abortTx(t: str): bool = {
    val st = txs.get(t)
    all {
      st.phase == "acquiring" or st.phase == "running",
      val rel = releaseAllOfTx(locks, txs.set(t, { ...st, phase: "aborted", waitingOn: 0 }), t, globalTs, now)
      all {
        locks' = rel.lks,
        txs' = rel.ts,
        now' = now,
        globalTs' = globalTs,
        regionDraining' = regionDraining,
        everFifoHandoff' = (everFifoHandoff or rel.handedOff),
        everSplitWakeup' = everSplitWakeup,
        serializableOk' = serializableOk,
      }
    }
  }

  // 仮想時計を 1 進め、期限切れの保持者 (TTL 失効) と期限切れの待機者 (タイムアウト) を回収する。
  pure def expireWaitersOnKey(
    curLocks: int -> KeyLock,
    curTxs: str -> TxState,
    k: int,
    nextNow: int,
  ): { lks: int -> KeyLock, ts: str -> TxState } = {
    val kl = curLocks.get(k)
    val kept = kl.waiters.foldl([], (acc, w) => if (nextNow >= w.waitExpiry) acc else acc.append(w))
    val nextTxs = kl.waiters.foldl(curTxs, (acc, w) =>
      if (nextNow >= w.waitExpiry)
        val wt = acc.get(w.tx)
        acc.set(w.tx, { ...wt, phase: "running", waitingOn: 0, usedOptimisticFallback: true })
      else acc
    )
    { lks: curLocks.set(k, { ...kl, waiters: kept }), ts: nextTxs }
  }

  pure def expireHolderOnKey(
    curLocks: int -> KeyLock,
    curTxs: str -> TxState,
    k: int,
    nextNow: int,
    curGlobalTs: int,
  ): { lks: int -> KeyLock, ts: str -> TxState, handedOff: bool } = {
    val kl = curLocks.get(k)
    if (kl.holder != "" and nextNow >= kl.holdExpiry)
      releaseKeyInState(curLocks, curTxs, k, kl.holder, maxInt(curGlobalTs, kl.lastCommitTs), nextNow, true)
    else
      { lks: curLocks, ts: curTxs, handedOff: false }
  }

  action tickClock: bool = all {
    now < MAX_T,
    val nextNow = now + 1
    val w1 = expireWaitersOnKey(locks, txs, 1, nextNow)
    val w2 = expireWaitersOnKey(w1.lks, w1.ts, 2, nextNow)
    val h1 = expireHolderOnKey(w2.lks, w2.ts, 1, nextNow, globalTs)
    val h2 = expireHolderOnKey(h1.lks, h1.ts, 2, nextNow, globalTs)
    all {
      now' = nextNow,
      locks' = h2.lks,
      txs' = h2.ts,
      globalTs' = globalTs,
      regionDraining' = regionDraining,
      everFifoHandoff' = (everFifoHandoff or h1.handedOff or h2.handedOff),
      everSplitWakeup' = everSplitWakeup,
      serializableOk' = serializableOk,
    }
  }

  action beginSplitDrain: bool = all {
    not(regionDraining),
    regionDraining' = true,
    val hadWaiter = KEYS.exists(k => locks.get(k).waiters.length() > 0)
    if (BUG_SPLIT_LEAKS_LOCKS) all {
      locks' = locks,
      txs' = txs,
      now' = now,
      globalTs' = globalTs,
      everFifoHandoff' = everFifoHandoff,
      everSplitWakeup' = everSplitWakeup,
      serializableOk' = serializableOk,
    } else all {
      locks' = KEYS.mapBy(k => { ...locks.get(k), holder: "", holdExpiry: 0, waiters: [] }),
      txs' = TXS.mapBy(t => {
        val st = txs.get(t)
        if (st.phase == "acquiring" or st.phase == "running") {
          ...st,
          phase: "running",
          heldKeys: Set(),
          waitingOn: 0,
          usedOptimisticFallback: true,
        } else st
      }),
      now' = now,
      globalTs' = globalTs,
      everFifoHandoff' = everFifoHandoff,
      everSplitWakeup' = (everSplitWakeup or hadWaiter),
      serializableOk' = serializableOk,
    }
  }

  action step = any {
    nondet t = TXS.oneOf()
    any {
      nondet ks = validWantKeys(t).oneOf()
      startTx(t, ks),
      requestNextLock(t),
      finishAcquiring(t),
      commitTx(t),
      abortTx(t),
    },
    tickClock,
    beginSplitDrain,
  }

  // ---- 不変条件 ----

  pure def waitsFor(curLocks: int -> KeyLock, curTxs: str -> TxState, a: str, b: str): bool = {
    val wk = curTxs.get(a).waitingOn
    wk != 0 and curLocks.get(wk).holder == b
  }

  // 待機グラフに 2 循環・3 循環が存在しない (正規キー昇順による構造的デッドロック不在)。
  val noDeadlock: bool =
    TXS.forall(a =>
      TXS.forall(b =>
        not(waitsFor(locks, txs, a, b) and waitsFor(locks, txs, b, a)) and
        TXS.forall(c =>
          not(waitsFor(locks, txs, a, b) and waitsFor(locks, txs, b, c) and waitsFor(locks, txs, c, a))
        )
      )
    )

  // 同一キーの保持者は高々 1 取引であり、heldKeys と完全に一致する。
  val mutualExclusion: bool =
    KEYS.forall(k =>
      TXS.forall(t =>
        (locks.get(k).holder == t) == txs.get(t).heldKeys.contains(k)
      )
    )

  // 待機列は MAX_WAITERS 以下に抑えられ、同一取引の重複や保持者自身の待機がない。
  val boundedQueue: bool =
    KEYS.forall(k => {
      val kl = locks.get(k)
      kl.waiters.length() <= MAX_WAITERS and
      not(hasWaiter(kl.waiters, kl.holder)) and
      TXS.forall(t =>
        (txs.get(t).waitingOn == k) == hasWaiter(kl.waiters, t)
      )
    })

  // ロック引き渡しでフォールバックしていない取引は、常に最新の確定時刻以上を読む。
  val noStaleReadOnLockedHandoff: bool =
    TXS.forall(t => not(txs.get(t).observedStale))

  // 確定・中止した取引がロックや待機列に残留しない。
  val noLockLeakOnTerminal: bool =
    TXS.forall(t => {
      val st = txs.get(t)
      (st.phase == "committed" or st.phase == "aborted") implies (
        st.heldKeys == Set() and
        st.waitingOn == 0 and
        KEYS.forall(k => locks.get(k).holder != t and not(hasWaiter(locks.get(k).waiters, t)))
      )
    })

  // Split Drain 中は揮発ロック・待機者がゼロ。
  val splitClearsLocks: bool =
    regionDraining implies KEYS.forall(k => locks.get(k).holder == "" and locks.get(k).waiters.length() == 0)

  val inv: bool =
    noDeadlock and
    mutualExclusion and
    boundedQueue and
    noStaleReadOnLockedHandoff and
    noLockLeakOnTerminal and
    splitClearsLocks and
    serializableOk

  // 到達確認 witness (反転が破れることで到達を証明)。
  val noFifoHandoff: bool = not(everFifoHandoff)
  val noSplitWakeup: bool = not(everSplitWakeup)
}

module q2d_green {
  import q2d_fifo_lock_queue(
    BUG_UNORDERED = false,
    BUG_NO_FLOOR_TS = false,
    BUG_LEAK_ON_COMMIT = false,
    BUG_SPLIT_LEAKS_LOCKS = false,
    BUG_UNBOUNDED_QUEUE = false,
    BUG_SKIP_OCC_ON_FALLBACK = false
  ).*

  run fifoHandoffChainTest =
    init
      .then(startTx("T1", [1]))
      .then(requestNextLock("T1"))
      .then(finishAcquiring("T1"))
      .then(startTx("T2", [1]))
      .then(requestNextLock("T2"))
      .then(commitTx("T1"))
      .then(finishAcquiring("T2"))
      .then(commitTx("T2"))
      .expect(
        inv and
        everFifoHandoff and
        txs.get("T2").phase == "committed" and
        locks.get(1).lastCommitTs == 2 and
        locks.get(1).holder == ""
      )

  run ttlExpireAndSplitClearTest =
    init
      .then(startTx("T1", [1]))
      .then(requestNextLock("T1"))
      .then(finishAcquiring("T1"))
      .then(startTx("T2", [1]))
      .then(requestNextLock("T2"))
      .then(tickClock)
      .then(tickClock)
      .then(finishAcquiring("T2"))
      .then(startTx("T3", [1]))
      .then(requestNextLock("T3"))
      .then(beginSplitDrain)
      .expect(
        inv and
        everFifoHandoff and
        everSplitWakeup and
        locks.get(1).holder == "" and
        locks.get(1).waiters.length() == 0
      )
}

module q2d_red_unordered_acquire {
  import q2d_fifo_lock_queue(
    BUG_UNORDERED = true,
    BUG_NO_FLOOR_TS = false,
    BUG_LEAK_ON_COMMIT = false,
    BUG_SPLIT_LEAKS_LOCKS = false,
    BUG_UNBOUNDED_QUEUE = false,
    BUG_SKIP_OCC_ON_FALLBACK = false
  ).*
}

module q2d_red_no_floor_ts {
  import q2d_fifo_lock_queue(
    BUG_UNORDERED = false,
    BUG_NO_FLOOR_TS = true,
    BUG_LEAK_ON_COMMIT = false,
    BUG_SPLIT_LEAKS_LOCKS = false,
    BUG_UNBOUNDED_QUEUE = false,
    BUG_SKIP_OCC_ON_FALLBACK = false
  ).*
}

module q2d_red_leak_on_commit {
  import q2d_fifo_lock_queue(
    BUG_UNORDERED = false,
    BUG_NO_FLOOR_TS = false,
    BUG_LEAK_ON_COMMIT = true,
    BUG_SPLIT_LEAKS_LOCKS = false,
    BUG_UNBOUNDED_QUEUE = false,
    BUG_SKIP_OCC_ON_FALLBACK = false
  ).*
}

module q2d_red_split_leaks_locks {
  import q2d_fifo_lock_queue(
    BUG_UNORDERED = false,
    BUG_NO_FLOOR_TS = false,
    BUG_LEAK_ON_COMMIT = false,
    BUG_SPLIT_LEAKS_LOCKS = true,
    BUG_UNBOUNDED_QUEUE = false,
    BUG_SKIP_OCC_ON_FALLBACK = false
  ).*
}

module q2d_red_unbounded_queue {
  import q2d_fifo_lock_queue(
    BUG_UNORDERED = false,
    BUG_NO_FLOOR_TS = false,
    BUG_LEAK_ON_COMMIT = false,
    BUG_SPLIT_LEAKS_LOCKS = false,
    BUG_UNBOUNDED_QUEUE = true,
    BUG_SKIP_OCC_ON_FALLBACK = false
  ).*
}

module q2d_red_skip_occ_on_fallback {
  import q2d_fifo_lock_queue(
    BUG_UNORDERED = false,
    BUG_NO_FLOOR_TS = false,
    BUG_LEAK_ON_COMMIT = false,
    BUG_SPLIT_LEAKS_LOCKS = false,
    BUG_UNBOUNDED_QUEUE = false,
    BUG_SKIP_OCC_ON_FALLBACK = true
  ).*
}
