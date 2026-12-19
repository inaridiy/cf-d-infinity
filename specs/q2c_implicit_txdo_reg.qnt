// DINF-R2B-1 (Q2c): 3-RTT 2PC (TxDO 暗黙登録・commitAndFinalize 統合・ピギーバック forget・単調時計期限合意・aborted 墓標保持) (I2・I3)。
//
// 従来の 2PC は register -> prepare2pc -> decideCommit -> driveFinalize -> forget の 5 RTT (内 TxDO へ 4 RPC) を要した。
// 一般の複数書込 2PC を 3 RTT へ短縮するため:
//   1. register を省略し、Worker は並列 prepare2pc (expiresAtMs 付き) の直後に
//      TxDO.commitAndFinalize(txId, readTs, commitTs, participants, expiresAtMs, forgetTxIds) を 1 RPC で送る。
//   2. commitAndFinalize 内では絶対に tx_records を消さない (erase すると応答喪失再送で確定済み取引が中止に化ける)。
//      応答を受領した Worker が次回同ストライプ呼び出しの forgetTxIds に相乗りして消す (0 RTT ピギーバック)。
//   3. 期限判定は呼び出し側時計を信用せず、TxDO 自身の永続単調時計 txNow = max(persistedMaxNow, wallTx) のみで行う。
//      Split Drain 等の早期強制中止 (t < expiresAt) や期限切れ照会は aborted 墓標を永続化し、
//      gcDecidedTxns は txNow > expiresAt + retryBudget + maxOffset まで墓標を絶対に消さない。
module q2c_protocol {
  const fault: str
  pure val regions = Set(1, 2)
  pure def hi(a, b) = if (a > b) a else b

  pure val expiresAt = 2
  pure val retryBudget = 1
  pure val maxOffset = 1
  pure val gcSafeAfter = expiresAt + retryBudget + maxOffset // 4
  pure val horizon = 5

  // 基準実時間 (単調増加) と各ノードの物理時計 (通常は realTime から ±maxOffset 内、再起動時は NTP 逆行し得る)
  var realTime: int
  var wallTx: int
  var persistedMaxNow: int
  var txState: str          // "none" | "committed" | "aborted"
  var acked: Set[int]
  var txForgotten: bool

  // Worker 状態
  var workerState: str      // "preparing" | "committing" | "confirmed" | "aborted"
  var sentCommit: bool      // 1 回でも commitAndFinalize を送った (応答喪失再送対象)
  var clientSawOk: bool
  var everCommitted: bool   // 履歴: 一度でも TxDO が committed を決めたか
  var falseAbortOnRetry: bool

  // Region 状態
  var wallR: int -> int
  var prepared: int -> bool
  var regResult: int -> str // "none" | "commit" | "abort"

  def txNow = if (fault == "nonMonotonicTxClock") wallTx else hi(persistedMaxNow, wallTx)

  action init = all {
    realTime' = 1,
    wallTx' = 1,
    persistedMaxNow' = 1,
    txState' = "none",
    acked' = Set(),
    txForgotten' = false,
    workerState' = "preparing",
    sentCommit' = false,
    clientSawOk' = false,
    everCommitted' = false,
    falseAbortOnRetry' = false,
    wallR' = Map(1 -> 1, 2 -> 1),
    prepared' = Map(1 -> false, 2 -> false),
    regResult' = Map(1 -> "none", 2 -> "none"),
  }

  // Region r が prepare2pc を受ける。期限超過や既存終了印があれば拒否。
  action prepareRegion(r: int): bool = all {
    workerState == "preparing",
    not(prepared.get(r)),
    regResult.get(r) == "none",
    wallR.get(r) < expiresAt,
    prepared' = prepared.set(r, true),
    realTime' = realTime, wallTx' = wallTx, persistedMaxNow' = persistedMaxNow, txState' = txState,
    acked' = acked, txForgotten' = txForgotten, workerState' = workerState, sentCommit' = sentCommit,
    clientSawOk' = clientSawOk, everCommitted' = everCommitted, falseAbortOnRetry' = falseAbortOnRetry,
    wallR' = wallR, regResult' = regResult,
  }

  // Worker が全 Region の prepare 完了後に commitAndFinalize を送る (初回パケットはネットワーク遅延で任意時刻に到着し得る)。
  // 応答喪失後の再送は Worker 自身の再送予算 (realTime <= expiresAt + retryBudget) 内に限る。
  action commitAndFinalize(replyDelivered: bool): bool = {
    val now = txNow
    val canSendFirst = workerState == "preparing" and regions.forall(r => prepared.get(r))
    val canRetry = workerState == "committing" and sentCommit and realTime <= expiresAt + retryBudget
    all {
      canSendFirst or canRetry,
      if (txState == "committed") all {
        persistedMaxNow' = hi(persistedMaxNow, now),
        regResult' = regions.mapBy(r => if (regResult.get(r) == "none") "commit" else regResult.get(r)),
        acked' = regions,
        txState' = if (fault == "forgetInsideCommit") "none" else "committed",
        txForgotten' = (txForgotten or fault == "forgetInsideCommit"),
        everCommitted' = true,
        sentCommit' = true,
        workerState' = if (replyDelivered) "confirmed" else "committing",
        clientSawOk' = (clientSawOk or replyDelivered),
        falseAbortOnRetry' = falseAbortOnRetry,
      } else if (txState == "aborted") all {
        persistedMaxNow' = hi(persistedMaxNow, now),
        regResult' = regResult,
        acked' = acked,
        txState' = "aborted",
        txForgotten' = txForgotten,
        everCommitted' = everCommitted,
        sentCommit' = true,
        workerState' = if (replyDelivered) "aborted" else "committing",
        clientSawOk' = clientSawOk,
        falseAbortOnRetry' = (falseAbortOnRetry or everCommitted),
      } else if (now >= expiresAt and fault != "commitIgnoresExpiry") all {
        // 未登録 (!row) かつ期限切れ -> 新規確定を拒否。過去に committed してから誤消去していたら偽中止を検出！
        persistedMaxNow' = hi(persistedMaxNow, now),
        regResult' = regResult,
        acked' = acked,
        txState' = "none",
        txForgotten' = txForgotten,
        everCommitted' = everCommitted,
        sentCommit' = true,
        workerState' = if (replyDelivered) "aborted" else "committing",
        clientSawOk' = clientSawOk,
        falseAbortOnRetry' = (falseAbortOnRetry or everCommitted),
      } else all {
        // 暗黙登録 + committed 永続化 + 全参加者へ finalize2pc(commit) 配達。
        persistedMaxNow' = hi(persistedMaxNow, now),
        regResult' = regions.mapBy(r => if (regResult.get(r) == "none") "commit" else regResult.get(r)),
        acked' = regions,
        txState' = if (fault == "forgetInsideCommit") "none" else "committed",
        txForgotten' = (txForgotten or fault == "forgetInsideCommit"),
        everCommitted' = true,
        sentCommit' = true,
        workerState' = if (replyDelivered) "confirmed" else "committing",
        clientSawOk' = (clientSawOk or replyDelivered),
        falseAbortOnRetry' = falseAbortOnRetry,
      },
      realTime' = realTime, wallTx' = wallTx, wallR' = wallR, prepared' = prepared,
    }
  }

  // ピギーバック forget: Worker が応答受領済み (clientSawOk) かつ全参加者 ACK 済みの後、次回 RPC に相乗りして消す。
  action piggybackForget: bool = all {
    clientSawOk,
    txState == "committed",
    acked == regions,
    txState' = "none",
    acked' = Set(),
    txForgotten' = true,
    realTime' = realTime, wallTx' = wallTx, persistedMaxNow' = persistedMaxNow, workerState' = workerState,
    sentCommit' = sentCommit, clientSawOk' = clientSawOk, everCommitted' = everCommitted,
    falseAbortOnRetry' = falseAbortOnRetry, wallR' = wallR, prepared' = prepared, regResult' = regResult,
  }

  // Split Drain (forceAbort = true, t < expiresAt でも発生) または別読取の期限切れ照会 (forceAbort = false)。
  action inquireOrAbort(r: int, forceAbort: bool): bool = {
    val clock = if (fault == "trustCallerClock") wallR.get(r) else txNow
    all {
      prepared.get(r),
      regResult.get(r) == "none",
      if (txState == "committed") all {
        persistedMaxNow' = hi(persistedMaxNow, txNow),
        txState' = "committed",
        regResult' = regResult.set(r, "commit"),
        acked' = acked.union(Set(r)),
      } else if (txState == "aborted") all {
        persistedMaxNow' = hi(persistedMaxNow, txNow),
        txState' = "aborted",
        regResult' = regResult.set(r, "abort"),
        acked' = acked,
      } else if (forceAbort or clock >= expiresAt) all {
        // 故障 trustCallerClock: 呼び出し側時計 (wallR >= expiresAt) だけを信用して TxDO に墓標を残さず即中止する。
        persistedMaxNow' = hi(persistedMaxNow, txNow),
        txState' = if (fault == "trustCallerClock" and not(forceAbort) and txNow < expiresAt) "none" else "aborted",
        regResult' = regResult.set(r, "abort"),
        acked' = acked,
      } else all {
        persistedMaxNow' = hi(persistedMaxNow, txNow),
        txState' = txState,
        regResult' = regResult,
        acked' = acked,
      },
      realTime' = realTime, wallTx' = wallTx, txForgotten' = txForgotten, workerState' = workerState,
      sentCommit' = sentCommit, clientSawOk' = clientSawOk, everCommitted' = everCommitted,
      falseAbortOnRetry' = falseAbortOnRetry, wallR' = wallR, prepared' = prepared,
    }
  }

  // TxDO アラームによる決定済み記録・aborted 墓標の GC。
  action gcDecided: bool = {
    val now = txNow
    val safeBound = now > gcSafeAfter
    val earlyAbortAllowed = fault == "gcAbortTombstoneEarly" and txState == "aborted"
    all {
      txState != "none",
      txState == "aborted" or acked == regions,
      safeBound or earlyAbortAllowed,
      persistedMaxNow' = hi(persistedMaxNow, now),
      txState' = "none",
      acked' = Set(),
      txForgotten' = true,
      realTime' = realTime, wallTx' = wallTx, workerState' = workerState, sentCommit' = sentCommit,
      clientSawOk' = clientSawOk, everCommitted' = everCommitted, falseAbortOnRetry' = falseAbortOnRetry,
      wallR' = wallR, prepared' = prepared, regResult' = regResult,
    }
  }

  // 実時間の前進 (各ノード時計は realTime に対して ±maxOffset のズレを持ち得る)。
  action advanceTime: bool = all {
    realTime < horizon,
    realTime' = realTime + 1,
    wallTx' = hi(wallTx, realTime),
    wallR' = regions.mapBy(r => hi(wallR.get(r), realTime)),
    persistedMaxNow' = persistedMaxNow, txState' = txState, acked' = acked, txForgotten' = txForgotten,
    workerState' = workerState, sentCommit' = sentCommit, clientSawOk' = clientSawOk,
    everCommitted' = everCommitted, falseAbortOnRetry' = falseAbortOnRetry,
    prepared' = prepared, regResult' = regResult,
  }
  action skewTxAhead: bool = all {
    wallTx < realTime + maxOffset,
    wallTx < horizon,
    wallTx' = wallTx + 1,
    realTime' = realTime, persistedMaxNow' = persistedMaxNow, txState' = txState, acked' = acked,
    txForgotten' = txForgotten, workerState' = workerState, sentCommit' = sentCommit,
    clientSawOk' = clientSawOk, everCommitted' = everCommitted, falseAbortOnRetry' = falseAbortOnRetry,
    wallR' = wallR, prepared' = prepared, regResult' = regResult,
  }
  action skewRegionAhead(r: int): bool = all {
    wallR.get(r) < realTime + maxOffset,
    wallR.get(r) < horizon,
    wallR' = wallR.set(r, wallR.get(r) + 1),
    realTime' = realTime, wallTx' = wallTx, persistedMaxNow' = persistedMaxNow, txState' = txState,
    acked' = acked, txForgotten' = txForgotten, workerState' = workerState, sentCommit' = sentCommit,
    clientSawOk' = clientSawOk, everCommitted' = everCommitted, falseAbortOnRetry' = falseAbortOnRetry,
    prepared' = prepared, regResult' = regResult,
  }

  // TxDO 再起動に伴う物理時計の逆行 (NTP ステップで 1 へ戻っても persistedMaxNow が下限を守る)。
  action txRestartClockJump: bool = all {
    wallTx > 1,
    wallTx' = 1,
    realTime' = realTime, persistedMaxNow' = persistedMaxNow, txState' = txState, acked' = acked,
    txForgotten' = txForgotten, workerState' = workerState, sentCommit' = sentCommit,
    clientSawOk' = clientSawOk, everCommitted' = everCommitted, falseAbortOnRetry' = falseAbortOnRetry,
    wallR' = wallR, prepared' = prepared, regResult' = regResult,
  }

  action step = any {
    advanceTime,
    skewTxAhead,
    txRestartClockJump,
    piggybackForget,
    gcDecided,
    commitAndFinalize(true),
    commitAndFinalize(false),
    nondet r = regions.oneOf()
    any {
      prepareRegion(r),
      skewRegionAhead(r),
      inquireOrAbort(r, false),
      inquireOrAbort(r, true),
    },
  }

  // ---- 不変条件 ----

  // I2: 全参加者で結果が割れない (一方 commit 他方 abort、あるいは abort 墓標後に commit してはならない)。
  val atomicOutcome = and {
    not(regResult.get(1) == "commit" and regResult.get(2) == "abort"),
    not(regResult.get(1) == "abort" and regResult.get(2) == "commit"),
    not(txState == "aborted" and (regResult.get(1) == "commit" or regResult.get(2) == "commit")),
    not(everCommitted and (regResult.get(1) == "abort" or regResult.get(2) == "abort")),
  }

  // I2: 一度確定した取引の応答喪失再送は、決して偽の中止・期限切れエラーになってはならない。
  val idempotentCommitReply = not(falseAbortOnRetry)

  val safe = and { atomicOutcome, idempotentCommitReply }

  // 到達可能性 witness
  val noLostReplyRecovery = not(workerState == "confirmed" and txForgotten and everCommitted)
  val noEarlyDrainAbort = not(regResult.get(1) == "abort" and workerState == "aborted" and txForgotten)
}

module q2c_implicit_txdo_reg {
  import q2c_protocol(fault = "none").*

  run lostReplyAndPiggybackTest = init
    .then(prepareRegion(1)).then(prepareRegion(2))
    .then(commitAndFinalize(false)) // 確定後に応答喪失
    .then(advanceTime).then(advanceTime) // realTime=3 <= expiresAt+retryBudget=3 での再送は冪等成功
    .then(commitAndFinalize(true))
    .then(piggybackForget)
    .expect(safe and not(noLostReplyRecovery))

  run earlySplitDrainTest = init
    .then(prepareRegion(1)).then(prepareRegion(2))
    .then(inquireOrAbort(1, true)) // t=1 < expiresAt で Split Drain が強制中止
    .then(commitAndFinalize(true)) // 遅着 commitAndFinalize は abort 墓標で拒否
    .then(advanceTime).then(advanceTime).then(advanceTime).then(advanceTime) // realTime=5
    .then(skewTxAhead) // wallTx=5 > gcSafeAfter=4
    .then(gcDecided)
    .expect(safe and not(noEarlyDrainAbort))
}

module q2c_red_forget_inside_commit_and_finalize { import q2c_protocol(fault = "forgetInsideCommit").* }
module q2c_red_commit_ignores_expiry { import q2c_protocol(fault = "commitIgnoresExpiry").* }
module q2c_red_gc_abort_tombstone_early { import q2c_protocol(fault = "gcAbortTombstoneEarly").* }
module q2c_red_trust_caller_clock { import q2c_protocol(fault = "trustCallerClock").* }
module q2c_red_non_monotonic_tx_clock { import q2c_protocol(fault = "nonMonotonicTxClock").* }
