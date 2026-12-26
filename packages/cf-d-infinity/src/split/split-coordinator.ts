// Region の無移動 Split (Q3)。親 P を新しい子 L, R に置き換え、P は再利用せず退役させる。
//
// 親の仕事は .sst の書き出しだけで、大量コピーは R2 から子へ流す。親が書込を断るのは Drain から経路の公開までに限る。
// 生きた intent・ロックは運ばない。運ぶのは確定済みの版・墓標・確定結果と、凍結した時点の時計の下限・受け付ける epoch の
// 範囲・backfill の固定だけで、そのため Drain は新しい予約を断り、残った取引を TxDO の決定に従って全て解決してから
// 凍結する。オンライン DDL とは排他にしない。段階を進める要求は凍結中の親が断るので、公開後の子へ届け直される。
//
// 決定は MetaDO だけが持つ。この協調側はいつ消えてもよい。消えた場合は recover() が、未決定なら中止し、
// 決定済みならその通知 (親の解除または退役) を配り直す。親は自分の時計では再開しない。

import type { RegionDescriptor } from "../contracts/phase1";
import { ConflictError, NotOwnerError } from "../errors";
import type { MetaRpc, SplitAbortReason, SplitPlan } from "../meta/meta-kernel";
import type { R2BucketBackend } from "../r2/r2-backend";
import { buildRegionSst, flushRegionWalToR2, hydrateFromSst, replayFromR2 } from "../r2/wal-sst";
import type { ChildOrigin, RegionRpc } from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
import { pushToResolve } from "../txn/fan-out";
import type { TxRpc } from "../txn/txdo";

export interface SplitServices {
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly tx: TxRpc;
  readonly r2: R2BucketBackend;
  /** 子の Region を水和待ちの状態で作る。同じ子への再送は無害であること。 */
  provision(child: RegionDescriptor, origin: ChildOrigin): Promise<void>;
}
export interface SplitOptions {
  /** 子の遅れがこの件数以下になってから Drain に入る。書込を断る時間を追従の量から切り離す。 */
  readonly catchUpLag?: number;
  /** 追いつかないほど書込が速い場合に、Drain 前の追従を打ち切る回数。 */
  readonly maxCatchUpRounds?: number;
  /** Drain が生きた取引の決定を待つ時間。過ぎたら TxDO に中止させる。 */
  readonly drainGraceMs?: number;
  /** .sst の 1 ページの大きさの上限。書き出しと水和の 1 回の RPC に載る量になる。 */
  readonly snapshotPageBytes?: number;
}

export class SplitCoordinator {
  private readonly catchUpLag: number;
  private readonly maxCatchUpRounds: number;
  private readonly drainGraceMs: number;
  private readonly snapshotPageBytes?: number;

  constructor(
    private readonly services: SplitServices,
    options: SplitOptions = {},
  ) {
    this.catchUpLag = options.catchUpLag ?? 8;
    this.maxCatchUpRounds = options.maxCatchUpRounds ?? 16;
    this.drainGraceMs = options.drainGraceMs ?? 100;
    this.snapshotPageBytes = options.snapshotPageBytes;
  }

  async splitRegion(
    parentRegionId: string,
    splitKey: Uint8Array,
    splitId: string = this.services.runtime.uuid(),
  ): Promise<{ left: RegionDescriptor; right: RegionDescriptor }> {
    const { meta, rpc } = this.services;
    const parent = (await meta.routes()).find((r) => r.regionId === parentRegionId);
    if (!parent) throw new NotOwnerError(parentRegionId, 0);
    const plan = await meta.reserveSplit(
      splitId,
      parentRegionId,
      parent.routeEpoch,
      splitKey,
      splitId + "-L",
      splitId + "-R",
    );
    try {
      const baseSeq = await this.prepareChildren(plan);
      await rpc(parentRegionId, "beginDrain", splitId);
      await this.resolveIntents(parentRegionId);
      const frozen = await rpc(parentRegionId, "freeze", splitId);
      // ここから公開まで、親は読取も書込も断る。残りは Drain 中に確定した末尾だけ。
      await flushRegionWalToR2(rpc, this.services.r2, parentRegionId, frozen.frozenSeq);
      // 経路の公開は、両方の子が F まで再生し、親の時計の下限を吸収した後 (Q3)。
      // 走査の固定は両方の子が継ぎ、退役した祖先の R2 の列を片付ける役目は左の子だけが継ぐ。両方に渡すと、分割を k 回重ねる
      // うちに、同じ列を LIST する Region が 2^k に増える。消す条件は変わらない (SnapshotInheritance)。
      const right = { ...frozen, snapshots: { ...frozen.snapshots, retired: [] } };
      await Promise.all(
        [plan.left, plan.right].map(async (child) => {
          await this.replay(child, plan, baseSeq, frozen.frozenSeq);
          const inherited = child === plan.left ? frozen : right;
          await rpc(child.regionId, "inheritClockFloor", frozen.clockFloor, frozen.frozenSeq, inherited);
        }),
      );
      await meta.commitSplit(splitId, frozen.frozenSeq);
    } catch (e) {
      if (!(await this.abort(plan, e instanceof Error ? { name: e.name, message: e.message } : { name: "Error", message: String(e) }))) throw e;
      // 確定の応答だけを失っていた。決定は覆らないので、成功として続ける。
    }
    // 経路はもう公開した。通知が失敗しても親は凍結したままで、recover() が後から届ける。
    await this.deliverCommit(plan).catch(() => {});
    return { left: plan.left, right: plan.right };
  }

  /** 協調側が途中で消えた Split を片付ける。生きた協調側がいても、決定は MetaDO が一つに揃える。 */
  async recover(): Promise<void> {
    for (const { plan, state } of await this.services.meta.unfinishedSplits()) {
      if (state === "committed" || (await this.abort(plan))) await this.deliverCommit(plan);
    }
  }

  // 水和と追従。親の WAL と .sst を先に R2 へ置き、両方の子が並行してそこから読む。返り値は両者が揃った seq。
  private async prepareChildren(plan: SplitPlan): Promise<number> {
    const { rpc, r2, provision, runtime } = this.services;
    const { parent, left, right, splitId, schemaEpoch } = plan;
    await flushRegionWalToR2(rpc, r2, parent.regionId);
    const sst = await buildRegionSst(rpc, r2, parent.regionId, runtime.uuid(), this.snapshotPageBytes);
    const origin = { splitId, schemaEpoch, parentRegionId: parent.regionId };
    await Promise.all(
      [left, right].map(async (child) => {
        await provision(child, origin);
        await hydrateFromSst(rpc, r2, child.regionId, sst.key);
      }),
    );
    let seq = sst.seq;
    for (let round = 0; round < this.maxCatchUpRounds; round++) {
      const { seq: target } = await rpc(parent.regionId, "status");
      if (target - seq <= this.catchUpLag) break;
      await flushRegionWalToR2(rpc, r2, parent.regionId, target);
      await Promise.all([left, right].map((child) => this.replay(child, plan, seq, target)));
      seq = target;
    }
    return seq;
  }
  private replay(child: RegionDescriptor, plan: SplitPlan, after: number, until: number) {
    const { rpc, r2 } = this.services;
    return replayFromR2(rpc, r2, child.regionId, plan.parent.regionId, after, until);
  }

  // Push-to-Resolve。決定済みは適用まで進め、生きた取引は猶予の後に TxDO で中止する。
  // Drain 中は新しい予約が増えないので、対象は減る一方になる。
  private async resolveIntents(parentId: string) {
    const { rpc, runtime } = this.services;
    const deadline = runtime.now() + this.drainGraceMs;
    for (;;) {
      const blockers = await rpc(parentId, "drainBlockerExpiries");
      if (!blockers.length) return;
      let open = false;
      for (const { txId, expiresAtMs } of blockers) {
        const abort = runtime.now() >= deadline;
        const state = await pushToResolve(this.services, txId, {
          regionId: parentId,
          ...(expiresAtMs > 0 ? { expiresAtMs } : {}),
          abort,
        });
        if (state !== "resolved") open = true;
      }
      if (open) await sleep(runtime, Math.max(1, Math.ceil(this.drainGraceMs / 10)));
    }
  }

  // 確定前の失敗は、必ず MetaDO の SPLIT_ABORT を経てから親を再開させる。既に確定していたら true。
  // 捨てた試行を数えるのも SPLIT_ABORT で、error は希望に残す理由になる (省けば、調整役の消失)。
  private async abort(plan: SplitPlan, error?: SplitAbortReason): Promise<boolean> {
    const { meta, rpc } = this.services;
    try {
      await meta.abortSplit(plan.splitId, error);
    } catch (e) {
      if (e instanceof ConflictError) return true;
      throw e;
    }
    await rpc(plan.parent.regionId, "unfreeze", plan.splitId);
    for (const child of [plan.left, plan.right]) {
      await this.services.provision(child, { ...plan, parentRegionId: plan.parent.regionId });
      await rpc(child.regionId, "discardChild", plan.splitId);
    }
    await meta.markSplitDelivered(plan.splitId);
    return false;
  }
  private async deliverCommit(plan: SplitPlan) {
    await this.services.rpc(plan.parent.regionId, "retireDeleteAll");
    await this.services.meta.markSplitDelivered(plan.splitId);
  }
}
