// Region の無移動 Split (Q3)。親 P を新しい子 L, R に置き換え、P は再利用せず退役させる。
//
// 親の仕事は .sst の書き出しだけで、大量コピーは R2 から子へ流す。親が書込を断るのは Drain から経路の公開までに限る。
// 生きた intent・ロックは運ばない。運ぶのは確定済みの版・墓標・確定結果・時計の下限だけで、そのため
// Drain は新しい予約を断り、残った取引を TxDO の決定に従って全て解決してから凍結する。
//
// 決定は MetaDO だけが持つ。この協調側はいつ消えてもよい。消えた場合は recover() が、未決定なら中止し、
// 決定済みならその通知 (親の解除または退役) を配り直す。親は自分の時計では再開しない。

import type { RegionDescriptor } from "../contracts/phase1";
import { ConflictError, NotOwnerError } from "../errors";
import type { HlcBytes } from "../hlc";
import type { MetaRpc, SplitPlan } from "../meta/meta-kernel";
import type { R2BucketBackend } from "../r2/r2-backend";
import { buildRegionSst, flushRegionWalToR2, hydrateFromSst, replayFromR2 } from "../r2/wal-sst";
import type { ChildOrigin, RegionRpc } from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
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
}

export class SplitCoordinator {
  private readonly catchUpLag: number;
  private readonly maxCatchUpRounds: number;
  private readonly drainGraceMs: number;

  constructor(
    private readonly services: SplitServices,
    options: SplitOptions = {},
  ) {
    this.catchUpLag = options.catchUpLag ?? 8;
    this.maxCatchUpRounds = options.maxCatchUpRounds ?? 16;
    this.drainGraceMs = options.drainGraceMs ?? 100;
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
      const confirm = async (child: RegionDescriptor, seq: number): Promise<HlcBytes> => {
        await this.replay(child, plan, seq, frozen.frozenSeq);
        return rpc(child.regionId, "inheritClockFloor", frozen.clockFloor, frozen.frozenSeq);
      };
      const [left, right] = await Promise.all([confirm(plan.left, baseSeq), confirm(plan.right, baseSeq)]);
      await meta.commitSplit(splitId, frozen.frozenSeq, left, right);
    } catch (e) {
      if (!(await this.abort(plan))) throw e;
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
    const { rpc, r2, provision } = this.services;
    const { parent, left, right, splitId, schemaEpoch } = plan;
    await flushRegionWalToR2(rpc, r2, parent.regionId);
    const sst = await buildRegionSst(rpc, r2, parent.regionId);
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
    const { rpc, tx, runtime } = this.services;
    const deadline = runtime.now() + this.drainGraceMs;
    for (;;) {
      const ids = await rpc(parentId, "drainBlockers");
      if (!ids.length) return;
      let open = false;
      for (const txId of ids) {
        const now = runtime.now();
        const outcome =
          now < deadline ? await tx.inquireOrAbortExpired(txId, now) : await tx.decideAbort(txId);
        if (outcome.state === "open") open = true;
        else if (outcome.participants.length) await tx.driveFinalize(txId);
        else await rpc(parentId, "finalize2pc", { txId, decision: "abort" });
      }
      if (open) await sleep(runtime, Math.max(1, Math.ceil(this.drainGraceMs / 10)));
    }
  }

  // 確定前の失敗は、必ず MetaDO の SPLIT_ABORT を経てから親を再開させる。既に確定していたら true。
  private async abort(plan: SplitPlan): Promise<boolean> {
    const { meta, rpc } = this.services;
    try {
      await meta.abortSplit(plan.splitId);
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
