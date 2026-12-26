// DO のアラームの予約。
//
// 1 つの DO が持てる予約は 1 つだけで、置く者は 2 人いる: 届いた要求と、アラームの実行の終わり。アラームの実行は R2 や RPC を待つ間に
// 要求を通すので、2 人は入れ違う。どちらの順でも、仕事が残っているのに予約がない、にならないようにする (test/alarm-owners.test.ts)。

/** DO のアラーム (ctx.storage の getAlarm/setAlarm/deleteAlarm) の最小の形。 */
export interface AlarmScheduler {
  get(): Promise<number | null>;
  set(atMs: number): Promise<void>;
  clear(): Promise<void>;
}

/**
 * 予約の持ち主。要求のたびに DO へ尋ねずに済むよう、時刻の写しを持つ。写しと実物は同じ同期の区間で替え、間に await を挟まない。
 * ずれると、「もう予約がある」と誤って、次に DO が作り直されるまで何も鳴らない。
 */
export class DoAlarm {
  /** null は予約なし、undefined はまだ DO から読んでいない。 */
  private at: number | null | undefined;

  constructor(private readonly scheduler: AlarmScheduler) {}

  /** 冷えた起動: 前の実体が残した予約を読む。 */
  async load(): Promise<void> {
    this.at = await this.scheduler.get();
  }

  /** `at` までに鳴るようにする。それより早い予約があれば、何もしない。 */
  async arm(at: number): Promise<void> {
    if (typeof this.at === "number" && this.at <= at) return;
    this.at = at;
    try {
      await this.scheduler.set(at);
    } catch (e) {
      if (this.at === at) this.at = undefined;
      throw e;
    }
  }

  /** alarm() の始めに呼ぶ。鳴った予約は、もう DO にない。この後の予約は、実行の間に届いた要求が置いたものなので、消さない。 */
  rang(): void {
    this.at = null;
  }

  /** 予約を消す。仕事が何も残っていないことを、呼ぶ直前に (await を挟まずに) 確かめた者だけが呼ぶ。 */
  async cancel(): Promise<void> {
    if (this.at === undefined) {
      const found = await this.scheduler.get();
      if (this.at !== undefined) return; // 読む間に、要求が予約を置いた
      this.at = found;
    }
    if (this.at === null) return;
    this.at = null;
    await this.scheduler.clear();
  }
}
