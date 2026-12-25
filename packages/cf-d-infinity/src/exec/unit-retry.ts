// 入力が全て手元にある仕事 (単位) のやり直し (Q2e、不変条件 I2)。
//
// 自動確定の 1 文と、1 つの要求の中で BEGIN から COMMIT まで続く取引は、終わるまで利用者に何も見せない。確定していないと
// 分かる失敗なら、始めからやり直してよい。SQLite と D1 では書き手が並んで待つので、D1 向けに書かれたアプリは再試行を持たない。
//
// どこからどこまでが 1 つの単位かは SqlEngine.runSteps が接続の状態から決める。ここは、やり直してよい失敗かどうかと、
// 次の回までに何をするか (取るロック、待つ時間、回数と時間の上限) だけを決める。

import type { CatalogDdlMutation } from "../contracts/phase1";
import { CommitOutcomeUnknownError, ConflictError, SnapshotTooOldError, StaleSchemaError } from "../errors";
import { sleep, type Runtime } from "../runtime";
import type { ConnectionState } from "../sql/connection-funcs";

/**
 * 最初の失敗から数えた時間の予算と、回数の上限。使い切れば、最後の失敗をそのまま返す。行の競合は揮発ロックの列に並ぶので数回で
 * 済む。予算を使うのは、列を持たない DDL どうし (1 度に 1 つ) が並んだときで、1 つの DDL は全 Region を巡る分だけ長い。
 */
const UNIT_RETRY_BUDGET_MS = 15_000;
const MAX_UNIT_RETRIES = 100;
const MAX_BACKOFF_MS = 250;

/** Q2e の故障スイッチ。 */
export interface UnitFaults {
  /** 成否の分からない COMMIT をやり直す。 */
  retryUnknownCommit?: boolean;
  /** 覚えたキーを、最後の競合のもので置き換える。 */
  forgetLearntKeys?: boolean;
  /** 接続の状態 (last_insert_rowid・changes) を戻さずにやり直す。 */
  keepConnectionState?: boolean;
  /** 単位の始めでなく、要求の始めからやり直す。 */
  restartRequest?: boolean;
  /** 要求の前から開いていた取引の中の文もやり直す。 */
  retryOpenTransaction?: boolean;
  /** やり直すときに、前の回の結果を消さない。 */
  staleStepResults?: boolean;
  /** オンライン DDL をやり直すたびに、新しい番号を付ける。 */
  freshDdlJobId?: boolean;
}

/** 確定していないことを示す失敗か。 */
function provesNotCommitted(e: unknown): boolean {
  return e instanceof ConflictError || e instanceof StaleSchemaError || e instanceof SnapshotTooOldError;
}

/** 要求の中の位置。step は段、stmt はその文面の中の文、paramOffset はその文の引数の始まり。 */
export interface Position {
  readonly step: number;
  readonly stmt: number;
  readonly paramOffset: number;
}

export class Unit {
  private retries = 0;
  private firstFailureAt?: number;
  private readonly learnt = new Map<string, Uint8Array>();
  private readonly connectionBefore: ReturnType<ConnectionState["save"]>;
  private ddl?: { readonly requestId: string; readonly mutation?: CatalogDdlMutation };

  constructor(
    readonly start: Position,
    connection: ConnectionState,
    private readonly runtime: Runtime,
    private readonly faults: UnitFaults,
  ) {
    this.connectionBefore = connection.save();
  }

  /** 取引を始めるときに昇順で取る揮発ロックのキー (Q2d)。 */
  get lockKeys(): readonly Uint8Array[] {
    return [...this.learnt.values()];
  }

  /**
   * DDL を実行する。オンライン DDL は途中の段階が MetaDO に残るので、やり直しても同じ番号で送り、自分のジョブの続きをする。
   * 競合の後は、前の回に束縛した変更をそのまま送る (自分が進めた段階の上に束縛し直すと、別の変更になり得る)。
   */
  async runDdl<T>(mutation: CatalogDdlMutation, run: (mutation: CatalogDdlMutation, requestId: string) => Promise<T>): Promise<T> {
    const requestId = (!this.faults.freshDdlJobId && this.ddl?.requestId) || this.runtime.uuid();
    const sent = this.ddl?.mutation ?? mutation;
    this.ddl = { requestId, mutation: sent };
    try {
      return await run(sent, requestId);
    } catch (e) {
      // 古い版に束縛した変更は断られている。新しい版に束縛し直す。
      if (e instanceof StaleSchemaError) this.ddl = { requestId };
      throw e;
    }
  }

  /**
   * e で失敗した単位をやり直すなら、待ってから true を返す。接続の状態は始めの値に戻している。
   * 競合したキーは回をまたいで足していく。置き換えると、2 つのキーで交互に負け続け得る。
   */
  async again(e: unknown): Promise<boolean> {
    const { runtime, faults } = this;
    if (!provesNotCommitted(e) && !(faults.retryUnknownCommit && e instanceof CommitOutcomeUnknownError)) return false;
    this.firstFailureAt ??= runtime.now();
    if (this.retries >= MAX_UNIT_RETRIES || runtime.now() - this.firstFailureAt >= UNIT_RETRY_BUDGET_MS) return false;
    this.retries++;
    const known = this.learnt.size;
    if (faults.forgetLearntKeys) this.learnt.clear();
    if (e instanceof ConflictError) for (const key of e.conflictKeys ?? []) this.learnt.set(key.join(), key);
    // 新しいキーを覚えたなら、待つのはロックの列でよい。古い版への束縛も、束縛し直せば済む。
    const progress = this.learnt.size > known || (e instanceof StaleSchemaError && this.retries === 1);
    if (!progress) {
      const cap = Math.min(MAX_BACKOFF_MS, 5 * 2 ** Math.min(this.retries, 8));
      await sleep(runtime, Math.max(1, Math.round(cap * (0.5 + 0.5 * runtime.random()))));
    }
    if (!faults.keepConnectionState) this.connectionBefore.restore();
    return true;
  }
}
