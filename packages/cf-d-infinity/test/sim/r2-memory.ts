import type { R2BucketBackend } from "../../src/r2/r2-backend";
import { ResponseLost } from "../../src/txn/txdo";
import type { SeededRng } from "./virtual-runtime";

export interface R2MemoryOptions {
  rng: SeededRng;
  /** 遅延の入れ方。仮想時計を回していない間は待たずに進める。 */
  delay?: () => Promise<void>;
  /** PUT が成功した後に応答だけを失う確率。同じキーにつき最大 1 回 (再送は必ず届く)。 */
  dropRate?: number;
  onEvent?: (event: string) => void;
}

/** 決定的な故障付きのインメモリ R2。成功した PUT の応答喪失を、呼び出し側から見て失敗と区別できない形で返す。 */
export class R2Memory implements R2BucketBackend {
  readonly objects = new Map<string, Uint8Array>();
  readonly counts = { put: 0, get: 0, head: 0, list: 0, delete: 0, lost: 0 };
  private readonly lostOnce = new Set<string>();

  constructor(private readonly opts: R2MemoryOptions) {}

  private async enter(op: keyof R2Memory["counts"]) {
    await this.opts.delay?.();
    this.counts[op]++;
  }
  private maybeLose(token: string) {
    if (!this.lostOnce.has(token) && this.opts.rng.bool(this.opts.dropRate ?? 0)) {
      this.lostOnce.add(token);
      this.counts.lost++;
      this.opts.onEvent?.("lost r2 " + token);
      throw new ResponseLost("r2 " + token);
    }
  }
  async put(key: string, data: Uint8Array) {
    const bytes = data.slice();
    await this.enter("put");
    this.objects.set(key, bytes);
    this.opts.onEvent?.("r2 put " + key);
    this.maybeLose("put " + key);
  }
  async get(key: string) {
    await this.enter("get");
    const data = this.objects.get(key);
    this.maybeLose("get " + key);
    return data ? { arrayBuffer: async () => data.slice().buffer as ArrayBuffer } : null;
  }
  async head(key: string) {
    await this.enter("head");
    const data = this.objects.get(key);
    return data ? { key, size: data.length } : null;
  }
  async list({ prefix }: { prefix: string }) {
    await this.enter("list");
    const objects = [...this.objects]
      .filter(([key]) => key.startsWith(prefix))
      .map(([key, data]) => ({ key, size: data.length }))
      .sort((a, b) => (a.key < b.key ? -1 : 1));
    return { objects, truncated: false };
  }
  async delete(key: string) {
    await this.enter("delete");
    this.objects.delete(key);
  }
}
