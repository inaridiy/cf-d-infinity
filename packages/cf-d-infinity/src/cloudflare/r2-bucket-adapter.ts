// Cloudflare の R2Bucket の上の R2BucketBackend。
//
// R2 の一時的な失敗 (内部の誤り・混雑・時間切れ。Cloudflare が retryable と印を付けたものを含む) は、ここで間をあけて
// 送り直す。呼び出し側 (WAL のフラッシュ・.sst の書き出し・水和) はどの PUT も同じ内容の再送が無害な形で書くので、
// 送り直してよい。上限を超えたら最後の誤りに retryable を付けて投げ、上の層 (アラームの次の実行) に任せる。

import type { BackupBucket, R2ObjectHead } from "../r2/r2-backend";
import { sleep, type Runtime } from "../runtime";

/** R2 の誤りの文面に含まれる、送り直してよい誤りの番号 (内部の誤り・混雑・一時的な不在)。 */
const TRANSIENT_CODES = /\b(10001|10043|10058|10054)\b/;

export interface R2AdapterOptions {
  readonly runtime: Runtime;
  /** 1 回の操作で試す回数の上限。 */
  readonly attempts?: number;
  /** 全ての R2 キーの手前に付ける物理接頭辞 (`DINF_DO_NAME_PREFIX` による名前空間分離用。既定 `""`)。 */
  readonly keyPrefix?: string;
}

/** 送り直してよい R2 の失敗か。 */
export function isTransientR2Error(e: unknown): boolean {
  if (!e || typeof e !== "object") return false;
  const x = e as { retryable?: unknown; message?: unknown };
  if (x.retryable === true) return true;
  return typeof x.message === "string" && (TRANSIENT_CODES.test(x.message) || /internal error|try again|timed? ?out/i.test(x.message));
}

export function cloudflareR2(bucket: R2Bucket, opts: R2AdapterOptions): BackupBucket {
  const attempts = opts.attempts ?? 5;
  const p = opts.keyPrefix ?? "";
  const retrying = async <T>(op: () => Promise<T>): Promise<T> => {
    let delay = 20;
    for (let i = 1; ; i++) {
      try {
        return await op();
      } catch (e) {
        if (!isTransientR2Error(e)) throw e;
        if (i >= attempts) {
          if (e && typeof e === "object") Object.assign(e, { retryable: true });
          throw e;
        }
        await sleep(opts.runtime, delay);
        delay = Math.min(delay * 4, 2_000);
      }
    }
  };
  const head = (o: { key: string; size: number }): R2ObjectHead => ({
    key: p.length > 0 && o.key.startsWith(p) ? o.key.slice(p.length) : o.key,
    size: o.size,
  });
  return {
    put: (key, data) => retrying(() => bucket.put(p + key, data)),
    // 条件が合わなければ R2 は null を返す。`If-None-Match: *` は「どの版も無いときだけ」。
    putIfAbsent: async (key, data) =>
      (await retrying(() => bucket.put(p + key, data, { onlyIf: new Headers({ "If-None-Match": "*" }) }))) !== null,
    get: (key) => retrying(() => bucket.get(p + key)),
    head: async (key) => {
      const o = await retrying(() => bucket.head(p + key));
      return o ? head(o) : null;
    },
    list: async ({ prefix, cursor }) => {
      const r = await retrying(() => bucket.list({ prefix: p + prefix, ...(cursor !== undefined ? { cursor } : {}) }));
      return { objects: r.objects.map(head), truncated: r.truncated, ...(r.truncated ? { cursor: r.cursor } : {}) };
    },
    deleteMany: async (keys) => {
      for (let i = 0; i < keys.length; i += 1000) {
        const chunk = keys.slice(i, i + 1000).map((key) => p + key);
        await retrying(() => bucket.delete(chunk));
      }
    },
    listDir: async ({ prefix, cursor }) => {
      const r = await retrying(() =>
        bucket.list({ prefix: p + prefix, delimiter: "/", ...(cursor !== undefined ? { cursor } : {}) }),
      );
      return {
        objects: r.objects.map(head),
        prefixes: r.delimitedPrefixes.map((x) => (p.length > 0 && x.startsWith(p) ? x.slice(p.length) : x)),
        truncated: r.truncated,
        ...(r.truncated ? { cursor: r.cursor } : {}),
      };
    },
    delete: (key) => retrying(() => bucket.delete(p + key)),
  };
}
