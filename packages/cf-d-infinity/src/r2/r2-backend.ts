// R2 の最小抽象。Cloudflare の R2Bucket はそのままこの形を満たす。src/ は CF ランタイムの値に依存しない。
//
// OLTP の読取・書込はここを一切通らない。使うのは非同期の WAL 永続化、.sst の作成、Split の事前水和だけである。
// PUT は成功した後に応答だけを失い得る。呼び出し側は同じキーへ同じ内容を再送できる形でだけ書く (Q1 の upload)。

export interface R2ObjectHead {
  readonly key: string;
  readonly size: number;
}

export interface R2BucketBackend {
  put(key: string, data: Uint8Array): Promise<unknown>;
  get(key: string): Promise<{ arrayBuffer(): Promise<ArrayBuffer> } | null>;
  head(key: string): Promise<R2ObjectHead | null>;
  list(options: {
    prefix: string;
    cursor?: string;
  }): Promise<{ objects: readonly R2ObjectHead[]; truncated: boolean; cursor?: string }>;
  delete(key: string): Promise<void>;
}
