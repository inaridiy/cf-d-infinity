// R2 の最小抽象。Cloudflare の R2Bucket は cloudflare/r2-bucket-adapter.ts を通してこの形になる。src/ は CF ランタイムの値に依存しない。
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

/** バックアップの置き場 (Q12) に要る操作を足した R2。cloudflare/r2-bucket-adapter.ts の cloudflareR2 がこの形を返す。 */
export interface BackupBucket extends R2BucketBackend {
  /**
   * key が無いときだけ置く。置けば true、既にあれば何も変えずに false。目録だけが使う (oneManifest)。
   * 応答を失った後の再送は false を返し得るので、呼び出し側は false のときに、置かれている中身を読んで確かめる。
   */
  putIfAbsent(key: string, data: Uint8Array): Promise<boolean>;
  /**
   * prefix の直下だけを並べる。prefix の後に "/" を含むキーは、最初の "/" までを 1 つにまとめて prefixes に載せ、
   * objects には含まないキーだけを載せる。
   */
  /** 複数のキーを 1 回の要求で消す (1,000 個まで)。無いキーは無視する。 */
  deleteMany(keys: readonly string[]): Promise<void>;
  listDir(options: {
    prefix: string;
    cursor?: string;
  }): Promise<{ objects: readonly R2ObjectHead[]; prefixes: readonly string[]; truncated: boolean; cursor?: string }>;
}
