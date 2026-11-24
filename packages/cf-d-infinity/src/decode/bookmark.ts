// Sessions API の bookmark を時刻にする。D1 互換の API (src/client/d1.ts) と、アプリの Worker に入る薄いクライアント (src/binding.ts) が
// 使う。クライアントの束に、サーバの module を引き込まないよう、ほかの module を読み込まない。

/**
 * bookmark の時刻。D1 の bookmark や `first-primary` など、この DB のものでない値は時刻として読めないので、D1 と同じく、断らずに
 * 「何も見ていない」 (0) とする。
 */
export function bookmarkTs(bookmark: unknown): number {
  const ts = typeof bookmark === "string" && /^[0-9]{1,16}$/.test(bookmark) ? Number(bookmark) : 0;
  return Number.isSafeInteger(ts) ? ts : 0;
}
