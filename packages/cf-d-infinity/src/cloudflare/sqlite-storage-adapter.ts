// DO の SQLite (ctx.storage.sql と ctx.storage.transactionSync) の上の SqliteKvBackend。
//
// 変換は storage/backend.ts の durableSqlite が持つ (DO が返す ArrayBuffer ⇔ 内部の Uint8Array。束縛する Uint8Array は
// ビューの範囲だけを写す)。ここではその上に、DO の SQLite の制約に合わない使い方を早く断る検査を足す:
//   - transactionSync に渡す関数は同期でなければならない。Promise を返すと、DO は待たずに確定してしまう。
//   - BEGIN・COMMIT・SAVEPOINT などの取引の文は DO の SQLite では使えない (transactionSync を使う)。

import { durableSqlite, type SqliteKvBackend } from "../storage/backend";

/** DurableObjectStorage の、ここで使う部分。 */
export type DoSqlStorage = Pick<DurableObjectStorage, "sql" | "transactionSync">;

const TRANSACTION_STATEMENT = /^\s*(BEGIN|COMMIT|END|ROLLBACK|SAVEPOINT|RELEASE)\b/i;

export function cloudflareSqlite(storage: DoSqlStorage): SqliteKvBackend {
  const inner = durableSqlite(storage);
  return {
    ...(inner.databaseBytes ? { databaseBytes: () => inner.databaseBytes!() } : {}),
    exec(sql, ...bindings) {
      if (TRANSACTION_STATEMENT.test(sql)) throw new TypeError("use transactionSync instead of transaction statements on DO SQLite");
      return inner.exec(sql, ...bindings);
    },
    transactionSync(fn) {
      return inner.transactionSync(() => {
        const result = fn();
        if (result instanceof Promise) throw new TypeError("transactionSync requires synchronous work");
        return result;
      });
    },
  };
}
