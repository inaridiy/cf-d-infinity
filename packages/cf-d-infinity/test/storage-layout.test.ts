// 保存の形の番号 (STORAGE_LAYOUT)。前の形で書いたデータベースとバックアップは、読み違えずに、1 つの明確な誤りで断る。
//
// キーと値の形を変えると、同じバイト列が別の意味になる (slot の欄の幅、TOAST のチャンクの置き場、宣言した主キーの置き場)。
// 番号を持たないデータベース (番号を書き始める前の版) も、前の形として断る。

import { describe, expect, it } from "vitest";
import { BACKUP_FORMAT, encodeManifest, decodeManifest, manifestKey, type BackupManifest } from "../src/backup/format";
import { decodeKernelError, encodeKernelError } from "../src/cloudflare/worker-rpc";
import { STORAGE_LAYOUT } from "../src/codec/key";
import { StorageLayoutError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { MetaKernel } from "../src/meta/meta-kernel";
import { cluster, emptyCluster } from "./sim/backup-fixtures";
import { SqliteBackend } from "./sim/sqlite-backend";

const clock = { now: () => 1_700_000_000_000 };
const open = (db: SqliteBackend) => new MetaKernel(db, undefined, { clock });

describe("保存の形の番号", () => {
  it("新しいデータベースは番号を書き、同じ番号なら何度でも開ける", () => {
    const db = new SqliteBackend();
    try {
      expect(open(db).routes()).toHaveLength(1);
      expect(db.exec("SELECT layout FROM storage_layout")).toEqual([{ layout: STORAGE_LAYOUT }]);
      expect(open(db).routes()).toHaveLength(1);
    } finally {
      db.close();
    }
  });

  it("番号のないデータベース (前の版) と、番号の違うデータベースは、開く前に断る", () => {
    for (const [written, change] of [
      [1, "DELETE FROM storage_layout"],
      [1, "UPDATE storage_layout SET layout = 1"],
      [STORAGE_LAYOUT + 1, `UPDATE storage_layout SET layout = ${STORAGE_LAYOUT + 1}`],
    ] as const) {
      const db = new SqliteBackend();
      try {
        open(db);
        db.exec(change);
        let caught: unknown;
        try {
          open(db);
        } catch (e) {
          caught = e;
        }
        expect(caught).toBeInstanceOf(StorageLayoutError);
        expect(caught).toMatchObject({ written, supported: STORAGE_LAYOUT, code: "SQLITE_CORRUPT" });
        expect((caught as Error).message).toBe(`this database was written with storage layout ${written}; this version reads layout ${STORAGE_LAYOUT} only`);
        // 断っても、カタログも経路も書き換えない。
        expect(db.exec("SELECT count(*) AS n FROM catalog")).toEqual([{ n: 1 }]);
        // Durable Object の RPC を越えても、同じ誤りとして届く。
        const carried = decodeKernelError(encodeKernelError(caught));
        expect(carried).toBeInstanceOf(StorageLayoutError);
        expect(carried).toMatchObject({ written, supported: STORAGE_LAYOUT });
      } finally {
        db.close();
      }
    }
  });

  it("前の形式のバックアップからは復元しない", async () => {
    const source = cluster({ seed: 2, regions: 1, prefix: "old" });
    try {
      const sql = new SqlEngine(source.client);
      await source.run(sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"));
      await source.run(sql.run("INSERT INTO t VALUES (1, 'a'), (2, 'b')"));
      await source.run(source.backup().backup("a"));
      const key = manifestKey("a");
      const manifest = decodeManifest(new Uint8Array(await (await source.backups.get(key))!.arrayBuffer())) as BackupManifest;
      expect(manifest.format).toBe(BACKUP_FORMAT);
      // 目録の形式だけを、前の版のものに書き換える。
      await source.backups.put(key, encodeManifest({ ...manifest, format: (BACKUP_FORMAT - 1) as typeof BACKUP_FORMAT }));
      const target = await emptyCluster(source, { seed: 3 });
      try {
        await expect(target.run(target.restorer().restore("a"))).rejects.toThrow(`the backup has format ${BACKUP_FORMAT - 1}; this version reads format ${BACKUP_FORMAT}`);
        // 戻す先は空のままで、使える。
        expect(target.meta.restoreStatus()).toBeNull();
        await target.run(new SqlEngine(target.client).run("CREATE TABLE u (id INTEGER PRIMARY KEY)"));
      } finally {
        target.close();
      }
    } finally {
      source.close();
    }
  });
});
