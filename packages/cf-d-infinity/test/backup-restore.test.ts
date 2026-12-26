// バックアップと復元 (I8、Q12)。シミュレータで、取ったバックアップを別のクラスタへ戻し、SQLite と比べる。
import { describe, expect, it } from "vitest";
import { BACKUP_FORMAT, compactUtc, encodeManifest, manifestKey, type BackupManifest, type BackupPart } from "../src/backup/format";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { cluster, emptyCluster, same, type Cluster } from "./sim/backup-fixtures";

describe("バックアップと復元", () => {
  it("取ったバックアップを、Region の数が違う別のクラスタへ戻すと、同じ表と索引になる", async () => {
    const source = cluster({ seed: 7, regions: 4, prefix: "old" });
    const sql = new SqlEngine(source.client);
    const oracle = new SqliteOracle();
    const both = async (text: string, params: readonly SqlValue[] = []) => {
      oracle.run(text, params);
      await sql.run(text, params);
    };
    try {
      await both("CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, n INT)");
      await both("CREATE INDEX t_n ON t(n)");
      await both("CREATE TABLE u(k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID");
      for (let i = 0; i < 200; i++)
        await both("INSERT INTO t(name, n) VALUES(?, ?)", [{ tag: "text", value: "row" + i }, { tag: "int", value: BigInt(i % 7) }]);
      await both("INSERT INTO u VALUES('a','1'),('b','2')");
      await both("DELETE FROM t WHERE id % 10 = 0");
      const info = await source.run(source.backup({ partBytes: 1024 }).backup("first"));
      expect(info).toMatchObject({ id: "first", state: "complete", sourcePrefix: "old" });
      expect(await source.backup().list()).toEqual([info]);
      // 取った後の書込は、バックアップに入らない。
      await sql.run("UPDATE t SET n = 99");

      const target = await emptyCluster(source, { seed: 8 });
      try {
        const restored = await target.run(target.restorer().restore("first", { regions: 3 }));
        expect(restored).toMatchObject({ rows: info.rows, regions: 3 });
        expect(target.meta.routes().map((r) => r.regionId)).toEqual(["restore-first-0", "restore-first-1", "restore-first-2"]);
        const back = new SqlEngine(target.newWorker());
        const checks = [
          "SELECT * FROM t ORDER BY id",
          "SELECT id FROM t WHERE n = 3 ORDER BY id",
          "SELECT n, count(*) FROM t GROUP BY n ORDER BY n",
          "SELECT * FROM u ORDER BY k",
          "SELECT name, sql FROM sqlite_master ORDER BY name",
        ];
        for (const q of checks) await same(back, oracle, q);
        // 戻した後の書込は、戻した行を上書きし、新しい rowid は戻した行と重ならない。
        for (const text of ["UPDATE t SET name = 'x' WHERE id = 1", "INSERT INTO t(id, name, n) VALUES(10, 'again', 1)", "DELETE FROM u WHERE k = 'a'"]) {
          oracle.run(text);
          await back.run(text);
        }
        for (const q of checks) await same(back, oracle, q);
        // 自動で採番した rowid は、取った側が配った範囲より後になる (戻した行とも、消した行とも重ならない)。
        const { lastInsertRowid } = await back.run("INSERT INTO t(name, n) VALUES('new', 1)");
        expect(lastInsertRowid).toBeGreaterThan(200n);
        oracle.run("INSERT INTO t(id, name, n) VALUES(?, 'new', 1)", [{ tag: "int", value: lastInsertRowid! }]);
        for (const q of checks) await same(back, oracle, q);
        // 同じ id の復元は、済んでいれば何も変えない。別の id は断る。
        await target.run(target.restorer().restore("first"));
        for (const q of checks) await same(back, oracle, q);
      } finally {
        target.close();
      }
    } finally {
      source.close();
      oracle.close();
    }
  });

  const seeded = async (opts: Parameters<typeof cluster>[0] = {}) => {
    const source = cluster({ regions: 2, prefix: "old", ...opts });
    const sql = new SqlEngine(source.client);
    await sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, n INT, v TEXT)");
    await sql.run(`INSERT INTO t VALUES ${Array.from({ length: 60 }, (_, i) => `(${i + 1}, ${i % 5}, '${"x".repeat(100)}')`).join(", ")}`);
    return { source, sql };
  };
  const count = async (c: Cluster) => (await c.run(new SqlEngine(c.newWorker()).run("SELECT count(*), sum(n) FROM t"))).rows[0]!.map((v) => Number((v as { value: bigint }).value));

  it("同じ id で呼び直すと同じ答えが返り、一覧には終わったものと途中のものが出る", async () => {
    const { source, sql } = await seeded();
    try {
      const first = await source.run(source.backup().backup("a"));
      await sql.run("DELETE FROM t WHERE id > 30");
      expect(await source.run(source.backup().backup("a"))).toEqual(first);
      // id を省くと、時刻から名前を作る。
      const named = await source.run(source.backup().backup());
      expect(named.id).toMatch(/^\d{8}T\d{9}Z-[0-9a-f]{8}$/);
      for (const ms of [0, 951_782_400_000, 1_709_251_199_999, 1_798_761_600_123])
        expect(compactUtc(ms)).toBe(new Date(ms).toISOString().replace(/[-:.]/g, ""));
      expect(named.rows).toBeLessThan(first.rows!);
      // 進行役が部品を写している途中で消えると、目録の無い id が残る。
      const services = source.backupServices();
      let calls = 0;
      const executor = { ...services.executor, runBackup: (task: Parameters<typeof services.executor.runBackup>[0]) => (++calls > 1 ? new Promise<never>(() => {}) : services.executor.runBackup(task)) };
      await source.run(Promise.race([source.backup({ partBytes: 500, maxTaskR2Ops: 4 }, { executor }).backup("half"), sleep(source.rt, 100)]));
      const listed = await source.run(source.backup().list());
      expect(listed.map((b) => [b.id, b.state])).toEqual([[named.id, "complete"], ["a", "complete"], ["half", "incomplete"]]);
      // 途中のものは、同じ id で取り直せる。消すこともできる。
      expect((await source.run(source.backup().backup("half"))).state).toBe("complete");
    } finally {
      source.close();
    }
  });

  // 置き場は接頭辞の外で共有している。相手の目録を自分の答えにすると、取っていないバックアップを取れたと報告する。
  it("別のデータベースが使った id では、既に終わっていても、同時に取っていても断る", async () => {
    const { source } = await seeded();
    const other = await emptyCluster(source);
    try {
      const sql = new SqlEngine(other.client);
      await sql.run("CREATE TABLE mine (id INTEGER PRIMARY KEY)");
      await source.run(source.backup().backup("daily"));
      await expect(other.run(other.backup().backup("daily"))).rejects.toMatchObject({ message: expect.stringMatching(/another database/) });
      // 目録を置く直前に、相手が同じ id の目録を置いた。
      const services = other.backupServices();
      const backups = new Proxy(services.backups, {
        get: (target, prop) =>
          prop === "putIfAbsent"
            ? async (key: string, data: Uint8Array) => {
                source.backups.objects.set(key, source.backups.objects.get("backups/daily.manifest")!);
                return target.putIfAbsent(key, data);
              }
            : Reflect.get(target, prop, target),
      }) as typeof services.backups;
      await expect(other.run(other.backup({}, { backups }).backup("race"))).rejects.toMatchObject({ message: expect.stringMatching(/another database/) });
    } finally {
      other.close();
      source.close();
    }
  });

  it("消したバックアップは一覧から消え、その id は二度と使えず、後から届いた部品は次の削除が消す", async () => {
    const { source } = await seeded();
    try {
      await source.run(source.backup({ partBytes: 500 }).backup("a"));
      const parts = [...source.backups.objects.keys()].filter((k) => k.startsWith("backups/a/"));
      expect(parts.length).toBeGreaterThan(3);
      expect(await source.run(source.backup().delete("a"))).toEqual({ deleted: parts.length, more: false });
      expect([...source.backups.objects.keys()]).toEqual(["backups/a.manifest"]);
      expect(source.backups.objects.get("backups/a.manifest")!.length).toBe(0);
      expect(await source.run(source.backup().list())).toEqual([]);
      await expect(source.run(source.backup().backup("a"))).rejects.toThrow(/was deleted/);
      // 消えた試行の PUT が、消した後に届いた。
      source.backups.objects.set("backups/a/late/0", new Uint8Array(3));
      expect(await source.run(source.backup().list())).toEqual([{ id: "a", state: "deleted" }]);
      expect(await source.run(source.backup().delete("a"))).toEqual({ deleted: 1, more: false });
      expect(await source.run(source.backup().list())).toEqual([]);
      await expect(source.run(source.backup().delete("never"))).rejects.toThrow(/no such backup/);
      await expect(source.run(source.backup().backup("no/slash"))).rejects.toThrow(RangeError);
      // 1 回の呼び出しが消す数の上限に達したら、残りがあると答える。
      await source.run(source.backup({ partBytes: 500 }).backup("b"));
      expect((await source.run(source.backup({ maxDeletes: 2 }).delete("b"))).more).toBe(true);
      expect((await source.run(source.backup().delete("b"))).more).toBe(false);
    } finally {
      source.close();
    }
  });

  it("復元中の要求は DINF_RESTORING で、待たされずに断られる。途中で消えた進行役の続きは、同じ id の呼び直しが進める", async () => {
    const { source } = await seeded();
    const info = await source.run(source.backup({ partBytes: 500 }).backup("a"));
    const target = await emptyCluster(source, { regions: 4 });
    try {
      // 復元の前から経路を持っている Worker。
      const early = target.newWorker();
      const earlySql = new SqlEngine(early);
      await expect(earlySql.run("SELECT count(*) FROM t")).rejects.toThrow(/no such table/);
      await target.workers.at(-1)!.routes.get();

      const services = target.backupServices();
      let calls = 0;
      const seen: string[] = [];
      const executor = {
        ...services.executor,
        runRestore: async (task: Parameters<typeof services.executor.runRestore>[0]) => {
          if (++calls > 3) return new Promise<never>(() => {});
          const before = target.rt.now();
          const e = await new SqlEngine(target.newWorker()).run("SELECT count(*) FROM t").catch((e: Error & { code?: string }) => e);
          seen.push(`${(e as { code?: string }).code}:${target.rt.now() - before}`);
          return services.executor.runRestore(task);
        },
      };
      const died = await target.run(Promise.race([target.restorer({ taskParts: 2 }, { executor }).restore("a", { regions: 3 }).then(() => false), sleep(target.rt, 200).then(() => true)]));
      expect(died).toBe(true);
      // 断るのに、やり直しの待ちを 1 度も挟まない。
      expect(seen).toEqual(["DINF_RESTORING:0", "DINF_RESTORING:0", "DINF_RESTORING:0"]);
      expect(target.meta.restoreStatus()).toMatchObject({ state: "restoring", backupId: "a" });
      await expect(target.run(new SqlEngine(target.newWorker()).run("CREATE TABLE other (id INTEGER PRIMARY KEY)"))).rejects.toMatchObject({ code: "DINF_RESTORING" });
      // 別のバックアップへは乗り換えられない。
      await source.run(source.backup().backup("b"));
      await expect(target.run(target.restorer().restore("b"))).rejects.toThrow(/was restored from backup "a"/);

      // Region の数を変えて呼び直しても、最初に決めた割り当てのまま続きを進める。
      const done = await target.run(target.restorer().restore("a", { regions: 1 }));
      expect(done).toMatchObject({ regions: 3, rows: info.rows });
      expect(target.meta.restoreStatus()).toMatchObject({ state: "done" });
      expect(await count(target)).toEqual([60, 120]);
      // 復元の前からあった Region は退役し、古い経路を持っていた Worker も、取り直して読める。
      for (const id of ["r0", "r1", "r2", "r3"]) expect(target.region(id).lifecycle).toBe("retired");
      const before = target.rt.now();
      expect((await target.run(earlySql.run("SELECT count(*) FROM t"))).rows).toEqual([[{ tag: "int", value: 60n }]]);
      expect(target.rt.now() - before).toBeLessThan(200);
      // 済んだ復元の呼び直しは、何も変えない。
      await target.run(target.restorer().restore("a"));
      expect(await count(target)).toEqual([60, 120]);
      await expect(target.run(target.restorer().restore("b"))).rejects.toThrow(/was restored from backup "a"/);
    } finally {
      target.close();
      source.close();
    }
  });

  it("無いバックアップ・消したバックアップ・知らない形式の目録からは戻さず、戻す先は使えるままになる", async () => {
    const { source } = await seeded();
    await source.run(source.backup().backup("a"));
    await source.run(source.backup().backup("gone"));
    await source.run(source.backup().delete("gone"));
    const key = "backups/a.manifest";
    const manifest = JSON.parse(new TextDecoder().decode(source.backups.objects.get(key)!)) as Record<string, unknown>;
    source.backups.objects.set("backups/future.manifest", new TextEncoder().encode(JSON.stringify({ ...manifest, format: BACKUP_FORMAT + 1, backupId: "future" })));
    const target = await emptyCluster(source);
    try {
      await expect(target.run(target.restorer().restore("missing"))).rejects.toThrow(/no such backup/);
      await expect(target.run(target.restorer().restore("gone"))).rejects.toThrow(/was deleted/);
      await expect(target.run(target.restorer().restore("future"))).rejects.toThrow(`the backup has format ${BACKUP_FORMAT + 1}`);
      expect(target.meta.restoreStatus()).toBeNull();
      // 表を 1 つでも作れば、もう戻せない。
      const sql = new SqlEngine(target.client);
      await sql.run("CREATE TABLE mine (id INTEGER PRIMARY KEY)");
      await expect(target.run(target.restorer().restore("a"))).rejects.toThrow(/never been used/);
      await sql.run("INSERT INTO mine VALUES (1)");
      // 作って落とした後も、使われたことに変わりはない。
      await sql.run("DROP TABLE mine");
      await expect(target.run(target.restorer().restore("a"))).rejects.toThrow(/never been used/);
    } finally {
      target.close();
      source.close();
    }
  });

  it("部品の中身が目録と合わなければ、公開せずに失敗する", async () => {
    const { source } = await seeded();
    await source.run(source.backup({ partBytes: 500 }).backup("a"));
    const part = [...source.backups.objects.keys()].filter((k) => k.startsWith("backups/a/")).at(-1)!;
    const bytes = source.backups.objects.get(part)!.slice();
    bytes[bytes.length - 1]! ^= 1;
    source.backups.objects.set(part, bytes);
    const target = await emptyCluster(source);
    try {
      await expect(target.run(target.restorer().restore("a"))).rejects.toThrow(/does not match its manifest/);
      expect(target.meta.restoreStatus()).toMatchObject({ state: "restoring" });
      await expect(target.run(new SqlEngine(target.newWorker()).run("SELECT 1 FROM t"))).rejects.toMatchObject({ code: "DINF_RESTORING" });
    } finally {
      target.close();
      source.close();
    }
  });

  it("空のデータベースのバックアップも戻せる", async () => {
    const source = cluster({ regions: 2 });
    await source.run(source.backup().backup("empty"));
    const target = await emptyCluster(source);
    try {
      expect(await target.run(target.restorer().restore("empty"))).toMatchObject({ rows: 0, regions: 1 });
      const sql = new SqlEngine(target.newWorker());
      await sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      await sql.run("INSERT INTO t VALUES (1)");
      expect((await sql.run("SELECT count(*) FROM t")).rows).toEqual([[{ tag: "int", value: 1n }]]);
    } finally {
      target.close();
      source.close();
    }
  });
});

describe("部品の欠けた目録", () => {
  it("部品を欠く・重ねる・入れ替える・合計とずれるどの目録も、何も公開せずに断る。元の目録なら、同じ場所へそのまま戻せる", async () => {
    const source = cluster({ regions: 4 });
    const engine = new SqlEngine(source.client);
    try {
      await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
      await engine.run(`INSERT INTO t VALUES ${Array.from({ length: 12 }, (_, i) => `(${i + 1}, 'v${i}')`).join(", ")}`);
      await source.run(source.backup({ partBytes: 60 }).backup("b"));
      const stored = source.backups.objects.get(manifestKey("b"))!;
      const whole = JSON.parse(new TextDecoder().decode(stored)) as BackupManifest;
      const { parts } = whole;
      expect(parts.length).toBeGreaterThan(6);
      const at = (i: number, change: (p: BackupPart) => BackupPart[]) => ({ ...whole, parts: parts.flatMap((p, k) => (k === i ? change(p) : [p])) });
      const broken: [string, BackupManifest][] = [
        ...parts.flatMap((_, i): [string, BackupManifest][] => [
          [`部品 ${i} が無い`, at(i, () => [])],
          [`部品 ${i} が 2 つある`, at(i, (p) => [p, p])],
          [`部品 ${i} の区間が空`, at(i, (p) => [{ ...p, end: p.start }])],
          [`部品 ${i} の行が 1 つ少ない`, at(i, (p) => [{ ...p, rows: p.rows - 1 }])],
          [`部品 ${i} の区間が 16 進でない`, at(i, (p) => [{ ...p, start: "zz" }])],
        ]),
        ["逆順", { ...whole, parts: [...parts].reverse() }],
        ["部品が 1 つも無い", { ...whole, parts: [] }],
        ["部品の並びが無い", { ...whole, parts: undefined as unknown as BackupPart[] }],
        ["行の合計が違う", { ...whole, rows: whole.rows + 1 }],
        ["バイトの合計が違う", { ...whole, bytes: whole.bytes + 1 }],
      ];
      const target = await emptyCluster(source);
      try {
        for (const [what, manifest] of broken) {
          source.backups.objects.set(manifestKey("b"), encodeManifest(manifest));
          await expect(target.run(target.restorer().restore("b")), what).rejects.toMatchObject({ code: "SQLITE_CORRUPT" });
        }
        source.backups.objects.set(manifestKey("b"), stored);
        await target.run(target.restorer().restore("b"));
        expect((await new SqlEngine(target.newWorker()).run("SELECT count(*), sum(id) FROM t")).rows).toEqual([[{ tag: "int", value: 12n }, { tag: "int", value: 78n }]]);
      } finally {
        target.close();
      }
    } finally {
      source.close();
    }
  });
});
