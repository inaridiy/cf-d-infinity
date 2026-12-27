# cf-d-infinity

**D∞: an unofficial, experimental, SQLite-compatible database for Cloudflare Workers, with serializable transactions
across many Durable Objects.**

Rows live in Durable Objects called Regions, each a contiguous range of keys held in that object's SQLite. Write-ahead
logs and snapshots go to R2. Your Worker runs the SQL and offers a D1-compatible API, a Service Binding entrypoint
and a Hrana endpoint for `@libsql/client`. Not affiliated with Cloudflare.

> **Experimental, and not on npm yet.** Storage formats, protocol and API will change. Do not put data in it that you
> cannot afford to lose. Read the [limitations](https://github.com/inaridiy/cf-d-infinity#limitations) first.

## Install

Not published yet. After the first release, run this in a Workers project (the directory with `wrangler.jsonc`):

```sh
# after the first npm release:
# npx create-cf-d-infinity@alpha init
# npm install
```

`init` adds to `wrangler.jsonc`:

- six Durable Object bindings and their SQLite migration;
- the R2 bucket binding `DINF_R2`;
- a Service Binding `DINF_DB` to this Worker's `DinfDatabase` entrypoint.

It also writes `src/dinf.ts` and re-exports the classes from your main module. No Cron Trigger is needed. See
[create-cf-d-infinity](../create-cf-d-infinity/README.md).

## Use

```ts
import { connectLocal, connectMpp, handleDinfRequest, type DinfMppEnv } from "cf-d-infinity/cloudflare";
export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "cf-d-infinity/cloudflare";

export default {
  async fetch(request: Request, env: DinfMppEnv): Promise<Response> {
    if (new URL(request.url).pathname.startsWith("/v3")) return handleDinfRequest(request, env); // @libsql/client

    const db = connectLocal(env); // D1-compatible: prepare, bind, first, all, run, raw, batch, exec, withSession
    await db.transaction(async (tx) => {
      await tx.prepare("UPDATE accounts SET balance = balance - ? WHERE id = ?").bind(30, 1).run();
      await tx.prepare("UPDATE accounts SET balance = balance + ? WHERE id = ?").bind(30, 2).run();
    });
    const { results } = await db.prepare("SELECT id, balance FROM accounts ORDER BY id").all();
    return Response.json(results);
  },
};
```

- **Transactions.** They are serializable across Regions. D∞ retries a conflict in a single statement or a
  `batch()` by itself. A conflict in an interactive transaction fails with `SQLITE_BUSY`; retry the transaction.
  Plain `BEGIN … COMMIT` statements work too, through `prepare(…).run()`: the database object keeps one connection
  open until the transaction ends. They also work over `@libsql/client`.
- **From another Worker.** Bind `DINF_DB` to the database Worker's `DinfDatabase` entrypoint and call
  `connect(env.DINF_DB)` from `cf-d-infinity/client`.
- **Drizzle.** `drizzle(connectLocal(env))` and `drizzle(connect(env.DINF_DB))` use `drizzle-orm/d1`. Over HTTP use
  `drizzle-orm/libsql`; its `migrate()` runs against the Hrana endpoint. Foreign keys (`.references()`) are
  recorded but not enforced, and `onDelete: "cascade"` deletes nothing: delete the children yourself.
  Relational queries (`with:`) take one or two round trips per parent row; for more than a few parents use a join or two
  queries ([why](https://github.com/inaridiy/cf-d-infinity/blob/main/docs/overview.md#subqueries-that-read-once-per-outer-row)).
- **Row order.** Always write `ORDER BY` when order matters. Without it, rows do not come back in rowid order.
- **Analytical queries.** `connectMpp(env).run(sql)` runs one `SELECT` over a consistent R2 snapshot on executor Durable
  Objects. It returns `{ columns, rows, queryId, snapshotTs }`, with each cell a tagged value such as
  `{ tag: "int", value: 42n }`.
- **Integers.** Results hold INTEGERs as JavaScript numbers and fail on one beyond ±(2^53 − 1). Pass
  `{ intMode: "bigint" }` or `"string"` to `connectLocal` or `connect` to get exact values.

## Command line

With `wrangler dev` running in the project directory:

```sh
npx cf-d-infinity sql "SELECT id, balance FROM accounts ORDER BY id"
npx cf-d-infinity sql --file schema.sql
npx cf-d-infinity sql "SELECT * FROM accounts WHERE id = ?" --param 1 --json
npx cf-d-infinity tables
npx cf-d-infinity schema accounts
npx cf-d-infinity backup before-migration
npx cf-d-infinity backups
```

`delete-backup ID` deletes a backup and `restore ID` loads one into a deployment that has never been used.
`dump [ID] --output file.sql` writes a backup as SQL text that `sqlite3` runs as it is, and `load file.sql` runs such a
file, or the output of `sqlite3 .dump`, against an empty database.

The command finds the dev server through wrangler's dev registry and calls the Worker's `DinfDatabase` entrypoint; no
HTTP endpoint or token is involved. `--local` (the default) connects to the already-running local dev server
(`wrangler dev` or `cf dev`) via a throwaway console Worker and the dev registry's Service Binding. `--remote` reaches
the deployed Worker through a Wrangler remote Service Binding (`remote: true`): it needs `wrangler login`, and the SQL
runs on production data.

## Entry points

| Import | Contents |
|---|---|
| `cf-d-infinity/cloudflare` | The Durable Object classes `DinfRegion`, `DinfTx`, `DinfMeta`, `DinfSession`, `DinfQuery`, `DinfMppExecutor`; the Service Binding entrypoint `DinfDatabase` (`execute`, `batch`, `openSession`, `tables`, `regions`, `splitRegion`, `backup`, `backups`, `deleteBackup`, `restore`); `connectLocal(env)`, `connectMpp(env)`, `handleDinfRequest(request, env)` |
| `cf-d-infinity/client` | `connect(binding)`, the D1-compatible client for a database in another Worker. About 14 KB, with no SQL engine in it |

`lib/cloudflare.js` imports only `cloudflare:workers`. It bundles no WebAssembly and no SQLite: the SQL engine is
plain TypeScript, and the only SQLite involved is the Durable Objects' own storage.

## Configuration

Everything lives in `wrangler.jsonc`.

| Name | Kind | Meaning |
|---|---|---|
| `DINF_REGION`, `DINF_TX`, `DINF_META`, `DINF_SESSION`, `DINF_QUERY`, `DINF_MPP_EXECUTOR` | Durable Object bindings | Required. Classes `DinfRegion`, `DinfTx`, `DinfMeta`, `DinfSession`, `DinfQuery`, `DinfMppExecutor`, all SQLite-backed |
| `DINF_R2` | R2 bucket binding | Required. Region WAL and snapshots, and the data of distributed queries |
| `DINF_DB` | Service Binding to `DinfDatabase` | What your code passes to `connect()`. The name is yours to choose (`init --binding`) |
| `DINF_AUTH_TOKEN` | secret | Bearer token required by `handleDinfRequest` for the Hrana HTTP endpoint (fail-closed: missing or empty token returns `401`). The Service Binding needs no token |
| `DINF_INITIAL_ROUTES` | var, optional | Pre-split key ranges, parsed only once on first initialization when the catalog is empty (default: one Region `r0` covering `00`–`ff`). Format: JSON array `[{"regionId":"r0","start":"00","end":"80"},{"regionId":"r1","start":"80","end":"ff"}]` where `regionId` matches `[A-Za-z0-9_-]+` and `start`/`end` are even-length hex bytes covering `00` to `ff` without gaps. The borders are keys of the internal layout, so normally leave this unset and let automatic Split place them |
| `DINF_CATALOG_LEASE_MS` | var, optional | How long a Worker reuses its catalog snapshot (default 2000) |
| `DINF_SPLIT_THRESHOLD_BYTES` | var, optional | A Region splits by itself when its storage reaches this many bytes and its live rows are at least half of it plus 16 MiB (default 268435456, 256 MiB; from 1048576 to 2147483648; `0` turns automatic splitting off). An invalid value stops the Durable Objects from starting |
| `DINF_ERASE_RETENTION_MS` | var, optional | How long overwritten and deleted versions are kept before they are physically erased from Durable Object storage and R2 (default and minimum 120000) |
| `DINF_LOCATION_HINT` | var, optional | Durable Object [location hint](https://developers.cloudflare.com/durable-objects/reference/data-location/) used when an object is first created: `wnam`, `enam`, `sam`, `weur`, `eeur`, `apac`, `apac-ne`, `apac-se`, `oc`, `afr` or `me`. It does not move existing objects. Set it before the first deploy, near your users |
| `DINF_DO_NAME_PREFIX` | var, optional | Prefix for Durable Object names and R2 keys (`[A-Za-z0-9_-]+:`, for example `apac1:`; the colon is required). Changing it starts an empty database beside the old one, whose data stays where it is |

## License

MIT. No runtime dependencies, and nothing third-party is bundled.

The design, the refused SQL, the resource limits and how everything is checked are in the
[repository](https://github.com/inaridiy/cf-d-infinity), starting with `docs/overview.md`.
