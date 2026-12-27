# D∞ (cf-d-infinity)

[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Cloudflare Workers](https://img.shields.io/badge/Cloudflare-Workers-F38020?logo=cloudflare&logoColor=white)](https://workers.cloudflare.com/)

**An unofficial, experimental, SQLite-compatible database with serializable transactions across Durable Objects,
running entirely on Workers, Durable Objects and R2 in your own Cloudflare account.**

Read the name as "D-infinity": the D1 API your Worker already speaks, without the single-database ceiling. There is no
server to run. The SQL layer is your Worker; the data lives in Durable Objects and R2.

> **Status: experimental.** Not published to npm yet. Storage formats, protocol and API will change. Do not put data
> in it that you cannot afford to lose, and read [Limitations](#limitations) first.

## The idea

D∞ v2 has the shape of TiDB, built from Cloudflare primitives:

- **Key-value layer.** The key space is split into **Regions**, contiguous key ranges. Each Region is a Durable Object
  that keeps multi-version rows in its own SQLite.
- **Transactions.** A transaction on one Region commits in one round trip. A transaction across Regions commits with
  two-phase commit, coordinated by one of 64 fixed transaction Durable Objects. There is no central timestamp oracle:
  each Region runs a hybrid logical clock.
- **R2.** Every Region streams its write-ahead log to R2 and periodically writes a snapshot (`.sst`) there. Region
  splits hydrate the new Regions from R2, and analytical queries run over a consistent R2 snapshot (an MPP path with
  its own executor Durable Objects) instead of loading the live Regions.
- **SQL layer.** The Worker parses, plans and executes SQL in TypeScript, and pushes filters, partial aggregates and
  top-N into the Regions.

One rule shapes the SQL surface: **where a row lives never changes what a statement does.** A statement either behaves
the same on one Region or on many, or it is refused with an `unsupported:` error every time, decided by its text and
the schema. The only exception is a documented resource limit.

The protocols are specified in seventeen Quint models and checked exhaustively with TLC. For 106 of the 145 bugs seeded into
the models, a fault switch puts the same bug into the code, and a deterministic simulator test replays the model's
counterexample against it. The other 39 orderings are exercised on the fixed code only. [docs/overview.md](docs/overview.md) explains the design;
[docs/model-coverage.md](docs/model-coverage.md) maps every model counterexample to its test.

## What works

- **Interactive, serializable transactions across Regions.** `BEGIN … COMMIT`, `ROLLBACK`, savepoints, read-your-writes.
  There are no deadlocks. D∞ itself retries a conflict in an autocommit statement, a D1 or libSQL `batch`, and any other
  transaction that arrives in one request. An interactive transaction gets `SQLITE_BUSY`, and the application retries it.
- **`UNIQUE` and secondary indexes that hold across Regions**, written in the same commit as the row.
- **The SQL that applications send.** `CHECK`, generated columns, `STRICT`, indexes on expressions, partial indexes,
  views, `BEFORE` and `AFTER` triggers, upserts, `UPDATE … FROM`, recursive CTEs, window functions, row values, `RIGHT` and
  `FULL` joins, the JSON and date functions, `sqlite_master` and the common `PRAGMA`s. The reference is SQLite 3.51,
  down to the error messages.
- **Full-text search**: FTS5 tables with every built-in tokenizer, external-content and contentless tables, `bm25()` and
  `rank`. The index changes in the same commit as the row ([details](docs/overview.md#full-text-search-fts5)).
- **Online schema changes.** `CREATE INDEX` and `DROP INDEX` (including `UNIQUE`) run without stopping writes.
  `CREATE TABLE` (also `… AS SELECT`), `DROP TABLE`, `CREATE VIEW`, `DROP VIEW` and `ALTER TABLE` (`ADD`, `RENAME` and `DROP COLUMN`, `RENAME TO`)
  are published atomically and never rewrite rows.
- **DDL inside transactions**, including Drizzle's table-rebuild migration (`CREATE`, `INSERT … SELECT`, `DROP`,
  `RENAME` in one transaction).
- **Clients**:
  - a D1-compatible API (`prepare`, `bind`, `first`, `all`, `run`, `raw`, `batch`, `exec`, `withSession`, plus
    `transaction`), in the same Worker or through a Service Binding;
  - `drizzle-orm/d1` on top of it;
  - `@libsql/client` over HTTP (Hrana v2 and v3, behind a bearer token).
- **Analytical queries** over a consistent R2 snapshot: `connectMpp(env).run(sql)` runs one `SELECT` on
  executor Durable Objects. Like any statement, it can fail with the evaluation error the ordinary path would give,
  or on a documented limit such as a 24 MiB result. It can also fail with a retryable conflict when its snapshot
  expires faster than it can be read.
- **A command line**: `cf-d-infinity sql`, `tables` and `schema`, backups, and `dump` and `load` (a copy of the database as
  SQL text that `sqlite3` reads), against a local dev server or a deployed Worker.

## Try it locally

No Cloudflare account is needed: `wrangler dev` runs real workerd with local Durable Objects and a local R2 bucket.

```sh
git clone https://github.com/inaridiy/cf-d-infinity.git
cd cf-d-infinity/packages/cf-d-infinity
npm install
npx wrangler dev --var DINF_AUTH_TOKEN:dev-only-token
```

In a second terminal, in the same directory:

```sh
node bin/cli.js sql "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)"
node bin/cli.js sql "INSERT INTO notes (body) VALUES ('hello'), ('world')"
node bin/cli.js sql "SELECT * FROM notes"
node bin/cli.js tables
node bin/cli.js schema notes
```

The CLI finds the dev server through wrangler's dev registry and talks to the `DinfDatabase` entrypoint over a
Service Binding. Over HTTP, `@libsql/client` works as with any libSQL server:

```js
import { createClient } from "@libsql/client";

const db = createClient({ url: "http://localhost:8787", authToken: "dev-only-token", intMode: "bigint" });
const tx = await db.transaction("write");
await tx.execute({ sql: "INSERT INTO notes (body) VALUES (?)", args: ["from libsql"] });
await tx.commit();
console.log((await db.execute("SELECT id, body FROM notes")).rows);
```

## Add it to a Worker

`create-cf-d-infinity` sets up an existing Workers project or a new database Worker. After the first npm release this
will be `npx create-cf-d-infinity@alpha init`; [its README](packages/create-cf-d-infinity/README.md) lists every change it
makes. It adds to `wrangler.jsonc`:

- the six Durable Object bindings `DINF_REGION`, `DINF_TX`, `DINF_META`, `DINF_SESSION`, `DINF_QUERY` and
  `DINF_MPP_EXECUTOR`, with their SQLite migration;
- the R2 bucket binding `DINF_R2`;
- a Service Binding `DINF_DB` to the Worker's `DinfDatabase` entrypoint.

There is no Cron Trigger: maintenance runs on each Durable Object's alarm. Create the bucket before the first deploy
(`npx wrangler r2 bucket create <name>-dinf`). Then:

```ts
import { connectLocal, connectMpp, handleDinfRequest, type DinfMppEnv } from "cf-d-infinity/cloudflare";
export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "cf-d-infinity/cloudflare";

export default {
  async fetch(request: Request, env: DinfMppEnv): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/v2") || url.pathname.startsWith("/v3")) return handleDinfRequest(request, env); // Hrana

    const db = connectLocal(env); // D1-compatible
    await db.transaction(async (tx) => {
      await tx.prepare("UPDATE accounts SET balance = balance - ? WHERE id = ?").bind(30, 1).run();
      await tx.prepare("UPDATE accounts SET balance = balance + ? WHERE id = ?").bind(30, 2).run();
    });
    const report = await connectMpp(env).run("SELECT count(*), sum(balance) FROM accounts"); // over R2
    return Response.json({ columns: report.columns, rows: report.rows.length });
  },
};
```

- **Another Worker** binds to the database Worker with a Service Binding and calls `connect(env.DINF_DB)` from
  `cf-d-infinity/client`. That client is a 14 KB module with no SQL engine in it.
- **`connectMpp(env).run(sql)`** returns `{ columns, rows, queryId, snapshotTs }`. Its cells are tagged values
  (`{ tag: "int", value: 42n }`).
- **Authentication.** `handleDinfRequest` is fail-closed: it rejects Hrana HTTP requests with `401` unless a
  non-empty `DINF_AUTH_TOKEN` secret is set (`npx wrangler secret put DINF_AUTH_TOKEN`). Pass
  `{ allowUnauthenticated: true }` only when explicitly exposing a private/local endpoint without a token.
  `wrangler.jsonc` sets `"workers_dev": false` by default.

## Command line

```
cf-d-infinity sql [SQL] [--file FILE] [--param VALUE]... [--json]
cf-d-infinity tables
cf-d-infinity schema [TABLE]
cf-d-infinity backup [ID]
cf-d-infinity backups
cf-d-infinity delete-backup ID
cf-d-infinity restore ID [--regions N]
cf-d-infinity dump [ID] [--output FILE] [--exact-reals]
cf-d-infinity load [FILE] [--force]
```

It reads the Worker's name from `wrangler.jsonc` in the current directory. Pass `--worker NAME` to name another.
By default (`--local`), it connects to the already-running local dev server (`wrangler dev` or `cf dev`) via a throwaway
console Worker and the dev registry's Service Binding. Pass `--remote` to connect to the deployed Worker through a
Wrangler remote Service Binding (`remote: true`, requiring `wrangler login`). SQL comes from the argument, `--file` or
standard input, and may hold several statements. `--param` binds `?` in order, as 64-bit integers, reals, `NULL` or
text. A transaction left open at the end of `sql` is rolled back and exits with 1. An error prints
`cf-d-infinity: <message> (<code>)` and exits with 1. The four backup commands are described in
[Backup and restore](docs/overview.md#backup-and-restore). `dump` writes a backup as SQL text that `sqlite3` runs as it is, and
`load` runs such a file (or a `sqlite3 .dump`) against an empty database: [Dump and load](docs/overview.md#dump-and-load).
`node bin/cli.js --help` lists every option.

## Limitations

- **Splits are by size only.** A Region splits by itself when its storage passes `DINF_SPLIT_THRESHOLD_BYTES` (default
  256 MiB) and at least half of that is live rows; `DinfDatabase.splitRegion(regionId, splitKeyHex?)` asks for one
  split, and `DinfDatabase.regions()` shows sizes and the state of each Region's split. There is no splitting by load,
  and Regions are never merged. One split moves at most about 2 GiB of live rows. When one of a table's
  slots fills a Region, the Region is split inside the slot: scans still run in the Regions, but a read by a declared
  key can take a second round trip ([docs/overview.md](docs/overview.md#who-starts-a-split)).
- **SQL that is refused**, always and with an `unsupported:` error:
  - `INSTEAD OF` triggers, `TEMP` tables, views and triggers, `ATTACH`, and virtual tables other than `fts5`;
  - the FTS5 options `prefix`, `columnsize` and `detail`, and the functions `snippet()` and `highlight()`;
  - `OR FAIL` and `OR ROLLBACK`, and the `sqlite_sequence` table (`AUTOINCREMENT` itself works);
  - `PRAGMA`s whose silent acceptance would mislead, such as `integrity_check` ([the table](docs/overview.md#schema-introspection-and-pragma)).

  [The full list](docs/overview.md#what-is-refused).
- **Foreign keys are recorded, not enforced.** `REFERENCES` (Drizzle's `.references()`) is accepted, but nothing checks that
  the parent exists, and **`ON DELETE CASCADE` deletes nothing**. D1 enforces foreign keys by default: when you move from
  D1, delete the children yourself in the same `batch()`. `PRAGMA foreign_key_check` lists rows without a parent.
- **Row order.** Without `ORDER BY`, rows come back in no useful order, even from a small table on one Region: rows are
  spread by a hash of the primary key so that sequential keys do not pile up at one end of the key space. SQLite makes
  no promise here either, but in practice returns rowid order, and code sometimes relies on it. Write the `ORDER BY`. This
  includes `LIMIT 1` (Drizzle's `findFirst()` returns some matching row, not the oldest), the lists that
  `json_group_array` and `group_concat` build, and so the related rows that Drizzle's `with:` returns: give the relation
  an `orderBy`.
- **Some statements read the whole table although SQLite would use an index.** The common one is `WHERE status = ? ORDER BY a
  LIMIT 20` when no index starts with both columns. The answer is right and only the result crosses the network, but the
  cost grows with the table.
  [Which shapes, and how to write them](docs/overview.md#statements-that-read-the-whole-table).
- **Some correlated subqueries read once per outer row**, one row after another, so the time grows with the number of outer
  rows. Drizzle's `with:` is one of them: 40 parents take 41 or 81 round trips. A join, or two queries, take two or three.
  See [the shapes and what to write instead](docs/overview.md#subqueries-that-read-once-per-outer-row).
- **`DROP COLUMN` hides the values, it does not erase them.** They stay in storage until each row is next updated or
  deleted. To erase them, run `UPDATE t SET a = a` over the table as well.
- **Resource limits.** One commit's writes to one Region may be up to 16 MiB (multi-part WAL), a single TEXT/BLOB
  column up to 12 MiB (co-located TOAST), and an index key up to 64 KiB. One row-holding operator (hash aggregate,
  top-N, window, `RETURNING`) may use 32 MiB. A distributed query result may be 24 MiB.
  [All limits](docs/overview.md#resource-limits).
- **Rowids are unique, not contiguous.** Each Worker isolate reserves a block of 1,024 automatic rowids at a time, so
  rows inserted through different isolates can get rowids far apart. A number is never given out twice: a failed or
  rolled-back `INSERT` consumes one, and deleting the last row does not free its number. On a rowid
  table with a declared primary key (`id TEXT PRIMARY KEY`, a composite key) an automatic rowid is not
  `max(rowid) + 1` either: it is `counter × 64 + slot`, so consecutive inserts are at least 64 apart. Such rowids still
  grow in insertion order, so using one as a cursor works, but the values, and `last_insert_rowid()`, differ from
  SQLite's, and arithmetic on them (`rowid % 60`) gives different results.
  [Why](docs/overview.md#data-layout).
- **Known differences from SQLite** are kept as failing reproductions in
  [`test/open/`](packages/cf-d-infinity/test/open); see [docs/overview.md](docs/overview.md#known-differences-from-sqlite).
- **Backups are whole-database snapshots, restored into a new deployment.** `backup()` stores the database as of one
  timestamp in R2; `restore()` loads it into a deployment that has never been used (a new `DINF_DO_NAME_PREFIX`).
  There are no incremental backups and no restore to an arbitrary point in time, and a backup runs inside the call that
  starts it. A deleted row stays in older backups until they are deleted.
  [How it works, how to go back, costs](docs/overview.md#backup-and-restore).

## Develop

```sh
cd packages/cf-d-infinity
npm install
npm run typecheck
npx vitest run --maxWorkers=4   # simulator and workerd tests, no Cloudflare account
npm run build                   # lib/cloudflare.js and lib/client.js: no WASM, no bundled dependencies
```

From the repository root:

- `scripts/check.sh` runs every check before a change goes to `main`: typecheck, build, tests, the full
  sqllogictest set, and package checks for both packages.
- `scripts/check.sh --quick` runs only the typecheck, the build and the tests.
- `scripts/check.sh --models` adds the 273 formal-model checks in `specs/`, which need Java and Quint.

`scripts/nightly.sh` sweeps more seeds through the randomized tests. Checks run on the developer's machine; GitHub
Actions runs only when started by hand.

Layout:

- `packages/cf-d-infinity/`: the library and its tests.
- `packages/create-cf-d-infinity/`: the setup CLI.
- `specs/`: the Quint models.
- `docs/`: the design overview and the model coverage table.

[AGENTS.md](AGENTS.md) holds the rules for changes; [DEVELOPMENT.md](packages/cf-d-infinity/DEVELOPMENT.md) holds the
development notes (Japanese; parts still describe v1).

## Documentation

| Topic | Document |
|---|---|
| Architecture, transactions, refusals, limits, verification | [docs/overview.md](docs/overview.md) |
| Every model counterexample, its fault switch and its replay test | [docs/model-coverage.md](docs/model-coverage.md) |
| The formal models, their scope and the conditions they put on the code (Japanese) | [specs/README.md](specs/README.md) |

## Contributing, disclaimer and license

Bug reports are welcome. Please open an issue before a large change; [CONTRIBUTING](CONTRIBUTING.md) describes what
changes need. [SECURITY](SECURITY.md) is for vulnerability reports.

Not affiliated with, endorsed by or supported by Cloudflare or any other vendor named here. "D∞" and `cf-d-infinity`
are this project's own names, not a Cloudflare product; "Cloudflare", "D1" and the other names are trademarks of their
owners, used only to describe compatibility.

MIT, see [LICENSE](LICENSE). The package has no runtime dependencies and bundles no third-party code; the SQL parser
and engine are D∞'s own.
