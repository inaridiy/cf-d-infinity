# create-cf-d-infinity

Sets up [cf-d-infinity](https://github.com/inaridiy/cf-d-infinity) (D∞), an unofficial, experimental sharded SQLite
database for Cloudflare Workers. Not affiliated with Cloudflare.

> **Not on npm yet.** Neither this package nor `cf-d-infinity` is published. The command below works after the first release, which will be announced in the [repository](https://github.com/inaridiy/cf-d-infinity).

```sh
# after the first npm release:
# npx create-cf-d-infinity@alpha init
```

## In a Workers project

Run it in the directory that holds `wrangler.jsonc` (or `wrangler.json`). It adds the database to that Worker:

| File | Change |
|---|---|
| `wrangler.jsonc` | Comments kept. Adds the six Durable Object bindings `DINF_REGION`, `DINF_TX`, `DINF_META`, `DINF_SESSION`, `DINF_QUERY` and `DINF_MPP_EXECUTOR`, the migration `cf-d-infinity-v1` for their SQLite-backed classes, the R2 bucket binding `DINF_R2`, and a Service Binding `DINF_DB` to this Worker's `DinfDatabase` entrypoint. No variable and no Cron Trigger: maintenance runs on each Durable Object's alarm |
| `src/dinf.ts` | New. Re-exports the classes, `connectLocal`, `connectMpp`, `handleDinfRequest` and `connect`. Placed next to your `main` module |
| your `main` module | One line appended that re-exports the Durable Object classes and `DinfDatabase`; wrangler refers to them by name |
| `package.json` | Adds the `cf-d-infinity` dependency |

The R2 bucket is named after the Worker (`<name>-dinf`) unless you pass `--bucket`, and an existing `DINF_R2` binding is
kept as it is. `wrangler dev` keeps a local bucket; create the real one before the first deploy:

```sh
npx wrangler r2 bucket create <name>-dinf
```

Then use the database from the same Worker with `connectLocal(env)` (a D1-compatible `D1Database`; `connectMpp(env)`
runs a `SELECT` as a distributed query over R2 snapshots), or through the Service Binding with
`connect(env.DINF_DB)` from `cf-d-infinity/client`. To serve `@libsql/client` over HTTP (Hrana), pass requests to
`handleDinfRequest(request, env)` from your fetch handler.

Cloudflare has two ways to declare Durable Object classes in a wrangler configuration, the `migrations` array and
the `exports` map, and rejects a Worker whose configuration has both a migration and a Durable Object entry in
`exports` ([Durable Object class exports](https://developers.cloudflare.com/durable-objects/reference/durable-objects-migrations/)).
`init` follows the configuration it finds:

- When `exports` already has a Durable Object entry, at the top level or in an environment, `init` adds no migration.
  It adds `{ "type": "durable-object", "storage": "sqlite" }` for each of the six classes to the top-level `exports`.
- Otherwise it adds the migration. Workflow entries in `exports` do not count; they may stand next to `migrations`.

## In a cf project

When the directory has a `cloudflare.config.ts` (a project for the `cf` CLI), `init` does not edit it: the file is a
TypeScript program. It writes `src/dinf.ts`, appends the re-export line to the entrypoint, adds the dependency, and
prints the `exports` and `env` entries to add to the `worker` in `cloudflare.config.ts`. Bind the R2 bucket as
`DINF_R2` with the R2 binding of `cf/config`; `init` names the binding and the bucket but does not print that call.

## In an empty directory

Without a wrangler config, `init` creates a database-only Worker (`package.json`, `wrangler.jsonc`, `src/index.ts`,
`.dev.vars`, `.gitignore`). Its default export serves Hrana for `@libsql/client`, behind the bearer token
`DINF_AUTH_TOKEN` (`.dev.vars` sets a local one; in production `npx wrangler secret put DINF_AUTH_TOKEN`).
`workers_dev` is off, so only Workers bound to it reach it until you turn it on. Application Workers bind to it with:

```jsonc
"services": [{ "binding": "DINF_DB", "service": "<its name>", "entrypoint": "DinfDatabase" }]
```

## Guarantees

- The whole plan is computed before anything is written. If any step conflicts with what is already there (a binding
  name in use, a class bound under another name, a partial migration, `migrations` next to Durable Object entries in
  `exports`, an `exports` entry under one of the class names that is not a live SQLite-backed class), nothing is
  written and the exit code is 1.
- A second run changes nothing and reports what it kept.
- `wrangler.toml` is not edited; convert to `wrangler.jsonc` first.
- The bindings and classes are those of `cf-d-infinity`'s own `wrangler.jsonc`; the tests compare the two.

## Options

| Option | Meaning |
|---|---|
| `--binding <NAME>` | Name of the Service Binding (default `DINF_DB`) |
| `--bucket <NAME>` | R2 bucket for `DINF_R2` (default: the Worker's name followed by `-dinf`) |
| `--name <NAME>` | Worker name for a new database Worker (default: the directory name) |
| `--dry-run` | Print the plan and write nothing |

MIT licensed.
