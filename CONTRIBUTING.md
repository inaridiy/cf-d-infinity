# Contributing

Thank you for looking. D∞ is an experimental research prototype with one maintainer, so please read this first.

## Before you write code

- **Bug reports are the most useful contribution.** A failing SQL statement, a history that is not serializable, a
  statement that gives a different answer from SQLite: open an issue with the statements and the schema.
- **Talk before a large change.** The protocol and the storage layout are still moving. Open an issue describing
  what you want to change and why, and wait for an answer before investing time.
- **Out of scope for now:** merging Regions, and a Postgres or MySQL dialect.

## Setup

```sh
git clone https://github.com/inaridiy/cf-d-infinity.git
cd cf-d-infinity/packages/cf-d-infinity
npm install
npm test          # about 100 s on 16 cores; no Cloudflare account needed
```

Use Node.js 24. The setup CLI lives in `packages/create-cf-d-infinity` (`npm install && npm test` there).
The Quint models need Java 17 or later: `cd specs && npm ci && ./check.sh`.

## What a change needs

| You changed | Run | Also expected |
|---|---|---|
| Anything in `packages/cf-d-infinity` | `npm run check` (types and all tests) | A test that fails without the change |
| Transactions, Regions, splits or online DDL (`src/txn`, `src/region`, `src/storage`, `src/split`, `src/meta`) | The above, plus a sweep over new seeds: `node scripts/sweep.mjs test/elle-kv.test.ts 1 200` | For a new mechanism, a Quint model in `specs/`. For a bug, the seed or the interleaving that shows it |
| SQL planning or execution | The above, plus `test/slt/fetch.sh` once and `SLT_FULL=1 npx vitest run test/slt` | A test that compares with real SQLite, on one Region and on several |
| Anything a user's `wrangler.jsonc` or code refers to | `npm test` in `packages/create-cf-d-infinity` | README and both package READMEs updated in the same change |
| `specs/` | `./check.sh` | The "red" variant that reproduces the bug, alongside the fix |

`scripts/check.sh` in the repository root runs all of this. A statement must behave the same wherever its rows are; if it
cannot, it is refused by its shape, every time. [AGENTS.md](AGENTS.md) has the full rules.

Names that end up in a user's Worker (bindings, vars, classes) keep the `DINF_` / `Dinf` prefix. Durable Object class
names cannot be renamed without a migration on the user's side, so they are not changed.

## Style

Code comments and the design documents are mostly in Japanese; English is equally welcome. Comments say why, not
what. A test should be able to fail: when you add a check, confirm that it goes red when you break the thing it
guards.

## License

By contributing you agree that your contribution is licensed under the MIT License of this repository.
