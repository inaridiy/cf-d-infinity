# D∞ v2: design overview

D∞ (`cf-d-infinity`) is an experimental, SQLite-compatible database that runs entirely on Cloudflare Workers, Durable
Objects and R2 in your own account. This document describes version 2: how the data is laid out, how a statement and a
transaction run, what is refused and why, the resource limits, and how the design is checked.

Every number here is taken from the code at the time of writing. Where a value is a default that a deployment can
change, the configuration knob is named.

> **Status: experimental.** Not published to npm. Do not keep data in it that you cannot afford to lose.

## The idea in one paragraph

D∞ v2 is shaped like TiDB: a stateless SQL layer over a transactional, range-partitioned key-value store, with a
columnar-style analytical path beside it. The "TiKV" part is a set of Durable Objects (one per key range, called a
Region) that keep multi-version rows in their own SQLite. The "TiFlash" part is R2: every Region streams its write-ahead
log to R2 and periodically writes a full snapshot there, so analytical queries and Region splits read from R2 instead
of from the live Durable Objects. The SQL layer is your Worker. Unlike the systems it borrows from, there are no nodes
to run: Cloudflare runs the Durable Objects, and Durable Object storage provides replication.

One rule governs the SQL surface: **where a row lives never changes what a statement does.** A statement either runs
the same way on one Region or on many, or it is refused every time because of its shape or the schema. The only
exception is a documented resource limit.

## Components

| Component | Class (binding) | Instances | Holds |
|---|---|---|---|
| Region | `DinfRegion` (`DINF_REGION`) | one per key range | MVCC rows, write intents, WAL, Region clock |
| Transaction coordinator | `DinfTx` (`DINF_TX`) | 64 fixed stripes (`tx-stripe-0` … `tx-stripe-63`) | 2PC decisions, chosen by a hash of the transaction ID |
| Metadata | `DinfMeta` (`DINF_META`) | one | catalog and schema epochs, routes, splits, online DDL jobs |
| Hrana session | `DinfSession` (`DINF_SESSION`) | one per open Hrana stream | a SQL connection that stays open across HTTP requests |
| Distributed query | `DinfQuery` (`DINF_QUERY`) | one per analytical query | task attempts, the winning attempt of each task, the result |
| MPP executor | `DinfMppExecutor` (`DINF_MPP_EXECUTOR`) | 64 fixed stripes (`mpp-stripe-0..63`), round-robin across attempts | nothing durable; runs one task over an R2 snapshot and reuses warm route/catalog cache |
| Object store | R2 bucket (`DINF_R2`) | one | Region WAL segments, `.sst` snapshots, exchange data |
| SQL layer | `DinfDatabase` (Service Binding entrypoint) and `handleDinfRequest` | each Worker isolate | parser, binder, optimizer, executor, catalog cache |

The SQL layer is plain TypeScript: the parser, binder, optimizer and executor are D∞'s own code. The published
`lib/cloudflare.js` imports nothing but `cloudflare:workers`. It bundles no WebAssembly and no SQLite. The only SQLite
involved is the Durable Objects' own storage, used as a key-value store.

## Data layout

All data lives in one ordered key space, encoded so that byte order equals SQLite's value order (memcomparable;
`src/codec/key.ts`). Equal SQLite numbers encode to identical bytes, so `5` and `5.0` are the same key, as they are in
SQLite. There are three prefixes:

- `d | tableId | slot | kind | primary key`: rows. `slot` comes from a hash of the primary key's first column. It spreads
  sequential keys over the table's range, so that inserts do not all land on the last Region. Every table has 64 slots
  (`HASH_SLOTS`; the slot is one byte of the key). Inside one slot the rows
  are in primary-key order, so a range, the order, or the `max()` of the primary key is read by seeking in every slot and
  merging: about 64 rows plus the rows returned, whatever the size of the table. The number is a trade: such a read costs
  one seek per slot (measured at 16, 64 and 256 slots: 0.4–0.9 ms, 0.9–1.7 ms and 2.6–4.1 ms on the simulator, and as
  many spans in the read set), while more slots keep the borders of Regions on slot starts for longer (up to about 64 ×
  144–256 MiB per table with the default split threshold). A Region merges its own slots, and the
  Worker merges the Regions. A scan without `ORDER BY`
  returns rows in slot order, not in rowid order. The same holds for the rows that
  `group_concat` or `json_group_array` collects: give the aggregate an `ORDER BY`, or read from an ordered subquery. An index whose first column is the primary key's first
  column is local: its entries live in the same slot, next to the rows they index. A column value over 64 KiB is stored
  in chunks under the key of its row (`row key | 0x80 | value id | chunk number`), so the chunks follow their row
  directly in key order, and a Region that holds a row always holds its chunks.
- `g | tableId | indexId | index values | primary key`: entries of the other secondary indexes.
- `u | tableId | indexId | unique values`: entries of `UNIQUE` indexes. A key that contains a NULL also carries the
  primary key, so any number of NULLs can coexist, as in SQLite.

**A declared primary key on a rowid table** (`id TEXT PRIMARY KEY`, a composite `PRIMARY KEY (a, b)`, anything except
`INTEGER PRIMARY KEY` and `WITHOUT ROWID`) is the most common table in application schemas. As in SQLite, the row's key
is the hidden rowid and the declared key is a unique index. D∞ keeps that index next to the rows instead of in `u/`:

- The entry of the declared key is `d | tableId | slot | indexId | key values` (a NULL key also carries the rowid), in
  the slot given by the hash of the key's **first column**. Its value holds the key values and the rowid.
- The row is in the slot given by the low six bits of its rowid, and an automatically assigned rowid is
  `seq × 64 + slot of the key entry`. So the row and the entry of its key are in the same slot, and in the same Region
  unless a Region border falls between them inside that slot.
- Everything else that points to a row (secondary indexes, FTS5, the read set) still holds the rowid only.

What this buys: a statement that finds one row by its declared key reads the entry and the row in one round trip to one
Region (`batchGet` with `follow`: the Region that reads the entry also returns the row it points to; the transaction
keeps up to 2,048 such rows, 4 MiB, until the statement reads them), and an `INSERT`,
`UPDATE` or `DELETE` by key on a table without other indexes writes to one Region and commits in one phase. Measured in
`test/txn-round-trips.test.ts`: `SELECT … WHERE id = ?` 2 → 1 round trips, autocommit `INSERT` 4 → 2, `UPDATE … WHERE
id = ?` 5 → 2, a loop of 20 keyed updates in one transaction 42 → 21 with a one-phase `COMMIT`.

What it costs, and where it differs from SQLite:

- **Rowid values.** On such a table an automatically assigned rowid is `seq × 64 + slot`, not `max(rowid) + 1`. Rowids
  still grow in insertion order (`seq` is a counter), so `ORDER BY rowid` and the implicit order among equal sort keys
  are the same as in SQLite, but the numbers are not: `last_insert_rowid()`, `SELECT rowid`, and the rowid column of
  `PRAGMA foreign_key_check` return different values, and the largest usable rowid is reached 64 times sooner (after
  2^57 inserts). An explicit rowid is stored as given. Tables with `INTEGER PRIMARY KEY` and tables without a declared
  key count up by one, but no table goes back to a number it has given out, with or without `AUTOINCREMENT`. SQLite gives
  `max(rowid) + 1` of the rows that are there, so after the last row was deleted, or its `INSERT` failed or was rolled
  back, SQLite uses its number again and D∞ skips it. (`AUTOINCREMENT` in SQLite skips it only after the delete.)
  Taking the number back would need every `INSERT` to read the end of the table, and concurrent inserts would conflict.
  Each Worker isolate also reserves numbers in blocks of 1,024 (`test/rowid-numbers.test.ts`).
- **Placement is a hint, never an assumption.** A row whose rowid was given explicitly, or whose first key column was
  updated, has its key entry in another slot, and a border inside a slot can separate a row from its entry. Every
  reader handles that: the Region returns the row only if it holds it, and otherwise the Worker fetches the row from
  its Region (one more round trip, same answer). `test/declared-key-layout.test.ts` mixes such rows into every
  statement shape and compares with SQLite.
- **Order and ranges over the declared key** are read like the primary key of a `WITHOUT ROWID` table: the entries of
  one key value are in one slot, so a range or an order is one seek per slot, merged by the Region. With `LIMIT`, the
  first `n` entries are chosen from the entries alone and their rows are fetched afterwards (two round trips, about
  64 + `n` entries read per Region). This works when the conditions and the order are over the key columns (and the
  rowid).
- **A condition on another column** (`WHERE status = ? AND id > ? ORDER BY id LIMIT n`, the page that continues after a
  key) cannot be decided from the entries. The statement reads the entries in key order in batches: the Regions return
  the next entries, then read only the rows of those entries and apply the condition, and the Worker stops when `n`
  rows have matched. A batch is two round trips whatever its size, and rows that do not match never leave the Region.
  The first batch is 64 entries (four times `LIMIT + OFFSET`, if that is more). Later batches are sized from the share
  of rows that matched so far. When 4,096 entries would not be enough (eight times `LIMIT + OFFSET` if that is more, and
  never more than 32,768), the statement stops reading batches and reads the table once, with the condition and the top
  `n` inside the Regions; what the batches read is not used for the answer. So the rows read are a constant multiple of
  the rows SQLite examines before it stops, or one pass over the table plus a constant, and the round trips do not grow
  with the table. Measured on two Regions with `LIMIT 20`, the same for 2,000 and 8,000 rows: 3 round trips and about
  370 rows read when half the rows match, 5 and about 1,050 when one in ten does, 7 when one in a hundred does, and 6
  and one pass over the table when none does. Without a range on the key (`WHERE status = ? ORDER BY id LIMIT n`) the
  statement reads the table once from the start: without statistics it cannot know whether the batches would find `n`
  rows early, and one pass is two round trips. The plan is not used when the condition can fail on some row
  (`abs(x)`), holds a subquery or is not deterministic, or when the order does not single out one entry (a key that can
  be `NULL`, ordered with mixed directions): those statements read the matching rows and sort them. A transaction
  that has written key entries in the range reads the same way: the Regions leave the written entries and rows out, and
  the Worker adds its own (see [Transactions](#transactions)). An index on `(status, id)` still reads the least.
- A prefix on the first key column (`WHERE request_id = ?` on `PRIMARY KEY (request_id, n)`) is one slot, and its
  entries are in key order there. When the statement needs the rows, the Region that scans the entries returns the
  rows with them (`scan` with `follow`, the same rule as for a point read), so the statement takes one round trip
  instead of two.
- **Rows with the same first key column are all in one slot.** With `PRIMARY KEY (tenant_id, id)`, every row and
  every key entry of one tenant is in the slot of that `tenant_id`; the earlier layout spread the rows by a hash of the
  rowid. When that slot grows, Regions are split inside it, so its size is not limited, but appends for one tenant
  always go to the last Region of its slot: the write throughput of one tenant is that of one Region. A
  `WITHOUT ROWID` table has the same property, for the same reason. A table whose first key column takes few values
  (a tenant, a status, a date) concentrates its writes accordingly; put the column that varies first if that matters.
- **A scan of the whole table does not read the key entries.** The table's key range holds, slot by slot, the rows and
  then the entries of the indexes that live with the rows (declared keys and local indexes). A scan that wants rows
  tells the Region's cursor so (`CursorOptions.only`). While it has thrown away at most 64 entries it keeps reading
  pages straight through, which is cheapest for a small table; after that it reads only the rows' part of each slot,
  one SQLite statement per slot. A full scan reads the rows plus at most about 200 other keys (64 and one page of 128),
  whatever the size of the table (`test/table-scan-rows.test.ts`). The index backfill, `CREATE INDEX` inside a
  transaction and `ALTER TABLE … ADD COLUMN` checks read the table the same way. Not covered yet: a scan by the
  Worker itself (a statement that reads a whole table after the same transaction wrote to it) still reads the entries
  too, and so does a distributed (Tier 2) query, which reads whole R2 pages: twice the keys on a table with a declared
  key.
- **An explicit rowid of 2^63 − 1** makes every later automatic rowid on that table fail with `rowid overflow`
  (`SQLITE_FULL`). SQLite tries random unused rowids instead. This holds for every rowid table, with or without a
  declared key, and is older than this layout. It also holds for an automatic rowid that is given to a row of the same
  `INSERT` right after the explicit rowid 2^63 − 2, even if the statement is rolled back: a number is never given out twice.

Table and index IDs are immutable and never reused, so a table dropped and re-created under the same name never sees
the old rows.

A **Region** owns one contiguous key range. Inside it, `MvccStore` keeps the newest version of each key in `latest`,
older versions in `undo`, and every committed batch in a WAL ordered by a per-Region sequence number (`seq`). Old
versions are kept for at least 120 seconds (`OLTP_RETENTION_MS`). After that they are garbage-collected unless a
snapshot pin or an index backfill still needs them. A read below the collected horizon fails with `SnapshotTooOldError`
instead of returning a wrong answer.

The layout has a number (`STORAGE_LAYOUT`, now 2). The metadata object writes it when the database is created and
checks it every time it starts. A database written by a build with another layout, or by a build from before the number
existed, is refused with `StorageLayoutError` (`this database was written with storage layout 1; this version reads layout
2 only`) before anything is read: nothing is converted in place. Backups carry their own format number and are refused the
same way. To move data across a layout change, take a backup, write it as SQL with the old build's `cf-d-infinity dump`, and
`load` the file into a new prefix with the new build ([Dump and load](#dump-and-load)).

A fresh deployment starts with a single Region, `r0`, covering the whole key space (`00` to `ff`). `DINF_INITIAL_ROUTES`
can pre-split the key space on first initialization (parsed only when `DinfMeta`'s catalog is empty; a JSON array of
`{ regionId, start, end }` where `regionId` matches `[A-Za-z0-9_-]+` and `start`/`end` are even-length hex bytes
covering `00` to `ff` contiguously). The borders are keys of the internal layout, so this is for a known schema and a
known load; normally start with `r0` and let automatic Split place the borders. The rows of a table are spread over 64
slots (`HASH_SLOTS`), and the slot is one byte of the key after the table's number. A border inside a table at slot 64 or
above has no rows of that table to its right, so it is refused with a `RangeError` before anything is created.

## Time

Every Region issues hybrid logical clock timestamps: 8 bytes, big-endian, a 48-bit millisecond part and a 16-bit
logical counter (`src/hlc.ts`). A Region persists a ceiling 1 second ahead (`HLC_CEILING_STEP_MS`) so that it never
issues a timestamp twice after a restart. Reads use an uncertainty window of 2 seconds (`DEFAULT_MAX_CLOCK_OFFSET_MS`).
One second covers how far a restarted clock may run ahead of its own wall clock; the other second is the tolerated
skew between two Durable Objects' wall clocks. A value inside the window makes the reader refresh its read timestamp
instead of guessing. A remote timestamp more than 10 minutes ahead of the local clock is rejected
(`ClockSkewError`).

## Transactions

Transactions are serializable. When clock skew stays within the window above, they are also ordered consistently with
real time (`strictExternalOrder` in the Q2 model). The SQL surface supports `BEGIN` (`DEFERRED`, `IMMEDIATE`,
`EXCLUSIVE`), `COMMIT`, `ROLLBACK` and savepoints, across any number of Regions. As in SQLite,
a `SAVEPOINT` outside a transaction opens one, and releasing it commits.

- **Reads** see a snapshot at the transaction's read timestamp and take no locks. The Worker remembers every span it
  read, including empty ranges.
- **Writes** are buffered in the Worker until commit, and the transaction keeps its own writes visible to itself.
  A Region cannot see them. When a statement reads a range the transaction has written to, the Worker sends the Region
  the keys it has written (`excludeKeys`, only those inside that Region). The Region reads as if those rows and index
  entries did not exist, and still does the work: the condition, the aggregate, the top `n`, the stop at `LIMIT`. The
  Worker applies the same condition and expressions to the rows it wrote (deletes drop out) and adds them: as one more
  partial aggregate, as more candidates for the top `n`, or, when index entries are read in order, at their place in
  that order. Its own rows are evaluated last and only when asked for, so a statement that stops at `LIMIT` does not
  fail on a row SQLite would not have reached. The read set is what the same statement records without the writes: the
  scanned spans, or the range that decided a top `n`. The value under a key the transaction wrote is not used. The
  list holds at most 4,096 keys and 256 KiB, counted over the keys inside the scan; beyond that, the Worker reads the
  range itself and applies its writes, which gives the same answer and costs a pass over the range.
- **Reads by key** are kept by the transaction. A statement that fixes every column of the primary key or of a unique
  index reads its row by key, and a later read of the same key in the same transaction is answered in the Worker
  without an RPC: `SELECT … WHERE id = ?` followed by `UPDATE … WHERE id = ?` reads the row once. A read answered this
  way is still validated at commit. The transaction keeps at most 1,024 keys and 1 MiB, and no value over 64 KiB; a
  key it has dropped is read again. If the read timestamp has to move (the uncertainty window, see [Time](#time)),
  everything read so far is first checked to be unchanged at the new timestamp, and the kept values are discarded.
- **Commit** validates every span the transaction read. A version committed there after the read timestamp fails the
  commit (`ConflictError`), so no phantom gets through. Write intents and short-lived, persisted
  read intents are written only now. A read intent keeps other writers out of the span until the decision is known.
  A transaction that has not written sends no validation at all, and neither does an autocommit `SELECT`.
- **The spans a transaction holds** are bounded. A statement that reads a range or an order of the primary key records
  one span per slot (64), and a row found through an index records its own key, so a long transaction collects many.
  The transaction merges overlapping and adjacent spans whenever their number has doubled, which does not change what
  is validated: repeating the same statement does not grow anything. Above 16,384 spans it widens them: spans that lie
  next to each other inside one table, index and slot become one span that also covers the keys between them. What is
  validated only grows, so transactions stay serializable; the price is a conflict with a write to a key the
  transaction never read. Spans are not joined across a Region border, so widening never adds a participant to the
  commit. Thirty range reads (1,920 spans) are far below the bound. At the bound a commit request is about 0.64 MB,
  the Worker holds 10 to 19 MiB of spans, and a Region spends about 17 ms validating them (132 ms in a two-phase
  commit, which writes one intent per span). A widened transaction cannot commit while other transactions keep
  committing writes inside the widened range more often than once per its own duration; it then fails with
  `SQLITE_BUSY` after the retry budget (`test/read-set-size.test.ts`, `test/read-set.test.ts`).
- **One Region**: commit is a single RPC (1PC). It is idempotent, so a retried commit is applied exactly once.
- **Several Regions**: two-phase commit. The participants prepare. The transaction's `DinfTx` stripe records the
  decision. Every participant applies it before the client is told the commit succeeded.
- **Contention**: a read that meets another transaction's unresolved write waits up to 5 seconds for it to resolve
  (`DEFAULT_READ_WAIT_BUDGET_MS`). A write conflict does not wait: it raises `ConflictError`, so there
  are no deadlocks.
- **Who retries a conflict**: D∞ does, when it has the whole input and has shown nothing to the client yet. That covers
  an autocommit statement (query, DML or DDL), D1 `batch()`, and a transaction that one request both begins and ends:
  a Hrana `batch` (`client.batch()` and `client.migrate()` of `@libsql/client`), a Hrana `sequence`
  (`executeMultiple()`), and a D1 `exec()` text with `BEGIN … COMMIT`. The unit runs again from its start, on a new
  snapshot and with `last_insert_rowid()` and `changes()` reset. From the second run it first queues, in key order, for
  the rows it lost on. It gives up with `SQLITE_BUSY` 15 seconds after the first conflict. A statement that has already
  committed is never run again: without a `BEGIN`, each step of a Hrana `batch` is its own unit. The same holds for
  `StaleSchemaError` and `SnapshotTooOldError`; an unknown commit outcome (below) is never retried.
- **Interactive transactions** (`BEGIN` in one request, `COMMIT` in a later one) fail with `SQLITE_BUSY`, because the
  client has already seen results that may have changed. The application runs the transaction again.
- **Leases**: the intents written at commit expire after 30 seconds (`DEFAULT_INTENT_TTL_MS`), and a commit whose
  coordinator disappears is aborted by its `DinfTx` stripe once its lease expires. Cold boot (including idle Durable
  Object eviction) keeps unexpired open transactions alive and re-arms the alarm at their persisted expiry. Only a
  transaction that holds the DDL slot renews its lease while it runs (see [Schema changes](#schema-changes)).
- **Unknown commit outcome**: if transport fails after a commit is submitted (`commit1pc`, `decideCommit`, or
  `driveFinalize`) and the final decision or participant delivery cannot be confirmed, D∞ returns
  `CommitOutcomeUnknownError` (`code: "COMMIT_OUTCOME_UNKNOWN"`). The transaction may have committed, so callers must
  not blindly retry non-idempotent writes without checking state first.
- **How long a transaction may stay open**: an open transaction holds no locks and pins nothing. Old versions are kept
  for 120 seconds, so a read more than about 120 seconds after the transaction's read timestamp can fail with
  `SnapshotTooOldError` (`SQLITE_BUSY`). The design assumes interactive transactions
  finish within 30 seconds (`MAX_OLTP_TXN_MS`). An idle Hrana stream is rolled back after 60 seconds.

A Worker fans out to at most 4 Region RPCs at a time (`MAX_REGION_CONCURRENCY`). A transaction confined to one Region
sends RPCs only to that Region; it does not touch `DinfMeta` or `DinfTx`.

## Statements

The Worker parses and binds each statement against a cached catalog snapshot. It plans the statement and runs it in
the Worker, pushing work down to the Regions (Tier 1):

- **Coprocessor pushdown.** Filters without subqueries, projections, partial aggregates and top-N run inside the
  Region Durable Objects. Each Region returns pages of about 1 MiB.
- **Indexes.** Point reads, range scans and index lookups use the primary key and secondary indexes in `public` state.
  Inside a transaction that can write, a statement that reads at most 256 rows by key is not pushed down: the Worker
  reads the keys itself, so that the transaction can use them again (see [Transactions](#transactions)). A column
  value over 64 KiB then takes one more round trip, which a pushed-down read does not need.
- **DML** writes the row together with every index entry in the same commit.
- **Batches.** A D1 `batch()`, a Hrana `batch` and a transaction written in one request arrive with all their
  statements. Before it runs them, the Worker reads in one `batchGet` the keys of every statement whose keys follow
  from the statement and its parameters alone: `SELECT`, `UPDATE` and `DELETE` that fix every column of the primary key
  or of a unique index, and `INSERT … VALUES` with or without `ON CONFLICT`. The transaction remembers the values, the
  statements then run as usual and find them without an RPC. A second read fetches what the first one points to: the
  row behind a unique index entry, the rowid an upsert needs after other rows turned out to exist. Such a batch takes
  1 to 3 round trips plus the commit, whatever the number of statements (`test/batch-round-trips.test.ts`: 20 updates
  by key 21 → 2 round trips on one Region and 22 → 4 across Regions; 20 upserts 21 → 3 and 22 → 5).
  - The keys are found by running each statement against a transaction handle that reads and writes nothing
    (`src/exec/batch-prefetch.ts`): it answers "absent" to every point read, notes the key, keeps the writes to itself
    and refuses scans. The executor is the same code, so the keys cannot drift from what the statement reads. It costs
    the Worker 10 to 50 % more CPU for the batch, under 0.1 ms per statement.
  - No answer and no error changes. The transaction looks at its own writes before the remembered values, so a
    statement that reads a key an earlier statement of the batch wrote gets the written value. A remembered value
    enters the read set when a statement uses it; an unused one never does. If the read ahead fails, it is dropped and
    each statement reads for itself and reports its own error in its turn.
  - Not read ahead, decided by the shape of the statement: scans and aggregates, `INSERT … SELECT`, tables with
    triggers or FTS5, and statements that call `changes()`, `last_insert_rowid()` or `random()`. A DDL statement or a
    transaction control statement ends the window; the next statement starts a new one.
  - One read ahead covers at most 256 statements, 512 keys and 512 KiB of values, which is what the transaction can
    remember; a larger batch continues with another window. Rows over 64 KiB are not remembered, so the first such row
    ends the read ahead for the request.
  - What is read for nothing when the batch stops early (the first statement fails, later steps of a Hrana `batch` are
    skipped) or an earlier statement changes what a later one reads: at most the keys of the window (512 keys, 512
    KiB) and one round trip, two when the transaction's first read spans Regions.

The catalog snapshot is leased for 2 seconds (`PRODUCTION_CATALOG_LEASE_MS`; override with `DINF_CATALOG_LEASE_MS`). A
statement always runs against the schema version it was bound with: a Region that has moved on answers with
`StaleSchemaError`, and the Worker rebinds. When the lease runs out, one statement asks `MetaDO` and the others in the
isolate wait for that answer, so the number of asks grows with isolates and not with concurrent statements. A waiting
statement polls with its own timer and never awaits another request's promise. If no answer comes within 250 ms (the
request that asked may have been cancelled), one of the waiting statements asks again under a new lease name. While
`MetaDO` keeps failing, one statement at a time gets its error; a statement that has waited for the length of a lease and
seen only failures ends with `SQLITE_BUSY` without asking, so an overloaded `MetaDO` is not asked by everyone at once.

### Statements that read the whole table

The cost oracle (see [How it is checked](#how-it-is-checked)) finds statements that SQLite answers from an index and D∞
answers by reading every row of the table. The answer is the same. The filter and the top-N run inside the Regions, so only
the result crosses the network, but the rows read, and the time, grow with the table. In a transaction the whole range also
enters the read set, so a concurrent write to the table is a conflict. The shapes an application is most likely to send:

| Shape | Why | What reads less today |
|---|---|---|
| `WHERE status = ? ORDER BY a LIMIT n` with a secondary index on `a` only | a secondary index is read in order, and stops after `n` rows, only when it also takes every condition as an equality on its leading columns; with a condition left over, how far the scan must go is unknown. When `a` is the row key (`INTEGER PRIMARY KEY`, or the key of a `WITHOUT ROWID` table), the statement does stop after `n` matching rows: the Region applies the condition while it reads in key order. When `a` is a key declared on a rowid table, it stops only if the statement also has a range on it (`AND a > ?`), and reads the table once otherwise (see [Data layout](#data-layout)). Reading the index on `a` in order and checking the condition on each row would stop early only when the condition matches often: each batch is two round trips (entries, then rows), so a condition that matches rarely costs two or more round trips on top of the one scan, and nothing in the statement tells which case it is | an index on the condition columns followed by the order column, `CREATE INDEX … ON t (status, a)`: it is read in order and stops after `n` rows. Or a partial index `ON t (a) WHERE …` that the conditions imply |
| any read of a range in which the transaction has already written more than 4,096 keys (a bulk load followed by a query over the same table) | the list of written keys would be too large to send, so the Worker reads the range itself and applies its writes: no filter, aggregate or stop at `LIMIT` inside the Region. Below that size the read costs what it costs without the writes (see [Transactions](#transactions)) | read before writing, read a narrower range, or commit the load first |
| `a = ? OR b > ?` over two indexes, when a term is only a range, or there are more than four terms | an `OR` of equalities (`email = ? OR name = ?`) is read as one index lookup per term. A range may match most of the table, and there are no table statistics to tell, so the statement keeps the one scan it has | two statements, or `UNION` |
| a join of three or more tables where only a table written later has a narrow condition, `a JOIN b … JOIN c … WHERE c.tag = ?`, in one of the cases on the right | there are no table statistics, so joins are read in the order they are written, with two exceptions decided by the shape of the conditions. With two tables, either one is read first through the index. In a chain of three or more inner joins, when the first table has no condition that a key or an index can use and a later table has an equality or `IN` on a key or index column, reading starts from that table and follows the join equalities (`src/sql/join-start.ts`). The written order is kept when the later table has only a range; when the first table can use an index too (which of the two is narrower is unknown); when the chain has an outer join, a `CROSS JOIN` (the way to fix the order by hand, as in SQLite), a derived table, a table-valued function or FTS; when a condition can fail or calls `random()`; in a correlated subquery; and directly under a `LIMIT` without `ORDER BY`, which already stops when it has enough rows | write the table with the narrow condition first: `c JOIN b … JOIN a …` |
| `WHERE id > ? AND done = 0 AND run_at <= ? ORDER BY id LIMIT n` with a partial index `ON t (run_at) WHERE done = 0` that holds few rows | a cursor on the primary key with `ORDER BY` on it is read in key order and stops after `n` matching rows, as in SQLite: with a partial index that holds most of the table (`WHERE deleted_at IS NULL`) that is a few rows instead of every entry of the index. Which of the two conditions is rare is unknown, and the read in key order is the one with the smaller worst case: the rows after the cursor, in one round trip | order by the column of the partial index (`ORDER BY run_at`), or leave out the cursor: both read the partial index |
| a full-text search narrowed by a column outside the index, `docs MATCH ? AND t.owner_id = ?` (a joined table or an `UNINDEXED` column) | the index decides which rows match; the other condition is checked on each matching row after reading it, whole. With `ORDER BY bm25(docs) LIMIT n` the rows are read best first and the read stops after `n` rows pass, so the rarer the condition, the more is read: an owner without documents makes the statement read every match of every other owner. SQLite looks at the same rows, but reads them locally | put the narrowing value into the index, for example as a prefix of every term (`o12_word`) that the query repeats: the terms of other owners are then not read at all |
| `LIKE 'x%'` on a `COLLATE NOCASE` column, `GLOB 'x*'` on any other | the prefix is not turned into an index range | a range condition: `name >= 'x' AND name < 'y'` |

When two conditions are ranges and each can be read through a different path (`WHERE id > ? AND c > ?`), nothing tells which
range is narrower. The primary key is read directly, so it comes before a plain index; a partial index comes before the
primary key, because its condition has already removed rows; an index that answers the query alone comes first. Two shapes
put the primary key first whatever the index: `ORDER BY` on the primary key with `LIMIT` (reading in key order stops at `n`
rows), and a primary-key range closed on both sides against an index range open on one (`id > ? AND id <= ? AND c > ?`).
SQLite chooses the primary key in both (`test/key-range-read.test.ts`).

Starting an inner join from the narrow table rests on the assumption that an equality matches few rows, the same assumption
that picks an index for one table. When the equality matches most of the table, the statement reads more than in the written
order: index entries and rows instead of one scan per table, and lookups in batches. Measured with an equality that matches
every row, it reads up to 1.7 times the rows, in up to 2.7 times the round trips and 4.7 times the Region requests
(`test/join-start.test.ts`). Only the order of reading changes: the columns of `SELECT *` and the merged columns of `USING`
and `NATURAL` stay as written, and `INSERT … SELECT` gives the same rowids as before. The order of rows without `ORDER BY`
can change.

A read in primary-key order that stops at `LIMIT` puts only what decided its answer into the read set: in every slot, the
keys from the start of the range up to the last row it returned (for a declared key on a rowid table these are the keys
of the key entries: adding or removing a row always writes its entry). `SELECT … WHERE id > ? ORDER BY id LIMIT 20` conflicts
with a write between the bound and the twentieth row, and not with an insert after it; the newest page,
`ORDER BY id DESC LIMIT 20`, conflicts with the insert of a newer row, which would change the page, and not with writes to
older rows. A read that returns fewer rows than `LIMIT` has seen the end of the range, so the whole range is in the read set.
When the condition needs the row (`WHERE status = ? AND id > ? ORDER BY id LIMIT 20` on a declared key), each batch puts its
entries into the read set before the next request is sent: the key entries from the bound up to the last entry of the last
batch read, which can lie past the twentieth match, and the rows of those entries by key. A row added behind that entry does
not conflict. If the statement gave up on batches and read the table, the whole table is in the read set.

### Subqueries that read once per outer row

Some correlated subqueries are evaluated for one outer row at a time, and each evaluation waits for its own reads. The answer
is right, but the round trips grow with the number of outer rows: one per row when the primary key or an index alone answers
the subquery, two when it goes from a secondary index to the rows. At 12 ms per round trip, 100 outer rows take 1.2 to 2.4
seconds. The shapes are:

- a scalar subquery in the `SELECT` list that returns a column of another table, with or without `ORDER BY … LIMIT 1`;
- a subquery in the `SELECT` list that collects rows with `json_group_array`, which is what the relational queries of Drizzle
  (`db.query.….findMany({ with: … })`) send, for a `many` relation as well as a `one` relation;
- a correlated `EXISTS` in the `SELECT` list or under an `OR`;
- a correlated subquery in `RETURNING` that reads another table.

A subquery that is skipped costs nothing: under an `OR` or in a `CASE`, rows that are decided before it do not read.

Round trips measured on the simulator, one Region, a child table with an index on `parent_id`:

| Shape | 10 outer rows | 40 outer rows |
|---|---|---|
| `json_group_array` over the children of each parent | 21 | 81 |
| `(SELECT v FROM c WHERE c.parent_id = p.id ORDER BY c.id DESC LIMIT 1)` | 21 | 81 |
| `(SELECT name FROM p WHERE p.id = c.parent_id)` | 11 | 41 |
| correlated `EXISTS` in the `SELECT` list, or `… OR EXISTS (…)` | 21 | 81 |

These read in two or three round trips for the same 10 and 40 rows:

- `EXISTS` and `NOT EXISTS` that stand alone or are joined to the other conditions by `AND`;
- a scalar `count(*)` or `max(…)` over the children;
- `p.id IN (SELECT parent_id FROM c WHERE …)`, which does not refer to the outer row, also in the `SELECT` list or under an
  `OR`: use it in place of the `EXISTS` above. (`IN` yields `NULL` where `EXISTS` yields 0 when the subquery returns a
  `NULL`);
- a `LEFT JOIN` to the parent, or to a derived table that groups the children by `parent_id`;
- two statements: read the parents, then the children with `WHERE parent_id IN (…)`.

### Analytical queries (Tier 2)

`connectMpp(env).run(sql)` runs one `SELECT` as a distributed query. It does not read the live Durable Objects; it
reads a consistent R2 snapshot.

1. The query picks a timestamp and pins it on every Region. The pin protects the Region's current `.sst`, the R2 WAL
   after it, and the WAL tail not yet flushed.
2. `DinfMppExecutor` tasks scan those inputs.
3. The tasks exchange record batches through R2 objects that are scoped by attempt.
4. `DinfQuery` accepts exactly one winning attempt per task and publishes the result once.

A crashed or slow task is retried; a retried task never counts twice. `connectLocal` and `connectMpp` in one isolate
share the catalog and the causal timestamp floor (`WorkerCache`). A row committed through one is therefore visible to
the next query through the other.

## Storage on R2

- **WAL**: a Region uploads committed batches to `wal/<regionId>/<first>-<last>.wal` about 2 seconds after a write
  (`DEFAULT_FLUSH_DELAY_MS`), in objects of up to 4 MiB.
- **Snapshot**: when the WAL has grown by 4,096 entries since the last snapshot, the Region writes a single-level
  `.sst` snapshot. The snapshot is a manifest `sst/<regionId>/<seq>.sst` plus pages of about 1 MiB under
  `sst-pages/`. Each page holds one kind of record (latest versions, old versions or transaction outcomes) and records
  its key range, so a reader skips pages outside its span.
- **Writes continue during an export.** An export may therefore contain versions newer than its `seq`. Readers replay
  the WAL from `seq` and treat identical versions as one.
- **Garbage collection and bounded physical erasure**: the Region decides what to keep (`r2Retention`), and the
  collector deletes the rest. An export registers a 10-minute lease (`SST_LEASE_MS`) before its first page and registers
  the manifest at the end. The collector lists R2 first and asks the Region what to keep second, so a page written by a
  newer export is never deleted by mistake. Even when a Region goes quiet below the batch-count thresholds (`1,024`
  batches per generation, `4,096` WAL entries per `.sst`), `RegionMaintenance` seals open generations with pending
  overwrites or tombstones after `DEFAULT_ERASE_RETENTION_MS` (defaulting to `OLTP_RETENTION_MS`, 2 minutes), advances
  `lowWater` across blind tombstones, rebuilds the `.sst` only after DO SQLite has dropped the target cohort's historical
  generations and tombstones, and schedules a final R2 sweep once the previous `.sst`'s lease (`SST_LEASE_MS`, 10 minutes)
  and any active snapshot pins expire (`q1_bounded_erasure`). (Cloudflare's Durable Object SQLite platform retains its own
  30-day point-in-time recovery window underneath.)
  The retention setting is when erasure may start, not a deadline for finishing it. It can take a second retention period
  when newer overwrites share the generation or the delete arrives just after a deadline was set. Each step also waits
  for a maintenance tick, and the last R2 copy for the 10-minute `.sst` lease, which dominates short retentions. Expect
  up to about twice the retention plus a few ticks.

## Splits

A Region `P` splits into two new Regions `L` and `R`; `P` is retired, never reused, and rows are not copied out of the
parent's Durable Object.

1. `P` writes an `.sst` to R2.
2. `L` and `R` hydrate from it and catch up on the WAL.
3. `P` drains: it refuses new intents and resolves the remaining ones through their `DinfTx` decisions.
4. `P` freezes. `DinfMeta` commits or aborts the split in two phases.

The children inherit the parent's clock floor, transaction outcomes, accepted schema-epoch window and backfill pins.

`P` refuses reads and writes only from the freeze until the children's routes are public. That window does not depend
on the Region's size (4 to 56 ms on local workerd for 8 MiB to 527 MiB), and the Worker's own retry of a refused
statement hides it from autocommit statements. A transaction that is in the middle of its commit on `P` when the drain
starts is aborted after 100 ms and sees an ordinary retryable conflict.

### Who starts a split

Only `DinfMeta`'s alarm starts a split, one at a time. It runs the split coordinator inside the alarm, so the work does
not depend on any Worker request staying alive. If the alarm run is lost at any step, the next alarm first settles the
split it left behind (abort if undecided, redeliver if decided) and then goes on. Two kinds of wish reach the alarm:

- **Automatic.** A Region's maintenance sends a wish when all three hold: its storage (`databaseSize`) is at least the
  threshold `T`, its live bytes (rows and TOAST chunks) are at least `T/2 + 16 MiB`, and it has an interior split key.
  `T` is `DINF_SPLIT_THRESHOLD_BYTES`, default 256 MiB, at most 2 GiB; `0` turns automatic splitting off. The live-byte
  floor is what stops repeated splitting: `databaseSize` can be 1.3 to 2.8 times the live bytes (already-flushed WAL,
  old versions, tombstones), so a Region that is large only by its history is not split. The Region counts its rows
  only when its storage is over `T` and has grown by `T/4` since the last count, or once an hour.
- **Operator.** `DinfDatabase.splitRegion(regionId, splitKeyHex?, splitId?)` records a wish and waits for its outcome.
  It bypasses the threshold, the floor and the cooldown, is tried once, and its outcome (the two children, or the
  reason it was aborted) is kept by `splitId`: a repeated call with the same `splitId` returns the same outcome, and
  the split finishes even if the caller goes away.

The alarm checks the conditions again with the Region just before it starts. A wish for a Region that has shrunk, lost
its interior key or been retired is dropped with the reason recorded.

**Where the key is.** Each child must keep at least 10% of the parent's live bytes (rows and TOAST chunks together), so
a child is at most 90% of its parent and repeated splitting ends. Within that range the split key is the start of a
slot (`d | table | slot`) nearest to the middle, so a row and its local index entries stay in one Region. Usually
that is close to half; when slots are large a child can be off by up to one slot, and a child that still has more than
the floor splits once more when its storage reaches `T`. Only when no slot start lies in the range (one slot holds
more than 90% of the Region) is the key inside that slot, and then it is the start of a row. A border is never put
between a row and its TOAST chunks or between two chunks: a key that points there, also an operator's explicit
`splitKeyHex`, is rounded down to the start of that row, and a Region that consists of one row and its chunks is not
split. So wherever the borders are, a Region holds every row it owns in full, and scans of the table keep being
pushed down to the Regions. Index entries in the `g`, `u` and `f` key spaces are independent of each other and are
split at any key.

**Failures and retries.** An attempt that has started exporting and is then abandoned (an error, a lost alarm run, or
yielding to a schema change) counts against the Region: the next attempt comes after 30 s, then after 2 min, and after
the third the Region cools down for 1 hour with the reason kept. After the cooldown `DinfMeta` tries again by itself.
`regions()` shows each Region's wish, its attempts and the last reason.

**Schema changes.** A split and a non-online schema change (including DDL inside a transaction) exclude each other, as
before. Two rules keep a schema change from waiting for a whole split: while a schema change is waiting, the alarm does
not start a split (this costs nothing and is not counted), and a split that has not yet started its drain aborts in
favour of the waiting schema change (this is counted as an attempt). A schema change therefore waits at most for one
cutover. An operator's split yields in the same way and returns a retryable error (`SQLITE_BUSY`); call again with a new
`splitId`. Online index builds do not exclude splits.

`regions()` also returns per-Region rows, bytes, TOAST chunks, tombstones, `databaseSize` and the suggested split key.
The counts are read in pages of bounded size, so one call never holds a Region for long; they are not from one instant.

## Backup and restore

A backup is the whole database as it was at one timestamp `T`: every table of the catalog, every index that was public,
the rowid counters and the catalog itself. It is stored in R2 under `backups/`, outside `DINF_DO_NAME_PREFIX`, and is
restored into a deployment that has never been used. The protocol is model Q12 (`specs/q12_backup_restore.qnt`); the
code is `src/backup/`.

The four operations are methods of the Service Binding entrypoint `DinfDatabase` and commands of `cf-d-infinity`. They
are not reachable over the Hrana HTTP endpoint.

| `DinfDatabase` | Command | What it does |
|---|---|---|
| `backup(id?)` | `backup [ID]` | Takes a backup. Without an id, one is made from the time (`20261225T153000123Z-1a2b3c4d`) |
| `backups()` | `backups` | Lists finished backups, and ids that have parts but no manifest (`incomplete`) |
| `deleteBackup(id)` | `delete-backup ID` | Deletes a backup. The id cannot be used again |
| `restore(id, { regions? })` | `restore ID [--regions N]` | Loads a backup into this database, which must never have been used |

### Taking a backup

1. The driver reads the catalog version `E`.
2. It asks every Region for a timestamp and takes the largest as `T`. Every commit acknowledged before the call is at or
   before `T` on its Region.
3. It pins `T` on every Region. A Region refuses when it no longer accepts `E`; the driver then starts over. The pin
   waits until every write and every schema change prepared before `T` is decided, and from then on the Region commits
   only after `T`. A schema change that commits at or before `T` closes `E`, so the driver starts over with the new
   catalog. Without this wait, a `DROP TABLE` prepared before `T` could sweep rows that the copied catalog still lists.
4. It copies the rowid counters. A rowid is covered by its counter before the row commits, so counters read after the
   pins cover every row at `T`.
5. `DinfMppExecutor` tasks read each Region's R2 snapshot at `T` (the reader of distributed queries) and write
   **parts**: objects in the `.sst` page format, about 4 MiB each, holding the rows, index entries, FTS5 entries and
   TOAST chunks of the tables in `E`. Entries of an index that is not public in `E` are left out, and so is the index in
   the copied catalog. A task stops after about 600 R2 requests or 256 MiB and returns the key to continue from.
6. When the parts cover the key space exactly once, the driver writes the manifest `backups/<id>.manifest` with a
   conditional PUT. **A backup exists when its manifest exists.**

Writes continue during a backup. A transaction that spans Regions is in the backup entirely or not at all. An index
that was being built or dropped is absent after a restore; create it again.

Every database that uses the same R2 bucket shares `backups/`, so ids are shared too: `backup(id)` refuses an id that a
database with another prefix has used.

Calling `backup(id)` again returns the same backup if it is finished. If the earlier call died, the new call starts
over with a new `T`; the parts of the dead attempt stay in R2, and `backups()` lists the id as `incomplete` until a
later call finishes it or `deleteBackup` removes it. Finishing a backup deletes nothing.

`deleteBackup(id)` replaces the manifest with an empty marker and then deletes everything under `backups/<id>/`. The
marker stays, so an attempt that is still running cannot publish the id afterwards. One call deletes up to 20,000
objects and answers `more: true` when some are left; call it again.

**A row deleted from the database stays in every older backup until that backup is deleted.** If you promise to erase
data, delete the backups that hold it.

### Restoring

`restore(id)` needs a database that has never been used: no table, view or trigger was ever created (the catalog is at
its first version and no table or index number was handed out), no `PRAGMA user_version` or `application_id` was set,
no Split and no schema change ever ran, and no rowid was allocated. `DinfMeta` checks this and records the restore in
one transaction. A database is restored at most once.

1. `DinfMeta` records the restore and the layout of the new Regions. From here until step 4 it hands out no catalog
   and no routes: every other request fails at once with code `DINF_RESTORING` and is not retried by D∞.
2. The Regions are created the way split children are. `DinfMppExecutor` tasks read the parts, verify their SHA-256 and
   row count, and install the rows that fall into each Region's span.
3. Each Region takes `T` as its clock floor and low-water mark and starts accepting requests. Everything it commits
   afterwards is later than `T`.
4. `DinfMeta` publishes the catalog, the rowid counters and the routes in one transaction.
5. The Regions that existed before the restore are retired, so a Worker with old routes fetches the new ones.

The number of Regions follows from the size of the parts, or from `regions`. By default a Region receives half of
`DINF_SPLIT_THRESHOLD_BYTES` (128 MiB with the default threshold), so a restored Region does not split again at once; there
are at most 1,024 Regions, and a larger database continues to split by itself afterwards. Borders are chosen by the same
rule as split keys: the start of a slot when one lies near the wanted size, otherwise the start of a row, and never
between a row and its TOAST chunks. A backup with few parts restores into few Regions. `splitRegion` is refused until the restore
is finished.

If the caller dies, call `restore(id)` again: it continues from the record and from what each Region already holds.
If a part is missing or does not match its manifest, or the backup is deleted half way, the restore fails and the
database stays in `DINF_RESTORING` for good. Deploy with another prefix and restore there.

Not restored: older versions of rows (the restored database starts at `T`), transaction outcomes (a retry of a commit
never spans a restore), and schema changes that were in progress.

### Going back to a backup

D∞ never restores over a live database. To go back:

1. Stop the application's writes. Anything committed after `T` is not in the backup.
2. Set `DINF_DO_NAME_PREFIX` to a new value and deploy. The value ends with `:`, for example `apac2:`. The deployment
   now addresses new, empty Durable Objects and a new R2 prefix. The Durable Objects of the old prefix refuse requests
   from then on; their data is untouched.
3. Run `cf-d-infinity restore <id> --remote`, or call `env.DB.restore(id)`.
4. Let the application write again.

To return to the old data, set the variable back and deploy. Nothing deletes the old prefix; remove its R2 objects
(`ns/<old prefix without the colon>/`) yourself when you no longer need them.

### Scheduled backups

D∞ has no scheduler of its own. Call `backup()` from a Cron Trigger of the application Worker:

```ts
// wrangler.jsonc: "triggers": { "crons": ["0 3 * * *"] },
//                 "services": [{ "binding": "DB", "service": "<the D∞ Worker>", "entrypoint": "DinfDatabase" }]
import type { DinfBinding } from "cf-d-infinity/client";

export default {
  async scheduled(_controller: ScheduledController, env: { DB: DinfBinding }) {
    const taken = await env.DB.backup!();
    if (!taken.ok) throw new Error(taken.error.message);
    // Keep the seven newest backups. Ids made from the time sort by age.
    const all = await env.DB.backups!();
    if (!all.ok) throw new Error(all.error.message);
    const old = all.value.filter((b) => b.state === "complete").map((b) => b.id).sort().slice(0, -7);
    for (const id of old) {
      for (;;) {
        const res = await env.DB.deleteBackup!(id);
        if (!res.ok) throw new Error(res.error.message);
        if (!res.value.more) break;
      }
    }
  },
};
```

### Cost and limits

Measured with `test/backup-measure.test.ts` (simulator: real SQLite Regions and the production driver and tasks, with
in-memory R2 and RPCs, so the times show the cost of the code, not of the network) and with
`test/backup-restore-workerd.test.ts` (local workerd, one Region). Rows of about 1 kB with one secondary index, four
Regions in the simulator. Not measured on Cloudflare.

| Data | Parts | Backup | Backup, first `.sst` | Restore | R2 requests for a backup | Region RPCs | Largest task (R2 requests) |
|---|---|---|---|---|---|---|---|
| 10 MB | 4 | 0.2 s | 0.4 s | 0.1 s | 13 GET, 5 PUT | 16 | 5 |
| 100 MB | 29 | 1.3 s | 3.1 s | 1.3 s | 107 GET, 30 PUT | 16 | 39 |
| 1 GB | 271 | 10.7 s | 20.1 s | 9.8 s | 1,086 GET, 272 PUT | 17 | 324 |

- **R2.** A backup reads the Regions' `.sst` pages (one GET per MiB) and writes about 1.05 times the data (one PUT per
  4 MiB, plus the manifest). A restore issues one GET per part.
- **Load on the Regions.** A Region answers four small RPCs per backup (timestamp, pin, snapshot pointer, release) and
  one more per extra task; it reads no rows for the backup. The pins keep the versions at `T` until the backup ends
  (10-minute pins, renewed), so a Region under heavy writes holds more old versions for that time.
- **First `.sst`.** When a Region has no `.sst` yet, or its `.sst` is more than 4,096 commits behind, the first task
  builds one: one Region RPC and one PUT per MiB ("first `.sst`" above; 1,085 extra RPCs and 1,097 extra PUTs at 1 GB).
- **Memory.** The driver holds the list of parts. A task holds one part, a few `.sst` pages of read-ahead and the
  versions newer than the `.sst` (at most 32 MiB). Sampled after a forced GC, the JS memory of a run stayed between 9
  and 47 MB while exporting and did not grow from 10 MB to 1 GB; it did not grow across restore tasks either.
- **Local workerd, one Region.** 10 MB: backup 0.15 s (0.5 s with the first `.sst`), restore 0.2 s. 100 MB: 1.2 s
  (3.4 s), restore 1.6 s. 1 GB: 21.7 s (54.8 s), restore 28.4 s into two Regions. In the 1 GB run the single Region's
  first `.sst` took more than 2,000 outgoing requests in one task, which the Workers Free plan would refuse (see below).

Where a platform limit stops it, and what happens then:

| Limit | When it is reached | What happens |
|---|---|---|
| Outgoing requests of one invocation (Workers Paid: 10,000, configurable with `limits.subrequests`; Workers Free: 1,000 to Cloudflare services) | A task that must first build the `.sst` of a large Region: the build alone takes two requests per MiB (measured: 602 R2 requests and 271 Region RPCs for a 250 MB Region), so a Region above roughly 4.5 GB on the paid plan and 450 MB on the free plan. Local workerd does not enforce the limit, so this was not observed. Distributed queries and Splits build the `.sst` the same way and meet the same bound | The task fails and is retried five times; `backup()` then throws. No manifest is written, the parts stay as an `incomplete` backup, and the pins expire. Keep Regions small, or raise the limit |
| Outgoing requests of the driver | Three per Region plus one per task: about 20 for 1 GB in four Regions | Not reached below hundreds of gigabytes |
| Wall time of the caller (15 minutes for a Cron Trigger) | The backup runs inside the caller's call | The call ends without a manifest. The next `backup(id)` starts over from the beginning, with a new `T` |
| Durable Object RPC payload (32 MiB) | Parts are about 4 MiB; a row larger than that is a part of its own (a TOAST chunk is at most 512 KiB) | Not reached |
| Pin lifetime (10 minutes, renewed between tasks) | A Region loses its pin while the versions at `T` have been collected | The task fails with `snapshot too old`, and `backup()` throws |
| Restore, same request limits | 64 parts per task: one GET and one Region RPC each | A failed task is retried; a failed `restore()` is continued by calling it again |

## Dump and load

A backup can be read only by a build with the same storage layout. `cf-d-infinity dump` turns a backup into SQL text
that does not depend on D∞: to keep, to open with `sqlite3`, to move to another database, or to move to a build with
another `STORAGE_LAYOUT` (the old build dumps, the new one loads). `cf-d-infinity load` runs such a file, or the output of
`sqlite3 .dump`, against a D∞ database. The code is `src/dump/`.

| Command | What it does |
|---|---|
| `dump [ID] [--output FILE] [--exact-reals]` | Writes backup `ID` as SQL. Without `ID` it takes a new backup first and prints its id. Without `--output` the text goes to standard output |
| `load [FILE] [--force]` | Runs the statements of `FILE` (or standard input). The database must be empty, unless `--force` |

**`dump` reads a finished backup, never the live database.** A backup is one point in time, does not change, and its
parts are independent, so a dump puts no load on the Regions, has no time limit, and can be repeated: the same backup
gives the same bytes. The conversion runs in the command (Node, `lib/dump.js`), with the decoders of `src/`. The deployed
Worker gains two small methods of `DinfDatabase`, neither reachable over HTTP: `readBackup(id, key, offset, length)`
returns at most 8 MiB of the manifest or of one part, and `raiseRowid(table, after)` moves a table's rowid counter (used
by `load`). A part is checked against the SHA-256 and row count in the manifest. A missing or damaged part stops the dump
with an error that names it; with `--output`, the file appears under its name only when it is complete.

The text, in order: `PRAGMA foreign_keys=OFF; BEGIN TRANSACTION;`, every `CREATE TABLE`, `CREATE VIRTUAL TABLE` and
`CREATE VIEW` in the order of `sqlite_master`, the `sqlite_sequence` rows, one `INSERT` per row, the indexes and triggers
(after the rows, so a load neither maintains indexes row by row nor fires triggers), `PRAGMA user_version` and
`application_id`, `COMMIT;`. What is kept exactly:

- **Storage classes and values.** INTEGER and REAL stay apart (`1` and `1.0`), as do 64-bit integers, `-0.0`, the
  infinities (`9e999`), BLOBs (`X'…'`) and text with quotes. Text with a NUL character is written as
  `CAST(X'…' AS TEXT)`; SQLite's own `.dump` drops what follows the NUL. Newlines and carriage returns are written the way
  `sqlite3 .dump` writes them, `replace('line1\nline2','\n',char(10))`, because the `sqlite3` shell turns a CR LF inside a
  quoted string into LF when it reads a file (measured with 3.45.1).
- **REAL values.** SQLite reads decimal literals with arithmetic that is not exact. SQLite 3.51.3 (measured through
  `node:sqlite`) misreads 15 to 46% of the shortest decimals below about 1e-84 and 9 to 18% of those above about 1e118,
  where it multiplies by 10^100 in double-double arithmetic, and none of 800,000 in between. Builds that use x87
  `long double` (3.45.1 on x86-64 Linux, measured) also misread between one in 100,000 and one in 4,000 ordinary
  decimals, such as `0.184128`, by one unit in the last place. So a REAL from 1e-60 up to 1e60 is written as the
  shortest decimal that gives the same number, and a REAL outside that range as an expression that every version
  computes exactly: an integer below 2^53 multiplied or divided by powers of two, `(4728779608739021*4503599627370496.0*…)`.
  `--exact-reals` writes every REAL that is not a whole number that way, for SQLite builds that misread decimals; the
  text is then exact but hard to read (`0.1` becomes `(3602879701896397/4503599627370496.0/8.0)`).
- **Rowids, also of tables without `INTEGER PRIMARY KEY`** (`INSERT INTO "t"(rowid,…)`). In D∞ the rowid is the key of
  the row and is visible: `ORDER BY rowid` is insertion order, rows with equal sort keys come in rowid order, and an
  external-content FTS5 table without `content_rowid` points at rows by rowid. The rows of a backup are in slot order,
  not insertion order, so without the rowids a loaded table would have a different insertion order; and SQLite and D∞
  get the same rows under the same rowids. A table that has columns named `rowid`, `_rowid_` and `oid` cannot name
  its rowid and loses it; the command says so.
- **Generated columns** are not inserted; the loading database computes them. **`WITHOUT ROWID`, `STRICT`, `COLLATE`,
  `CHECK`, defaults**, and columns added or dropped later come from the text in `sqlite_master`.
- **`AUTOINCREMENT`.** `sqlite_sequence` gets the table's rowid counter, so numbers handed out and deleted are not
  used again. The counter is what D∞ has reserved, which is up to 1,024 per Worker isolate above the largest number used.
- **FTS5.** A table with its own rows is created and its rows are inserted with their rowids; the index is built by the
  inserts. An external-content table (`content='t'`) gets its index from the rows of `t` that were indexed: `INSERT INTO
  f(rowid, a) SELECT id, a FROM t WHERE id IN (…)`, 100 rowids per statement.

What a dump does not keep:

- The index of a **contentless FTS5 table** (`content=''`): the text is not stored anywhere. The table is created
  empty, with a comment in the dump and a warning from the command. The same holds for an external-content table whose
  content table is missing or lacks a column.
- For an external-content FTS5 table, an index that is **out of step with its content table**: the dump indexes the
  current rows of the content table, and an indexed rowid without a row is dropped.
- The **rowid counter of tables without `AUTOINCREMENT`**. SQLite has no place for it; after a load, automatic rowids
  continue after the largest rowid present (in SQLite: the largest plus one).
- Older versions of rows, indexes that were being built, and the Region layout, as for a backup. `PRAGMA` settings other
  than `user_version` and `application_id` have no effect in D∞ and are not written.
- `-0.0` in a column with REAL affinity reads back as `0.0`, in SQLite as in D∞: that is how SQLite stores it.

**`load`** reads the file as a stream and splits it into statements by the rule of `sqlite3_complete` (a `;` outside
quotes and comments; inside `CREATE TRIGGER`, only after `END`).

- `INSERT`, `UPDATE` and `DELETE` go in batches of up to 256 statements or 1 MiB, each batch one transaction
  (`DinfDatabase.batch`). An `INSERT` of literals is sent with bound parameters, so a 12 MiB BLOB travels as 12 MiB. Other
  statements are sent as text, one at a time, outside a transaction: an index is then built in pages, not in one commit.
- `BEGIN`, `COMMIT`, `ANALYZE` and rows of `sqlite_stat1` are not run. **A load is not one transaction.** It stops at the
  first statement that fails, names it (`statement 12 (line 40) failed: …`), and leaves what ran before. When a batch
  fails, its statements are sent again one by one: a batch is all or nothing, so nothing of it was applied. A batch
  whose outcome is unknown (`COMMIT_OUTCOME_UNKNOWN`) is not sent again, and the load stops.
- Because a load can stop half way, and a second load would double the rows, it refuses a database that has any table,
  view or trigger. Load into a new `DINF_DO_NAME_PREFIX`; `--force` loads anyway. A file (not standard input) that
  begins with `BEGIN` and does not end with `COMMIT` (cut short, or `ROLLBACK; -- due to errors`) is refused before
  anything runs.
- `INSERT INTO sqlite_sequence VALUES('t', n)` becomes `raiseRowid('t', n)`: later automatic rowids of `t` are above
  `n`. A dump writes these rows before the table's rows. `sqlite3 .dump` writes them last; if several Worker isolates
  inserted the rows, one of them may still hand out a lower number that no row uses.

What of a plain `sqlite3 .dump` does not load:

- **Virtual tables.** `sqlite3` writes them as `PRAGMA writable_schema=ON` and `INSERT INTO sqlite_schema`, with the
  FTS5 shadow tables as ordinary tables. The load stops at the `PRAGMA`. Dump the database without them and create the
  FTS5 table afterwards.
- What `sqlite3 .dump` itself loses is lost before the load: text after a NUL character, `-0.0`, `user_version`, the
  rowids of tables without `INTEGER PRIMARY KEY`, and the last digits of REAL values beyond about 1e±100.
- Statements D∞ refuses ([What is refused](#what-is-refused)), and data over a [resource limit](#resource-limits): a
  value over 12 MiB, or an index over a column that holds a value over 64 KiB.
- `ANALYZE` data and foreign key enforcement are dropped, because D∞ has neither.

Measured on this machine with rows of about 1 kB, one table of `(id INTEGER PRIMARY KEY, a INTEGER, r REAL, pad TEXT)`
and one index. "Simulator" is `test/logical-dump-measure.test.ts` (the conversion and the loader alone, in-memory R2 and
RPCs); "workerd" is `test/logical-dump-workerd.test.ts` (the command against local workerd, one Region, times including
the start of the command). Not measured on Cloudflare.

| Data | Parts | Dump, simulator | Dump, workerd | Load, simulator | Load, workerd | `node:sqlite` reads the dump |
|---|---|---|---|---|---|---|
| 10 MB | 3 | 0.08 s | 0.7 s | 1.4 s | 2.9 s (41 batches) | 0.1 s |
| 100 MB | 27 | 0.6 s | 1.7 s | 12.5 s | 18 to 21 s (410 batches) | 0.7 s |
| 1 GB (estimated, not run) | about 270 | 6 s | 15 to 20 s | 2 min | 3 to 4 min, plus the Splits of the loaded Region | 7 s |

- **Memory.** The conversion holds one part and the row it is assembling; the loader holds one batch. In the simulator,
  after a forced GC, the JS heap grew by at most 4 MB while dumping and 2 MB while loading, and buffers by at most 14 MB,
  the same for 10 MB and 100 MB. The command's process is larger because it starts the local runtime (Miniflare), which
  alone takes about 140 MB resident and 56 MB of heap: 240 MB (10 MB of data) and 350 to 430 MB (100 MB) resident for a
  dump, 200 to 230 MB and 300 to 330 MB for a load. Both finish for 100 MB with the heap limited to 112 MB
  (`--max-old-space-size`), so what is held does not grow with the data; the rest is garbage not yet collected.
- **Requests.** A dump is one `readBackup` call per part (two for a part over 8 MiB) plus the manifest. A load is one
  `batch` call per batch and one `execute` per schema statement.
- **Speed of a load** is that of the `INSERT` statements, about 5,000 to 8,000 rows of 1 kB per second. A restore of the
  same backup into a new deployment is about ten times faster ([Cost and limits](#cost-and-limits)); use `dump` and
  `load` when the target cannot read the backup.

## Schema changes

- **Online index changes.** `CREATE INDEX` and `DROP INDEX`, including `UNIQUE`, move through the F1 states `absent →
  delete_only → write_only → reorg → public` without stopping writes. The backfill reads at a fixed timestamp. Workers
  hold at most two adjacent schema versions, and a version is published only after every holder of the version two
  steps back has gone. A `UNIQUE` build that finds duplicates fails with SQLite's constraint message and leaves nothing
  behind.
- **Other schema changes** are published in one commit that closes the previous schema version. These are `CREATE
  TABLE` (with or without `AS SELECT`), `DROP TABLE`, `CREATE`/`DROP VIEW` and every form of `ALTER TABLE`. An open transaction that used the old
  version fails with `SQLITE_BUSY`; it is retried by the same rule as a conflict (see
  [Transactions](#transactions)). `DROP TABLE` commits without touching the table's keys; they are swept later in
  batches of 256 rows.
  - **Under write load the schema change itself can return `SQLITE_BUSY`.** Its commit reserves every Region, and it
    gives way at once to any transaction that is committing at that moment, on any table. It tries again for up to 15
    seconds and then gives up; the statement can simply be run again. With writes in progress it usually finds a gap
    within a second: measured on the simulator with 6 to 8 writers that never pause, 0.02 to 0.2 seconds, and up to 6
    seconds when one request in eight is lost and Regions restart.
  - Splits narrow that gap. A split and such a schema change exclude each other, and every split adds a Region that
    the schema change must reserve. Automatic splits give way to a waiting schema change (see
    [Who starts a split](#who-starts-a-split)); splits started by hand (`splitRegion`) do not, so a schema change that is
    issued while splits are started back to back can wait for its whole 15 seconds.
- **DDL inside a transaction**: allowed. Drizzle rebuilds a table this way: `CREATE` the new table, `INSERT … SELECT`,
  `DROP` the old one, `ALTER … RENAME`.
  - The changes stay private to the transaction and are published atomically at `COMMIT` (the Q9 model).
  - The first DDL statement registers every Region with `DinfTx` and takes the metadata object's DDL slot. Until the
    transaction ends, other DDL and splits wait.
  - A `ROLLBACK` leaves nothing behind, and the table IDs it used are not reused.

### `ALTER TABLE`

The text of a definition is its source; bound forms (`CHECK`, generated columns, index expressions, partial-index
predicates) are derived from it. `RENAME TO`, `RENAME COLUMN` and `DROP COLUMN` therefore share one procedure
(`src/sql/alter-schema.ts`), run by `DinfMeta` on the newest catalog:

1. Bind the table, its indexes and all views, and note which token refers to which table or column.
2. Replace those tokens only. Aliases, comments and spacing stay as written.
3. Bind the new texts. If one cannot be read any more, the statement fails with SQLite's message, as in
   `error in view v after rename: no such column: a`, and nothing changes. As in SQLite, a view that was already broken
   blocks the statement too, even if it has nothing to do with the table.

Rows are never rewritten. A renamed column keeps its ID and its place in the row. A dropped column leaves its place
unused: the other places do not move, so rows written before the change are read as they are, and a column added later
under the same name gets a new place and never shows the old values.

**`DROP COLUMN` does not erase the values.** It is a logical change, outside the bounded physical erasure described under
[Storage on R2](#storage-on-r2): the dropped values, including those of large columns, stay in
Durable Object storage and in R2 until each row is next updated or deleted. To erase them, rewrite every row after (or
before) the `ALTER TABLE`, for example with `UPDATE t SET a = a`, in portions for a large table. The old versions are
then erased within the usual bound. SQLite rewrites the table as part of `DROP COLUMN`.

Two adjacent catalog versions never serve these changes together: they are published in one commit that every Region
prepares and that closes the older version. A Worker that still holds the older version is refused, takes the new one and
binds its statement again.

`ADD COLUMN` with no value for existing rows (`NOT NULL` without a `DEFAULT`, a `DEFAULT` that reads the clock or `random()`, a
`STORED` generated column, a `CHECK` its own default fails) works on an empty table only, as in SQLite. The statement
reads the table's key range inside a transaction and stops at the first row. That read is validated at commit, so a row
inserted at the same time makes one of the two statements fail or retry. `ADD COLUMN` with a `CHECK` that refers to other
columns, or a `NOT NULL` generated column, reads all rows the same way.

`ANALYZE`, `REINDEX` and `VACUUM` are accepted and do nothing: the planner keeps no statistics, indexes change in the
same transaction as their rows, and space is reclaimed in the background. As in SQLite, unknown names are errors and
`VACUUM` fails inside a transaction.

### Views

The catalog stores a view as its `CREATE VIEW` text. Each statement that reads the view expands the text against the
catalog version it is bound to, so a view follows later changes to its tables, and a view whose table is gone fails
when it is read, as in SQLite. `CREATE VIEW` and `DROP VIEW` are published like the other schema changes. A body that
uses something D∞ refuses is refused by `CREATE VIEW`, not later by the readers. Views are read-only, and `TEMP` views
are refused.

Reading a view costs what the written-out query costs. The optimizer first merges derived tables, CTEs and views into
the query around them (`src/sql/flatten.ts`), and pushes conditions through what cannot be merged: `ORDER BY`, `UNION`
arms, and the `GROUP BY` columns of an aggregate. A boundary stays where the view has `LIMIT` or `DISTINCT`, where a
condition uses a column that is a subquery or `random()`, and on the right side of a `LEFT JOIN` when the query uses a
computed column of the view. `test/view-cost.test.ts` compares rows read and RPCs with the written-out queries.

### Triggers

`CREATE TRIGGER … BEFORE | AFTER INSERT | UPDATE [OF …] | DELETE ON table [WHEN …] BEGIN … END` works as in SQLite: once per
row, in the same transaction as the statement, the newest trigger first, with nested triggers and without recursion
(`recursive_triggers` is always off). The catalog stores the text. A Worker binds the body once per catalog version and
passes the columns of `OLD` and `NEW` to each statement of the body like bound parameters, so `UPDATE counts … WHERE id =
NEW.id` is a primary-key lookup, and the write path is the one every other statement uses. `RAISE(ABORT, …)` is a constraint error, `RAISE(IGNORE)`
skips the row, and the statement's `OR` clause wins over the ones in the body.

`CREATE TRIGGER` closes the older catalog version in every Region, so no row is committed by a Worker that does not know
the trigger. The model is `triggerComplete` in `specs/q9_txn_staged_ddl.qnt`. `DROP TABLE` removes a table's triggers,
and `ALTER TABLE` renames tables and columns inside trigger bodies.

A trigger that updates one shared row (a counter, say) makes every writer of the table conflict on that row. SQLite has
one writer at a time and does not show this.

Differences from SQLite: a row that is not inserted (the statement fails, or `DO UPDATE` runs instead) may use up an automatic
rowid, so later ones have gaps, as without triggers. `ALTER TABLE … RENAME TO` keeps `excluded.` in an `ON CONFLICT` clause of a trigger (SQLite replaces it with the
new table name, which changes what the trigger does).

## What is refused

A refusal is an `UnsupportedError`. Its message starts with `unsupported:` and its code is `UNSUPPORTED`. A refusal is
decided by the statement's text and the schema alone, never by where rows are. A statement refused once is therefore
refused every time, including in development on one Region.

| Area | Refused |
|---|---|
| Statements | `CREATE TEMP TRIGGER`, `INSTEAD OF` triggers, `RAISE(FAIL, …)` and `RAISE(ROLLBACK, …)`, `CREATE TEMP VIEW`, `CREATE VIRTUAL TABLE` (except `fts5`; see [Full-text search](#full-text-search-fts5) for its options), `ATTACH`/`DETACH`, `VACUUM INTO`; the `temp` schema and attached schemas |
| Table definitions | table options other than `WITHOUT ROWID` and `STRICT`, `ON CONFLICT FAIL` and `ON CONFLICT ROLLBACK` on a constraint (`ABORT`, `IGNORE` and `REPLACE` work; `OR FAIL` and `OR ROLLBACK` are refused in statements too) |
| `ALTER TABLE` | nothing that SQLite accepts, except that a generated column added with a reference to itself is an error (SQLite accepts it and fails on reading) |
| Queries | an inner join's `ON` clause that names a table further to the right (write it in `WHERE`), a `RIGHT` or `FULL` join with a table-valued function that refers to the table on its left, `REGEXP`, `MATCH` outside top-level `WHERE … AND` conjuncts on a non-`LEFT JOIN`-nullable FTS5 table (and non-constant `MATCH` right-hand sides or `bm25()` weights), table-valued functions other than `json_each`, `json_tree`, `jsonb_each`, `jsonb_tree` and the `pragma_…()` ones, the first four without arguments, and any of them with an argument that refers to a table on their right |
| DML | an `fts5` table as the target or a direct source of `UPDATE … FROM` (wrap the source in a subquery), an aggregate in its `SET`, and `ORDER BY`/`LIMIT` with it; subqueries in `ON CONFLICT` targets and their `WHERE` (SQLite ignores them on non-partial constraints) |
| `PRAGMA` | see [Schema introspection and `PRAGMA`](#schema-introspection-and-pragma) |
| Distributed queries | anything but a single `SELECT` (and `fts5` scans, which run in Tier 1 only) |
| D1 API | `dump()` (deprecated in D1 too) |

**Foreign keys are recorded, not enforced.** `REFERENCES` and `FOREIGN KEY` are accepted, appear in `sqlite_master` and
`PRAGMA foreign_key_list`, and follow table and column renames. D∞ then behaves as SQLite does with
`PRAGMA foreign_keys = OFF`: a row without a parent can be written, and **`ON DELETE CASCADE`, `SET NULL` and the other
actions do nothing**, so deleting a parent leaves its children. `PRAGMA foreign_keys` always reads 0, and setting it has no
effect. D1 enforces foreign keys by default, so an application moving from D1 must delete the children itself, in the same
transaction or `batch()`. `PRAGMA foreign_key_check` lists the rows without a parent.

`CHECK` constraints behave as in SQLite 3.51, including the order of evaluation (after `NOT NULL`, before uniqueness),
the name in the error message, and the refusal of subqueries. A `CHECK` that reads the clock through a date function
(`date('now')`) fails when a row is written, as in SQLite.

`ON CONFLICT` clauses on `NOT NULL`, `UNIQUE` and `PRIMARY KEY` constraints follow SQLite 3.51: an `OR` clause or an
`ON CONFLICT … DO` clause of the statement wins over them, `REPLACE` constraints are checked last, `NOT NULL ON CONFLICT
REPLACE` stores the column's default, and a clause on `CHECK` is accepted and ignored. A multi-row `UPDATE` visits
its rows in primary key order. SQLite may follow an index instead, so when the rows conflict with each other, `IGNORE` may
keep different rows than SQLite does. A subquery in `SET` that reads the updated table sees the rows written before it runs,
as in SQLite: one that does not depend on the row runs once, when it is first needed.

`STRICT` tables follow SQLite 3.51 as well: the allowed types, the conversion of values, `ANY`, and the point in the row
checks where a type error is raised. `OR IGNORE` does not suppress a type error.

`CREATE TABLE … AS SELECT` creates the table and its rows in one commit: other statements see both or neither. Column names,
the types `INT`, `REAL`, `TEXT`, `NUM` or none, and the text in `sqlite_master` are SQLite's; keys, constraints and
collations are not copied, as in SQLite. It works inside a transaction and follows `ROLLBACK` and savepoints. If the rows it
read change before it commits, it is retried (in a transaction, `COMMIT` fails with `SQLITE_BUSY`). Differences: rowids 1, 2, …
follow the order of the `SELECT`, which without `ORDER BY` is not rowid order; five or more result columns with one name get
consecutive numbers (`a:4`) where SQLite picks random ones; and `SELECT … FROM sqlite_master` does not return the row of
`NULL`s that SQLite shows for the table being created.

Indexes on expressions (`CREATE [UNIQUE] INDEX … ON t (lower(email), a)`) follow SQLite 3.51: what may be written, the
error messages, `ON CONFLICT (lower(email))` targets, and `BINARY` as the default collation of an expression. A query uses
such an index when a condition or a join key contains the same expression, written the same way (`a + 1` does not match
`1 + a`). It never answers a query from the index alone, and does not use it for `ORDER BY`. The expression is evaluated by
the statement that writes the row, so a row it fails on (malformed JSON, say) is refused, as in SQLite. While such an index
is being built outside a transaction, writes that would add a failing row are already refused.

Partial indexes (`CREATE [UNIQUE] INDEX … WHERE`) accept any predicate SQLite accepts, `rowid` included. They enforce
uniqueness, match `ON CONFLICT (…) WHERE` targets, and are selected as scan paths when the query's predicates imply
the index's `WHERE`. Consistent with SQLite, `ON CONFLICT` target `WHERE` is matched by structural equality (not
implication) against partial unique indexes and ignored against non-partial `PRIMARY KEY` / `UNIQUE` constraints; the
one slight relaxation is that D∞ binds `TRUE` and `1` (and `FALSE` and `0`) to the same integer literal, so `ON
CONFLICT` treats them as equal where SQLite distinguishes them.

## Schema introspection and `PRAGMA`

`sqlite_master` (also `sqlite_schema`) is a readable table with SQLite's columns. It holds the text of each `CREATE`
statement, normalized as SQLite does it, and `ALTER TABLE` edits that text in place. It can be used in any query:
joins, `IN`, subqueries, `INSERT … SELECT`. The answer comes from the catalog and reads no Region. Inside a
transaction it includes that transaction's DDL. Outside one, a Worker may answer from a catalog lease that is still
valid, so it can miss another Worker's DDL for as long as the lease lasts; `DinfDatabase.tables()` always reads the
newest catalog.

Differences from SQLite: `rootpage` is only a distinct positive number (D∞ has no pages); there is no
`sqlite_sequence` table (a statement that names it is refused) and there are no rows for FTS5 shadow tables; a `UNIQUE` that
only repeats the `INTEGER PRIMARY KEY` column gets no index, because the key already enforces it and an index would cost one
more write per row (its `sqlite_autoindex` number is still used, so the other names match); a table created before the catalog
stored the text shows a
statement rebuilt from its definition.

A `PRAGMA` is one of three kinds. A real answer comes from the catalog and matches SQLite's columns and values. An
accepted no-op returns SQLite's result shape with the value that is in force in D∞, whatever was set. It is used only
where ignoring the setting makes neither an answer nor durability weaker than what was asked for. Everything else is
refused, because silence would mislead. SQLite ignores an unknown `PRAGMA`; D∞ refuses it.

| Kind | `PRAGMA` |
|---|---|
| Real answer | `table_info`, `table_xinfo`, `table_list`, `index_list`, `index_info`, `index_xinfo`, `database_list`, `collation_list`, `encoding`, `foreign_key_list`, and `foreign_key_check`, which searches the tables for rows without a parent (as a statement only, not as `pragma_foreign_key_check()`) |
| Real answer, can be set | `user_version`, `application_id`. Setting one is a schema change: it is transactional, and it costs as much as other DDL |
| Real answer, read only | `schema_version` (the catalog's version number) |
| No-op, reads a fixed value | `journal_mode` (`wal`), `synchronous` (2), `foreign_keys` and `defer_foreign_keys` (0), `busy_timeout` (0: in an interactive transaction a write conflict fails at once with `SQLITE_BUSY`), `locking_mode` (`normal`), `cache_size`, `mmap_size`, `page_size`, `temp_store`, `auto_vacuum`, `secure_delete`, `journal_size_limit`, `wal_autocheckpoint`, `wal_checkpoint`, `analysis_limit`, `read_uncommitted`, `trusted_schema` (1: no SQL function here has side effects), `automatic_index`, `cell_size_check`, `fullfsync`, `checkpoint_fullfsync` |
| No-op, returns nothing | `optimize`, `incremental_vacuum`, `shrink_memory` |
| Accepted only with the default value | `case_sensitive_like`, `ignore_check_constraints`, `legacy_alter_table`, `query_only`, `recursive_triggers`, `reverse_unordered_selects`, `writable_schema` (all off), `locking_mode = NORMAL`, `encoding = 'UTF-8'` |
| Refused | `integrity_check` and `quick_check` (D∞ checks nothing on request, so `ok` would be a false statement), `page_count` and `freelist_count` (use `DinfDatabase.regions()`), setting `schema_version`, and every other name |

The answering ones, and the fixed values, can also be read as tables: `SELECT … FROM pragma_table_info('t')`. The
argument may be a column of another table in the same `FROM`, as in `FROM sqlite_master m, pragma_table_info(m.name)`,
also under `LEFT JOIN`. The optional second argument, the schema name, must be a string literal. The hidden columns
`arg` and `schema` cannot be referred to.

## Resource limits

A resource limit is the only kind of failure that may depend on data size. It is a `ResourceLimitError` with the message
prefix `resource limit exceeded:` and code `RESOURCE_LIMIT`.

| Limit | Value | Where |
|---|---|---|
| One commit's writes to one Region (encoded keys and values across multi-part WAL) | 16 MiB (`MAX_REGION_COMMIT_BYTES`) | `src/storage/mvcc-store.ts` |
| One raw KV entry / WAL part (fits inside one Durable Object SQLite value with headroom) | 2,000,000 bytes (`MAX_SINGLE_KV_OP_BYTES`) | `src/storage/backend.ts` |
| One TEXT or BLOB column (automatically externalized via co-located TOAST over 64 KiB, or when a row exceeds 512 KiB; primary-key columns stay inline) | 12 MiB (`MAX_TOAST_VALUE_BYTES`) | `src/codec/toast.ts` |
| One TOAST hydration batch (Worker `batchGet` chunking and Tier-2 sub-batching) | `min(4 MiB, maxMemoryBytes / 4)` (`DEFAULT_TOAST_HYDRATION_BATCH_BYTES`) | `src/codec/toast.ts`, `src/exec/operators.ts`, `src/mpp/mpp-executor.ts` |
| One index key (local, global, or unique) | 64 KiB (`MAX_INDEX_KEY_BYTES`) | `src/codec/index-entry.ts` |
| Row values a Region holds in memory while it reads: one scan / all the slots of one read in primary-key order (not an error: pages get smaller, and a row that is larger than its share is fetched alone) | 1 MiB (`CURSOR_PAGE_BYTES`) / 8 MiB (`MERGE_PAGE_BYTES`) | `src/storage/mvcc-store.ts`, `src/exec/coprocessor.ts` |
| Memory of one operator that holds rows: hash aggregate, top-N, window, recursive CTE (its queue and the rows seen by `UNION`), materialized subquery result, the rows of `INSERT … SELECT` and `CREATE TABLE … AS SELECT`, `RETURNING` buffer | 32 MiB (`DEFAULT_MAX_OPERATOR_BYTES`) | `src/exec/` |
| Rows produced by one recursive CTE (an endless recursion ends here or at the memory limit, unless an outer `LIMIT` stops it first) | 1,000,000 (`MAX_RECURSIVE_ROWS`) | `src/exec/recursive.ts` |
| Nesting of one expression: parentheses, function calls, subqueries, `CASE` and prefix operators, plus chains of comparison, `IS`, `IN`, `LIKE`, `BETWEEN` and `COLLATE` (each link is one level) | 250 levels (`MAX_NESTING`) | `src/sql/parser.ts` |
| Width, precision or result of one `printf()` / `format()` call | 16 Mi characters (`MAX_FIELD_CHARS`) | `src/sql/printf.ts` |
| Result of one distributed query | 24 MiB (`MAX_RESULT_BYTES`) | `src/mpp/query-do.ts` |
| Live rows of a Region that one split can move. A split runs inside one alarm invocation and needs about 4.2 requests (Region RPC and R2) per MiB of live rows; 10,000 subrequests per invocation allow about 2 GiB. A larger Region (possible when rows arrive faster than splits finish) fails to split, cools down and is retried hourly. On Workers Paid, raise `limits.subrequests` in the Wrangler configuration (up to 10,000,000) before a bulk load; the next bound is the 15 minutes one alarm may run | about 2 GiB with the default limit; the threshold itself is capped at 2 GiB (`MAX_SPLIT_THRESHOLD_BYTES`) | `src/split/split-policy.ts` |
| One row and its TOAST chunks within a Region. A border is never put inside them, so a Region that consists of one row is not split | one row with all its large values: at most 16 MiB (one commit) | `src/split/boundary.ts`, `src/codec/key.ts` |
| WAL versions merged onto one Region's `.sst` during a distributed scan | 32 MiB; past it the task rebuilds the `.sst` once and fails if the merge is still too large | `src/mpp/r2-snapshot.ts`, `src/mpp/mpp-executor.ts` |
| Distributed query timeout / one task attempt / attempts per task | 30 min / 5 min / 5 | `src/mpp/mpp-planner.ts` |
| Snapshot pin of a distributed query | 10 min (`DEFAULT_PIN_TTL_MS`) | `src/mpp/r2-snapshot.ts` |
| Distributed query results kept by `DinfQuery` | 1 hour (`QUERY_RETENTION_MS`), then its storage is wiped | `src/mpp/query-do.ts`, `src/cloudflare/query-do.ts` |
| Backup: one part / one task / snapshot pin / attempts per task | about 4 MiB (`DEFAULT_PART_BYTES`) / about 600 R2 requests or 256 MiB (`DEFAULT_TASK_R2_OPS`, `DEFAULT_TASK_BYTES`) / 10 min, renewed / 5. [What stops a backup](#cost-and-limits) | `src/backup/parts.ts`, `src/backup/backup.ts` |
| Backup id | `[A-Za-z0-9_-]`, 1 to 64 characters; never reusable after `deleteBackup` | `src/backup/format.ts` |
| One `readBackup` answer (a dump reads a larger object in several calls) | 8 MiB (`MAX_BACKUP_READ_BYTES`) | `src/dump/read.ts` |
| One batch of a load (a larger statement is a batch of its own) | 256 statements or 1 MiB (`DEFAULT_BATCH_STATEMENTS`, `DEFAULT_BATCH_BYTES`) | `src/dump/load.ts` |
| Objects deleted by one `deleteBackup` call | 20,000, then `more: true` | `src/backup/backup.ts` |
| Regions created by one restore | 4,096 on request; by default one per half split threshold of parts, at most 1,024 | `src/backup/restore.ts` |
| Idle Hrana stream | rolled back after 60 s (`DEFAULT_STREAM_IDLE_TTL_MS`) | `src/api/hrana.ts` |
| FTS5 distinct terms per row / total tokens per row | 8,192 / 65,536 (`MAX_FTS_DISTINCT_TERMS_PER_ROW`, `MAX_FTS_TOTAL_TOKENS_PER_ROW`) | `src/codec/fts.ts` |
| FTS5 encoded term length / index write bytes per row | 1,024 bytes / 512 KiB (`MAX_FTS_TERM_BYTES`, `MAX_FTS_OPS_BYTES_PER_ROW`) | `src/codec/fts.ts` |
| FTS5 distinct term/prefix scans per query | 64 (`MAX_FTS_QUERY_TERMS`) | `src/codec/fts.ts` |

As in SQLite, an expression tree may be 1,000 levels high (so `a OR b OR …` may have about 1,000 terms) and a compound
`SELECT` may have 500 terms; more is an ordinary SQL error with SQLite's message.

Parameter numbers run from `?1` to `?10000` (`MAX_PARAM_INDEX`, the counterpart of SQLite's
`SQLITE_MAX_VARIABLE_NUMBER`); a larger number is an ordinary SQL error, decided by the text.

Creating an index on an existing table inside a transaction counts its backfill against the 16 MiB per-Region commit
limit; outside a transaction the backfill runs in pages and has no such limit. A new table filled inside a transaction
is written in batches before the commit, so the Drizzle table rebuild and `CREATE TABLE … AS SELECT` have no such limit
either. Their limit is the Worker's memory: the rows of one `CREATE TABLE … AS SELECT` or `INSERT … SELECT` are held at once
and may take 32 MiB (`DEFAULT_MAX_OPERATOR_BYTES`; a character of text counts as 2 bytes). To copy more, create the table and
copy it in several `INSERT … SELECT` statements. FTS5 `f/` writes
(postings, doclen, and stats stripes) and TOAST overflow chunks also count against the 16 MiB per-commit per-Region
limit.

### Full-text search (FTS5)

`CREATE VIRTUAL TABLE … USING fts5(…)` takes `UNINDEXED` columns, every built-in `tokenize=` (`unicode61`, `ascii`,
`porter`, `trigram`) with all of its options, and the three kinds of content: the table's own rows, `content='t'` with
`content_rowid='id'` (external content), and `content=''` (contentless, with `contentless_delete=1`).

An external-content table stores only the index. Its columns are read from `t` by `content_rowid` when a statement uses
them, so they show the current row of `t`; a rowid that is in the index but not in `t` is SQLite's error
`fts5: missing row …`. A scan without `MATCH` is a scan of `t` itself and uses its keys and indexes. The index changes
only through statements on the FTS5 table:

- `INSERT INTO f(rowid, a, b) VALUES (…)` adds a row and `INSERT INTO f(f, rowid, a, b) VALUES ('delete', …)` removes
  one, given its old values. Each reads one key, whatever the size of the table. `UPDATE` and `DELETE` on `f` also work.
- `INSERT INTO f(f) VALUES ('rebuild')` and `'delete-all'` replace the whole index inside the current transaction. They
  move the table to a new table ID, as `DROP` and `CREATE` in one transaction do, so they are schema changes: they
  conflict with other schema changes, and the old index is removed in the background.
- `'integrity-check'` recomputes the index row by row and compares it. `'optimize'`, `'merge'`, `'flush'`,
  `'automerge'`, `'pgsz'` and SQLite's other tuning commands are checked and have no effect: there are no segments to
  merge.

`'rebuild'` holds the new index in the Worker until the commit. It fails with a `ResourceLimitError`, and changes
nothing, when the index is larger than the 32 MiB operator limit; that is about 50,000 index entries, where a row has
one entry for each distinct term. For a larger table, run `'delete-all'` and then insert the rows in ranges, each in its
own transaction: `INSERT INTO f(rowid, a, b) SELECT id, a, b FROM t WHERE id > ? AND id <= ?`.

`'rebuild'` and `'delete-all'` are refused inside a trigger: the statement that fired it would go on writing to the old
index. `CREATE TRIGGER` refuses a constant command, and the firing statement refuses one that is computed.

The options `prefix`, `columnsize`, `detail`, `contentless_unindexed=1`, `locale=1` and `tokendata=1` are refused, and so
are the functions `snippet()` and `highlight()`, a change of the `rank` configuration, and `RETURNING` on a command.

Intentional SQLite differences (none depends on placement): (1) `ALTER TABLE <fts> RENAME TO <col>`
when `<col>` matches an existing column is rejected up front with `vtable constructor failed` rather than succeeding and
breaking subsequent queries; (2) `bm25()` scores only phrases in matching subtrees, so it does not reproduce SQLite's
`fts5ExprPopulatePoslists` residue when an unmatched `NEAR(...)` appears under `OR`/`NOT` or when `NOT` has an empty
left-hand side, and a few other queries that combine `NEAR` or a prefix with `OR` or `NOT` get other scores too (the
matching rows are the same); (3) `Math.log` vs C `log()` can differ by up to `~2.2e-16` relative error (D∞ stays bit-identical
across Region counts); (4) when a statement removes values that were never indexed, SQLite's `database disk image is
malformed` comes when the totals of the whole table fall below zero, while D∞ looks at those totals only when the counter
of that row's stripe does; and (5) `RETURNING rowid` of a rowid that the table chose gives that rowid, not SQLite's `-1`.

## Known differences from SQLite

The reproductions in `packages/cf-d-infinity/test/open/` assert SQLite's behaviour and fail today. `OPEN=1 npx
vitest run test/open` runs them. None depends on placement.

| Test | Difference |
|---|---|
| `compound-real-column` | When a derived table, CTE or view is a compound query and its column has `REAL` affinity, SQLite reads the integers of the other arms as reals. D∞ keeps them integers (equal value, other `typeof`). |
| `virtual-column-evaluated-eagerly` | D∞ computes the `VIRTUAL` columns that a query uses before it evaluates `WHERE`, so a guard in the same `WHERE` does not protect them (below). |
| `insert-select-lookup-join-order` | `INSERT … SELECT` without `ORDER BY`, whose source starts from an index narrowed by a condition and joins another table by its primary key, numbers the rows in the order the lookups return, not in the order of that index. |
| `using-text-affinity-number` | In a `RIGHT` or `FULL` join of three or more tables with `USING`, a merged column whose first table declares `TEXT` can hold a number of another table. SQLite then joins `5` with `5.0` of an untyped column; D∞ compares them as text. |
| `real-to-text-extreme-exponent` | A `REAL` far outside about 1e±100, turned into text (`CAST(x AS TEXT)`, `x \|\| ''`), can differ in the 15th digit. D∞ rounds the exact value; SQLite 3.51's own arithmetic is not exact there. The number itself is the same. |

In a recursive CTE whose recursive part has the CTE on the right of a `LEFT JOIN`, SQLite 3.51 reads the CTE's columns
as the current row's values even on an unmatched row. D∞ reads them as `NULL`, as in any other `LEFT JOIN`.

Where SQL leaves the choice of a row open, SQLite takes the first one its plan happens to read. D∞ may take another:

- A query without `ORDER BY` returns rows in no promised order. SQLite's order usually follows the rowid; D∞'s follows
  its key layout and Regions (see [Data layout](#data-layout)) and is not made to look like SQLite's.
- Rows that are equal in every `ORDER BY` term. When the query reads one table (also through a view, a derived table or a
  `WHERE`), D∞ orders them by the table's primary key, in the direction of the last written term: `ORDER BY created_at
  DESC` means `ORDER BY created_at DESC, id DESC` (the rowid, when the table has no primary key or one that is not an
  `INTEGER`). Every plan returns this order, so `LIMIT` and `OFFSET` pages do not overlap, whatever index is added or
  dropped later (`src/sql/tie-order.ts`). SQLite returns the same order when it reads an ascending index in the direction
  of the `ORDER BY`. It returns another when it sorts without an index (primary key ascending, also under `DESC`), when it
  reads an index declared `DESC` against its direction, and when an index gives only the first terms. Joins, `GROUP BY`,
  `DISTINCT`, compound queries and window functions keep the order their plan happens to produce.
- A column outside the aggregates and `GROUP BY` (`SELECT k, v, count(*) … GROUP BY k`) comes from some row of the group,
  and so does the value shown for a group of equal but not identical values (`'a'` and `'A'` under `NOCASE`, `1` and
  `1.0`). A bare column next to one `min()` or `max()` comes from that row, as in SQLite.
- A scalar subquery without `ORDER BY` that matches several rows returns one of them.
- `UPDATE … FROM` in which several source rows match one target row uses one of them, as in SQLite. Which one depends on the
  plan, and so on which table a join starts from.
- `INSERT … SELECT` without `ORDER BY` gives automatic rowids in the order of the source table's primary key, or of the
  index that narrows it. SQLite sometimes reads a covering index instead.

A window `sum()` of integers fails with `integer overflow` when the sum of a frame does not fit in 64 bits. SQLite also
fails when only its running sum does not fit, for example on rows it passes before the first frame starts.

When `(a, b) IN (…)` finds no equal row and the right side brings its own collation (`COLLATE`, or a column), SQLite
decides between 0 and `NULL` with the left side's collation. D∞ uses the collation of the comparison for both.

A CTE written `AS MATERIALIZED`, or read in more than one place, is computed once per statement, as in SQLite: when an
expression that reads it is first evaluated, and never if that only stands in a branch that is not taken
(`WHERE 1 OR (SELECT … FROM c)`). A CTE that reads another such CTE follows the same rule. All readers see that one
result, whatever rows the statement has written since. One case differs, and only when the CTE reads the table the
statement writes. In `UPDATE t SET v = (SELECT c.v FROM c WHERE c.id = t.id AND t.kind = 'a')`, SQLite waits for the first
row with `kind = 'a'`, so the CTE can contain rows this statement has already changed. D∞ computes it at the first row that
evaluates the subquery, before that row is written, whatever the subquery's own `WHERE` says.

`UPDATE t SET n = (SELECT r FROM numbered WHERE numbered.id = t.id)`, where `numbered` is a derived table or CTE with a
window function, an aggregate, `DISTINCT` or `LIMIT` over `t`, computes `numbered` once, when the subquery first runs, as
if it were written `AS MATERIALIZED`. SQLite decides by its cost estimate: it computes `numbered` again after each changed
row when, for example, the table has a trigger, the `UPDATE` uses an index on the changed column, or the subquery is in
`RETURNING` or in `DO UPDATE SET`, so the numbers come out different there. Written with `AS MATERIALIZED`, the statement
gives the same result on both. What SQLite decides without an estimate is the same: a derived table that it merges into
the subquery, one that returns at most a few rows (an aggregate without `GROUP BY`, a small `LIMIT`), and
`NOT MATERIALIZED` read the rows changed so far. (SQLite counts a CTE read once in the base of a `CASE x WHEN …` as read
twice, and computes it once.) A subquery in `RETURNING` that does not depend on the row and does not
read `t` directly runs once per statement; SQLite runs it once for the inserted and once for the updated rows of an
upsert. The rule is in `src/sql/dml-subqueries.ts` and is checked by `test/update-reads-itself.test.ts`.

The date and time functions (`date`, `time`, `datetime`, `julianday`, `unixepoch`, `strftime`, `timediff` and
`CURRENT_*`) follow SQLite 3.51 and are compared with it on generated arguments. Three details differ. `'now'` is the
Worker's clock when the statement starts, and stays the same for the whole statement on every Region. `localtime` is
always UTC. The 16th digit of `strftime('%J')` is rounded exactly, where SQLite is very rarely off by one.

`random()` and `randomblob()` run only in the Worker, once per row and per call, with random bytes from the platform's
cryptographic source. A condition that compares them with the leading column of a primary key or an index
(`WHERE id = abs(random()) % 100 + 1`) draws once per statement and uses the index, as in SQLite. A column of a derived
table or CTE is computed once per row, and a CTE that uses them is computed once per statement; SQLite sometimes
computes such a column again at each reference, so `WHERE r < 0 AND r >= 0` over `(SELECT random() AS r …)` can find
rows there. `randomblob()` and `zeroblob()` return at most 16 MiB.

`changes()`, `total_changes()` and `last_insert_rowid()` belong to one connection: an interactive transaction, a Hrana
stream, a D1 `batch()`, or one autocommit call. An autocommit call starts with 0, so read the rowid in the same batch or
transaction, or from `meta.last_row_id` or `RETURNING`. In D1, separate calls usually share a connection.

Every function in SQLite's own list (`PRAGMA function_list` of SQLite 3.51.3, the version `sqlite_version()` returns) is
either there or left out for a reason. A test reads the list from SQLite, calls each scalar function with generated
arguments and compares values, types and error messages. Left out are the functions that need something D∞ does not have:
R-Tree and Geopoly tables, FTS3 and most FTS5 helpers (`highlight`, `snippet`), loadable extensions
(`load_extension`), the error log (`sqlite_log`) and SQLite's own build (`sqlite_source_id`,
`sqlite_compileoption_used`, `sqlite_compileoption_get`). They fail with `no such function`. Three details differ. The
last digit of `sin`, `ln`, `pow` and other transcendental functions can differ, because the math library differs. `TEXT`
is always valid Unicode, so bytes that are not valid UTF-8 become U+FFFD. Functions that stop at a NUL character inside a
`TEXT` in SQLite may read past it.

An expression can fail on some rows only, as `json_extract` does on a value that is not JSON. Conditions are evaluated from
left to right and stop as in SQLite, so a guard written first (`json_valid(x) AND json_extract(x, …)`) protects the rest. A
condition on one table that can fail does not fail a join for a row that the join or the other tables' conditions remove,
and `json_each(x)` is not evaluated when a condition that does not depend on its rows (`json_valid(x)`) is false. A row that
is written gets every error of its `CHECK`, index and generated-column expressions, except inside an `IN` list: D∞ stops at
the first match, and does not read the list when the left side is `NULL`. Whether a statement fails does not depend on the
number of Regions. Which rows reach an expression depends on the plan in SQLite too, so some differences remain.
Write the guard first, or inside `CASE WHEN json_valid(x) THEN … END`. D∞ can fail where SQLite answers:

- `LIMIT` with `ORDER BY`: a row that `LIMIT` cuts off can still fail in an output column.
- A condition on the rowid does not come first by itself: SQLite uses `id = 1` in `json_extract(x, …) = 2 AND id = 1` to
  find the row, D∞ evaluates the terms as written.
- An expression in a condition between two tables (`b.id = json_extract(a.x, …)`), or in a correlated subquery, can be
  evaluated for a row of its table that matches no row of the other one. The same holds for `json_each(?) JOIN t` with an
  empty `t`.
- SQLite turns a `LEFT JOIN` into an inner join when `WHERE` refuses the rows without a match, and merges a derived
  table into the outer query. It then evaluates the outer `WHERE` before `ON` and before the derived table's own
  conditions. D∞ evaluates `ON` and the inner conditions first, so a guard for them belongs next to them.
- `x BETWEEN a AND b` evaluates both bounds, also when the first comparison already decides it. A generated column written with
  a constant (`0 AND f(x)`) evaluates `f(x)`.

SQLite can fail where D∞ answers: it copies the value of `k = 'json'` into the other terms, which removes the guard in
`iif(k = 'json', json_extract(x, …), 0)`. When it reads an index in order, it evaluates the terms that need only the
index first, wherever they are written.

A `DEFAULT` expression that calls a function SQLite does not have (`DEFAULT (now())`) is refused at `CREATE TABLE`.
SQLite accepts the table and fails at the first `INSERT` that needs the default. `PRAGMA read_uncommitted = 1` is accepted
and does nothing, and reading it still returns 0.

Generated columns follow SQLite 3.51 and are compared with it on generated definitions and rows, except where SQLite
loses a type. SQLite gives `excluded.a` the affinity of another column, or none, when the conflict is on the rowid, and
turns a `REAL` generated column that holds a whole number into an `INTEGER` when another expression copies it. D∞ keeps
the declared affinity in both cases.

SQLite computes a `VIRTUAL` column when an expression reads it. D∞ computes the ones a query uses for every row, before it
evaluates `WHERE`. So if a `VIRTUAL` column was added to a table with rows it cannot be computed for, `WHERE json_valid(a) AND
x = 3` fails on such a row, where SQLite skips it. Put the guard in the column: `x AS (CASE WHEN json_valid(a) THEN … END)`.

## Platform facts this relies on

These numbers come from Cloudflare's documentation or were measured on local workerd. Checked on the dates given; the
local measurements were taken on workerd 1.20260730.1 (Miniflare 4.20260730.0), not production.

- **Value size.** One Durable Object SQLite value holds 2,200,000 bytes; one byte more fails with `string or blob too
  big` (local, 2026-11-14). Cloudflare's table lists 2 MB, later 8 MB. D∞ splits commits larger than one value across
  multi-part WAL rows (`wal_<gen>(seq, part)`) and externalizes TEXT/BLOB columns over 64 KiB (or rows over 512 KiB)
  into 512 KiB co-located TOAST chunks in `overflow_latest`.
- **Statements.** 100,000 bytes per statement and 100 bound parameters per Durable Object SQLite statement (local and
  documented). D∞ never sends user SQL to the Durable Object SQLite, so these do not limit user statements.
- **Alarms and input gates.** A Durable Object has one alarm. While a storage operation runs, the input gate holds back
  other events. D∞ multiplexes its maintenance work on the single alarm. An alarm run that waits for R2 or an RPC lets
  requests in, so a run that ends with nothing left to do keeps an alarm that a request set meanwhile. `alarm-owners`
  checks that an object with work left always has an alarm.
- **Automatic retries.** Since 2026-11-05 the runtime retries Durable Object RPCs it could not deliver. D∞'s
  protocols tolerate duplicated and reordered delivery; the simulator injects both.
- **R2.** About one write per second to the same key. D∞ names objects by Region, sequence number and attempt, so the
  same key is written again only when a write is retried.
- **Clocks.** `Date.now()` does not advance during synchronous execution. Clock skew between Durable Objects is not
  published; D∞ tolerates 1 second (see [Time](#time)).
- **Production measurements (Cloudflare Workers Paid, `NRT`, 2026-12-16).**
  - *Generation-table drops vs `DELETE`*: On a 2,000-row × 500-byte DO SQLite table, `DELETE FROM t` billed 2,000
    `rowsWritten`, whereas `DROP TABLE undo_1` billed 2 `rowsWritten` (15 `rowsRead`, `databaseSize` 2.28 MB → 1.05 MB)
    and `DROP TABLE wal_1` billed 0 `rowsWritten` (4 `rowsRead`, `databaseSize` 1.05 MB → 20 KB). `ctx.storage.deleteAll()`
    reclaimed a populated 1.24 MB DO down to 4 KB. Note that `BLOB PRIMARY KEY` inserts bill 2 `rowsWritten` per row
    (table + autoindex), while `INTEGER PRIMARY KEY` inserts bill 1.
  - *Cold startup, clock skew, and fan-out*: The v2 Worker bundle of that day (825 KiB, 199 KiB gzip, no WASM) started
    in 1–3 ms. `lib/cloudflare.js` of 0.1.0-alpha.0 is 1.5 MB (380 KB gzip) before the minification a deploy may add (780 KB,
    250 KB gzip); its startup has not been measured again. Across 8 independent DOs over 5 rounds, measured inter-DO clock spread was at most 7.5 ms (266× inside the
    2,000 ms uncertainty window). 4-parallel DO fan-out averaged 15.2 ms vs 49.0 ms serial (3.22×).
  - *End-to-end OLTP, Split, Drizzle rebuild, and Tier-2 MPP*: Warm 1-Region point `SELECT` had p50 7 ms (min 5 ms) and
    1PC `UPDATE` had p50 29 ms. A live `P → L, R` split over real R2 completed in 2,115 ms total with a 75 ms
    `freeze → commitSplit` write-cutover window and retired `r0` with exact row/sum equality. A 3.68 MB transactional
    Drizzle table rebuild (180 rows × 20 KB, exceeding the 2.2 MB single-WAL limit) completed in 1,253 ms with unique
    index enforcement. Concurrent Tier-1 (`connectLocal`) and Tier-2 (`connectMpp`, real `DinfQuery` + `DinfMppExecutor`
    + R2 `.sst`/`.wal` + DO tail) queries matched identically including causal visibility of an immediately prior commit.
  - *Throughput and maintenance (2026-12-29, a throwaway deployment, generated rows, callers in the same area as the
    objects)*: Single-row `UPDATE`s by key on one Region levelled off at 650 to 800 per second (p50 24 ms with one
    caller); with the table's rows in four Regions the same callers reached 2,000. An `INSERT` into a table with a
    unique and a secondary index (three Regions and a `DinfTx`) had p50 156 ms with one caller and levelled off at
    about 290 per second. A busy Region shows as latency: at about 1,100 RPCs per second one Region took 95 ms per RPC
    while the others took 10 to 25 ms. Splitting that Region by table, and its two busiest tables into four by slot,
    raised the commits of an application's write-heavy workload from about 140 to over 600 per second; splitting other
    Regions had changed nothing. Splitting a Region of about 190 MB by hand took 95 seconds, one of 8 MB about 4
    seconds. With a 32 MiB threshold, 160 MB inserted in 18 seconds were in eight Regions five minutes later, with no
    failed statement on another table meanwhile. A backup of 260 MB (191,000 rows) took 26 seconds and its restore 14
    seconds. Right after such a load a backup is refused (`RESOURCE_LIMIT`,
    [Backup and restore](#backup-and-restore)); a minute later it ran. An alarm that reached the 15-minute limit of the
    platform restarted the MetaDO: the next alarm came seven seconds later and settled the split it had left.
  - *Transient DO provisioning errors*: Cold-booting new SQLite DOs can occasionally return an untagged
    `Error: internal error; reference = <id>` without `retryable: true`; `withRetry` in `src/cloudflare/worker-rpc.ts`
    retries this boundedly (up to 4 attempts, never when `overloaded` is set).

## How it is checked

The checks run on the developer's machine (`scripts/check.sh`), not in hosted CI.

- **Formal models.** Eighteen Quint models (`specs/`, Q1–Q12 plus Q2b to Q2e, Q3b and Q4b) are checked on every run with 281 checks:
  251 TLC runs and 30 `quint test` runs. The TLC runs are exhaustive green runs, 155 red runs against 150 seeded bugs, and
  reachability witnesses. For 112 of the 150 bugs, a fault switch puts the same bug into the code, and a deterministic
  simulator test replays the model's counterexample with the switch off and on. For the other 38, a test drives the same
  ordering on the fixed code only. [model-coverage.md](model-coverage.md) has the table.
- **Deterministic simulator.** All time, timers, randomness and IDs come from a `Runtime`. A simulated cluster derives
  every RPC delay, duplicate, drop and restart from a seed, so a failing seed reproduces exactly.
- **Chaos and history checkers.** Simulated runs layer splits, online DDL, staged DDL, distributed queries and fault
  injection over concurrent SQL workloads. They check balances, indexes against rows, F1 windows, Elle-style
  serializability of key-value histories, and analytical answers against Tier 1. One workload gives its table triggers,
  generated columns, a view and expression, partial and unique indexes, changes those definitions while writers run, and
  then replays every committed transaction in commit order on real SQLite: both must end with the same rows. Another
  takes backups at random moments under writes, Splits, online index builds, `DROP TABLE`, restarts and lost RPCs,
  restores each into a cluster with a different number of Regions, and compares every table, view, index lookup and FTS5
  search with a real SQLite that replays the acknowledged commits up to the backup's timestamp. Each checker also runs with a fault
  switch on, to show that it catches the bug. `scripts/nightly.sh` sweeps more seeds.
- **SQLite oracles.** Differential tests compare results, storage classes and errors with real SQLite. They include
  sqllogictest (`select1`–`select5`, the full set with `SLT_FULL=1`), a SQL compatibility audit and ORM tests
  (Drizzle, `@libsql/client`, the D1 API).
- **Placement and scale oracles.** The same statements run on one Region and on many and must agree. Scale oracles
  count RPCs, bytes per RPC and R2 requests, to catch costs that grow with data size.
- **Cost oracle.** A generator builds schemas and statements in the shapes applications write, and runs each statement on
  two data sizes that have the same matching rows. Where SQLite's query plan reads a number of rows that does not depend
  on the table size, the rows D∞ reads and its RPCs must not grow either (`test/cost-oracle.test.ts`; more seeds with
  `node scripts/sweep.mjs test/cost-oracle.test.ts 1 200`). The answers are compared with SQLite as well, on several
  Regions and inside transactions with uncommitted writes. The causes it found that are not fixed are named in
  `test/cost/oracle.ts` and reproduced in `test/open/cost-index-access.test.ts`.
  A plan line cannot say how far SQLite reads when a statement reads in key order and stops at `LIMIT` with a condition
  on another column, so for that shape the oracle counts the rows SQLite really examined: the condition is wrapped in a
  function that counts its calls (and the plan is checked to be the same with and without it). D∞ must read at most a
  constant multiple of that, plus a share per Region, and take a bounded number of round trips, for conditions that
  match half the rows, one in a hundred, and none.
  The same generator checks reads after the transaction's own writes (`test/reads-after-own-writes.test.ts`): after a
  few inserts, updates and deletes, every `SELECT` must return what SQLite returns, read no more rows than the same
  statement alone plus the keys written, send no more RPCs, and send at most 256 KiB of written keys per request.
  "Alone" is the larger of two runs: on the committed data, and on that data without the written keys, which is what the
  Regions see (an `EXISTS` that only the transaction's own rows satisfy finds nothing there and reads to the end). `test/own-writes-pushdown.test.ts` fixes the kinds of writes (key updates, explicit rowids,
  `OR REPLACE`, savepoints, triggers, large values, partial and expression indexes), and `test/key-order-serial.test.ts`
  runs write-then-read transactions concurrently and replays them on SQLite in commit order.
  A second generator covers large values (`test/large-value-costs.test.ts`, `test/cost/large-values.ts`): tables with
  values stored outside the row (over 64 KiB), rows of about 420 KiB kept inside the row, and small values, on the three
  key forms and four Region layouts. Each statement runs alone and inside a transaction that can write, and the bounds
  come from SQLite's answer: a statement that does not read a large column reads no chunk; one that does reads at most
  the chunks of the values it needs; its round trips are a constant plus one per 2 MiB it has to move, not one per value;
  the Worker receives at most 1.5 times the answer; a Region cursor holds at most 8 MiB. Two mutations applied from the
  test must be found: reading chunks without their known sizes (the response is cut at 1 MiB and the rest waits in
  series), and a Region that takes every column out of the row.
  The rule it enforces is that a value stored outside the row is read only once the statement is known to use it
  (`test/large-value-reads.test.ts`): rows fetched by key have the columns of the remaining condition taken out first,
  and only the rows that pass get their other large values; `IS NULL` and `IS NOT NULL` on a large column are decided
  from the pointer in the row; a Region scan decides from the size in that pointer whether a row fits the response page
  before it reads the value. A scan that fetches rows by key below a top `n` (`ORDER BY … LIMIT`) is given the order
  and `n` (`LIMIT` plus `OFFSET`): it keeps the keys of the best `n` rows seen so far over the whole scan, compared by
  the same code as the top `n` itself. Each batch of rows goes through two stages. The first takes only the columns of
  the condition and the order out of the row, without reading a chunk, and drops the rows that are not among the best
  `n`. The second reads the large values of the rows that remain, in pieces of at most the hydration budget (4 MiB), as
  every other scan does; the condition is not applied a second time. So the values the Worker holds for one scan at
  one time, raw rows and read values alike, stay within that budget plus one row, and the generator checks it for
  every statement (`test/cost/worker-held.ts`). A row that a later batch pushes out has been read for nothing, at most
  `n` rows per batch of 256 (`test/top-n-late-values.test.ts`: the best 3 of 600 rows read 3 to 9 values, 600 before).
  The order and `n` are passed only when nothing but projections lies between the top `n` and the scan, and neither
  the order nor those projections contain a subquery, `random()` or an expression that can fail on a row's value
  (`isPure` in `src/sql/fallible.ts`): dropping a row would skip that expression, and whether the statement fails would
  then depend on the order in which rows arrive, as it does in SQLite.
  A top `n` answered from an index alone, read in its order, stops at the `n`-th row, so the rows after it are never
  evaluated. Regions that each hold a part of the index would each evaluate their own first rows. So when an expression
  can fail, the Worker reads the index in order and evaluates the rows one by one, and whether the statement fails does
  not depend on the number of Regions (`test/error-reach.test.ts`).
  A top `n` that a Region computes (a scan of the table, a key range or a list of keys ordered by a column without an
  index) drops no row and evaluates every expression on every row, as before. It only delays reading: a large value
  that goes to the answer as it is, read by neither the condition, the order nor an expression, is left as its pointer
  until the Region's best `n` rows are final, and then read for those rows. Before reading, the sizes in the pointers
  are checked against the Region's memory limit (32 MiB) and response limit (16 MiB); over either, the Region refuses
  as before and the Worker runs the scan without the top `n` and selects itself, with the same answer, now without
  the Region having read the values first.
  Seven costs remain, named in `KNOWN_LARGE`. Six are reproduced in `test/open/large-value-costs.test.ts`: when a
  table lies on several Regions, each Region reads the large values of its own best `n` rows, so the amount read
  depends on placement while the answer does not (reading only the final rows needs one more round trip); the rows
  skipped by `OFFSET` have their large values read; a statement that selects a `VIRTUAL` column takes every column
  the scan needs out of the row before it selects the best `n`; `length()`, aggregates and conditions over a large
  value are evaluated in the Worker, which receives the values; a statement that reads only small columns of a row
  with large inline values receives the whole row when the Worker reads it by key; an `UPDATE` reads a row over
  64 KiB twice. The seventh is a choice: when the condition itself reads a large column and another large column is
  selected, both are read in one round trip for every row, because reading them in two steps adds a round trip per
  batch of rows.
- **Round trips.** An ORM awaits each statement, so an interactive transaction takes (statements) × (sequential RPC
  steps per statement) × (one round trip). `test/txn-round-trips.test.ts` fixes the steps of the common statement shapes
  inside an open transaction: 2 for a first read, update or delete by a `TEXT` or composite primary key (the key's
  index entry, then the row), 1 by an `INTEGER PRIMARY KEY`, 0 for a row the transaction has already read by key, and
  1 for a single-row `INSERT` that fails on a conflict. The first read of a transaction that touches two Regions takes
  one step more, because one Region fixes the read timestamp before the other is asked.
  `test/point-read-serial.test.ts` runs such transactions concurrently under splits, lost RPCs and clock skew, and
  replays the committed ones in commit order on SQLite; with a switch that leaves reads by key out of the read set, it
  finds transactions that are not serializable. It runs every transaction a second time as one batch, where the keys
  are read ahead. `test/batch-prefetch.test.ts` generates batches that write and then read the same keys and compares
  every answer and error with SQLite; with a switch that makes the transaction look at remembered values before its
  own writes, it finds wrong answers.
- **Dump and load.** `test/logical-dump.test.ts` generates schemas and rows per seed: every kind of key, `STRICT`,
  generated columns, values SQLite reads wrongly from text, values over 64 KiB, rows added before `ADD COLUMN` and
  `DROP COLUMN`, partial and expression indexes, views, triggers and FTS5, on Regions with borders at slot starts and
  inside a slot. It checks three round trips: D∞ → backup → dump → `node:sqlite` must give every row, rowid and storage
  class D∞ gives and the same `sqlite_master`; the dump loaded into a second D∞ must give the same, dump again to the
  same text, and hand out later rowids; and a `sqlite3 .dump` of a `node:sqlite` database, loaded into D∞ and dumped
  again, must give the first database. Mutated dumps (a `1.0` written as `1`, the tail after a NUL, a rowid, a row, the
  `sqlite_sequence` row) must be found. When `sqlite3` is installed, a test also runs the real shell in both directions.
- **workerd.** The Durable Objects, alarms, R2 and Service Bindings are exercised on real workerd through Miniflare.
  `scripts/cloudflare-check.sh` deploys a throwaway Worker and runs a smoke test against it; it is run only when the
  owner asks.
