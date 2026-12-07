---
status: accepted
---

# Grain storage contract and provider order

Each grain has exactly one state record, keyed by Grain Id. The `GrainStorage` interface:
`read(id) -> Option<(bytes, Etag)>`, `write(id, bytes, expected: Etag, epoch) -> Etag`, and
`clear(id, expected)`, where `Etag = (epoch, version)`. A write fails on a version mismatch or
when `stored.epoch > epoch`. Reminders are stored through the same provider under
`(hash(GrainId), GrainId, name)` so a Shard Owner loads them with one range scan; they fire at
least once, and ticks missed during an outage are collapsed into one catch-up firing that
reports how many were missed.

Providers are built in this order: in-memory, then fjall, then Postgres as the first
production provider, then FoundationDB. Because fjall keeps state on one node, the runtime
refuses to start a cluster of more than one node when a grain type uses it.

## Considered Options

- **Multiple named states per grain** (Orleans). Left out: a grain can hold several values in
  one struct.
- **FoundationDB first.** Deferred: strongest consistency, but a separate cluster to operate,
  hard limits (5 s and 10 MB per transaction, 100 KB per value) and a C client library.

## Amendments

- 2026-12-04: Reminders are keyed by `hash(GrainId)`, as stated here. The shard is derived
  from the hash, so a shard's reminders are one range scan, and splits move no data.
  `orleans-to-rust.md` §4.6 ("keyed by shard") was corrected.
- 2026-12-06: Conformance suite. `raftor_domain::storage::conformance::run` (feature
  `conformance`) checks a provider end to end: write versions, version conflicts, Epoch
  fencing (a writer older than the stored Epoch is refused even with the right version),
  clearing, and independence of records. Clearing is not fenced by Epoch separately: it
  needs the exact stored version, which a newer owner's write changes. Every provider's
  tests run it on a fresh store; the in-memory provider does. It writes only to grain
  type `u32::MAX`.
- 2026-12-07: The fjall provider as built (`raftor::FjallStorage`, crate `raftor-storage`,
  issue #55).
  - One `grains` keyspace. A record's key is the grain type id (big-endian) followed by
    the key's canonical bytes; its value is the Etag (epoch, version; 16 bytes), then the
    data. A lock makes each conditional check and its write atomic, and every write and
    clear syncs the journal before it returns.
  - `GrainStorage::single_node_only` says that a provider keeps state on one node; it is
    `false` by default and `true` for fjall. `Server::start` refuses such a provider when
    the configuration names a cluster of more than one node (bootstrap voters, or a seed
    other than the node itself). The in-memory provider stays allowed in clusters, for
    tests and examples.
  - The check runs at startup only. A node that later gets joined by others is not
    refused.
- 2026-12-07: Reminder storage as built (`raftor_domain::reminder`, issue #57).
  - `ReminderStorage` is a trait of its own beside `GrainStorage`, implemented by the
    same providers: `save` (insert or replace), `remove`, `advance` and `scan` of a
    shard-hash range. A conformance suite checks every provider.
  - A reminder is its grain, name, period and next due time, in milliseconds of wall
    time since the Unix epoch, so it survives a restart.
  - `advance` is a compare-and-set: it moves a reminder only from the due time that
    fired. A stale owner that fires late therefore cannot bring back a reminder that was
    removed or registered anew meanwhile.
  - `reminder::fire` holds the catch-up rule: one firing at `now` covers every tick due
    up to `now`, reports how many of them did not fire (`missed`, 0 when on time), and
    moves the next tick to the first one after `now`, on the original phase.
  - In fjall, the `reminders` keyspace keys a reminder by shard hash, type id, key length,
    key bytes and name, so a hash range is one key range. The Postgres provider does not
    store reminders yet.
- 2026-12-07: The Postgres provider as built (`raftor_storage_postgres::PostgresStorage`,
  feature `postgres` of `raftor`, issue #56).
  - One row per grain in `raftor_grains`, keyed by `(type_id, key)`, with `epoch`,
    `version` and `data`. Each conditional write and clear is one statement whose `WHERE`
    clause carries the condition, so Postgres makes it atomic and nodes can share the
    database. A statement that changes no row reads the stored version for the conflict.
  - `connect` applies the migrations the database lacks, in one transaction under a
    transaction-scoped advisory lock, so nodes that connect at once to an empty database
    migrate it once. The one-row `raftor_schema` table counts the migrations applied. A
    database with more migrations than the build knows is refused.
  - `tokio-postgres` without TLS; the connection task runs on the node's runtime. The
    provider opens its own socket, outside `raftor_rt::net`, like any database driver; the
    simulation does not use it.
  - Its tests run against a container (`task test:postgres`, and a service container in
    CI).
