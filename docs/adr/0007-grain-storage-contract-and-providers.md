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
- 2026-12-07: Reminder firing as built (issue #57).
  - A grain registers a reminder with `ExclusiveContext::register_reminder(name, period)`
    and removes it with `unregister_reminder`. Both write to the store when awaited, not
    at the turn's commit point, and report a store failure to the turn. They act like a
    call to another grain, which ADR 0006 does not recall when the turn is poisoned: a
    failed commit undoes neither. Staging them behind the output gate, like one-way
    messages, was rejected: the turn could not learn that the store refused them, and a
    reminder lost without an error is worse than one that outlives a rolled-back turn.
    A grain that needs the two in step registers before it changes state, or checks its
    state in the hook.
  - The node polls the store every `Config::reminder_poll` (1 s) and fires each due
    reminder of a grain it serves as an exclusive turn of the grain's `#[reminder]` hook,
    admitted like a call: refused while fenced or quarantined, activating the grain if
    needed, under the call timeout. Each firing runs on its own task, so a hook that hangs
    holds up only its own reminder.
  - Only once that turn committed does the node `advance` the reminder. A firing that
    fails stays due and fires again at the next poll: at least once per tick.
  - Every node scans the whole store and skips grains it does not serve; scanning only
    the node's shard ranges is left for when stores grow large.
  - `NodeBuilder::reminders` sets the store. A node with neither storage nor reminders set
    keeps both in one `MemoryStorage`; a node with storage but no reminder store refuses
    to register reminders.
- 2026-12-07: Reminder writes are fenced by Epoch (issue #159). A stored reminder carries
  the Epoch its writer owned the grain's shard under. `ReminderStorage::save` and
  `remove` take the writer's Epoch and refuse with `StorageError::Conflict` when the
  stored reminder has a newer one; `register_reminder` and `unregister_reminder` pass the
  activation's Epoch and answer such a refusal with `CallError::Unavailable`. A deposed
  owner's turn therefore cannot remove or restart a reminder the new owner registered.
  The fence only compares with the stored Epoch: a reminder last written before the
  Handoff still carries the old Epoch, so the deposed owner can still remove or restart
  it until the new owner writes it again. Firing does not rewrite the Epoch. `remove`
  keeps no tombstone, so a deposed owner can also register a name the new owner has not
  registered, or has removed; the reminder then fires on the new owner.
  Reminders stored by fjall before this read as Epoch 0, so, like any reminder last
  written under an older Epoch, they stay unfenced until the owner registers them again. Reminder writes are still not
  staged behind the output gate.
- 2026-12-08: A FoundationDB provider (`raftor-storage-foundationdb`, issue #129). Each
  operation is one FoundationDB transaction that reads the stored version, applies the
  shared `check_write` rule and writes, so it passes the conformance suite like the
  others. A record is one key, the prefix, type id and Grain Key, whose value is its
  Epoch, version and data; FoundationDB's 100,000-byte value limit caps a record at
  99,984 bytes of data. A retry after a commit that may have succeeded counts as success
  when it finds exactly the record that write would have made. The client links
  `libfdb_c`, so the crate builds its provider only with `--cfg raftor_fdb`, and
  `task test:foundationdb` runs its tests in a container. The maintainer allowed `unsafe`
  in this crate alone: its lints are the workspace's with `unsafe_code = "deny"`, and the
  only unsafe call is the client network's start (`foundationdb::boot`) in its test,
  under a scoped `#[expect]`. An application starts that network itself and hands the
  provider an open `Database`.
- 2026-12-08: The FoundationDB provider's clear does not count an ambiguous retry as
  success. A retry after a commit that may have succeeded, which finds the record gone,
  cannot tell its own clear from a newer owner's write and clear in between, so it fails
  with `StorageError::Unavailable` instead.
- 2026-12-09: A node whose storage keeps state on one node also refuses later joins: its
  control plane answers another node's `Join` or `JoinEphemeral` by closing the
  connection, so no second member ever serves its grains. The startup check alone let a
  memory-backed node join a lone fjall node later; grains that moved away and back then
  read the old fjall record.
- 2026-12-09: The Postgres provider reconnects. An operation that finds the connection
  ended opens a new one, one caller at a time; the operation that met the broken
  connection still fails with `StorageError::Unavailable`. `connect` now takes a
  `RuntimeRef`, on which it spawns the task of every connection, the first and each
  reconnect. The socket is still the driver's own, outside `raftor_rt::net`, as the
  2026-12-07 entry says. A reconnect does not migrate.
- 2026-12-09: The fjall and FoundationDB providers share one value layout,
  `raftor_domain::storage::encode_record` and `decode_record`: the Etag's epoch and
  version as big-endian `u64`s (`RECORD_HEADER`, 16 bytes), then the data.
