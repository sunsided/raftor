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
