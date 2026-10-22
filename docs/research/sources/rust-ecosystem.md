# Raftor: Rust building blocks for a virtual-actor framework (state as of 2026-10-22)

**How I verified this.** I took versions and dates straight from the crates.io API. Where I give one date it is the newest release; where I say "updated" it is crates.io's `updated_at`, which can lag or lead the last release slightly. Repo activity ("pushed") and star counts come from the GitHub API. Anything marked **[unverified]** comes from my own knowledge or a third-party write-up and I did not confirm it against primary sources. I made no changes to the repo.

---

## 1. Rust actor frameworks

| Crate | Latest | Maintenance signal |
|---|---|---|
| **kameo** | 0.22.2 (2026-07-18) | Very active: 4 releases in July 2026, repo pushed 2026-10-05, 1.4k stars |
| **ractor** + **ractor_cluster** | 0.16.5 (2026-08-07) | Active, pushed 2026-09; 0.16 line started 2026-07-29; ~445k recent downloads |
| **actix** | 0.13.5 (2024-06-09) | The 0.13 API dates from 2022. Repo still gets pushes (2026-10), but the crate is in maintenance mode |
| **coerce** (coerce-rs) | 0.8.11 (2023-10-16) | Dormant: last push 2024-05 |
| **xtra** | 0.6.0 (2024-02-02) | Low activity: last push 2024-11 |
| **bastion** | 0.4.5 (2022-01) | Abandoned: last push 2023-04 |
| **stakker** | 0.2.16 (2026-07-15) | Niche, single-threaded, still maintained |
| **elfo** | 0.1.40 / 0.2.0-alpha.21 (2026-03) | Moderate. Strongest observability story of the group |
| **rio-rs** | 0.7.2 (2026-07-23) | Explicitly Orleans-like ("distributed stateful service framework"), but tiny: 35 stars |
| **orlando-core** | 0.1.0 (2026-06) | Orleans-inspired toy: 3 stars |
| **speare**, **tonari-actor**, **acteur** | — | Minor. acteur has been dead since 2020 |

Sources: [kameo](https://github.com/tqwewe/kameo), [ractor](https://github.com/slawlor/ractor), [coerce-rs](https://github.com/leonhartley/coerce-rs), [elfo](https://github.com/elfo-rs/elfo), [rio-rs](https://github.com/rcelha/rio-rs), [Orlando](https://github.com/Giancarlos/Orlando), and a comparison post at [theari.dev](https://theari.dev/blog/comparing-rust-actor-libraries/). The edacious Zenoh-based virtual-actor prototype is described at [jaysonlennon.dev](https://jaysonlennon.dev/project-edacious).

**Conclusion: there is no mature Orleans-equivalent in Rust.** That is the gap Raftor would fill. The most relevant production references are not "actor libraries":
- **Restate** ([restatedev/restate](https://github.com/restatedev/restate)): a Rust server with keyed, single-writer "Virtual Objects" over a partitioned replicated log (Bifrost). It is Jepsen-tested via [restatedev/jepsen](https://github.com/restatedev/jepsen). This is the closest architectural cousin to Raftor.
- **Golem** ([golemcloud/golem](https://github.com/golemcloud/golem)): durable WASM workers.

**What to learn from each API and internals:**

- **Typed handlers.** kameo and actix use `impl Message<M> for Actor { type Reply; async fn handle(&mut self, msg, ctx) }`. This is one trait impl per message type, using native async fn in traits (kameo dropped `async-trait`).
  - It gives cheap static dispatch locally. The mailbox holds a boxed `dyn DynMessage<A>` envelope, so each send costs one allocation.
  - ractor instead uses a single `Msg` enum per actor plus `handle(&self, myself, msg, &mut State)`. State is separate from the actor "behaviour" struct, which makes restart and re-init clean. RPC goes through `RpcReplyPort<T>` embedded in the enum variant.
  - **For grains:** generate an enum per grain interface (ractor style). That gives a single wire-dispatch point, while you still expose kameo-style ergonomic methods on the generated proxy.
- **Remote dispatch without reflection:**
  - **kameo** uses `#[remote_message("id")]` and `#[derive(RemoteActor)]` macros. These register (actor-id, message-id) → deserialize+handle fn pointers in a **`linkme` distributed slice** (`dep:linkme`, see `macros/src/remote_message.rs`). The wire format is **rmp-serde (MessagePack)** over **libp2p 0.57** (Kademlia for registry/lookup, request-response). Remote refs come from `RemoteActorRef::<A>::lookup("name")`. libp2p gives you NAT traversal and peer discovery that you don't need inside a datacenter, and it is heavyweight.
  - **ractor_cluster** uses `#[derive(RactorClusterMessage)]` on the message enum, with `#[rpc]` variant attributes. On the receiving node, remote actors are untyped `RemoteActor` proxies that forward raw bytes, and the originating node does the decoding.
    - The wire format is **prost**, length-prefixed (big-endian), over TCP with optional tokio-rustls.
    - Authentication is an Erlang-style "magic cookie".
    - Process groups (`pg`) are synced across nodes.
    - It now has a "bring your own transport" `ClusterBidiStream` trait, so you can plug in QUIC ([README](https://github.com/slawlor/ractor/tree/main/ractor_cluster)).
  - **Pattern to copy:** stable numeric/hashed **message type IDs** plus a static registry built with `linkme` or `inventory` (both dtolnay crates; `inventory` 0.3.25 from 2026-10, `linkme` 0.3.37 from 2026-07).
    - Orleans uses the same idea: interface-id plus method-id.
    - Prefer **explicit IDs in the attribute** (`#[grain(id = 0x…)]`, `#[method(id = n)]`) over hashing type names. Names change on refactor; explicit IDs survive.
    - `linkme` doesn't work on every target (wasm caveats); `inventory` uses life-before-main constructors. Both work on Linux.
- **Mailboxes:**
  - kameo: bounded or unbounded tokio mpsc, chosen per actor.
  - ractor: separate channels per priority (signal > stop > supervision > message), so kill and stop pre-empt user messages.
  - actix: its own mailbox with a `Context` and an executor per Arbiter (`LocalSet`-like).
  - **For grains, copy ractor's priority lanes:** deactivate, migrate and ack must bypass the user queue.
- **Supervision:**
  - ractor is Erlang-faithful: linked supervision, a `SupervisionEvent`, and a factory with worker pools.
  - kameo has links and an `on_panic`/`on_link_died` restart policy.
  - Coerce (dormant, but read its code) had the closest prior art to Orleans in Rust: **cluster sharding** (Akka-style shard allocator, shard host, persistent actors with journal and snapshot over Redis), plus a sharded actor registry.
  - Virtual actors don't need supervision trees. A failed activation simply deactivates, and the next call re-activates it.
- **Observability inspirations:** kameo ships a TUI console (supervision tree, mailbox backpressure, deadlock detection, added 2026). elfo has per-actor-group metrics and dumping.

## 2. openraft 0.10

**Status: still alpha.** The latest is **0.10.0-alpha.37 (2026-10-10)**; alpha.34 → alpha.37 shipped between August and October. The 0.9 line (0.9.25) is bugfix-only. The README warns the API may change before 0.10.0 ([repo](https://github.com/databendlabs/openraft), [alpha.37 notes](https://github.com/databendlabs/openraft/releases/tag/v0.10.0-alpha.37)). Your git dependency on `release-0.10` is fine. Pin a **rev or tag** (`v0.10.0-alpha.37`) rather than tracking the branch: alpha.37 alone had breaking changes (`Wait::timeout` became an Option, runtime bounds changed, the sm-rocks snapshot layout changed).

**Features that matter for Raftor** (from `openraft/src/docs/features.md` and `docs/protocol/read.md`):
- **Linearizable reads:**
  - `Raft::ensure_linearizable(ReadPolicy::ReadIndex | ReadPolicy::LeaseRead)`.
  - **Follower reads:** fetch a linearizer from the leader (`get_read_linearizer(policy)` through your own RPC), then `try_await_ready(&local_raft)` on the follower.
  - LeaseRead assumes bounded clock drift.
  - alpha.37 fixed a ReadIndex deadline bug.
  - Third-party note: ReadIndex serializes leader reads per group, roughly one round-trip per batch ([ursula PR](https://github.com/tonbo-io/ursula/pull/340)). Batch your directory lookups.
- **Membership:** `add_learner`, `change_membership` (joint consensus), and a new `append_membership` for single-step changes where quorum intersection is provable. Pre-Vote, `Trigger::transfer_leader`, `Trigger::elect`.
- **Snapshots:** `RaftNetworkV2` lets the application define snapshot transport, i.e. streaming is yours to implement. The example crates `dir-transfer`, `raft-kv-rocksdb` and `sm-rocks` send RocksDB checkpoint directories. That is directly relevant to your rocksstore.
- **Multi-Raft:** there is now an `openraft-multi` crate (`multiraft/`) with `GroupRouter`, `GroupNetworkAdapter` and `GroupNetworkFactory`, so one shared connection pool serves many groups. Example: `examples/multi-raft-kv` (three groups in one process).
  - It is connection-sharing only. There is no heartbeat coalescing or split/merge [unverified beyond the README].
- **Runtimes:** the repo has `rt-tokio`, `rt-compio`, `rt-monoio` and **`rt-sim`**.
  - `rt-sim` is a deterministic single-thread virtual-time runtime, seeded via `OPENRAFT_RT_SIM_SEED`, and CI runs all tests on it. alpha.37 relaxed the Send/Sync bounds on custom runtimes.
  - There are also `tests-turmoil/` and `jepsen/` directories.
- **Other:** `Config::broadcast_submitted_on_append` (p99 −26% on one workload). `metrics-otel` crate.
- **Performance** (README, "minimal" store and network, not real-world):
  - 1 client: 33k puts/s.
  - 256 clients: 1.8M puts/s.
  - 4096 clients: 3.5M puts/s; 5.6M with 4-entry batches.

**Alternatives:**
- **raft-rs** (TiKV) 0.7.0 (2023-03): a stable core that you must drive yourself (tick, Ready loop). Repo pushed 2026-05; slow but used in production by TiKV.
- **raft-engine** 0.4.2 (2024-04): TiKV's log-structured Raft log store. Repo active in 2026-09, but no release in 2.5 years.
- **raftify** 0.1.82 (2024-10): dead.
- **little-raft** 0.2.0 (2022): dead.

For Raftor, openraft remains the right choice: event-driven, async, pluggable runtime, active.

## 3. Async runtimes

| Crate | Latest | Signal |
|---|---|---|
| tokio | 1.54.1 (2026-10-21) | Very active. **`LocalRuntime` stabilized in 1.51 (2026-04-03)**. `LocalSet::id()` stable in 1.49. io_uring for `fs` ops landing incrementally, still behind `--cfg tokio_unstable` + feature `io-uring` |
| compio | 0.19.2 / 0.20.0-beta.1 (2026-09-29) | Very active (pushed 2026-10-21). Completion-based (io_uring, IOCP), thread-per-core |
| monoio | 0.2.4 (2024-08-20) | Repo moved to `monoio-rs` and is active (pushed 2026-10-16), but there has been no crates.io release for 2 years |
| glommio | 0.9.0 (2024-03-25) | Repo pushed 2026-08, but releases stalled. Linux only |
| tokio-uring | 0.5.0 (2024-05-27) | Effectively stalled: last push 2025-07, 98 open issues. Don't use |

- **Production evidence for thread-per-core:** Apache Iggy rewrote its server onto **compio**, thread-per-core and shared-nothing, in 0.6.0 (Dec 2025). Its post describes Tokio's 512-thread blocking pool for disk I/O as the motivation, and a painful migration ([Iggy blog 2026-02-27](https://iggy.apache.org/blogs/2026/02/27/thread-per-core-io_uring/)).
- **Work-stealing vs shard-per-core for actors:** Orleans-style grains are single-threaded by contract, so a grain never needs to migrate between cores mid-turn. That fits shard-per-core well:
  - Hash grain id → core.
  - Each core owns its activation table, so lookups are lock-free.
  - Messages are `!Send`-friendly (`Rc` state, no `Arc`/atomics).
  - Seastar/ScyllaDB lesson: cross-core communication goes through explicit SPSC queues. Never share memory. Keep the network connection on the core that owns the target, or forward once.
  - **Downside:** a hot grain pins one core, and you lose stealing for skewed load. Mitigations are stateless-worker grains (Orleans `[StatelessWorker]`) and rebalancing hash slots between cores.
- **Recommendation:** start on **tokio multi-thread** (ecosystem: tonic, quinn, openraft `rt-tokio`, turmoil and tracing all assume it). Design the activation layer so that each "silo shard" is an executor-agnostic task group owning a partition of grains.
  - That lets you later run N `LocalRuntime`s (one per core, `SO_REUSEPORT` listeners) or move to compio, without API change.
  - Keep grain futures `Send` in v1. Revisit only with benchmarks.
  - I found no rigorous, recent public benchmark of actor workloads comparing tokio work-stealing against TPC [unverified gap]. Build your own (ping-pong, fan-out, skewed-hotspot).

## 4. Transport

| Crate | Latest | Notes |
|---|---|---|
| quinn | 0.11.12 (2026-09-14) | The de-facto Rust QUIC. 130M recent downloads |
| noq | 1.4.0 (2026-10-20) | New. A fork of quinn by n0, used by **iroh 1.x**. Adds multipath and NAT traversal. Not needed in a datacenter |
| s2n-quic | 1.91.0 (2026-10-14) | AWS. Active, solid, smaller ecosystem |
| tokio-quiche | 0.20.1 (2026-10) | Cloudflare quiche wrapper |
| tonic | 0.14.6 (2026-05-07) | gRPC over HTTP/2 (hyper). Mature |
| tarpc | 0.38.0 (2026-08-12) | Google. `#[tarpc::service]` trait → client/server codegen, transport-agnostic |
| irpc | 0.17.0 (2026-06) | n0, QUIC streaming RPC |
| volo | 0.12.4 | CloudWeGo, Thrift/gRPC |
| rustls | 0.23.46 (0.24 in dev) | Default to the aws-lc-rs provider (1.18.2) |
| bytes | 1.12.1 | — |
| tokio-util | 0.7.20 (2026-10-09) | `LengthDelimitedCodec`, `Framed` |

**For actor RPC (many small messages, low latency), I'd recommend:**
- **Raw TCP + `tokio-util` length-delimited framing + rustls**, with your own multiplexing header (correlation id, grain id, interface/method id, flags), **or QUIC via quinn**.
- **Why TCP:** one long-lived TCP connection per node pair (or N per core in a TPC design), with request pipelining, gives the lowest latency and CPU per message. It is also simplest to deterministic-test with turmoil.
  - Drawback: head-of-line blocking. Mitigate by keeping large payloads (snapshots, state transfer) on a separate connection or stream.
  - Orleans itself uses a few TCP connections per silo pair with custom framing.
- **Why QUIC:** independent streams with no HOL blocking, built-in flow control (backpressure per stream and per connection), connection migration, and TLS 1.3 mandatory.
  - Cost: more CPU per byte (userspace crypto plus ack processing). GSO/GRO help on Linux.
  - A good fit if you want per-grain-call streams or large-snapshot streaming alongside small calls.
  - Opening a stream per call is cheap in quinn, but not free [unverified: no fresh numbers found].
- **Avoid tonic/gRPC as the hot path.** HTTP/2 framing plus protobuf plus the tower stack add latency and allocations per call. It is fine for the admin/management API and for openraft network (`examples/raft-kv-memstore-grpc`).
- **Backpressure:** bounded per-connection send queue, per-grain bounded mailbox, credit-based flow control at the application layer for TCP (QUIC gives you stream credits for free), and reject-fast with an "overloaded" response the way Orleans does.
- **Zero-copy:** decode the header from `Bytes` and hand the body slice (`Bytes::slice`, refcounted) to the target core or activation unparsed. Deserialize only inside the grain turn. This pairs naturally with rkyv access-without-copy if you go that route.

## 5. Serialization

| Crate | Latest | Signal |
|---|---|---|
| **bincode** | **3.0.0 (2025-12-16) is a tombstone**. The README says development ceased after a doxxing/harassment incident; 3.0.0's lib.rs is a `compile_error!`; the repo is **archived**. Use 2.0.1 at your own risk, or migrate. Suggested replacements: **wincode** (bincode-compatible, 0.6.3, 2026-10, by Anza), postcard, rkyv | — |
| postcard | 1.1.3 (2025-07-24) | Stable; low churn is fine for this format |
| rkyv | 0.8.18 (2026-08-05) | Active |
| bitcode | 0.6.9 (2025-12-18) | Active repo |
| prost | 0.14.4 (2026-06-07) | Mature |
| capnp | 0.27.2 (2026-09) | — |
| flatbuffers | 25.12.19 | — |
| borsh | 1.8.1 (2026-08) | — |
| musli | 0.2.0 (2026-10-21) | Notable: has an explicit version-tolerant "wire" mode as well as a packed mode |
| bilrost | 0.1016.2 (2026-10) | Protobuf-like, derive-based, no .proto files |
| rmp-serde | 1.3.1 | — |

**[rust_serialization_benchmark](https://github.com/djkoloski/rust_serialization_benchmark)**, `log` dataset, last updated 2026-10-05 on rustc 1.101-nightly:

| Format | Serialize | Deserialize | Size (bytes) |
|---|---|---|---|
| bitcode | 146 µs | 1.46 ms | 704k (smallest) |
| wincode | 191 µs | 1.82 ms | — |
| rkyv | 252 µs | 1.56 ms unvalidated, 1.92 ms validated | 1.01M |
| postcard | 416 µs | 2.34 ms | 725k |
| bilrost | 474 µs | 2.67 ms | — |
| prost | 951 µs | 3.38 ms | 885k |
| rmp-serde (MessagePack, kameo's format) | 1.47 ms | 3.14 ms | — |
| serde_json | 3.6 ms | — | — |

- rkyv **zero-copy access**: ~1.2 ns unvalidated, ~367 µs validated; capnp ~65 ns (on-demand validation).

**Schema evolution (the Orleans `[Id(n)]` equivalent):**
- **No tolerance:** bincode, wincode, postcard, bitcode, borsh, and rkyv (positional; you need a versioned envelope plus migration).
- **Field-tag tolerant:** prost/protobuf, bilrost, capnp, flatbuffers (add-only tables), musli wire mode, and serde with self-describing formats (MessagePack-with-names, CBOR, JSON).

**Recommendation: a two-tier encoding.**
1. **Envelope and RPC header:** a hand-rolled fixed binary layout (IDs, flags, deadlines) for speed.
2. **Grain message arguments and persisted state:** a **tag-tolerant format**.
   - Easiest: generate `prost`/`bilrost`-style field-tagged encoding from your own derive (`#[raftor(id = n)]` on fields, mirroring Orleans), or adopt **bilrost** or **musli** directly.
   - Offer bitcode or postcard as an opt-in "same-version-only, fastest" codec for intra-cluster transient messages, negotiated per connection by schema hash.
   - Avoid rkyv for persisted grain state unless you are ready to write migrations, and always validate (`bytecheck`) on untrusted input.
3. **Replace `serde_json` in the existing RocksDB log store** (it is slow and large in the benchmark). openraft entries are a good fit for postcard/wincode plus an explicit format-version byte.

## 6. Membership and failure detection

| Crate | Latest | Notes |
|---|---|---|
| **foca** | 2.0.0 (2026-08-02) | SWIM + Lifeguard + infection-style dissemination. Sans-io (runtime-agnostic, no_std-capable). Small but steadily maintained (1.0 in 2025-12, 2.0 in 2026-08), 2 open issues |
| **chitchat** | 0.13.0 (2026-08-06) | Quickwit's scuttlebutt anti-entropy KV gossip, with a phi-accrual failure detector. Each node publishes key-values (e.g. load, shard ownership hints). Active (0.10 → 0.13 in 2026) |
| **memberlist** (al8n) | 0.8.5 (2026-06) | A port of HashiCorp memberlist. Active repo (2026-10), small user base |

**Does Raft membership suffice? For authority yes, for liveness no.**
- Raft membership (voters plus learners) should be the **source of truth** for "which silos exist" and for shard → silo ownership: linearizable, fenced by term/log-index.
- But:
  - It scales poorly as a heartbeat bus. Raft heartbeats go only leader → followers, and a 3–5 voter group cannot efficiently probe 100+ silos.
  - Learners don't detect each other's failures.
  - Removing a dead node requires a log write anyway.
- **Pattern** (it mirrors Orleans' membership table plus its probing, and CockroachDB liveness):
  1. A SWIM layer (foca) or chitchat **suspects** a node and reports it to the Raft leader.
  2. The leader commits "node X dead at epoch E" and reassigns its shards.
  3. Silos act only on committed ownership, using an epoch/lease as the **fencing token** on every activation write.
  4. Gossip can also carry soft state such as load for placement.
- For small clusters (≤ ~7–10 nodes), you can get by with all nodes as Raft voters or learners plus leader-side heartbeat timeouts, and skip gossip at first.

## 7. Embedded storage for grain state

| Crate | Latest | Signal / fit |
|---|---|---|
| **rocksdb** (rust-rocksdb) | 0.25.0 (2026-08-16) | You're on 0.22 (2024-02). Releases are ~yearly. The **`rust-rocksdb` fork by zaidoon1** (0.53.0, 2026-09) tracks upstream RocksDB faster. `OptimisticTransactionDB` and `TransactionDB` are exposed. Heavy C++ build |
| **fjall** | 3.1.12 (2026-10-03) | 3.x since 2025-09. Pure-Rust LSM, very active (pushed 2026-10-21), 2.4k stars. Keyspaces/partitions; single-writer transactions plus **optimistic (SSI) transactions** [unverified detail in 3.x API]. The strong pure-Rust choice |
| **redb** | 4.4.0 (2026-10-13) | 4.x since 2026-04. Pure-Rust copy-on-write B-tree, ACID, MVCC readers, **single writer**. Very active, only 4 open issues. Great for read-heavy state |
| **sled** | 0.34.7 stable; 1.0.0-alpha.124 (2024-10) | No release in 2 years. **Avoid** |
| **heed** (LMDB) | 0.23.0 (released today, 2026-10-22) | Meilisearch. Mature, single writer, mmap |
| **slatedb** | 0.17.0 (2026-09-29) | LSM on object storage (S3). Active, pre-1.0, 214 open issues. Interesting for a disaggregated "grain state in S3" tier, but latency is tens of ms on writes |
| **rusqlite** | 0.40.2 (2026-08) | Mature |
| **libsql** | 0.10.0 (2026-10) | — |
| **turso** (formerly limbo, a Rust rewrite of SQLite) | 0.8.3 / 0.9.0-pre (2026-10) | Very active, beta-quality; `limbo` is frozen at 0.0.22 |
| **foundationdb** | 0.11.0 (2026-06) | External cluster. The gold standard for OCC/transactions; you'd be using it as an external dependency |
| **tikv-client** | 0.4.0 (2026-02) | External TiKV cluster; slow cadence |

**Fit for per-grain state with ETags:**
- The Orleans `IGrainStorage` contract is "write(state, expectedETag) → newETag, or an InconsistentStateException".
- Since a single activation is the only writer by design (enforced by Raft-backed ownership plus an epoch fence), you don't need multi-key transactions. You need **conditional put** on one key.
- Encode `etag = (owner_epoch, version u64)` alongside the value:
  - **fjall / RocksDB:** an optimistic transaction (or a merge-free read-check-write under the per-shard single-writer) is sufficient.
  - **redb:** a single write txn per batch, committed with group commit across grains.
- **Embedded state still has to be replicated or recoverable when a node dies.** Options:
  - **(a)** Make grain state part of a per-shard Raft group (multi-raft, openraft-multi). The strongest option, but heavy.
  - **(b)** Use external storage (FoundationDB, Postgres, S3 via SlateDB) as the Orleans-style provider, with embedded caching.
  - **(c)** Replicate only the directory/ownership via Raft and keep state in a pluggable provider.
  - Recommend **(c) for v1** behind a `GrainStorage` trait with an ETag contract, with providers for fjall (local, dev/single-node), FoundationDB/Postgres (prod), and later **(a)** as a "Raft-replicated shard" provider.

## 8. Proc-macros and codegen for grain interfaces

- **Async fn in traits** has been stable since 1.75. **Return Type Notation is still unstable** as of 2026-10:
  - The stabilization PR [rust-lang/rust#138424](https://github.com/rust-lang/rust/pull/138424) was **closed without merging (2025-12-27)**.
  - The tracking issue [#109417](https://github.com/rust-lang/rust/issues/109417) is still open.
  - The 2026 project-goal notes say it is blocked on the next-gen trait solver and TAIT ([2026 goals planning](https://hackmd.io/@rust-types-team/ry7Pl8GvZl)).
  - So you can't write `G::method(..): Send` on stable.
- **Workarounds:**
  - **trait-variant** 0.1.3 (2026-07, rust-lang): `#[trait_variant::make(SendGrain: Send)]` generates a Send variant.
  - **dynosaur** 0.3.1 (2026-07): generates a `DynTrait` wrapper for `dyn`-compatible async traits, boxing futures only on the dyn path.
  - **async-trait** 0.1.92: boxes always.
  - Or, the best option for codegen, **have your macro emit explicit `fn m(&self, ..) -> impl Future<Output=..> + Send`** signatures in the generated client trait/proxy. This needs no RTN.
- **Recommended macro design** (like tarpc's `#[service]`, which generates `Client` plus a `Serve` impl and a Request/Response enum):

```rust
#[raftor::grain_interface(id = 0x1001)]
trait Account {
    #[method(id = 1)] async fn deposit(&self, amt: u64) -> Result<u64, E>;
    #[method(id = 2, read_only, always_interleave)] async fn balance(&self) -> u64;
}
```

  The macro generates:
  1. An `AccountRequest`/`AccountResponse` enum with stable tags.
  2. An `AccountRef` proxy (a `GrainRef<Account>` newtype with `Send` futures: serialize → route → await reply).
  3. A server dispatch fn registered in a `linkme` slice keyed by `(interface_id, method_id)`.
  4. Local fast path: when the target activation is on the same silo, skip serialization (Orleans does deep-copy; in Rust, move ownership).

  Method attributes map Orleans concepts: `[ReadOnly]`, `[AlwaysInterleave]`, `[OneWay]`.
- **Grain implementation side:** `impl Account for AccountGrain` with `&mut self` turn semantics. The macro wraps it so the runtime holds `&mut` exclusively per turn (no `RefCell`/`Mutex`). If you want reentrancy, generate the interleaving rules explicitly.
- **Prior art for this exact shape:** [tarpc](https://github.com/google/tarpc) (0.38.0, 2026-08, active), [remoc](https://crates.io/crates/remoc) 0.20.4 (remote trait objects, `#[rtc::remote]`), and irpc.

## 9. Testing and correctness

| Crate | Latest | Notes |
|---|---|---|
| **turmoil** | 0.7.2 (2026-04-24) | tokio-rs, very active repo (2026-10-20). Simulated network/hosts with real tokio inside one thread; deterministic with a seed if you avoid OS time and randomness. openraft has `tests-turmoil/` |
| **mad-turmoil** | 0.2.1 (2026-02) | From s2.dev: adds libc-level time and randomness interception to turmoil ([s2 DST blog](https://s2.dev/blog/dst)) |
| **madsim** | 0.2.34 (2025-10-11) | Full tokio/tonic/etcd shim simulation. **RisingWave** runs unit, e2e, recovery and scaling suites under madsim in CI ([RisingWave part 2](https://risingwave.com/blog/applying-deterministic-simulation-the-risingwave-story-part-2-of-2/)). Releases have slowed (no release for a year; repo pushed 2026-02) |
| **openraft-rt-sim** | in the openraft repo | Deterministic virtual-time runtime for openraft itself |
| **loom** | 0.7.2 (2024-04) | Exhaustive concurrency permutations for lock-free code (mailbox, activation table). Stable but slow cadence |
| **shuttle** | 0.9.8 (2026-10-20) | AWS. Randomized/PCT concurrency testing that scales further than loom. Active |
| **proptest** | 1.12.0 (2026-10-10) | — |
| **tokio-test** | 0.4.6 (2026-09) | — |
| **stateright** | 0.31.0 (2025-07) | Model checker for distributed protocols in Rust, with a linearizability checker. Good for the directory/placement protocol |
| **kani-verifier** | 0.68.0 | Bounded model checking for unsafe or arithmetic code |
| **cargo-nextest** | 0.9.149 | — |

- **How others test:**
  - **TiKV:** `fail-rs` failpoints across components plus its own cluster test harness.
  - **Restate:** a Jepsen suite in Clojure ([restatedev/jepsen](https://github.com/restatedev/jepsen)).
  - **RisingWave:** madsim.
  - There is no Rust-native Jepsen. Use Jepsen itself, or record histories and check with Elle/Porcupine-style linearizability checkers.
- **Recommendation:** abstract time, randomness, network and spawn behind a `Runtime` trait from day one, as openraft does. Then:
  - Run the whole cluster (openraft plus your transport plus grains) under **turmoil** with seeds in CI.
  - Use **shuttle/loom** for the mailbox and activation-table internals.
  - Use **stateright** for the placement/fencing protocol.
  - Use **proptest** for codec round-trips and schema-evolution compatibility (old encoder → new decoder).

## 10. Observability

- **tracing** 0.1.44 (2025-12): the de-facto standard; stable 0.1 forever.
- **opentelemetry**, **opentelemetry_sdk** and **-otlp** 0.33.1 (2026-10-09), plus **tracing-opentelemetry** 0.34.0 (2026-09). Still pre-1.0 with frequent breaking minors. Logs and traces are fairly stable now; metrics too [unverified per-signal stability claims]. Budget for an upgrade every release.
- **metrics** 0.24.6 (2026-05) with **metrics-exporter-prometheus** 0.18.3, or **prometheus-client** 0.25.1 (OpenMetrics, type-safe labels).
- **tokio-console** / **console-subscriber** 0.5.0 (2025-10): needs `tokio_unstable`. Good in dev.
- **Recommendation:**
  - Propagate W3C trace context in your RPC header so grain-to-grain calls stitch into one trace.
  - Keep per-grain-type metrics (activations, turn latency, mailbox depth, deactivations, rejections) **low-cardinality**: never label by grain id.
  - Copy kameo's console idea later.
  - openraft already ships a `metrics-otel` crate.

## 11. WASM grains

- **wasmtime 50.0.0 (2026-10-20)**: monthly major releases, very active.
- **WASI 0.3** (native async in the component model: `stream`/`future`) was ratified 2026-06-11. Latest point release is 0.3.2 (2026-10-13). **Wasmtime ≥ 46 enables WASI 0.3 and component-model-async by default** ([Bytecode Alliance](https://bytecodealliance.org/articles/WASI-0.3), [wasi.dev](https://wasi.dev/releases/wasi-p3)). WASI 1.0 is rumored for late 2026 or 2027 [unverified].
- **Golem** (golem-rust 3.0.0, 2026-10-19) is the reference for durable, hot-swappable WASM workers with oplog replay.
- **Alternatives:** extism 1.41 (simpler plugin ABI), wasmer 7.5.
- **Cost:**
  - Core-wasm host↔guest calls are on the order of tens of ns.
  - Component-model calls add canonical-ABI lifting and lowering (copying strings, lists and records across linear memory), so cost scales with payload: roughly sub-µs to a few µs for small messages.
  - Instantiation with the pooling allocator and pre-instantiated `InstancePre` is on the order of single-digit µs.
  - Memory is ~64 KiB pages per instance plus guard regions (virtual).
  - These figures are [unverified], from general knowledge. I found no fresh authoritative benchmark; measure them yourself.
- **Implication:** viable for coarse-grained, untrusted or tenant grains (one instance per activation, `Store` per activation, fuel/epoch interruption for preemption). Not for the hot path of chatty fine-grained grains.
- **Design suggestion:** make the grain interface IDL-agnostic so a WIT world can be generated from the same trait later. Treat WASM as a v2 "grain host" plugin, not the core.

## 12. Memory and performance details

- **Per-actor cost:** in kameo, ractor or actix, one actor is ≥1 tokio task (header ~ 64–128 B plus the future's state machine, often hundreds of bytes to KBs) plus a channel (tokio mpsc allocates blocks of 32 slots lazily, plus `Arc` shared state) [approximate, unverified numbers].
  - For millions of mostly-idle grains, **don't spawn a task per activation**.
  - Orleans-style design: an activation is a plain struct in a **slab/arena** (`slab` 0.4.12, or `sharded-slab` 0.1.7 for concurrent), with an intrusive VecDeque inbox.
  - A per-shard scheduler task polls activations that have work (a run-queue of activation indices), so idle grains cost only their state plus a small header.
  - Generational indices (slotmap-style) give safe `ActivationId`s.
- **Channels:**

| Crate | Latest | Notes |
|---|---|---|
| tokio::sync::mpsc | — | Fine, integrates with tokio coop budgeting |
| flume | 0.12.0 (2025-12) | MPMC, sync+async; repo pushed 2026-10 |
| kanal | 0.1.1 (2025-03) | Claims fastest. Few releases, but the repo was pushed 2026-07 |
| crossbeam-channel | 0.5.17 (2026-09) | Sync only |
| async-channel | 2.5.0 | — |
| tachyonix | 0.3.1 | Fast bounded MPSC; stale since 2024 |
| thingbuf | 0.1.6 | Stale |

  For TPC cross-core queues, use bounded SPSC/MPSC rings. Benchmark claims (kanal, tachyonix) are self-reported [unverified].
- **Arc vs ownership:** move owned messages (`Box<Envelope>` or enum by value) into the inbox. Use `Arc` only for genuinely shared immutable payloads (`Bytes` already gives refcounted zero-copy). In TPC mode, `Rc` and `!Send` state remove atomic traffic entirely.
- **Hashing:** **foldhash** 0.2.0 (2025-08) is now hashbrown's default and the fastest general-purpose choice. ahash 0.8.12 (2025-05) is fine but slower to evolve.
  - Grain ids derived from user input are DoS-able with fixed seeds, so keep per-process random seeds (foldhash's `RandomState`).
  - Use **rendezvous or jump consistent hashing** over a fixed number of virtual shards (e.g. 4096 slots) for grain → shard. The Raft state machine maps shard → silo.
- **Concurrent directory cache:** `papaya` 0.2.5 (read-heavy, lock-free), `scc` 3.8.8 (async-aware), `dashmap` 6.2.1 (7.0 rc). Or avoid sharing altogether with per-core caches.
- **Allocator:** mimalloc 0.1.52 or tikv-jemallocator 0.7.0. jemalloc has better introspection; mimalloc is usually a bit faster for small-object churn [unverified per workload].

---

## Recommended stack

| Layer | Crate | Why | Risk |
|---|---|---|---|
| Consensus / orchestration | openraft 0.10 (pin `v0.10.0-alpha.37` tag) + `openraft-multi` later | Already integrated. ReadIndex/LeaseRead, joint consensus, learners, pluggable runtime incl. deterministic `rt-sim` | Alpha API churn; breaking changes every few alphas |
| Raft log / SM storage | rocksdb 0.25 (or the zaidoon1 `rust-rocksdb` fork); fjall 3 as a pure-Rust alternative | Upgrade from 0.22. Checkpoint-based snapshots match the openraft examples | C++ build time; fjall is younger |
| Grain state storage | `GrainStorage` trait with ETag/epoch CAS. Providers: fjall (local), FoundationDB/Postgres (prod), later Raft-replicated shards | Orleans semantics; single-writer plus fencing makes CAS sufficient | Replication of embedded state is unsolved in v1 |
| Runtime | tokio 1.54 multi-thread; activation layer designed per-shard so you can move to `LocalRuntime`-per-core or compio | Ecosystem compatibility now, TPC option later | TPC migration cost (Iggy's experience) |
| Activation model | slab/slotmap arenas + per-shard scheduler, not task-per-actor | Millions of idle grains cheaply; single-threaded turns | Custom scheduler complexity |
| Transport | TCP + `tokio-util` `LengthDelimitedCodec` + rustls (aws-lc-rs), multiplexed. Optionally quinn for streams and snapshots | Lowest per-message overhead; easy to simulate | HOL blocking on TCP; QUIC CPU cost |
| RPC codegen | Own proc-macro (tarpc-like) with explicit interface/method IDs, `linkme` registry, explicit `impl Future + Send` returns | No RTN needed; stable IDs; Orleans-like | Macro maintenance; RTN still unstable |
| Wire / state encoding | Fixed binary header; bilrost or musli (tag-tolerant) for arguments and state; postcard or wincode for the Raft log; bitcode as an opt-in fast path | Schema evolution like Orleans `[Id(n)]` | bilrost and musli are smaller communities; **drop bincode (archived)** |
| Membership | Raft membership as authority + foca (SWIM) for suspicion; chitchat if you want gossiped load | Scales liveness; Raft fences | Two views to reconcile; keep gossip advisory |
| Testing | turmoil (+ mad-turmoil), openraft-rt-sim, shuttle/loom, proptest, stateright, Jepsen later | Deterministic cluster simulation from day one | Requires disciplined time/RNG/network abstraction |
| Observability | tracing + tracing-opentelemetry/OTLP 0.33 + metrics or prometheus-client; tokio-console in dev | Standard | OTel pre-1.0 churn |
| Sandboxed grains (v2) | wasmtime ≥ 46 with WASI 0.3 / component model | Hot-swap and isolation | Per-call ABI cost; fast-moving API (monthly majors) |
| Hashing / collections | foldhash, papaya or scc, mimalloc or jemalloc | Fast, maintained | — |

## Open questions and risks

1. **Where does grain state live, and is it replicated?** This is the biggest architectural choice. If you use Raft-replicated shards (multi-raft), you need many Raft groups per node. openraft-multi only shares connections; heartbeat batching, group split/merge and rebalancing would be yours [verify].
2. **Directory consistency:**
   - Orleans uses an eventually-consistent DHT directory and tolerates rare duplicate activations.
   - Raftor can do strictly single activations via Raft-owned shards plus epoch fencing, at the cost of a ReadIndex/LeaseRead on cache miss.
   - Decide whether LeaseRead's clock assumption is acceptable.
3. **openraft 0.10 GA timing** is unknown. You may ship against an alpha; budget for upgrades.
4. **Send-ness:** there is no RTN on stable, and the closed stabilization PR suggests it is ≥ 2027. Committing to `Send` grain futures blocks `Rc` state; going `!Send` locks you into per-core runtimes.
5. **Reentrancy and deadlocks:** Orleans' call-chain reentrancy needs call-chain IDs in the header and deadlock detection for A→B→A cycles. Decide early.
6. **Schema evolution policy:** commit to field IDs on persisted state from v1. Retrofitting is painful.
7. **TPC vs work-stealing:** there is no good public actor benchmark, so you need your own harness before deciding.
8. **Ecosystem fragility:**
   - The bincode shutdown shows single-maintainer risk.
   - kameo, foca, chitchat and fjall are each largely one or two maintainers.
   - Prefer crates you could fork, and keep codecs and storage behind traits.
9. **Unverified items to check yourself:** fjall 3 OCC API details; WASM per-call costs; per-task memory figures; channel benchmark claims; OTel per-signal stability; whether openraft-multi does any heartbeat coalescing.
