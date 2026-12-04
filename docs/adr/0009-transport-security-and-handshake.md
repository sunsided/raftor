---
status: accepted
---

# Transport: TCP and rustls, three security modes, a cluster-id handshake

Nodes talk over long-lived TCP connections with length-delimited frames and many pipelined
requests per connection, on the tokio multi-thread runtime. Raft and grain traffic use
separate connections, chosen by a traffic-kind tag, so heartbeats and snapshots never wait
behind grain calls. One listener port is the default; cluster and application traffic can be
split onto separate ports.

Security has three modes: `tls` (default; Raftor does mutual TLS with rustls, loading
certificates from files, which in Kubernetes cert-manager provides), `mesh`
(plaintext inside the pod because a service mesh such as Istio does mutual TLS; allowed with
several nodes only when chosen explicitly), and `insecure_dev` (plaintext, refused with more
than one node). Every connection opens with a handshake carrying protocol version, cluster id
(a UUID created at bootstrap), node id, traffic kind and registered grain type ids; peers
reject mismatches.

## Considered Options

- **QUIC (quinn).** Kept as a later option behind the transport interface: no head-of-line
  blocking, but more CPU per message.
- **gRPC (tonic).** Rejected for the call path: HTTP/2 and protobuf add latency and
  allocations per call.
- **Thread-per-core runtimes** (compio, a tokio `LocalRuntime` per core). Deferred until
  our own benchmarks show a need.

## Consequences

- The cluster id stops two clusters from merging through misconfigured seeds or DNS.

## Amendments

- 2026-12-04: rustls uses the `ring` crypto provider. aws-lc-rs needs CMake and a heavier C
  toolchain, which works against the build simplicity that ADR 0010 gave as a reason for
  dropping RocksDB. aws-lc-rs may be offered later as a feature for FIPS deployments.
- 2026-12-04: The transport interface also allows a future same-host shared-memory transport
  (ADR 0014).
