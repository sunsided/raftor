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
- 2026-12-06: The handshake as built (`raftor_transport::initiate` and `accept`,
  protocol 1).
  - The initiator sends a hello: the magic `RFTR`, the protocol version, the Cluster Id,
    its node id, the traffic kind and its grain type ids. The acceptor checks it and
    answers with its own hello for the same traffic kind. A hello of another protocol
    version decodes only up to the version, so the answer to it cannot name the kind;
    the initiator refuses on the version first.
  - Both sides check protocol, cluster and grain types, so a mismatch ends the
    connection on both, each with a logged reason. The acceptor answers even when it
    refuses, so the initiator can name the mismatch too.
  - In v1 every node registers the same grain types; the sets must be equal.
  - A later protocol keeps the magic and the version first, so an older node still reads
    the version and refuses it cleanly.
- 2026-12-06: Security modes as built (`raftor_transport::security`).
  - `resolve` checks the settings against the cluster size at startup: no mode means
    `tls`, and `tls` without its CA, certificate and key is an error, never a fallback
    to plaintext. Only a setting that names `mesh` runs without Raftor TLS.
    `insecure_dev` with more than one node is refused.
  - `tls` loads one CA as the only trust root on both sides: every node presents its
    certificate and accepts only peers whose certificate that CA signed. Outgoing
    connections check the peer's certificate against the name they dial. At load, the
    node's own certificate must pass the check its peers run, so a certificate paired
    with another cluster's CA fails at startup.
  - Trust model in v1: mutual TLS proves that the peer is *some* member of the cluster,
    not *which* one. The node id in the hello is not bound to the certificate, so a
    member, or anything holding a member's key, can claim another node's id. In `mesh`
    and `insecure_dev` the hello is not authenticated at all; `mesh` relies on the
    mesh's own authorization policy. Binding the node id to the certificate is a
    follow-up.
  - rustls 0.23.48 deprecates its ring provider for lacking post-quantum key exchange.
    Raftor keeps ring as decided above, behind one scoped `#[expect(deprecated)]`.
- 2026-12-06: Grain calls over TCP as built (`raftor::TcpNetwork`, issue #54).
  - `NodeBuilder::cluster` takes a `MemoryNetwork` or a `TcpNetwork`. Both run an
    arriving call through the same check of its route.
  - A node keeps one connection per peer, opened on the first call.
  - A call that finds the connection ended drops it. The call after it connects again.
  - The failed call is not retried, since it may have run.
  - The caller checks that the node it reached is the node it dialed.
  - The acceptor serves only grain traffic until Raft runs over the transport.
  - Each new connection has 10 seconds for TCP, TLS and the handshake, in either
    direction. A peer that stalls cannot hold a task.
  - Over TCP, a caller that stops waiting does not cancel the turn on the owner. The turn
    runs to its end, and its answer is dropped.
  - Sockets come from `raftor_rt::net`, and only app crates use it (ADR 0012).
- 2026-12-06: Raft over the transport as built (`raftor::RaftNetwork`, issue #52).
  - The Raft network lives in the app crate. The tier rules keep `raftor-control` and
    `raftor-transport` apart, since both are features crates.
  - `TcpNetwork` dials a Raft peer at the address in its membership entry. The TLS name
    is the host part of that address. The hello must name the target node.
  - `TcpNetwork` serves cluster traffic on the same port as grain calls, once
    `serve_raft` gives it a Raft instance. Until then it refuses cluster traffic.
  - Each RPC is one request frame and one reply frame. A request frame is a code byte,
    then the postcard bytes. One RPC at a time runs per connection.
  - The codes match the simulation's: 1 to 3 for Raft, 4 to 6 for membership.
  - Any failure drops the connection. The next RPC dials again.
  - Deadlines use openraft's `C::timeout`, which follows the runtime of the type
    configuration.
- 2026-12-07: Fresh nodes and membership over TCP (issue #99).
  - A node states the Cluster Id of its control view in each handshake. A node that
    belongs to no cluster yet states the nil id, and is called fresh.
  - Cluster traffic connects a fresh node to any cluster. It asks for the Cluster Id and
    to join, and a leader replicates to it before it applied the bootstrap.
  - Grain traffic needs both sides in the same cluster. Two clusters with ids never
    connect, so the decision above still holds.
  - A fresh peer may send only `ClusterId` and `Join`. Raft's RPCs and `Drain` need a
    member: a wiped node keeps its node id, and a vote from it could carry a higher term
    and depose the leader.
  - A member is a peer that states a Cluster Id **and** is in the node's Raft membership,
    checked on every frame. A stated id alone proves nothing, since anyone may ask for
    it.
  - There is one exception, for replication only (`AppendEntries`, `InstallSnapshot`).
    A node that is not in its own membership accepts replication from any peer that
    states an id. Such a node is fresh, or a new learner. A new learner can apply the
    bootstrap long before the entry that adds its current leader to the membership. It
    must accept that leader in the meantime. It does not accept a vote: a higher term
    from a stranger would make it refuse its leader.
  - `Join` admits only the node that the handshake named, so no peer joins another.
  - `Join` from a fresh peer is the point of admission. Under `tls` it needs a
    certificate that the cluster's CA signed. Under `mesh` it relies on the mesh's
    authorization (see the trust model above, and #97).
  - Membership RPCs (codes 4 to 6) use the same frames as Raft's, on a connection of
    their own, opened by address.
  - `TcpNetwork` finds a node's grain address in an address book. A running cluster
    reads it from the Raft membership entry of the node.
- 2026-12-07: The node binary (issue #99).
  - `raftor::Server` composes a node over TCP. `account-node` serves the `Account` example
    with it, configured by `RAFTOR_*` environment variables.
  - One port carries grain and cluster traffic. The advertised address goes into the Raft
    membership, and its host part is the TLS name, so it must match the certificate.
  - The cluster size that `resolve` checks is what the node knows at startup: the voters
    it founds the cluster with, or at least two once it names a seed other than itself.
    So `insecure_dev` runs only a node that founds a one-voter cluster alone.
  - On SIGTERM the node leaves (`raftor_membership::leave`) and exits once its Shards
    moved. Grain state lives in each node's memory, so a moved Shard starts anew.
- 2026-12-07: Split ports (issue #51, E6 AC-8).
  - `TcpNetwork::serve_only` serves one traffic kind on a listener. It refuses a
    connection that asks for the other kind, right after the handshake. `serve` keeps one
    port for both.
  - The Raft membership keeps one address per node: the cluster port's. Raft, seeds,
    `Join` and leader hints all go there.
  - A node that serves grain calls apart says so with `advertise_grain`. A caller that
    opens a grain connection first asks the node's cluster port where it serves grain
    calls (RPC code 7, members only). It then dials that address and checks the node id
    on both connections. Without an answer, the call goes to the membership address.
  - The grain address is not replicated. To replicate it, we would change the Raft log,
    the node type and every control test, for an address that only its node needs. The
    cost: each new grain connection needs one extra cluster connection first, to ask.
  - The binary takes `RAFTOR_CLUSTER_LISTEN` and `RAFTOR_CLUSTER_ADVERTISE`. Unset means
    one port.
- 2026-12-07: A peer's node id is bound to its certificate (issue #97).
  - Node ids are random at first start, so certificates cannot carry them. The Raft
    membership binds each node id to an address, so the certificate binds to the host of
    that address instead. Under `tls`, the acceptor checks the peer's certificate:
    - Cluster traffic: a peer in the membership must present a certificate that names the
      host of its entry (DNS name or IP address). This is checked on every frame.
    - Grain traffic: the same check, at accept, against the address book.
    - `Join`: the certificate must name the host of the node's entry, or of the address
      it joins with if it has none. openraft keeps an existing entry's address
      (`AddNodes` does not replace it), so a `Join` cannot move a node.
    - `Drain` speaks only for the peer's own id, as `Join` does.
  - The dialer already checks the server certificate against the host of the address it
    dials, which comes from the membership.
  - A refusal logs at `warn`, with the claimed node id and its address.
  - Residual: a node that is not in its own membership accepts replication without the
    check, since it has no entry for its leader yet. A grain caller with no entry in the
    address book yet, such as a node that joined a moment ago, passes: it impersonates no
    known node.
  - Each node needs a certificate with its own name. A wildcard or a shared certificate
    lets every holder speak for every node it covers, as before this amendment.
  - `mesh` and `insecure_dev` prove no identity, so they skip the check.
- 2026-12-07: Unix domain sockets (issue #102).
  - Wherever an address takes `host:port`, it also takes `unix:<path>`: listen and
    advertise settings, the address book, Raft membership entries and seeds. Nodes on one
    host can then run without a TCP port each. Unix platforms only; elsewhere such an
    address fails with `Unsupported`.
  - The same `Security` mode and handshake protect a socket connection. Under `tls`, a
    `unix:` address has the TLS name `localhost`, since a path names no host: it is the
    name the dialer checks and the name a peer's certificate must carry (#97). The cost:
    any cluster certificate for `localhost` proves any node with a `unix:` address. A
    socket is reachable only from its host, so this is weaker than #97 only among local
    processes.
  - Under `mesh` and `insecure_dev`, the socket's file permissions guard it. Raftor sets no
    mode: the process umask and the directory's permissions decide.
  - Binding replaces a socket file that no listener answers on, left by a node that is
    gone (a connect is refused); it refuses a live socket, a socket it may not connect to,
    and a path that is not a socket. Dropping the listener removes the file, unless the
    process exits first; the next bind replaces a file that a gone listener left.
- 2026-12-07: TLS names for discovered peers (issue #104).
  - DNS discovery resolves a name, such as a Kubernetes headless service, to IPs. A bare
    IP names no certificate a node would get, so the server's discovery lists each peer
    as `<name>@<ip>:<port>`: the node connects to the IP and checks the certificate
    against the name it resolved. Every node's certificate must then carry that service
    name as an extra SAN, beside its own name.
  - Only discovered seeds use this form. Membership entries and advertised addresses
    stay each node's own DNS name, so the #97 check after the join is unchanged. The
    form is accepted wherever an address is dialed, so a static seed may use it too.
  - The trade-off: during the join, any holder of a certificate with the service name may
    answer for any discovered IP, and could point the node at a cluster of its choosing.
    Only the cluster's CA issues such certificates, so this widens trust among its
    holders, not beyond the CA. The joined node's own entry is still its advertised name.
- 2026-12-07: QUIC (issue #103, first part).
  - With the `quic` feature, an address `quic:host:port` listens and dials over QUIC
    (quinn). The prefix carries over to the advertised address and the membership entry.
    The TLS name is the host after the prefix.
  - QUIC runs TLS 1.3 itself. It uses the same certificate and CA as TCP, with the ALPN
    protocol `raftor`. The peer's certificate feeds the same `PeerIdentity`, so the #97
    check binds node ids to certificates over QUIC too.
  - QUIC has no plaintext. A server whose listen address is QUIC refuses `mesh` and
    `insecure_dev` at startup (`SecurityError::QuicNeedsTls`). It does not make up a key.
  - A connection's first bidirectional stream serves as a TCP connection's byte stream.
    The handshake and Raft run on it unchanged. Grain calls get their own streams, as
    described in the next amendment.
  - A build without the feature refuses a `quic:` address with `Unsupported`.
- 2026-12-07: A QUIC stream per grain call (issue #103, second part).
  - Over QUIC, the connection's first stream carries the handshake, and then cluster
    traffic as before. Each grain call then opens a stream of its own: the request, the
    sending side finished, then the answer, in the same frames as over TCP. The
    receiving side serves each stream the peer opens. QUIC bounds the streams at
    `MAX_IN_FLIGHT`, the bound a TCP connection has. A lost packet now holds up its own
    call only.
  - Measured with `task bench:quic-loss`: release build, 64 concurrent callers, 6400
    calls from one node to grains on another, netem loss on the loopback of a container.

    | loss | TCP p50 | TCP p99 | QUIC p50 | QUIC p99 |
    |------|---------|---------|----------|----------|
    | 0 %  | 1.9 ms  | 3.5 ms  | 2.9 ms   | 4.9 ms   |
    | 2 %  | 3.2 ms  | 212 ms  | 4.6 ms   | 9.0 ms   |
    | 5 %  | 4.1 ms  | 215 ms  | 3.1 ms   | 9.4 ms   |

    Under loss, TCP's tail sits at its 200 ms minimum retransmission timeout. QUIC's
    tail stays under 10 ms. Without loss, QUIC costs about 1 ms more per call. Opening
    a stream per call costs more than writing a frame. TCP stays the default.
- 2026-12-07: The admin endpoint (issue #126) is plain HTTP on an address of its own,
  `RAFTOR_ADMIN_LISTEN`, and is off when that is unset. It never shares the grain or
  cluster port, and it has no `TrafficKind`, so nothing in it can reach either
  protocol. It answers `GET` only and changes nothing, but it shows the cluster's
  membership and shard table to anyone who can connect. It has no TLS and no
  authentication. Bind it to loopback or to a pod-local address. With the `sql`
  feature, `/api/sql?q=` runs a query on a fresh in-memory SQLite database that holds
  the same tables. An authorizer allows only reading and an allow-list of aggregate,
  string and number functions. `ATTACH`, `PRAGMA`, DDL, writes, transactions and
  every other function, `load_extension` among them, fail. The schema reads from
  `sqlite_schema`. Value size (1 KiB), query length and result rows are capped. A
  query stops after 200 ms on the runtime's clock. Only one query runs at a time;
  another one meanwhile gets 503. So at most one runtime worker is blocked, and for
  less than the shortest election timeout. DataFusion, which issue #126 named, was
  not used: it pulls in three crates that `cargo deny` flags as unmaintained
  (`chrono`, `chrono-tz`, `humantime`).
- 2026-12-07: Gateways (issue #125). A client that is not a member calls grains through
  a gateway: a member that serves clients on an address of its own,
  `RAFTOR_GATEWAY_LISTEN`, and serves none when that is unset. Clients never share the
  grain or cluster port. Their connection opens with a hello of its own (magic `RFGW`,
  `GATEWAY_PROTOCOL`), which the members' accept refuses, and the gateway refuses a
  member's hello. So a client cannot reach member traffic, even in a plaintext mode.
  - The frames have their own version. A client call carries only the grain, the
    method, its arguments and the time the client waits. The gateway runs it through
    the node's outbound path, as a call made on the node, with a fresh call chain and
    a deadline of the client's time or the node's call timeout, whichever is shorter.
    A client never sends a member request, a granted placement or a migration.
  - Under `tls` the client verifies the gateway against the cluster CA. The gateway
    requires a client certificate signed by a separate client CA,
    `RAFTOR_TLS_CLIENT_CA`. A node refuses to start when that CA also signs its own
    certificate, so a client certificate never passes as a member's. Under
    `insecure_dev` the gateway is plaintext. Under `mesh` it is refused: Raftor cannot
    tell a client from a member there, so it does not serve one.
  - Bounds: 256 connections per gateway, 64 calls in flight per connection, frames of
    at most 16 MiB, and 10 s for the TLS handshake and the hello.
  - A client keeps one connection to one gateway. It moves to the next only when it
    cannot open a connection: dial, TLS or hello, each attempt bounded by 10 s. A
    gateway that hangs is passed over by the next call. A connection whose call got no
    answer in time is dropped, and the next call opens a new one. A call that was
    written is never sent again; if its connection fails, the call fails with `Unavailable`, so it runs at
    most once. Stopping a gateway closes its client connections. A one-way message
    fails at once on a client, since a gateway answers only calls, and a local grain
    type cannot be registered on a client.
- 2026-12-08: Gateway protocol 2 carries the client's trace context (issue #198). A call
  frame has a flags byte before its arguments, and with its trace bit set the client
  span's W3C trace id, span id and flags follow. Protocol 1 clients and gateways refuse
  protocol 2 ones at the hello; before 1.0 that is accepted. A client is not a member, so
  its context is trusted only as far as its connection is: the gateway's `gateway call`
  span joins the client's trace when mutual TLS checked the client, and only links to it
  on a plaintext gateway, where anyone could otherwise write into any trace or force
  export with the sampled flag.
- 2026-12-09: Hardened bounds. A gateway takes one of its 256 client slots only after a
  connection's TLS handshake and hello; at most `CLIENTS_SETTING_UP` (64) connections set
  up at once, and a node listener sets up at most 128 at once, closing one past it at
  once. A gateway closes a client connection with no call in flight that sends no whole
  frame for `CLIENT_IDLE_LIMIT` (5 min); the client opens a new one for its next call. A
  frame's buffer grows with the bytes that arrive rather than the announced length.
  Pipelined calls are written by one task per connection, so a call given up mid-write
  no longer leaves half a frame; a call whose frame exceeds 16 MiB fails with
  `CallError::Transport` and the connection stays up.
- 2026-12-09: The admin endpoint's SQL also caps a statement at 64 columns and a result
  at 4 MiB of column names and values, a number or `NULL` counting 8 bytes. Rows and
  value size alone let a wide cross join build hundreds of MiB within 10,000 rows.
