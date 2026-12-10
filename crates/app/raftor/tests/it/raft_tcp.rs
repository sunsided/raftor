//! The control plane over TCP with mutual TLS (issue #52; AC-1 of E6, in one process).
//!
//! Three Raft nodes form a cluster: one founds it, the others join it through membership
//! RPCs over TCP. Their logs replicate, and grain calls find their owner at the address
//! of its Raft membership entry. When the first node stops, the others elect a new
//! leader. A node outside the cluster may ask for the Cluster Id, but not for a vote. A
//! `cfg(test)` module, so helpers may unwrap.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver as _;
use openraft::network::RPCOption;
use openraft::network::RaftNetworkFactory as _;
use openraft::network::v2::RaftNetworkV2 as _;
use openraft::raft::VoteRequest;
use raftor::__private::Grain as _;
use raftor::CallError;
use raftor::CodeDigest;
use raftor::ControlView;
use raftor::GrainId;
use raftor::GrainTypeId;
use raftor::InterfaceId;
use raftor::Listener;
use raftor::Node;
use raftor::NodeBuilder;
use raftor::NodeId;
use raftor::RaftNetwork;
use raftor::TcpNetwork;
use raftor::Uuid;
use raftor::security::Security;
use raftor_control::ControlStateMachine;
use raftor_control::RaftControlNode;
use raftor_domain::control::Admission;
use raftor_domain::control::Command;
use raftor_domain::control::ControlNode as _;
use raftor_domain::control::Rejection;
use raftor_domain::control::Settings;
use raftor_domain::control::ShardLoads as _;
use raftor_domain::control::Status;
use raftor_domain::control::Versions;
use raftor_membership::Discovery;
use raftor_membership::DnsDiscovery;
use raftor_membership::PeerClient as _;
use raftor_membership::Resolver;
use raftor_membership::Startup;
use raftor_membership::StaticDiscovery;
use raftor_membership::join_or_bootstrap;
use raftor_raft_store::FjallLogStore;
use raftor_rt::TokioRuntime;
use raftor_transport::Hello;
use raftor_transport::PROTOCOL;
use raftor_transport::TrafficKind;
use raftor_transport::security::Stream;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::account::Account;
use crate::account::AccountError;
use crate::account::AccountRef;
use crate::account::AccountState;
use crate::tcp::IMPOSTOR;
use crate::tcp::NAME;
use crate::tcp::Scratch;
use crate::tcp::tls;
use crate::tcp::tls_with_impostor;

openraft::declare_raft_types!(
    /// Control-plane commands on tokio, over the real network.
    pub TypeConfig:
        D = Command,
        R = Result<(), Rejection>,
        Node = BasicNode,
);

/// The control node of a test member.
type Control = RaftControlNode<TypeConfig>;

/// One node: its control plane, its grain node, and the task serving its port.
struct Member {
    /// Its control node over Raft.
    control: Arc<Control>,
    /// Its network, for membership RPCs.
    network: TcpNetwork,
    /// Its grain node, routing by `control`.
    node: Node,
    /// The address its membership entry names.
    address: String,
    /// Serves its port.
    serving: JoinHandle<()>,
    /// Holds its Raft log.
    _disk: Scratch,
}

/// A fresh directory for one node's Raft log.
fn disk() -> Scratch {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("raftor-raft-tcp-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    Scratch(dir)
}

/// A Raft instance for node `id`, its RPCs over `network`, its log on `disk`.
async fn raft(id: u64, network: &TcpNetwork, disk: &Scratch) -> Control {
    let log_store = FjallLogStore::<TypeConfig>::open(disk.0.join("raft"))
        .unwrap()
        .inline_io();
    let machine = ControlStateMachine::with_store(log_store.snapshots().unwrap()).unwrap();
    let config = openraft::Config {
        heartbeat_interval: 100,
        election_timeout_min: 300,
        election_timeout_max: 600,
        // One entry per batch, as on a long log. A new node then applies the bootstrap
        // before it gets the later membership entries.
        max_payload_entries: 1,
        ..Default::default()
    };
    let raft = openraft::Raft::new(
        id,
        Arc::new(config.validate().unwrap()),
        RaftNetwork::<TypeConfig>::new(network.raft_dial()),
        log_store,
        machine.clone(),
    )
    .await
    .unwrap();

    RaftControlNode::new(NodeId(id), raft, machine)
}

/// Start node `id` on a port of its own: its control plane, served over TCP, and a grain
/// node that routes by it. It belongs to no cluster yet.
async fn start(id: u64, security: &Security) -> Member {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("{NAME}:{}", listener.local_addr().unwrap().port());
    start_at(id, security, listener.into(), address).await
}

/// Start node `id` serving `listener`, which others reach at `address`, as [`start`]
/// does.
async fn start_at(id: u64, security: &Security, listener: Listener, address: String) -> Member {
    start_with(
        id,
        security,
        listener,
        address,
        NodeBuilder::grain::<Account>,
    )
    .await
}

/// Start node `id` serving `listener` as [`start_at`] does, with the grain types `register`
/// adds.
async fn start_with(
    id: u64,
    security: &Security,
    listener: Listener,
    address: String,
    register: fn(NodeBuilder) -> NodeBuilder,
) -> Member {
    let slot = Arc::new(OnceLock::new());
    let network = TcpNetwork::new(
        security.clone(),
        raftor::membership_addresses(Arc::clone(&slot)),
    );

    let disk = disk();
    let control = Arc::new(raft(id, &network, &disk).await);
    slot.set(Arc::clone(&control)).ok().unwrap();
    let view: Arc<dyn ControlView> = control.clone();
    let node = register(Node::builder().cluster(NodeId(id), view, &network)).build();
    network.serve_control(Arc::clone(&control));
    let serving = {
        let network = network.clone();
        tokio::spawn(async move { network.serve(listener).await })
    };

    Member {
        control,
        network,
        node,
        address,
        serving,
        _disk: disk,
    }
}

/// Make `member` a member: node 1 founds the cluster, the others join through `seed`.
async fn join(member: &Member, seed: &str) {
    join_with(member, &StaticDiscovery::new(vec![seed.to_owned()])).await;
}

/// Make `member` a member, as [`join`] does, through the peers `discovery` finds.
async fn join_with(member: &Member, discovery: &dyn Discovery) {
    let bootstrap = (member.control.id() == NodeId(1)).then_some(Settings { voters: 3 });
    let startup = Startup {
        node: member.control.id(),
        addr: member.address.clone(),
        bootstrap,
        ephemeral: false,
    };
    let runtime = TokioRuntime::new();
    let joining = join_or_bootstrap(
        &startup,
        discovery,
        &member.network,
        &*member.control,
        &runtime,
    );
    joining.await.unwrap();
}

/// Wait until `done` holds, polling every 50 ms for at most 20 seconds.
async fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..400 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting until {what}");
}

/// Nodes 1 to 3, members of one cluster with three voters; returns once each applied the
/// joins.
async fn cluster(security: &Security) -> [Member; 3] {
    form([
        start(1, security).await,
        start(2, security).await,
        start(3, security).await,
    ])
    .await
}

/// Make nodes 1 to 3, `members`, one cluster with three voters; returns once each
/// applied the joins.
async fn form(members: [Member; 3]) -> [Member; 3] {
    let seed = members[0].address.clone();
    for member in &members {
        join(member, &seed).await;
    }

    let voters: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
    let leader = &members[0].control;
    leader
        .raft()
        .change_membership(voters, false)
        .await
        .unwrap();
    let applied = leader.current().last_applied();
    eventually("the joins replicate", || {
        members
            .iter()
            .all(|m| m.control.current().last_applied() >= applied)
    })
    .await;

    members
}

/// Commit the drain of node 1 on whichever of `candidates` leads, retrying while the
/// election settles; the leader that committed it. Panics if none commits within 20
/// seconds. A follower answers `NotLeader`, so only the leader admits.
async fn drain_on_new_leader(candidates: [&Member; 2]) -> &Member {
    for _ in 0..400 {
        for member in candidates {
            if member.control.drain(NodeId(1)).await.ok() == Some(Admission::Admitted) {
                return member;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no new leader committed");
}

/// Three nodes form a cluster over TCP and mutual TLS; their logs replicate, a call runs on
/// the Shard Owner the replicated state names, and when the leader stops the others elect
/// a new one that commits.
#[tokio::test(flavor = "multi_thread")]
async fn the_control_plane_runs_over_tcp() {
    let (_files, security) = tls();
    let members = cluster(&security).await;
    let [first, second, third] = &members;

    // Bootstrap gave every shard to node 1: a call from node 3 crosses TCP to it.
    let account: AccountRef = third.node.get(9);
    assert_eq!(account.deposit(5).await, Ok(5));
    let counts: Vec<usize> = members.iter().map(|m| m.node.activation_count()).collect();
    assert_eq!(counts, [1, 0, 0]);

    first.serving.abort();
    first.control.raft().shutdown().await.unwrap();
    let leader = drain_on_new_leader([second, third]).await;

    let applied = leader.control.current().last_applied();
    eventually("the drain replicates", || {
        [second, third]
            .iter()
            .all(|m| m.control.current().last_applied() >= applied)
    })
    .await;
}

/// The account grain at interface version 2, which still accepts calls of version 1: the
/// build a rolling upgrade rolls out (issue #123).
#[derive(Default)]
pub struct AccountV2;

#[raftor::grain(type_id = 1, interface = 0x1001, version = 2, min_version = 1, state = AccountState)]
impl AccountV2 {
    /// As version 1's `deposit`.
    #[method(id = 1)]
    fn deposit(
        &mut self,
        ctx: &mut raftor::ExclusiveContext<'_, Self>,
        amount: u64,
    ) -> Result<u64, AccountError> {
        let balance = ctx.state().balance;
        let balance = balance
            .checked_add(amount)
            .ok_or(AccountError::BalanceOverflow { balance })?;
        ctx.state_mut().balance = balance;
        Ok(balance)
    }

    /// As version 1's `balance`.
    #[method(id = 3)]
    fn balance(&self, ctx: &raftor::SharedContext<'_, Self>) -> u64 {
        ctx.state().balance
    }
}

/// Node `id` on its own port, with the account grain at version 2.
async fn start_v2(id: u64, security: &Security) -> Member {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("{NAME}:{}", listener.local_addr().unwrap().port());
    let register: fn(NodeBuilder) -> NodeBuilder = NodeBuilder::grain::<AccountV2>;
    start_with(id, security, listener.into(), address, register).await
}

/// A rolling upgrade (issue #123): node 1 runs version 1 of the account interface, nodes 2
/// and 3 version 2, which accepts version 1 as well. Once each stated its versions, a
/// version-2 call to the old node's grain fails at the caller, and a grain on a new node
/// serves callers of both versions.
#[tokio::test(flavor = "multi_thread")]
async fn calls_route_by_interface_version() {
    let (_files, security) = tls();
    let members = form([
        start(1, &security).await,
        start_v2(2, &security).await,
        start_v2(3, &security).await,
    ])
    .await;
    let [first, second, third] = &members;
    let interface = InterfaceId(0x1001);
    for (id, (member, max)) in (1..).zip(members.iter().zip([1, 2, 2])) {
        let statement = raftor_membership::Statement {
            serves: BTreeMap::from([(interface, Versions { min: 1, max })]),
            codes: BTreeMap::new(),
        };
        let runtime = TokioRuntime::new();
        raftor_membership::announce(
            NodeId(id),
            id,
            &statement,
            &member.network,
            &*member.control,
            &runtime,
        )
        .await;
    }
    eventually("every member sees the stated versions", || {
        members
            .iter()
            .all(|m| m.control.current().versions(NodeId(3), interface).is_some())
    })
    .await;
    // Node 3 follows, so its renewal went to the leader over the membership RPC.
    eventually("every member sees node 3's renewal", || {
        members
            .iter()
            .all(|m| m.control.current().incarnation(NodeId(3)) == Some(3))
    })
    .await;

    // Node 1 owns every shard and accepts only version 1.
    let v2: AccountV2Ref = second.node.get(9);
    assert_eq!(v2.balance().await, Err(CallError::VersionMismatch));

    let shard = first
        .control
        .current()
        .shard_of(&grain_of::<AccountV2>(9))
        .unwrap()
        .first;
    first.control.assign(shard, NodeId(2)).await.unwrap();
    let applied = first.control.current().last_applied();
    eventually("the move replicates", || {
        members
            .iter()
            .all(|m| m.control.current().last_applied() >= applied)
    })
    .await;

    let v1: AccountRef = first.node.get(9);
    assert_eq!(v1.deposit(5).await, Ok(5), "a version-1 caller");
    let v2: AccountV2Ref = third.node.get(9);
    assert_eq!(v2.deposit(2).await, Ok(7), "a version-2 caller");
    assert_eq!(second.node.activation_count(), 1);
}

/// A follower states the digest of a grain type's code through the leader (issue #197).
/// Restarted with another component under the same versions, it replaces the digest, and
/// restarted with a compiled-in grain type, it clears it.
#[tokio::test(flavor = "multi_thread")]
async fn members_state_their_code() {
    let (_files, security) = tls();
    let members = form([
        start(1, &security).await,
        start(2, &security).await,
        start(3, &security).await,
    ])
    .await;
    let grain_type = GrainTypeId(7);
    let third = &members[2];
    for digest in [
        Some(CodeDigest::Sha256([1; 32])),
        Some(CodeDigest::Sha256([2; 32])),
        None,
    ] {
        let statement = raftor_membership::Statement {
            serves: BTreeMap::new(),
            codes: BTreeMap::from([(grain_type, digest)]),
        };
        let runtime = TokioRuntime::new();
        raftor_membership::announce(
            NodeId(3),
            3,
            &statement,
            &third.network,
            &*third.control,
            &runtime,
        )
        .await;
        eventually("every member sees node 3's code", || {
            members
                .iter()
                .all(|m| m.control.current().code(NodeId(3), grain_type) == digest)
        })
        .await;
    }
}

/// The id of grain `key` of type `G`.
fn grain_of<G: raftor::__private::Grain>(key: u64) -> raftor::GrainId {
    raftor::GrainId::new(G::TYPE_ID, key)
}

/// A node asks the members for the load on their shards (issue #122): the calls each
/// grain took, summed per shard, read from the owner over TCP; asking again starts over.
#[tokio::test(flavor = "multi_thread")]
async fn members_report_the_load_on_their_shards() {
    let (_files, security) = tls();
    let members = cluster(&security).await;
    let [first, second, third] = &members;

    for key in 1..=5_u64 {
        let account: AccountRef = third.node.get(key);
        for _ in 0..key {
            assert_eq!(account.deposit(1).await.map(|_| ()), Ok(()));
        }
    }

    // Node 2 owns nothing: every load is node 1's, read over the network.
    let loads = second.network.shard_loads().await;
    let calls: u64 = loads.values().map(|load| load.calls).sum();
    let hottest = loads.values().map(|load| load.hottest).max();
    assert_eq!((calls, hottest), (15, Some(5)), "{loads:?}");
    let state = first.control.current();
    let fifth = state
        .shard_of(&GrainId::new(Account::TYPE_ID, 5_u64))
        .unwrap();
    let load = loads[&fifth.first];
    assert_eq!(load.hottest, 5, "grain 5 took 5 calls: {load:?}");
    assert!(load.calls >= 5, "{load:?}");
    assert!(
        loads
            .keys()
            .all(|&shard| state.shard(shard).is_some_and(|s| s.owner == NodeId(1)))
    );

    assert_eq!(second.network.shard_loads().await, BTreeMap::new());
}

/// Three nodes on Unix sockets form a cluster and call grains, with no TCP port (issue
/// #102). Under mutual TLS, each dials a socket under the name `localhost` (ADR 0009).
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_run_over_unix_sockets() {
    let (_files, security) = tls();
    let dir = tempfile::tempdir().unwrap();
    let mut started = Vec::new();
    for id in 1..=3 {
        let path = dir.path().join(format!("node-{id}.sock"));
        let address = format!("unix:{}", path.display());
        let listener = Listener::bind(&address).await.unwrap();
        started.push(start_at(id, &security, listener, address).await);
    }
    let Ok(members) = <[Member; 3]>::try_from(started) else {
        unreachable!("three nodes started")
    };
    let forming = tokio::time::timeout(Duration::from_secs(60), form(members));
    let members = forming.await.expect("the cluster formed within a minute");

    let account: AccountRef = members[2].node.get(9);
    assert_eq!(account.deposit(5).await, Ok(5));
    let account: AccountRef = members[1].node.get(9);
    assert_eq!(account.balance().await, Ok(5));
    let counts: Vec<usize> = members.iter().map(|m| m.node.activation_count()).collect();
    assert_eq!(
        counts,
        [1, 0, 0],
        "node 1 owns every shard after the bootstrap"
    );
}

/// Nodes find each other through DNS discovery that resolves the cluster's name to an
/// IP, as a headless service does (issue #104, ADR 0009). The founder finds only itself,
/// which reports no cluster yet, and founds one. The next node dials the IP, checks the
/// peer's certificate against the name, and joins; its membership entry keeps its own
/// name, not an IP.
#[tokio::test(flavor = "multi_thread")]
async fn nodes_find_each_other_through_named_dns_discovery() {
    let (_files, security) = tls();
    let first = start(1, &security).await;
    let second = start(2, &security).await;
    let port = first.address.rsplit_once(':').unwrap().1.parse().unwrap();
    let resolver: Resolver =
        Arc::new(|_name| Box::pin(async { Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]) }));
    let discovery = DnsDiscovery::with_resolver(NAME, port, resolver).named();

    let founding = tokio::time::timeout(Duration::from_secs(30), join_with(&first, &discovery));
    founding
        .await
        .expect("the founder found only itself and founded");
    let joining = tokio::time::timeout(Duration::from_secs(30), join_with(&second, &discovery));
    joining.await.expect("the node joined through the IP");

    let entry = membership_entry(&first.control, 2);
    assert_eq!(entry.as_deref(), Some(second.address.as_str()));
}

/// A node outside the cluster learns the Cluster Id, but its vote request is refused: a
/// wiped node keeps its id, and a higher term from it must not depose the leader.
#[tokio::test(flavor = "multi_thread")]
async fn a_fresh_node_may_ask_but_not_vote() {
    let (_files, security) = tls();
    let members = cluster(&security).await;
    let stranger = start(4, &security).await;

    let cluster_id = stranger
        .network
        .cluster_id(&members[0].address)
        .await
        .unwrap();
    assert_eq!(cluster_id, members[0].control.current().cluster_id());

    let mut factory = RaftNetwork::<TypeConfig>::new(stranger.network.raft_dial());
    let target = BasicNode::new(members[0].address.clone());
    let mut connection = factory.new_client(1, &target).await;
    let vote = VoteRequest::new(openraft::Vote::new(99, 4), None);
    let option = RPCOption::new(Duration::from_secs(2));
    assert!(connection.vote(vote, option).await.is_err());

    let term = members[0]
        .control
        .raft()
        .metrics()
        .borrow_watched()
        .current_term;
    assert!(term < 99, "the stranger's term reached the leader: {term}");
}

/// A node declared dead stays out: the leader neither renews nor admits it, and appends
/// nothing for asking, and the node itself, once it learns it, refuses to count as a
/// member, so a restart with its disk fails instead of retrying forever.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_node_stays_out() {
    let (_files, security) = tls();
    let members = cluster(&security).await;
    let (leader, dead) = (&members[0].control, NodeId(3));
    leader.declare_dead(dead).await.unwrap();
    let last_log = || leader.raft().metrics().borrow_watched().last_log_index;
    let before = last_log();

    assert!(leader.renew(dead, 1).await.is_err(), "renewed a dead node");
    let address = members[2].address.clone();
    assert!(
        leader.admit(dead, address, false).await.is_err(),
        "admitted a dead node"
    );
    assert_eq!(last_log(), before, "refusals appended to the log");

    let zombie = &members[2].control;
    eventually("node 3 learns it is dead", || {
        zombie.current().status(dead) == Some(Status::Dead)
    })
    .await;
    assert!(
        zombie.is_member().await.is_err(),
        "a dead node counts as a member"
    );
}

/// A follower sends a renewal it does not list on to the leader instead of refusing it: a
/// node that just joined asks itself first, before its own state lists it.
#[tokio::test(flavor = "multi_thread")]
async fn a_follower_forwards_a_renewal_it_does_not_list() {
    let (_files, security) = tls();
    let members = cluster(&security).await;
    let follower = &members[1].control;

    let asked = follower.renew(NodeId(9), 1).await.unwrap();
    assert!(
        matches!(asked, Admission::NotLeader { leader: Some(_) }),
        "the follower answered {asked:?}"
    );
}

/// A raw cluster connection to `address` from node `node`, stating `cluster`, past the
/// handshake; it bypasses the node's own rules, as a peer that ignores them would.
pub(crate) async fn raw(
    address: &str,
    security: &Security,
    node: u64,
    cluster: Uuid,
) -> Box<dyn Stream> {
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut stream = security.connect(stream, NAME).await.unwrap();
    let hello = Hello {
        protocol: PROTOCOL,
        cluster,
        node: NodeId(node),
        kind: TrafficKind::Cluster,
        grain_types: [Account::TYPE_ID].into(),
    };
    raftor_transport::initiate(&mut stream, &hello)
        .await
        .unwrap();
    stream
}

/// Whether the node answers RPC `code` with `payload` on `stream`, rather than closing it.
pub(crate) async fn answers(
    stream: &mut Box<dyn Stream>,
    code: u8,
    payload: &impl serde::Serialize,
) -> bool {
    let frame = postcard::to_extend(payload, vec![code]).unwrap();
    // A refused connection may close before the frame is out.
    raftor_transport::write_frame(stream, &frame).await.is_ok()
        && matches!(raftor_transport::read_frame(stream).await, Ok(Some(_)))
}

/// A peer that states the real Cluster Id but is not in the membership cannot vote, and no
/// peer may ask to join for another node.
#[tokio::test(flavor = "multi_thread")]
async fn a_stated_cluster_id_admits_no_stranger() {
    let (_files, security) = tls();
    let members = cluster(&security).await;
    let address = &members[0].address;
    let cluster_id = members[0].control.current().cluster_id().unwrap();

    let mut stranger = raw(address, &security, 99, cluster_id).await;
    let vote = VoteRequest::<TypeConfig>::new(openraft::Vote::new(99, 99), None);
    assert!(
        !answers(&mut stranger, 2, &vote).await,
        "a stranger's vote was answered"
    );
    let term = members[0]
        .control
        .raft()
        .metrics()
        .borrow_watched()
        .current_term;
    assert!(term < 99, "the stranger's term reached the leader: {term}");

    let mut fresh = raw(address, &security, 98, Uuid::nil()).await;
    let join = (7_u64, "localhost:1".to_owned());
    assert!(
        !answers(&mut fresh, 5, &join).await,
        "a join for another node was answered"
    );
    let mut fresh = raw(address, &security, 98, Uuid::nil()).await;
    assert!(
        answers(&mut fresh, 4, &()).await,
        "the Cluster Id was not answered"
    );

    // A node outside its own membership accepts replication from any peer with an id,
    // but no vote: a stranger's term would make it refuse its leader.
    let outsider = start(5, &security).await;
    let mut stranger = raw(&outsider.address, &security, 99, cluster_id).await;
    let vote = VoteRequest::<TypeConfig>::new(openraft::Vote::new(99, 99), None);
    assert!(
        !answers(&mut stranger, 2, &vote).await,
        "a fresh node answered a vote"
    );
}

/// A node that joins after the leader changed catches up one entry at a time. It applies
/// the bootstrap long before the entry that made its leader a member: it must not refuse
/// that leader meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_joins_under_a_later_leader() {
    let (_files, security) = tls();
    let members = cluster(&security).await;
    let [first, second, third] = &members;
    first.serving.abort();
    first.control.raft().shutdown().await.unwrap();
    let leader = drain_on_new_leader([second, third]).await;

    let late = start(4, &security).await;
    // The leader admits a learner once it caught up, so a refused leader hangs the join.
    let joining = join(&late, &leader.address);
    tokio::time::timeout(Duration::from_secs(20), joining)
        .await
        .expect("the late node caught up with its leader");
    let applied = leader.control.current().last_applied();
    eventually("the late node catches up", || {
        late.control.current().last_applied() >= applied
    })
    .await;
}

/// A peer whose certificate names another host cannot speak for a member: it gets no
/// member-only answer under the member's id, and it cannot join as a member (issue #97).
/// The member's own certificate gets the answer.
#[tokio::test(flavor = "multi_thread")]
async fn an_impostor_cannot_speak_for_a_member() {
    let (_files, security, impostor) = tls_with_impostor();
    let members = cluster(&security).await;
    let address = &members[0].address;
    let cluster_id = members[0].control.current().cluster_id().unwrap();

    let mut real = raw(address, &security, 2, cluster_id).await;
    assert!(answers(&mut real, 7, &()).await, "node 2 got no answer");
    let mut fake = raw(address, &impostor, 2, cluster_id).await;
    assert!(
        !answers(&mut fake, 7, &()).await,
        "an impostor spoke for node 2"
    );

    let mut fake = raw(address, &impostor, 2, Uuid::nil()).await;
    let join = (2_u64, format!("{IMPOSTOR}:1"));
    assert!(
        !answers(&mut fake, 5, &join).await,
        "an impostor joined as node 2"
    );
    let entry = membership_entry(&members[0].control, 2);
    assert_eq!(
        entry,
        Some(members[1].address.clone()),
        "node 2's entry changed"
    );
}

/// The address in the Raft membership entry of `node`, as `control` sees it.
fn membership_entry(control: &Control, node: u64) -> Option<String> {
    let metrics = control.raft().metrics().borrow_watched().clone();
    let membership = metrics.membership_config.membership();
    membership.get_node(&node).map(|entry| entry.addr.clone())
}

/// Three nodes on QUIC form a cluster and call grains (issue #103, AC-1). QUIC's own TLS
/// carries the nodes' certificates, as TCP's does.
#[cfg(feature = "quic")]
#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_run_over_quic() {
    let (_files, security) = tls();
    let forming = tokio::time::timeout(Duration::from_secs(60), quic_cluster(&security));
    let members = forming.await.expect("the cluster formed within a minute");

    let account: AccountRef = members[2].node.get(9);
    assert_eq!(account.deposit(5).await, Ok(5));
    let account: AccountRef = members[1].node.get(9);
    assert_eq!(account.balance().await, Ok(5));
}

/// Over QUIC too, a peer whose certificate names another host gets no member-only answer
/// under a member's id (issue #97): the check reads the certificate from QUIC's TLS.
#[cfg(feature = "quic")]
#[tokio::test(flavor = "multi_thread")]
async fn an_impostor_cannot_speak_for_a_member_over_quic() {
    let (_files, security, impostor) = tls_with_impostor();
    let members = quic_cluster(&security).await;
    let address = &members[0].address;
    let cluster_id = members[0].control.current().cluster_id().unwrap();

    let mut real = raw_quic(address, &security, 2, cluster_id).await;
    assert!(answers(&mut real, 7, &()).await, "node 2 got no answer");
    let mut fake = raw_quic(address, &impostor, 2, cluster_id).await;
    assert!(
        !answers(&mut fake, 7, &()).await,
        "an impostor spoke for node 2"
    );
}

/// Nodes 1 to 3 on QUIC ports, formed into one cluster as [`cluster`] does.
#[cfg(feature = "quic")]
async fn quic_cluster(security: &Security) -> [Member; 3] {
    let mut started = Vec::new();
    for id in 1..=3 {
        let listener = Listener::bind(&format!("quic:{NAME}:0")).await.unwrap();
        let port = listener.port().unwrap().unwrap();
        let address = format!("quic:{NAME}:{port}");
        started.push(start_at(id, security, listener, address).await);
    }
    let Ok(members) = <[Member; 3]>::try_from(started) else {
        unreachable!("three nodes started")
    };

    form(members).await
}

/// A QUIC connection to `address`, `quic:host:port`, protected by `security`, past a
/// handshake for cluster traffic that claims to be `node` of `cluster`, as [`raw`] opens
/// one over TCP.
#[cfg(feature = "quic")]
async fn raw_quic(address: &str, security: &Security, node: u64, cluster: Uuid) -> Box<dyn Stream> {
    use raftor_rt::net::quinn;

    let socket = address.strip_prefix("quic:").unwrap();
    let (host, port) = socket.rsplit_once(':').unwrap();
    let ip = raftor_rt::resolve(host.to_owned()).await.unwrap()[0];
    let any: std::net::SocketAddr = if ip.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }
        .parse()
        .unwrap();
    let (client, _) = security.quic().unwrap();
    let client = quinn::crypto::rustls::QuicClientConfig::try_from(client).unwrap();
    let endpoint = quinn::Endpoint::client(any).unwrap();
    let connection = endpoint
        .connect_with(
            quinn::ClientConfig::new(Arc::new(client)),
            (ip, port.parse().unwrap()).into(),
            NAME,
        )
        .unwrap()
        .await
        .unwrap();
    let (send, receive) = connection.open_bi().await.unwrap();
    let mut stream: Box<dyn Stream> = Box::new(tokio::io::join(receive, send));
    let hello = Hello {
        protocol: PROTOCOL,
        cluster,
        node: NodeId(node),
        kind: TrafficKind::Cluster,
        grain_types: [Account::TYPE_ID].into(),
    };
    raftor_transport::initiate(&mut stream, &hello)
        .await
        .unwrap();
    stream
}

/// A server refuses a QUIC address under `mesh`, before it binds: QUIC has no plaintext,
/// and the mode gives the node no certificate for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_quic_address_needs_tls() {
    let dir = tempfile::tempdir().unwrap();
    let vars = std::collections::HashMap::from([
        ("RAFTOR_DATA_DIR", dir.path().display().to_string()),
        ("RAFTOR_LISTEN", "quic:127.0.0.1:0".to_owned()),
        ("RAFTOR_SECURITY", "mesh".to_owned()),
        ("RAFTOR_BOOTSTRAP_VOTERS", "1".to_owned()),
    ]);
    let config = raftor::ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap();

    let started = raftor::Server::start(&config, raftor::NodeBuilder::grain::<Account>).await;
    assert!(
        matches!(
            started,
            Err(raftor::ServerError::Security(
                raftor_transport::security::SecurityError::QuicNeedsTls
            ))
        ),
        "a QUIC address ran under mesh"
    );
}

/// A start that fails after Raft opened and the node serves, here at a bootstrap that the
/// control plane refuses for its even voter count, frees its port and its data directory:
/// a second start in the same process takes both.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_start_frees_its_port_and_data() {
    let dir = tempfile::tempdir().unwrap();
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = free.local_addr().unwrap().port();
    drop(free);
    let config = |voters: &str| {
        let vars = std::collections::HashMap::from([
            ("RAFTOR_DATA_DIR", dir.path().display().to_string()),
            ("RAFTOR_LISTEN", format!("127.0.0.1:{port}")),
            ("RAFTOR_SECURITY", "mesh".to_owned()),
            ("RAFTOR_BOOTSTRAP_VOTERS", voters.to_owned()),
        ]);
        raftor::ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap()
    };

    let failed = raftor::Server::start(&config("2"), NodeBuilder::grain::<Account>).await;
    let error = failed.err().expect("an even voter count is refused");
    assert!(matches!(error, raftor::ServerError::Raft(_)), "{error}");

    let config = config("1");
    let again = raftor::Server::start(&config, NodeBuilder::grain::<Account>);
    let server = tokio::time::timeout(Duration::from_secs(30), again)
        .await
        .expect("the second start finished")
        .unwrap_or_else(|error| panic!("the second start failed: {error}"));
    assert_eq!(server.address(), format!("127.0.0.1:{port}"));
}

/// Grain calls over TCP and over QUIC, side by side, for a run under packet loss (issue
/// #103): many callers at once, each call's latency, reported as p50, p99 and the
/// slowest. Ignored, so CI does not run it; `task bench:quic-loss` runs it in a container
/// with loss on its loopback interface.
#[cfg(feature = "quic")]
#[ignore = "a benchmark: run it under packet loss with task bench:quic-loss"]
#[tokio::test(flavor = "multi_thread")]
async fn grain_calls_under_packet_loss() {
    let (_files, security) = tls();
    let tcp = cluster(&security).await;
    let tcp = latencies(&tcp[2].node).await;
    let quic = quic_cluster(&security).await;
    let quic = latencies(&quic[2].node).await;

    println!("transport  calls    p50 ms    p99 ms    max ms");
    for (name, mut latencies) in [("tcp", tcp), ("quic", quic)] {
        latencies.sort_unstable();
        // The latency in milliseconds that `percent` % of the calls stay within.
        let at =
            |percent: usize| latencies[(latencies.len() - 1) * percent / 100].as_secs_f64() * 1e3;
        println!(
            "{name:<9}  {:>5}  {:>8.2}  {:>8.2}  {:>8.2}",
            latencies.len(),
            at(50),
            at(99),
            at(100)
        );
    }
}

/// The latency of each of [`BENCH_CALLERS`] times [`BENCH_CALLS`] deposits from `node`,
/// with every caller on a grain of its own, which another node owns. Each grain gets one
/// call first, unmeasured, so activation is not counted.
#[cfg(feature = "quic")]
async fn latencies(node: &Node) -> Vec<Duration> {
    let mut callers = tokio::task::JoinSet::new();
    for caller in 0..BENCH_CALLERS {
        let account: AccountRef = node.get(caller);
        callers.spawn(async move {
            account.deposit(1).await.unwrap();
            let mut latencies = Vec::with_capacity(BENCH_CALLS);
            for _ in 0..BENCH_CALLS {
                let start = std::time::Instant::now();
                account.deposit(1).await.unwrap();
                latencies.push(start.elapsed());
            }
            latencies
        });
    }

    callers.join_all().await.concat()
}

/// How many callers [`latencies`] runs at once.
#[cfg(feature = "quic")]
const BENCH_CALLERS: u64 = 64;

/// How many calls each of them makes, one after the other.
#[cfg(feature = "quic")]
const BENCH_CALLS: usize = 100;
