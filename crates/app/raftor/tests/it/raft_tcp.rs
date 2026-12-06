//! The control plane over TCP with mutual TLS (issue #52; AC-1 of E6, in one process).
//!
//! Three Raft nodes form a cluster and replicate. They route grain calls by what they
//! replicated. When the first one stops, the others elect a new leader. A `cfg(test)`
//! module, so helpers may unwrap.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use openraft::BasicNode;
use raftor::ControlView;
use raftor::Node;
use raftor::NodeId;
use raftor::Peer;
use raftor::RaftNetwork;
use raftor::TcpNetwork;
use raftor::security::Security;
use raftor_control::ControlStateMachine;
use raftor_control::RaftControlNode;
use raftor_domain::control::Admission;
use raftor_domain::control::Command;
use raftor_domain::control::ControlNode as _;
use raftor_domain::control::Rejection;
use raftor_domain::control::Settings;
use raftor_raft_store::FjallLogStore;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::account::Account;
use crate::account::AccountRef;
use crate::tcp::CLUSTER;
use crate::tcp::NAME;
use crate::tcp::Scratch;
use crate::tcp::tls;

openraft::declare_raft_types!(
    /// Control-plane commands on tokio, over the real network.
    pub TypeConfig:
        D = Command,
        R = Result<(), Rejection>,
        Node = BasicNode,
);

/// One node: its Raft, its control view, its grain node, and the task serving its port.
struct Member {
    /// Its control node over Raft.
    control: Arc<RaftControlNode<TypeConfig>>,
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

/// Start node `id` on `listener`, with grain calls to the others at `peers`: a Raft
/// instance whose RPCs go over TCP, and a grain node that routes by it. Nothing is founded
/// or joined yet.
async fn start(
    id: u64,
    listener: TcpListener,
    peers: &HashMap<NodeId, Peer>,
    security: &Security,
) -> Member {
    let address = format!("{NAME}:{}", listener.local_addr().unwrap().port());
    let network = TcpNetwork::new(CLUSTER, security.clone(), peers.clone());

    let disk = disk();
    let log_store = FjallLogStore::<TypeConfig>::open(disk.0.join("raft"))
        .unwrap()
        .inline_io();
    let machine = ControlStateMachine::with_store(log_store.snapshots().unwrap()).unwrap();
    let config = openraft::Config {
        heartbeat_interval: 100,
        election_timeout_min: 300,
        election_timeout_max: 600,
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
    let control = Arc::new(RaftControlNode::new(NodeId(id), raft.clone(), machine));

    let view: Arc<dyn ControlView> = control.clone();
    let node = Node::builder()
        .cluster(NodeId(id), view, &network)
        .grain::<Account>()
        .build();
    network.serve_raft(raft);
    let serving = tokio::spawn(async move { network.serve(listener).await });

    Member {
        control,
        node,
        address,
        serving,
        _disk: disk,
    }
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

/// Nodes 1 to 3 listening on loopback, each knowing where the others take grain calls.
async fn cluster(security: &Security) -> [Member; 3] {
    let mut listeners = Vec::new();
    let mut peers = HashMap::new();
    for id in 1..=3 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = Peer {
            address: format!("{NAME}:{}", listener.local_addr().unwrap().port()),
            name: NAME.to_owned(),
        };
        peers.insert(NodeId(id), peer);
        listeners.push(listener);
    }

    let mut started = Vec::new();
    for (id, listener) in (1..).zip(listeners) {
        started.push(start(id, listener, &peers, security).await);
    }
    started.try_into().ok().unwrap()
}

/// Node 1 founds the cluster and admits the others as voters, all over TCP; returns once
/// every node applied the joins.
async fn form(members: &[Member; 3]) {
    let [first, second, third] = members;
    let settings = Settings { voters: 3 };
    let found = first
        .control
        .found(NodeId(1), first.address.clone(), CLUSTER, settings);
    found.await.unwrap();
    for joining in [second, third] {
        let id = joining.control.id();
        let admitted = first.control.admit(id, joining.address.clone()).await;
        assert_eq!(admitted.unwrap(), Admission::Admitted, "{id:?}");
    }
    let voters: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
    first
        .control
        .raft()
        .change_membership(voters, false)
        .await
        .unwrap();

    let applied = first.control.current().last_applied();
    eventually("the joins replicate", || {
        members
            .iter()
            .all(|m| m.control.current().last_applied() >= applied)
    })
    .await;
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

/// Three nodes found a cluster over TCP and mutual TLS; their logs replicate, a call runs on
/// the Shard Owner the replicated state names, and when the leader stops the others elect
/// a new one that commits.
#[tokio::test(flavor = "multi_thread")]
async fn the_control_plane_runs_over_tcp() {
    let (_files, security) = tls();
    let members = cluster(&security).await;
    form(&members).await;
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
