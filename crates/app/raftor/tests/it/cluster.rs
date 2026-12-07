//! Nodes of one process on a [`MemoryNetwork`]: calls run on the grain's Shard Owner, and
//! call cycles across nodes fail as they do on one node.

use std::sync::Arc;
use std::time::Duration;

use raftor::__private::Grain;
use raftor::__private::wire::decode_reply;
use raftor::__private::wire::encode_arg;
use raftor::CallError;
use raftor::ControlView;
use raftor::ExclusiveContext;
use raftor::GrainId;
use raftor::GrainKey;
use raftor::GrainStorage as _;
use raftor::MemoryNetwork;
use raftor::MemoryStorage;
use raftor::MethodId;
use raftor::Node;
use raftor::NodeId;
use raftor::RemoteCall;
use raftor::Uuid;
use raftor_domain::BoxFuture;
use raftor_domain::CallChain;
use raftor_domain::control::Command;
use raftor_domain::control::ControlState;
use raftor_domain::control::Settings;
use tokio::sync::watch;

use crate::account::Account;
use crate::account::AccountError;
use crate::account::AccountRef;
use crate::support::node;

/// A control view whose state the test sets.
pub(crate) struct View(pub(crate) watch::Sender<Arc<ControlState>>);

impl ControlView for View {
    fn current(&self) -> Arc<ControlState> {
        self.0.borrow().clone()
    }

    fn applied_past(&self, index: u64) -> BoxFuture<'_, Arc<ControlState>> {
        let mut changes = self.0.subscribe();
        Box::pin(async move {
            changes
                .wait_for(|state| state.last_applied() > index)
                .await
                .expect("the view outlives its waiters")
                .clone()
        })
    }
}

/// A grain that calls another grain from an exclusive turn.
#[derive(Default)]
pub struct Bounce;

#[raftor::grain(type_id = 80)]
impl Bounce {
    /// Call grain `next`, asking it to call grain `back`; `0` ends the chain.
    #[method(id = 1)]
    async fn forward(
        &mut self,
        ctx: &mut ExclusiveContext<'_, Self>,
        next: u64,
        back: u64,
    ) -> Result<(), String> {
        if next == 0 {
            return Ok(());
        }

        let target: BounceRef = ctx.get(next);
        target
            .forward(back, 0)
            .await
            .map_err(|error| error.to_string())
    }

    /// Never finish.
    #[method(id = 2)]
    async fn stall(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {
        std::future::pending::<()>().await;
    }

    /// Take `millis` milliseconds.
    #[method(id = 3)]
    async fn pause(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, millis: u64) {
        tokio::time::sleep(Duration::from_millis(millis)).await;
    }
}

/// The id of grain `key` of type `G`.
pub(crate) fn id<G: Grain>(key: u64) -> GrainId {
    GrainId::new(G::TYPE_ID, GrainKey::from_u64(key))
}

/// Node 1 of a cluster whose control state is `state`, alone on its network.
fn single(state: ControlState) -> Node {
    let view = Arc::new(View(watch::Sender::new(Arc::new(state))));

    node()
        .cluster(NodeId(1), view, MemoryNetwork::new())
        .grain::<Account>()
        .build()
}

/// The control state of a three-node cluster in which each grain of `owners` was moved,
/// in that order, to the given node.
pub(crate) fn state(owners: &[(GrainId, u64)]) -> ControlState {
    let mut state = ControlState::default();
    let bootstrap = Command::Bootstrap {
        cluster_id: Uuid::from_u128(1),
        node: NodeId(1),
        settings: Settings { voters: 1 },
    };
    let joins = [2, 3].map(|node| Command::Join { node: NodeId(node) });
    for (index, command) in (1..).zip([bootstrap].into_iter().chain(joins)) {
        state.apply(index, command).expect("the cluster forms");
    }

    for (index, (grain, owner)) in (4..).zip(owners) {
        let shard = state.shard_of(grain).expect("bootstrapped").first;
        let assign = Command::Assign {
            shard,
            owner: NodeId(*owner),
        };
        state.apply(index, assign).expect("the shard moves");
    }

    state
}

/// A view that holds `state`.
pub(crate) fn view(state: ControlState) -> Arc<View> {
    Arc::new(View(watch::Sender::new(Arc::new(state))))
}

/// The nodes `up`, each with its own view, on one network, in that order.
fn nodes(up: &[(u64, Arc<View>)]) -> Vec<Node> {
    let network = MemoryNetwork::new();
    up.iter()
        .map(|(node_id, view)| {
            let view: Arc<dyn ControlView> = view.clone();
            node()
                .cluster(NodeId(*node_id), view, &network)
                .grain::<Account>()
                .grain::<Bounce>()
                .build()
        })
        .collect()
}

/// A three-node cluster in which each grain of `owners` belongs to the given node, and the
/// nodes `up` of it running on one network with the same view, in that order.
fn cluster(owners: &[(GrainId, u64)], up: &[u64]) -> Vec<Node> {
    let shared = view(state(owners));

    nodes(
        &up.iter()
            .map(|&id| (id, Arc::clone(&shared)))
            .collect::<Vec<_>>(),
    )
}

/// A call made on any node runs on the Shard Owner, and only there (AC-1).
#[tokio::test(start_paused = true)]
async fn calls_run_on_the_shard_owner() {
    let nodes = cluster(&[(id::<Account>(5), 2)], &[1, 2, 3]);

    let from_first: AccountRef = nodes[0].get(5);
    let from_third: AccountRef = nodes[2].get(5);
    assert_eq!(from_first.deposit(3).await, Ok(3));
    assert_eq!(from_third.deposit(4).await, Ok(7));
    assert_eq!(from_first.balance().await, Ok(7));

    let counts: Vec<usize> = nodes.iter().map(Node::activation_count).collect();
    assert_eq!(counts, [0, 1, 0]);
}

/// A → B → A across two nodes, into A's busy exclusive turn, fails with `Deadlock` (AC-4).
#[tokio::test(start_paused = true)]
async fn cycle_across_nodes_deadlocks() {
    let nodes = cluster(&[(id::<Bounce>(1), 1), (id::<Bounce>(2), 2)], &[1, 2, 3]);
    let a: BounceRef = nodes[2].get(1);

    let deadlock = CallError::<String>::Deadlock.to_string();
    assert_eq!(a.forward(2, 1).await, Err(CallError::Application(deadlock)));

    let counts: Vec<usize> = nodes.iter().map(Node::activation_count).collect();
    assert_eq!(counts, [1, 1, 0], "A and B run on different nodes");
}

/// A call to a grain whose owner is not on the network is unavailable.
#[tokio::test(start_paused = true)]
async fn missing_owner_is_unavailable() {
    let nodes = cluster(&[(id::<Account>(6), 3)], &[1, 2]);
    let account: AccountRef = nodes[0].get(6);

    assert_eq!(account.deposit(1).await, Err(CallError::Unavailable));
}

/// Before bootstrap no node owns a grain, so a call fails instead of activating it here.
#[tokio::test(start_paused = true)]
async fn no_owner_before_bootstrap_is_unavailable() {
    let node = single(ControlState::default());
    let account: AccountRef = node.get(7);

    assert_eq!(account.deposit(1).await, Err(CallError::Unavailable));
    assert_eq!(node.activation_count(), 0);
}

/// A call to a grain on another node that never answers times out at the caller's deadline.
#[tokio::test(start_paused = true)]
async fn stalled_owner_times_out() {
    let nodes = cluster(&[(id::<Bounce>(3), 2)], &[1, 2, 3]);
    let stalled: BounceRef = nodes[0].get(3);
    let start = tokio::time::Instant::now();

    assert_eq!(stalled.stall().await, Err(CallError::Timeout));
    assert_eq!(start.elapsed(), raftor::Config::default().call_timeout);
}

/// A node whose table is behind sends to the old owner, which rejects the request; once
/// the node has applied the newer table, the retry reaches the new owner (AC-2).
#[tokio::test(start_paused = true)]
async fn stale_route_is_rejected_and_retried() {
    let account = id::<Account>(8);
    let old = state(&[(account.clone(), 2)]);
    let new = state(&[(account.clone(), 2), (account, 3)]);
    let behind = view(old);
    let nodes = nodes(&[
        (1, Arc::clone(&behind)),
        (2, view(new.clone())),
        (3, view(new.clone())),
    ]);
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        behind.0.send_replace(Arc::new(new));
    });

    let from_first: AccountRef = nodes[0].get(8);
    assert_eq!(from_first.deposit(2).await, Ok(2));

    let counts: Vec<usize> = nodes.iter().map(Node::activation_count).collect();
    assert_eq!(counts, [0, 0, 1], "the call ran on the new owner only");
}

/// A node whose table is out of date and still names it the owner, under the Epoch before
/// a Handoff, cannot overwrite what the new owner wrote: its activation loads the new
/// owner's record but writes under its old Epoch, which storage refuses (E5, AC-1).
#[tokio::test(start_paused = true)]
async fn stale_owner_cannot_overwrite_the_new_owner() {
    let account = id::<Account>(7);
    let storage = Arc::new(MemoryStorage::new());
    let network = MemoryNetwork::new();
    let build = |node_id: u64, state: ControlState| {
        let view: Arc<dyn ControlView> = view(state);
        node()
            .storage(storage.clone())
            .cluster(NodeId(node_id), view, &network)
            .grain::<Account>()
            .build()
    };
    let stale = build(1, state(&[]));
    let owner = build(2, state(&[(account, 2)]));

    let at_owner: AccountRef = owner.get(7);
    assert_eq!(at_owner.deposit(5).await, Ok(5));

    let at_stale: AccountRef = stale.get(7);
    assert_eq!(at_stale.deposit(5).await, Err(CallError::Poisoned));
    assert_eq!(at_owner.balance().await, Ok(5));
}

/// A call that reaches a node after its grain's shard moved away, past the routing check,
/// does not activate the grain there, since it would write under the new owner's Epoch; the
/// call fails as unavailable, which the caller may retry.
#[tokio::test(start_paused = true)]
async fn moved_grain_is_not_activated() {
    let account = id::<Account>(7);
    let storage = Arc::new(MemoryStorage::new());
    let moved: Arc<dyn ControlView> = view(state(&[(account.clone(), 2)]));
    let node = node()
        .storage(storage.clone())
        .cluster(NodeId(1), moved, MemoryNetwork::new())
        .grain::<Account>()
        .build();

    let mut args = Vec::new();
    encode_arg(&5_u64, 0, &mut args);
    let call = RemoteCall {
        grain: account.clone(),
        interface: Account::INTERFACE_ID,
        version: Account::VERSION,
        method: MethodId(1),
        args,
        chain: CallChain::root(),
        timeout: None,
    };
    let reply = node.call_encoded(call).await;

    let answer = decode_reply::<u64, AccountError>(&reply);
    assert_eq!(
        answer,
        Err(CallError::Unavailable),
        "retryable, not poisoned"
    );
    assert_eq!(node.activation_count(), 0);
    assert_eq!(storage.read(&account).await, Ok(None));
}

/// An activation busy when its shard's Handoff begins runs its turn to the end and then
/// goes, rather than waiting for the idle timeout.
#[tokio::test(start_paused = true)]
async fn busy_activation_goes_once_drained() {
    let grain = id::<Bounce>(1);
    let before = state(&[]);
    let routes = view(before.clone());
    let node = nodes(&[(1, routes.clone())]).remove(0);

    let bounce: BounceRef = node.get(1);
    let call = tokio::spawn(async move { bounce.pause(1_000).await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(node.activation_count(), 1);

    let mut begun = before;
    let shard = begun.shard_of(&grain).expect("bootstrapped").first;
    let command = Command::BeginHandoff {
        shard,
        to: NodeId(2),
    };
    begun.apply(4, command).expect("the Handoff begins");
    routes.0.send_replace(Arc::new(begun));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        node.activation_count(),
        1,
        "the running turn is not cut short"
    );

    assert_eq!(call.await.expect("the call task ran"), Ok(()));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(node.activation_count(), 0, "drained activation stayed");
}
