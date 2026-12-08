//! Placement (issue #127): a prefer-local grain activates on the node of its first call,
//! and stays a single activation cluster-wide when its shard's Epoch changes or its host
//! goes.

use std::sync::Arc;
use std::time::Duration;

use raftor::ExclusiveContext;
use raftor::MemoryNetwork;
use raftor::MemoryStorage;
use raftor::Node;
use raftor::NodeBuilder;
use raftor::NodeId;
use raftor::SharedContext;
use raftor_domain::control::Command;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView as _;

use crate::cluster::View;
use crate::cluster::id;
use crate::cluster::state;
use crate::cluster::view;
use crate::migration::Anchor;
use crate::migration::Brittle;
use crate::migration::Roamer;
use crate::support::node;

/// A grain that counts its calls in memory, so a count that keeps rising shows that one
/// activation served them all.
#[derive(Default)]
pub struct Near {
    /// Calls served by this activation.
    calls: u64,
}

#[raftor::grain(type_id = 95, prefer_local)]
impl Near {
    /// Count this call and return the count so far.
    #[method(id = 1)]
    fn hit(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        self.calls = self.calls.saturating_add(1);
        self.calls
    }

    /// The fencing token, in fixed-width hex, which compares as it does.
    #[method(id = 2)]
    fn token(&mut self, ctx: &mut ExclusiveContext<'_, Self>) -> String {
        format!("{:032x}", ctx.fencing_token().get())
    }
}

/// A grain placed on the node with the fewest grains of its owner's directory.
#[derive(Default)]
pub struct Spread;

#[raftor::grain(type_id = 94, least_loaded)]
impl Spread {
    /// Answer, so that the grain activates.
    #[method(id = 1)]
    fn touch(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {}
}

/// The persisted state of a [`Beacon`].
#[derive(Default, raftor::Message)]
pub struct BeaconState {
    /// Reminder turns that committed.
    #[id(1)]
    fires: u64,
}

/// A prefer-local grain that counts the firings of its reminder.
#[derive(Default)]
pub struct Beacon;

#[raftor::grain(type_id = 96, state = BeaconState, prefer_local)]
impl Beacon {
    /// Register a reminder every `millis`.
    #[method(id = 1)]
    async fn start(&mut self, ctx: &mut ExclusiveContext<'_, Self>, millis: u64) -> bool {
        let period = Duration::from_millis(millis);
        ctx.register_reminder("beat", period).await.is_ok()
    }

    /// The firings so far.
    #[method(id = 2)]
    fn fires(&self, ctx: &SharedContext<'_, Self>) -> u64 {
        ctx.state().fires
    }

    /// Count a firing.
    #[reminder]
    fn on_reminder(&mut self, ctx: &mut ExclusiveContext<'_, Self>, _name: &str, _missed: u64) {
        let state = ctx.state_mut();
        state.fires = state.fires.saturating_add(1);
    }
}

/// How long an owner waits after an Epoch change, or after a host went, before it places.
pub(crate) const WAIT: Duration = Duration::from_secs(5);

/// [`trio_on`] a network and storage of its own.
pub(crate) fn trio() -> (Arc<View>, Vec<Node>) {
    trio_on(&MemoryNetwork::new(), &Arc::new(MemoryStorage::new()))
}

/// Nodes 1 to 3 of a three-node cluster in which node 1 owns every shard, on `network` and
/// `storage`, with the view they share. Node `n` renewed its shards as incarnation `n`,
/// and each owner waits [`WAIT`].
pub(crate) fn trio_on(
    network: &MemoryNetwork,
    storage: &Arc<MemoryStorage>,
) -> (Arc<View>, Vec<Node>) {
    trio_with(network, storage, None)
}

/// [`trio_on`], each node keeping at most `floors` exact release floors if set
/// ([`NodeBuilder::placement_floors`]).
pub(crate) fn trio_with(
    network: &MemoryNetwork,
    storage: &Arc<MemoryStorage>,
    floors: Option<usize>,
) -> (Arc<View>, Vec<Node>) {
    let mut renewed = state(&[]);
    for node_id in 1..=3 {
        let index = renewed.last_applied().saturating_add(1);
        let renew = Command::Renew {
            node: NodeId(node_id),
            incarnation: node_id,
        };
        renewed.apply(index, renew).expect("a member renews");
    }

    let shared = view(renewed);
    let nodes = (1..=3)
        .map(|node_id| {
            let builder = builder(&shared, network, storage, node_id, node_id);
            match floors {
                Some(cap) => builder.placement_floors(cap),
                None => builder,
            }
            .build()
        })
        .collect();

    (shared, nodes)
}

/// Node `node_id` on `network` and `storage`, routing by `shared`, started as
/// `incarnation`.
pub(crate) fn start(
    shared: &Arc<View>,
    network: &MemoryNetwork,
    storage: &Arc<MemoryStorage>,
    node_id: u64,
    incarnation: u64,
) -> Node {
    builder(shared, network, storage, node_id, incarnation).build()
}

/// [`start`], not yet built.
fn builder(
    shared: &Arc<View>,
    network: &MemoryNetwork,
    storage: &Arc<MemoryStorage>,
    node_id: u64,
    incarnation: u64,
) -> NodeBuilder {
    let routes: Arc<dyn raftor::ControlView> = shared.clone();
    node()
        .storage(storage.clone())
        .reminders(storage.clone())
        .cluster(NodeId(node_id), routes, network)
        .placement(WAIT, incarnation)
        .grain::<Near>()
        .grain::<Spread>()
        .grain::<Beacon>()
        .grain::<Roamer>()
        .grain::<Anchor>()
        .grain::<Brittle>()
}

/// Commit `command` into `routes` as the next log entry, and let the nodes react.
pub(crate) async fn commit(routes: &View, command: Command) {
    let mut next = (*routes.current()).clone();
    let index = next.last_applied().saturating_add(1);
    next.apply(index, command).expect("the command applies");
    routes.0.send_replace(Arc::new(next));
    tokio::time::sleep(Duration::from_millis(10)).await;
}

/// The number of activations on each node, in order.
pub(crate) fn activations(nodes: &[Node]) -> Vec<usize> {
    nodes.iter().map(Node::activation_count).collect()
}

/// Call grain 1 from `node`, and return its count.
async fn hit(node: &Node) -> u64 {
    let near: NearRef = node.get(1);
    near.hit().await.expect("the call runs")
}

/// The grain activates on the node of its first call, and later calls from any node, the
/// owner's included, reach that activation.
#[tokio::test(start_paused = true)]
async fn a_prefer_local_grain_runs_where_first_called() {
    let (_routes, nodes) = trio();

    assert_eq!(hit(&nodes[1]).await, 1);
    assert_eq!(hit(&nodes[2]).await, 2);
    assert_eq!(hit(&nodes[0]).await, 3);
    assert_eq!(hit(&nodes[1]).await, 4);
    assert_eq!(activations(&nodes), [0, 1, 0]);
}

/// Least-loaded grains spread evenly over the nodes, whichever node calls them.
#[tokio::test(start_paused = true)]
async fn least_loaded_grains_spread_over_the_nodes() {
    let (_routes, nodes) = trio();

    for key in 1..=6 {
        let spread: SpreadRef = nodes[2].get(key);
        spread.touch().await.expect("the call runs");
    }
    assert_eq!(activations(&nodes), [2, 2, 2]);
}

/// A placed grain that goes for being idle is forgotten by its owner, so its next call
/// places it anew, near the new caller (issue #141).
#[tokio::test(start_paused = true)]
async fn an_idle_placed_grain_is_placed_anew() {
    let (_routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    assert_eq!(activations(&nodes), [0, 1, 0]);

    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(activations(&nodes), [0, 0, 0], "it went for being idle");
    assert_eq!(hit(&nodes[2]).await, 1, "a new activation");
    assert_eq!(activations(&nodes), [0, 0, 1], "placed near its new caller");
}

/// A grain placed anew within one Epoch gets a higher fencing token, so a target that
/// checks it refuses the old placement's writes (issue #175).
#[tokio::test(start_paused = true)]
async fn a_new_placement_raises_the_fencing_token() {
    let (_routes, nodes) = trio();
    let first: NearRef = nodes[1].get(1);
    let old = first.token().await.expect("the call runs");
    assert_eq!(activations(&nodes), [0, 1, 0]);

    tokio::time::sleep(Duration::from_secs(30)).await;
    let second: NearRef = nodes[2].get(1);
    let new = second.token().await.expect("the call runs");
    assert_eq!(activations(&nodes), [0, 0, 1], "placed anew");

    assert_eq!(old[..16], new[..16], "one Epoch");
    assert!(old < new, "{old:?} then {new:?}");
}

/// An idle grain on the owner itself is forgotten too.
#[tokio::test(start_paused = true)]
async fn an_idle_grain_on_its_owner_is_placed_anew() {
    let (_routes, nodes) = trio();
    assert_eq!(hit(&nodes[0]).await, 1);
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(activations(&nodes), [0, 0, 0], "it went for being idle");

    assert_eq!(hit(&nodes[2]).await, 1);
    assert_eq!(activations(&nodes), [0, 0, 1]);
}

/// The owner's own first call places the grain on the owner, and others then reach it there.
#[tokio::test(start_paused = true)]
async fn the_owner_calling_first_keeps_it() {
    let (_routes, nodes) = trio();

    assert_eq!(hit(&nodes[0]).await, 1);
    assert_eq!(hit(&nodes[2]).await, 2);
    assert_eq!(activations(&nodes), [1, 0, 0]);
}

/// The Epoch of grain 1's shard in `routes`.
fn epoch(routes: &View) -> raftor::Epoch {
    routes
        .current()
        .shard_of(&id::<Near>(1))
        .expect("bootstrapped")
        .epoch
}

/// For case `case` of [`a_new_epoch_retires_the_placed_grain`], the commands that give
/// `shard` a new Epoch, and the index of the node that calls first after them.
fn epoch_changes(case: u32, shard: u64) -> (usize, Vec<Command>) {
    match case {
        0 => (
            2,
            vec![Command::Assign {
                shard,
                owner: NodeId(3),
            }],
        ),
        1 => (
            2,
            vec![
                Command::BeginHandoff {
                    shard,
                    to: NodeId(3),
                },
                Command::CompleteHandoff { shard },
            ],
        ),
        _ => (
            0,
            vec![Command::Renew {
                node: NodeId(1),
                incarnation: 1,
            }],
        ),
    }
}

/// A new Epoch of the shard retires the placed activation, and the next call places the
/// grain anew: after a crash reassignment, a completed Handoff, and a renewal by the owner
/// (a restart is [`a_restarted_owner_waits_for_its_renewal`]; a split keeps the grant,
/// [`a_split_keeps_the_placed_grain`]).
#[tokio::test(start_paused = true)]
async fn a_new_epoch_retires_the_placed_grain() {
    for case in 0..3 {
        let (routes, nodes) = trio();
        assert_eq!(hit(&nodes[1]).await, 1);
        let shard = routes
            .current()
            .shard_of(&id::<Near>(1))
            .expect("bootstrapped")
            .first;

        let (owner, commands) = epoch_changes(case, shard);
        let before = epoch(&routes);
        for command in commands {
            commit(&routes, command).await;
        }
        assert_ne!(
            epoch(&routes),
            before,
            "case {case}: the grain's Epoch is new"
        );
        assert_eq!(
            activations(&nodes),
            [0, 0, 0],
            "case {case}: the grant outlived its Epoch"
        );

        assert_eq!(
            hit(&nodes[owner]).await,
            1,
            "case {case}: a fresh activation"
        );
        assert_eq!(
            hit(&nodes[1]).await,
            2,
            "case {case}: reaches the same activation"
        );
        let mut expected = [0, 0, 0];
        expected[owner] = 1;
        assert_eq!(activations(&nodes), expected, "case {case}");
    }
}

/// The key of a [`Near`] grain in the upper half of the upper half of its shard in
/// `state`, so that two splits move it to a shard with another first hash.
fn upper_key(state: &ControlState) -> u64 {
    (1..1_000)
        .find(|&key| {
            let hash = id::<Near>(key).shard_hash();
            let shard = state.shard_of_hash(hash).expect("bootstrapped");
            let mid = shard.split_point();
            hash > mid && hash > mid.midpoint(shard.last)
        })
        .expect("some key hashes there")
}

/// A split keeps the grain placed on another node running, with its state, and its next
/// call does not wait, through a second split too; assigning the shard anew still
/// retires it (issue #160).
#[tokio::test(start_paused = true)]
async fn a_split_keeps_the_placed_grain() {
    let (routes, nodes) = trio();
    let key = upper_key(&routes.current());
    let near = |node: &Node| -> NearRef { node.get(key) };
    assert_eq!(near(&nodes[1]).hit().await.expect("the call runs"), 1);
    let first = |routes: &View| {
        routes
            .current()
            .shard_of(&id::<Near>(key))
            .expect("bootstrapped")
            .first
    };

    let before = routes.current().shard_of(&id::<Near>(key)).cloned();
    for _ in 0..2 {
        commit(
            &routes,
            Command::Split {
                shard: first(&routes),
            },
        )
        .await;
    }
    let after = routes.current().shard_of(&id::<Near>(key)).cloned();
    assert_ne!(
        before.map(|s| (s.first, s.epoch)),
        after.map(|s| (s.first, s.epoch))
    );

    let started = tokio::time::Instant::now();
    assert_eq!(
        near(&nodes[2]).hit().await.expect("the call runs"),
        2,
        "its state"
    );
    assert!(started.elapsed() < WAIT, "no placement wait");
    assert_eq!(activations(&nodes), [0, 1, 0], "the same activation");

    let shard = first(&routes);
    commit(
        &routes,
        Command::Assign {
            shard,
            owner: NodeId(1),
        },
    )
    .await;
    assert_eq!(activations(&nodes), [0, 0, 0], "assigned anew");
}

/// A host that leaves stops its placed grains; one declared dead is replaced on the next
/// call, which places the grain on its caller.
#[tokio::test(start_paused = true)]
async fn a_host_that_goes_hands_the_grain_on() {
    let (routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    commit(&routes, Command::Drain { node: NodeId(2) }).await;
    assert_eq!(
        activations(&nodes),
        [0, 0, 0],
        "a leaving host keeps its grain"
    );

    let (routes, mut nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    commit(&routes, Command::Dead { node: NodeId(2) }).await;
    nodes.remove(1);
    let start = tokio::time::Instant::now();
    assert_eq!(hit(&nodes[1]).await, 1, "placed anew on node 3");
    assert!(
        start.elapsed() >= WAIT.saturating_sub(Duration::from_millis(10)),
        "the death skipped the wait"
    );
    assert_eq!(hit(&nodes[0]).await, 2);
    assert_eq!(activations(&nodes), [0, 1]);

    // A dead host the leader removes at once, as a dead ephemeral member (issue #170),
    // still holds its grain for the whole wait.
    let (routes, mut nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    commit(&routes, Command::Dead { node: NodeId(2) }).await;
    commit(&routes, Command::Leave { node: NodeId(2) }).await;
    nodes.remove(1);
    let start = tokio::time::Instant::now();
    assert_eq!(hit(&nodes[1]).await, 1, "placed anew on node 3");
    assert!(
        // The wait runs from the death; the removal's commit spends some of it first.
        start.elapsed() >= WAIT.saturating_sub(Duration::from_millis(30)),
        "the removal skipped the wait"
    );
}

/// An owner restarted under its id places nothing until its renewal is applied, which
/// retires what its earlier run placed.
#[tokio::test(start_paused = true)]
async fn a_restarted_owner_waits_for_its_renewal() {
    let (network, storage) = (MemoryNetwork::new(), Arc::new(MemoryStorage::new()));
    let (routes, mut nodes) = trio_on(&network, &storage);
    assert_eq!(hit(&nodes[1]).await, 1);
    nodes[0] = start(&routes, &network, &storage, 1, 9);

    let near: NearRef = nodes[2].get(1);
    let call = tokio::spawn(async move { near.hit().await });
    tokio::time::sleep(WAIT.saturating_mul(2)).await;
    assert!(!call.is_finished(), "placed before the renewal");
    assert_eq!(
        activations(&nodes),
        [0, 1, 0],
        "the earlier placement still runs"
    );

    let renew = Command::Renew {
        node: NodeId(1),
        incarnation: 9,
    };
    commit(&routes, renew).await;
    assert_eq!(activations(&nodes), [0, 0, 0], "the renewal retired it");
    assert_eq!(call.await.expect("the call task ran"), Ok(1), "placed anew");
    assert_eq!(activations(&nodes), [0, 0, 1]);
}

/// A placed grain's reminder fires where the grain runs, and once its host is dead, the
/// owner places the grain on itself to fire it, though nobody calls it.
#[tokio::test(start_paused = true)]
async fn a_reminder_follows_the_placed_grain() {
    let (routes, mut nodes) = trio();
    let beacon: BeaconRef = nodes[1].get(1);
    assert_eq!(beacon.start(100).await, Ok(true));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let fired = beacon.fires().await.expect("the call runs");
    assert!(fired > 0, "the reminder fired on its host");
    assert_eq!(activations(&nodes), [0, 1, 0]);

    commit(&routes, Command::Dead { node: NodeId(2) }).await;
    nodes.remove(1);
    tokio::time::sleep(WAIT.saturating_add(Duration::from_secs(2))).await;
    assert_eq!(activations(&nodes), [1, 0], "the owner took the grain");
    let beacon: BeaconRef = nodes[0].get(1);
    let refired = beacon.fires().await.expect("the call runs");
    assert!(
        refired > fired,
        "the reminder fired on the owner: {fired} then {refired}"
    );
}

/// A leaving owner keeps serving the grains it placed on itself until its shard's Handoff
/// begins, as it does for grains that always run on their owner.
#[tokio::test(start_paused = true)]
async fn a_leaving_owner_keeps_its_own_grains() {
    let (routes, nodes) = trio();
    assert_eq!(hit(&nodes[0]).await, 1);
    commit(&routes, Command::Drain { node: NodeId(1) }).await;

    assert_eq!(activations(&nodes), [1, 0, 0]);
    assert_eq!(hit(&nodes[0]).await, 2);
    assert_eq!(hit(&nodes[2]).await, 3);
}
