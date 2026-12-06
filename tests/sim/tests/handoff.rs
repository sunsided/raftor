//! Graceful Handoff against the real control plane (E5.2): while a shard moves, its owner
//! answers "moving" (AC-2), and callers succeed once it has moved, with no acknowledged
//! write lost (AC-3).

use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use raftor::__private::Grain as _;
use raftor::CallError;
use raftor::GrainId;
use raftor::GrainKey;
use raftor::MethodId;
use raftor::Node;
use raftor::RemoteCall;
use raftor_domain::CallChain;
use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::NodeId;
use raftor_domain::control::Shard;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport as _;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;
use raftor_sim::grains::Counter;
use raftor_sim::grains::CounterRef;
use raftor_sim::network::ControlNode;

const SEEDS: [u64; 2] = [7, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// The grain the test moves.
fn grain() -> GrainId {
    GrainId::new(Counter::TYPE_ID, GrainKey::from_u64(7))
}

/// The current node id of `host`.
fn id(members: &Members, host: &str) -> NodeId {
    *members.ids[host].last().unwrap()
}

/// Three hosts, formed until each runs its grain node; node-1 founded the cluster, so it
/// leads and owns every shard.
fn formed(seed: u64) -> Formation {
    let mut formation = Formation::with_grains(seed);
    for host in HOSTS {
        formation.add(host, host == "node-1", static_discovery(&HOSTS));
    }

    let ready = formation.run_until(Duration::from_secs(60), |members| {
        members.grain_nodes.len() == HOSTS.len()
    });
    assert!(ready, "seed {seed}: not every host started its grain node");
    formation
}

/// Run `work` as a simulated client and the simulation until it finished or `limit` passed;
/// its result, if it finished.
fn run<T: Send + 'static>(
    formation: &mut Formation,
    name: &str,
    limit: Duration,
    work: impl Future<Output = T> + 'static,
) -> Option<T> {
    let slot = Arc::new(Mutex::new(None));
    let result = slot.clone();
    formation.sim.client(name, async move {
        let value = work.await;
        *slot.lock().unwrap() = Some(value);
        Ok(())
    });
    formation.run_until(limit, |_| result.lock().unwrap().is_some());
    result.lock().unwrap().take()
}

/// Add `amount` to the counter through `node`.
fn add(node: &Node, amount: u64) -> impl Future<Output = Result<u64, CallError>> + use<> {
    let counter: CounterRef = node.get(7);
    async move { counter.add(amount).await }
}

/// The leader commits the start of a Handoff of `shard` to `target`.
fn begin(formation: &mut Formation, leader: &Arc<ControlNode>, shard: &Shard, target: NodeId) {
    let (leader, first) = (leader.clone(), shard.first);
    let commit = async move {
        let begun = leader.begin_handoff(first, target).await;
        begun.map_err(|error| error.to_string())
    };

    let result = run(formation, "begin", Duration::from_secs(10), commit);
    assert_eq!(result, Some(Ok(())));
}

/// What the owner of `shard` answers to a request routed by `leader`'s table.
fn ask_owner(
    formation: &mut Formation,
    leader: &Arc<ControlNode>,
    shard: &Shard,
) -> Option<Result<Response, CallError>> {
    let network = formation.network()?;
    let request = Request {
        call: RemoteCall {
            grain: grain(),
            method: MethodId(1),
            args: Vec::new(),
            chain: CallChain::root(),
            timeout: Some(Duration::from_secs(1)),
        },
        shard: shard.first,
        epoch: shard.epoch,
        table_version: leader.current().last_applied(),
    };
    let owner = shard.owner;

    run(formation, "ask", Duration::from_secs(5), async move {
        network.send(owner, request).await
    })
}

/// The owner answers "moving" while the counter's shard moves to another node; a caller
/// that keeps calling succeeds once it moved, sees every earlier write, and the grain runs
/// only on the new owner, under a new Epoch.
#[test]
fn handoff_moves_a_grain_without_losing_writes() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let (nodes, leader, target) = {
            let members = formation.shared.lock().unwrap();
            let leader = members.nodes["node-1"].clone();
            (members.grain_nodes.clone(), leader, id(&members, "node-2"))
        };
        let before = leader.current().shard_of(&grain()).cloned().unwrap();
        let caller = &nodes["node-3"];

        let first = run(
            &mut formation,
            "first",
            Duration::from_secs(10),
            add(caller, 5),
        );
        assert_eq!(first, Some(Ok(5)), "seed {seed}");
        assert_eq!(nodes["node-1"].activation_count(), 1, "seed {seed}");

        begin(&mut formation, &leader, &before, target);
        let answer = ask_owner(&mut formation, &leader, &before);
        assert_eq!(
            answer,
            Some(Ok(Response::Moving { to: target })),
            "seed {seed}: AC-2"
        );

        let second = run(
            &mut formation,
            "second",
            Duration::from_secs(20),
            add(caller, 5),
        );
        assert_eq!(second, Some(Ok(10)), "seed {seed}: AC-3");

        let after = leader.current().shard_of(&grain()).cloned().unwrap();
        assert_eq!(
            (after.owner, after.moving_to),
            (target, None),
            "seed {seed}"
        );
        assert!(after.epoch > before.epoch, "seed {seed}: no new Epoch");
        let counts: Vec<usize> = HOSTS
            .iter()
            .map(|host| nodes[*host].activation_count())
            .collect();
        assert_eq!(counts, [0, 1, 0], "seed {seed}: activations per host");
    }
}
