//! Replicated shard storage between servers over TCP (issue #130, ADR 0015): a grain's
//! records live in its shard's replica group, and a new owner serves them after the old
//! one left, with no other storage. A `cfg(test)` module, so helpers may unwrap.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::time::Duration;

use raftor::__private::Grain as _;
use raftor::CallError;
use raftor::GrainId;
use raftor::NodeBuilder;
use raftor::NodeId;
use raftor::Server;
use raftor::ServerConfig;

use crate::account::Account;
use crate::account::AccountRef;

/// The account every test uses.
const KEY: &str = "alice";

/// A configuration for a node with its data in `dir`, on any free port, under mesh security,
/// joining through `seed` if given and else founding a cluster of one voter.
fn config(dir: &Path, seed: Option<&str>) -> ServerConfig {
    let mut vars = HashMap::from([
        ("RAFTOR_DATA_DIR", dir.display().to_string()),
        ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
        ("RAFTOR_SECURITY", "mesh".to_owned()),
    ]);
    match seed {
        Some(seed) => vars.insert("RAFTOR_SEEDS", seed.to_owned()),
        None => vars.insert("RAFTOR_BOOTSTRAP_VOTERS", "1".to_owned()),
    };
    ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap()
}

/// Start a node that keeps `Account` records in replica groups.
async fn start(dir: &Path, seed: Option<&str>) -> Server {
    let register = |builder: NodeBuilder| builder.grain::<Account>().replicate::<Account>();
    Server::start(&config(dir, seed), register).await.unwrap()
}

/// Replicate the shard of [`KEY`] on `nodes`, retrying until every node is active.
async fn replicate(leader: &Server, nodes: BTreeSet<NodeId>) {
    let grain = GrainId::new(Account::TYPE_ID, KEY);
    let mut last = None;
    for _ in 0..100 {
        match leader.replicate(&grain, nodes.clone()).await {
            Ok(()) => return,
            Err(error) => last = Some(error),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    panic!("the shard was not replicated: {last:?}");
}

/// The answer of `call`, retried while it is unavailable, for up to 30 s. An unavailable
/// call did not run: a node may not have applied the replica set yet, and a new owner may
/// lead its group only once the control state names it, then within the groups' 10 s
/// limit.
async fn available<T, E, F>(mut call: impl FnMut() -> F) -> Result<T, CallError<E>>
where
    F: Future<Output = Result<T, CallError<E>>>,
{
    let deadline = tokio::time::Instant::now()
        .checked_add(Duration::from_secs(30))
        .unwrap();
    loop {
        let answer = call().await;
        if !matches!(answer, Err(CallError::Unavailable)) || tokio::time::Instant::now() > deadline
        {
            return answer;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A deposit commits in the replica group; after its owner leaves, another replica owns
/// the shard and serves the balance from the records it holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_owner_serves_the_replicated_records() {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let first = start(dirs[0].path(), None).await;
    let seed = first.address().to_owned();
    let mut servers = vec![first];
    for dir in &dirs[1..] {
        servers.push(start(dir.path(), Some(&seed)).await);
    }
    let nodes = servers.iter().map(Server::id).collect();
    replicate(&servers[0], nodes).await;

    let account: AccountRef = servers[0].node().get(KEY);
    assert_eq!(available(|| account.deposit(5)).await, Ok(5));
    let owner = servers
        .iter()
        .position(|server| server.node().activation_count() > 0)
        .expect("the owner runs the account");

    let leaving = servers.remove(owner);
    let stopped = tokio::time::timeout(Duration::from_secs(60), leaving.stop()).await;
    assert!(
        stopped.expect("the owner leaves").unwrap(),
        "the shard moved"
    );

    let account: AccountRef = servers[0].node().get(KEY);
    assert_eq!(available(|| account.balance()).await, Ok(5));
}
