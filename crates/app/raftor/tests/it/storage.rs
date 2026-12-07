//! A node with fjall storage (E7.1): durable on one node, refused in a cluster.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use raftor::ControlView;
use raftor::FjallStorage;
use raftor::MemoryNetwork;
use raftor::Node;
use raftor::NodeId;
use raftor::Server;
use raftor::ServerConfig;
use raftor::ServerError;

use crate::account::Account;
use crate::account::AccountRef;
use crate::cluster::state;
use crate::cluster::view;

/// A configuration for a node with its data in `dir`, on any free port, under `security`,
/// founding a cluster of `voters`.
fn config(dir: &Path, security: &str, voters: usize) -> ServerConfig {
    let vars = HashMap::from([
        ("RAFTOR_DATA_DIR", dir.display().to_string()),
        ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
        ("RAFTOR_SECURITY", security.to_owned()),
        ("RAFTOR_BOOTSTRAP_VOTERS", voters.to_string()),
    ]);
    ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap()
}

/// Start a node with `config` that keeps `Account` state in fjall under `dir`.
async fn start(config: &ServerConfig, dir: &Path) -> Result<Server, ServerError> {
    let storage = Arc::new(FjallStorage::open(dir.join("grains")).unwrap());
    Server::start(config, |builder| {
        builder.storage(storage).grain::<Account>()
    })
    .await
}

/// A cluster of more than one node with fjall-backed grains does not start (E7 AC-2).
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_refuses_fjall_storage() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), "mesh", 3);

    let started = start(&config, dir.path()).await;
    assert!(
        matches!(
            started,
            Err(ServerError::SingleNodeStorage { cluster_size: 3 })
        ),
        "a three-node cluster started with fjall storage"
    );
}

/// A single node runs with fjall storage, and stops at once: it has no peer to hand its
/// shards to, so it does not wait for one.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_node_runs_fjall_storage() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), "insecure_dev", 1);

    let server = start(&config, dir.path()).await.unwrap();
    let account: AccountRef = server.node().get("alice");
    assert_eq!(account.deposit(5).await, Ok(5));
    assert_eq!(account.balance().await, Ok(5));

    let stop = tokio::time::timeout(Duration::from_secs(10), server.stop());
    let left = stop.await.expect("a lone node stops without waiting");
    assert!(!left.unwrap(), "a lone node hands off nothing");
}

/// A node built directly over a control view that names three members refuses fjall
/// storage (ADR 0007), as `Server::start` does.
#[tokio::test(flavor = "multi_thread")]
#[should_panic(expected = "keeps state on one node")]
async fn a_node_builder_refuses_fjall_in_a_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(FjallStorage::open(dir.path()).unwrap());
    let view: Arc<dyn ControlView> = view(state(&[]));
    let network = MemoryNetwork::new();

    let _node = Node::builder()
        .storage(storage)
        .cluster(NodeId(1), view, &network)
        .grain::<Account>()
        .build();
}
