//! Nodes running [`Groups`] over an in-memory transport, each with its own view of the
//! control state.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;

use raftor_domain::BoxFuture;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainTypeId;
use raftor_domain::Uuid;
use raftor_domain::control::Command;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView;
use raftor_domain::control::NodeId;
use raftor_domain::control::Settings;
use raftor_replica::GroupReply;
use raftor_replica::GroupRequest;
use raftor_replica::Groups;
use raftor_replica::Transport;
use tempfile::TempDir;
use tokio::sync::watch;

use crate::Replica;

/// The grain every test writes.
pub fn grain() -> GrainId {
    GrainId::new(GrainTypeId(1), GrainKey::from_u64(7))
}

/// A control view that changes only when the test says so.
pub struct View(pub watch::Sender<Arc<ControlState>>);

impl ControlView for View {
    fn current(&self) -> Arc<ControlState> {
        self.0.borrow().clone()
    }

    fn applied_past(&self, _index: u64) -> BoxFuture<'_, Arc<ControlState>> {
        Box::pin(std::future::pending())
    }
}

/// What the nodes share: who is up, and who is cut off.
#[derive(Default)]
pub struct Net {
    /// Every node's groups, by node id.
    nodes: Mutex<BTreeMap<u64, Arc<Groups<Replica>>>>,
    /// The nodes cut off from all others.
    cut: Mutex<BTreeSet<u64>>,
    /// The nodes that take requests and never answer them.
    silent: Mutex<BTreeSet<u64>>,
}

/// One node's side of the in-memory transport.
pub struct Link {
    /// The sending node.
    from: u64,
    /// Everyone.
    net: Arc<Net>,
}

impl Transport for Link {
    fn call(
        &self,
        to: u64,
        group: u64,
        request: GroupRequest,
    ) -> BoxFuture<'static, io::Result<GroupReply>> {
        let (from, net) = (self.from, Arc::clone(&self.net));
        Box::pin(async move {
            let cut = {
                let cut = net.cut.lock().expect("the lock");
                cut.contains(&from) || cut.contains(&to)
            };
            if cut {
                return Err(io::Error::from(io::ErrorKind::NotConnected));
            }
            if net.silent.lock().expect("the lock").contains(&to) {
                return std::future::pending().await;
            }
            let target = net.nodes.lock().expect("the lock").get(&to).cloned();
            let target = target.ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;

            target.handle(from, group, request).await
        })
    }
}

/// Three nodes whose shard of [`grain`] is replicated on all of them, owned by node 1.
pub struct Cluster {
    /// What the nodes share.
    pub net: Arc<Net>,
    /// Each node's control view.
    pub views: BTreeMap<u64, Arc<View>>,
    /// Each node's database; reused when a node restarts.
    dbs: BTreeMap<u64, fjall::Database>,
    /// The databases' directory, removed with the cluster.
    dir: TempDir,
    /// The control state's next log index.
    next: u64,
    /// The limit per operation, if not the default.
    limit: Option<std::time::Duration>,
}

impl Cluster {
    /// Nodes `1..=size`, every one a replica of [`grain`]'s shard.
    pub fn new(size: u64) -> Self {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 1 },
        };
        state.apply(1, bootstrap).expect("bootstrap");
        let mut next = 2;
        for node in 2..=size {
            state
                .apply(next, Command::Join { node: NodeId(node) })
                .expect("join");
            next = next.wrapping_add(1);
        }
        let shard = state.shard_of(&grain()).expect("bootstrapped").first;
        let replicas = (1..=size).map(NodeId).collect();
        state
            .apply(next, Command::Replicate { shard, replicas })
            .expect("replicate");
        next = next.wrapping_add(1);

        let dir = TempDir::new().expect("temporary directory");
        let mut cluster = Self {
            net: Arc::default(),
            views: BTreeMap::new(),
            dbs: BTreeMap::new(),
            dir,
            next,
            limit: None,
        };
        let state = Arc::new(state);
        for node in 1..=size {
            let path = cluster.dir.path().join(node.to_string());
            let db = fjall::Database::builder(path).open().expect("database");
            cluster.dbs.insert(node, db);
            let view = Arc::new(View(watch::Sender::new(Arc::clone(&state))));
            cluster.views.insert(node, view);
            cluster.start(node);
        }

        cluster
    }

    /// Start node `node` from its database.
    pub fn start(&mut self, node: u64) {
        let link = Link {
            from: node,
            net: Arc::clone(&self.net),
        };
        let db = self.dbs.get(&node).expect("a node of the cluster").clone();
        let view: Arc<dyn ControlView> = self.views.get(&node).expect("a node").clone();
        let groups = Groups::new(node, db, view, Arc::new(link)).expect("valid config");
        let groups = match self.limit {
            Some(limit) => groups.limit(limit),
            None => groups,
        };
        self.net
            .nodes
            .lock()
            .expect("the lock")
            .insert(node, Arc::new(groups));
    }

    /// Restart every node with a limit of `limit` per operation.
    pub fn limit(&mut self, limit: std::time::Duration) {
        self.limit = Some(limit);
        let nodes: Vec<u64> = self.views.keys().copied().collect();
        for node in nodes {
            self.start(node);
        }
    }

    /// Node `node`'s groups.
    pub fn node(&self, node: u64) -> Arc<Groups<Replica>> {
        let nodes = self.net.nodes.lock().expect("the lock");
        Arc::clone(nodes.get(&node).expect("a started node"))
    }

    /// Cut `node` off from every other node, or reconnect it.
    pub fn cut(&self, node: u64, cut: bool) {
        let mut set = self.net.cut.lock().expect("the lock");
        if cut {
            set.insert(node);
        } else {
            set.remove(&node);
        }
    }

    /// Make `node` take every request and never answer, or answer again.
    pub fn silence(&self, node: u64, silent: bool) {
        let mut set = self.net.silent.lock().expect("the lock");
        if silent {
            set.insert(node);
        } else {
            set.remove(&node);
        }
    }

    /// Replicate every shard that is not yet on every node, in every view.
    pub fn replicate_all(&mut self) {
        let views: Vec<_> = self.views.values().cloned().collect();
        let nodes: std::collections::BTreeSet<NodeId> =
            self.views.keys().map(|&n| NodeId(n)).collect();
        let start = self.next;
        let mut count: u64 = 0;
        for view in &views {
            count = 0;
            view.0.send_modify(|state| {
                let mut changed = (**state).clone();
                let shards: Vec<u64> = changed
                    .shards()
                    .map(|shard| shard.first)
                    .filter(|&first| changed.replicas(first).is_none())
                    .collect();
                for (index, shard) in (start..).zip(shards) {
                    let replicas = nodes.clone();
                    changed
                        .apply(index, Command::Replicate { shard, replicas })
                        .expect("replicate");
                    count = count.wrapping_add(1);
                }
                *state = Arc::new(changed);
            });
        }
        self.next = self.next.wrapping_add(count);
    }

    /// Give the shard of [`grain`] to `owner` in the views of `nodes`.
    pub fn assign(&mut self, owner: u64, nodes: &[u64]) {
        let index = self.next;
        self.next = self.next.wrapping_add(1);
        for node in nodes {
            let view = self.views.get(node).expect("a node of the cluster");
            view.0.send_modify(|state| {
                let mut changed = (**state).clone();
                let shard = changed.shard_of(&grain()).expect("bootstrapped").first;
                let assign = Command::Assign {
                    shard,
                    owner: NodeId(owner),
                };
                changed
                    .apply(index, assign)
                    .expect("a replica takes the shard");
                *state = Arc::new(changed);
            });
        }
    }
}
