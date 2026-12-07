//! Replica groups (issue #130, ADR 0015) between simulated hosts: each host serves its
//! groups on [`REPLICA_PORT`] over turmoil's TCP, one request and one reply per connection.
//!
//! A group's Raft opens lazily, in whichever task first needs it, and spawns its tasks
//! there. A grain's turn in the simulation runs on the turmoil host of the client that
//! called it, whose tasks end with the client, and openraft's deterministic randomness
//! needs a seed in the task. So every call into the groups runs on its own host's runtime,
//! under the host's seed ([`Seeded`]).

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;

use openraft_rt::deterministic_rng::DeterministicRng;
use openraft_rt_tokio::TokioRuntime;
use raftor_domain::BoxFuture;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::control::ControlView;
use raftor_domain::storage::Etag;
use raftor_domain::storage::GrainStorage;
use raftor_domain::storage::StorageError;
use raftor_domain::storage::Stored;
use raftor_replica::GroupReply;
use raftor_replica::GroupRequest;
use raftor_replica::Groups;
use raftor_replica::Transport;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use turmoil::net::TcpListener;
use turmoil::net::TcpStream;

use crate::formation::Members;

openraft::declare_raft_types!(
    /// A replica group's types in the simulation: record writes, with randomness from the
    /// host's seed, as the control plane's.
    pub ReplicaTypes:
        D = raftor_replica::Op,
        R = raftor_replica::Outcome,
        Node = openraft::BasicNode,
        AsyncRuntime = DeterministicRng<TokioRuntime>,
);

/// A host's replica groups.
pub type SimGroups = Groups<ReplicaTypes>;

/// The port every host serves its replica groups on.
pub const REPLICA_PORT: u16 = 9100;

/// A request on the wire: the sender, the group and the request.
type Frame = (u64, u64, GroupRequest);

/// Open the replica groups of node `node` in `disk`, timed by `config`, with openraft's
/// randomness drawn from `seed`, and serve them to the other hosts until the host stops.
///
/// # Errors
///
/// Fails when the database does not open, the port does not bind, or `config` does not
/// validate.
pub async fn start(
    node: u64,
    seed: u64,
    disk: &Path,
    view: Arc<dyn ControlView>,
    members: Arc<Mutex<Members>>,
    config: &openraft::Config,
) -> io::Result<Arc<Seeded>> {
    let db = fjall::Database::builder(disk)
        .open()
        .map_err(io::Error::other)?;
    let transport = Arc::new(SimTransport {
        from: node,
        members,
    });
    let groups = Groups::new(node, db, view, transport)?
        .raft_config(config.clone())?
        .inline_io();
    let owned = Arc::new(groups);
    let groups = Arc::new(Seeded {
        groups: Arc::downgrade(&owned),
        seed,
        host: tokio::runtime::Handle::current(),
    });
    // The host's own task owns the groups, so a crash closes their database, though the
    // grain node that holds `Seeded` outlives the host in the shared network.
    tokio::spawn(async move {
        let _owned = owned;
        std::future::pending::<()>().await;
    });
    let listener = TcpListener::bind(("0.0.0.0", REPLICA_PORT)).await?;
    tokio::spawn(serve(listener, Arc::downgrade(&groups)));

    Ok(groups)
}

/// A host's replica groups, called on the host's runtime under the host's seed.
pub struct Seeded {
    /// The groups, while the host runs.
    groups: Weak<SimGroups>,
    /// The seed every call runs under.
    seed: u64,
    /// The runtime of the host the groups belong to.
    host: tokio::runtime::Handle,
}

impl Seeded {
    /// Run `work` with the groups on this host's runtime, under its seed.
    async fn on_host<T, F>(&self, work: impl FnOnce(Arc<SimGroups>) -> F) -> io::Result<T>
    where
        F: std::future::Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let groups = self
            .groups
            .upgrade()
            .ok_or_else(|| io::Error::other("the host stopped"))?;
        let work = DeterministicRng::<TokioRuntime>::scope(self.seed, work(groups));
        self.host.spawn(work).await.map_err(io::Error::other)
    }

    /// Run the storage call `work` on this host; a host that stopped is unavailable.
    fn storage<'a, T, F>(
        &'a self,
        work: impl FnOnce(Arc<SimGroups>) -> F + Send + 'a,
    ) -> BoxFuture<'a, Result<T, StorageError>>
    where
        F: std::future::Future<Output = Result<T, StorageError>> + Send + 'static,
        T: Send + 'static,
    {
        Box::pin(async move {
            let done = self.on_host(work).await;
            done.map_err(|error| StorageError::Unavailable(error.to_string()))?
        })
    }
}

impl GrainStorage for Seeded {
    fn read<'a>(&'a self, id: &'a GrainId) -> BoxFuture<'a, Result<Option<Stored>, StorageError>> {
        let id = id.clone();
        self.storage(move |groups| async move { groups.read(&id).await })
    }

    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        let id = id.clone();
        self.storage(move |groups| async move { groups.write(&id, data, expected, epoch).await })
    }

    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        let id = id.clone();
        self.storage(move |groups| async move { groups.clear(&id, expected).await })
    }
}

/// Answer each connection's request with `groups`, for as long as they run.
async fn serve(listener: TcpListener, groups: Weak<Seeded>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let Some(groups) = groups.upgrade() else {
            return;
        };
        tokio::spawn(async move {
            if let Err(error) = answer(stream, &groups).await {
                tracing::debug!("replica connection closed: {error}");
            }
        });
    }
}

/// Read one request from `stream`, and write the reply of `groups`, or why they refused.
async fn answer(mut stream: TcpStream, groups: &Seeded) -> io::Result<()> {
    let (from, group, request): Frame = decode(&read(&mut stream).await?)?;
    let handled = groups
        .on_host(move |groups| async move { groups.handle(from, group, request).await })
        .await;
    let reply = handled
        .and_then(|reply| reply)
        .map_err(|error| error.to_string());

    write(&mut stream, &encode(&reply)?).await
}

/// Sends a group's requests to other hosts, found by the node id each reported last.
struct SimTransport {
    /// The sending node.
    from: u64,
    /// Where each node id runs.
    members: Arc<Mutex<Members>>,
}

impl SimTransport {
    /// The turmoil host that runs node `node`, if one reported it.
    fn host(&self, node: u64) -> Option<String> {
        let members = self
            .members
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        members
            .ids
            .iter()
            .find(|(_, ids)| ids.last().is_some_and(|id| id.0 == node))
            .map(|(host, _)| host.clone())
    }
}

impl Transport for SimTransport {
    fn call(
        &self,
        to: u64,
        group: u64,
        request: GroupRequest,
    ) -> BoxFuture<'static, io::Result<GroupReply>> {
        let (host, from) = (self.host(to), self.from);
        Box::pin(async move {
            let host = host.ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
            let mut stream = TcpStream::connect((host.as_str(), REPLICA_PORT)).await?;
            let frame: Frame = (from, group, request);
            write(&mut stream, &encode(&frame)?).await?;
            let reply: Result<GroupReply, String> = decode(&read(&mut stream).await?)?;

            reply.map_err(|refusal| io::Error::other(format!("the group refused: {refusal}")))
        })
    }
}

/// `value` as JSON bytes.
fn encode<T: serde::Serialize>(value: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(io::Error::other)
}

/// The value in the JSON `bytes`.
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Write `bytes` as one frame: a big-endian `u32` length, then the bytes.
async fn write(stream: &mut TcpStream, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "a frame over 4 GiB"))?;
    stream.write_u32(len).await?;
    stream.write_all(bytes).await?;
    stream.flush().await
}

/// Read one frame.
async fn read(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let len = stream.read_u32().await?;
    let mut bytes = vec![0; usize::try_from(len).map_err(io::Error::other)?];
    stream.read_exact(&mut bytes).await?;

    Ok(bytes)
}
