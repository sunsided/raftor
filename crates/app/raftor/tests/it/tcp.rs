//! Grain calls between nodes over TCP with mutual TLS (E6.5). A `cfg(test)` module, so
//! helpers may unwrap.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use raftor::CallError;
use raftor::ControlView;
use raftor::Node;
use raftor::NodeBuilder;
use raftor::NodeId;
use raftor::TcpNetwork;
use raftor::security::Security;
use raftor::security::Settings;
use raftor::security::TlsFiles;
use raftor::security::resolve;
use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::IsCa;
use rcgen::Issuer;
use rcgen::KeyPair;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::account::Account;
use crate::account::AccountRef;
use crate::cluster::id;
use crate::cluster::state;
use crate::cluster::view;
use crate::migration::Roamer;
use crate::migration::RoamerRef;

/// The name in every test node's certificate.
pub(crate) const NAME: &str = "localhost";

/// A directory of PEM files, removed with its private key on drop.
pub(crate) struct Scratch(pub(crate) PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _removed = std::fs::remove_dir_all(&self.0);
    }
}

/// A CA and one certificate for [`NAME`] it signed, which every node presents; the
/// mutual TLS settings that load them.
pub(crate) fn tls() -> (Scratch, Security) {
    let (dir, security, _impostor) = tls_with_impostor();
    (dir, security)
}

/// As [`tls`], plus the settings of an impostor: a certificate the same CA signed, but
/// for [`IMPOSTOR`], which names none of the nodes.
pub(crate) fn tls_with_impostor() -> (Scratch, Security, Security) {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("raftor-node-tls-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();

    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);

    let node = signed(&dir, "node", NAME, &issuer);
    let impostor = signed(&dir, "impostor", IMPOSTOR, &issuer);

    (Scratch(dir), node, impostor)
}

/// The name of the impostor's certificate: an address that reaches the test nodes, but
/// not the name in their membership entries.
pub(crate) const IMPOSTOR: &str = "127.0.0.1";

/// A certificate for `name` that `issuer` signed, its files in `dir` under `stem`, beside
/// the CA's `ca.pem`.
pub(crate) fn sign(dir: &Path, stem: &str, name: &str, issuer: &Issuer<'_, KeyPair>) -> TlsFiles {
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(vec![name.to_owned()])
        .unwrap()
        .signed_by(&key, issuer)
        .unwrap();
    let files = TlsFiles {
        ca: dir.join("ca.pem"),
        cert: dir.join(format!("{stem}.pem")),
        key: dir.join(format!("{stem}.key")),
    };
    std::fs::write(&files.cert, certificate.pem()).unwrap();
    std::fs::write(&files.key, key.serialize_pem()).unwrap();

    files
}

/// A new CA, its certificate written to `path`, and its issuer.
pub(crate) fn authority(path: &Path) -> Issuer<'static, KeyPair> {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = params.self_signed(&key).unwrap();
    std::fs::write(path, ca.pem()).unwrap();

    Issuer::new(params, key)
}

/// Mutual TLS settings with a certificate for `name` that `issuer` signed, its files in
/// `dir` under `stem`, beside the CA's `ca.pem`.
fn signed(dir: &Path, stem: &str, name: &str, issuer: &Issuer<'_, KeyPair>) -> Security {
    let files = sign(dir, stem, name, issuer);
    let settings = Settings {
        mode: None,
        tls: Some(files),
        client_ca: None,
    };

    resolve(&settings, 3).unwrap()
}

/// One node of a test cluster, serving on its own port.
pub(crate) struct Running {
    /// The node.
    pub(crate) node: Node,
    /// Its network, to serve again after a restart.
    network: TcpNetwork,
    /// Where it listens.
    pub(crate) address: SocketAddr,
    /// The task that serves its port.
    serving: JoinHandle<()>,
}

/// Serve `network` on `address` on a task of its own.
async fn serve(network: &TcpNetwork, address: SocketAddr) -> JoinHandle<()> {
    let listener = TcpListener::bind(address).await.unwrap();
    let network = network.clone();
    tokio::spawn(async move { network.serve(listener).await })
}

/// Nodes 1 to 3 over TCP with mutual TLS, all with `view`, each on a port of its own,
/// serving [`Account`].
async fn cluster(view: &Arc<dyn ControlView>, security: &Security) -> Vec<Running> {
    cluster_with(view, security, |builder, _| builder.grain::<Account>()).await
}

/// Nodes 1 to 3 as [`cluster`] builds them, each configured by `configure` with its id.
pub(crate) async fn cluster_with(
    view: &Arc<dyn ControlView>,
    security: &Security,
    configure: impl Fn(NodeBuilder, u64) -> NodeBuilder,
) -> Vec<Running> {
    let mut listeners = Vec::new();
    for _ in 1..=3 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addresses: Vec<SocketAddr> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
    let book: HashMap<NodeId, String> = (1..)
        .zip(&addresses)
        .map(|(id, address)| (NodeId(id), format!("{NAME}:{}", address.port())))
        .collect();

    let mut nodes = Vec::new();
    for ((id, listener), address) in (1..).zip(listeners).zip(addresses) {
        let network = TcpNetwork::with_addresses(security.clone(), book.clone());
        let builder = Node::builder().cluster(NodeId(id), Arc::clone(view), &network);
        let node = configure(builder, id).build();
        let serving = {
            let network = network.clone();
            tokio::spawn(async move { network.serve(listener).await })
        };
        nodes.push(Running {
            node,
            network,
            address,
            serving,
        });
    }

    nodes
}

/// A call made on any node runs on the Shard Owner, across TCP and mutual TLS (AC-1, in
/// one process).
#[tokio::test(flavor = "multi_thread")]
async fn calls_cross_tcp_with_mutual_tls() {
    let (_files, security) = tls();
    let view: Arc<dyn ControlView> = view(state(&[(id::<Account>(5), 2)]));
    let nodes = cluster(&view, &security).await;

    let from_first: AccountRef = nodes[0].node.get(5);
    let from_third: AccountRef = nodes[2].node.get(5);
    assert_eq!(from_first.deposit(3).await, Ok(3));
    assert_eq!(from_third.deposit(4).await, Ok(7));
    assert_eq!(from_first.balance().await, Ok(7));

    let counts: Vec<usize> = nodes.iter().map(|r| r.node.activation_count()).collect();
    assert_eq!(counts, [0, 1, 0]);
}

/// Stopping the owner's listener closes its connections. A call that meets the closed
/// connection fails, since it may have run, and the call after it connects anew. The
/// connections close on their own tasks, so the first call may still get through.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_connection_is_replaced() {
    let (_files, security) = tls();
    let view: Arc<dyn ControlView> = view(state(&[(id::<Account>(5), 2)]));
    let mut nodes = cluster(&view, &security).await;
    let account: AccountRef = nodes[0].node.get(5);
    assert_eq!(account.deposit(3).await, Ok(3));

    let owner = &mut nodes[1];
    owner.serving.abort();
    let _aborted = (&mut owner.serving).await;
    owner.serving = serve(&owner.network, owner.address).await;

    // The retry runs on a new connection, so only the first call may meet the old one.
    match account.deposit(4).await {
        Ok(7) => {}
        Err(CallError::Unavailable) => {
            let retried = account.deposit(4).await;
            assert_eq!(retried, Ok(7), "the owner kept its activation");
        }
        other => panic!("unexpected first answer: {other:?}"),
    }
}

/// Connections that never finish their setup hold at most 128 of a node listener's tasks
/// (its private `MAX_SETTING_UP`): one past them is closed at once, not after the setup
/// timeout.
#[tokio::test(flavor = "multi_thread")]
async fn connections_stuck_in_setup_are_bounded() {
    use tokio::io::AsyncReadExt as _;

    let (_files, security) = tls();
    let view: Arc<dyn ControlView> = view(state(&[(id::<Account>(5), 2)]));
    let nodes = cluster(&view, &security).await;
    let mut stuck = Vec::new();
    for _ in 0..128 {
        stuck.push(
            tokio::net::TcpStream::connect(nodes[0].address)
                .await
                .unwrap(),
        );
    }
    // Until the listener has accepted them all.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let mut extra = tokio::net::TcpStream::connect(nodes[0].address)
        .await
        .unwrap();
    let read =
        tokio::time::timeout(std::time::Duration::from_secs(2), extra.read(&mut [0; 1])).await;
    assert!(
        matches!(read, Ok(Ok(0) | Err(_))),
        "closed at once, got {read:?}"
    );
}

/// After a connect to a node fails, calls to it fail at once for a short back-off instead
/// of each connecting anew, and connect again once it is over (issue #124). On a paused
/// clock, which the transport's runtime reads, so wall time cannot end the back-off early.
#[tokio::test(start_paused = true)]
async fn an_unreachable_node_fails_calls_fast() {
    let (_files, security) = tls();
    let closed = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let dials = Arc::new(AtomicUsize::new(0));
    let book = {
        let dials = Arc::clone(&dials);
        Arc::new(move |_| {
            dials.fetch_add(1, Ordering::SeqCst);
            Some(format!("{NAME}:{}", closed.port()))
        })
    };
    let network = TcpNetwork::new(security, book);
    let view: Arc<dyn ControlView> = view(state(&[(id::<Account>(5), 2)]));
    let node = Node::builder()
        .cluster(NodeId(1), view, &network)
        .grain::<Account>()
        .build();
    let account: AccountRef = node.get(5);

    assert_eq!(account.deposit(1).await, Err(CallError::Unavailable));
    assert_eq!(account.deposit(1).await, Err(CallError::Unavailable));
    assert_eq!(
        dials.load(Ordering::SeqCst),
        1,
        "the second call did not connect"
    );

    tokio::time::advance(std::time::Duration::from_millis(150)).await;
    assert_eq!(account.deposit(1).await, Err(CallError::Unavailable));
    assert_eq!(
        dials.load(Ordering::SeqCst),
        2,
        "a connect after the back-off"
    );
}

/// A caller whose certificate the cluster's CA signed, but for another name, cannot claim
/// a member's node id: the owner refuses its grain connection (issue #97). The same
/// caller with the member's certificate gets through. So does a caller whose id has no
/// address yet, such as a node that joined a moment ago: it impersonates no known node.
#[tokio::test(flavor = "multi_thread")]
async fn an_impostor_cannot_claim_a_members_id() {
    let (_files, security, impostor) = tls_with_impostor();
    let view: Arc<dyn ControlView> = view(state(&[(id::<Account>(5), 2)]));
    let nodes = cluster(&view, &security).await;
    let book: HashMap<NodeId, String> = (1..)
        .zip(&nodes)
        .map(|(id, r)| (NodeId(id), format!("{NAME}:{}", r.address.port())))
        .collect();
    let claims = |id: u64, security: &Security| {
        let network = TcpNetwork::with_addresses(security.clone(), book.clone());
        let node = Node::builder()
            .cluster(NodeId(id), Arc::clone(&view), &network)
            .grain::<Account>()
            .build();
        (node, network)
    };

    let (fake, _network) = claims(1, &impostor);
    let account: AccountRef = fake.get(5);
    assert_eq!(account.deposit(3).await, Err(CallError::Unavailable));

    let (real, _network) = claims(1, &security);
    let account: AccountRef = real.get(5);
    assert_eq!(account.deposit(3).await, Ok(3));

    let (unknown, _network) = claims(9, &impostor);
    let account: AccountRef = unknown.get(5);
    assert_eq!(
        account.deposit(4).await,
        Ok(7),
        "a node without an address was refused"
    );
}

/// A call across TCP joins the caller's trace: the caller's `call` span, the owner's
/// `remote call` span and its `turn` span share the caller's trace id (E6 AC-4).
#[cfg(feature = "otlp")]
#[tokio::test(flavor = "multi_thread")]
async fn a_call_carries_its_trace_across_nodes() {
    use std::time::Duration;

    use opentelemetry_sdk::trace::InMemorySpanExporter;
    use tracing::Instrument as _;

    let exporter = InMemorySpanExporter::default();
    let _telemetry = raftor_telemetry::init_with_exporter(exporter.clone()).unwrap();
    let (_files, security) = tls();
    let view: Arc<dyn ControlView> = view(state(&[(id::<Account>(5), 2)]));
    let nodes = cluster(&view, &security).await;

    let account: AccountRef = nodes[0].node.get(5);
    let client = tracing::info_span!("client");
    let deposit = async { account.deposit(3).await }.instrument(client);
    assert_eq!(deposit.await, Ok(3));

    // The owner ends its spans after it sent the reply, on its own task over a real
    // socket, so the test waits for them with a bound. Other tests run alongside and export
    // spans of the same names, so each one is looked for in the client's trace.
    let names = ["call", "remote call", "turn"];
    let mut missing = names.to_vec();
    for _ in 0..100 {
        let spans = exporter.get_finished_spans().unwrap();
        let client = spans
            .iter()
            .find(|span| span.name == "client")
            .map(|span| span.span_context.trace_id());
        missing = names
            .into_iter()
            .filter(|name| {
                !spans
                    .iter()
                    .any(|span| span.name == *name && Some(span.span_context.trace_id()) == client)
            })
            .collect();
        if client.is_some() && missing.is_empty() {
            break;
        }

        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert!(
        missing.is_empty(),
        "not in the client's trace in time: {missing:?}"
    );
}

/// A placed grain moves between nodes over TCP with its migration context: the owner's
/// release, adopt and placement requests cross the wire like calls.
#[tokio::test(flavor = "multi_thread")]
async fn a_grain_migrates_across_tcp() {
    let (_files, security) = tls();
    let mut renewed = state(&[]);
    for node in 1..=3 {
        let index = renewed.last_applied().saturating_add(1);
        let renew = raftor_domain::control::Command::Renew {
            node: NodeId(node),
            incarnation: node,
        };
        renewed.apply(index, renew).unwrap();
    }
    let view: Arc<dyn ControlView> = view(renewed);
    let wait = std::time::Duration::from_millis(100);
    let nodes = cluster_with(&view, &security, |builder, id| {
        builder.placement(wait, id).grain::<Roamer>()
    })
    .await;

    let near: RoamerRef = nodes[1].node.get(1);
    assert_eq!(near.hit().await, Ok(1));
    let moved = nodes[0].node.migrate(near.id().clone(), NodeId(3)).await;
    assert_eq!(moved, Ok(true));

    let far: RoamerRef = nodes[0].node.get(1);
    assert_eq!(far.hit().await, Ok(2), "the count moved with the grain");
    let counts: Vec<usize> = nodes.iter().map(|r| r.node.activation_count()).collect();
    assert_eq!(counts, [0, 0, 1]);
}
