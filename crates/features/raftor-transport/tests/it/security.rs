//! Security modes (E6 AC-5 to AC-7) and mutual TLS between nodes.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use raftor_domain::CallChain;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_rt::TokioRuntime;
use raftor_transport::Client;
use raftor_transport::Handler;
use raftor_transport::security::GatewaySecurity;
use raftor_transport::security::Mode;
use raftor_transport::security::PeerIdentity;
use raftor_transport::security::Security;
use raftor_transport::security::SecurityError;
use raftor_transport::security::Settings;
use raftor_transport::security::TlsFiles;
use raftor_transport::security::host_of;
use raftor_transport::security::resolve;
use raftor_transport::security::resolve_gateway;
use raftor_transport::security::socket_of;
use raftor_transport::serve;
use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::IsCa;
use rcgen::Issuer;
use rcgen::KeyPair;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

/// The name every test node's certificate carries.
const NODE: &str = "node.raftor.test";

/// A fresh directory for one test's files, removed with everything in it on drop, so no
/// private key stays behind.
struct Scratch(PathBuf);

impl Scratch {
    /// A new, empty directory under the system's temporary directory.
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("raftor-tls-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _removed = std::fs::remove_dir_all(&self.0);
    }
}

/// A cluster's TLS files in their own directory, which goes away with them.
struct Cluster {
    /// The files.
    files: TlsFiles,
    /// Holds the directory until the files are no longer needed.
    _dir: Scratch,
}

/// A CA, and a certificate for [`NODE`] it signed, written as PEM files.
fn cluster_files() -> Cluster {
    let dir = Scratch::new();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);

    let node_key = KeyPair::generate().unwrap();
    let node = CertificateParams::new(vec![NODE.to_owned()])
        .unwrap()
        .signed_by(&node_key, &issuer)
        .unwrap();

    let files = TlsFiles {
        ca: dir.0.join("ca.pem"),
        cert: dir.0.join("node.pem"),
        key: dir.0.join("node.key"),
    };
    std::fs::write(&files.ca, ca.pem()).unwrap();
    std::fs::write(&files.cert, node.pem()).unwrap();
    std::fs::write(&files.key, node_key.serialize_pem()).unwrap();
    Cluster { files, _dir: dir }
}

/// Settings for `mode` with `files`.
fn settings(mode: Option<Mode>, files: Option<TlsFiles>) -> Settings {
    Settings {
        mode,
        tls: files,
        client_ca: None,
    }
}

/// A one-byte request.
fn request() -> Request {
    let call = RemoteCall {
        grain: GrainId::new(GrainTypeId(1), GrainKey::from_u64(1)),
        interface: InterfaceId(1),
        version: 1,
        method: MethodId(1),
        args: vec![21],
        chain: CallChain::root(),
        timeout: Some(Duration::from_secs(5)),
    };

    Request {
        call,
        shard: 0,
        epoch: Epoch(1),
        table_version: 1,
        from: raftor_domain::control::NodeId(2),
        granted: false,
        generation: 0,
        op: raftor_domain::remote::Op::Call,
    }
}

/// Doubles the argument byte.
fn doubler() -> Handler {
    Arc::new(|request: Request, _trace| {
        let n = request.call.args.first().copied().unwrap_or_default();
        Box::pin(async move { Response::Reply(vec![n.wrapping_mul(2)]) })
    })
}

/// Serve one connection protected by `server`, then call it through `client`; the
/// answer, or the error that stopped the call.
async fn call_across(server: Security, client: Security) -> Result<Response, String> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        if let Ok((stream, _identity)) = server.accept(stream).await {
            let _served = serve(stream, doubler(), &TokioRuntime::new()).await;
        }
    });

    let stream = TcpStream::connect(addr).await.unwrap();
    let stream = client
        .connect(stream, NODE)
        .await
        .map_err(|error| error.to_string())?;
    let client = Client::new(stream, &TokioRuntime::new());
    client
        .call(request(), None)
        .await
        .map_err(|error| format!("{error:?}"))
}

/// Without a mode setting, a node uses TLS (AC-5), and calls cross mutual TLS.
#[tokio::test]
async fn tls_is_the_default() {
    let cluster = cluster_files();
    let security = resolve(&settings(None, Some(cluster.files.clone())), 3).unwrap();
    assert!(matches!(security, Security::Tls(_)));

    let answer = call_across(security.clone(), security).await;
    assert_eq!(answer, Ok(Response::Reply(vec![42])));
}

/// The default without TLS files is an error, never plaintext: only a setting that names
/// `mesh` runs without Raftor TLS (AC-6).
#[test]
fn plaintext_needs_an_explicit_mode() {
    let refused = resolve(&settings(None, None), 3);
    assert!(
        matches!(refused, Err(SecurityError::TlsFilesMissing)),
        "{:?}",
        refused.err()
    );

    let mesh = resolve(&settings(Some(Mode::Mesh), None), 3).unwrap();
    assert!(matches!(mesh, Security::Plain));
    assert_eq!("mesh".parse::<Mode>().ok(), Some(Mode::Mesh));
    assert!("plaintext".parse::<Mode>().is_err());
}

/// `insecure_dev` runs one node and refuses more (AC-7).
#[test]
fn insecure_dev_runs_alone() {
    let alone = resolve(&settings(Some(Mode::InsecureDev), None), 1).unwrap();
    assert!(matches!(alone, Security::Plain));

    let refused = resolve(&settings(Some(Mode::InsecureDev), None), 2);
    assert!(matches!(
        refused,
        Err(SecurityError::InsecureCluster { nodes: 2 })
    ));
}

/// A node whose certificate another CA signed is refused.
#[tokio::test]
async fn a_stranger_certificate_is_refused() {
    let (ours, theirs) = (cluster_files(), cluster_files());
    let ours = resolve(&settings(None, Some(ours.files.clone())), 3).unwrap();
    let theirs = resolve(&settings(None, Some(theirs.files.clone())), 3).unwrap();

    let answer = call_across(ours, theirs).await;
    assert!(answer.is_err(), "{answer:?}");
}

/// A plaintext caller cannot talk to a TLS node.
#[tokio::test]
async fn plaintext_cannot_reach_a_tls_node() {
    let cluster = cluster_files();
    let tls = resolve(&settings(None, Some(cluster.files.clone())), 3).unwrap();

    let answer =
        tokio::time::timeout(Duration::from_secs(5), call_across(tls, Security::Plain)).await;
    assert!(matches!(answer, Ok(Err(_))), "{answer:?}");
}

/// A node certificate paired with another cluster's CA fails at startup, not on every
/// connection later.
#[test]
fn a_certificate_from_another_ca_fails_at_load() {
    let (ours, theirs) = (cluster_files(), cluster_files());
    let mixed = TlsFiles {
        ca: theirs.files.ca.clone(),
        ..ours.files.clone()
    };

    let refused = resolve(&settings(None, Some(mixed)), 3);
    assert!(
        matches!(refused, Err(SecurityError::Tls(_))),
        "{:?}",
        refused.err()
    );
}

/// The test files go away with the cluster that holds them.
#[test]
fn test_files_are_removed() {
    let cluster = cluster_files();
    let dir = cluster.files.ca.parent().unwrap().to_owned();
    assert!(dir.exists());

    drop(cluster);
    assert!(!dir.exists());
}

/// A certificate covers an address whose host it names, as a DNS name or an IP address,
/// and no other; an unproven peer covers any (issue #97).
#[test]
fn an_identity_covers_the_hosts_its_certificate_names() {
    let certificate = |name: &str| {
        let key = KeyPair::generate().unwrap();
        let certificate = CertificateParams::new(vec![name.to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        PeerIdentity::Certificate(certificate.der().clone())
    };

    let named = certificate("node-1.raftor");
    assert!(named.covers("node-1.raftor:7000"));
    assert!(!named.covers("node-2.raftor:7000"));
    assert!(!named.covers("127.0.0.1:7000"));

    let ip = certificate("::1");
    assert!(ip.covers("[::1]:7000"));
    assert!(!ip.covers("[::2]:7000"));

    assert!(PeerIdentity::Unproven.covers("anything:1"));
    assert_eq!(host_of("[::1]:7000"), "::1");
    assert_eq!(host_of("node:7000"), "node");
    assert_eq!(host_of("svc.ns@10.0.0.1:7000"), "svc.ns");
    assert_eq!(host_of("quic:node:7000"), "node");
    assert_eq!(host_of("quic:[::1]:7000"), "::1");
    assert_eq!(socket_of("svc.ns@10.0.0.1:7000"), "10.0.0.1:7000");
    assert_eq!(socket_of("node:7000"), "node:7000");
}

/// A gateway needs the client CA under `tls`, runs plaintext under `insecure_dev`, and is
/// refused under `mesh`, where nothing tells its clients from members (issue #125).
#[test]
fn a_gateway_needs_its_own_client_ca() {
    let cluster = cluster_files();
    let no_client_ca = resolve_gateway(&settings(None, Some(cluster.files.clone())));
    assert!(
        matches!(no_client_ca, Err(SecurityError::ClientCaMissing)),
        "{:?}",
        no_client_ca.err()
    );

    let mesh = resolve_gateway(&settings(Some(Mode::Mesh), None));
    assert!(matches!(mesh, Err(SecurityError::GatewayUnderMesh)));
    let dev = resolve_gateway(&settings(Some(Mode::InsecureDev), None));
    assert!(matches!(dev, Ok(GatewaySecurity::Plain)));
}
