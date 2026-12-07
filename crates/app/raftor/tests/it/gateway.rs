//! Gateways (issue #125): a client that is not a member calls grains through a gateway,
//! moves to another when its gateway stops, and cannot pass as a member, nor a member as a
//! client. A `cfg(test)` module, so helpers may unwrap.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use std::time::Duration;
use std::time::Instant;

use raftor::CallError;
use raftor::Client;
use raftor::Config;
use raftor::ControlView;
use raftor::ExclusiveContext;
use raftor::Server;
use raftor::ServerConfig;
use raftor::security::ClientSecurity;
use raftor::security::GatewaySecurity;
use raftor::security::Settings;
use raftor::security::TlsFiles;
use raftor::security::resolve;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::account::Account;
use crate::account::AccountRef;
use crate::cluster::id;
use crate::cluster::state;
use crate::cluster::view;
use crate::tcp::NAME;
use crate::tcp::Running;
use crate::tcp::Scratch;
use crate::tcp::authority;
use crate::tcp::cluster_with;
use crate::tcp::sign;

/// How long a call may take on the test nodes; shorter than a client's own timeout.
const NODE_TIMEOUT: Duration = Duration::from_secs(1);

/// A grain with a one-way method and a slow one.
#[derive(Default)]
pub struct Courier;

#[raftor::grain(type_id = 100)]
impl Courier {
    /// Take a note; callers do not wait.
    #[method(id = 1, one_way)]
    fn note(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {}

    /// Wait `millis`, then answer.
    #[method(id = 2)]
    async fn stall(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, millis: u64) -> bool {
        tokio::time::sleep(Duration::from_millis(millis)).await;
        true
    }
}

/// The files of a test: the members' CA and certificate for [`NAME`], and the client CA
/// and a client's certificate.
struct Pki {
    /// Removes the files at the end.
    _dir: Scratch,
    /// The members' CA, certificate and key.
    member: TlsFiles,
    /// The client CA's certificate.
    client_ca: std::path::PathBuf,
    /// The members' CA, and the client's certificate and key.
    client: TlsFiles,
}

/// A fresh [`Pki`].
fn pki() -> Pki {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("raftor-gateway-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();

    let members = authority(&dir.join("ca.pem"));
    let member = sign(&dir, "node", NAME, &members);
    let client_ca = dir.join("client-ca.pem");
    let clients = authority(&client_ca);
    let client = sign(&dir, "client", "client", &clients);

    Pki {
        _dir: Scratch(dir),
        member,
        client_ca,
        client,
    }
}

/// Nodes 1 to 3 over TCP with mutual TLS, serving [`Account`], and gateways on nodes 1 and
/// 2 with the tasks that serve them and their addresses.
async fn gateways(pki: &Pki) -> (Vec<Running>, Vec<(JoinHandle<()>, String)>) {
    let settings = Settings {
        mode: None,
        tls: Some(pki.member.clone()),
        client_ca: None,
    };
    let security = resolve(&settings, 3).unwrap();
    let view: Arc<dyn ControlView> = view(state(&[(id::<Account>(5), 3)]));
    let config = Config {
        call_timeout: NODE_TIMEOUT,
        ..Config::default()
    };
    let nodes = cluster_with(&view, &security, |builder, _| {
        builder.config(config).grain::<Account>().grain::<Courier>()
    })
    .await;

    let gateway = GatewaySecurity::load(&pki.member, &pki.client_ca).unwrap();
    let mut served = Vec::new();
    for running in &nodes[..2] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("{NAME}@{}", listener.local_addr().unwrap());
        let (node, gateway) = (running.node.clone(), gateway.clone());
        let task = tokio::spawn(async move { node.serve_gateway(listener, gateway).await });
        served.push((task, address));
    }

    (nodes, served)
}

/// A client calls a grain through a gateway. Once that gateway stops, its connections
/// close, at most one call fails, the next go through the other gateway, and no call ran
/// twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_calls_through_a_gateway_and_moves_on() {
    let pki = pki();
    let (_nodes, served) = gateways(&pki).await;
    let addresses: Vec<String> = served.iter().map(|(_, address)| address.clone()).collect();
    let security = ClientSecurity::load(&pki.client).unwrap();
    let client = Client::builder(addresses.clone(), security.clone())
        .grain::<Account>()
        .build();
    let account: AccountRef = client.get(5);
    assert_eq!(account.deposit(3).await, Ok(3));
    let only_first = Client::builder(addresses[..1].to_vec(), security)
        .grain::<Account>()
        .build();
    let stranded: AccountRef = only_first.get(5);
    assert_eq!(stranded.balance().await, Ok(3));

    let (first, _) = &served[0];
    first.abort();
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(
        stranded.balance().await,
        Err(CallError::Unavailable),
        "the stopped gateway's connection still serves"
    );
    let mut deposited = 3;
    let mut failed = 0;
    for _ in 0..3 {
        match account.deposit(1).await {
            Ok(balance) => {
                deposited += 1;
                assert_eq!(balance, deposited, "a call ran twice or not at all");
            }
            Err(error) => {
                assert_eq!(error, CallError::Unavailable);
                failed += 1;
            }
        }
    }

    assert!(
        failed <= 1,
        "{failed} calls failed after the gateway stopped"
    );
    assert_eq!(account.balance().await, Ok(deposited));
}

/// A client of the cluster's gateways, with the client's certificate.
fn client(pki: &Pki, gateways: Vec<String>) -> Client {
    Client::builder(gateways, ClientSecurity::load(&pki.client).unwrap())
        .grain::<Account>()
        .grain::<Courier>()
        .build()
}

/// A gateway that never answers, first in the list, is passed over: the call that waited
/// on it times out, and the next goes through the other gateway.
#[tokio::test(flavor = "multi_thread")]
async fn a_hung_gateway_is_passed_over() {
    let pki = pki();
    let (_nodes, served) = gateways(&pki).await;
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_address = format!("{NAME}@{}", silent.local_addr().unwrap());
    let client = Client::builder(
        vec![silent_address, served[1].1.clone()],
        ClientSecurity::load(&pki.client).unwrap(),
    )
    .config(Config {
        call_timeout: Duration::from_millis(500),
        ..Config::default()
    })
    .grain::<Account>()
    .build();

    let account: AccountRef = client.get(5);
    assert_eq!(account.deposit(1).await, Err(CallError::Timeout));
    assert_eq!(account.deposit(1).await, Ok(1));
}

/// A connection whose call got no answer in time is not used again: a gateway that
/// admits clients and then never answers sees a new connection for each call.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_connection_is_dropped() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&accepted);
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            counted.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                raftor_transport::gateway::admit(&mut stream, raftor::Uuid::from_bytes([1; 16]))
                    .await
                    .unwrap();
                while let Ok(Some(_)) = raftor_transport::read_frame(&mut stream).await {}
            });
        }
    });

    let client = Client::builder(vec![address], ClientSecurity::Plain)
        .config(Config {
            call_timeout: Duration::from_secs(1),
            ..Config::default()
        })
        .grain::<Account>()
        .build();
    let account: AccountRef = client.get(5);
    assert_eq!(account.balance().await, Err(CallError::Timeout));
    // The caller stops waiting at its deadline; the call's own task gives up on the
    // connection at the same deadline, read a moment later, and forgets it then.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(account.balance().await, Err(CallError::Timeout));
    // The accept loop may count the second connection a moment after the call gave up.
    for _ in 0..50 {
        if accepted.load(Ordering::Relaxed) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(accepted.load(Ordering::Relaxed), 2);
}

/// A one-way message fails at once on a client, and a call runs at most for the gateway
/// node's call timeout, however long the client waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_gateway_answers_calls_within_its_timeout() {
    let pki = pki();
    let (_nodes, served) = gateways(&pki).await;
    let client = client(&pki, vec![served[0].1.clone()]);
    let courier: CourierRef = client.get(1);
    assert_eq!(courier.note(), Err(CallError::Unavailable));

    let started = Instant::now();
    assert_eq!(courier.stall(20_000).await, Err(CallError::Timeout));
    assert!(
        started.elapsed() < NODE_TIMEOUT * 5,
        "{:?}",
        started.elapsed()
    );
}

/// A local grain type cannot be registered on a client.
#[test]
#[should_panic(expected = "is local")]
fn a_client_refuses_local_grains() {
    let _client = Client::builder(Vec::new(), ClientSecurity::Plain)
        .grain::<crate::one_way::Inbox>()
        .build();
}

/// A member's certificate opens no client connection, a client's opens no member
/// connection, and a gateway refuses a client CA that signs members too.
#[tokio::test(flavor = "multi_thread")]
async fn clients_and_members_stay_apart() {
    let pki = pki();
    let (nodes, served) = gateways(&pki).await;
    let (_, gateway) = &served[0];

    let impostor = Client::builder(
        vec![gateway.clone()],
        ClientSecurity::load(&pki.member).unwrap(),
    )
    .grain::<Account>()
    .build();
    let account: AccountRef = impostor.get(5);
    assert_eq!(account.deposit(3).await, Err(CallError::Unavailable));

    let member = format!("{NAME}@{}", nodes[0].address);
    let intruder = Client::builder(vec![member], ClientSecurity::load(&pki.client).unwrap())
        .grain::<Account>()
        .build();
    let account: AccountRef = intruder.get(5);
    assert_eq!(account.deposit(3).await, Err(CallError::Unavailable));

    let shared = GatewaySecurity::load(&pki.member, &pki.member.ca);
    assert!(shared.is_err(), "a client CA that signs members");
}

/// A server started with `RAFTOR_GATEWAY_LISTEN` serves clients there.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_serves_its_gateway() {
    let dir = tempfile::tempdir().unwrap();
    let vars = HashMap::from([
        ("RAFTOR_DATA_DIR", dir.path().display().to_string()),
        ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
        ("RAFTOR_SECURITY", "insecure_dev".to_owned()),
        ("RAFTOR_BOOTSTRAP_VOTERS", "1".to_owned()),
        ("RAFTOR_GATEWAY_LISTEN", "127.0.0.1:0".to_owned()),
    ]);
    let config = ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap();
    let server = Server::start(&config, raftor::NodeBuilder::grain::<Account>)
        .await
        .unwrap();
    let gateway = server.gateway_address().expect("a gateway listens");

    let client = Client::builder(vec![gateway.to_string()], ClientSecurity::Plain)
        .grain::<Account>()
        .build();
    let account: AccountRef = client.get("alice");
    assert_eq!(account.deposit(5).await, Ok(5));
    assert_eq!(account.balance().await, Ok(5));

    let members = Client::builder(
        vec![server.grain_address().to_owned()],
        ClientSecurity::Plain,
    )
    .grain::<Account>()
    .build();
    let intruder: AccountRef = members.get("alice");
    assert_eq!(
        intruder.balance().await,
        Err(CallError::Unavailable),
        "the grain port"
    );

    server.stop().await.unwrap();
    // The gateway's task ends once it sees the stop.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        account.balance().await,
        Err(CallError::Unavailable),
        "stopped"
    );
    let reopened = tokio::net::TcpStream::connect(gateway).await;
    assert!(reopened.is_err(), "the gateway still listens");
}

/// The spans named `name` in the trace `trace`.
#[cfg(feature = "otlp")]
fn in_trace(
    spans: &[opentelemetry_sdk::trace::SpanData],
    trace: opentelemetry::trace::TraceId,
    name: &str,
) -> bool {
    spans
        .iter()
        .any(|span| span.name == name && span.span_context.trace_id() == trace)
}

/// A client's call carries its trace through the gateway (issue #198): a client the
/// gateway checked with mutual TLS joins the gateway's and the owner's spans to its trace;
/// a plaintext one only gets a link from the gateway's span.
#[cfg(feature = "otlp")]
#[tokio::test(flavor = "multi_thread")]
async fn a_client_call_carries_its_trace() {
    use tracing::Instrument as _;

    let exporter = crate::support::spans();
    let pki = pki();
    let (_nodes, served) = gateways(&pki).await;
    let client = client(&pki, vec![served[0].1.clone()]);
    let account: AccountRef = client.get(5);
    let calling = tracing::info_span!("tls client");
    assert_eq!(
        async { account.deposit(1).await }.instrument(calling).await,
        Ok(1)
    );

    let mut found = false;
    for _ in 0..100 {
        let spans = exporter.get_finished_spans().unwrap();
        let client = spans.iter().find(|span| span.name == "tls client");
        if let Some(client) = client {
            let trace = client.span_context.trace_id();
            if in_trace(&spans, trace, "gateway call") && in_trace(&spans, trace, "turn") {
                found = true;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        found,
        "the gateway's and owner's spans are not in the client's trace"
    );
}

/// A plaintext client's trace context is only linked from the gateway's span, which starts
/// a trace of its own (issue #198).
#[cfg(feature = "otlp")]
#[tokio::test(flavor = "multi_thread")]
async fn a_plaintext_client_is_only_linked() {
    use tracing::Instrument as _;

    let exporter = crate::support::spans();
    let dir = tempfile::tempdir().unwrap();
    let vars = HashMap::from([
        ("RAFTOR_DATA_DIR", dir.path().display().to_string()),
        ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
        ("RAFTOR_SECURITY", "insecure_dev".to_owned()),
        ("RAFTOR_BOOTSTRAP_VOTERS", "1".to_owned()),
        ("RAFTOR_GATEWAY_LISTEN", "127.0.0.1:0".to_owned()),
    ]);
    let config = ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap();
    let server = Server::start(&config, raftor::NodeBuilder::grain::<Account>)
        .await
        .unwrap();
    let gateway = server.gateway_address().expect("a gateway listens");
    let client = Client::builder(vec![gateway.to_string()], ClientSecurity::Plain)
        .grain::<Account>()
        .build();
    let account: AccountRef = client.get("plain");
    let calling = tracing::info_span!("plain client");
    assert_eq!(
        async { account.deposit(1).await }.instrument(calling).await,
        Ok(1)
    );
    server.stop().await.unwrap();

    let spans = exporter.get_finished_spans().unwrap();
    let client = spans
        .iter()
        .find(|span| span.name == "plain client")
        .expect("the client's span is exported");
    let linked = spans
        .iter()
        .find(|span| {
            span.name == "gateway call"
                && span
                    .links
                    .iter()
                    .any(|link| link.span_context.span_id() == client.span_context.span_id())
        })
        .expect("no gateway call links to the client's span");
    assert_ne!(
        linked.span_context.trace_id(),
        client.span_context.trace_id(),
        "a plaintext client joined the gateway's trace"
    );
}
