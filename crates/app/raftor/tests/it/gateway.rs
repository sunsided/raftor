//! Gateways (issue #125): a client that is not a member calls grains through a gateway,
//! moves to another when its gateway stops, and cannot pass as a member, nor a member as a
//! client. A `cfg(test)` module, so helpers may unwrap.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use std::time::Duration;
use std::time::Instant;

use raftor::__private::Grain as _;
use raftor::__private::wire::decode_reply;
use raftor::__private::wire::encode_arg;
use raftor::CallError;
use raftor::Client;
use raftor::Config;
use raftor::ControlView;
use raftor::ExclusiveContext;
use raftor::MethodId;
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
use crate::account::AccountError;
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
    let client = Client::builder(addresses.clone(), security.clone()).build();
    let account: AccountRef = client.get(5);
    assert_eq!(account.deposit(3).await, Ok(3));
    let only_first = Client::builder(addresses[..1].to_vec(), security).build();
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

/// A client with no grain types registered calls a grain through a gateway with encoded
/// arguments, and decodes the reply, the method's error included.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_calls_an_unregistered_grain_type_encoded() {
    let pki = pki();
    let (_nodes, served) = gateways(&pki).await;
    let addresses: Vec<String> = served.iter().map(|(_, address)| address.clone()).collect();
    let client = Client::builder(addresses, ClientSecurity::load(&pki.client).unwrap()).build();
    let call = |method, amount: u64| {
        let mut args = Vec::new();
        encode_arg(&amount, 0, &mut args);
        let reply = client.call(
            id::<Account>(5),
            Account::INTERFACE_ID,
            Account::VERSION,
            MethodId(method),
            args,
        );
        async move { decode_reply::<u64, AccountError>(&reply.await.unwrap()) }
    };

    assert_eq!(call(1, 4).await, Ok(4), "deposit");
    assert_eq!(
        call(2, 9).await,
        Err(CallError::Application(AccountError::InsufficientFunds {
            balance: 4
        })),
        "withdraw more than the balance"
    );
}

/// A client called as a tower service (issue #223) reaches the grain through a gateway, as
/// [`Client::call`] does.
#[cfg(feature = "tower")]
#[tokio::test(flavor = "multi_thread")]
async fn a_client_serves_calls_as_a_tower_service() {
    use tower_service::Service;

    let pki = pki();
    let (_nodes, served) = gateways(&pki).await;
    let addresses: Vec<String> = served.iter().map(|(_, address)| address.clone()).collect();
    let mut client = client(&pki, addresses);
    let mut args = Vec::new();
    encode_arg(&7_u64, 0, &mut args);

    std::future::poll_fn(|cx| client.poll_ready(cx))
        .await
        .unwrap();
    // The inherent `Client::call` shadows the trait's method.
    let reply = Service::call(
        &mut client,
        raftor::RemoteCall {
            grain: id::<Account>(8),
            interface: Account::INTERFACE_ID,
            version: Account::VERSION,
            method: MethodId(1),
            args,
            chain: raftor::CallChain::root(),
            timeout: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(decode_reply::<u64, AccountError>(&reply), Ok(7), "deposit");
}

/// A client of the cluster's gateways, with the client's certificate.
fn client(pki: &Pki, gateways: Vec<String>) -> Client {
    Client::builder(gateways, ClientSecurity::load(&pki.client).unwrap()).build()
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

/// A connection the gateway closed, as it closes one left idle, is not used again: the
/// next call opens another instead of failing.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_the_gateway_closed_is_replaced() {
    use raftor_transport::Exchange as _;
    use raftor_transport::gateway::Gateway;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            raftor_transport::gateway::admit(&mut stream, raftor::Uuid::from_bytes([1; 16]))
                .await
                .unwrap();
            // One call answered, then the connection closes.
            let frame = raftor_transport::read_frame(&mut stream)
                .await
                .unwrap()
                .unwrap();
            let (id, _) = Gateway::decode_call(&frame).unwrap();
            let answer = Gateway::encode_answer(id, b"ok".to_vec()).unwrap();
            raftor_transport::write_frame(&mut stream, &answer)
                .await
                .unwrap();
        }
    });

    let client = Client::builder(vec![address], ClientSecurity::Plain).build();
    let call = || {
        client.call(
            id::<Account>(5),
            Account::INTERFACE_ID,
            Account::VERSION,
            MethodId(1),
            Vec::new(),
        )
    };
    assert_eq!(call().await, Ok(b"ok".to_vec()));
    // Long enough for the client to see the connection end.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(call().await, Ok(b"ok".to_vec()));
}

/// Connections that never finish their TLS handshake hold at most
/// [`CLIENTS_SETTING_UP`](raftor::CLIENTS_SETTING_UP) tasks, and no client slot: one past
/// them is closed at once, not after its setup limit.
#[tokio::test(flavor = "multi_thread")]
async fn connections_stuck_in_setup_are_bounded() {
    use tokio::io::AsyncReadExt as _;

    let pki = pki();
    let (_nodes, served) = gateways(&pki).await;
    let (_, socket) = served[0].1.split_once('@').unwrap();
    let mut stuck = Vec::new();
    for _ in 0..raftor::CLIENTS_SETTING_UP {
        stuck.push(tokio::net::TcpStream::connect(socket).await.unwrap());
    }
    // Until the gateway has accepted them all.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut extra = tokio::net::TcpStream::connect(socket).await.unwrap();
    let read = tokio::time::timeout(Duration::from_secs(2), extra.read(&mut [0; 1])).await;
    assert!(
        matches!(read, Ok(Ok(0) | Err(_))),
        "closed at once, got {read:?}"
    );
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

/// A client hands out no reference to a local grain type, whose calls never leave their
/// node.
#[tokio::test]
#[should_panic(expected = "is local")]
async fn a_client_refuses_local_grains() {
    let client = Client::builder(Vec::new(), ClientSecurity::Plain).build();
    let _inbox: crate::one_way::InboxRef = client.get(1);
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
    .build();
    let account: AccountRef = impostor.get(5);
    assert_eq!(account.deposit(3).await, Err(CallError::Unavailable));

    let member = format!("{NAME}@{}", nodes[0].address);
    let intruder =
        Client::builder(vec![member], ClientSecurity::load(&pki.client).unwrap()).build();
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

    // As a multiaddr (issue #196).
    let multiaddr = format!("/ip4/{}/tcp/{}", gateway.ip(), gateway.port());
    let client = Client::builder(vec![multiaddr], ClientSecurity::Plain).build();
    let account: AccountRef = client.get("alice");
    assert_eq!(account.deposit(5).await, Ok(5));
    assert_eq!(account.balance().await, Ok(5));

    let members = Client::builder(
        vec![server.grain_address().to_owned()],
        ClientSecurity::Plain,
    )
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
