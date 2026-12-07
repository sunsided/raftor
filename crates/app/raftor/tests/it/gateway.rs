//! Gateways (issue #125): a client that is not a member calls grains through a gateway,
//! moves to another when its gateway stops, and cannot pass as a member, nor a member as a
//! client. A `cfg(test)` module, so helpers may unwrap.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use raftor::CallError;
use raftor::Client;
use raftor::ControlView;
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
    let nodes = cluster_with(&view, &security, |builder, _| builder.grain::<Account>()).await;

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
    server.stop().await.unwrap();
}
