//! Sessions: grains push messages that a client long-polls (issue #190).

use std::collections::HashMap;
use std::time::Duration;

use raftor::Client;
use raftor::Server;
use raftor::ServerConfig;
use raftor::session::Batch;
use raftor::session::SESSION_EXPIRY;
use raftor::session::SESSION_QUEUE;
use raftor::session::Session;
use raftor::session::SessionRef;
use raftor_codec::Bytes;
use raftor_transport::security::ClientSecurity;

/// A node with the default idle timeout, which outlasts a poll's wait.
fn node() -> raftor::NodeBuilder {
    crate::support::node().config(raftor::Config::default())
}

/// The message numbered `n`.
fn message(n: u64) -> Bytes {
    Bytes(n.to_be_bytes().to_vec())
}

/// A push wakes a waiting poll at once; a poll gets again what it did not acknowledge;
/// a full queue drops its oldest messages and says how many.
#[tokio::test(start_paused = true)]
async fn polls_wake_on_a_push_and_lose_nothing() {
    let node = node().grain::<Session>().build();
    let session: SessionRef = node.get("client");
    assert!(session.push(message(0)).await.is_err(), "never polled");
    let opened = session.poll(0).await.unwrap();
    assert!(
        opened.messages.is_empty(),
        "the opening poll returns at once"
    );

    let waiting = tokio::spawn({
        let session = session.clone();
        async move { session.poll(0).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let start = tokio::time::Instant::now();
    assert_eq!(session.push(message(1)).await, Ok(()));
    let batch = waiting.await.unwrap().unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "the push did not wake the poll"
    );
    assert_eq!(
        (batch.first, batch.messages.as_slice()),
        (1, &[message(1)][..])
    );

    let again = session.poll(0).await.unwrap();
    assert_eq!(again, batch, "a lost reply is sent again");
    let empty = session.poll(batch.last(0)).await.unwrap();
    assert!(empty.messages.is_empty(), "acknowledged messages are gone");

    let extra = 10;
    for n in 0..u64::try_from(SESSION_QUEUE).unwrap() + extra {
        assert_eq!(session.push(message(n)).await, Ok(()));
    }
    let full = session.poll(1).await.unwrap();
    assert_eq!(full.messages.len(), SESSION_QUEUE);
    assert_eq!((full.first, full.dropped), (2 + extra, extra));
    assert_eq!(full.messages[0], message(extra));
}

/// A session not polled within its expiry refuses pushes and keeps nothing.
#[tokio::test(start_paused = true)]
async fn an_abandoned_session_expires() {
    let node = node().grain::<Session>().build();
    let session: SessionRef = node.get("client");
    assert_eq!(
        session.poll(0).await.unwrap(),
        Batch {
            first: 1,
            ..Batch::default()
        }
    );
    assert_eq!(session.push(message(1)).await, Ok(()));

    tokio::time::sleep(SESSION_EXPIRY).await;
    assert!(
        session.push(message(2)).await.is_err(),
        "pushed to an abandoned session"
    );
    let batch = session.poll(0).await.unwrap();
    assert!(
        batch.messages.is_empty(),
        "an expired session kept {batch:?}"
    );
}

/// A client polls its session through a gateway, and receives what is pushed to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_receives_pushes_through_a_gateway() {
    let dir = tempfile::tempdir().unwrap();
    let vars = HashMap::from([
        ("RAFTOR_DATA_DIR", dir.path().display().to_string()),
        ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
        ("RAFTOR_SECURITY", "insecure_dev".to_owned()),
        ("RAFTOR_BOOTSTRAP_VOTERS", "1".to_owned()),
        ("RAFTOR_GATEWAY_LISTEN", "127.0.0.1:0".to_owned()),
    ]);
    let config = ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap();
    let server = Server::start(&config, raftor::NodeBuilder::grain::<Session>)
        .await
        .unwrap();
    let gateway = server
        .gateway_address()
        .expect("a gateway listens")
        .to_string();
    let client = Client::builder(vec![gateway], ClientSecurity::Plain)
        .grain::<Session>()
        .build();

    let session: SessionRef = client.get("alice");
    let opened = session.poll(0).await.unwrap();
    let waiting = tokio::spawn({
        let session = session.clone();
        async move { session.poll(opened.last(0)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let pusher: SessionRef = server.node().get("alice");
    assert_eq!(pusher.push(message(7)).await, Ok(()));
    let batch = waiting.await.unwrap().unwrap();
    assert_eq!(batch.messages, [message(7)]);

    server.stop().await.unwrap();
}

/// The reserved id the docs name is the one the grain registers.
#[test]
fn the_reserved_id_is_the_sessions() {
    use raftor::__private::Grain;

    assert_eq!(Session::TYPE_ID.0, raftor::session::SESSION_TYPE_ID);
}
