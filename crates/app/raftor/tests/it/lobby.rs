//! The lobby example: the `Lobbies` grain behind a server's gateway, played by the client's
//! script. A `cfg(test)` module, so helpers may unwrap.

#[path = "../../examples/lobby/grain.rs"]
mod grain;
#[path = "../../examples/lobby/script.rs"]
mod script;

use std::collections::HashMap;

use lobbyism_server::proto::Ticket;
use raftor::Client;
use raftor::Server;
use raftor::ServerConfig;
use raftor::security::ClientSecurity;

use grain::Lobbies;
use grain::LobbiesRef;

/// Two players meet in a lobby through a gateway, and both get the same match, each with
/// its own handle and the same matchbox room.
#[tokio::test(flavor = "multi_thread")]
async fn two_players_start_a_match_through_a_gateway() {
    let dir = tempfile::tempdir().unwrap();
    let vars = HashMap::from([
        ("RAFTOR_DATA_DIR", dir.path().display().to_string()),
        ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
        ("RAFTOR_SECURITY", "insecure_dev".to_owned()),
        ("RAFTOR_BOOTSTRAP_VOTERS", "1".to_owned()),
        ("RAFTOR_GATEWAY_LISTEN", "127.0.0.1:0".to_owned()),
    ]);
    let config = ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap();
    let server = Server::start(&config, raftor::NodeBuilder::grain::<Lobbies>)
        .await
        .unwrap();
    let gateway = server.gateway_address().expect("a gateway listens");
    let client = Client::builder(vec![gateway.to_string()], ClientSecurity::Plain)
        .grain::<Lobbies>()
        .build();
    let lobbies: LobbiesRef = client.get(script::KEY);

    let (alice, bob) = script::play(&lobbies).await.unwrap();

    assert_eq!(alice.id, bob.id, "the players are in different matches");
    assert_eq!(
        alice.players, bob.players,
        "the players disagree on who plays"
    );
    assert_eq!((alice.handle, bob.handle), (0, 1), "the host is not first");
    server.stop().await.unwrap();

    let rooms = match (alice.ticket, bob.ticket) {
        (Ticket::Matchbox { room_url: a }, Ticket::Matchbox { room_url: b }) => Some((a, b)),
        _ => None,
    };
    let (a, b) = rooms.expect("matchbox tickets");
    assert_eq!(a, b, "the players are in different rooms");
}
