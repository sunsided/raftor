//! Two players meet in a lobby on `lobby-server`, ready up and start a match, through the
//! server's gateway.
//!
//! Run with `cargo run -p raftor-examples --bin lobby-client -- [gateway]` while the server
//! runs; the gateway defaults to `127.0.0.1:7878`. Prints every message each player sends
//! and receives, then the tickets of the match.

#[path = "../lobby/grain.rs"]
mod grain;
#[path = "../lobby/script.rs"]
mod script;

use std::error::Error;

use grain::Lobbies;
use grain::LobbiesRef;
use raftor::Client;
use raftor::security::ClientSecurity;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let gateway = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7878".to_owned());
    // The server runs `insecure_dev`; under `tls`, load the client's certificate instead.
    let client = Client::builder(vec![gateway], ClientSecurity::Plain)
        .grain::<Lobbies>()
        .build();
    let lobbies: LobbiesRef = client.get(script::KEY);

    let (alice, bob) = script::play(&lobbies).await?;
    println!(
        "match {}: alice is player {}, ticket {:?}",
        alice.id, alice.handle, alice.ticket
    );
    println!(
        "match {}: bob is player {}, ticket {:?}",
        bob.id, bob.handle, bob.ticket
    );

    Ok(())
}
