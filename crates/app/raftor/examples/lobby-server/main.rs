//! A single-node cluster that hosts the `Lobbies` grain, backed by `lobbyism-server`, and
//! serves a gateway for `lobby-client`.
//!
//! Run with `cargo run -p raftor --example lobby-server`, then the client in another
//! terminal. The node is configured like `account-node` ([`ServerConfig::from_vars`]); the
//! environment overrides the defaults here: a development node without TLS
//! (`insecure_dev`), its gateway on `127.0.0.1:7878`, and a fresh data directory.
//! `RAFTOR_LOG` filters the log on stderr, `info` by default. Stops on Ctrl-C.
//!
//! Known limit: a lone node loses its Lease about 3 s after its last Raft write and fences
//! its grains, so calls then fail with `Unavailable` and the lobbies are gone. Start the
//! client within that window.

#[path = "../lobby/grain.rs"]
mod grain;

use std::error::Error;
use std::path::Path;

use grain::Lobbies;
use raftor::NodeBuilder;
use raftor::Server;
use raftor::ServerConfig;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _telemetry = raftor_telemetry::init().map_err(|error| error.to_string())?;
    let data = tempfile::tempdir()?;
    let config = ServerConfig::from_vars(|name| {
        std::env::var(name)
            .ok()
            .or_else(|| default(name, data.path()))
    })?;

    let server = Server::start(&config, NodeBuilder::grain::<Lobbies>).await?;
    let gateway = server
        .gateway_address()
        .ok_or("RAFTOR_GATEWAY_LISTEN names no gateway")?;
    println!("node {} serves lobbies at {gateway}", server.id().0);
    println!("try: cargo run -p raftor --example lobby-client -- {gateway}");

    tokio::signal::ctrl_c().await?;
    let handed_off = server.stop().await?;
    println!("stopped, Shards handed off: {handed_off}");

    Ok(())
}

/// The example's value of the variable `name`, if it sets one; `data` is the data directory.
fn default(name: &str, data: &Path) -> Option<String> {
    let value = match name {
        "RAFTOR_DATA_DIR" => return Some(data.display().to_string()),
        "RAFTOR_LISTEN" => "127.0.0.1:0",
        "RAFTOR_BOOTSTRAP_VOTERS" => "1",
        "RAFTOR_SECURITY" => "insecure_dev",
        "RAFTOR_GATEWAY_LISTEN" => "127.0.0.1:7878",
        _ => return None,
    };

    Some(value.to_owned())
}
