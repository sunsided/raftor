//! A single-node cluster that hosts the `Repo` and `Compare` grains of `repos-api`, backed
//! by GitHub and a SQLite cache, and serves a gateway for `repos-client`.
//!
//! Run with `cargo run -p raftor-examples --bin repos-server`, then the client in another
//! terminal. `GITHUB_TOKEN`, if set, raises GitHub's rate limit. `REPOS_DB` names the cache
//! file, `raftor-repos.sqlite3` in the temporary directory by default; rows older than an
//! hour are fetched again. The node reads the `RAFTOR_*` variables as `lobby-server` does,
//! with its gateway on `127.0.0.1:7879`. Stops on Ctrl-C.

#[path = "../repos/github.rs"]
mod github;
#[path = "../repos/grain.rs"]
mod grain;
#[path = "../repos/store.rs"]
mod store;

use std::error::Error;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use github::GitHub;
use grain::CACHE;
use grain::Cache;
use grain::CompareGrain;
use grain::RepoGrain;
use raftor::Server;
use raftor::ServerConfig;

/// How old a cached row may get before a grain fetches it again.
const TTL: Duration = Duration::from_hours(1);

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _telemetry = raftor_telemetry::init().map_err(|error| error.to_string())?;
    let db = std::env::var_os("REPOS_DB").map_or_else(
        || std::env::temp_dir().join("raftor-repos.sqlite3"),
        PathBuf::from,
    );
    let cache = Cache::new(store::open(&db)?, Box::new(GitHub::from_env()?), TTL);
    CACHE
        .set(cache)
        .map_err(|_| "the cache is already installed")?;

    let data = tempfile::tempdir()?;
    let config = ServerConfig::from_vars(|name| {
        std::env::var(name)
            .ok()
            .or_else(|| default(name, data.path()))
    })?;
    let server = Server::start(&config, |node| {
        node.grain::<RepoGrain>().grain::<CompareGrain>()
    })
    .await?;
    let gateway = server
        .gateway_address()
        .ok_or("RAFTOR_GATEWAY_LISTEN names no gateway")?;
    println!(
        "node {} serves repos at {gateway}, cache {}",
        server.id().0,
        db.display()
    );
    println!("try: cargo run -p repos-client -- {gateway}");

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
        "RAFTOR_GATEWAY_LISTEN" => "127.0.0.1:7879",
        _ => return None,
    };

    Some(value.to_owned())
}
