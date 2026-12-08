//! One node of a cluster that serves the `Account` example grain over TCP (issue #99).
//!
//! Configured by environment variables ([`ServerConfig::from_vars`]); `RAFTOR_LOG` filters
//! the log on stderr, `info` by default. Once the node is a
//! member it prints `joined <id> at <membership address> grain <grain address>`, with the
//! ports its listeners got where the configuration asked for port 0. With `RAFTOR_DEPOSIT=<account>:<cents>` it then
//! deposits into that account, wherever its owner runs, and prints the result. On SIGTERM
//! or Ctrl-C it leaves the cluster, handing off its Shards, and exits.
//!
//! Exit codes: 0 after a clean leave, 1 when the node fails, 2 for a bad configuration.

#[path = "../../../../../examples/account/grain.rs"]
mod grain;

use std::process::ExitCode;

use grain::Account;
use grain::AccountRef;
use raftor::Server;
use raftor::ServerConfig;

#[tokio::main]
async fn main() -> ExitCode {
    let _telemetry = match raftor_telemetry::init() {
        Ok(telemetry) => telemetry,
        Err(error) => {
            eprintln!("telemetry: {error}");
            return ExitCode::from(2);
        }
    };

    let config = match ServerConfig::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("configuration: {error}");
            return ExitCode::from(2);
        }
    };

    match run(&config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("node failed: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Start the node, make the configured deposit, and leave on a stop signal.
async fn run(config: &ServerConfig) -> Result<(), Box<dyn std::error::Error>> {
    let server = Server::start(config, raftor::NodeBuilder::grain::<Account>).await?;
    let (address, grain) = (server.address(), server.grain_address());
    println!("joined {} at {address} grain {grain}", server.id().0);
    if let Some(admin) = server.admin_address() {
        println!("admin {admin}");
    }

    if let Ok(deposit) = std::env::var("RAFTOR_DEPOSIT") {
        let (key, cents) = deposit
            .split_once(':')
            .ok_or("RAFTOR_DEPOSIT is not <account>:<cents>")?;
        let account: AccountRef = server.node().get(key);
        println!(
            "deposit {key} {cents} -> {:?}",
            account.deposit(cents.parse()?).await
        );
    }

    stopped().await?;
    let left = server.stop().await?;
    println!("left {left}");

    Ok(())
}

/// Wait for SIGTERM or SIGINT.
#[cfg(unix)]
async fn stopped() -> std::io::Result<()> {
    use tokio::signal::unix::SignalKind;
    use tokio::signal::unix::signal;

    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = term.recv() => {}
        _ = interrupt.recv() => {}
    }

    Ok(())
}

/// Wait for Ctrl-C, where there is no SIGTERM.
#[cfg(not(unix))]
async fn stopped() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}
