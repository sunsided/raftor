//! The `Account` example grain inside a turmoil simulation, on simulated time.

#[path = "../../../../examples/account/grain.rs"]
mod account;

use std::sync::Arc;
use std::time::Duration;

use raftor::Config;
use raftor::Node;
use raftor::SimRuntime;

use crate::account::Account;
use crate::account::AccountRef;

/// Deposits and withdrawals across many accounts on one simulated host; after a simulated
/// minute of quiet every activation is deactivated, and the balances come back from storage.
#[test]
fn account_grain_runs_under_turmoil() {
    for seed in [1, 7, 42] {
        let mut sim = turmoil::Builder::new()
            .rng_seed(seed)
            .simulation_duration(Duration::from_secs(300))
            .build();
        sim.client("node", async move {
            let node = Node::builder()
                .runtime(Arc::new(SimRuntime::new(seed)))
                .config(Config {
                    idle_timeout: Duration::from_secs(30),
                    ..Config::default()
                })
                .grain::<Account>()
                .build();

            run_accounts(&node).await;

            Ok(())
        });

        sim.run().expect("simulation");
    }
}

/// Exercise ten accounts, wait for them to go idle, then read the balances back.
async fn run_accounts(node: &Node) {
    let accounts: Vec<AccountRef> = (0..10).map(|key| node.get(key)).collect();
    for (i, account) in (0_u64..).zip(&accounts) {
        account
            .deposit(i.saturating_add(100))
            .await
            .expect("the deposit succeeds");
        account.withdraw(i).await.expect("the balance covers it");
    }

    assert_eq!(node.activation_count(), 10, "one activation per account");

    tokio::time::sleep(Duration::from_secs(60)).await;

    assert_eq!(node.activation_count(), 0, "idle accounts deactivated");
    for account in &accounts {
        assert_eq!(
            account.balance().await,
            Ok(100),
            "balance reloaded from storage"
        );
    }
}
