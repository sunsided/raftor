//! The `Account` example grain: exclusive and shared turns, errors, persisted state.

use raftor::CallError;

use crate::account::Account;
use crate::account::AccountError;
use crate::account::AccountRef;
use crate::support::node;

/// Deposits and withdrawals are exclusive turns, balance reads are shared turns, and a
/// refused withdrawal arrives as the method's own error.
#[tokio::test(start_paused = true)]
async fn account_turns_and_errors() {
    let node = node().grain::<Account>().build();
    let alice: AccountRef = node.get("alice");

    assert_eq!(alice.deposit(500).await, Ok(500));
    assert_eq!(alice.withdraw(200).await, Ok(300));
    assert_eq!(
        alice.withdraw(900).await,
        Err(CallError::Application(AccountError::InsufficientFunds {
            balance: 300
        }))
    );
    assert_eq!(alice.balance().await, Ok(300));
}

/// Grains with different keys are independent.
#[tokio::test(start_paused = true)]
async fn keys_address_distinct_grains() {
    let node = node().grain::<Account>().build();
    let (a, b): (AccountRef, AccountRef) = (node.get(1), node.get(2));

    a.deposit(10).await.unwrap();

    assert_eq!(b.balance().await, Ok(0));
    assert_eq!(node.activation_count(), 2);
}
