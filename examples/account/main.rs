//! Deposit into and withdraw from an `Account` grain on a single node.
//!
//! Run with `cargo run -p raftor-examples --bin account`.

mod grain;

use grain::Account;
use grain::AccountRef;
use raftor::Node;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let node = Node::builder().grain::<Account>().build();
    let alice: AccountRef = node.get("alice");

    println!("deposit 500  -> {:?}", alice.deposit(500).await);
    println!("withdraw 200 -> {:?}", alice.withdraw(200).await);
    println!("withdraw 900 -> {:?}", alice.withdraw(900).await);
    println!("balance      -> {:?}", alice.balance().await);
}
