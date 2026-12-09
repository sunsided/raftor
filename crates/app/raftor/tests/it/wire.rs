//! Calls encoded as bytes, as another node sends them: arguments and every kind of reply
//! survive the round trip, and bad calls fail with the right error.

use raftor::__private::Grain;
use raftor::__private::wire::decode_reply;
use raftor::CallError;
use raftor::GrainId;
use raftor::GrainKey;
use raftor::InterfaceId;
use raftor::MethodId;
use raftor::Node;
use raftor::Reference as _;
use raftor::RemoteCall;
use raftor_domain::CallChain;
use tokio::sync::oneshot;

use crate::account::Account;
use crate::account::AccountError;
use crate::account::AccountRef;
use crate::account::AccountRequest;
use crate::support::node;

/// Account `key`'s grain id.
fn account(key: u64) -> GrainId {
    GrainId::new(Account::TYPE_ID, GrainKey::from_u64(key))
}

/// A call from another node, made outside any grain, with no deadline of its own.
fn remote_call(grain: GrainId, method: MethodId, args: Vec<u8>) -> RemoteCall {
    RemoteCall {
        grain,
        interface: Account::INTERFACE_ID,
        version: Account::VERSION,
        method,
        args,
        chain: CallChain::root(),
        timeout: None,
    }
}

/// Run `request` on `node` as another node would: encode it, run the bytes, decode the reply.
async fn remote<T: Send + 'static>(
    node: &Node,
    id: GrainId,
    request: AccountRequest,
    reply: oneshot::Receiver<Result<T, CallError<AccountError>>>,
) -> Result<T, CallError<AccountError>> {
    let call = AccountRef::encode_call(request).expect("Account is not local");
    let bytes = node
        .call_encoded(remote_call(id, call.method, call.args))
        .await;
    (call.complete)(&bytes);

    reply.await.expect("the reply was delivered")
}

/// Results and the method's own errors round-trip, and the call runs on the real grain.
#[tokio::test(start_paused = true)]
async fn results_and_errors_round_trip() {
    let node = node().grain::<Account>().build();

    let (tx, rx) = oneshot::channel();
    let deposit = AccountRequest::Deposit(7, tx);
    assert_eq!(remote(&node, account(1), deposit, rx).await, Ok(7));

    let (tx, rx) = oneshot::channel();
    let withdraw = AccountRequest::Withdraw(9, tx);
    assert_eq!(
        remote(&node, account(1), withdraw, rx).await,
        Err(CallError::Application(AccountError::InsufficientFunds {
            balance: 7
        }))
    );

    let balance: crate::account::AccountRef = node.get(1);
    assert_eq!(balance.balance().await, Ok(7));
}

/// A zero argument is sent, not mistaken for a missing one.
#[tokio::test(start_paused = true)]
async fn zero_argument_is_sent() {
    let node = node().grain::<Account>().build();

    let (tx, rx) = oneshot::channel();
    let deposit = AccountRequest::Deposit(0, tx);

    assert_eq!(remote(&node, account(2), deposit, rx).await, Ok(0));
}

/// A reply for a caller that stopped waiting is dropped quietly.
#[tokio::test(start_paused = true)]
async fn reply_after_caller_left_is_dropped() {
    let node = node().grain::<Account>().build();

    let (tx, rx) = oneshot::channel::<Result<u64, CallError<AccountError>>>();
    let call =
        AccountRef::encode_call(AccountRequest::Deposit(1, tx)).expect("Account is not local");
    drop(rx);
    let bytes = node
        .call_encoded(remote_call(account(4), call.method, call.args))
        .await;

    (call.complete)(&bytes);
}

/// A call refused as a deadlock does not activate the grain it was refused for.
#[tokio::test(start_paused = true)]
async fn a_refused_cycle_leaves_no_activation() {
    let node = node().grain::<Account>().build();
    let (tx, _rx) = oneshot::channel::<Result<u64, CallError<AccountError>>>();
    let call =
        AccountRef::encode_call(AccountRequest::Deposit(1, tx)).expect("Account is not local");
    let cycle = RemoteCall {
        chain: CallChain::from_iter([account(6)]),
        ..remote_call(account(6), call.method, call.args)
    };

    let reply = node.call_encoded(cycle).await;

    assert_eq!(
        decode_reply::<u64, AccountError>(&reply),
        Err(CallError::Deadlock)
    );
    assert_eq!(node.activation_count(), 0, "an empty activation was left");
}

/// An unknown method is a version mismatch, missing arguments a transport error, and an
/// unregistered grain type unavailable.
#[tokio::test(start_paused = true)]
async fn bad_calls_fail() {
    let node = node().grain::<Account>().build();
    let decode = |bytes: Vec<u8>| decode_reply::<u64, AccountError>(&bytes);

    let unknown = node
        .call_encoded(remote_call(account(3), MethodId(99), Vec::new()))
        .await;
    assert_eq!(decode(unknown), Err(CallError::VersionMismatch));

    let missing = node
        .call_encoded(remote_call(account(3), MethodId(1), Vec::new()))
        .await;
    assert!(matches!(decode(missing), Err(CallError::Transport(_))));

    let other = GrainId::new(raftor::GrainTypeId(999), GrainKey::from_u64(3));
    let unregistered = node
        .call_encoded(remote_call(other, MethodId(1), Vec::new()))
        .await;
    assert_eq!(decode(unregistered), Err(CallError::Unavailable));
}

/// A call for another interface version, or another interface, gets `VersionMismatch`
/// and does not run (E6 AC-9).
#[tokio::test(start_paused = true)]
async fn another_interface_version_is_refused() {
    let node = node().grain::<Account>().build();
    let decode = |bytes: Vec<u8>| decode_reply::<u64, AccountError>(&bytes);
    let deposit = |grain| {
        let (tx, _rx) = oneshot::channel::<Result<u64, CallError<AccountError>>>();
        let call =
            AccountRef::encode_call(AccountRequest::Deposit(7, tx)).expect("Account is not local");
        remote_call(grain, call.method, call.args)
    };

    let newer = RemoteCall {
        version: Account::VERSION + 1,
        ..deposit(account(5))
    };
    assert_eq!(
        decode(node.call_encoded(newer).await),
        Err(CallError::VersionMismatch)
    );

    let other = RemoteCall {
        interface: InterfaceId(Account::INTERFACE_ID.0 + 1),
        ..deposit(account(5))
    };
    assert_eq!(
        decode(node.call_encoded(other).await),
        Err(CallError::VersionMismatch)
    );

    let served = node.call_encoded(deposit(account(5))).await;
    assert_eq!(decode(served), Ok(7), "the refused calls did not run");
}
