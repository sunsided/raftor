//! Grain registration (ADR 0008): unregistered types and shared interface ids are refused.

use raftor::SharedContext;

use crate::account::Account;
use crate::account::AccountRef;
use crate::support::node;

/// A grain implementing interface `0x1001`, like the `Account` example.
#[derive(Default)]
pub struct Impostor;

#[raftor::grain(type_id = 60, interface = 0x1001)]
impl Impostor {
    /// Answer with a constant.
    #[method(id = 1)]
    fn ping(&self, _ctx: &SharedContext<'_, Self>) -> u8 {
        1
    }
}

/// Asking for a grain type the node does not host panics.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "grain type 1 is not registered")]
async fn unregistered_grain_type_panics() {
    let node = node().grain::<Impostor>().build();

    let _account: AccountRef = node.get(1);
}

/// Two grain types for one interface fail when the node is built.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "interface id 4097 is implemented by two grain types")]
async fn shared_interface_id_fails_at_build() {
    let builder = node().grain::<Account>().grain::<Impostor>();

    drop(builder.build());
}

/// Grain type `type_id` of interface `interface`, run by [`Account`]'s code.
fn account_kind(type_id: u32, interface: u32) -> raftor::GrainKind<Account> {
    let versions = raftor::Versions { min: 1, max: 1 };
    raftor::GrainKind::new(
        raftor::GrainTypeId(type_id),
        raftor::InterfaceId(interface),
        versions,
        Account::default,
    )
}

/// Deposit `amount` into account `key` of grain type `type_id` through an encoded call.
async fn deposit(
    node: &raftor::Node,
    type_id: u32,
    interface: u32,
    amount: u64,
) -> Result<u64, raftor::CallError<crate::account::AccountError>> {
    let grain = raftor::GrainId::new(raftor::GrainTypeId(type_id), "alice");
    let mut args = Vec::new();
    raftor::__private::wire::encode_arg(&amount, 0, &mut args);
    let call = node.call(
        grain,
        raftor::InterfaceId(interface),
        1,
        raftor::MethodId(1),
        args,
    );
    let reply = call.await.map_err(raftor::CallError::widen)?;
    raftor::__private::wire::decode_reply(&reply)
}

/// One Rust grain type hosts two grain types registered at run time, each with its own id,
/// interface and state, next to its own compiled-in registration.
#[tokio::test(start_paused = true)]
async fn one_rust_type_hosts_grain_types_registered_at_run_time() {
    let node = raftor::Node::builder()
        .grain::<Account>()
        .kind(account_kind(201, 0x2001))
        .kind(account_kind(202, 0x2002))
        .build();

    assert_eq!(deposit(&node, 201, 0x2001, 3).await, Ok(3));
    assert_eq!(deposit(&node, 201, 0x2001, 4).await, Ok(7));
    assert_eq!(deposit(&node, 202, 0x2002, 5).await, Ok(5));
    let typed: AccountRef = node.get("alice");
    assert_eq!(typed.deposit(1).await, Ok(1));

    let wrong = deposit(&node, 201, 0x2002, 1).await;
    assert_eq!(wrong, Err(raftor::CallError::VersionMismatch));
    assert_eq!(node.activation_count(), 3);
}

/// A grain type registered at run time may not take an id that another type has.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "grain type id 1 registered twice")]
async fn a_run_time_type_cannot_take_a_compiled_in_id() {
    let _node = raftor::Node::builder()
        .grain::<Account>()
        .kind(account_kind(1, 0x2001))
        .build();
}
