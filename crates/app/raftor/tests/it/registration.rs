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
