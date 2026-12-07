//! The fencing token grain code sends to systems outside the cluster (issue #161).

use std::sync::Arc;
use std::sync::Mutex;

use raftor::ControlView;
use raftor::ExclusiveContext;
use raftor::FencingToken;
use raftor::MemoryNetwork;
use raftor::MemoryStorage;
use raftor::Node;
use raftor::NodeId;
use raftor_domain::control::ControlState;

use crate::cluster::id;
use crate::cluster::state;
use crate::cluster::view;
use crate::support::node;

/// An outside store that keeps one value and refuses a write under a token lower than the
/// highest it has seen, as the token's documentation tells targets to do.
static LEDGER: Mutex<(u128, &str)> = Mutex::new((0, ""));

/// Write `value` to the [`LEDGER`] under `token`; whether the ledger took it.
fn write(token: FencingToken, value: &'static str) -> bool {
    let mut ledger = LEDGER.lock().expect("no test panics while holding it");
    if token.get() < ledger.0 {
        return false;
    }

    *ledger = (token.get(), value);
    true
}

/// A grain that writes to the [`LEDGER`] under its fencing token.
#[derive(Default)]
pub struct Writer;

#[raftor::grain(type_id = 101)]
impl Writer {
    /// Write `value` to the ledger; whether it took it.
    #[method(id = 1)]
    fn write(&mut self, ctx: &mut ExclusiveContext<'_, Self>, value: String) -> bool {
        let value: &'static str = value.leak();
        write(ctx.fencing_token(), value)
    }

    /// The token the grain writes under, in fixed-width hex, which compares as it does.
    #[method(id = 2)]
    fn token(&mut self, ctx: &mut ExclusiveContext<'_, Self>) -> String {
        format!("{:032x}", ctx.fencing_token().get())
    }
}

/// A node that believes its control state is `state`, alone on its network.
fn on(node_id: u64, state: ControlState) -> Node {
    let view: Arc<dyn ControlView> = view(state);
    node()
        .storage(Arc::new(MemoryStorage::new()))
        .cluster(NodeId(node_id), view, MemoryNetwork::new())
        .grain::<Writer>()
        .build()
}

/// The token grows across a Handoff, and a target that checks it refuses the write of the
/// deposed owner, which still believes it owns the grain.
#[tokio::test]
async fn a_target_refuses_the_deposed_owners_write() {
    let grain = id::<Writer>(1);
    let deposed = on(1, state(&[(grain.clone(), 1)]));
    let current = on(2, state(&[(grain.clone(), 1), (grain, 2)]));
    let (stale, fresh): (WriterRef, WriterRef) = (deposed.get(1), current.get(1));

    let old = stale.token().await.expect("the deposed owner answers");
    let new = fresh.token().await.expect("the new owner answers");
    assert!(old < new, "{old:?} then {new:?}");

    assert_eq!(fresh.write("new".into()).await, Ok(true));
    assert_eq!(stale.write("old".into()).await, Ok(false));
    assert_eq!(LEDGER.lock().expect("not poisoned").1, "new");
}
