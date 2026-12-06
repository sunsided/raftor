//! A panicking turn poisons the activation; the next call reloads it (ADR 0006).

use raftor::CallError;
use raftor::ExclusiveContext;
use raftor::SharedContext;

use crate::support::node;

/// The persisted part of a [`Fragile`] grain.
#[derive(Default, raftor::Message)]
pub struct FragileState {
    /// Committed counter.
    #[id(1)]
    count: u64,
}

/// A grain that can be made to panic mid-turn.
#[derive(Default)]
pub struct Fragile {
    /// In-memory only; reset whenever the activation is reloaded.
    loads_seen: u64,
}

#[raftor::grain(type_id = 30, state = FragileState, local)]
impl Fragile {
    /// Count once in memory and once in state; return both.
    #[method(id = 1)]
    fn bump(&mut self, ctx: &mut ExclusiveContext<'_, Self>) -> (u64, u64) {
        self.loads_seen = self.loads_seen.saturating_add(1);
        let state = ctx.state_mut();
        state.count = state.count.saturating_add(1);
        (self.loads_seen, ctx.state().count)
    }

    /// Stage a change, then panic before the turn can commit it.
    #[method(id = 2)]
    #[expect(clippy::panic, reason = "the panic is the fault under test")]
    fn explode(&mut self, ctx: &mut ExclusiveContext<'_, Self>) {
        ctx.state_mut().count = 1_000;
        panic!("grain bug");
    }

    /// Count once in memory, then refuse with the method's own error.
    #[method(id = 4)]
    fn refuse(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> Result<(), String> {
        self.loads_seen = self.loads_seen.saturating_add(1);
        Err("refused".into())
    }

    /// Panic in a shared turn.
    #[method(id = 3)]
    #[expect(clippy::panic, reason = "the panic is the fault under test")]
    fn explode_shared(&self, _ctx: &SharedContext<'_, Self>) {
        panic!("grain bug in a shared turn");
    }
}

/// A panic replies `Poisoned`, discards staged state and in-memory fields, and the grain
/// works again on the next call, reloaded from its committed state.
#[tokio::test(start_paused = true)]
async fn panic_poisons_and_reloads() {
    let node = node().grain::<Fragile>().build();
    let grain: FragileRef = node.get(1);
    assert_eq!(grain.bump().await, Ok((1, 1)));
    assert_eq!(grain.bump().await, Ok((2, 2)));

    assert_eq!(grain.explode().await, Err(CallError::Poisoned));

    assert_eq!(
        grain.bump().await,
        Ok((1, 3)),
        "fresh activation, committed state kept"
    );
}

/// A panic in a shared turn poisons too.
#[tokio::test(start_paused = true)]
async fn shared_panic_poisons() {
    let node = node().grain::<Fragile>().build();
    let grain: FragileRef = node.get(1);
    grain.bump().await.unwrap();

    assert_eq!(grain.explode_shared().await, Err(CallError::Poisoned));
    assert_eq!(grain.bump().await, Ok((1, 2)));
}

/// A method returning `Err` is an ordinary reply: the activation, with its in-memory fields,
/// survives.
#[tokio::test(start_paused = true)]
async fn method_error_does_not_poison() {
    let node = node().grain::<Fragile>().build();
    let grain: FragileRef = node.get(1);
    assert_eq!(grain.bump().await, Ok((1, 1)));

    assert_eq!(
        grain.refuse().await,
        Err(CallError::Application("refused".to_owned()))
    );

    assert_eq!(
        grain.bump().await,
        Ok((3, 2)),
        "activation survived with its in-memory fields"
    );
}
