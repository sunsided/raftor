//! A grain for simulations that call grains across nodes.

use raftor::ExclusiveContext;

/// The persisted count of a [`Counter`].
#[derive(Default, raftor::Message)]
pub struct CounterState {
    /// The sum of every amount added.
    #[id(1)]
    count: u64,
}

/// A grain that adds up what it is given.
#[derive(Default)]
pub struct Counter;

#[raftor::grain(type_id = 1, state = CounterState)]
impl Counter {
    /// Add `amount` and return the new count.
    #[method(id = 1)]
    fn add(&mut self, ctx: &mut ExclusiveContext<'_, Self>, amount: u64) -> u64 {
        let state = ctx.state_mut();
        state.count = state.count.saturating_add(amount);
        state.count
    }
}
