//! A shared turn's context has no `state_mut` (ADR 0005, amended): only exclusive turns stage
//! state.

use raftor::SharedContext;

#[derive(Default, raftor::Message)]
pub struct CounterState {
    #[id(1)]
    count: u64,
}

#[derive(Default)]
pub struct Counter;

#[raftor::grain(type_id = 1, state = CounterState)]
impl Counter {
    #[method(id = 1)]
    async fn sneaky(&self, ctx: &SharedContext<'_, Self>) {
        ctx.state_mut().count += 1;
    }
}

fn main() {}
