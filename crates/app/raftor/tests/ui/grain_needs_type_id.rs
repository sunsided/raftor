//! Every grain type needs an explicit, stable type id (ADR 0008).

use raftor::SharedContext;

#[derive(Default)]
pub struct Counter;

#[raftor::grain(interface = 7)]
impl Counter {
    #[method(id = 1)]
    fn get(&self, _ctx: &SharedContext<'_, Self>) -> u64 {
        0
    }
}

fn main() {}
