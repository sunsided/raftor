//! Every grain method needs an explicit, stable id (ADR 0008).

use raftor::SharedContext;

#[derive(Default)]
pub struct Counter;

#[raftor::grain(type_id = 1)]
impl Counter {
    #[method]
    fn get(&self, _ctx: &SharedContext<'_, Self>) -> u64 {
        0
    }
}

fn main() {}
