//! Two methods of one grain cannot share an id (ADR 0008).

use raftor::SharedContext;

#[derive(Default)]
pub struct Counter;

#[raftor::grain(type_id = 1)]
impl Counter {
    #[method(id = 1)]
    fn get(&self, _ctx: &SharedContext<'_, Self>) -> u64 {
        0
    }

    #[method(id = 1)]
    fn peek(&self, _ctx: &SharedContext<'_, Self>) -> u64 {
        0
    }
}

fn main() {}
