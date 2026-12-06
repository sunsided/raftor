//! A one-way method returns nothing: nobody waits for its result (ADR 0004, amended).

use raftor::ExclusiveContext;

#[derive(Default)]
pub struct Counter;

#[raftor::grain(type_id = 1)]
impl Counter {
    #[method(id = 1, one_way)]
    fn bump(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        1
    }
}

fn main() {}
