//! A shared turn holds `&self`, so it cannot change the grain's fields either.

use raftor::SharedContext;

#[derive(Default)]
pub struct Counter {
    count: u64,
}

#[raftor::grain(type_id = 1)]
impl Counter {
    #[method(id = 1)]
    async fn sneaky(&self, _ctx: &SharedContext<'_, Self>) {
        self.count += 1;
    }
}

fn main() {}
