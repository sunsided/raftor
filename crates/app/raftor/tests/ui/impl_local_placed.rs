//! A grain behind a `local` interface cannot be placed off its owner: its calls are never
//! encoded, so they cannot reach another node.

#[raftor::interface(id = 90, grain = 90, local)]
trait Counter {
    #[method(id = 1)]
    fn sum(&self) -> u64;
}

#[derive(Default)]
struct CounterGrain;

#[raftor::grain(implements = Counter, prefer_local)]
impl CounterGrain {
    #[method]
    fn sum(&self, _ctx: &raftor::SharedContext<'_, Self>) -> u64 {
        0
    }
}

fn main() {}
