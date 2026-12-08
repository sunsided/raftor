//! An implementation takes its interface's version; it states only `min_version`.

#[raftor::interface(id = 90, grain = 90)]
trait Counter {
    #[method(id = 1)]
    fn sum(&self) -> u64;
}

#[derive(Default)]
struct CounterGrain;

#[raftor::grain(implements = Counter, version = 2)]
impl CounterGrain {
    #[method]
    fn sum(&self, _ctx: &raftor::SharedContext<'_, Self>) -> u64 {
        0
    }
}

fn main() {}
