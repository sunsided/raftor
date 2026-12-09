//! An implementation's `type_id` must be its interface's `grain`.

#[raftor::interface(id = 90, grain = 90)]
trait Counter {
    #[method(id = 1)]
    fn add(&self, n: u64) -> u64;
    #[method(id = 2)]
    fn sum(&self) -> u64;
}

#[derive(Default)]
struct CounterGrain;

#[raftor::grain(implements = Counter, type_id = 91)]
impl CounterGrain {
    #[method]
    fn add(&mut self, _ctx: &mut raftor::ExclusiveContext<'_, Self>, n: u64) -> u64 {
        n
    }

    #[method]
    fn sum(&self, _ctx: &raftor::SharedContext<'_, Self>) -> u64 {
        0
    }
}

fn main() {}
