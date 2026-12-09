//! An implementation method the interface does not declare does not compile.

#[raftor::interface(id = 90, grain = 90)]
trait Counter {
    #[method(id = 1)]
    fn add(&self, n: u64) -> u64;
    #[method(id = 2)]
    fn sum(&self) -> u64;
}

#[derive(Default)]
struct CounterGrain;

#[raftor::grain(implements = Counter)]
impl CounterGrain {
    #[method]
    fn add(&mut self, _ctx: &mut raftor::ExclusiveContext<'_, Self>, n: u64) -> u64 {
        n
    }

    #[method]
    fn sum(&self, _ctx: &raftor::SharedContext<'_, Self>) -> u64 {
        0
    }

    #[method]
    fn reset(&mut self, _ctx: &mut raftor::ExclusiveContext<'_, Self>) {}
}

fn main() {}
