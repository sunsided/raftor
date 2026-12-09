//! An implementation without one of its interface's methods does not compile.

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
}

fn main() {}
