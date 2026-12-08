//! Grains behind an `#[interface]` trait (issue #211): callers hold the interface's
//! reference, the implementation takes ids from the interface, and grains call each other
//! through it as through a self-declared grain.

use raftor::__private::Grain as _;
use raftor::__private::Reference;
use raftor::ExclusiveContext;
use raftor::SharedContext;

use crate::support::node;

/// What a caller of a counter knows: no implementation.
mod api {
    /// A counter that callers add to, read, and leave notes with.
    #[raftor::interface(id = 0x8001, version = 2, grain = 80)]
    pub trait Counter {
        /// Add `amount` and return the sum, or refuse an amount of 0.
        #[method(id = 1)]
        fn add(&self, amount: u64) -> Result<u64, String>;

        /// The sum.
        #[method(id = 2)]
        fn sum(&self) -> u64;

        /// Keep `text`; callers do not wait.
        #[method(id = 3, one_way)]
        fn note(&self, text: String);

        /// The last note kept; empty without one.
        #[method(id = 4)]
        fn last_note(&self) -> String;
    }
}

/// The counter's implementation.
#[derive(Default)]
pub struct CounterGrain {
    /// The sum so far.
    sum: u64,
    /// The last note kept.
    last_note: String,
}

#[raftor::grain(implements = api::Counter, min_version = 1)]
impl CounterGrain {
    /// [`api::CounterRef::add`]; the argument names are the implementation's own.
    #[method]
    fn add(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, n: u64) -> Result<u64, String> {
        if n == 0 {
            return Err("nothing to add".to_owned());
        }
        self.sum = self.sum.saturating_add(n);
        Ok(self.sum)
    }

    /// [`api::CounterRef::sum`], as a shared turn.
    #[method]
    fn sum(&self, _ctx: &SharedContext<'_, Self>) -> u64 {
        self.sum
    }

    /// [`api::CounterRef::note`].
    #[method]
    fn note(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, text: String) {
        self.last_note = text;
    }

    /// [`api::CounterRef::last_note`].
    #[method]
    fn last_note(&self, _ctx: &SharedContext<'_, Self>) -> String {
        self.last_note.clone()
    }
}

/// Adds to counter 1 from inside a turn.
#[derive(Default)]
pub struct Adder;

#[raftor::grain(type_id = 81)]
impl Adder {
    /// Add `amount` to counter 1 and return the counter's sum.
    #[method(id = 1)]
    async fn add(&mut self, ctx: &mut ExclusiveContext<'_, Self>, amount: u64) -> u64 {
        let counter: api::CounterRef = ctx.get(1);
        counter
            .add(amount)
            .await
            .expect("a counter takes any amount but 0")
    }
}

/// The implementation states the interface's ids and its own `min_version`.
#[test]
fn an_implementation_takes_its_ids_from_the_interface() {
    assert_eq!(CounterGrain::TYPE_ID, api::CounterRef::GRAIN_TYPE);
    assert_eq!(CounterGrain::TYPE_ID.0, 80);
    assert_eq!(CounterGrain::INTERFACE_ID.0, 0x8001);
    assert_eq!((CounterGrain::VERSION, CounterGrain::MIN_VERSION), (2, 1));
}

/// A node calls the counter through the interface's reference: exclusive and shared turns,
/// the method's own error, and a one-way note.
#[tokio::test(start_paused = true)]
async fn a_node_calls_an_implementation_through_its_interface() {
    let node = node().grain::<CounterGrain>().build();
    let counter: api::CounterRef = node.get(1);

    assert_eq!(counter.add(3).await, Ok(3));
    assert_eq!(
        counter.add(0).await,
        Err(raftor::CallError::Application("nothing to add".to_owned()))
    );
    counter.note("hello".to_owned()).unwrap();
    assert_eq!(counter.sum().await, Ok(3));
    assert_eq!(counter.last_note().await, Ok("hello".to_owned()));
}

/// A grain calls the counter through the interface's reference, as callers outside do.
#[tokio::test(start_paused = true)]
async fn a_grain_calls_an_implementation_through_its_interface() {
    let node = node().grain::<CounterGrain>().grain::<Adder>().build();
    let adder: AdderRef = node.get(7);

    assert_eq!(adder.add(2).await, Ok(2));
    assert_eq!(adder.add(5).await, Ok(7));
}
