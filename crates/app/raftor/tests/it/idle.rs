//! Idle deactivation and timers under simulated time.

use std::time::Duration;

use raftor::ExclusiveContext;
use raftor::SharedContext;

use crate::account::Account;
use crate::account::AccountRef;
use crate::support::node;

/// An idle activation is deactivated after the idle timeout (10 s, swept every 2.5 s), and
/// its state survives in storage.
#[tokio::test(start_paused = true)]
async fn idle_activation_is_deactivated_and_reloaded() {
    let node = node().grain::<Account>().build();
    let account: AccountRef = node.get(1);
    account.deposit(42).await.unwrap();

    tokio::time::sleep(Duration::from_secs(9)).await;

    assert_eq!(node.activation_count(), 1);

    tokio::time::sleep(Duration::from_secs(4)).await;

    assert_eq!(node.activation_count(), 0);
    assert_eq!(account.balance().await, Ok(42));
    assert_eq!(node.activation_count(), 1);
}

/// The persisted state of a [`Ticker`].
#[derive(Default, raftor::Message)]
pub struct TickerState {
    /// Timer turns that ran.
    #[id(1)]
    ticks: u64,
}

/// A grain with a one-second timer.
#[derive(Default)]
pub struct Ticker {
    /// Whether a turn of this activation is running; checks that timer turns never overlap.
    busy: bool,
}

#[raftor::grain(type_id = 50, state = TickerState)]
impl Ticker {
    /// Register the timer.
    #[method(id = 1)]
    fn start(&mut self, ctx: &mut ExclusiveContext<'_, Self>) {
        ctx.register_timer("tick", Duration::from_secs(1));
    }

    /// Keep the activation busy until the call's deadline.
    #[method(id = 3)]
    async fn stall(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {
        std::future::pending::<()>().await;
    }

    /// How many ticks ran.
    #[method(id = 2)]
    fn ticks(&self, ctx: &SharedContext<'_, Self>) -> u64 {
        ctx.state().ticks
    }

    /// Count a tick; holds `&mut self`, so it runs as an exclusive turn.
    #[timer]
    async fn on_timer(&mut self, ctx: &mut ExclusiveContext<'_, Self>, name: &'static str) {
        assert_eq!(name, "tick", "the only timer is `tick`");
        assert!(!self.busy, "timer turns overlap");
        self.busy = true;
        let state = ctx.state_mut();
        state.ticks = state.ticks.saturating_add(1);
        tokio::task::yield_now().await;
        self.busy = false;
    }
}

/// Timers fire as exclusive turns that commit state, and they do not keep the activation
/// alive: once idle, it is deactivated and the timer stops.
#[tokio::test(start_paused = true)]
async fn timers_run_as_exclusive_turns_without_keeping_alive() {
    let node = node().grain::<Ticker>().build();
    let ticker: TickerRef = node.get(1);
    ticker.start().await.unwrap();

    tokio::time::sleep(Duration::from_millis(3_500)).await;

    assert_eq!(ticker.ticks().await, Ok(3));

    tokio::time::sleep(Duration::from_secs(13)).await;

    assert_eq!(node.activation_count(), 0, "timers kept the grain alive");

    let ticks = ticker.ticks().await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;

    assert_eq!(
        ticker.ticks().await,
        Ok(ticks),
        "timer survived deactivation"
    );
}

/// A timer whose grain is busy for many periods queues one tick, not one per period: once
/// the grain is free, it does not run the missed ticks back to back (issue #189).
#[tokio::test(start_paused = true)]
async fn a_busy_grain_queues_one_tick() {
    let node = node().grain::<Ticker>().build();
    let ticker: TickerRef = node.get(1);
    ticker.start().await.unwrap();

    assert_eq!(ticker.stall().await, Err(raftor::CallError::Timeout));

    // The stall spans the default call timeout of many periods; without the fix, every
    // missed tick runs here (29 of them).
    assert_eq!(ticker.ticks().await, Ok(1), "only the queued tick runs");
}

/// A grain without methods: only a timer and an activation hook.
#[derive(Default)]
pub struct Silent;

#[raftor::grain(type_id = 51)]
impl Silent {
    /// Nothing to set up.
    #[activate]
    fn on_activate(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> Result<(), String> {
        Ok(())
    }
}

/// A grain type with no methods still compiles and registers.
#[test]
fn grain_without_methods_compiles() {
    use raftor::__private::Grain;

    assert_eq!(Silent::TYPE_ID, raftor::GrainTypeId(51));
}
