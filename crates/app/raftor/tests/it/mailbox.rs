//! An activation's mailbox and timers: the mailbox is bounded, and a timer survives being
//! registered again and a called-off release.

use std::sync::Arc;
use std::time::Duration;

use raftor::CallError;
use raftor::Config;
use raftor::ExclusiveContext;
use raftor::MemoryStorage;
use raftor::SharedContext;

/// A grain with the timer `tick`, counting its ticks in memory.
#[derive(Default)]
pub struct Clock {
    /// Timer turns that ran.
    ticks: u64,
}

#[raftor::grain(type_id = 52, local)]
impl Clock {
    /// Register `tick` with a period of `millis`.
    #[method(id = 1)]
    fn start(&mut self, ctx: &mut ExclusiveContext<'_, Self>, millis: u64) {
        ctx.register_timer("tick", Duration::from_millis(millis));
    }

    /// Unregister `tick` and register it again with a period of `millis`.
    #[method(id = 2)]
    fn retime(&mut self, ctx: &mut ExclusiveContext<'_, Self>, millis: u64) {
        ctx.unregister_timer("tick");
        ctx.register_timer("tick", Duration::from_millis(millis));
    }

    /// Hold the activation for `millis`.
    #[method(id = 3)]
    async fn stall(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, millis: u64) {
        tokio::time::sleep(Duration::from_millis(millis)).await;
    }

    /// How many ticks ran.
    #[method(id = 4)]
    fn ticks(&self, _ctx: &SharedContext<'_, Self>) -> u64 {
        self.ticks
    }

    /// Count a tick.
    #[timer]
    fn on_timer(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, _name: &'static str) {
        self.ticks = self.ticks.saturating_add(1);
    }
}

/// A host whose only grain type is [`Clock`], with `config`.
fn host(config: Config) -> Arc<raftor::Host> {
    let runtime = Arc::new(raftor::SimRuntime::new(1));
    raftor_activation::HostBuilder::new(runtime, Arc::new(MemoryStorage::new()))
        .config(config)
        .grain::<Clock>()
        .build()
}

/// A timer unregistered and registered again with a new period ticks only at the new
/// period: the loop of the old registration ends, even when it wakes after the new one.
#[tokio::test(start_paused = true)]
async fn a_re_registered_timer_ticks_at_the_new_period_only() {
    let host = host(Config::default());
    let clock: ClockRef = host.get(1);
    clock.start(1_000).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    clock.retime(10_000).await.unwrap();
    tokio::time::sleep(Duration::from_secs(25)).await;

    assert_eq!(
        clock.ticks().await,
        Ok(2),
        "ticks at 10.5 s and 20.5 s only"
    );
}

/// A timer skips its ticks while its activation is being released, and ticks again once
/// the release is called off.
#[tokio::test(start_paused = true)]
async fn timers_survive_a_called_off_release() {
    let host = host(Config::default());
    let clock: ClockRef = host.get(1);
    clock.start(1_000).await.unwrap();
    tokio::spawn(clock.stall(2_500));
    tokio::time::sleep(Duration::from_millis(10)).await;

    let id = clock.id().clone();
    let released = host.release(&id, 5);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    host.keep(&id, 6);

    assert_eq!(released.await, Vec::<u8>::new(), "called off");
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(clock.ticks().await.unwrap() > 0, "the timer stopped");
}

/// A full mailbox refuses new calls with `Unavailable` instead of growing; the calls it
/// holds still run.
#[tokio::test(start_paused = true)]
async fn a_full_mailbox_refuses_calls() {
    let host = host(Config {
        mailbox_capacity: 2,
        ..Config::default()
    });
    let clock: ClockRef = host.get(1);
    tokio::spawn(clock.stall(1_000));
    tokio::time::sleep(Duration::from_millis(10)).await;

    let first = clock.ticks();
    let second = clock.ticks();
    let third = clock.ticks();

    assert_eq!(third.await, Err(CallError::Unavailable));
    assert_eq!(first.await, Ok(0));
    assert_eq!(second.await, Ok(0));
}
