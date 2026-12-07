//! The reminder loop: fire the reminders of the grains this node serves when they are due.
//!
//! Sleeping [`Config::reminder_poll`](crate::Config::reminder_poll) between polls, the loop scans the
//! reminder store, fires each due reminder of a grain served here as an exclusive turn
//! ([`Host::fire_reminder`]), and moves the reminder to its next tick once the turn
//! committed, with a compare-and-set from the tick that fired. A firing that fails stays
//! due and fires again at the next poll, so a reminder fires at least once per tick. Each
//! firing runs on its own task under the host's call timeout, so a grain that hangs in its
//! hook holds up only its own reminders.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Weak;

use raftor_domain::GrainId;
use raftor_domain::reminder;
use raftor_domain::reminder::Reminder;
use raftor_domain::reminder::ReminderStorage;
use raftor_rt::RuntimeRef;

use crate::Host;
use crate::context::wall_millis;
use crate::sync::Mutex;
use crate::sync::lock;

/// The reminders being fired, so that a slow firing is not started again meanwhile.
type InFlight = Arc<Mutex<HashSet<(GrainId, String)>>>;

/// Fire due reminders from `store` on `host`, every `host`'s poll period, until the host
/// is dropped.
pub(crate) async fn run(host: Weak<Host>, store: Arc<dyn ReminderStorage>, runtime: RuntimeRef) {
    let in_flight = InFlight::default();
    loop {
        let Some(poll) = host.upgrade().map(|host| host.config().reminder_poll) else {
            return;
        };
        runtime.sleep(poll).await;
        let Some(host) = host.upgrade() else { return };

        let now_ms = wall_millis(&*runtime);
        poll_once(&host, &store, &runtime, &in_flight, now_ms).await;
    }
}

/// Start firing every reminder in `store` that is due at `now_ms`, whose grain `host`
/// claims ([`Host::claims`]: it serves the grain, or places it on itself as its owner),
/// and that is not firing yet. Each firing runs on a task of its own, so that one
/// slow grain delays no other.
async fn poll_once(
    host: &Arc<Host>,
    store: &Arc<dyn ReminderStorage>,
    runtime: &RuntimeRef,
    in_flight: &InFlight,
    now_ms: u64,
) {
    // shortcut: scans every reminder on every node each poll; scan the local shard ranges
    // once a node keeps more reminders than a poll can read.
    let reminders = match store.scan(0, u64::MAX).await {
        Ok(reminders) => reminders,
        Err(error) => {
            tracing::warn!(%error, "scanning reminders failed");
            return;
        }
    };

    let due = reminders
        .into_iter()
        .filter(|r| r.due_ms <= now_ms && host.claims(&r.grain));
    for reminder in due {
        let key = (reminder.grain.clone(), reminder.name.clone());
        if !lock(in_flight).insert(key.clone()) {
            continue;
        }

        let (host, store, in_flight) = (Arc::clone(host), Arc::clone(store), Arc::clone(in_flight));
        runtime.spawn(Box::pin(async move {
            fire(&host, &*store, reminder, now_ms).await;
            lock(&in_flight).remove(&key);
        }));
    }
}

/// Fire `reminder` at `now_ms` and, once its turn committed, move it to its next tick.
async fn fire(host: &Host, store: &dyn ReminderStorage, reminder: Reminder, now_ms: u64) {
    let Reminder {
        grain,
        name,
        period_ms,
        due_ms,
        ..
    } = reminder;
    let firing = reminder::fire(due_ms, period_ms, now_ms);

    let fired = host
        .fire_reminder(grain.clone(), name.clone(), firing.missed)
        .await;
    if let Err(error) = fired {
        tracing::debug!(grain = %grain, reminder = name, %error, "a reminder did not fire; retrying");
        return;
    }

    // `false`: the reminder was removed or registered anew meanwhile, which then stands.
    let moved = store
        .advance(&grain, &name, due_ms, firing.next_due_ms)
        .await;
    if let Err(error) = moved {
        tracing::warn!(grain = %grain, reminder = name, %error, "advancing a reminder failed");
    }
}
