//! Durable reminders (ADR 0007): a named, periodic wake-up of a grain that outlives its
//! activation, its node and a Handoff of its Shard.
//!
//! A [`Reminder`] is stored under `(hash(GrainId), GrainId, name)`, so the owner of a
//! Shard loads the reminders of its range with one [`ReminderStorage::scan`]. Times are
//! milliseconds since the Unix epoch, from the node's wall clock.

use std::time::Duration;

use crate::BoxFuture;
use crate::GrainId;
use crate::storage::Epoch;
use crate::storage::StorageError;

#[cfg(feature = "conformance")]
pub mod conformance;

/// One registered reminder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reminder {
    /// The grain it wakes.
    pub grain: GrainId,
    /// Its name, unique per grain.
    pub name: String,
    /// The time between two ticks, in milliseconds; at least 1.
    pub period_ms: u64,
    /// When the next tick is due, in milliseconds since the Unix epoch.
    pub due_ms: u64,
    /// The Epoch its writer owned the grain's shard under. A write under an older one is
    /// refused (issue #159).
    pub epoch: Epoch,
}

impl Reminder {
    /// The reminder `name` of `grain`, first due `period` after `now_ms`, written under
    /// `epoch`.
    ///
    /// A period under one millisecond counts as one millisecond, and one longer than
    /// `u64::MAX` milliseconds as that.
    #[must_use]
    pub fn new(
        grain: GrainId,
        name: impl Into<String>,
        period: Duration,
        now_ms: u64,
        epoch: Epoch,
    ) -> Self {
        let period_ms = u64::try_from(period.as_millis()).unwrap_or(u64::MAX).max(1);

        Self {
            grain,
            name: name.into(),
            period_ms,
            due_ms: now_ms.saturating_add(period_ms),
            epoch,
        }
    }
}

/// What one firing at `now` stands for: the ticks it covers, and when the next is due.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Firing {
    /// Ticks that came due before the one that fires and did not fire: 0 on time, more
    /// after an outage. The firing reports them, and then they are gone.
    pub missed: u64,
    /// When the next tick is due: the first tick after `now`, on the reminder's phase.
    pub next_due_ms: u64,
}

/// The firing of a reminder due at `due_ms` with period `period_ms`, at `now_ms`, which is
/// not before `due_ms`. Every tick in `due_ms..=now_ms` is covered by this one firing; the
/// next due time keeps the phase `due_ms` set. Saturates instead of overflowing.
#[must_use]
pub fn fire(due_ms: u64, period_ms: u64, now_ms: u64) -> Firing {
    let period = period_ms.max(1);
    let late = now_ms.saturating_sub(due_ms);
    let missed = late.checked_div(period).unwrap_or(late);
    let ticks = missed.saturating_add(1);

    Firing {
        missed,
        next_due_ms: due_ms.saturating_add(ticks.saturating_mul(period)),
    }
}

/// A store of reminders, kept by the same provider as Grain State where it can (ADR 0007).
///
/// Implementations must make each operation atomic per reminder. Writes are fenced by
/// Epoch, as Grain State writes are: a stored reminder written under a newer Epoch than
/// the writer's is neither replaced nor removed (issue #159). A removed reminder leaves
/// nothing behind, so a stale writer can still register a name that has no record.
pub trait ReminderStorage: Send + Sync + 'static {
    /// Store `reminder`, replacing one of the same grain and name unless that one was
    /// written under a newer Epoch than `reminder.epoch`.
    ///
    /// # Errors
    ///
    /// [`StorageError::Conflict`] when the stored reminder has a newer Epoch;
    /// [`StorageError::Unavailable`] when the provider fails.
    fn save(&self, reminder: Reminder) -> BoxFuture<'_, Result<(), StorageError>>;

    /// Delete the reminder `name` of `grain`, if there is one and it was not written under
    /// a newer Epoch than `epoch`.
    ///
    /// # Errors
    ///
    /// [`StorageError::Conflict`] when the stored reminder has a newer Epoch;
    /// [`StorageError::Unavailable`] when the provider fails.
    fn remove<'a>(
        &'a self,
        grain: &'a GrainId,
        name: &'a str,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<(), StorageError>>;

    /// Move the reminder `name` of `grain` from `fired_ms` to `next_ms`, if it is still
    /// due at `fired_ms`. Returns whether it moved: a reminder that was removed or
    /// registered again since it fired stays as it is, so a late or stale owner cannot
    /// bring it back.
    ///
    /// # Errors
    ///
    /// [`StorageError::Unavailable`] when the provider fails.
    fn advance<'a>(
        &'a self,
        grain: &'a GrainId,
        name: &'a str,
        fired_ms: u64,
        next_ms: u64,
    ) -> BoxFuture<'a, Result<bool, StorageError>>;

    /// Every reminder whose grain's [`GrainId::shard_hash`] is in `first..=last`, in no
    /// particular order.
    ///
    /// # Errors
    ///
    /// [`StorageError::Unavailable`] when the provider fails.
    fn scan(&self, first: u64, last: u64) -> BoxFuture<'_, Result<Vec<Reminder>, StorageError>>;
}

#[cfg(test)]
mod tests {
    //! The firing arithmetic.

    use proptest::prelude::*;

    use super::fire;

    /// On time, a firing covers one tick and the next is one period on.
    #[test]
    fn an_on_time_firing_misses_nothing() {
        let firing = fire(1_000, 100, 1_000);
        assert_eq!((firing.missed, firing.next_due_ms), (0, 1_100));
    }

    /// After an outage of three and a half periods, one firing reports the three ticks
    /// that did not fire, and the next tick keeps the phase.
    #[test]
    fn a_late_firing_reports_the_missed_ticks() {
        let firing = fire(1_000, 100, 1_350);
        assert_eq!((firing.missed, firing.next_due_ms), (3, 1_400));
    }

    proptest! {
        /// The next tick is after `now`, at most one period after it, and on the phase.
        #[test]
        fn the_next_tick_follows_now_on_phase(
            due in 0_u64..1 << 40,
            period in 1_u64..1 << 20,
            late in 0_u64..1 << 30,
        ) {
            let now = due.saturating_add(late);
            let firing = fire(due, period, now);
            let ahead = firing.next_due_ms.saturating_sub(now);
            let since_due = firing.next_due_ms.saturating_sub(due);
            prop_assert!(ahead > 0 && ahead <= period, "{ahead} ms ahead");
            prop_assert_eq!(since_due.checked_rem(period), Some(0));
            prop_assert_eq!(
                since_due.checked_div(period),
                Some(firing.missed.saturating_add(1))
            );
        }
    }
}
