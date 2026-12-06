//! Quarantine of grains that keep failing to activate (ADR 0006).
//!
//! An activation fails when its state cannot be read or decoded, or when its activation hook
//! fails or panics. After [`Policy::threshold`] consecutive failures the grain is refused
//! until a back-off has passed. The back-off starts at [`Policy::base`] and doubles with each
//! further failure, up to [`Policy::max`]. One successful activation clears the record.
//!
//! The tracker is generic over the instant type, so it runs on any clock.

use std::ops::Add;
use std::time::Duration;

/// When to quarantine and for how long.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    /// Consecutive activation failures that start a quarantine. At least 1.
    pub threshold: u32,
    /// Length of the first quarantine.
    pub base: Duration,
    /// Upper bound for the doubling back-off.
    pub max: Duration,
}

impl Default for Policy {
    /// Three failures in a row; quarantine for 1 s, doubling up to 5 min.
    fn default() -> Self {
        Self {
            threshold: 3,
            base: Duration::from_secs(1),
            max: Duration::from_mins(5),
        }
    }
}

impl Policy {
    /// The quarantine that follows the `failures`-th consecutive failure, if any.
    #[must_use]
    pub fn back_off(&self, failures: u32) -> Option<Duration> {
        let excess = failures.checked_sub(self.threshold)?;
        let factor = 1_u32.checked_shl(excess).unwrap_or(u32::MAX);

        Some(self.base.saturating_mul(factor).min(self.max))
    }
}

/// The activation failures of one grain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failures<I> {
    /// Failures since the last successful activation.
    consecutive: u32,
    /// End of the current quarantine; `None` when not quarantined.
    until: Option<I>,
}

impl<I> Default for Failures<I> {
    fn default() -> Self {
        Self {
            consecutive: 0,
            until: None,
        }
    }
}

impl<I: Copy + Ord + Add<Duration, Output = I>> Failures<I> {
    /// Whether the grain is refused at `now`.
    #[must_use]
    pub fn is_quarantined(&self, now: I) -> bool {
        self.until.is_some_and(|until| now < until)
    }

    /// Record a failed activation at `now`, starting or extending a quarantine as `policy`
    /// says.
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "`back_off` never exceeds `policy.max`, a few minutes past a current instant"
    )]
    pub fn record_failure(&mut self, now: I, policy: &Policy) {
        self.consecutive = self.consecutive.saturating_add(1);
        self.until = policy.back_off(self.consecutive).map(|wait| now + wait);
    }

    /// How many activations failed in a row so far.
    #[must_use]
    pub fn consecutive(&self) -> u32 {
        self.consecutive
    }
}

#[cfg(test)]
mod tests {
    //! Back-off growth and expiry.

    use super::*;

    /// The back-off starts at the threshold, doubles, and is capped.
    #[test]
    fn back_off_doubles_up_to_max() {
        let policy = Policy::default();

        assert_eq!(policy.back_off(2), None);
        assert_eq!(policy.back_off(3), Some(Duration::from_secs(1)));
        assert_eq!(policy.back_off(5), Some(Duration::from_secs(4)));
        assert_eq!(policy.back_off(40), Some(Duration::from_secs(300)));
    }

    /// A quarantine starts at the threshold and ends when its back-off has passed.
    #[test]
    fn quarantine_expires() {
        let policy = Policy::default();
        let mut failures = Failures::<Duration>::default();
        for _ in 0..2 {
            failures.record_failure(Duration::ZERO, &policy);
        }

        assert!(!failures.is_quarantined(Duration::ZERO));

        failures.record_failure(Duration::ZERO, &policy);

        assert!(failures.is_quarantined(Duration::from_millis(999)));
        assert!(!failures.is_quarantined(Duration::from_secs(1)));
    }
}
