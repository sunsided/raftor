//! The lock behind the arena, swappable for shuttle's in concurrency tests.

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::Mutex;
#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::MutexGuard;
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::sync::Mutex;
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::sync::MutexGuard;

/// Lock `mutex`, treating poisoning as the bug it is.
///
/// # Panics
///
/// Panics if a thread panicked while holding the lock. Arena code never panics under the
/// lock, so this only surfaces an earlier bug.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .expect("arena lock poisoned by an earlier panic")
}
