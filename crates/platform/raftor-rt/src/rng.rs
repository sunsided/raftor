//! A small, seedable random sequence.
//!
//! `SplitMix64` is enough here: the runtime needs reproducible numbers for jitter and tie
//! breaking, not cryptographic randomness.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Mutex;

/// The `SplitMix64` generator (Steele, Lea and Flood, 2014).
#[derive(Debug)]
pub(crate) struct SplitMix64 {
    /// Internal state; advanced by a fixed odd constant on every draw.
    state: u64,
}

impl SplitMix64 {
    /// Start the sequence at `seed`.
    pub(crate) fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Draw the next number.
    pub(crate) fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);

        z ^ (z >> 31)
    }
}

/// Draw from a generator shared between threads.
///
/// # Panics
///
/// Panics if another thread panicked while drawing, which cannot happen: drawing never panics.
pub(crate) fn next(rng: &Mutex<SplitMix64>) -> u64 {
    rng.lock().expect("rng lock is never poisoned").next_u64()
}

/// A seed taken from the per-process random keys of the standard library's hasher.
pub(crate) fn os_seed() -> u64 {
    RandomState::new().hash_one(0_u64)
}
