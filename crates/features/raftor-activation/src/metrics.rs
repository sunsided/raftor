//! Per-grain-type metrics (ADR 0012), through the OpenTelemetry API.
//!
//! Every data point carries one attribute, `grain_type`, and never a Grain Id, so the
//! number of series stays at the number of grain types. The instruments come from the
//! global meter provider when the arena is built: telemetry must be installed before the
//! node, or they record nothing.

use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::metrics::Counter;
use opentelemetry::metrics::Histogram;
use raftor_domain::GrainTypeId;

/// The meter's name, and the prefix of every instrument.
const METER: &str = "raftor";

/// The instruments of one grain type, and the attribute that names it.
pub(crate) struct Metrics {
    /// The grain type, the only attribute.
    attributes: [KeyValue; 1],
    /// Activations loaded and activated.
    activations: Counter<u64>,
    /// Idle activations removed.
    deactivations: Counter<u64>,
    /// Activations poisoned by a panic or a failed commit.
    poisonings: Counter<u64>,
    /// Calls refused because they would deadlock.
    deadlocks: Counter<u64>,
    /// How long turns ran, in milliseconds, timers included.
    turns: Histogram<f64>,
    /// How long calls waited in the mailbox before their turn started, in milliseconds.
    queue_waits: Histogram<f64>,
}

impl Metrics {
    /// The instruments for `grain_type`, from the global meter provider.
    pub(crate) fn new(grain_type: GrainTypeId) -> Self {
        let meter = global::meter(METER);
        let counter = |name: &'static str, description: &'static str| {
            meter
                .u64_counter(name)
                .with_description(description)
                .build()
        };

        Self {
            attributes: [KeyValue::new("grain_type", i64::from(grain_type.0))],
            activations: counter("raftor.activations", "Activations loaded and activated"),
            deactivations: counter("raftor.deactivations", "Idle activations removed"),
            poisonings: counter("raftor.poisonings", "Activations poisoned"),
            deadlocks: counter("raftor.deadlocks", "Calls refused as deadlocks"),
            turns: meter
                .f64_histogram("raftor.turn.duration")
                .with_unit("ms")
                .with_description("How long turns ran, timers included")
                .build(),
            queue_waits: meter
                .f64_histogram("raftor.turn.queue_wait")
                .with_unit("ms")
                .with_description("How long calls waited in the mailbox before their turn")
                .build(),
        }
    }

    /// Count one activation.
    pub(crate) fn activated(&self) {
        self.activations.add(1, &self.attributes);
    }

    /// Count `count` deactivations.
    pub(crate) fn deactivated(&self, count: usize) {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        self.deactivations.add(count, &self.attributes);
    }

    /// Count one poisoning.
    pub(crate) fn poisoned(&self) {
        self.poisonings.add(1, &self.attributes);
    }

    /// Count one call refused as a deadlock.
    pub(crate) fn deadlocked(&self) {
        self.deadlocks.add(1, &self.attributes);
    }

    /// Record a turn that ran for `elapsed`.
    pub(crate) fn turn(&self, elapsed: Duration) {
        self.turns
            .record(elapsed.as_secs_f64() * 1_000.0, &self.attributes);
    }
}

impl Metrics {
    /// Record a call that waited `wait` in the mailbox (issue #199).
    pub(crate) fn queued(&self, wait: Duration) {
        self.queue_waits
            .record(wait.as_secs_f64() * 1_000.0, &self.attributes);
    }
}

/// The node's histogram of how late its runtime ran a periodic tick, in milliseconds: the
/// largest is the longest the node was paused (issue #162).
pub(crate) fn tick_delays() -> Histogram<f64> {
    global::meter(METER)
        .f64_histogram("raftor.runtime.tick_delay")
        .with_unit("ms")
        .with_description("How late the runtime ran a periodic tick")
        .build()
}
