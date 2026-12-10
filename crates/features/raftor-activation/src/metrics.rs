//! Per-grain-type metrics (ADR 0012), through the OpenTelemetry API.
//!
//! Every data point carries `grain_type`, and some carry another bounded attribute: the
//! declared `method` id, a call's `error` ([`CallError::name`] or `ok`), a storage `op`
//! and its `outcome`, or whether a reminder `missed` ticks. None carries a Grain Id or a
//! Grain Key, so the number of series stays a small multiple of the number of grain types.
//! Durations are in seconds. The instruments come from the global meter provider when the
//! node is built: telemetry must be installed before the node, or they record nothing.

use std::collections::BTreeMap;
use std::sync::Weak;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::metrics::Counter;
use opentelemetry::metrics::Histogram;
use opentelemetry::metrics::Meter;
use raftor_domain::CallError;
use raftor_domain::GrainTypeId;
use raftor_domain::MethodId;
use raftor_domain::StorageError;

use crate::Host;

/// The meter's name, and the prefix of every instrument.
const METER: &str = "raftor";

/// The bucket boundaries of every duration histogram, in seconds: from 100 µs, for a turn
/// that only reads state, to 30 s, the default call timeout. The SDK's default boundaries
/// suit milliseconds.
const SECONDS: [f64; 15] = [
    0.000_1, 0.000_5, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// The `error` value of a call that succeeded.
const OK: &str = "ok";

/// A storage operation, the `op` attribute of `raftor.storage.duration`.
#[derive(Clone, Copy)]
pub(crate) enum StorageOp {
    /// Reading the state when an activation loads.
    Read,
    /// Writing the state at a commit point.
    Write,
}

impl StorageOp {
    /// The attribute value.
    fn name(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

/// The instruments of one grain type, and the attribute that names it.
pub(crate) struct Metrics {
    /// The grain type, the attribute of every data point.
    attributes: [KeyValue; 1],
    /// Activations loaded and activated.
    activations: Counter<u64>,
    /// Activations that failed to load or activate.
    failures: Counter<u64>,
    /// Failed activations that started or extended a quarantine.
    quarantines: Counter<u64>,
    /// Idle activations removed.
    deactivations: Counter<u64>,
    /// Activations poisoned by a panic or a failed commit.
    poisonings: Counter<u64>,
    /// Calls refused because they would deadlock.
    deadlocks: Counter<u64>,
    /// Calls and reminders refused because the activation's mailbox was full.
    mailbox_rejections: Counter<u64>,
    /// Reminder turns queued, by whether earlier ticks were missed.
    reminders: Counter<u64>,
    /// Grains that moved to this node with their migration context.
    migrations: Counter<u64>,
    /// Calls this node's activations answered or refused, by method and error.
    server_calls: Counter<u64>,
    /// How long turns ran, in seconds, timers included; calls by method.
    turns: Histogram<f64>,
    /// How long calls waited in the mailbox before their turn started, in seconds.
    queue_waits: Histogram<f64>,
    /// How long storage operations took, in seconds, by operation and outcome.
    storage: Histogram<f64>,
    /// How long the commit point of exclusive turns took, in seconds: the write and the
    /// release of held messages, the wait the Output Gate puts on replies.
    commits: Histogram<f64>,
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
            attributes: [grain_type_attribute(grain_type)],
            activations: counter("raftor.activations", "Activations loaded and activated"),
            failures: counter("raftor.activation.failures", "Activations that failed"),
            quarantines: counter("raftor.quarantines", "Quarantines started or extended"),
            deactivations: counter("raftor.deactivations", "Idle activations removed"),
            poisonings: counter("raftor.poisonings", "Activations poisoned"),
            deadlocks: counter("raftor.deadlocks", "Calls refused as deadlocks"),
            mailbox_rejections: counter("raftor.mailbox.rejected", "Turns refused, mailbox full"),
            reminders: counter("raftor.reminders.fired", "Reminder turns queued"),
            migrations: counter("raftor.migrations", "Grains that moved to this node"),
            server_calls: counter("raftor.calls.server", "Calls answered or refused"),
            turns: seconds(&meter, "raftor.turn.duration", "How long turns ran"),
            queue_waits: seconds(
                &meter,
                "raftor.turn.queue_wait",
                "How long calls waited in the mailbox before their turn",
            ),
            storage: seconds(&meter, "raftor.storage.duration", "Storage operations"),
            commits: seconds(&meter, "raftor.commit.duration", "Commit points of turns"),
        }
    }

    /// Count one activation.
    pub(crate) fn activated(&self) {
        self.activations.add(1, &self.attributes);
    }

    /// Count one failed activation, and a quarantine if it started or extended one.
    pub(crate) fn activation_failed(&self, quarantined: bool) {
        self.failures.add(1, &self.attributes);
        if quarantined {
            self.quarantines.add(1, &self.attributes);
        }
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

    /// Count one turn refused because the mailbox was full.
    pub(crate) fn mailbox_rejected(&self) {
        self.mailbox_rejections.add(1, &self.attributes);
    }

    /// Count one reminder turn queued; `missed` when earlier ticks did not fire.
    pub(crate) fn reminder_fired(&self, missed: bool) {
        let [grain_type] = &self.attributes;
        let attributes = [grain_type.clone(), KeyValue::new("missed", missed)];
        self.reminders.add(1, &attributes);
    }

    /// Count one grain that moved here.
    pub(crate) fn migrated(&self) {
        self.migrations.add(1, &self.attributes);
    }

    /// Count one call of `method` answered with `error`, or refused with it.
    pub(crate) fn served(&self, method: MethodId, error: Option<&'static str>) {
        self.server_calls
            .add(1, &self.with_method(method, error.unwrap_or(OK)));
    }

    /// Record a turn that ran for `elapsed`; `method` for a call, `None` for a timer or a
    /// reminder.
    pub(crate) fn turn(&self, elapsed: Duration, method: Option<MethodId>) {
        let elapsed = elapsed.as_secs_f64();
        match method {
            Some(method) => self.turns.record(elapsed, &self.method(method)),
            None => self.turns.record(elapsed, &self.attributes),
        }
    }

    /// Record a call of `method` that waited `wait` in the mailbox (issue #199).
    pub(crate) fn queued(&self, wait: Duration, method: MethodId) {
        self.queue_waits
            .record(wait.as_secs_f64(), &self.method(method));
    }

    /// Record a storage operation `op` that took `elapsed` and ended in `result`.
    pub(crate) fn storage<T>(
        &self,
        op: StorageOp,
        elapsed: Duration,
        result: &Result<T, StorageError>,
    ) {
        let outcome = match result {
            Ok(_) => OK,
            Err(StorageError::Conflict { .. }) => "conflict",
            Err(StorageError::Unavailable(_)) => "unavailable",
        };
        let [grain_type] = &self.attributes;
        let attributes = [
            grain_type.clone(),
            KeyValue::new("op", op.name()),
            KeyValue::new("outcome", outcome),
        ];
        self.storage.record(elapsed.as_secs_f64(), &attributes);
    }

    /// Record a commit point that took `elapsed`.
    pub(crate) fn committed(&self, elapsed: Duration) {
        self.commits.record(elapsed.as_secs_f64(), &self.attributes);
    }

    /// The grain type and `method`.
    fn method(&self, method: MethodId) -> [KeyValue; 2] {
        let [grain_type] = &self.attributes;
        [grain_type.clone(), method_attribute(method)]
    }

    /// The grain type, `method` and `error`.
    fn with_method(&self, method: MethodId, error: &'static str) -> [KeyValue; 3] {
        let [grain_type, method] = self.method(method);
        [grain_type, method, KeyValue::new("error", error)]
    }
}

/// The `method` attribute: the declared method id.
fn method_attribute(method: MethodId) -> KeyValue {
    KeyValue::new("method", i64::from(method.0))
}

/// A histogram of durations in seconds, with the [`SECONDS`] buckets.
fn seconds(meter: &Meter, name: &'static str, description: &'static str) -> Histogram<f64> {
    meter
        .f64_histogram(name)
        .with_unit("s")
        .with_description(description)
        .with_boundaries(SECONDS.to_vec())
        .build()
}

/// The node's histogram of how late its runtime ran a periodic tick, in seconds: the
/// largest is the longest the node was paused (issue #162).
pub(crate) fn tick_delays() -> Histogram<f64> {
    seconds(
        &global::meter(METER),
        "raftor.runtime.tick_delay",
        "How late the runtime ran a periodic tick",
    )
}

/// The node's counter of calls its Grain References made, by grain type, method and error.
pub(crate) fn client_calls() -> Counter<u64> {
    global::meter(METER)
        .u64_counter("raftor.calls.client")
        .with_description("Calls made, by their result")
        .build()
}

/// Count, on `calls` from [`client_calls`], one call of `method` on `grain_type` that
/// ended in `result`.
pub(crate) fn record_client_call<T, E>(
    calls: &Counter<u64>,
    grain_type: GrainTypeId,
    method: MethodId,
    result: &Result<T, CallError<E>>,
) {
    let error = result.as_ref().err().map_or(OK, CallError::name);
    let attributes = [
        grain_type_attribute(grain_type),
        method_attribute(method),
        KeyValue::new("error", error),
    ];
    calls.add(1, &attributes);
}

/// Observe, for as long as `host` exists, its live activations and its deepest mailbox
/// per grain type: `raftor.activations.live` and `raftor.mailbox.depth`.
///
/// OpenTelemetry cannot unregister a callback, so each host built leaves two behind, which
/// return at once after the host is dropped. Registering per host, on the meter provider
/// installed at build time, is what lets a host built after telemetry record; one shared
/// registration would bind every later host to the provider of the first.
pub(crate) fn observe(host: &Weak<Host>) {
    let meter = global::meter(METER);
    gauge(
        &meter,
        (
            "raftor.activations.live",
            "Activations on this node, parked or running",
        ),
        host.clone(),
        Host::activations_per_type,
    );
    gauge(
        &meter,
        (
            "raftor.mailbox.depth",
            "The most turns queued at one activation",
        ),
        host.clone(),
        Host::deepest_mailboxes,
    );
}

/// Register the gauge `(name, description)`, which observes what `per_type` reads from
/// `host` per grain type, and nothing once `host` is gone.
fn gauge(
    meter: &Meter,
    (name, description): (&'static str, &'static str),
    host: Weak<Host>,
    per_type: fn(&Host) -> BTreeMap<GrainTypeId, usize>,
) {
    meter
        .u64_observable_gauge(name)
        .with_description(description)
        .with_callback(move |observer| {
            let Some(host) = host.upgrade() else { return };
            for (grain_type, value) in per_type(&host) {
                let value = u64::try_from(value).unwrap_or(u64::MAX);
                observer.observe(value, &[grain_type_attribute(grain_type)]);
            }
        })
        .build();
}

/// The `grain_type` attribute.
fn grain_type_attribute(grain_type: GrainTypeId) -> KeyValue {
    KeyValue::new("grain_type", i64::from(grain_type.0))
}
