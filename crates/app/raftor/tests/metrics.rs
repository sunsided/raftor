//! Per-grain-type metrics (E6 AC-5, issue #229): each instrument records, and no data point
//! carries a Grain Id or a Grain Key.
//!
//! A test binary of its own: it installs the process-wide meter provider, which every node
//! built in the same process would record into.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::PeriodicReader;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::metrics::data::AggregatedMetrics;
use opentelemetry_sdk::metrics::data::MetricData;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::data::ScopeMetrics;
use raftor::CallError;
use raftor::Config;
use raftor::ExclusiveContext;
use raftor::Node;
use raftor::SimRuntime;

/// A grain that forwards a call along a path of grains, or panics.
#[derive(Default)]
pub struct Relay;

#[raftor::grain(type_id = 70, local)]
impl Relay {
    /// Call the first grain on `path` with the rest of it, in an exclusive turn.
    #[method(id = 1)]
    async fn forward(
        &mut self,
        ctx: &mut ExclusiveContext<'_, Self>,
        path: Vec<u64>,
    ) -> Result<(), String> {
        let Some((&next, rest)) = path.split_first() else {
            return Ok(());
        };
        let relay: RelayRef = ctx.get(next);

        relay
            .forward(rest.to_vec())
            .await
            .map_err(|e| e.to_string())
    }

    /// Panic, which poisons the activation.
    #[method(id = 2)]
    #[expect(clippy::panic, reason = "the panic is the fault under test")]
    fn explode(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {
        panic!("grain bug");
    }
}

/// A grain whose activation hook always fails.
#[derive(Default)]
pub struct Broken;

#[raftor::grain(type_id = 71, local)]
impl Broken {
    /// Fail.
    #[activate]
    fn on_activate(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> Result<(), String> {
        Err("dependency down".into())
    }

    /// Never runs.
    #[method(id = 1)]
    fn ping(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {}
}

/// Activating, running turns, calls, a deadlock, a poisoning, failed activations with a
/// quarantine and an idle deactivation each record a metric. Every data point carries the
/// grain type, and no attribute outside the bounded set: never a Grain Id or a Grain Key
/// (issue #229).
#[tokio::test(start_paused = true)]
async fn metrics_carry_bounded_attributes_only() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exporter.clone()).build())
        .build();
    opentelemetry::global::set_meter_provider(provider.clone());
    let node = Node::builder()
        .runtime(Arc::new(SimRuntime::new(1)))
        .config(Config {
            idle_timeout: Duration::from_secs(10),
            ..Config::default()
        })
        .grain::<Relay>()
        .grain::<Broken>()
        .build();

    let relay: RelayRef = node.get(1);
    let deadlock = CallError::<String>::Deadlock.to_string();
    assert_eq!(
        relay.forward(vec![2, 1]).await,
        Err(CallError::Application(deadlock)),
        "the cycle was not refused as a deadlock"
    );
    let poisoned: RelayRef = node.get(3);
    assert_eq!(poisoned.explode().await, Err(CallError::Poisoned));
    let broken: BrokenRef = node.get(1);
    for _ in 0..3 {
        assert_eq!(broken.ping().await, Err(CallError::Poisoned));
    }
    assert_eq!(broken.ping().await, Err(CallError::Quarantined));
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(node.activation_count(), 0, "the idle activations went");

    provider.force_flush().unwrap();
    let finished = exporter.get_finished_metrics().unwrap();
    let names: BTreeSet<&str> = metrics(&finished).map(|(name, _)| name).collect();
    let expected = [
        "raftor.activation.failures",
        "raftor.activations",
        "raftor.activations.live",
        "raftor.calls.client",
        "raftor.calls.server",
        "raftor.commit.duration",
        "raftor.deactivations",
        "raftor.deadlocks",
        "raftor.mailbox.depth",
        "raftor.poisonings",
        "raftor.quarantines",
        "raftor.storage.duration",
        "raftor.turn.duration",
        "raftor.turn.queue_wait",
    ];
    assert_eq!(names, BTreeSet::from(expected));

    assert_bounded(&finished);
}

/// Assert that every data point in `exported` carries the grain type and no attribute key
/// outside [`BOUNDED`].
fn assert_bounded(exported: &[ResourceMetrics]) {
    for (name, data) in metrics(exported) {
        for keys in attribute_keys(data) {
            assert!(
                keys.contains("grain_type"),
                "{name} has a data point without the grain type: {keys:?}"
            );
            assert!(
                keys.iter().all(|key| BOUNDED.contains(&key.as_str())),
                "{name} carries an attribute outside the bounded set: {keys:?}"
            );
        }
    }
}

/// Every attribute key Raftor's metrics may carry: each has a bounded set of values, and
/// none is a Grain Id or a Grain Key.
const BOUNDED: [&str; 6] = ["grain_type", "method", "error", "op", "outcome", "missed"];

/// Every metric in `exported`, by name.
fn metrics(exported: &[ResourceMetrics]) -> impl Iterator<Item = (&str, &AggregatedMetrics)> {
    exported
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .map(|metric| (metric.name(), metric.data()))
}

/// The attribute keys of each data point of `data`, for the counters, gauges and
/// histograms Raftor records; a description of `data` for any other kind.
fn attribute_keys(data: &AggregatedMetrics) -> Vec<BTreeSet<String>> {
    let keys = |attributes: Vec<&opentelemetry::KeyValue>| -> BTreeSet<String> {
        attributes.iter().map(|kv| kv.key.to_string()).collect()
    };

    match data {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
            .data_points()
            .map(|point| keys(point.attributes().collect()))
            .collect(),
        AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge
            .data_points()
            .map(|point| keys(point.attributes().collect()))
            .collect(),
        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
            .data_points()
            .map(|point| keys(point.attributes().collect()))
            .collect(),
        // Fails the check for the grain type.
        other => vec![BTreeSet::from([format!(
            "an unexpected metric kind: {other:?}"
        )])],
    }
}
