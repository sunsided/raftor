//! Per-grain-type metrics (E6 AC-5): each instrument records, and no data point carries a
//! Grain Id.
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

/// Activating, running turns, a deadlock, a poisoning and an idle deactivation each record
/// a metric, and every data point carries the grain type as its only attribute.
#[tokio::test(start_paused = true)]
async fn metrics_carry_the_grain_type_only() {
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
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(node.activation_count(), 0, "the idle activations went");

    provider.force_flush().unwrap();
    let finished = exporter.get_finished_metrics().unwrap();
    let names: BTreeSet<&str> = metrics(&finished).map(|(name, _)| name).collect();
    let expected = [
        "raftor.activations",
        "raftor.deactivations",
        "raftor.deadlocks",
        "raftor.poisonings",
        "raftor.turn.duration",
        "raftor.turn.queue_wait",
    ];
    assert_eq!(names, BTreeSet::from(expected));

    let keys: BTreeSet<String> = metrics(&finished)
        .flat_map(|(_, data)| attribute_keys(data))
        .collect();
    assert_eq!(keys, BTreeSet::from(["grain_type".to_owned()]));
}

/// Every metric in `exported`, by name.
fn metrics(exported: &[ResourceMetrics]) -> impl Iterator<Item = (&str, &AggregatedMetrics)> {
    exported
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .map(|metric| (metric.name(), metric.data()))
}

/// The attribute keys of every data point of `data`, for the counters and histograms
/// Raftor records; a description of `data` for any other kind.
fn attribute_keys(data: &AggregatedMetrics) -> Vec<String> {
    let keys = |attributes: Vec<&opentelemetry::KeyValue>| -> Vec<String> {
        attributes.iter().map(|kv| kv.key.to_string()).collect()
    };

    match data {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
            .data_points()
            .flat_map(|point| keys(point.attributes().collect()))
            .collect(),
        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
            .data_points()
            .flat_map(|point| keys(point.attributes().collect()))
            .collect(),
        // Fails the comparison with the expected keys.
        other => vec![format!("an unexpected metric kind: {other:?}")],
    }
}
