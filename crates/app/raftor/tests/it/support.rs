//! Helpers shared by the tests.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use raftor::Config;
use raftor::Node;
use raftor::NodeBuilder;
use raftor::SimRuntime;

/// A node builder on a seeded simulation runtime with a 10 s idle timeout.
pub fn node() -> NodeBuilder {
    Node::builder()
        .runtime(Arc::new(SimRuntime::new(1)))
        .config(Config {
            idle_timeout: Duration::from_secs(10),
            ..Config::default()
        })
}

/// An append-only event log that grains and tests share.
#[derive(Clone, Default)]
pub struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    /// Append `event`.
    pub fn push(&self, event: &str) {
        self.0
            .lock()
            .expect("no test panics while it logs")
            .push(event.to_owned());
    }

    /// Every event so far, oldest first.
    pub fn events(&self) -> Vec<String> {
        self.0.lock().expect("no test panics while it logs").clone()
    }
}

/// Let every runnable task run until all of them wait (on a paused clock: without advancing
/// time noticeably).
pub async fn settle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

/// The exporter that collects this test binary's spans, installed with the global
/// subscriber on first use: the subscriber can be set once per process, and tests that
/// read spans share it.
#[cfg(feature = "otlp")]
pub fn spans() -> opentelemetry_sdk::trace::InMemorySpanExporter {
    static EXPORTER: std::sync::OnceLock<opentelemetry_sdk::trace::InMemorySpanExporter> =
        std::sync::OnceLock::new();
    EXPORTER
        .get_or_init(|| {
            let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
            let telemetry = raftor_telemetry::init_with_exporter(exporter.clone())
                .expect("the subscriber is set once, here");
            // Kept for the whole process, as its spans are.
            Box::leak(Box::new(telemetry));
            exporter
        })
        .clone()
}
