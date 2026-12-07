//! What a call's trace shows about where its time went (issue #199).

use std::time::Duration;

use opentelemetry_sdk::trace::SpanData;
use raftor::ExclusiveContext;
use tracing::Instrument as _;

use crate::support::node;

/// Naps through every call.
#[derive(Default)]
pub struct Napper;

#[raftor::grain(type_id = 76)]
impl Napper {
    /// Sleep for a second.
    #[method(id = 1)]
    async fn nap(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The value of `key` on `span`, as text.
fn field(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.as_str().into_owned())
}

/// A call queued behind another records its wait in its turn's `queue_ms`, and loading
/// the grain for the first call is part of that call's trace.
#[tokio::test(start_paused = true)]
async fn a_trace_shows_the_queue_wait_and_the_activation() {
    let exporter = crate::support::spans();
    let node = node().grain::<Napper>().build();
    let napper: NapperRef = node.get(1);
    let first = tokio::spawn({
        let napper = napper.clone();
        async move { napper.nap().await }.instrument(tracing::info_span!("first caller"))
    });
    tokio::task::yield_now().await;
    assert_eq!(napper.nap().await, Ok(()));
    assert_eq!(first.await.unwrap(), Ok(()));

    let spans = exporter.get_finished_spans().unwrap();
    let ours = |span: &&SpanData| field(span, "grain_type").as_deref() == Some("76");
    let waits: Vec<f64> = spans
        .iter()
        .filter(|span| span.name == "turn")
        .filter(ours)
        .filter_map(|span| field(span, "queue_ms")?.parse().ok())
        .collect();
    assert_eq!(waits.len(), 2, "turns: {waits:?}");
    assert!(
        waits.iter().any(|wait| *wait >= 1_000.0),
        "no turn waited behind the first: {waits:?}"
    );

    let caller = spans
        .iter()
        .find(|span| span.name == "first caller")
        .expect("the caller's span is exported");
    let activate = spans
        .iter()
        .filter(|span| span.name == "activate")
        .find(ours)
        .expect("the activation's span is exported");
    assert_eq!(
        activate.span_context.trace_id(),
        caller.span_context.trace_id(),
        "the activation is not in the first call's trace"
    );
}
