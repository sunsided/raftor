//! What exported spans show about grain turns (issues #199 and #200).
//!
//! A test binary of its own: it installs the global tracing subscriber, and tracing caches
//! callsite interest across threads, which would change what other tests' spans do
//! (docs/review/simulation.md). Its tests share the one exporter that subscriber feeds.
#![cfg(feature = "otlp")]

use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use opentelemetry_sdk::trace::InMemorySpanExporter;
use opentelemetry_sdk::trace::SpanData;
use raftor::Config;
use raftor::ExclusiveContext;
use raftor::Node;
use raftor::NodeBuilder;
use raftor::SimRuntime;
use tracing::Instrument as _;

/// The exporter that collects this binary's spans, installed with the global subscriber
/// on first use, since the subscriber can be set once per process.
fn spans() -> InMemorySpanExporter {
    static EXPORTER: OnceLock<InMemorySpanExporter> = OnceLock::new();
    EXPORTER
        .get_or_init(|| {
            let exporter = InMemorySpanExporter::default();
            let telemetry = raftor_telemetry::init_with_exporter(exporter.clone())
                .expect("the subscriber is set once, here");
            // Dropping it shuts the tracer provider down, and the tests share its exporter
            // until the process ends.
            Box::leak(Box::new(telemetry));
            exporter
        })
        .clone()
}

/// A node on a seeded simulation runtime.
fn node() -> NodeBuilder {
    Node::builder()
        .runtime(Arc::new(SimRuntime::new(1)))
        .config(Config::default())
}

/// Whether `span` is a turn of grain type `grain_type`.
fn is_turn(span: &SpanData, grain_type: &str) -> bool {
    span.name == "turn" && field(span, "grain_type").as_deref() == Some(grain_type)
}

/// The value of attribute `key` on `span`, as text.
fn field(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.as_str().into_owned())
}

/// Tells [`Slow`] and returns at once.
#[derive(Default)]
pub struct Teller;

#[raftor::grain(type_id = 74, local)]
impl Teller {
    /// Tell [`Slow`] 1 to work.
    #[method(id = 1)]
    fn tell(&mut self, ctx: &mut ExclusiveContext<'_, Self>) {
        let slow: SlowRef = ctx.get(1);
        slow.work().expect("the message is queued");
    }
}

/// Takes its time over a one-way message.
#[derive(Default)]
pub struct Slow;

#[raftor::grain(type_id = 75, local)]
impl Slow {
    /// Work for a second.
    #[method(id = 1, one_way)]
    async fn work(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// A one-way message's turn starts a trace of its own, linked to the sender's turn, so
/// the sender's turn ends when it returns rather than when the message's turn does
/// (issue #200).
#[tokio::test(start_paused = true)]
async fn a_one_way_turn_links_to_its_sender() {
    let exporter = spans();
    let node = node().grain::<Teller>().grain::<Slow>().build();
    let teller: TellerRef = node.get(1);
    assert_eq!(teller.tell().await, Ok(()));
    tokio::time::sleep(Duration::from_secs(2)).await;

    let spans = exporter.get_finished_spans().unwrap();
    // The message's turn, and the sender's turn it links to, so spans of other tests in
    // this process cannot stand in for them.
    let receiver = spans
        .iter()
        .filter(|span| is_turn(span, "75"))
        .find(|span| !span.links.is_empty())
        .expect("the message's turn has no link");
    let sender = spans
        .iter()
        .filter(|span| is_turn(span, "74"))
        .find(|span| {
            receiver
                .links
                .iter()
                .any(|link| link.span_context.span_id() == span.span_context.span_id())
        })
        .expect("the message's turn does not link to its sender's turn");
    assert_ne!(
        sender.span_context.trace_id(),
        receiver.span_context.trace_id(),
        "the message's turn joined the sender's trace"
    );
    assert!(
        sender.end_time <= receiver.start_time,
        "the sender's turn stayed open for the message's"
    );
}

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

/// A call queued behind another records its wait in its turn's `queue_ms`, and loading
/// the grain for the first call is part of that call's trace.
#[tokio::test(start_paused = true)]
async fn a_trace_shows_the_queue_wait_and_the_activation() {
    let exporter = spans();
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

/// Memory storage whose reads take [`SlowStorage::READ`].
#[derive(Default)]
struct SlowStorage(raftor::MemoryStorage);

impl SlowStorage {
    /// How long a read takes.
    const READ: Duration = Duration::from_secs(5);
}

impl raftor::GrainStorage for SlowStorage {
    fn read<'a>(
        &'a self,
        id: &'a raftor::GrainId,
    ) -> raftor::BoxFuture<'a, Result<Option<raftor::Stored>, raftor::StorageError>> {
        Box::pin(async move {
            tokio::time::sleep(Self::READ).await;
            self.0.read(id).await
        })
    }

    fn write<'a>(
        &'a self,
        id: &'a raftor::GrainId,
        data: Vec<u8>,
        expected: Option<raftor::Etag>,
        epoch: raftor::Epoch,
    ) -> raftor::BoxFuture<'a, Result<raftor::Etag, raftor::StorageError>> {
        self.0.write(id, data, expected, epoch)
    }

    fn clear<'a>(
        &'a self,
        id: &'a raftor::GrainId,
        expected: raftor::Etag,
    ) -> raftor::BoxFuture<'a, Result<(), raftor::StorageError>> {
        self.0.clear(id, expected)
    }
}

/// Loading a grain on a cold start shows in the `activate` span, not as the activating
/// call's wait in the mailbox (issue #199).
#[tokio::test(start_paused = true)]
async fn a_cold_start_is_no_queue_wait() {
    let exporter = spans();
    let node = node()
        .storage(Arc::new(SlowStorage::default()))
        .grain::<Napper>()
        .build();
    let napper: NapperRef = node.get(2);
    let calling = tracing::info_span!("cold caller");
    let answer = async { napper.nap().await }.instrument(calling).await;
    assert_eq!(answer, Ok(()));

    let spans = exporter.get_finished_spans().unwrap();
    let caller = spans
        .iter()
        .find(|span| span.name == "cold caller")
        .expect("the caller's span is exported");
    let trace = caller.span_context.trace_id();
    let turn = spans
        .iter()
        .find(|span| span.name == "turn" && span.span_context.trace_id() == trace)
        .expect("the turn is in the caller's trace");
    let waited: f64 = field(turn, "queue_ms").unwrap().parse().unwrap();
    assert!(
        waited < 1_000.0,
        "the {:?} load counted as {waited} ms of wait",
        SlowStorage::READ
    );
}
