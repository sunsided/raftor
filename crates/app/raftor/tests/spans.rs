//! What exported spans show about grain turns and gateway calls (issues #198, #199 and
//! #200).
//!
//! A test binary of its own: it installs the global tracing subscriber, and tracing caches
//! callsite interest across threads, which would change what other tests' spans do
//! (docs/review/simulation.md). Its tests share the one exporter that subscriber feeds.
//! Each test calls `spans()` before it starts the code under test: a span opened before the
//! subscriber is installed is never exported.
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

#[path = "../../../../examples/account/grain.rs"]
mod account;

use account::Account;
use account::AccountRef;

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

/// Gateway calls (issue #198). A `cfg(test)` module, so its helpers may unwrap.
#[cfg(test)]
mod gateway {
    use opentelemetry_sdk::trace::SpanData;
    use tracing::Instrument as _;

    use super::Account;
    use super::AccountRef;
    use super::field;
    use super::spans;

    /// A new CA, its certificate written to `path`, and its issuer.
    fn authority(path: &std::path::Path) -> rcgen::Issuer<'static, rcgen::KeyPair> {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = params.self_signed(&key).unwrap();
        std::fs::write(path, ca.pem()).unwrap();

        rcgen::Issuer::new(params, key)
    }

    /// A certificate for `name` that `issuer` signed, as `stem.pem` and `stem.key` in `dir`.
    fn sign(
        dir: &std::path::Path,
        stem: &str,
        name: &str,
        issuer: &rcgen::Issuer<'_, rcgen::KeyPair>,
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = rcgen::CertificateParams::new(vec![name.to_owned()])
            .unwrap()
            .signed_by(&key, issuer)
            .unwrap();
        let (cert, key_path) = (
            dir.join(format!("{stem}.pem")),
            dir.join(format!("{stem}.key")),
        );
        std::fs::write(&cert, certificate.pem()).unwrap();
        std::fs::write(&key_path, key.serialize_pem()).unwrap();

        (cert, key_path)
    }

    /// A one-node server with a gateway, of mutual TLS with clients when `tls`; its gateway's
    /// address, and the security a client of it uses.
    async fn server(
        dir: &std::path::Path,
        tls: bool,
    ) -> (raftor::Server, String, raftor::security::ClientSecurity) {
        use raftor::security::ClientSecurity;
        use raftor::security::TlsFiles;

        let mut vars = std::collections::HashMap::from([
            ("RAFTOR_DATA_DIR", dir.join("data").display().to_string()),
            ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
            ("RAFTOR_BOOTSTRAP_VOTERS", "1".to_owned()),
            ("RAFTOR_GATEWAY_LISTEN", "127.0.0.1:0".to_owned()),
        ]);
        let client = if tls {
            let members = authority(&dir.join("ca.pem"));
            let (cert, key) = sign(dir, "node", "localhost", &members);
            let clients = authority(&dir.join("client-ca.pem"));
            let (client_cert, client_key) = sign(dir, "client", "client", &clients);
            vars.extend([
                ("RAFTOR_SECURITY", "tls".to_owned()),
                ("RAFTOR_TLS_CA", dir.join("ca.pem").display().to_string()),
                ("RAFTOR_TLS_CERT", cert.display().to_string()),
                ("RAFTOR_TLS_KEY", key.display().to_string()),
                (
                    "RAFTOR_TLS_CLIENT_CA",
                    dir.join("client-ca.pem").display().to_string(),
                ),
            ]);
            ClientSecurity::load(&TlsFiles {
                ca: dir.join("ca.pem"),
                cert: client_cert,
                key: client_key,
            })
            .unwrap()
        } else {
            vars.insert("RAFTOR_SECURITY", "insecure_dev".to_owned());
            ClientSecurity::Plain
        };
        let config = raftor::ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap();
        let server = raftor::Server::start(&config, raftor::NodeBuilder::grain::<Account>)
            .await
            .unwrap();
        let gateway = server.gateway_address().expect("a gateway listens");
        let address = if tls {
            format!("localhost@{gateway}")
        } else {
            gateway.to_string()
        };

        (server, address, client)
    }

    /// Call grain `key` through a client of `gateway`, inside a span named `name`; the spans
    /// exported once the server stopped.
    async fn call_through(
        server: raftor::Server,
        gateway: String,
        security: raftor::security::ClientSecurity,
        name: &'static str,
    ) -> Vec<SpanData> {
        let exporter = spans();
        let client = raftor::Client::builder(vec![gateway], security)
            .grain::<Account>()
            .build();
        let account: AccountRef = client.get(name);
        let calling = tracing::info_span!("client", name);
        let deposited = async { account.deposit(1).await }.instrument(calling).await;
        assert_eq!(deposited, Ok(1));
        drop(client);
        server.stop().await.unwrap();

        // Spans end as the tasks that hold them finish, which may trail the reply.
        for _ in 0..100 {
            let spans = exporter.get_finished_spans().unwrap();
            if spans.iter().any(|span| is_client(span, name)) {
                return spans;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let names: Vec<_> = exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .map(|span| span.name)
            .collect();
        panic!("the client's span {name} is not exported among {names:?}");
    }

    /// Whether `span` is the span of the client call named `name`.
    fn is_client(span: &SpanData, name: &str) -> bool {
        span.name == "client" && field(span, "name").as_deref() == Some(name)
    }

    /// The span of the client call named `name`.
    fn client_span<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
        spans
            .iter()
            .find(|span| is_client(span, name))
            .expect("the client's span is exported")
    }

    /// A client the gateway checked with mutual TLS joins the gateway's and the owner's spans
    /// to its trace (issue #198).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_checked_client_call_carries_its_trace() {
        let dir = tempfile::tempdir().unwrap();
        // The subscriber must be in place before the server opens its first span.
        let _installed = spans();
        let (server, gateway, security) = server(dir.path(), true).await;
        let spans = call_through(server, gateway, security, "checked").await;

        let trace = client_span(&spans, "checked").span_context.trace_id();
        for name in ["gateway call", "turn"] {
            assert!(
                spans
                    .iter()
                    .any(|span| span.name == name && span.span_context.trace_id() == trace),
                "no {name} span in the client's trace"
            );
        }
    }

    /// A plaintext client's trace context is only linked from the gateway's span, which starts
    /// a trace of its own (issue #198).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_plaintext_client_is_only_linked() {
        let dir = tempfile::tempdir().unwrap();
        // The subscriber must be in place before the server opens its first span.
        let _installed = spans();
        let (server, gateway, security) = server(dir.path(), false).await;
        let spans = call_through(server, gateway, security, "plain").await;

        let client = client_span(&spans, "plain");
        let linked = spans
            .iter()
            .find(|span| {
                span.name == "gateway call"
                    && span
                        .links
                        .iter()
                        .any(|link| link.span_context.span_id() == client.span_context.span_id())
            })
            .expect("no gateway call links to the client's span");
        assert_ne!(
            linked.span_context.trace_id(),
            client.span_context.trace_id(),
            "a plaintext client joined the gateway's trace"
        );
    }
}
