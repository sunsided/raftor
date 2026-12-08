//! OTLP export through `tracing-opentelemetry`, and the W3C context of spans.

use std::error::Error;

use opentelemetry::Context;
use opentelemetry::trace::SpanContext;
use opentelemetry::trace::SpanId;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::TraceFlags;
use opentelemetry::trace::TraceId;
use opentelemetry::trace::TraceState;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::trace::SpanExporter;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

use crate::Telemetry;
use crate::W3cContext;

/// The service name that exported spans carry.
const SERVICE: &str = "raftor";

/// A provider that exports through `exporter` in batches, off the calling thread.
pub(crate) fn batched(exporter: impl SpanExporter + 'static) -> SdkTracerProvider {
    SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(Resource::builder().with_service_name(SERVICE).build())
        .build()
}

/// Install a global subscriber that prints as [`crate::init`] does and exports through
/// `exporter` at once, span by span, such as an in-memory exporter in tests.
///
/// # Errors
///
/// Fails when [`crate::FILTER_ENV`] holds an invalid filter, or a global subscriber is already
/// installed.
pub fn init_with_exporter(
    exporter: impl SpanExporter + 'static,
) -> Result<Telemetry, Box<dyn Error + Send + Sync>> {
    let filters = filters()?;
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter)
        .with_resource(Resource::builder().with_service_name(SERVICE).build())
        .build();
    install(filters, provider)
}

/// A meter provider that exports over OTLP/HTTP every 60 s. The caller installs it as the
/// global one once the subscriber is in place.
pub(crate) fn meters() -> Result<SdkMeterProvider, Box<dyn Error + Send + Sync>> {
    let exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_http()
        .build()?;
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter)
        .with_resource(Resource::builder().with_service_name(SERVICE).build())
        .build();

    Ok(provider)
}

/// The filters of printed and of exported spans, read before any exporter starts, so a bad
/// value fails before the SDK spawns its threads.
pub(crate) fn filters() -> Result<(EnvFilter, EnvFilter), Box<dyn Error + Send + Sync>> {
    Ok((crate::filter()?, trace_filter()?))
}

/// Install a global subscriber that prints to stderr what the first of `filters` lets
/// through, and exports through `provider` what the second lets through.
pub(crate) fn install(
    (filter, trace_filter): (EnvFilter, EnvFilter),
    provider: SdkTracerProvider,
) -> Result<Telemetry, Box<dyn Error + Send + Sync>> {
    let tracer = provider.tracer(SERVICE);
    let print = crate::print_layer().with_filter(filter);
    let export = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_filter(trace_filter);
    tracing_subscriber::registry()
        .with(print)
        .with(export)
        .try_init()?;

    Ok(Telemetry {
        provider: Some(provider),
        meters: None,
    })
}

/// The filter of exported spans, from [`TRACE_ENV`]: by default Raftor's turn and call
/// spans, which are at debug level, and everything else at info.
fn trace_filter() -> Result<EnvFilter, Box<dyn Error + Send + Sync>> {
    match std::env::var(TRACE_ENV) {
        Ok(directives) => Ok(EnvFilter::try_new(directives)?),
        Err(_) => Ok(EnvFilter::new(TRACE_DEFAULT)),
    }
}

/// The environment variable that filters exported spans, apart from the printed ones.
pub const TRACE_ENV: &str = "RAFTOR_TRACE";

/// The filter of exported spans when [`TRACE_ENV`] is not set. A target matches by prefix,
/// so `raftor` covers every Raftor crate.
const TRACE_DEFAULT: &str = "info,raftor=debug";

/// The trace context of the current span, if it has a valid one.
pub(crate) fn current_context() -> Option<W3cContext> {
    let context = tracing::Span::current().context();
    let span = context.span();
    let span = span.span_context();
    span.is_valid().then(|| W3cContext {
        trace_id: span.trace_id().to_bytes(),
        span_id: span.span_id().to_bytes(),
        flags: span.trace_flags().to_u8(),
    })
}

/// Make `span` a child of the remote span `parent`.
pub(crate) fn follow(span: &tracing::Span, parent: W3cContext) {
    if let Err(error) = span.set_parent(Context::new().with_remote_span_context(remote(parent))) {
        tracing::debug!(%error, "the span did not join the caller's trace");
    }
}

/// See [`crate::link`].
pub(crate) fn link(span: &tracing::Span, cause: W3cContext) {
    span.add_link(remote(cause));
}

/// The span context that `context` names. The context comes from another task or node,
/// so the span context is remote.
fn remote(context: W3cContext) -> SpanContext {
    SpanContext::new(
        TraceId::from_bytes(context.trace_id),
        SpanId::from_bytes(context.span_id),
        TraceFlags::new(context.flags),
        true,
        TraceState::default(),
    )
}
