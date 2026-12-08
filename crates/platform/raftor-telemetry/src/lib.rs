//! Tracing setup for Raftor nodes (ADR 0012).
//!
//! Raftor's crates emit [`tracing`](https://docs.rs/tracing) spans and events: one span per
//! turn, with the grain id, grain type, method id and turn kind. [`init`] installs a
//! subscriber that prints them, filtered by the `RAFTOR_LOG` environment variable in
//! `EnvFilter` syntax (default `info`), for example `RAFTOR_LOG=raftor_activation=debug`.
//!
//! With the `otlp` feature, [`init`] also exports spans over OTLP/HTTP when
//! `OTEL_EXPORTER_OTLP_ENDPOINT` is set (for example `http://localhost:4318`), as service
//! `raftor`. `RAFTOR_TRACE` filters the exported spans apart from the printed ones; by
//! default it exports Raftor's turn and call spans, which are at debug level. A call that
//! crosses nodes carries its W3C trace context
//! ([`current_context`], [`follow`]), so the spans of both nodes form one trace.

#![forbid(unsafe_code)]

#[cfg(feature = "otlp")]
mod otlp;

use std::error::Error;

use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

/// The environment variable that holds the filter.
pub const FILTER_ENV: &str = "RAFTOR_LOG";

/// The W3C trace context of a span: what a call carries to another node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct W3cContext {
    /// The trace's id.
    pub trace_id: [u8; 16],
    /// The span's id.
    pub span_id: [u8; 8],
    /// The W3C trace flags, such as "sampled".
    pub flags: u8,
}

/// The installed telemetry. Dropping it flushes the spans not exported yet.
#[must_use = "dropping it stops the export"]
pub struct Telemetry {
    /// Exports spans, if OTLP is on.
    #[cfg(feature = "otlp")]
    provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
    /// Exports metrics, if OTLP is on.
    #[cfg(feature = "otlp")]
    meters: Option<opentelemetry_sdk::metrics::SdkMeterProvider>,
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        #[cfg(feature = "otlp")]
        if let Some(provider) = self.provider.take()
            && let Err(error) = provider.shutdown()
        {
            eprintln!("telemetry: flushing spans failed: {error}");
        }

        #[cfg(feature = "otlp")]
        if let Some(meters) = self.meters.take()
            && let Err(error) = meters.shutdown()
        {
            eprintln!("telemetry: flushing metrics failed: {error}");
        }
    }
}

/// Install a global subscriber that prints spans and events to stderr, filtered by
/// [`FILTER_ENV`], and exports them over OTLP if the `otlp` feature is on and
/// `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Then metrics are exported too, every 60 s and at
/// drop: call this before building the node, whose instruments bind to the meter provider
/// installed when it is built.
///
/// # Errors
///
/// Fails when [`FILTER_ENV`] holds an invalid filter, the OTLP exporter cannot be built,
/// or a global subscriber is already installed.
pub fn init() -> Result<Telemetry, Box<dyn Error + Send + Sync>> {
    #[cfg(feature = "otlp")]
    if std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_some() {
        let filters = otlp::filters()?;
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .build()?;
        let meters = otlp::meters()?;
        let mut telemetry = otlp::install(filters, otlp::batched(exporter))?;
        opentelemetry::global::set_meter_provider(meters.clone());
        telemetry.meters = Some(meters);
        return Ok(telemetry);
    }

    tracing_subscriber::registry()
        .with(filter()?)
        .with(print_layer())
        .try_init()?;

    Ok(Telemetry {
        #[cfg(feature = "otlp")]
        provider: None,
        #[cfg(feature = "otlp")]
        meters: None,
    })
}

/// The filter that [`FILTER_ENV`] holds, `info` by default.
fn filter() -> Result<EnvFilter, Box<dyn Error + Send + Sync>> {
    match std::env::var(FILTER_ENV) {
        Ok(directives) => Ok(EnvFilter::try_new(directives)?),
        Err(_) => Ok(EnvFilter::new("info")),
    }
}

#[cfg(feature = "otlp")]
pub use crate::otlp::TRACE_ENV;
#[cfg(feature = "otlp")]
pub use crate::otlp::init_with_exporter;

/// The trace context of the current span, if spans are exported and it has one.
#[must_use]
pub fn current_context() -> Option<W3cContext> {
    #[cfg(feature = "otlp")]
    return otlp::current_context();

    #[cfg(not(feature = "otlp"))]
    None
}

/// Make `span` a child of the remote span that `parent` names, so it joins that trace.
/// Does nothing when spans are not exported.
#[cfg_attr(
    not(feature = "otlp"),
    expect(unused_variables, reason = "without export there is no trace to join")
)]
pub fn follow(span: &tracing::Span, parent: W3cContext) {
    #[cfg(feature = "otlp")]
    otlp::follow(span, parent);
}

/// Link `span` to the span that `cause` names, without joining its trace: for work a
/// one-way message started, which its sender does not wait for (issue #200). Does nothing
/// when spans are not exported.
#[cfg_attr(
    not(feature = "otlp"),
    expect(unused_variables, reason = "without export there is no span to link")
)]
pub fn link(span: &tracing::Span, cause: W3cContext) {
    #[cfg(feature = "otlp")]
    otlp::link(span, cause);
}

/// The layer that prints events to stderr, coloured only when stderr is a terminal, so
/// that collected logs, such as a Kubernetes pod's, carry no escape codes.
fn print_layer<S>() -> tracing_subscriber::fmt::Layer<
    S,
    tracing_subscriber::fmt::format::DefaultFields,
    tracing_subscriber::fmt::format::Format,
    fn() -> std::io::Stderr,
> {
    let stderr: fn() -> std::io::Stderr = std::io::stderr;
    tracing_subscriber::fmt::layer()
        .with_writer(stderr)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
}

#[cfg(test)]
mod tests {
    //! Installation.

    use super::*;

    /// The first installation succeeds; a second one reports the existing subscriber.
    #[test]
    fn installs_once() {
        let first = init();
        assert!(first.is_ok());
        assert!(init().is_err());
    }
}
