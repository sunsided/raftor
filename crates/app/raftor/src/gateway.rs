//! The gateway (issue #125): a node serves clients that are not members on a listener of
//! its own, and routes their calls as it routes its own.
//!
//! Nothing a client sends reaches the members' traffic: the gateway accepts only its own
//! hello ([`raftor_transport::gateway`]), and runs each call through the node's
//! [`Outbound`], the path a call made on the node takes, with a fresh call chain and at most
//! the node's call timeout. Its bounds:
//!
//! - at most [`CLIENTS_SETTING_UP`] connections in their TLS handshake and hello at once,
//!   each for at most [`SETUP_LIMIT`]; one past it is closed at once;
//! - at most [`MAX_CLIENTS`] connections past their hello at once; one past it is closed
//!   once its hello is done, so connections that never finish one cannot take the slots;
//! - at most [`CLIENT_IN_FLIGHT`] calls in flight per connection; past it the gateway stops
//!   reading that connection until a call ends;
//! - a connection with no call in flight that sends no whole frame for [`CLIENT_IDLE_LIMIT`]
//!   is closed; the client opens a new one for its next call;
//! - a frame of at most [`MAX_FRAME`](raftor_transport::MAX_FRAME) bytes.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use raftor_activation::wire::encode_failure;
use raftor_domain::BoxFuture;
use raftor_domain::CallChain;
use raftor_domain::CallError;
use raftor_domain::control::ControlView;
use raftor_domain::remote::Remote as _;
use raftor_domain::remote::RemoteCall;
use raftor_routing::Outbound;
use raftor_rt::RuntimeRef;
use raftor_rt::net::TcpListener;
use raftor_telemetry::W3cContext;
use raftor_transport::Serves;
use raftor_transport::gateway::ClientCall;
use raftor_transport::gateway::Gateway;
use raftor_transport::gateway::admit;
use raftor_transport::security::GatewaySecurity;
use raftor_transport::security::Stream;
use raftor_transport::serve_exchange;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tracing::Instrument as _;

use crate::client::SETUP_LIMIT;

/// The most client connections a gateway serves at once.
pub const MAX_CLIENTS: usize = 256;

/// The most calls in flight on one client connection.
pub const CLIENT_IN_FLIGHT: usize = 64;

/// The most client connections in their TLS handshake and hello at once.
pub const CLIENTS_SETTING_UP: usize = 64;

/// How long a client connection with no call in flight may send no whole frame before the
/// gateway closes it. Its clients poll a session at least every
/// [`POLL_WAIT`](crate::session::POLL_WAIT), so a live one stays well inside it.
pub const CLIENT_IDLE_LIMIT: Duration = Duration::from_secs(300);

/// What a gateway needs of its node.
#[derive(Clone)]
pub(crate) struct Routes {
    /// Sends calls to their grains, as the node's own calls go.
    pub(crate) outbound: Arc<Outbound>,
    /// The node's call timeout, which bounds a client's.
    pub(crate) call_timeout: Duration,
    /// Time and spawning.
    pub(crate) runtime: RuntimeRef,
    /// The control state, for the Cluster Id.
    pub(crate) view: Arc<dyn ControlView>,
}

/// Serve the clients that connect to `listener`, protected by `security`, with `routes`,
/// for as long as the listener accepts. Dropping the returned future stops the gateway:
/// every client connection closes with it, so its clients move to another gateway.
pub(crate) async fn serve(listener: TcpListener, routes: Routes, security: GatewaySecurity) {
    let slots = Slots {
        setting_up: Arc::new(Semaphore::new(CLIENTS_SETTING_UP)),
        clients: Arc::new(Semaphore::new(MAX_CLIENTS)),
    };
    // Held, never sent on: its drop, with this future's, ends every connection.
    let (_serving, stopped) = tokio::sync::watch::channel(());
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                tracing::debug!(%error, "a client connection failed to open");
                continue;
            }
        };
        let Ok(setting_up) = Arc::clone(&slots.setting_up).try_acquire_owned() else {
            tracing::warn!(
                limit = CLIENTS_SETTING_UP,
                "too many clients setting up, connection closed"
            );
            continue;
        };

        let (routes, security) = (routes.clone(), security.clone());
        let (mut stopped, clients) = (stopped.clone(), Arc::clone(&slots.clients));
        let runtime = Arc::clone(&routes.runtime);
        runtime.spawn(Box::pin(async move {
            tokio::select! {
                served = serve_client(stream, routes, &security, setting_up, &clients) => {
                    if let Err(error) = served {
                        tracing::debug!(%error, "a client connection ended");
                    }
                }
                _ = stopped.changed() => tracing::debug!("the gateway stopped"),
            }
        }));
    }
}

/// The bounds a gateway's connections share.
struct Slots {
    /// One per connection in its TLS handshake and hello.
    setting_up: Arc<Semaphore>,
    /// One per connection past its hello.
    clients: Arc<Semaphore>,
}

/// Serve one client on `stream`: protect it and exchange hellos, holding `setting_up`,
/// then take a slot of `clients` and answer its calls.
async fn serve_client(
    stream: raftor_rt::net::TcpStream,
    routes: Routes,
    security: &GatewaySecurity,
    setting_up: OwnedSemaphorePermit,
    clients: &Arc<Semaphore>,
) -> io::Result<()> {
    let runtime = Arc::clone(&routes.runtime);
    let setup = set_up(stream, &routes, security);
    let stream = tokio::select! {
        stream = setup => stream?,
        () = runtime.sleep(SETUP_LIMIT) => {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "client setup took too long"));
        }
    };
    drop(setting_up);
    let Ok(_client) = Arc::clone(clients).try_acquire_owned() else {
        tracing::warn!(limit = MAX_CLIENTS, "too many clients, connection closed");
        return Ok(());
    };

    // A client with a certificate the gateway checked may join its calls to the client's
    // trace; an unchecked one only links to it, so it cannot write into others' traces.
    let trusted = matches!(security, GatewaySecurity::Tls(_));
    let serves: Serves<Gateway> = Arc::new(move |call| answer(routes.clone(), call, trusted));
    let idle = Some(CLIENT_IDLE_LIMIT);
    serve_exchange::<Gateway, _>(stream, serves, &*runtime, CLIENT_IN_FLIGHT, idle).await
}

/// Protect `stream` with `security` and exchange hellos, as the gateway of the cluster
/// `routes` belongs to.
async fn set_up(
    stream: raftor_rt::net::TcpStream,
    routes: &Routes,
    security: &GatewaySecurity,
) -> io::Result<Box<dyn Stream>> {
    let mut stream = security.accept(stream).await?;
    let cluster = routes.view.current().cluster_id().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotConnected,
            "the cluster is not founded yet",
        )
    })?;
    admit(&mut stream, cluster).await?;

    Ok(stream)
}

/// Run `call` through `routes` and encode its reply: at most for the node's call timeout,
/// with a call chain of its own. A call without time left fails with
/// [`CallError::Timeout`].
///
/// The call runs in a `gateway call` span. With the client's trace context, the span joins
/// the client's trace when the client is `trusted`, and links to it otherwise (issue
/// #198).
fn answer(routes: Routes, call: ClientCall, trusted: bool) -> BoxFuture<'static, Vec<u8>> {
    let span = tracing::debug_span!("gateway call", grain = %call.grain);
    if let Some(trace) = call.trace {
        let context = W3cContext {
            trace_id: trace.trace_id,
            span_id: trace.span_id,
            flags: trace.flags,
        };
        if trusted {
            raftor_telemetry::follow(&span, context);
        } else {
            raftor_telemetry::link(&span, context);
        }
    }

    Box::pin(answer_in(routes, call).instrument(span))
}

/// [`answer`], inside its span.
fn answer_in(routes: Routes, call: ClientCall) -> BoxFuture<'static, Vec<u8>> {
    Box::pin(async move {
        let timeout = call.timeout.min(routes.call_timeout);
        if timeout.is_zero() {
            return encode_failure(CallError::Timeout);
        }

        let remote = RemoteCall {
            grain: call.grain,
            interface: call.interface,
            version: call.version,
            method: call.method,
            args: call.args,
            chain: CallChain::root(),
            timeout: Some(timeout),
        };
        tokio::select! {
            reply = routes.outbound.call(remote) => reply.unwrap_or_else(encode_failure),
            () = routes.runtime.sleep(timeout) => encode_failure(CallError::Timeout),
        }
    })
}
