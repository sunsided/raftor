//! [`Client`]: calls grains from a process that is not a member, through gateways (issue
//! #125).
//!
//! A client hands out the same generated references as a node, without registering grain
//! types or linking their implementations, but it never activates a grain: every call goes
//! to a gateway. It keeps one
//! connection to one gateway, and moves to the next only when it cannot reach the one it
//! uses: a call once sent is never sent again, so it runs at most once. [`Client::call`]
//! calls any grain type with encoded arguments, registered or not. A one-way message
//! fails at once with [`CallError::Unavailable`], since a gateway answers only calls.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use raftor_activation::Config;
use raftor_activation::Host;
use raftor_activation::HostBuilder;
use raftor_activation::MemoryStorage;
use raftor_activation::Reference;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::remote::Remote;
use raftor_domain::remote::RemoteCall;
use raftor_rt::RuntimeRef;
use raftor_rt::TokioRuntime;
use raftor_transport::TraceContext;
use raftor_transport::gateway::ClientCall;
use raftor_transport::gateway::Gateway;
use raftor_transport::gateway::offer;
use raftor_transport::security::ClientSecurity;
use raftor_transport::security::host_of;
use raftor_transport::security::socket_of;

/// How long a client has to finish the TLS handshake and its hello, at the gateway and at
/// the client alike.
pub const SETUP_LIMIT: Duration = Duration::from_secs(10);

/// A process that calls grains through gateways, without being a member.
#[derive(Clone)]
pub struct Client {
    /// The grain references' host, which has no grain types and never activates anything.
    host: Arc<Host>,
}

impl Client {
    /// Start configuring a client of the gateways at `gateways` (`host:port`,
    /// `name@host:port` for a gateway whose certificate names `name`, or either as a
    /// multiaddr such as `/dns/gw/tcp/9200/tls/sni/gw`), protected by `security`. A
    /// gateway serves TCP only: a QUIC, Unix or malformed multiaddr counts as an
    /// unreachable gateway, and is logged as such.
    #[must_use]
    pub fn builder(gateways: Vec<String>, security: ClientSecurity) -> ClientBuilder {
        ClientBuilder {
            gateways,
            security,
            runtime: None,
            config: Config::default(),
        }
    }

    /// A reference to the grain with key `key` of the proxy's grain type.
    ///
    /// # Panics
    ///
    /// Panics for a `#[grain(local)]` type, whose calls never leave their node.
    #[must_use]
    pub fn get<R: Reference>(&self, key: impl Into<GrainKey>) -> R {
        assert!(
            !R::LOCAL,
            "grain type {} is local: no client can call it",
            R::GRAIN_TYPE.0
        );

        self.host.get(key)
    }

    /// Call `method` of grain `grain` with encoded `args`, as a caller built against
    /// `interface` at `version`, and return the encoded reply
    /// ([`crate::__private::wire::decode_reply`]), as [`crate::Node::call`] does on a
    /// member. The grain type need not be registered here, so this reaches grain types
    /// without a typed reference, such as WebAssembly grains. Must be called inside the
    /// runtime.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when no gateway can be reached, or the connection fails
    /// after the call was sent; [`CallError::Timeout`] once the call timeout runs out.
    /// Every other failure, such as the method's own error, is in the encoded reply.
    pub fn call(
        &self,
        grain: GrainId,
        interface: InterfaceId,
        version: u16,
        method: MethodId,
        args: Vec<u8>,
    ) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        self.host.call(RemoteCall {
            grain,
            interface,
            version,
            method,
            args,
            chain: raftor_domain::CallChain::root(),
            timeout: None,
        })
    }
}

/// [`Client::call`] as a tower service, so that tower's layers (timeouts, retries,
/// concurrency limits, tracing) can wrap a client's encoded calls (issue #223).
///
/// The call's `chain` is not sent: a gateway starts every client call on a root chain. Its
/// `timeout`, if set, shortens the client's call timeout, and `None` means that timeout.
/// The response is the encoded reply ([`crate::__private::wire::decode_reply`]). In method
/// syntax the inherent [`Client::call`] wins: call `Service::call(&mut client, call)`.
///
/// `poll_ready` is always ready: admission is decided per grain, at its activation's
/// mailbox, which fails fast with [`CallError::Unavailable`] when full, so a layer such as
/// `load_shed` never sees the service busy.
///
/// Retry only idempotent methods. A call that timed out, or whose connection failed after
/// it was sent, may already have run its turn, so a `retry` layer can run a method twice.
/// Prefer the call's own `timeout` to a tower `timeout` layer: the latter races the
/// client's deadline and fails with another error.
#[cfg(feature = "tower")]
impl tower_service::Service<RemoteCall> for Client {
    type Response = Vec<u8>;
    type Error = CallError;
    type Future = BoxFuture<'static, Result<Vec<u8>, CallError>>;

    /// Always ready: see the impl's docs.
    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), CallError>> {
        std::task::Poll::Ready(Ok(()))
    }

    /// Send `call` through a gateway, as [`Client::call`] does. Must be called inside the
    /// runtime.
    fn call(&mut self, call: RemoteCall) -> Self::Future {
        self.host.call(call)
    }
}

/// Configures a [`Client`].
pub struct ClientBuilder {
    /// The gateways, in the order the client tries them.
    gateways: Vec<String>,
    /// How connections to them are protected.
    security: ClientSecurity,
    /// Time and spawning; [`TokioRuntime`] unless set.
    runtime: Option<RuntimeRef>,
    /// The call timeout; the gateway shortens a longer one to its own.
    config: Config,
}

impl ClientBuilder {
    /// Use `runtime` for time and spawning.
    #[must_use]
    pub fn runtime(mut self, runtime: RuntimeRef) -> Self {
        self.runtime = Some(runtime);
        self
    }

    /// Use `config`; only its call timeout matters to a client.
    #[must_use]
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    /// Build the client. It connects to a gateway on its first call.
    #[must_use]
    pub fn build(self) -> Client {
        let runtime = self
            .runtime
            .unwrap_or_else(|| Arc::new(TokioRuntime::new()));
        let gateways = Gateways(Arc::new(Reach {
            addresses: self.gateways,
            security: self.security,
            runtime: Arc::clone(&runtime),
            next: tokio::sync::Mutex::new(0),
            connection: Mutex::new(None),
        }));
        // No grain types: every reference this host hands out goes to the gateways.
        let host = HostBuilder::new(runtime, Arc::new(MemoryStorage::new()))
            .config(self.config)
            .remote(Arc::new(gateways))
            .build();

        Client { host }
    }
}

/// Sends every call to a gateway.
struct Gateways(Arc<Reach>);

/// How a client reaches its gateways.
struct Reach {
    /// The gateways, in the order the client tries them.
    addresses: Vec<String>,
    /// How connections to them are protected.
    security: ClientSecurity,
    /// Time and spawning.
    runtime: RuntimeRef,
    /// The index of the gateway to try next. A lock held across the connecting, so that
    /// calls made at once open one connection.
    next: tokio::sync::Mutex<usize>,
    /// The connection in use; `None` until the next call opens one. A lock never held
    /// across an await, so that a call dropped mid-way can forget it at once.
    connection: Mutex<Option<raftor_transport::Client<Gateway>>>,
}

impl Reach {
    /// The connection in use, if any and still open: a gateway closes one left idle, and
    /// the next call then opens another rather than fail.
    fn current(&self) -> Option<raftor_transport::Client<Gateway>> {
        self.connection
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .filter(|connection| !connection.is_closed())
    }

    /// The connection in use; opens one, to the first gateway from the next on that can
    /// be reached, if there is none. Each gateway gets [`SETUP_LIMIT`] to answer, and the
    /// one after it is next before the attempt starts, so a call that gives up on a
    /// gateway that hangs leaves the next call to try another.
    async fn connection(&self) -> Result<raftor_transport::Client<Gateway>, CallError> {
        if let Some(connection) = self.current() {
            return Ok(connection);
        }

        let mut next = self.next.lock().await;
        if let Some(connection) = self.current() {
            // Another call opened one while this one waited.
            return Ok(connection);
        }

        for _ in 0..self.addresses.len() {
            let index = next.checked_rem(self.addresses.len()).unwrap_or_default();
            *next = index.wrapping_add(1);
            let Some(address) = self.addresses.get(index) else {
                continue;
            };
            let opened = tokio::select! {
                opened = self.open(address) => opened,
                () = self.runtime.sleep(SETUP_LIMIT) => {
                    Err(std::io::Error::from(std::io::ErrorKind::TimedOut))
                }
            };
            match opened {
                Ok(connection) => {
                    *next = index;
                    *self
                        .connection
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner) = Some(connection.clone());
                    return Ok(connection);
                }
                Err(error) => tracing::debug!(%address, %error, "gateway unreachable"),
            }
        }

        Err(CallError::Unavailable)
    }

    /// Connect to the gateway at `address`, protect the connection and exchange hellos.
    async fn open(&self, address: &str) -> std::io::Result<raftor_transport::Client<Gateway>> {
        let parsed;
        let address = if address.starts_with('/') {
            parsed = raftor_domain::multiaddr::parse_node(address)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
            if parsed.starts_with("quic:") || parsed.starts_with("unix:") {
                // A gateway serves TCP only.
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("{address} names no TCP gateway"),
                ));
            }
            parsed.as_str()
        } else {
            address
        };
        let stream = raftor_rt::net::TcpStream::connect(socket_of(address)).await?;
        let mut stream = self.security.connect(stream, host_of(address)).await?;
        offer(&mut stream).await?;

        Ok(raftor_transport::Client::new(stream, &*self.runtime))
    }

    /// Forget `connection` if it is still the one in use, so the next call opens another.
    fn forget(&self, connection: &raftor_transport::Client<Gateway>) {
        let mut held = self
            .connection
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if held.as_ref().is_some_and(|held| held.same(connection)) {
            *held = None;
        }
    }

    /// Send `call` to the gateway in use, and its reply back, within the call's timeout.
    /// A connection that fails, does not answer in time, or whose call is dropped before
    /// its answer, is forgotten, so a gateway that hangs after the hello does not keep the
    /// calls that follow.
    async fn deliver(&self, call: ClientCall) -> Result<Vec<u8>, CallError> {
        let timeout = call.timeout;
        let deadline = self.runtime.read().checked_add(timeout);
        let left = || {
            deadline.map_or(timeout, |deadline| {
                deadline.saturating_duration_since(self.runtime.read())
            })
        };
        let connection = tokio::select! {
            connection = self.connection() => connection?,
            () = self.runtime.sleep(left()) => return Err(CallError::Timeout),
        };

        let mut waiting = Unanswered {
            reach: self,
            connection: &connection,
            answered: false,
        };
        let reply = tokio::select! {
            reply = connection.exchange(call) => reply,
            () = self.runtime.sleep(left()) => Err(CallError::Timeout),
        };
        waiting.answered = reply.is_ok();

        reply
    }
}

/// A call sent on a connection and not answered yet. Dropped before its answer, by a
/// failure, a timeout or a caller that gave up, it forgets the connection.
struct Unanswered<'a> {
    /// The client's gateways.
    reach: &'a Reach,
    /// The connection the call went out on.
    connection: &'a raftor_transport::Client<Gateway>,
    /// Whether the answer came.
    answered: bool,
}

impl Drop for Unanswered<'_> {
    fn drop(&mut self) {
        if !self.answered {
            self.reach.forget(self.connection);
        }
    }
}

impl Remote for Gateways {
    fn is_remote(&self, _grain: &GrainId) -> bool {
        true
    }

    fn epoch(&self, _grain: &GrainId) -> Option<Epoch> {
        None
    }

    fn claim(&self, _grain: &GrainId) -> bool {
        false
    }

    fn carries_one_way(&self) -> bool {
        false
    }

    /// The call fails with [`CallError::Unavailable`] when no gateway can be reached, or
    /// when the connection fails after it was sent, since it may have run; with
    /// [`CallError::Timeout`] once its time runs out. A one-way message never gets here
    /// ([`Remote::carries_one_way`]).
    fn call(&self, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        let reach = Arc::clone(&self.0);
        let trace = raftor_telemetry::current_context().map(|context| TraceContext {
            trace_id: context.trace_id,
            span_id: context.span_id,
            flags: context.flags,
        });

        Box::pin(async move {
            let timeout = call.timeout.ok_or(CallError::Unavailable)?;
            let call = ClientCall {
                grain: call.grain,
                interface: call.interface,
                version: call.version,
                method: call.method,
                args: call.args,
                timeout,
                trace,
            };
            reach.deliver(call).await
        })
    }
}
