//! [`Client`]: calls grains from a process that is not a member, through gateways (issue
//! #125).
//!
//! A client registers grain types as a node does and hands out the same generated
//! references, but it never activates a grain: every call goes to a gateway. It keeps one
//! connection to one gateway, and moves to the next only when it cannot reach the one it
//! uses: a call once sent is never sent again, so it runs at most once. A one-way message
//! fails at once with [`CallError::Unavailable`], since a gateway answers only calls.

use std::sync::Arc;

use raftor_activation::Config;
use raftor_activation::Grain;
use raftor_activation::Host;
use raftor_activation::HostBuilder;
use raftor_activation::MemoryStorage;
use raftor_activation::Reference;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::remote::Remote;
use raftor_domain::remote::RemoteCall;
use raftor_rt::RuntimeRef;
use raftor_rt::TokioRuntime;
use raftor_transport::gateway::ClientCall;
use raftor_transport::gateway::Gateway;
use raftor_transport::gateway::offer;
use raftor_transport::security::ClientSecurity;
use raftor_transport::security::host_of;
use raftor_transport::security::socket_of;

use crate::gateway::SETUP_LIMIT;

/// A process that calls grains through gateways, without being a member.
#[derive(Clone)]
pub struct Client {
    /// The grain references' host, which never activates anything.
    host: Arc<Host>,
}

impl Client {
    /// Start configuring a client of the gateways at `gateways` (`host:port`, or
    /// `name@host:port` for a gateway whose certificate names `name`), protected by
    /// `security`.
    #[must_use]
    pub fn builder(gateways: Vec<String>, security: ClientSecurity) -> ClientBuilder {
        ClientBuilder {
            gateways,
            security,
            runtime: None,
            config: Config::default(),
            grains: Vec::new(),
        }
    }

    /// A reference to the grain with key `key` of the proxy's grain type.
    ///
    /// # Panics
    ///
    /// Panics if the grain type was not registered with [`ClientBuilder::grain`].
    #[must_use]
    pub fn get<R: Reference>(&self, key: impl Into<GrainKey>) -> R {
        self.host.get(key)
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
    /// The grain types the client calls.
    grains: Vec<Box<dyn FnOnce(HostBuilder) -> HostBuilder>>,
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

    /// Call grains of type `G`.
    ///
    /// # Panics
    ///
    /// Panics for a `#[grain(local)]` type, whose calls never leave their node.
    #[must_use]
    pub fn grain<G: Grain>(mut self) -> Self {
        assert!(
            !G::LOCAL,
            "grain type {} is local: no client can call it",
            G::TYPE_ID.0
        );
        self.grains.push(Box::new(HostBuilder::grain::<G>));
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
            current: tokio::sync::Mutex::new(Current::default()),
        }));
        let builder = HostBuilder::new(runtime, Arc::new(MemoryStorage::new()))
            .config(self.config)
            .remote(Arc::new(gateways));
        let host = self
            .grains
            .into_iter()
            .fold(builder, |builder, register| register(builder))
            .build();

        Client { host }
    }
}

/// The gateway a client uses, and its connection.
#[derive(Default)]
struct Current {
    /// The index of the gateway in use.
    index: usize,
    /// Its connection; `None` until the next call opens one.
    connection: Option<raftor_transport::Client<Gateway>>,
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
    /// The gateway in use. A lock held across the connecting, so that calls made at once
    /// open one connection.
    current: tokio::sync::Mutex<Current>,
}

impl Reach {
    /// The connection to the gateway in use; opens one, to the first gateway from the one
    /// in use on that can be reached, if there is none. Each gateway gets [`SETUP_LIMIT`]
    /// to answer, and the next one is in use before the attempt starts, so a call that
    /// gives up on a gateway that hangs leaves the next call to try another.
    async fn connection(&self) -> Result<raftor_transport::Client<Gateway>, CallError> {
        let mut current = self.current.lock().await;
        if let Some(connection) = &current.connection {
            return Ok(connection.clone());
        }

        for _ in 0..self.addresses.len() {
            let index = current
                .index
                .checked_rem(self.addresses.len())
                .unwrap_or_default();
            current.index = index.wrapping_add(1);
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
                    *current = Current {
                        index,
                        connection: Some(connection.clone()),
                    };
                    return Ok(connection);
                }
                Err(error) => tracing::debug!(%address, %error, "gateway unreachable"),
            }
        }

        Err(CallError::Unavailable)
    }

    /// Connect to the gateway at `address`, protect the connection and exchange hellos.
    async fn open(&self, address: &str) -> std::io::Result<raftor_transport::Client<Gateway>> {
        let stream = raftor_rt::net::TcpStream::connect(socket_of(address)).await?;
        let mut stream = self.security.connect(stream, host_of(address)).await?;
        offer(&mut stream).await?;

        Ok(raftor_transport::Client::new(stream, &*self.runtime))
    }

    /// Forget `connection` if it is still the one in use, so the next call opens another.
    async fn forget(&self, connection: &raftor_transport::Client<Gateway>) {
        let mut current = self.current.lock().await;
        if current
            .connection
            .as_ref()
            .is_some_and(|held| held.same(connection))
        {
            current.connection = None;
        }
    }

    /// Send `call` to the gateway in use, and its reply back, within the call's timeout.
    /// A connection that fails or does not answer in time is forgotten, so a gateway that
    /// hangs after the hello does not keep the calls that follow.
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

        let reply = tokio::select! {
            reply = connection.exchange(call) => reply,
            () = self.runtime.sleep(left()) => Err(CallError::Timeout),
        };
        if reply.is_err() {
            self.forget(&connection).await;
        }

        reply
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

        Box::pin(async move {
            let timeout = call.timeout.ok_or(CallError::Unavailable)?;
            let call = ClientCall {
                grain: call.grain,
                interface: call.interface,
                version: call.version,
                method: call.method,
                args: call.args,
                timeout,
            };
            reach.deliver(call).await
        })
    }
}
