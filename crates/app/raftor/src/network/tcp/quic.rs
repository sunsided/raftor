//! QUIC connections for `quic:host:port` addresses (issue #103, ADR 0009).
//!
//! QUIC brings its own TLS 1.3, so a QUIC connection is protected by the time it opens:
//! with the node's [`Security::quic`] configurations, which present the same certificate
//! and trust the same CA as TCP does. A connection's first bidirectional stream carries
//! the handshake, and then cluster traffic as a TCP connection's byte stream does. Grain
//! calls each take a stream of their own after it ([`Streams`]), so a lost packet holds
//! up one call, not every call behind it.

use std::io;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::sync::Arc;

use raftor_domain::BoxFuture;
use raftor_rt::net::quinn;
use raftor_rt::net::quinn::crypto::rustls::QuicClientConfig;
use raftor_rt::net::quinn::crypto::rustls::QuicServerConfig;
use raftor_rt::net::quinn::rustls::pki_types::CertificateDer;
use raftor_transport::MAX_IN_FLIGHT;
use raftor_transport::Streams;
use raftor_transport::security::PeerIdentity;
use raftor_transport::security::Security;
use raftor_transport::security::SecurityError;
use raftor_transport::security::Stream;

use super::socket::Connected;

/// The streams of one QUIC connection; the connection stays open while it is held.
struct Connection(quinn::Connection);

impl Streams for Connection {
    fn open(&self) -> BoxFuture<'static, io::Result<Box<dyn Stream>>> {
        let connection = self.0.clone();
        Box::pin(async move {
            let (send, receive) = connection.open_bi().await?;
            let stream: Box<dyn Stream> = Box::new(tokio::io::join(receive, send));
            Ok(stream)
        })
    }

    fn accept(&self) -> BoxFuture<'static, io::Result<Option<Box<dyn Stream>>>> {
        let connection = self.0.clone();
        Box::pin(async move {
            match connection.accept_bi().await {
                Ok((send, receive)) => {
                    let stream: Box<dyn Stream> = Box::new(tokio::io::join(receive, send));
                    Ok(Some(stream))
                }
                // Closed on purpose, by either side: no more streams. A timeout, a reset
                // or a protocol error is a failure.
                Err(
                    quinn::ConnectionError::ApplicationClosed(_)
                    | quinn::ConnectionError::ConnectionClosed(_)
                    | quinn::ConnectionError::LocallyClosed,
                ) => Ok(None),
                Err(error) => Err(error.into()),
            }
        })
    }
}

/// A QUIC endpoint that accepts connections once [`Bound::serve_with`] gave it TLS.
pub struct Bound {
    /// The endpoint, on its own UDP socket.
    endpoint: quinn::Endpoint,
}

impl Bound {
    /// Bind a UDP socket at `address`, `host:port`, for an endpoint that accepts nothing
    /// until [`Bound::serve_with`].
    ///
    /// # Errors
    ///
    /// What resolving `address` or binding fails with.
    pub(super) async fn bind(address: &str) -> io::Result<Self> {
        let endpoint = quinn::Endpoint::client(socket_addr(address).await?)?;
        Ok(Self { endpoint })
    }

    /// The UDP port the endpoint took.
    ///
    /// # Errors
    ///
    /// What reading the socket's address fails with.
    pub(super) fn port(&self) -> io::Result<u16> {
        Ok(self.endpoint.local_addr()?.port())
    }

    /// Accept connections protected by `security`.
    ///
    /// # Errors
    ///
    /// [`SecurityError::QuicNeedsTls`] without TLS; [`SecurityError::Tls`] when quinn
    /// refuses the TLS configuration.
    pub(super) fn serve_with(&self, security: &Security) -> Result<(), SecurityError> {
        let (_, server) = security.quic().ok_or(SecurityError::QuicNeedsTls)?;
        let server = QuicServerConfig::try_from(server)
            .map_err(|error| SecurityError::Tls(error.to_string()))?;
        let mut config = quinn::ServerConfig::with_crypto(Arc::new(server));
        let streams = quinn::VarInt::try_from(MAX_IN_FLIGHT)
            .map_err(|error| SecurityError::Tls(error.to_string()))?;
        // As many grain calls at once as one TCP connection serves.
        Arc::get_mut(&mut config.transport)
            .ok_or_else(|| SecurityError::Tls("the transport config is shared".to_owned()))?
            .max_concurrent_bidi_streams(streams);
        self.endpoint.set_server_config(Some(config));
        Ok(())
    }

    /// The next connection attempt, not yet past its TLS handshake, which
    /// [`accept`] runs.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::NotConnected`] once the endpoint is closed.
    pub(super) async fn incoming(&self) -> io::Result<quinn::Incoming> {
        self.endpoint.accept().await.ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotConnected, "the QUIC endpoint is closed")
        })
    }
}

/// Complete the connection attempt `incoming`: its TLS handshake, then the stream the
/// peer opens; that stream, the certificate the peer presented, and the connection's
/// further streams.
///
/// # Errors
///
/// What the handshake fails with, such as a certificate the cluster's CA did not sign, or
/// [`io::ErrorKind::PermissionDenied`] when the peer presented none.
pub(super) async fn accept(
    incoming: quinn::Incoming,
) -> io::Result<(Box<dyn Stream>, PeerIdentity, Option<Arc<dyn Streams>>)> {
    let connection = incoming.await?;
    let certificate = connection
        .peer_identity()
        .and_then(|identity| identity.downcast::<Vec<CertificateDer<'static>>>().ok())
        .and_then(|chain| chain.into_iter().next())
        .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, "no client certificate"))?;
    let (send, receive) = connection.accept_bi().await?;

    Ok((
        Box::new(tokio::io::join(receive, send)),
        PeerIdentity::Certificate(certificate),
        Some(Arc::new(Connection(connection))),
    ))
}

/// Connect to `socket`, `host:port`, whose certificate must name `host`, and open the
/// connection's first stream.
///
/// # Errors
///
/// [`io::ErrorKind::InvalidInput`] without TLS or for an invalid `host`; otherwise what
/// resolving, binding or the handshake fail with.
pub(super) async fn connect(
    socket: &str,
    host: &str,
    security: &Security,
) -> io::Result<Connected> {
    let (client, _) = security
        .quic()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, SecurityError::QuicNeedsTls))?;
    let client = QuicClientConfig::try_from(client).map_err(io::Error::other)?;
    let target = socket_addr(socket).await?;
    let any: SocketAddr = if target.is_ipv4() {
        (Ipv4Addr::UNSPECIFIED, 0).into()
    } else {
        (Ipv6Addr::UNSPECIFIED, 0).into()
    };
    // shortcut: one endpoint, and so one UDP socket, per connection; share one per node
    // once streams per call (#103) make connections few and long-lived anyway.
    let endpoint = quinn::Endpoint::client(any)?;
    let mut config = quinn::ClientConfig::new(Arc::new(client));
    config.transport_config(Arc::new(keep_alive()));
    let connection = endpoint
        .connect_with(config, target, host)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?
        .await?;
    let (send, receive) = connection.open_bi().await?;

    Ok(Connected {
        stream: Box::new(tokio::io::join(receive, send)),
        streams: Some(Arc::new(Connection(connection))),
    })
}

/// How often a client pings an idle connection: well within quinn's idle timeout of 30 s,
/// so a connection kept for later calls does not time out between them, as an idle TCP
/// connection does not either.
const KEEP_ALIVE: std::time::Duration = std::time::Duration::from_secs(10);

/// The transport settings of client connections: quinn's defaults, with [`KEEP_ALIVE`].
fn keep_alive() -> quinn::TransportConfig {
    let mut transport = quinn::TransportConfig::default();
    transport.keep_alive_interval(Some(KEEP_ALIVE));
    transport
}

/// The socket address of `address`, `host:port` or `[v6]:port`: parsed, or resolved
/// through DNS, taking the first answer.
///
/// # Errors
///
/// [`io::ErrorKind::InvalidInput`] without a port; otherwise what resolving fails with.
async fn socket_addr(address: &str) -> io::Result<SocketAddr> {
    if let Ok(parsed) = address.parse() {
        return Ok(parsed);
    }

    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "a QUIC address needs host:port",
        )
    };
    let (host, port) = address.rsplit_once(':').ok_or_else(invalid)?;
    let port: u16 = port.parse().map_err(|_| invalid())?;
    let ip = raftor_rt::resolve(host.to_owned())
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "the host has no address"))?;

    Ok(SocketAddr::new(ip, port))
}
