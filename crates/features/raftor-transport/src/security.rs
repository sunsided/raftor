//! Security modes (ADR 0009): how a connection is protected before the handshake runs.
//!
//! - [`Mode::Tls`], the default: Raftor runs mutual TLS with rustls (ring provider). Every
//!   node presents a certificate that the cluster's CA signed and accepts only peers that
//!   do the same. The files come from disk, as cert-manager provides them in Kubernetes.
//! - [`Mode::Mesh`]: plaintext, because a service mesh already runs mutual TLS between
//!   the pods. Only a setting that names it selects it.
//! - [`Mode::InsecureDev`]: plaintext for a single node on a developer machine; refused as
//!   soon as the cluster has more than one node.
//!
//! [`resolve`] turns the settings into a [`Security`] at startup and refuses the ones
//! above. A node never falls back to plaintext: `tls` without its files is an error.

use std::fmt;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use rustls::ClientConfig;
use rustls::RootCertStore;
use rustls::ServerConfig;
use rustls::client::verify_server_name;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::PrivateKeyDer;
use rustls::pki_types::ServerName;
use rustls::pki_types::UnixTime;
use rustls::pki_types::pem::PemObject as _;
use rustls::server::ParsedCertificate;
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::ClientCertVerifier;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::TlsConnector;

/// A connection's byte stream, plain or encrypted.
pub trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<S: AsyncRead + AsyncWrite + Send + Unpin> Stream for S {}

/// How connections are protected.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    /// Mutual TLS by Raftor. The default.
    #[default]
    Tls,
    /// Plaintext inside the pod; a service mesh encrypts between pods.
    Mesh,
    /// Plaintext on a single development node.
    InsecureDev,
}

impl FromStr for Mode {
    type Err = SecurityError;

    /// `tls`, `mesh` or `insecure_dev`.
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "tls" => Ok(Self::Tls),
            "mesh" => Ok(Self::Mesh),
            "insecure_dev" => Ok(Self::InsecureDev),
            other => Err(SecurityError::UnknownMode(other.to_owned())),
        }
    }
}

/// The PEM files of [`Mode::Tls`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsFiles {
    /// The cluster's CA certificate, which signs every node's certificate.
    pub ca: PathBuf,
    /// This node's certificate chain.
    pub cert: PathBuf,
    /// This node's private key.
    pub key: PathBuf,
}

/// What an operator configured.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    /// The mode; `None` means [`Mode::Tls`].
    pub mode: Option<Mode>,
    /// The files for [`Mode::Tls`].
    pub tls: Option<TlsFiles>,
    /// The CA that signs the certificates of clients, which call through a gateway
    /// (issue #125); needed for a gateway under [`Mode::Tls`].
    pub client_ca: Option<PathBuf>,
}

/// Why the settings cannot run.
#[derive(Debug)]
pub enum SecurityError {
    /// The mode name is none of `tls`, `mesh` and `insecure_dev`.
    UnknownMode(String),
    /// [`Mode::Tls`] is in force but its files are not configured.
    TlsFilesMissing,
    /// [`Mode::InsecureDev`] with more than one node.
    InsecureCluster {
        /// How many nodes the cluster has.
        nodes: usize,
    },
    /// A file could not be read or parsed, or rustls refused its content.
    Tls(String),
    /// A QUIC address under `mesh` or `insecure_dev`: QUIC has no plaintext, and Raftor
    /// does not run it with keys it was not given (issue #103).
    QuicNeedsTls,
    /// A gateway under [`Mode::Tls`] without the client CA.
    ClientCaMissing,
    /// A gateway under [`Mode::Mesh`], whose clients nothing would tell from members.
    GatewayUnderMesh,
}

impl fmt::Display for SecurityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownMode(name) => {
                write!(
                    f,
                    "unknown security mode {name:?}: use tls, mesh or insecure_dev"
                )
            }
            Self::TlsFilesMissing => f.write_str(
                "security mode tls needs a CA, a certificate and a key; choose mesh or \
                 insecure_dev explicitly to run without Raftor TLS",
            ),
            Self::InsecureCluster { nodes } => write!(
                f,
                "security mode insecure_dev runs a single node, this cluster has {nodes}"
            ),
            Self::Tls(reason) => write!(f, "TLS setup failed: {reason}"),
            Self::QuicNeedsTls => f.write_str(
                "QUIC addresses need security mode tls: QUIC always encrypts, with the \
                 node's certificate",
            ),
            Self::ClientCaMissing => {
                f.write_str("a gateway under security mode tls needs the client CA")
            }
            Self::GatewayUnderMesh => f.write_str(
                "a gateway cannot run under security mode mesh: nothing would tell its \
                 clients from members",
            ),
        }
    }
}

impl std::error::Error for SecurityError {}

/// Check `settings` for a cluster of `nodes` nodes and load what they need.
///
/// # Errors
///
/// [`SecurityError::TlsFilesMissing`] when TLS, the default, has no files;
/// [`SecurityError::InsecureCluster`] for `insecure_dev` with more than one node;
/// [`SecurityError::Tls`] when the files cannot be loaded.
pub fn resolve(settings: &Settings, nodes: usize) -> Result<Security, SecurityError> {
    match settings.mode.unwrap_or_default() {
        Mode::Tls => {
            let files = settings
                .tls
                .as_ref()
                .ok_or(SecurityError::TlsFilesMissing)?;
            Ok(Security::Tls(Tls::load(files)?))
        }
        Mode::InsecureDev if nodes > 1 => Err(SecurityError::InsecureCluster { nodes }),
        Mode::Mesh | Mode::InsecureDev => Ok(Security::Plain),
    }
}

/// Check `settings` for a gateway and load what it needs (issue #125).
///
/// # Errors
///
/// [`SecurityError::TlsFilesMissing`] or [`SecurityError::ClientCaMissing`] when TLS, the
/// default, lacks a file; [`SecurityError::GatewayUnderMesh`] under `mesh`;
/// [`SecurityError::Tls`] when the files cannot be loaded or the client CA signs members.
pub fn resolve_gateway(settings: &Settings) -> Result<GatewaySecurity, SecurityError> {
    match settings.mode.unwrap_or_default() {
        Mode::Tls => {
            let files = settings
                .tls
                .as_ref()
                .ok_or(SecurityError::TlsFilesMissing)?;
            let client_ca = settings
                .client_ca
                .as_ref()
                .ok_or(SecurityError::ClientCaMissing)?;
            GatewaySecurity::load(files, client_ca)
        }
        Mode::Mesh => Err(SecurityError::GatewayUnderMesh),
        Mode::InsecureDev => Ok(GatewaySecurity::Plain),
    }
}

/// How this node protects its connections, once [`resolve`]d.
#[derive(Clone)]
pub enum Security {
    /// Mutual TLS.
    Tls(Tls),
    /// No protection by Raftor.
    Plain,
}

impl Security {
    /// The TLS configurations for QUIC, `(client, server)`, which offer the ALPN
    /// protocol [`QUIC_ALPN`]; `None` without TLS.
    #[must_use]
    pub fn quic(&self) -> Option<(Arc<ClientConfig>, Arc<ServerConfig>)> {
        match self {
            Self::Tls(tls) => Some((Arc::clone(&tls.quic_client), Arc::clone(&tls.quic_server))),
            Self::Plain => None,
        }
    }

    /// Protect an outgoing `stream` to the node named `server`, which its certificate must
    /// name.
    ///
    /// # Errors
    ///
    /// Fails when `server` is no valid name or the TLS handshake fails, such as when the
    /// peer's certificate is not signed by the cluster's CA.
    pub async fn connect<S: Stream + 'static>(
        &self,
        stream: S,
        server: &str,
    ) -> io::Result<Box<dyn Stream>> {
        match self {
            Self::Plain => Ok(Box::new(stream)),
            Self::Tls(tls) => {
                let name = ServerName::try_from(server.to_owned())
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
                Ok(Box::new(tls.connector.connect(name, stream).await?))
            }
        }
    }

    /// Protect an incoming `stream`; the stream and who the peer proved to be.
    ///
    /// # Errors
    ///
    /// Fails when the TLS handshake fails, such as when the peer presents no certificate or
    /// one the cluster's CA did not sign.
    pub async fn accept<S: Stream + 'static>(
        &self,
        stream: S,
    ) -> io::Result<(Box<dyn Stream>, PeerIdentity)> {
        match self {
            Self::Plain => Ok((Box::new(stream), PeerIdentity::Unproven)),
            Self::Tls(tls) => {
                let stream = tls.acceptor.accept(stream).await?;
                let certificate = stream
                    .get_ref()
                    .1
                    .peer_certificates()
                    .and_then(<[_]>::first)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::PermissionDenied, "no client certificate")
                    })?
                    .clone()
                    .into_owned();
                Ok((Box::new(stream), PeerIdentity::Certificate(certificate)))
            }
        }
    }
}

/// Who the peer of an accepted connection proved to be.
#[derive(Clone, Debug)]
pub enum PeerIdentity {
    /// Nothing: Raftor does not protect the connection (`mesh`, `insecure_dev`). Any name
    /// is taken on trust.
    Unproven,
    /// The certificate the peer presented, which the cluster's CA signed.
    Certificate(CertificateDer<'static>),
}

impl PeerIdentity {
    /// Whether the peer may speak for the node at `address` (`host:port` or
    /// `[v6]:port`): its certificate names the host, as a DNS name or an IP address. An
    /// [`PeerIdentity::Unproven`] peer may speak for any.
    #[must_use]
    pub fn covers(&self, address: &str) -> bool {
        let Self::Certificate(certificate) = self else {
            return true;
        };

        let Ok(name) = ServerName::try_from(host_of(address)) else {
            return false;
        };
        ParsedCertificate::try_from(certificate)
            .is_ok_and(|parsed| verify_server_name(&parsed, &name).is_ok())
    }
}

/// The ALPN protocol of Raftor's QUIC connections.
pub const QUIC_ALPN: &[u8] = b"raftor";

/// The prefix of a QUIC address, `quic:host:port` (issue #103).
pub const QUIC: &str = "quic:";

/// The TLS name of a node at a Unix socket address (`unix:<path>`), whose path names no
/// host (ADR 0009).
pub const UNIX_SOCKET_HOST: &str = "localhost";

/// Where to connect for `address`: `host:port` itself, or the part after `name@`.
#[must_use]
pub fn socket_of(address: &str) -> &str {
    address
        .split_once('@')
        .map_or(address, |(_, socket)| socket)
}

/// The host part of `address`, `host:port` or `[v6]:port`; [`UNIX_SOCKET_HOST`] for a
/// Unix socket address, `unix:<path>`; `name` for `name@host:port`, a peer reached at
/// `host:port` whose certificate must name `name` (ADR 0009). A [`QUIC`] address has the
/// host of what follows the prefix.
#[must_use]
pub fn host_of(address: &str) -> &str {
    let address = address.strip_prefix(QUIC).unwrap_or(address);
    if address.starts_with("unix:") {
        return UNIX_SOCKET_HOST;
    }

    if let Some((name, _)) = address.split_once('@') {
        return name;
    }

    let host = address
        .rsplit_once(':')
        .map_or(address, |(host, _port)| host);
    host.trim_start_matches('[').trim_end_matches(']')
}

/// Mutual TLS, loaded from [`TlsFiles`].
#[derive(Clone)]
pub struct Tls {
    /// Protects outgoing connections.
    connector: TlsConnector,
    /// Protects incoming connections.
    acceptor: TlsAcceptor,
    /// The client side of QUIC connections: as `connector`'s, with [`QUIC_ALPN`].
    quic_client: Arc<ClientConfig>,
    /// The server side of QUIC connections: as `acceptor`'s, with [`QUIC_ALPN`].
    quic_server: Arc<ServerConfig>,
}

impl Tls {
    /// Load `files`: the CA becomes the only trust root, for servers and clients alike, and
    /// this node presents its certificate on both sides. The node's own certificate must
    /// pass the check its peers run, so a certificate paired with another cluster's CA
    /// fails here, at startup, and not on every connection later.
    ///
    /// # Errors
    ///
    /// [`SecurityError::Tls`] when a file cannot be read or parsed, rustls refuses it, or the
    /// CA did not sign the node's certificate.
    pub fn load(files: &TlsFiles) -> Result<Self, SecurityError> {
        let provider = Arc::new(ring_provider());
        let roots = Arc::new(roots(&files.ca)?);
        let chain = certificates(&files.cert)?;
        let key =
            PrivateKeyDer::from_pem_file(&files.key).map_err(|error| tls(&files.key, error))?;
        let verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
            .build()
            .map_err(|error| SecurityError::Tls(error.to_string()))?;
        signed_by_ca(verifier.as_ref(), &chain, files)?;

        let server = server_config(&provider, verifier, chain.clone(), key.clone_key())?;
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|error| SecurityError::Tls(error.to_string()))?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(|error| SecurityError::Tls(error.to_string()))?;

        let mut quic_client = client.clone();
        quic_client.alpn_protocols = vec![QUIC_ALPN.to_vec()];
        let mut quic_server = server.clone();
        quic_server.alpn_protocols = vec![QUIC_ALPN.to_vec()];

        Ok(Self {
            connector: TlsConnector::from(Arc::new(client)),
            acceptor: TlsAcceptor::from(Arc::new(server)),
            quic_client: Arc::new(quic_client),
            quic_server: Arc::new(quic_server),
        })
    }
}

/// How a gateway protects the connections of clients (issue #125): mutual TLS that trusts
/// only the client CA, so a member's certificate cannot open a client connection; or
/// nothing, under `insecure_dev`.
#[derive(Clone)]
pub enum GatewaySecurity {
    /// Mutual TLS with clients.
    Tls(TlsAcceptor),
    /// No protection by Raftor.
    Plain,
}

impl GatewaySecurity {
    /// The gateway side for a node with `files`, which presents its own certificate and
    /// accepts clients whose certificate the CA in `client_ca` signed. The client CA must
    /// not be the members' CA: the node's own certificate must fail the client check, or
    /// any member could call as a client, and any client be taken for a member.
    ///
    /// # Errors
    ///
    /// [`SecurityError::Tls`] when a file cannot be read or parsed, rustls refuses it, or
    /// the client CA accepts the node's own certificate.
    pub fn load(files: &TlsFiles, client_ca: &Path) -> Result<Self, SecurityError> {
        let provider = Arc::new(ring_provider());
        let clients = Arc::new(roots(client_ca)?);
        let chain = certificates(&files.cert)?;
        let key =
            PrivateKeyDer::from_pem_file(&files.key).map_err(|error| tls(&files.key, error))?;
        let verifier = WebPkiClientVerifier::builder_with_provider(clients, provider.clone())
            .build()
            .map_err(|error| SecurityError::Tls(error.to_string()))?;
        if signed_by_ca(verifier.as_ref(), &chain, files).is_ok() {
            return Err(SecurityError::Tls(format!(
                "{} also signs member certificates: clients need a CA of their own",
                client_ca.display()
            )));
        }

        let server = server_config(&provider, verifier, chain, key)?;
        Ok(Self::Tls(TlsAcceptor::from(Arc::new(server))))
    }

    /// Protect an incoming client `stream`.
    ///
    /// # Errors
    ///
    /// Fails when the TLS handshake fails, such as when the client presents no certificate
    /// or one the client CA did not sign.
    pub async fn accept<S: Stream + 'static>(&self, stream: S) -> io::Result<Box<dyn Stream>> {
        match self {
            Self::Plain => Ok(Box::new(stream)),
            Self::Tls(acceptor) => Ok(Box::new(acceptor.accept(stream).await?)),
        }
    }
}

/// How a client protects its connections to gateways (issue #125): mutual TLS, trusting
/// the cluster's CA for the gateways and presenting a certificate of the client CA; or
/// nothing, for a gateway under `insecure_dev`.
#[derive(Clone)]
pub enum ClientSecurity {
    /// Mutual TLS with gateways.
    Tls(TlsConnector),
    /// No protection by Raftor.
    Plain,
}

impl ClientSecurity {
    /// The client side with `files`: `ca` is the cluster's CA, which signed the gateways'
    /// certificates, and `cert` and `key` the client's own, which the client CA signed.
    ///
    /// # Errors
    ///
    /// [`SecurityError::Tls`] when a file cannot be read or parsed, or rustls refuses it.
    pub fn load(files: &TlsFiles) -> Result<Self, SecurityError> {
        let provider = Arc::new(ring_provider());
        let roots = Arc::new(roots(&files.ca)?);
        let chain = certificates(&files.cert)?;
        let key =
            PrivateKeyDer::from_pem_file(&files.key).map_err(|error| tls(&files.key, error))?;
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|error| SecurityError::Tls(error.to_string()))?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(|error| SecurityError::Tls(error.to_string()))?;

        Ok(Self::Tls(TlsConnector::from(Arc::new(client))))
    }

    /// Protect an outgoing `stream` to the gateway named `server`, which its certificate
    /// must name.
    ///
    /// # Errors
    ///
    /// Fails when `server` is no valid name or the TLS handshake fails, such as when the
    /// gateway's certificate is not signed by the cluster's CA.
    pub async fn connect<S: Stream + 'static>(
        &self,
        stream: S,
        server: &str,
    ) -> io::Result<Box<dyn Stream>> {
        match self {
            Self::Plain => Ok(Box::new(stream)),
            Self::Tls(connector) => {
                let name = ServerName::try_from(server.to_owned())
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
                Ok(Box::new(connector.connect(name, stream).await?))
            }
        }
    }
}

/// rustls' *ring* provider (ADR 0009, amended 2026-12-04: ring rather than aws-lc-rs).
#[expect(
    deprecated,
    reason = "ring lacks post-quantum key exchange, which rustls 0.23.48 flags; ADR 0009 \
              chose ring for its plain build, and aws-lc-rs may come later as a feature"
)]
fn ring_provider() -> CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// Whether `verifier` accepts this node's own `chain`, as every peer's verifier must.
///
/// Reads the wall clock for the validity period, as rustls does in every handshake.
fn signed_by_ca(
    verifier: &dyn ClientCertVerifier,
    chain: &[CertificateDer<'static>],
    files: &TlsFiles,
) -> Result<(), SecurityError> {
    let (end_entity, intermediates) = chain.split_first().ok_or_else(|| {
        SecurityError::Tls(format!("{} holds no certificate", files.cert.display()))
    })?;
    verifier
        .verify_client_cert(end_entity, intermediates, UnixTime::now())
        .map_err(|error| {
            SecurityError::Tls(format!(
                "{} does not pass the check of {}: {error}",
                files.cert.display(),
                files.ca.display()
            ))
        })?;

    Ok(())
}

/// The server side: presents `chain` and `key`, and requires a client certificate that
/// `verifier` accepts.
fn server_config(
    provider: &Arc<CryptoProvider>,
    verifier: Arc<dyn ClientCertVerifier>,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<ServerConfig, SecurityError> {
    ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|error| SecurityError::Tls(error.to_string()))?
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)
        .map_err(|error| SecurityError::Tls(error.to_string()))
}

/// The certificates in the PEM file at `path`, as trust roots.
fn roots(path: &Path) -> Result<RootCertStore, SecurityError> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(path)? {
        roots.add(certificate).map_err(|error| tls(path, error))?;
    }

    Ok(roots)
}

/// The certificates in the PEM file at `path`; at least one.
fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, SecurityError> {
    let certificates = CertificateDer::pem_file_iter(path)
        .map_err(|error| tls(path, error))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| tls(path, error))?;
    if certificates.is_empty() {
        return Err(SecurityError::Tls(format!(
            "{} holds no certificate",
            path.display()
        )));
    }

    Ok(certificates)
}

/// A [`SecurityError::Tls`] about the file at `path`.
fn tls(path: &Path, error: impl fmt::Display) -> SecurityError {
    SecurityError::Tls(format!("{}: {error}", path.display()))
}
