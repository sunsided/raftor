//! The sockets a [`TcpNetwork`](super::TcpNetwork) listens on and dials: TCP for a
//! `host:port` address, a Unix domain socket for `unix:<path>` (issue #102, ADR 0009).
//!
//! A Unix socket lets several nodes share one host without taking a port each. Unix
//! sockets exist on Unix platforms only; elsewhere a `unix:` address fails with
//! [`io::ErrorKind::Unsupported`].

use std::io;

use raftor_rt::net::TcpListener;
use raftor_rt::net::TcpStream;
use raftor_transport::security::Stream;

/// The prefix of a Unix socket address, before the socket's path.
const UNIX: &str = "unix:";

/// Where a [`TcpNetwork`](super::TcpNetwork) accepts connections: a TCP port, or a Unix
/// socket, whose file is removed when the listener is dropped.
pub enum Listener {
    /// A TCP port.
    Tcp(TcpListener),
    /// A Unix domain socket.
    #[cfg(unix)]
    Unix(unix::Bound),
}

impl Listener {
    /// Listen on `address`: `host:port`, or `unix:<path>`.
    ///
    /// A socket file left behind by a node that is gone is replaced. A socket that a live
    /// node listens on, or a path that is not a socket, is left alone.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::AddrInUse`] when another listener has the address;
    /// [`io::ErrorKind::Unsupported`] for a `unix:` address off Unix; otherwise what
    /// binding fails with.
    pub async fn bind(address: &str) -> io::Result<Self> {
        match address.strip_prefix(UNIX) {
            #[cfg(unix)]
            Some(path) => Ok(Self::Unix(unix::Bound::bind(path).await?)),
            #[cfg(not(unix))]
            Some(_) => Err(unsupported()),
            None => Ok(Self::Tcp(TcpListener::bind(address).await?)),
        }
    }

    /// The TCP port the listener took, as when it was bound to port 0; `None` for a Unix
    /// socket.
    ///
    /// # Errors
    ///
    /// What reading the socket's address fails with.
    pub fn port(&self) -> io::Result<Option<u16>> {
        match self {
            Self::Tcp(listener) => Ok(Some(listener.local_addr()?.port())),
            #[cfg(unix)]
            Self::Unix(_) => Ok(None),
        }
    }

    /// The next connection.
    ///
    /// # Errors
    ///
    /// What accepting fails with, such as running out of file descriptors.
    pub(super) async fn accept(&self) -> io::Result<Box<dyn Stream>> {
        match self {
            Self::Tcp(listener) => {
                let (stream, _) = listener.accept().await?;
                stream.set_nodelay(true)?;
                Ok(Box::new(stream))
            }
            #[cfg(unix)]
            Self::Unix(bound) => Ok(Box::new(bound.accept().await?)),
        }
    }
}

impl From<TcpListener> for Listener {
    fn from(listener: TcpListener) -> Self {
        Self::Tcp(listener)
    }
}

/// Connect to `address`: `host:port`, or `unix:<path>`.
///
/// # Errors
///
/// [`io::ErrorKind::Unsupported`] for a `unix:` address off Unix; otherwise what
/// connecting fails with.
pub(super) async fn connect(address: &str) -> io::Result<Box<dyn Stream>> {
    match address.strip_prefix(UNIX) {
        #[cfg(unix)]
        Some(path) => Ok(Box::new(raftor_rt::net::UnixStream::connect(path).await?)),
        #[cfg(not(unix))]
        Some(_) => Err(unsupported()),
        None => {
            let stream = TcpStream::connect(address).await?;
            stream.set_nodelay(true)?;
            Ok(Box::new(stream))
        }
    }
}

/// The error for a Unix socket address on a platform without them.
#[cfg(not(unix))]
fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "Unix socket addresses need a Unix platform",
    )
}

/// Unix domain sockets and their files.
#[cfg(unix)]
pub mod unix {
    use std::io;
    use std::os::unix::fs::FileTypeExt as _;
    use std::path::Path;
    use std::path::PathBuf;

    use raftor_rt::net::UnixListener;
    use raftor_rt::net::UnixStream;

    /// A listening Unix socket. Dropping it removes its file.
    pub struct Bound {
        /// The socket.
        listener: UnixListener,
        /// Its file, removed on drop.
        path: PathBuf,
    }

    impl Bound {
        /// Listen on `path`, replacing a socket file that no live listener answers on.
        ///
        /// A node that checks a file at the moment another binds it may still take the
        /// other's address; nodes configured apart never meet that.
        ///
        /// # Errors
        ///
        /// [`io::ErrorKind::AddrInUse`] when a live listener answers on `path`, or `path`
        /// is not a socket; otherwise what binding fails with.
        pub(super) async fn bind(path: &str) -> io::Result<Self> {
            let path = PathBuf::from(path);
            let listener = match UnixListener::bind(&path) {
                Err(error) if error.kind() == io::ErrorKind::AddrInUse => {
                    remove_stale(&path, error).await?;
                    UnixListener::bind(&path)?
                }
                bound => bound?,
            };

            Ok(Self { listener, path })
        }

        /// The next connection.
        ///
        /// # Errors
        ///
        /// What accepting fails with.
        pub(super) async fn accept(&self) -> io::Result<UnixStream> {
            let (stream, _) = self.listener.accept().await?;
            Ok(stream)
        }
    }

    impl Drop for Bound {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_file(&self.path) {
                tracing::debug!(%error, path = %self.path.display(), "removing a socket file failed");
            }
        }
    }

    /// Remove the socket file at `path` if it refuses connections, which means no
    /// listener has it; `taken`, the bind's error, if `path` is not a socket, a listener
    /// answers, or connecting fails otherwise, such as for lack of permission.
    async fn remove_stale(path: &Path, taken: io::Error) -> io::Result<()> {
        let is_socket = std::fs::symlink_metadata(path)?.file_type().is_socket();
        if !is_socket {
            return Err(taken);
        }

        match UnixStream::connect(path).await {
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {}
            _ => return Err(taken),
        }

        tracing::info!(path = %path.display(), "replaced a stale socket file");
        std::fs::remove_file(path)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::Listener;

    /// A socket file left by a listener that is gone is replaced, and the new listener
    /// removes its file on drop.
    #[tokio::test]
    async fn a_stale_socket_file_is_replaced_and_removed_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.sock");
        let address = format!("unix:{}", path.display());
        let stale = std::os::unix::net::UnixListener::bind(&path).unwrap();
        drop(stale);
        assert!(path.exists(), "std leaves the file behind");

        let listener = Listener::bind(&address).await.unwrap();
        assert!(path.exists());
        drop(listener);
        assert!(!path.exists(), "the file outlived its listener");
    }

    /// A socket a live listener answers on is not taken over, nor is a file that is not
    /// a socket removed.
    #[tokio::test]
    async fn a_live_socket_or_another_file_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let live = format!("unix:{}", dir.path().join("live.sock").display());
        let _first = Listener::bind(&live).await.unwrap();
        let taken = Listener::bind(&live).await.err().unwrap();
        assert_eq!(taken.kind(), std::io::ErrorKind::AddrInUse);

        let file = dir.path().join("data");
        std::fs::write(&file, b"keep").unwrap();
        let refused = Listener::bind(&format!("unix:{}", file.display())).await;
        assert!(refused.is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"keep");
    }
}
