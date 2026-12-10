//! Fetches repositories from the GitHub REST API: `GET /repos/{owner}/{name}` over HTTP/1.1
//! and TLS, with `hyper` and `tokio-rustls` as the rest of the workspace uses them.

use std::error::Error;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::BodyExt;
use http_body_util::Empty;
use hyper::Request;
use hyper::StatusCode;
use hyper::body::Bytes;
use hyper::header;
use hyper_util::rt::TokioIo;
use raftor::BoxFuture;
use repos_api::RepoError;
use repos_api::RepoInfo;
use rustls::ClientConfig;
use rustls::RootCertStore;
use rustls::pki_types::ServerName;
use serde_json::Value;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::grain::Fetch;

/// The API's host.
const HOST: &str = "api.github.com";

/// GitHub refuses requests without a user agent.
const USER_AGENT: &str = "raftor-repos-example";

/// How long one fetch may take, connection included.
const TIMEOUT: Duration = Duration::from_secs(10);

/// The GitHub REST API, as an optional `GITHUB_TOKEN` may see it.
pub struct GitHub {
    /// TLS to `api.github.com`, trusting the system's roots.
    tls: TlsConnector,
    /// The bearer token, if `GITHUB_TOKEN` is set; without it GitHub allows 60 calls an hour.
    token: Option<String>,
}

impl GitHub {
    /// A client trusting the system's root certificates, with `GITHUB_TOKEN` if set.
    ///
    /// # Errors
    ///
    /// When the system has no usable root certificates; the error says why.
    pub fn from_env() -> Result<Self, Box<dyn Error>> {
        let native = rustls_native_certs::load_native_certs();
        let mut roots = RootCertStore::empty();
        let (_, unparsable) = roots.add_parsable_certificates(native.certs);
        if roots.is_empty() {
            return Err(format!(
                "no usable system root certificates: {unparsable} did not parse, loading failed with {:?}",
                native.errors
            )
            .into());
        }
        let config = ClientConfig::builder_with_provider(Arc::new(ring_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();

        Ok(Self {
            tls: TlsConnector::from(Arc::new(config)),
            token: std::env::var("GITHUB_TOKEN").ok().filter(|t| !t.is_empty()),
        })
    }

    /// The status and body of `GET /repos/{name}`.
    async fn get(&self, name: &str) -> Result<(StatusCode, Bytes), Box<dyn Error + Send + Sync>> {
        let tcp = TcpStream::connect((HOST, 443)).await?;
        let tls = self.tls.connect(ServerName::try_from(HOST)?, tcp).await?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(tls)).await?;
        // The connection serves this one request and ends with it. The request sees a failed
        // connection as its own error; this says why.
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                eprintln!("connection to {HOST} failed: {error}");
            }
        });

        let mut request = Request::get(format!("/repos/{name}"))
            .header(header::HOST, HOST)
            .header(header::USER_AGENT, USER_AGENT)
            .header(header::ACCEPT, "application/vnd.github+json");
        if let Some(token) = &self.token {
            request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let response = sender
            .send_request(request.body(Empty::<Bytes>::new())?)
            .await?;
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();

        Ok((status, body))
    }
}

impl Fetch for GitHub {
    fn fetch<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<RepoInfo, RepoError>> {
        Box::pin(async move {
            let fetched = tokio::time::timeout(TIMEOUT, self.get(name)).await;
            let (status, body) = fetched
                .map_err(|_| fetch_error(&"timed out"))?
                .map_err(|error| fetch_error(&error))?;

            match status {
                StatusCode::OK => parse(&body),
                StatusCode::NOT_FOUND => Err(RepoError::NotFound {
                    name: name.to_owned(),
                }),
                StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS => Err(fetch_error(
                    &"rate limited; set GITHUB_TOKEN for more calls",
                )),
                other => Err(fetch_error(&format_args!("HTTP {other}"))),
            }
        })
    }
}

/// rustls' *ring* provider, as the nodes use it (ADR 0009).
#[expect(
    deprecated,
    reason = "ring lacks post-quantum key exchange, which rustls flags; the workspace builds \
              rustls with ring only (ADR 0009)"
)]
fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// A repository of the API's JSON. Leaves `name` and `fetched_at` to the grain.
fn parse(body: &[u8]) -> Result<RepoInfo, RepoError> {
    let json: Value = serde_json::from_slice(body).map_err(|error| fetch_error(&error))?;
    let at = |pointer: &str| json.pointer(pointer).unwrap_or(&Value::Null);
    let text = |pointer: &str| at(pointer).as_str().map(str::to_owned);
    let count = |pointer: &str| at(pointer).as_u64().unwrap_or_default();
    let topics = at("/topics").as_array().map_or_else(Vec::new, |topics| {
        topics
            .iter()
            .filter_map(|topic| topic.as_str().map(str::to_owned))
            .collect()
    });

    Ok(RepoInfo {
        description: text("/description"),
        stars: count("/stargazers_count"),
        forks: count("/forks_count"),
        open_issues: count("/open_issues_count"),
        language: text("/language"),
        topics,
        default_branch: text("/default_branch").unwrap_or_default(),
        pushed_at: text("/pushed_at").unwrap_or_default(),
        license: text("/license/spdx_id"),
        archived: at("/archived").as_bool().unwrap_or_default(),
        html_url: text("/html_url").unwrap_or_default(),
        ..RepoInfo::default()
    })
}

/// `reason` as a fetch failure.
fn fetch_error(reason: &dyn Display) -> RepoError {
    RepoError::Fetch {
        reason: reason.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The fields the API names map to the info; `null`s and missing fields stay empty.
    #[test]
    fn parses_the_api_json() {
        let body = br#"{"description": null, "stargazers_count": 5, "forks_count": 2,
            "open_issues_count": 1, "language": "Rust", "topics": ["raft", "actors"],
            "default_branch": "main", "pushed_at": "2026-12-10T08:00:00Z",
            "license": {"spdx_id": "MIT"}, "archived": false,
            "html_url": "https://github.com/a/b"}"#;

        let info = parse(body).unwrap();

        assert_eq!(info.description, None);
        assert_eq!((info.stars, info.forks, info.open_issues), (5, 2, 1));
        assert_eq!(info.language.as_deref(), Some("Rust"));
        assert_eq!(info.topics, ["raft", "actors"]);
        assert_eq!(info.license.as_deref(), Some("MIT"));
        assert_eq!(info.html_url, "https://github.com/a/b");
    }

    /// A body that is no JSON is a fetch error.
    #[test]
    fn rejects_garbage() {
        assert!(matches!(parse(b"<html>"), Err(RepoError::Fetch { .. })));
    }
}
