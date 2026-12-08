//! The admin endpoint (issue #126): a read-only view of the cluster over HTTP, for operators.
//!
//! It listens on an address of its own (`RAFTOR_ADMIN_LISTEN`), never on the grain or
//! cluster port, and answers only `GET`:
//!
//! | Path | What |
//! |---|---|
//! | `/` | a dashboard page that shows the tables below |
//! | `/api/members` | every member and its status |
//! | `/api/shards` | the shard table: range, owner, Epoch, Handoff target |
//! | `/api/handoffs` | the shards being handed off |
//! | `/api/activations` | the activations of each grain type, on this node only |
//! | `/api/codes` | the digest of the code each member runs a grain type with, such as a WebAssembly component's; compiled-in grain types have none |
//! | `/api/sql?q=<query>` | with the `sql` feature: a SQL query over those tables (module `sql`) |
//!
//! Members, shards and Handoffs are this node's view of the control state, so every node
//! answers the same once it has applied the same log. Node ids and shard hashes are JSON
//! strings: they reach past 2^53, which a JavaScript number cannot hold exactly. Epochs are
//! log indices and stay numbers.
//!
//! It is plaintext and unauthenticated: bind it to loopback or a pod-local address. Each
//! connection carries one request, its header must arrive within [`HEADER_TIMEOUT`], and at
//! most [`MAX_CONNECTIONS`] are served at once.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use http_body_util::Full;
use hyper::Method;
use hyper::Request;
use hyper::Response;
use hyper::StatusCode;
use hyper::Uri;
use hyper::body::Bytes;
use hyper::header::CONTENT_TYPE;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::rt::TokioTimer;
use raftor_activation::Host;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView;
use raftor_domain::control::Status;
use raftor_domain::multiaddr;
use raftor_rt::RuntimeRef;
use raftor_rt::net::TcpListener;
use serde::Serialize;
use tokio::sync::Semaphore;

#[cfg(feature = "sql")]
mod sql;

/// How long a SQL query may run. It blocks a runtime worker meanwhile, so it stays well
/// under the shortest Raft election timeout (1 s).
#[cfg(feature = "sql")]
const SQL_TIME: Duration = Duration::from_millis(200);

/// Held while a SQL query runs, so that at most one runtime worker is ever blocked by one.
#[cfg(feature = "sql")]
static SQL_RUNNING: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// How long a client may take to send a request's header before the connection closes.
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);

/// How many connections are served at once; more wait to be accepted.
const MAX_CONNECTIONS: usize = 16;

/// The dashboard page: static, it fetches the tables from the API.
const DASHBOARD: &str = include_str!("admin/dashboard.html");

/// A member of the cluster.
#[derive(Serialize)]
struct MemberRow {
    /// Its node id, in decimal.
    node: String,
    /// `active`, `leaving` or `dead`.
    status: &'static str,
}

/// The code a member runs a grain type with (issue #197).
#[derive(Serialize)]
struct CodeRow {
    /// The grain type's id.
    grain_type: u32,
    /// The member's node id, in decimal.
    node: String,
    /// The code's digest, a multihash in hex.
    digest: String,
}

/// A shard of the shard table.
#[derive(Serialize)]
struct ShardRow {
    /// Its multiaddr, `/raftor-shard/<first>`.
    shard: String,
    /// The first hash in its range, in hex.
    first: String,
    /// The last hash in its range, inclusive, in hex.
    last: String,
    /// The node id of its owner.
    owner: String,
    /// The log index that last assigned it.
    epoch: u64,
    /// The node a Handoff is moving it to, if one is running.
    moving_to: Option<String>,
}

/// A running Handoff.
#[derive(Serialize)]
struct HandoffRow {
    /// The shard's multiaddr.
    shard: String,
    /// The node id of its owner.
    from: String,
    /// The node id it moves to.
    to: String,
}

/// The activations of one grain type on this node.
#[derive(Serialize)]
struct ActivationRow {
    /// The grain type id.
    grain_type: u32,
    /// How many activations of it exist.
    activations: usize,
}

/// The listener that `address` names, and the address it bound; `None` when `address` is
/// `None`.
///
/// # Errors
///
/// When the address does not bind.
pub(crate) async fn bind(
    address: Option<&str>,
) -> std::io::Result<Option<(TcpListener, std::net::SocketAddr)>> {
    let Some(address) = address else {
        return Ok(None);
    };
    let listener = TcpListener::bind(address).await?;
    let address = listener.local_addr()?;

    Ok(Some((listener, address)))
}

/// Serve the admin endpoint on `listener` from `control` and `host`, each connection a task
/// on `runtime`, for as long as the process runs. Once the host is gone, no activations
/// are shown.
pub(crate) async fn serve(
    listener: TcpListener,
    control: Arc<dyn ControlView>,
    host: Weak<Host>,
    runtime: RuntimeRef,
) {
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            return;
        };
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                tracing::warn!(%error, "the admin endpoint failed to accept a connection");
                runtime.sleep(Duration::from_millis(100)).await;
                continue;
            }
        };

        let (control, host, clock) = (Arc::clone(&control), host.clone(), Arc::clone(&runtime));
        runtime.spawn(Box::pin(async move {
            let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                let response = respond(request.method(), request.uri(), &*control, &host, &clock);
                async move { Ok::<_, Infallible>(response) }
            });
            let served = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_TIMEOUT)
                .keep_alive(false)
                .serve_connection(TokioIo::new(stream), service)
                .await;
            if let Err(error) = served {
                tracing::debug!(%error, "an admin connection failed");
            }

            drop(permit);
        }));
    }
}

/// The response to `method` on `uri`.
fn respond(
    method: &Method,
    uri: &Uri,
    control: &dyn ControlView,
    host: &Weak<Host>,
    #[cfg_attr(
        not(feature = "sql"),
        expect(unused_variables, reason = "only SQL has a deadline")
    )]
    runtime: &RuntimeRef,
) -> Response<Full<Bytes>> {
    if method != Method::GET {
        return plain(StatusCode::METHOD_NOT_ALLOWED, "only GET is served");
    }

    let state = control.current();
    match uri.path() {
        "/" => content(StatusCode::OK, "text/html; charset=utf-8", DASHBOARD.into()),
        "/api/members" => json(&members(&state)),
        "/api/shards" => json(&shards(&state)),
        "/api/handoffs" => json(&handoffs(&state)),
        "/api/activations" => json(&activations(host)),
        "/api/codes" => json(&codes(&state)),
        #[cfg(feature = "sql")]
        "/api/sql" => sql_response(uri.query(), &state, host, runtime),
        _ => plain(StatusCode::NOT_FOUND, "no such page"),
    }
}

/// The result of the query in `query`'s `q` parameter over every table, as JSON, given
/// [`SQL_TIME`] on `runtime`'s clock; 400 when it is missing, refused or fails, 503 while
/// another query runs, 500 when the tables cannot be built.
#[cfg(feature = "sql")]
fn sql_response(
    query: Option<&str>,
    state: &ControlState,
    host: &Weak<Host>,
    runtime: &RuntimeRef,
) -> Response<Full<Bytes>> {
    let text = form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .find_map(|(key, value)| (key == "q").then_some(value));
    let Some(text) = text else {
        return plain(StatusCode::BAD_REQUEST, "the query goes in the q parameter");
    };

    let tables = match sql_tables(state, host) {
        Ok(tables) => tables,
        Err(error) => return plain(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    };
    // A query that panicked left the lock poisoned; it guards no data, so take it anyway.
    let _running = match SQL_RUNNING.try_lock() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        Err(std::sync::TryLockError::WouldBlock) => {
            return plain(StatusCode::SERVICE_UNAVAILABLE, "another query is running");
        }
    };

    let clock = Arc::clone(runtime);
    let deadline = clock.read().checked_add(SQL_TIME);
    let expired = move || deadline.is_none_or(|deadline| clock.read() >= deadline);
    match sql::query(&text, &tables, expired) {
        Ok(rows) => json(&rows),
        Err(sql::Failure::Query(error)) => plain(StatusCode::BAD_REQUEST, &error),
        Err(sql::Failure::Server(error)) => plain(StatusCode::INTERNAL_SERVER_ERROR, &error),
    }
}

/// The tables SQL sees, named as in [`sql::TABLES`], with the rows the JSON routes serve.
///
/// # Errors
///
/// When a row does not serialise.
#[cfg(feature = "sql")]
fn sql_tables(
    state: &ControlState,
    host: &Weak<Host>,
) -> Result<[(&'static str, serde_json::Value); 4], serde_json::Error> {
    Ok([
        ("members", serde_json::to_value(members(state))?),
        ("shards", serde_json::to_value(shards(state))?),
        ("handoffs", serde_json::to_value(handoffs(state))?),
        ("activations", serde_json::to_value(activations(host))?),
    ])
}

/// Every member of `state`.
fn members(state: &ControlState) -> Vec<MemberRow> {
    state
        .members()
        .map(|(node, status)| MemberRow {
            node: node.0.to_string(),
            status: match status {
                Status::Active => "active",
                Status::Leaving => "leaving",
                Status::Dead => "dead",
            },
        })
        .collect()
}

/// Every code digest of `state`, by grain type, then node.
fn codes(state: &ControlState) -> Vec<CodeRow> {
    let mut rows: Vec<CodeRow> = state
        .codes()
        .map(|(node, grain_type, digest)| CodeRow {
            grain_type: grain_type.0,
            node: node.0.to_string(),
            digest: digest.to_string(),
        })
        .collect();
    // Stable, so each grain type keeps the numeric node order `codes` gives; the node's
    // decimal text would sort "10" before "2".
    rows.sort_by_key(|row| row.grain_type);
    rows
}

/// Every shard of `state`, in hash order.
fn shards(state: &ControlState) -> Vec<ShardRow> {
    state
        .shards()
        .map(|shard| ShardRow {
            shard: multiaddr::shard(shard.first),
            first: format!("{:#018x}", shard.first),
            last: format!("{:#018x}", shard.last),
            owner: shard.owner.0.to_string(),
            epoch: shard.epoch.0,
            moving_to: shard.moving_to.map(|node| node.0.to_string()),
        })
        .collect()
}

/// Every running Handoff of `state`.
fn handoffs(state: &ControlState) -> Vec<HandoffRow> {
    state
        .shards()
        .filter_map(|shard| {
            Some(HandoffRow {
                shard: multiaddr::shard(shard.first),
                from: shard.owner.0.to_string(),
                to: shard.moving_to?.0.to_string(),
            })
        })
        .collect()
}

/// The activations of each grain type on `host`; none once it is gone.
fn activations(host: &Weak<Host>) -> Vec<ActivationRow> {
    let Some(host) = host.upgrade() else {
        return Vec::new();
    };

    host.activations_per_type()
        .into_iter()
        .map(|(grain_type, activations)| ActivationRow {
            grain_type: grain_type.0,
            activations,
        })
        .collect()
}

/// `rows` as a JSON response.
fn json<T: Serialize>(rows: &T) -> Response<Full<Bytes>> {
    match serde_json::to_vec(rows) {
        Ok(body) => content(StatusCode::OK, "application/json", body.into()),
        Err(error) => plain(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    }
}

/// A plain-text response.
fn plain(status: StatusCode, text: &str) -> Response<Full<Bytes>> {
    content(
        status,
        "text/plain; charset=utf-8",
        Bytes::from(text.to_owned()),
    )
}

/// A response with `status` and `body` of `content_type`.
fn content(status: StatusCode, content_type: &'static str, body: Bytes) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        CONTENT_TYPE,
        hyper::header::HeaderValue::from_static(content_type),
    );

    response
}

#[cfg(test)]
mod tests {
    //! Routing and the rows, over a fixed control state.

    use http_body_util::BodyExt as _;
    use raftor_domain::BoxFuture;
    use raftor_domain::GrainTypeId;
    use raftor_domain::Uuid;
    use raftor_domain::control::CodeDigest;
    use raftor_domain::control::Command;
    use raftor_domain::control::NodeId;
    use raftor_domain::control::Settings;

    use super::*;

    /// A control view that always shows one state.
    struct Fixed(Arc<ControlState>);

    impl ControlView for Fixed {
        fn current(&self) -> Arc<ControlState> {
            Arc::clone(&self.0)
        }

        fn applied_past(&self, _index: u64) -> BoxFuture<'_, Arc<ControlState>> {
            Box::pin(std::future::ready(Arc::clone(&self.0)))
        }
    }

    /// A runtime for the endpoint's clock.
    fn runtime() -> RuntimeRef {
        Arc::new(raftor_rt::TokioRuntime::new())
    }

    /// A cluster founded by node 1, with one shard moving to node 2.
    fn view() -> Fixed {
        let mut state = ControlState::default();
        state
            .apply(
                1,
                Command::Bootstrap {
                    cluster_id: Uuid::nil(),
                    node: NodeId(1),
                    settings: Settings { voters: 3 },
                },
            )
            .unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        let first = state.shards().next().unwrap().first;
        let code = Command::Code {
            node: NodeId(2),
            grain_type: GrainTypeId(7),
            digest: Some(CodeDigest::Sha256([0xab; 32])),
        };
        state.apply(3, code).unwrap();
        state
            .apply(
                4,
                Command::BeginHandoff {
                    shard: first,
                    to: NodeId(2),
                },
            )
            .unwrap();

        Fixed(Arc::new(state))
    }

    /// The body of the response to `GET path`, as JSON.
    async fn get(path: &str) -> serde_json::Value {
        let response = respond(
            &Method::GET,
            &path.parse().unwrap(),
            &view(),
            &Weak::new(),
            &runtime(),
        );
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        let body = response.into_body().collect().await.unwrap().to_bytes();

        serde_json::from_slice(&body).unwrap()
    }

    /// Members, shards and Handoffs come from the control state, with ids as strings.
    #[tokio::test]
    async fn tables_show_the_control_state() {
        let members = get("/api/members").await;
        assert_eq!(
            members,
            serde_json::json!([
                {"node": "1", "status": "active"},
                {"node": "2", "status": "active"},
            ])
        );

        let shards = get("/api/shards").await;
        let shards = shards.as_array().unwrap();
        assert_eq!(shards[0]["first"], "0x0000000000000000");
        assert_eq!(shards[0]["moving_to"], "2");
        assert_eq!(shards.last().unwrap()["last"], "0xffffffffffffffff");

        let codes = get("/api/codes").await;
        let digest = format!("1220{}", "ab".repeat(32));
        assert_eq!(
            codes,
            serde_json::json!([{"grain_type": 7, "node": "2", "digest": digest}])
        );

        let handoffs = get("/api/handoffs").await;
        assert_eq!(
            handoffs,
            serde_json::json!([
                {"shard": "/raftor-shard/0x0000000000000000", "from": "1", "to": "2"},
            ])
        );
        assert_eq!(get("/api/activations").await, serde_json::json!([]));
    }

    /// The columns SQL creates are the fields the JSON routes write, so neither side can
    /// gain one alone.
    #[cfg(feature = "sql")]
    #[test]
    fn sql_columns_match_the_rows() {
        let view = view();
        let state = view.current();
        let [members, shards, handoffs, _] = sql_tables(&state, &Weak::new()).unwrap();
        let activations = serde_json::to_value([ActivationRow {
            grain_type: 1,
            activations: 1,
        }])
        .unwrap();
        for (name, rows) in [members, shards, handoffs, ("activations", activations)] {
            let mut keys: Vec<&str> = rows[0]
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            keys.sort_unstable();
            let (_, columns) = sql::TABLES
                .iter()
                .find(|(table, _)| *table == name)
                .unwrap();
            let mut columns = columns.to_vec();
            columns.sort_unstable();
            assert_eq!(keys, columns, "{name}");
        }
    }

    /// Only `GET` on a known path is served.
    #[test]
    fn refuses_other_methods_and_paths() {
        let uri = |path: &'static str| Uri::from_static(path);
        let refused = respond(
            &Method::POST,
            &uri("/api/members"),
            &view(),
            &Weak::new(),
            &runtime(),
        );
        assert_eq!(refused.status(), StatusCode::METHOD_NOT_ALLOWED);
        let missing = respond(
            &Method::GET,
            &uri("/api/nothing"),
            &view(),
            &Weak::new(),
            &runtime(),
        );
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        let page = respond(&Method::GET, &uri("/"), &view(), &Weak::new(), &runtime());
        assert_eq!(page.status(), StatusCode::OK);
    }
}
