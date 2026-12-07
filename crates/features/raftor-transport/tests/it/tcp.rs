//! Pipelined calls over real TCP: many calls in flight on one connection, answered out of
//! order, each paired with its own answer.

use std::sync::Arc;
use std::time::Duration;

use raftor_domain::CallChain;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::control::NodeId;
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_rt::TokioRuntime;
use raftor_transport::Client;
use raftor_transport::Handler;
use raftor_transport::serve;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::task::JoinSet;

/// How many calls are in flight at once.
const CALLS: u8 = 16;

/// A request whose single argument byte is `n`.
fn request(n: u8) -> Request {
    let call = RemoteCall {
        grain: GrainId::new(GrainTypeId(1), GrainKey::from_u64(u64::from(n))),
        interface: InterfaceId(1),
        version: 1,
        method: MethodId(1),
        args: vec![n],
        chain: CallChain::root(),
        timeout: Some(Duration::from_secs(5)),
    };

    Request {
        call,
        shard: 0,
        epoch: Epoch(1),
        table_version: 1,
        from: raftor_domain::control::NodeId(2),
        granted: false,
        generation: 0,
        op: raftor_domain::remote::Op::Call,
    }
}

/// Answers a call with argument `n` after `CALLS - n` milliseconds, so later calls finish
/// first: a reply with `n` doubled, except that method 2 answers stale and method 3 moving.
fn handler() -> Handler {
    Arc::new(|request: Request, _trace| {
        Box::pin(async move {
            let n = request.call.args.first().copied().unwrap_or_default();
            let delay = u64::from(CALLS.saturating_sub(n));
            tokio::time::sleep(Duration::from_millis(delay)).await;
            match request.call.method.0 {
                2 => Response::Stale {
                    table_version: u64::from(n),
                },
                3 => Response::Moving {
                    to: NodeId(u64::from(n)),
                },
                _ => Response::Reply(vec![n.wrapping_mul(2)]),
            }
        })
    })
}

/// A server on a free local port, serving every connection with [`handler`]; its address.
async fn server() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move { serve(stream, handler(), &TokioRuntime::new()).await });
        }
    });
    addr
}

/// Sixteen calls share one connection; the answers come back in reverse order, and each
/// reaches the call it belongs to.
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_calls_get_their_own_answers() {
    let client = Client::new(
        TcpStream::connect(server().await).await.unwrap(),
        &TokioRuntime::new(),
    );

    let mut calls = JoinSet::new();
    for n in 0..CALLS {
        let client = client.clone();
        calls.spawn(async move { (n, client.call(request(n), None).await) });
    }

    let mut answered = 0;
    while let Some(joined) = calls.join_next().await {
        let (n, answer) = joined.unwrap();
        assert_eq!(answer, Ok(Response::Reply(vec![n * 2])), "call {n}");
        answered += 1;
    }
    assert_eq!(answered, CALLS);
}

/// Stale and moving answers cross the wire as such.
#[tokio::test(flavor = "multi_thread")]
async fn refusals_cross_the_wire() {
    let client = Client::new(
        TcpStream::connect(server().await).await.unwrap(),
        &TokioRuntime::new(),
    );

    let mut stale = request(4);
    stale.call.method = MethodId(2);
    let mut moving = request(5);
    moving.call.method = MethodId(3);

    assert_eq!(
        client.call(stale, None).await,
        Ok(Response::Stale { table_version: 4 })
    );
    assert_eq!(
        client.call(moving, None).await,
        Ok(Response::Moving { to: NodeId(5) })
    );
}

/// A call in flight when the server goes away fails as unavailable instead of hanging.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_connection_fails_calls_in_flight() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        // Accept, read nothing, and close.
        let (stream, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(stream);
    });

    let client = Client::new(
        TcpStream::connect(addr).await.unwrap(),
        &TokioRuntime::new(),
    );
    let answer = client.call(request(1), None).await;
    assert_eq!(answer, Err(raftor_domain::CallError::Unavailable));
}

/// A call made after the connection ended fails at once instead of waiting forever.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_after_the_end_fails_at_once() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        drop(stream);
    });

    let client = Client::new(
        TcpStream::connect(addr).await.unwrap(),
        &TokioRuntime::new(),
    );
    let first = client.call(request(1), None).await;
    assert_eq!(first, Err(raftor_domain::CallError::Unavailable));

    let later = tokio::time::timeout(Duration::from_secs(5), client.call(request(2), None)).await;
    assert_eq!(later, Ok(Err(raftor_domain::CallError::Unavailable)));
}

/// Dropping the last client closes the connection, so the server's `serve` returns.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_client_closes_the_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let served = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve(stream, handler(), &TokioRuntime::new()).await
    });

    let client = Client::new(
        TcpStream::connect(addr).await.unwrap(),
        &TokioRuntime::new(),
    );
    assert_eq!(
        client.call(request(1), None).await,
        Ok(Response::Reply(vec![2]))
    );
    drop(client);

    let ended = tokio::time::timeout(Duration::from_secs(5), served).await;
    assert!(matches!(ended, Ok(Ok(Ok(())))), "{ended:?}");
}

/// Streams over in-memory pipes: each opened stream is handed to [`Pipes::peer`], which
/// plays the receiving side.
struct Pipes {
    /// Runs the receiving side of each stream opened.
    peer: fn(tokio::io::DuplexStream),
}

impl raftor_transport::Streams for Pipes {
    fn open(
        &self,
    ) -> raftor_domain::BoxFuture<
        'static,
        std::io::Result<Box<dyn raftor_transport::security::Stream>>,
    > {
        let (ours, theirs) = tokio::io::duplex(4096);
        (self.peer)(theirs);
        Box::pin(async move {
            let stream: Box<dyn raftor_transport::security::Stream> = Box::new(ours);
            Ok(stream)
        })
    }

    fn accept(
        &self,
    ) -> raftor_domain::BoxFuture<
        'static,
        std::io::Result<Option<Box<dyn raftor_transport::security::Stream>>>,
    > {
        Box::pin(async { Ok(None) })
    }
}

/// A call on its own stream gets the answer that [`serve`] writes on that stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_on_its_own_stream_gets_its_answer() {
    let client = Client::per_call(Arc::new(Pipes {
        peer: |stream| {
            tokio::spawn(async move { serve(stream, handler(), &TokioRuntime::new()).await });
        },
    }));

    assert_eq!(
        client.call(request(3), None).await,
        Ok(Response::Reply(vec![6]))
    );
}

/// A peer that reads the call and closes its stream without an answer fails the call
/// as unavailable; nothing else is read as its answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_closed_before_its_answer_fails_the_call() {
    let client = Client::per_call(Arc::new(Pipes {
        peer: |mut stream| {
            tokio::spawn(async move {
                let call = raftor_transport::read_frame(&mut stream).await;
                assert!(matches!(call, Ok(Some(_))), "the call arrived");
                drop(stream);
            });
        },
    }));

    assert_eq!(
        client.call(request(3), None).await,
        Err(raftor_domain::CallError::Unavailable)
    );
}
