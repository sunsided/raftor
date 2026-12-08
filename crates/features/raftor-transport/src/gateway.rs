//! The gateway protocol (issue #125): how a client that is not a member calls grains
//! through a gateway node.
//!
//! A client connection opens with a hello of its own, not the members' ([`offer`],
//! [`admit`]), so a client can never reach member traffic, even in a plaintext mode. Then
//! the client sends [`ClientCall`]s, pipelined like member calls ([`Gateway`]), and the
//! gateway answers each with the encoded reply. A call carries only what a client may say:
//! the grain, the method, its arguments, how long it waits, and the trace it was made in.
//! Its frames have a version of
//! their own ([`GATEWAY_PROTOCOL`]), so a change to the members' call frames does not
//! break clients.
//!
//! ```mermaid
//! sequenceDiagram
//!     participant C as Client
//!     participant G as Gateway
//!     C->>G: hello (magic, protocol)
//!     G-->>C: hello (magic, protocol, Cluster Id)
//!     C->>G: call 1
//!     C->>G: call 2
//!     G-->>C: reply 2
//!     G-->>C: reply 1
//! ```

use std::io;
use std::time::Duration;

use raftor_domain::GrainId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::Uuid;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;

use crate::DecodeError;
use crate::TraceContext;
use crate::connection::Exchange;
use crate::frame::read_frame;
use crate::frame::write_frame;
use crate::message::Reader;
use crate::message::decode_grain;
use crate::message::encode_grain;

/// The version of the gateway protocol this build speaks: the hello and the frames. 2
/// added the trace context to calls (issue #198).
pub const GATEWAY_PROTOCOL: u16 = 2;

/// The bytes that open a client's hello; the members' hello opens with other bytes.
const MAGIC: [u8; 4] = *b"RFGW";

/// The kind byte of a call frame.
const CALL: u8 = 1;

/// The kind byte of an answer frame.
const ANSWER: u8 = 2;

/// The flag bit for a trace context in a call.
const HAS_TRACE: u8 = 1;

/// A call from a client: what the generated proxy encodes, and how long the client waits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientCall {
    /// The grain called.
    pub grain: GrainId,
    /// The interface the client's code was built against.
    pub interface: InterfaceId,
    /// The version of that interface.
    pub version: u16,
    /// The method called.
    pub method: MethodId,
    /// The arguments, encoded by the grain's generated code.
    pub args: Vec<u8>,
    /// How long the client still waits for the reply.
    pub timeout: Duration,
    /// The W3C trace context of the span the client called in, if it exports spans. A
    /// client is not a member, so the gateway decides how far to trust it.
    pub trace: Option<TraceContext>,
}

/// The connections between a client and a gateway: [`ClientCall`]s, each answered with the
/// encoded reply, a failure included.
pub struct Gateway;

impl Exchange for Gateway {
    type Call = ClientCall;
    type Answer = Vec<u8>;

    fn encode_call(id: u64, call: ClientCall) -> Result<Vec<u8>, String> {
        let mut out = vec![CALL];
        out.extend_from_slice(&id.to_be_bytes());
        encode_grain(&call.grain, &mut out).map_err(|error| error.to_string())?;
        out.extend_from_slice(&call.interface.0.to_be_bytes());
        out.extend_from_slice(&call.version.to_be_bytes());
        out.extend_from_slice(&call.method.0.to_be_bytes());
        let micros = u64::try_from(call.timeout.as_micros()).unwrap_or(u64::MAX);
        out.extend_from_slice(&micros.to_be_bytes());
        match call.trace {
            Some(trace) => {
                out.push(HAS_TRACE);
                out.extend_from_slice(&trace.trace_id);
                out.extend_from_slice(&trace.span_id);
                out.push(trace.flags);
            }
            None => out.push(0),
        }
        out.extend_from_slice(&call.args);

        Ok(out)
    }

    fn decode_call(frame: &[u8]) -> Result<(u64, ClientCall), String> {
        read_call(&mut Reader(frame)).map_err(|error| error.to_string())
    }

    fn encode_answer(id: u64, reply: Vec<u8>) -> Result<Vec<u8>, String> {
        let mut out = vec![ANSWER];
        out.extend_from_slice(&id.to_be_bytes());
        out.extend_from_slice(&reply);

        Ok(out)
    }

    fn decode_answer(frame: &[u8]) -> Result<(u64, Vec<u8>), String> {
        let mut input = Reader(frame);
        let kind = input.u8().map_err(|error| error.to_string())?;
        if kind != ANSWER {
            return Err(format!("frame kind {kind} on the calling side"));
        }

        let id = input.u64().map_err(|error| error.to_string())?;
        Ok((id, input.rest()))
    }
}

/// The id and call in the frame `input` reads.
fn read_call(input: &mut Reader<'_>) -> Result<(u64, ClientCall), DecodeError> {
    let kind = input.u8()?;
    if kind != CALL {
        return Err(DecodeError::Kind(kind));
    }

    let id = input.u64()?;
    let grain = decode_grain(input)?;
    let interface = InterfaceId(input.u32()?);
    let version = input.u16()?;
    let method = MethodId(input.u16()?);
    let timeout = Duration::from_micros(input.u64()?);
    let flags = input.u8()?;
    if flags & !HAS_TRACE != 0 {
        return Err(DecodeError::Flags(flags));
    }
    let trace = if flags == 0 {
        None
    } else {
        Some(TraceContext {
            trace_id: input.array()?,
            span_id: input.array()?,
            flags: input.u8()?,
        })
    };
    let call = ClientCall {
        grain,
        interface,
        version,
        method,
        args: input.rest(),
        timeout,
        trace,
    };

    Ok((id, call))
}

/// Open a client connection on `stream`, and return the gateway's Cluster Id.
///
/// # Errors
///
/// Fails when the gateway speaks another protocol, sends no gateway hello, or the stream
/// fails.
pub async fn offer<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) -> io::Result<Uuid> {
    let mut hello = MAGIC.to_vec();
    hello.extend_from_slice(&GATEWAY_PROTOCOL.to_be_bytes());
    write_frame(stream, &hello).await?;

    let answer = read_frame(stream)
        .await?
        .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
    let rest = protocol_of(&answer)?;
    let cluster = rest
        .try_into()
        .map_err(|_| invalid("the gateway's hello is malformed"))?;

    Ok(Uuid::from_bytes(cluster))
}

/// Accept a client connection on `stream` for the cluster `cluster`.
///
/// # Errors
///
/// Fails when the client speaks another protocol, sends no gateway hello, such as a
/// member's, or the stream fails. A client of another protocol is told this one first.
pub async fn admit<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    cluster: Uuid,
) -> io::Result<()> {
    let hello = read_frame(stream)
        .await?
        .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
    let theirs = hello
        .strip_prefix(&MAGIC)
        .ok_or_else(|| invalid("the peer sent no gateway hello"))?;

    let mut answer = MAGIC.to_vec();
    answer.extend_from_slice(&GATEWAY_PROTOCOL.to_be_bytes());
    answer.extend_from_slice(cluster.as_bytes());
    write_frame(stream, &answer).await?;
    if theirs != GATEWAY_PROTOCOL.to_be_bytes() {
        return Err(invalid("the client speaks another gateway protocol"));
    }

    Ok(())
}

/// What follows the magic and this build's protocol in `hello`.
fn protocol_of(hello: &[u8]) -> io::Result<&[u8]> {
    let rest = hello
        .strip_prefix(&MAGIC)
        .ok_or_else(|| invalid("the peer sent no gateway hello"))?;
    let (protocol, rest) = rest
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("the peer's hello is malformed"))?;
    if u16::from_be_bytes(*protocol) != GATEWAY_PROTOCOL {
        return Err(invalid("the gateway speaks another gateway protocol"));
    }

    Ok(rest)
}

/// An error for bytes that break the protocol.
fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}
