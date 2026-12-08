//! [`Message`]: what one frame carries, in a fixed binary layout (ADR 0008).
//!
//! Every message starts with a format byte and a kind byte, then the correlation id that
//! pairs an answer with its call. All integers are big-endian. A call continues with its
//! header and ends with the encoded arguments, which take the rest of the frame:
//!
//! | Field | Layout |
//! |---|---|
//! | grain | type id `u32`, key length `u16`, key bytes |
//! | shard | `u64`, the first hash of the shard the sender routed by |
//! | Epoch | `u64` |
//! | table version | `u64` |
//! | sender | `u64`, the node id of the sender |
//! | generation | `u64`, of the placement the request acts on |
//! | op | `u8`: 0 a call, 1 migrate (a `u64` target node follows), 2 release, 3 adopt |
//! | interface | id `u32`, version `u16` |
//! | method | `u16` |
//! | flags | `u8`: bit 0 a deadline follows, bit 1 a trace context follows, bit 2 the owner placed the grain on the receiver |
//! | deadline | `u64` microseconds the caller still waits, if flagged |
//! | call chain | count `u16`, then each grain as above |
//! | trace context | trace id 16 bytes, span id 8 bytes, trace flags `u8`, if flagged |
//! | arguments | the rest |
//!
//! An answer continues with its [`Response`]: a reply's bytes take the rest of the frame,
//! a stale answer carries the receiver's table version, a moving answer the receiving node,
//! a placed answer the node that runs the grain and the placement's generation.

use std::fmt;
use std::time::Duration;

use raftor_domain::CallChain;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Op;
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;

/// The layout version of [`Message`]; a peer that sends another one is refused. Format 2
/// added the interface id and version to the call header, format 3 the sender, the
/// granted flag and the placed answer (issue #127), format 4 the placement generation and
/// the op (issue #128).
pub const FORMAT: u8 = 4;

/// The kind byte of a call.
const CALL: u8 = 1;
/// The kind byte of a [`Response::Reply`].
const REPLY: u8 = 2;
/// The kind byte of a [`Response::Stale`].
const STALE: u8 = 3;
/// The kind byte of a [`Response::Moving`].
const MOVING: u8 = 4;
/// The kind byte of a [`Response::Placed`].
const PLACED: u8 = 5;

/// The fewest bytes a grain takes: its type id and key length.
const MIN_GRAIN: usize = 6;

/// The flag bit for a deadline.
const HAS_DEADLINE: u8 = 1;
/// The flag bit for a trace context.
const HAS_TRACE: u8 = 2;
/// The flag bit for a call the owner placed on the receiver ([`Request::granted`]).
const GRANTED: u8 = 4;

/// The W3C trace context of the span a call was made in, so the receiver's spans join the
/// caller's trace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceContext {
    /// The trace's id.
    pub trace_id: [u8; 16],
    /// The calling span's id.
    pub span_id: [u8; 8],
    /// The W3C trace flags, such as "sampled".
    pub flags: u8,
}

/// One frame's content: a call, or the answer to one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    /// A request for the receiver to run.
    Call {
        /// Pairs the answer with this call; unique among the calls in flight on a
        /// connection.
        id: u64,
        /// The call and its route.
        request: Request,
        /// The caller's trace context, if it traces.
        trace: Option<TraceContext>,
    },
    /// The answer to the call with the same id.
    Answer {
        /// The call's id.
        id: u64,
        /// The answer.
        response: Response,
    },
}

/// Why bytes are not a [`Message`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// The message ends before a field does.
    Truncated,
    /// The message uses another layout version.
    Format(u8),
    /// The kind byte names no message kind.
    Kind(u8),
    /// The op byte of a call names no [`Op`].
    Op(u8),
    /// A field is too long for its length prefix, when encoding.
    TooLong,
    /// The flags byte of a call sets a bit the format does not define.
    Flags(u8),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => f.write_str("the message ends early"),
            Self::Format(format) => write!(f, "message format {format}, expected {FORMAT}"),
            Self::Kind(kind) => write!(f, "unknown message kind {kind}"),
            Self::Op(op) => write!(f, "unknown request op {op}"),
            Self::TooLong => f.write_str("a field is too long to encode"),
            Self::Flags(flags) => write!(f, "undefined flag bits in {flags:#04x}"),
        }
    }
}

impl std::error::Error for DecodeError {}

impl Message {
    /// The message's bytes.
    ///
    /// # Errors
    ///
    /// [`DecodeError::TooLong`] when a grain key exceeds 65,535 bytes or the call chain
    /// 65,535 grains.
    pub fn encode(&self) -> Result<Vec<u8>, DecodeError> {
        let mut out = vec![FORMAT];
        match self {
            Self::Call { id, request, trace } => {
                out.push(CALL);
                out.extend_from_slice(&id.to_be_bytes());
                encode_call(request, *trace, &mut out)?;
            }
            Self::Answer { id, response } => encode_answer(*id, response, &mut out),
        }

        Ok(out)
    }

    /// The message in `bytes`.
    ///
    /// # Errors
    ///
    /// A [`DecodeError`] when `bytes` hold no complete message of this format.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let mut input = Reader(bytes);
        let format = input.u8()?;
        if format != FORMAT {
            return Err(DecodeError::Format(format));
        }

        let kind = input.u8()?;
        let id = input.u64()?;
        match kind {
            CALL => {
                let (request, trace) = decode_call(&mut input)?;
                Ok(Self::Call { id, request, trace })
            }
            REPLY => Ok(Self::answer(id, Response::Reply(input.rest()))),
            STALE => {
                let table_version = input.u64()?;
                Ok(Self::answer(id, Response::Stale { table_version }))
            }
            MOVING => {
                let to = NodeId(input.u64()?);
                Ok(Self::answer(id, Response::Moving { to }))
            }
            PLACED => {
                let node = NodeId(input.u64()?);
                let generation = input.u64()?;
                Ok(Self::answer(id, Response::Placed { node, generation }))
            }
            other => Err(DecodeError::Kind(other)),
        }
    }

    /// The answer `response` to call `id`.
    fn answer(id: u64, response: Response) -> Self {
        Self::Answer { id, response }
    }
}

/// Append the header and arguments of `request` and its `trace` to `out`.
fn encode_call(
    request: &Request,
    trace: Option<TraceContext>,
    out: &mut Vec<u8>,
) -> Result<(), DecodeError> {
    let call = &request.call;
    encode_grain(&call.grain, out)?;
    out.extend_from_slice(&request.shard.to_be_bytes());
    out.extend_from_slice(&request.epoch.0.to_be_bytes());
    out.extend_from_slice(&request.table_version.to_be_bytes());
    out.extend_from_slice(&request.from.0.to_be_bytes());
    out.extend_from_slice(&request.generation.to_be_bytes());
    encode_op(request.op, out);
    out.extend_from_slice(&call.interface.0.to_be_bytes());
    out.extend_from_slice(&call.version.to_be_bytes());
    out.extend_from_slice(&call.method.0.to_be_bytes());

    let deadline = call
        .timeout
        .map(|timeout| u64::try_from(timeout.as_micros()).unwrap_or(u64::MAX));
    let mut flags = 0;
    if deadline.is_some() {
        flags |= HAS_DEADLINE;
    }
    if trace.is_some() {
        flags |= HAS_TRACE;
    }
    if request.granted {
        flags |= GRANTED;
    }
    out.push(flags);
    if let Some(micros) = deadline {
        out.extend_from_slice(&micros.to_be_bytes());
    }

    let grains = call.chain.grains();
    let count = u16::try_from(grains.len()).map_err(|_| DecodeError::TooLong)?;
    out.extend_from_slice(&count.to_be_bytes());
    for grain in grains {
        encode_grain(grain, out)?;
    }

    if let Some(trace) = trace {
        out.extend_from_slice(&trace.trace_id);
        out.extend_from_slice(&trace.span_id);
        out.push(trace.flags);
    }
    out.extend_from_slice(&call.args);

    Ok(())
}

/// Read the header and arguments of a call.
fn decode_call(input: &mut Reader<'_>) -> Result<(Request, Option<TraceContext>), DecodeError> {
    let grain = decode_grain(input)?;
    let shard = input.u64()?;
    let epoch = Epoch(input.u64()?);
    let table_version = input.u64()?;
    let from = NodeId(input.u64()?);
    let generation = input.u64()?;
    let op = decode_op(input)?;
    let interface = InterfaceId(input.u32()?);
    let version = input.u16()?;
    let method = MethodId(input.u16()?);
    let flags = input.u8()?;
    let timeout = if flags & HAS_DEADLINE == 0 {
        None
    } else {
        Some(Duration::from_micros(input.u64()?))
    };

    // Each grain takes at least its type id and key length: a count that the rest cannot
    // hold is refused before it drives any work.
    let count = input.u16()?;
    if usize::from(count).saturating_mul(MIN_GRAIN) > input.0.len() {
        return Err(DecodeError::Truncated);
    }
    let chain = (0..count)
        .map(|_| decode_grain(input))
        .collect::<Result<CallChain, _>>()?;

    let trace = if flags & HAS_TRACE == 0 {
        None
    } else {
        Some(TraceContext {
            trace_id: input.array()?,
            span_id: input.array()?,
            flags: input.u8()?,
        })
    };

    let call = RemoteCall {
        grain,
        interface,
        version,
        method,
        args: input.rest(),
        chain,
        timeout,
    };
    let request = Request {
        call,
        shard,
        epoch,
        table_version,
        from,
        granted: flags & GRANTED != 0,
        generation,
        op,
    };

    Ok((request, trace))
}

/// Append the answer `response` to call `id` to `out`.
fn encode_answer(id: u64, response: &Response, out: &mut Vec<u8>) {
    let kind = match response {
        Response::Reply(_) => REPLY,
        Response::Stale { .. } => STALE,
        Response::Moving { .. } => MOVING,
        Response::Placed { .. } => PLACED,
    };
    out.push(kind);
    out.extend_from_slice(&id.to_be_bytes());
    match response {
        Response::Reply(bytes) => out.extend_from_slice(bytes),
        Response::Stale { table_version } => out.extend_from_slice(&table_version.to_be_bytes()),
        Response::Moving { to } => out.extend_from_slice(&to.0.to_be_bytes()),
        Response::Placed { node, generation } => {
            out.extend_from_slice(&node.0.to_be_bytes());
            out.extend_from_slice(&generation.to_be_bytes());
        }
    }
}

/// Append `op` to `out`: its byte, and a migration's target node.
fn encode_op(op: Op, out: &mut Vec<u8>) {
    match op {
        Op::Call => out.push(0),
        Op::Migrate { to } => {
            out.push(1);
            out.extend_from_slice(&to.0.to_be_bytes());
        }
        Op::Release => out.push(2),
        Op::Adopt => out.push(3),
        Op::Idle => out.push(4),
        Op::Forget => out.push(5),
    }
}

/// Read an [`Op`].
fn decode_op(input: &mut Reader<'_>) -> Result<Op, DecodeError> {
    match input.u8()? {
        0 => Ok(Op::Call),
        1 => Ok(Op::Migrate {
            to: NodeId(input.u64()?),
        }),
        2 => Ok(Op::Release),
        3 => Ok(Op::Adopt),
        4 => Ok(Op::Idle),
        5 => Ok(Op::Forget),
        other => Err(DecodeError::Op(other)),
    }
}

/// Append `grain` to `out`: type id, key length, key.
pub(crate) fn encode_grain(grain: &GrainId, out: &mut Vec<u8>) -> Result<(), DecodeError> {
    let key = grain.key.as_bytes();
    let len = u16::try_from(key.len()).map_err(|_| DecodeError::TooLong)?;
    out.extend_from_slice(&grain.type_id.0.to_be_bytes());
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(key);

    Ok(())
}

/// Read a grain written by [`encode_grain`].
pub(crate) fn decode_grain(input: &mut Reader<'_>) -> Result<GrainId, DecodeError> {
    let type_id = GrainTypeId(input.u32()?);
    let len = usize::from(input.u16()?);
    let key = GrainKey::from_canonical(input.take(len)?.to_vec());

    Ok(GrainId::new(type_id, key))
}

/// The unread part of a message.
pub(crate) struct Reader<'a>(pub(crate) &'a [u8]);

impl Reader<'_> {
    /// The next `len` bytes.
    pub(crate) fn take(&mut self, len: usize) -> Result<&[u8], DecodeError> {
        let (head, tail) = self.0.split_at_checked(len).ok_or(DecodeError::Truncated)?;
        self.0 = tail;
        Ok(head)
    }

    /// The next `N` bytes as an array.
    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let (head, tail) = self
            .0
            .split_first_chunk::<N>()
            .ok_or(DecodeError::Truncated)?;
        self.0 = tail;
        Ok(*head)
    }

    /// The next byte.
    pub(crate) fn u8(&mut self) -> Result<u8, DecodeError> {
        self.array::<1>().map(|[byte]| byte)
    }

    /// The next big-endian `u16`.
    pub(crate) fn u16(&mut self) -> Result<u16, DecodeError> {
        self.array().map(u16::from_be_bytes)
    }

    /// The next big-endian `u32`.
    pub(crate) fn u32(&mut self) -> Result<u32, DecodeError> {
        self.array().map(u32::from_be_bytes)
    }

    /// The next big-endian `u64`.
    pub(crate) fn u64(&mut self) -> Result<u64, DecodeError> {
        self.array().map(u64::from_be_bytes)
    }

    /// Everything left.
    pub(crate) fn rest(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.0).to_vec()
    }
}
