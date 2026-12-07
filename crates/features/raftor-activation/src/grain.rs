//! The [`Grain`] trait that `#[raftor::grain]` implements, and the held [`Reply`].

use std::convert::Infallible;

use raftor_codec::Message;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::TurnKind;
use raftor_domain::remote::Placement;

use crate::ExclusiveContext;
use crate::GrainRef;
use crate::SharedContext;
use crate::wire;

/// A grain type. Implemented by `#[raftor::grain]` on the grain's `impl` block.
///
/// Grain types must be `Sync` as well as `Send`: a shared turn's future holds `&Self` across
/// `.await`, and the activation task that polls it can move between threads (ADR 0005,
/// amendment 2026-12-06).
pub trait Grain: Default + Send + Sync + Sized + 'static {
    /// The grain type's stable id, `type_id = …`.
    const TYPE_ID: GrainTypeId;
    /// The id of the interface this type implements, `interface = …`.
    const INTERFACE_ID: InterfaceId;
    /// The interface version this type serves, `version = …`.
    const VERSION: u16;
    /// The oldest interface version whose calls this type still accepts, `min_version = …`
    /// (issue #123): during a rolling upgrade, a node on the new version serves callers
    /// still on the old one. Defaults to [`Grain::VERSION`]; never above it.
    const MIN_VERSION: u16 = Self::VERSION;
    /// Whether shared turns run as parallel tasks (`#[grain(parallel)]`) instead of
    /// interleaving on the activation's task.
    const PARALLEL: bool;
    /// Whether the output gate is off (`#[grain(unconfirmed)]`): replies and one-way
    /// messages leave as soon as they exist instead of after the turn's commit, so a caller
    /// may see an effect that a failed commit later undoes (ADR 0004).
    const UNCONFIRMED: bool = false;
    /// Where the Shard Owner activates grains of this type (`#[grain(prefer_local)]`,
    /// issue #127); [`Placement::Owner`] by default.
    const PLACEMENT: Placement = Placement::Owner;
    /// Whether calls to this type never leave their node (`#[grain(local)]`): they are not
    /// encoded, so no other node and no client can make them.
    const LOCAL: bool = false;
    /// Whether a single activation of this type stays where it is (`#[grain(immovable)]`,
    /// issue #128): its owner refuses to migrate it.
    const IMMOVABLE: bool = false;

    /// The persisted Grain State, `state = …`; `()` for a grain that keeps nothing.
    type State: Message + Send + Sync + 'static;
    /// One variant per method: its arguments and the caller's reply channel.
    type Request: Send + 'static;

    /// Whether `request` runs as an exclusive or a shared turn.
    fn kind(request: &Self::Request) -> TurnKind;

    /// The stable method id of `request`, for tracing.
    fn method_id(request: &Self::Request) -> MethodId;

    /// Run an exclusive turn for `request`. Its reply is held until the turn's commit.
    fn exclusive<'a, 'b: 'a>(
        &'a mut self,
        ctx: &'a mut ExclusiveContext<'b, Self>,
        request: Self::Request,
    ) -> BoxFuture<'a, Reply>;

    /// Run a shared turn for `request`.
    fn shared<'a>(
        &'a self,
        ctx: SharedContext<'a, Self>,
        request: Self::Request,
    ) -> BoxFuture<'a, Reply>;

    /// Run when the activation is created, after its state is loaded, as an exclusive turn.
    ///
    /// An error or a panic fails the activation; repeated failures quarantine the grain.
    fn activate<'a, 'b: 'a>(
        &'a mut self,
        ctx: &'a mut ExclusiveContext<'b, Self>,
    ) -> BoxFuture<'a, Result<(), String>> {
        let _ = ctx;
        Box::pin(async { Ok(()) })
    }

    /// The migration context of an activation that moves to another node (issue #128),
    /// taken once its queued turns ran and before it goes: in-memory data the grain wants
    /// to keep, beyond its persisted state. `#[dehydrate]`; empty by default.
    fn dehydrate(&mut self) -> Vec<u8> {
        Vec::new()
    }

    /// Take the migration context that [`Grain::dehydrate`] made on the node the activation
    /// moved from, before [`Grain::activate`] runs. `#[rehydrate]`; ignores it by default.
    /// A panic loses the context: the grain starts as `Self::default()` with its persisted
    /// state, as when no context arrives.
    fn rehydrate(&mut self, context: &[u8]) {
        let _ = context;
    }

    /// Run when the timer `name` fires, as an exclusive turn.
    fn timer<'a, 'b: 'a>(
        &'a mut self,
        ctx: &'a mut ExclusiveContext<'b, Self>,
        name: &'static str,
    ) -> BoxFuture<'a, ()> {
        let _ = (ctx, name);
        Box::pin(async {})
    }

    /// Run when the reminder `name` fires, as an exclusive turn. `missed` counts the earlier
    /// ticks that did not fire, after an outage; 0 when on time. A reminder fires at least
    /// once per tick: a turn that does not commit fires again.
    fn reminder<'a, 'b: 'a>(
        &'a mut self,
        ctx: &'a mut ExclusiveContext<'b, Self>,
        name: &'a str,
        missed: u64,
    ) -> BoxFuture<'a, ()> {
        let _ = (ctx, name, missed);
        Box::pin(async {})
    }

    /// Answer `request` with `error` without running it, as when the node stops serving.
    /// By default the request is dropped, which its caller sees as
    /// [`CallError::Poisoned`]; generated grains answer with `error` itself.
    fn fail(request: Self::Request, error: CallError) {
        let _ = (request, error);
    }

    /// Encode `request` for a call on another node; `None` for a grain declared
    /// `#[grain(local)]`, whose calls never leave the node.
    fn encode_call(request: Self::Request) -> Option<wire::EncodedCall> {
        let _ = request;
        None
    }

    /// Run the call of `method` with encoded `args`, sent by another node, on `target`, and
    /// encode its reply. A `local` grain answers [`CallError::Unavailable`].
    fn call_encoded(
        target: GrainRef<Self>,
        method: MethodId,
        args: &[u8],
    ) -> BoxFuture<'static, Vec<u8>> {
        let _ = (target, method, args);
        Box::pin(std::future::ready(wire::encode_failure(
            CallError::Unavailable,
        )))
    }
}

/// The channel a caller waits on for the result of a method returning `T` or failing with
/// `E`.
pub type Replier<T, E> = tokio::sync::oneshot::Sender<Result<T, CallError<E>>>;

/// Hold `result` for `replier` until the output gate opens.
pub fn reply<T, E>(replier: Replier<T, E>, result: Result<T, CallError<E>>) -> Reply
where
    T: Send + 'static,
    E: Send + 'static,
{
    Reply::new(move |failure| {
        // The caller may have stopped waiting; then nobody needs the reply.
        replier
            .send(match failure {
                Some(error) => Err(error.widen()),
                None => result,
            })
            .ok();
    })
}

/// A turn's result, not yet sent to its caller.
///
/// The output gate (ADR 0004) holds it until the turn's commit point, then sends
/// the result, or an infrastructure error in its place if the commit failed.
pub struct Reply(Box<dyn FnOnce(Option<CallError>) + Send>);

impl Reply {
    /// Wrap `send`, which receives `None` to send the turn's own result or `Some(error)` to
    /// send `error` instead.
    pub fn new(send: impl FnOnce(Option<CallError>) + Send + 'static) -> Self {
        Self(Box::new(send))
    }

    /// Send the turn's result to the caller.
    pub(crate) fn deliver(self) {
        (self.0)(None);
    }

    /// Send `error` to the caller instead of the turn's result.
    pub(crate) fn fail(self, error: CallError<Infallible>) {
        (self.0)(Some(error));
    }
}
