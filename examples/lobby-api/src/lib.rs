//! The `Lobbies` interface: what a caller of the lobby example's grain needs, without the
//! grain's implementation or `lobbyism-server`. The server implements it, and clients and
//! other grains call it through [`LobbiesRef`].

/// The messages waiting for a player, as `lobbyism` JSON `ServerMsg`s, oldest first.
#[derive(Debug, Default, PartialEq, Eq, raftor::Message)]
pub struct Inbox {
    /// The messages.
    #[id(1)]
    pub messages: Vec<String>,
}

/// All lobbies and matchmaking queues of `lobbyism`, with a mailbox per player.
///
/// Requests and replies are `lobbyism`'s JSON wire messages, carried as strings. A client
/// cannot be pushed to, so the messages `lobbyism` addresses to a player wait in that
/// player's mailbox until the player sends or polls.
#[raftor::interface(id = 0x2001, version = 1, grain = 2)]
pub trait Lobbies {
    /// Apply `request`, a JSON `ClientMsg` from `player`, and return the player's mailbox.
    /// Refused when the JSON is no `ClientMsg`, or no state machine can be created.
    #[method(id = 1)]
    fn send(&self, player: u64, request: String) -> Result<Inbox, String>;

    /// Take the messages waiting for `player`.
    #[method(id = 2)]
    fn poll(&self, player: u64) -> Result<Inbox, String>;
}
