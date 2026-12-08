//! The lobby example's grain: `lobbyism-server`'s lobby and matchmaking state machine,
//! with a mailbox per player, behind the `Lobbies` interface of `lobby-api`.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::PoisonError;

use lobby_api::Inbox;
use lobbyism_server::Config;
use lobbyism_server::Core;
use lobbyism_server::MatchboxIssuer;
use lobbyism_server::Outbox;
use lobbyism_server::proto::ClientMsg;
use lobbyism_server::proto::PlayerId;
use lobbyism_server::proto::ServerMsg;
use raftor::ExclusiveContext;

/// The matchbox signaling server that match tickets point at; the example runs none.
const SIGNALING: &str = "ws://127.0.0.1:3536";

/// The most messages a mailbox keeps; the oldest go first.
const MAILBOX: usize = 64;

/// All lobbies and matchmaking queues, and the messages not yet picked up.
///
/// Kept in memory only: `Core` has no encoding, so the lobbies end with the activation.
#[derive(Default)]
pub struct LobbiesGrain {
    /// The state machine, created on the first request. Behind a mutex only because a grain
    /// must be `Sync` and `Core` is not; exclusive turns reach it through `get_mut`.
    core: Option<Mutex<Core<MatchboxIssuer>>>,
    /// The messages waiting for each player.
    // shortcut: a mailbox lives until the grain deactivates; drop it on disconnect once
    // players can disconnect.
    mailboxes: HashMap<PlayerId, VecDeque<ServerMsg>>,
}

#[raftor::grain(implements = lobby_api::Lobbies)]
impl LobbiesGrain {
    /// [`lobby_api::LobbiesRef::send`].
    #[method]
    fn send(
        &mut self,
        _ctx: &mut ExclusiveContext<'_, Self>,
        player: PlayerId,
        request: String,
    ) -> Result<Inbox, String> {
        let message: ClientMsg =
            serde_json::from_str(&request).map_err(|error| format!("not a request: {error}"))?;
        let outbox = self.core()?.handle(player, message);
        self.deliver(outbox);
        self.take(player)
    }

    /// [`lobby_api::LobbiesRef::poll`].
    #[method]
    fn poll(
        &mut self,
        _ctx: &mut ExclusiveContext<'_, Self>,
        player: PlayerId,
    ) -> Result<Inbox, String> {
        self.take(player)
    }
}

impl LobbiesGrain {
    /// The state machine, created on first use with `lobbyism`'s default rules.
    fn core(&mut self) -> Result<&mut Core<MatchboxIssuer>, String> {
        let core = if let Some(core) = self.core.take() {
            self.core.insert(core)
        } else {
            let issuer = MatchboxIssuer::new(SIGNALING)?;
            self.core
                .insert(Mutex::new(Core::new(Config::default(), issuer)))
        };

        Ok(core.get_mut().unwrap_or_else(PoisonError::into_inner))
    }

    /// Put each message of `outbox` into its player's mailbox.
    fn deliver(&mut self, outbox: Outbox) {
        for (player, message) in outbox {
            let mailbox = self.mailboxes.entry(player).or_default();
            if mailbox.len() >= MAILBOX {
                mailbox.pop_front();
            }
            mailbox.push_back(message);
        }
    }

    /// Empty `player`'s mailbox into an [`Inbox`].
    fn take(&mut self, player: PlayerId) -> Result<Inbox, String> {
        let messages = self.mailboxes.remove(&player).unwrap_or_default();
        let messages = messages
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<_, _>>()
            .map_err(|error| error.to_string())?;

        Ok(Inbox { messages })
    }
}
