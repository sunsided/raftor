//! Two players, Alice and Bob, play through one lobby to a match, printing every message.

use std::collections::BTreeMap;
use std::error::Error;

use lobbyism_server::proto::ClientMsg;
use lobbyism_server::proto::MatchInfo;
use lobbyism_server::proto::PlayerId;
use lobbyism_server::proto::ServerMsg;

use super::grain::LobbiesRef;

/// The key of the one `Lobbies` grain: lobby ids are only unique within one state machine.
pub const KEY: &str = "lobbies";

/// Alice's player id; she hosts the lobby.
const ALICE: PlayerId = 1;

/// Bob's player id; he joins Alice's lobby.
const BOB: PlayerId = 2;

/// Alice creates a lobby and Bob joins it. Both ready up, Bob fails to start the match since
/// he is not the host, and Alice starts it. Returns Alice's and Bob's view of the match.
///
/// # Errors
///
/// When a call fails, or the lobby or the match does not come about.
pub async fn play(lobbies: &LobbiesRef) -> Result<(MatchInfo, MatchInfo), Box<dyn Error>> {
    let metadata = BTreeMap::from([("map".to_owned(), "arena".to_owned())]);
    let create = ClientMsg::CreateLobby {
        max_players: 2,
        metadata,
    };
    let lobby = send(lobbies, ALICE, &create)
        .await?
        .into_iter()
        .find_map(|message| match message {
            ServerMsg::Lobby(info) => Some(info.id),
            _ => None,
        })
        .ok_or("Alice got no lobby")?;

    send(lobbies, BOB, &ClientMsg::JoinLobby { lobby }).await?;
    for player in [ALICE, BOB] {
        send(lobbies, player, &ClientMsg::SetReady { ready: true }).await?;
    }
    let refused = send(lobbies, BOB, &ClientMsg::StartMatch).await?;
    let error = refused.iter().any(|m| matches!(m, ServerMsg::Error { .. }));
    if !error || refused.iter().any(|m| matches!(m, ServerMsg::Matched(_))) {
        return Err("Bob started the match, though he does not host the lobby".into());
    }

    let alice = matched(send(lobbies, ALICE, &ClientMsg::StartMatch).await?);
    let bob = matched(poll(lobbies, BOB).await?);
    match (alice, bob) {
        (Some(alice), Some(bob)) => Ok((alice, bob)),
        _ => Err("the match did not start for both players".into()),
    }
}

/// Send `message` as `player`, and print and return what waits for the player.
async fn send(
    lobbies: &LobbiesRef,
    player: PlayerId,
    message: &ClientMsg,
) -> Result<Vec<ServerMsg>, Box<dyn Error>> {
    println!("{} -> {message:?}", name(player));
    let inbox = lobbies
        .send(player, serde_json::to_string(message)?)
        .await?;
    read(player, &inbox.messages)
}

/// Print and return what waits for `player`.
async fn poll(lobbies: &LobbiesRef, player: PlayerId) -> Result<Vec<ServerMsg>, Box<dyn Error>> {
    let inbox = lobbies.poll(player).await?;
    read(player, &inbox.messages)
}

/// Decode `messages` for `player`, printing each.
fn read(player: PlayerId, messages: &[String]) -> Result<Vec<ServerMsg>, Box<dyn Error>> {
    let messages = messages
        .iter()
        .map(|message| serde_json::from_str(message))
        .collect::<Result<Vec<ServerMsg>, _>>()?;
    for message in &messages {
        println!("    {} <- {message:?}", name(player));
    }

    Ok(messages)
}

/// The match among `messages`, if one formed.
fn matched(messages: Vec<ServerMsg>) -> Option<MatchInfo> {
    messages.into_iter().find_map(|message| match message {
        ServerMsg::Matched(info) => Some(info),
        _ => None,
    })
}

/// The display name of `player`.
fn name(player: PlayerId) -> &'static str {
    match player {
        ALICE => "alice",
        BOB => "bob",
        _ => "someone",
    }
}
