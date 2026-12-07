//! One-way messages and the output gate (ADR 0004): a one-way message sent from an exclusive
//! turn leaves at the turn's commit point, and is discarded if the turn is poisoned.
//! `#[grain(unconfirmed)]` grains send at once.

use std::time::Duration;

use raftor::CallError;
use raftor::ExclusiveContext;

use crate::support::Log;
use crate::support::node;

/// Receives one-way notes and answers questions, logging both.
#[derive(Default)]
pub struct Inbox;

#[raftor::grain(type_id = 70, local)]
impl Inbox {
    /// Log `text`; callers do not wait.
    #[method(id = 1, one_way)]
    fn note(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, log: Log, text: String) {
        log.push(&text);
    }

    /// Log a question and answer it; callers wait.
    #[method(id = 2)]
    fn ask(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, log: Log) -> u8 {
        log.push("asked");
        42
    }
}

/// Sends notes to [`Inbox`] 1 at different points of its turns.
#[derive(Default)]
pub struct Sender;

#[raftor::grain(type_id = 71, local)]
impl Sender {
    /// Send a note, wait, persist, wait, end.
    #[method(id = 1)]
    async fn send_then_persist(&mut self, ctx: &mut ExclusiveContext<'_, Self>, log: Log) {
        note(&ctx.get(1), &log);
        tokio::time::sleep(Duration::from_secs(1)).await;
        log.push("persisting");
        ctx.persist()
            .await
            .expect("memory storage accepts the write");
        tokio::time::sleep(Duration::from_secs(1)).await;
        log.push("end");
    }

    /// Send a note, wait, end.
    #[method(id = 2)]
    async fn send_then_end(&mut self, ctx: &mut ExclusiveContext<'_, Self>, log: Log) {
        note(&ctx.get(1), &log);
        tokio::time::sleep(Duration::from_secs(1)).await;
        log.push("end");
    }

    /// Send a note, then panic before the commit point.
    #[method(id = 3)]
    #[expect(clippy::panic, reason = "the panic is the fault under test")]
    fn send_then_panic(&mut self, ctx: &mut ExclusiveContext<'_, Self>, log: Log) {
        note(&ctx.get(1), &log);
        panic!("grain bug");
    }

    /// Ask [`Inbox`] 1 a question mid-turn, then end.
    #[method(id = 4)]
    async fn ask_mid_turn(&mut self, ctx: &mut ExclusiveContext<'_, Self>, log: Log) -> u8 {
        let inbox: InboxRef = ctx.get(1);
        let answer = inbox.ask(log.clone()).await.expect("the inbox answers");
        log.push("end");
        answer
    }
}

/// Like [`Sender`], with the output gate off.
#[derive(Default)]
pub struct EagerSender;

#[raftor::grain(type_id = 72, unconfirmed, local)]
impl EagerSender {
    /// Send a note, wait, end.
    #[method(id = 1)]
    async fn send_then_end(&mut self, ctx: &mut ExclusiveContext<'_, Self>, log: Log) {
        note(&ctx.get(1), &log);
        tokio::time::sleep(Duration::from_secs(1)).await;
        log.push("end");
    }
}

/// Send the note `"note"` to `inbox` and log that it was sent.
fn note(inbox: &InboxRef, log: &Log) {
    inbox
        .note(log.clone(), "note".to_owned())
        .expect("the inbox is not quarantined");
    log.push("sent");
}

/// A node hosting the three grain types.
fn three_grains() -> raftor::Node {
    node()
        .grain::<Inbox>()
        .grain::<Sender>()
        .grain::<EagerSender>()
        .build()
}

/// A one-way message sent before `persist` leaves at the persist, not at the end of the turn.
#[tokio::test(start_paused = true)]
async fn one_way_leaves_at_persist() {
    let node = three_grains();
    let log = Log::default();
    let sender: SenderRef = node.get(1);

    sender
        .send_then_persist(log.clone())
        .await
        .expect("turn ends");

    assert_eq!(log.events(), ["sent", "persisting", "note", "end"]);
}

/// Without `persist`, a one-way message leaves when the turn commits at its end.
#[tokio::test(start_paused = true)]
async fn one_way_leaves_at_turn_end() {
    let node = three_grains();
    let log = Log::default();
    let sender: SenderRef = node.get(1);

    sender.send_then_end(log.clone()).await.expect("turn ends");
    tokio::time::sleep(Duration::from_secs(1)).await;

    assert_eq!(log.events(), ["sent", "end", "note"]);
}

/// A one-way message of a poisoned turn is discarded.
#[tokio::test(start_paused = true)]
async fn one_way_of_poisoned_turn_is_discarded() {
    let node = three_grains();
    let log = Log::default();
    let sender: SenderRef = node.get(1);

    assert_eq!(
        sender.send_then_panic(log.clone()).await,
        Err(CallError::Poisoned)
    );
    tokio::time::sleep(Duration::from_secs(1)).await;

    assert_eq!(log.events(), ["sent"]);
}

/// A request-response call made mid-turn leaves at once, before the turn ends.
#[tokio::test(start_paused = true)]
async fn mid_turn_call_leaves_at_once() {
    let node = three_grains();
    let log = Log::default();
    let sender: SenderRef = node.get(1);

    assert_eq!(sender.ask_mid_turn(log.clone()).await, Ok(42));

    assert_eq!(log.events(), ["asked", "end"]);
}

/// An `unconfirmed` grain's one-way message is not held.
#[tokio::test(start_paused = true)]
async fn unconfirmed_one_way_is_not_held() {
    let node = three_grains();
    let log = Log::default();
    let sender: EagerSenderRef = node.get(1);

    sender.send_then_end(log.clone()).await.expect("turn ends");

    assert_eq!(log.events(), ["sent", "note", "end"]);
}

/// A one-way message sent from outside any grain is queued at once.
#[tokio::test(start_paused = true)]
async fn one_way_from_outside_is_sent_at_once() {
    let node = three_grains();
    let log = Log::default();
    let inbox: InboxRef = node.get(1);

    inbox
        .note(log.clone(), "hello".to_owned())
        .expect("the inbox is not quarantined");
    tokio::time::sleep(Duration::from_millis(1)).await;

    assert_eq!(log.events(), ["hello"]);
}
