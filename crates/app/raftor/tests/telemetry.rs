//! Every turn runs in a tracing span that names the grain, its type, the method and the turn
//! kind (ADR 0012).
//!
//! A test binary of its own: tracing caches per callsite whether any subscriber is
//! interested, and other tests running in parallel threads without a subscriber would race
//! that cache.

#[path = "../../../../examples/account/grain.rs"]
mod account;

use std::fmt::Debug;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::Mutex;

use tracing::field::Field;
use tracing::field::Visit;
use tracing::span::Attributes;
use tracing::span::Id;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::SubscriberExt;

use raftor::Node;

use crate::account::Account;
use crate::account::AccountRef;

/// Records every new span as `name field=value …`.
#[derive(Clone, Default)]
struct Spans(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> Layer<S> for Spans {
    fn on_new_span(&self, attrs: &Attributes<'_>, _id: &Id, _ctx: Context<'_, S>) {
        let mut line = attrs.metadata().name().to_owned();
        attrs.record(&mut Fields(&mut line));
        self.0
            .lock()
            .expect("no test panics while it records")
            .push(line);
    }
}

/// Appends ` field=value` for every recorded field.
struct Fields<'a>(&'a mut String);

impl Visit for Fields<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        // Writing to a String cannot fail.
        write!(self.0, " {}={value:?}", field.name()).ok();
    }
}

/// An exclusive and a shared call each produce one `turn` span with their method and kind.
#[tokio::test(start_paused = true)]
async fn turns_are_traced() {
    let spans = Spans::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(spans.clone()));
    let node = Node::builder().grain::<Account>().build();
    let account: AccountRef = node.get(5);

    account.deposit(1).await.unwrap();
    account.balance().await.unwrap();

    let turns: Vec<String> = spans
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line.starts_with("turn "))
        .map(|line| {
            // The wait in the mailbox is wall-clock time: only its presence is checked.
            let (fields, waited) = line
                .split_once(" queue_ms=")
                .expect("a turn records its wait");
            assert!(waited.parse::<f64>().is_ok(), "{line}");
            fields.to_owned()
        })
        .collect();

    assert_eq!(
        turns,
        [
            "turn grain=1/5 grain_type=1 method=1 kind=Exclusive",
            "turn grain=1/5 grain_type=1 method=3 kind=Shared",
        ]
    );
}
