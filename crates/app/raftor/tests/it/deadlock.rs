//! Call cycles into busy activations fail at once (ADR 0005).

use raftor::CallError;
use raftor::ExclusiveContext;
use raftor::SharedContext;

use crate::support::node;

/// A grain that forwards a call along a path of grains.
#[derive(Default)]
pub struct Relay;

#[raftor::grain(type_id = 60, local)]
impl Relay {
    /// Exclusive: call the first grain on `path` with the rest of it.
    #[method(id = 1)]
    async fn forward(
        &mut self,
        ctx: &mut ExclusiveContext<'_, Self>,
        path: Vec<u64>,
    ) -> Result<(), String> {
        let Some((&next, rest)) = path.split_first() else {
            return Ok(());
        };
        let relay: RelayRef = ctx.get(next);

        relay
            .forward(rest.to_vec())
            .await
            .map_err(|e| e.to_string())
    }

    /// Shared: call the first grain on `path` with the rest of it.
    #[method(id = 2)]
    async fn peek(&self, ctx: &SharedContext<'_, Self>, path: Vec<u64>) -> Result<(), String> {
        let Some((&next, rest)) = path.split_first() else {
            return Ok(());
        };
        let relay: RelayRef = ctx.get(next);

        relay.peek(rest.to_vec()).await.map_err(|e| e.to_string())
    }
}

/// 1 → 2 → 1 with exclusive turns would wait forever; it fails with `Deadlock` instead.
#[tokio::test(start_paused = true)]
async fn exclusive_cycle_fails_fast() {
    let node = node().grain::<Relay>().build();
    let relay: RelayRef = node.get(1);

    let result = relay.forward(vec![2, 1]).await;

    assert_eq!(
        result,
        Err(CallError::Application(
            CallError::<String>::Deadlock.to_string()
        ))
    );
}

/// 1 → 2 → 1 with shared turns may re-enter: the second turn of 1 runs alongside the first.
#[tokio::test(start_paused = true)]
async fn shared_cycle_reenters() {
    let node = node().grain::<Relay>().build();
    let relay: RelayRef = node.get(1);

    assert_eq!(relay.peek(vec![2, 1]).await, Ok(()));
}
