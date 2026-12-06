//! Model test of [`TurnGate`]: random sequences of turn starts and ends must agree with a
//! plain list of the running turns.
//!
//! The model admits an exclusive turn only when nothing runs, and a shared turn only when no
//! exclusive turn runs. After every step the gate must report the same idle and exclusive
//! state as the model, and the model itself must never hold an exclusive turn next to any
//! other turn.

use proptest::prelude::*;
use raftor_domain::TurnKind;
use raftor_domain::turn::TurnGate;

/// One step against the gate.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// Offer a turn of this kind as the queue's head.
    Start(TurnKind),
    /// End the running turn at this position, modulo the number running.
    Finish(usize),
}

/// The turns the model thinks are running, in start order.
#[derive(Default)]
struct Model {
    /// Kinds of the running turns.
    running: Vec<TurnKind>,
}

impl Model {
    /// Whether the admission rules let a turn of kind `kind` start now.
    fn admits(&self, kind: TurnKind) -> bool {
        match kind {
            TurnKind::Exclusive => self.running.is_empty(),
            TurnKind::Shared => !self.running.contains(&TurnKind::Exclusive),
        }
    }

    /// Whether an exclusive turn runs.
    fn is_exclusive(&self) -> bool {
        self.running.contains(&TurnKind::Exclusive)
    }
}

/// Any [`TurnKind`].
fn kind() -> impl Strategy<Value = TurnKind> {
    prop_oneof![Just(TurnKind::Exclusive), Just(TurnKind::Shared)]
}

/// Any [`Step`]; starts outnumber ends so the gate gets busy.
fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        2 => kind().prop_map(Step::Start),
        1 => any::<usize>().prop_map(Step::Finish),
    ]
}

/// Apply `step` to both the gate and the model, checking that admission agrees.
fn apply(gate: &mut TurnGate, model: &mut Model, step: Step) -> Result<(), TestCaseError> {
    match step {
        Step::Start(kind) => {
            let expected = model.admits(kind);

            prop_assert_eq!(gate.try_start(kind), expected, "admission of {:?}", kind);
            if expected {
                model.running.push(kind);
            }
        }
        Step::Finish(position) => {
            // `None` when nothing runs: then there is nothing to finish.
            if let Some(index) = position.checked_rem(model.running.len()) {
                gate.finish(model.running.remove(index));
            }
        }
    }

    Ok(())
}

proptest! {
    /// The gate admits exactly what the model admits and reports the same state.
    #[test]
    fn gate_matches_model(steps in prop::collection::vec(step(), 0..200)) {
        let (mut gate, mut model) = (TurnGate::default(), Model::default());

        for step in steps {
            apply(&mut gate, &mut model, step)?;

            prop_assert_eq!(gate.is_idle(), model.running.is_empty());
            prop_assert_eq!(gate.is_exclusive(), model.is_exclusive());
            prop_assert!(
                !model.is_exclusive() || model.running.len() == 1,
                "an exclusive turn runs next to another turn"
            );
        }
    }
}
