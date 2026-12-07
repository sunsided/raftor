//! Behaviour of the single-node grain runtime (ROADMAP step 1).

#[path = "../../examples/account/grain.rs"]
mod account;
mod accounts;
mod cluster;
mod codec;
mod deadline;
mod deadlock;
mod fencing;
mod gate;
#[cfg(test)]
mod gateway;
mod idle;
mod lease;
#[cfg(test)]
mod lobby;
mod migration;
mod one_way;
mod placement;
mod poison;
#[cfg(test)]
mod process;
mod quarantine;
#[cfg(test)]
mod raft_tcp;
mod registration;
mod reminders;
#[cfg(test)]
mod replicated;
#[cfg(test)]
mod storage;
mod support;
#[cfg(test)]
mod tcp;
#[cfg(all(test, feature = "otlp"))]
mod trace;
mod turns;
#[cfg(all(test, feature = "wasm"))]
mod wasm;
mod wire;
