//! Integration tests of the replica group's state machine.

mod cluster;
mod groups;
mod records;
mod suite;

openraft::declare_raft_types!(
    /// A replica group's types on tokio, as the tests run it.
    pub Replica:
        D = raftor_replica::Op,
        R = raftor_replica::Outcome,
        Node = openraft::BasicNode,
);
