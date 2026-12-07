//! [`Records`] applies the conditional write rule and keeps its records across snapshots.

use futures_util::stream;
use openraft::entry::RaftEntry as _;
use openraft::impls::EntryPayload;
use openraft::storage::RaftSnapshotBuilder as _;
use openraft::storage::RaftStateMachine as _;
use openraft::testing::log_id;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainTypeId;
use raftor_domain::storage::Etag;
use raftor_domain::storage::Stored;
use raftor_raft_store::FjallLogStore;
use raftor_replica::Op;
use raftor_replica::Records;
use tempfile::TempDir;

use crate::Replica;

/// Grain `key` of type 1.
fn grain(key: u64) -> GrainId {
    GrainId::new(GrainTypeId(1), GrainKey::from_u64(key))
}

/// The version written under `epoch` as the record's `version`th write.
fn etag(epoch: u64, version: u64) -> Etag {
    Etag {
        epoch: Epoch(epoch),
        version,
    }
}

/// Apply `ops` as the log entries from index 1 on.
async fn apply(records: &mut Records<Replica>, ops: Vec<Op>) {
    let entries = (1..).zip(ops).map(|(index, op)| {
        let entry = openraft::impls::Entry::<_, _>::new(
            log_id::<Replica>(1, 1, index),
            EntryPayload::Normal(op),
        );
        Ok((entry, None))
    });
    records
        .apply(stream::iter(entries))
        .await
        .expect("in-memory records apply");
}

#[tokio::test]
async fn writes_and_clears_follow_the_conditional_rule() {
    let mut records = Records::<Replica>::default();
    apply(
        &mut records,
        vec![
            Op::write(&grain(1), b"a".to_vec(), None, Epoch(2)),
            // Stale: expects no record.
            Op::write(&grain(1), b"stale".to_vec(), None, Epoch(2)),
            // Fenced: an older epoch with the right version.
            Op::write(&grain(1), b"old".to_vec(), Some(etag(2, 1)), Epoch(1)),
            Op::write(&grain(1), b"b".to_vec(), Some(etag(2, 1)), Epoch(3)),
            Op::write(&grain(2), b"c".to_vec(), None, Epoch(3)),
            // A clear with a stale version leaves the record.
            Op::clear(&grain(2), etag(2, 1)),
            Op::write(&grain(3), b"d".to_vec(), None, Epoch(3)),
            Op::clear(&grain(3), etag(3, 1)),
        ],
    )
    .await;

    assert_eq!(
        records.read(&grain(1)),
        Some(Stored {
            data: b"b".to_vec(),
            etag: etag(3, 2),
        })
    );
    assert_eq!(
        records.read(&grain(2)).map(|stored| stored.etag),
        Some(etag(3, 1))
    );
    assert_eq!(records.read(&grain(3)), None);
    assert_eq!(records.last_applied().map(|id| id.index()), Some(8));
}

#[tokio::test]
async fn records_survive_a_snapshot_and_a_restart() {
    let dir = TempDir::new().expect("temporary directory");
    let db = fjall::Database::builder(dir.path())
        .open()
        .expect("database");
    let store = || {
        FjallLogStore::<Replica>::group(db.clone(), 7)
            .and_then(|log| log.snapshots())
            .expect("snapshot store")
    };
    let mut records = Records::<Replica>::with_store(store()).expect("no snapshot yet");
    apply(
        &mut records,
        vec![Op::write(&grain(1), b"a".to_vec(), None, Epoch(1))],
    )
    .await;
    let snapshot = records.build_snapshot().await.expect("snapshot");

    let mut installed = Records::<Replica>::default();
    installed
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .expect("install");
    let restarted = Records::<Replica>::with_store(store()).expect("saved snapshot");
    for copy in [&installed, &restarted] {
        assert_eq!(copy.read(&grain(1)), records.read(&grain(1)));
        assert_eq!(copy.last_applied(), records.last_applied());
    }
}
