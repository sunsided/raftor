// SPDX-FileCopyrightText: Databend Labs and openraft contributors
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Ported from openraft v0.10.2, examples/log-fjall/src/test.rs.

use std::sync::Arc;

use openraft::RaftLogReader;
use openraft::StorageError;
use openraft::Vote;
use openraft::alias::LogIdOf;
use openraft::alias::SnapshotMetaOf;
use openraft::alias::StoredMembershipOf;
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::storage::RaftLogStorage;
use openraft::testing::blank_ent;
use openraft::testing::log::StoreBuilder;
use openraft::testing::log::Suite;
use openraft::testing::log_id;
use openraft::type_config::TypeConfigExt;
use openraft_memstore::BlockConfig;
use openraft_memstore::MemStateMachine;
use openraft_memstore::TypeConfig;
use tempfile::TempDir;

use crate::FjallLogStore;
use crate::SnapshotKeeper;

/// Builds a `FjallLogStore` in a fresh temporary directory.
///
/// The directory is returned as the guard `G`, so it lives as long as the test
/// and is removed after it.
struct FjallStoreBuilder {}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's StoreBuilder is async, while opening the store is synchronous"
)]
impl StoreBuilder<TypeConfig, FjallLogStore<TypeConfig>, Arc<MemStateMachine>, TempDir>
    for FjallStoreBuilder
{
    async fn build(
        &self,
    ) -> Result<(TempDir, FjallLogStore<TypeConfig>, Arc<MemStateMachine>), StorageError<TypeConfig>>
    {
        let temp_dir =
            TempDir::new().map_err(|e| StorageError::write(TypeConfig::err_from_error(&e)))?;

        let log_store = FjallLogStore::open(temp_dir.path())
            .map_err(|e| StorageError::write(TypeConfig::err_from_error(&e)))?;

        let sm = Arc::new(MemStateMachine::new(BlockConfig::default()));

        Ok((temp_dir, log_store, sm))
    }
}

#[test]
fn test_fjall_log_store() {
    TypeConfig::run(async {
        Suite::test_all(FjallStoreBuilder {}).await.unwrap();
    });
}

/// Builds the store of group 7 in a database whose groups 6 and 8 already hold a vote and
/// entries, so that a scan leaving group 7's keys would see them.
struct GroupStoreBuilder {}

impl StoreBuilder<TypeConfig, FjallLogStore<TypeConfig>, Arc<MemStateMachine>, TempDir>
    for GroupStoreBuilder
{
    async fn build(
        &self,
    ) -> Result<(TempDir, FjallLogStore<TypeConfig>, Arc<MemStateMachine>), StorageError<TypeConfig>>
    {
        let temp_dir =
            TempDir::new().map_err(|e| StorageError::write(TypeConfig::err_from_error(&e)))?;
        let db = fjall::Database::builder(temp_dir.path())
            .open()
            .map_err(|e| StorageError::write(TypeConfig::err_from_error(&e)))?;
        for neighbour in [6, 8] {
            fill(&mut FjallLogStore::group(db.clone(), neighbour).unwrap()).await;
        }

        let log_store = FjallLogStore::group(db, 7)
            .map_err(|e| StorageError::write(TypeConfig::err_from_error(&e)))?;
        let sm = Arc::new(MemStateMachine::new(BlockConfig::default()));

        Ok((temp_dir, log_store, sm))
    }
}

/// Give `store` a vote, a committed log id and entries 1 to 20 of term 9.
async fn fill(store: &mut FjallLogStore<TypeConfig>) {
    store.save_vote(&Vote::new(9, 9)).await.unwrap();
    let (tx, rx) = TypeConfig::oneshot();
    let entries = (1..=20).map(|index| blank_ent::<TypeConfig>(9, 9, index));
    store.append(entries, IOFlushed::signal(tx)).await.unwrap();
    rx.await.unwrap().unwrap();
    store
        .save_committed(Some(log_id::<TypeConfig>(9, 9, 20)))
        .await
        .unwrap();
}

#[test]
fn a_group_passes_the_suite_among_other_groups() {
    TypeConfig::run(async {
        Suite::test_all(GroupStoreBuilder {}).await.unwrap();
    });
}

#[test]
fn a_group_leaves_other_groups_alone() {
    TypeConfig::run(async {
        let temp_dir = TempDir::new().unwrap();
        let db = fjall::Database::builder(temp_dir.path()).open().unwrap();
        let mut groups = [6, 7, 8].map(|group| FjallLogStore::group(db.clone(), group).unwrap());
        for store in &mut groups {
            fill(store).await;
            store.snapshots().unwrap().save(b"before").unwrap();
        }

        let [low, middle, high] = &mut groups;
        middle.purge(log_id::<TypeConfig>(9, 9, 5)).await.unwrap();
        middle
            .truncate_after(Some(log_id::<TypeConfig>(9, 9, 10)))
            .await
            .unwrap();
        middle.save_vote(&Vote::new(10, 1)).await.unwrap();
        middle.snapshots().unwrap().save(b"after").unwrap();

        let indexes = |entries: Vec<_>| entries.iter().map(RaftEntry::index).collect::<Vec<_>>();
        assert_eq!(
            (6..=10).collect::<Vec<_>>(),
            indexes(middle.try_get_log_entries(..).await.unwrap())
        );
        assert_eq!(
            Some(log_id::<TypeConfig>(9, 9, 10)),
            middle.get_log_state().await.unwrap().last_log_id
        );
        // A group between and beside filled ones that never wrote reads back as empty.
        let mut empty = FjallLogStore::<TypeConfig>::group(db.clone(), 9).unwrap();
        let state = empty.get_log_state().await.unwrap();
        assert_eq!((None, None), (state.last_purged_log_id, state.last_log_id));
        assert!(empty.try_get_log_entries(..).await.unwrap().is_empty());
        assert_eq!(None, empty.read_vote().await.unwrap());
        assert_eq!(None, empty.snapshots().unwrap().load().unwrap());

        for other in [low, high] {
            assert_eq!(
                (1..=20).collect::<Vec<_>>(),
                indexes(other.try_get_log_entries(..).await.unwrap())
            );
            let state = other.get_log_state().await.unwrap();
            assert_eq!(None, state.last_purged_log_id);
            assert_eq!(Some(log_id::<TypeConfig>(9, 9, 20)), state.last_log_id);
            assert_eq!(Some(Vote::new(9, 9)), other.read_vote().await.unwrap());
            assert_eq!(
                Some(b"before".to_vec()),
                other.snapshots().unwrap().load().unwrap()
            );
        }
    });
}

#[test]
fn test_reopen_reads_back_vote_and_logs() {
    TypeConfig::run(async {
        let temp_dir = TempDir::new().unwrap();
        let vote = Vote::new(1, 2);

        tracing::info!(
            "--- write a vote, 5 entries and a committed id, purge 2, truncate 1, then close"
        );
        {
            let mut store = FjallLogStore::<TypeConfig>::open(temp_dir.path()).unwrap();
            store.save_vote(&vote).await.unwrap();

            let (tx, rx) = TypeConfig::oneshot();
            let entries = (1..=5).map(|index| blank_ent::<TypeConfig>(1, 2, index));
            store.append(entries, IOFlushed::signal(tx)).await.unwrap();
            rx.await.unwrap().unwrap();

            store
                .save_committed(Some(log_id::<TypeConfig>(1, 2, 3)))
                .await
                .unwrap();
            store.purge(log_id::<TypeConfig>(1, 2, 2)).await.unwrap();
            store
                .truncate_after(Some(log_id::<TypeConfig>(1, 2, 4)))
                .await
                .unwrap();
        }

        tracing::info!("--- reopen: everything written before closing is read back");
        {
            let mut store = FjallLogStore::<TypeConfig>::open(temp_dir.path()).unwrap();
            assert_eq!(Some(vote), store.read_vote().await.unwrap());
            assert_eq!(
                Some(log_id::<TypeConfig>(1, 2, 3)),
                store.read_committed().await.unwrap()
            );

            let state = store.get_log_state().await.unwrap();
            assert_eq!(
                Some(log_id::<TypeConfig>(1, 2, 2)),
                state.last_purged_log_id
            );
            assert_eq!(Some(log_id::<TypeConfig>(1, 2, 4)), state.last_log_id);

            let entries = store.try_get_log_entries(..).await.unwrap();
            assert_eq!(
                vec![3, 4],
                entries.iter().map(RaftEntry::index).collect::<Vec<_>>()
            );
        }
    });
}

#[test]
fn many_appends_in_flight_complete_and_are_durable() {
    TypeConfig::run(async {
        let temp_dir = TempDir::new().unwrap();

        tracing::info!("--- append 500 entries one by one without waiting, drop the store");
        let mut flushed = Vec::new();
        {
            let mut store = FjallLogStore::<TypeConfig>::open(temp_dir.path()).unwrap();
            for index in 1..=500 {
                let (tx, rx) = TypeConfig::oneshot();
                let entry = blank_ent::<TypeConfig>(1, 2, index);
                store.append([entry], IOFlushed::signal(tx)).await.unwrap();
                flushed.push(rx);
            }
        }

        tracing::info!("--- dropping the store completed every queued append");
        for rx in flushed {
            rx.await.unwrap().unwrap();
        }

        tracing::info!("--- reopen: every appended entry is read back");
        let mut store = FjallLogStore::<TypeConfig>::open(temp_dir.path()).unwrap();
        let entries = store.try_get_log_entries(..).await.unwrap();
        assert_eq!(
            (1..=500).collect::<Vec<_>>(),
            entries.iter().map(RaftEntry::index).collect::<Vec<_>>()
        );
    });
}

#[test]
fn keeper_saves_meta_and_data_after_the_format_byte() {
    let temp_dir = TempDir::new().unwrap();
    let store = FjallLogStore::<TypeConfig>::open(temp_dir.path()).unwrap();
    let snapshots = store.snapshots().unwrap();
    let mut keeper = SnapshotKeeper::<TypeConfig>::with_store(snapshots.clone(), 3..=5).unwrap();
    let meta = SnapshotMetaOf::<TypeConfig> {
        last_log_id: Some(log_id::<TypeConfig>(1, 2, 3)),
        last_membership: StoredMembershipOf::<TypeConfig>::default(),
    };
    keeper.keep(meta.clone(), vec![5, 9]).unwrap();

    // The layout the state machines wrote before the keeper: the format byte, then a
    // postcard struct of the meta and the data, which is their encodings in a row.
    let mut saved = vec![5];
    saved.extend(postcard::to_allocvec(&meta).unwrap());
    saved.extend(postcard::to_allocvec(&vec![5_u8, 9]).unwrap());
    assert_eq!(Some(saved.clone()), snapshots.load().unwrap());

    saved[0] = 3;
    snapshots.save(&saved).unwrap();
    let older = SnapshotKeeper::<TypeConfig>::with_store(snapshots.clone(), 3..=5).unwrap();
    assert_eq!(Some([5, 9].as_slice()), older.data());
    assert_eq!(meta, older.current().unwrap().meta);

    saved[0] = 6;
    snapshots.save(&saved).unwrap();
    let err = SnapshotKeeper::<TypeConfig>::with_store(snapshots, 3..=5)
        .err()
        .unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn stored_values_carry_the_format_version() {
    let log_id = log_id::<TypeConfig>(3, 1, 7);

    let bytes = crate::serialize(&log_id).unwrap();
    assert_eq!(bytes.first(), Some(&crate::FORMAT_VERSION));
    assert_eq!(
        crate::deserialize::<LogIdOf<TypeConfig>>(&bytes).unwrap(),
        log_id
    );

    let mut other_version = bytes.clone();
    other_version[0] = crate::FORMAT_VERSION.wrapping_add(1);
    let err = crate::deserialize::<LogIdOf<TypeConfig>>(&other_version).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    let mut trailing = bytes;
    trailing.push(0);
    let err = crate::deserialize::<LogIdOf<TypeConfig>>(&trailing).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    let err = crate::deserialize::<LogIdOf<TypeConfig>>(&[]).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    // The right version byte in front of a body that is not postcard, such as JSON.
    let mut json = vec![crate::FORMAT_VERSION];
    json.extend_from_slice(br#"{"leader_id":{"term":3,"node_id":1},"index":7}"#);
    let err = crate::deserialize::<LogIdOf<TypeConfig>>(&json).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    let err =
        crate::deserialize::<LogIdOf<TypeConfig>>(&[crate::FORMAT_VERSION, 0xFF]).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}
