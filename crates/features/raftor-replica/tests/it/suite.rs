//! openraft's storage suite, on a group's log store with [`Records`] as state machine.

use openraft::StorageError;
use openraft::testing::log::StoreBuilder;
use openraft::testing::log::Suite;
use openraft::type_config::TypeConfigExt as _;
use raftor_raft_store::FjallLogStore;
use raftor_replica::Records;
use tempfile::TempDir;

use crate::Replica;

/// Builds group 3's log store and its records in a fresh database.
struct GroupBuilder;

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's StoreBuilder is async, while opening the store is synchronous"
)]
impl StoreBuilder<Replica, FjallLogStore<Replica>, Records<Replica>, TempDir> for GroupBuilder {
    async fn build(
        &self,
    ) -> Result<(TempDir, FjallLogStore<Replica>, Records<Replica>), StorageError<Replica>> {
        let error = |e: std::io::Error| StorageError::write(Replica::err_from_error(&e));
        let dir = TempDir::new().map_err(error)?;
        let db = fjall::Database::builder(dir.path())
            .open()
            .map_err(|e| error(std::io::Error::other(e)))?;
        let log = FjallLogStore::group(db, 3).map_err(error)?;
        let records = Records::with_store(log.snapshots().map_err(error)?).map_err(error)?;

        Ok((dir, log, records))
    }
}

#[test]
fn the_group_passes_openraft_storage_suite() {
    Replica::run(async {
        Suite::test_all(GroupBuilder).await.expect("suite passes");
    });
}
