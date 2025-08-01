use openraft::StorageError;
use openraft::testing::log::StoreBuilder;
use openraft::testing::log::Suite;
use tempfile::TempDir;

use raftor_rocksstore::TypeConfig;
use raftor_rocksstore::log_store::RocksLogStore;
use raftor_rocksstore::state_machine::RocksStateMachine;

struct RocksBuilder;

impl StoreBuilder<TypeConfig, RocksLogStore<TypeConfig>, RocksStateMachine, TempDir>
    for RocksBuilder
{
    async fn build(
        &self,
    ) -> Result<(TempDir, RocksLogStore<TypeConfig>, RocksStateMachine), StorageError<TypeConfig>>
    {
        let td = TempDir::new().expect("couldn't create temp dir");
        let (log_store, sm) = raftor_rocksstore::new(td.path()).await;
        Ok((td, log_store, sm))
    }
}

#[tokio::test]
pub async fn test_rocks_store() -> Result<(), StorageError<TypeConfig>> {
    Suite::test_all(RocksBuilder).await?;
    Ok(())
}
