//! openraft's log-storage test suite, plus the cases where this store deviates from a plain
//! port: purging behind the previous purge point and truncating after the largest index.

#[cfg(test)]
mod log_store {
    //! The suite and the edge cases. A `cfg(test)` module, so the helpers may unwrap.

    use std::io;
    use std::sync::Arc;

    use openraft::RaftLogReader;
    use openraft::StorageError;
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
    use raftor_memstore::LogStore;

    /// Builds an empty [`LogStore`] for every suite case.
    struct MemStoreBuilder;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "openraft's StoreBuilder is async, while creating the store is synchronous"
    )]
    impl StoreBuilder<TypeConfig, LogStore<TypeConfig>, Arc<MemStateMachine>> for MemStoreBuilder {
        async fn build(
            &self,
        ) -> Result<((), LogStore<TypeConfig>, Arc<MemStateMachine>), StorageError<TypeConfig>>
        {
            let state_machine = Arc::new(MemStateMachine::new(BlockConfig::default()));

            Ok(((), LogStore::default(), state_machine))
        }
    }

    /// Append the blank entries `indexes` in term 1 and wait until they are flushed.
    async fn append(store: &mut LogStore<TypeConfig>, indexes: std::ops::RangeInclusive<u64>) {
        let (tx, rx) = TypeConfig::oneshot();
        let entries = indexes.map(|index| blank_ent::<TypeConfig>(1, 1, index));
        store.append(entries, IOFlushed::signal(tx)).await.unwrap();
        rx.await.unwrap().unwrap();
    }

    /// The store passes every case of openraft's log-storage suite.
    #[test]
    fn passes_openraft_suite() {
        TypeConfig::run(async {
            Suite::test_all(MemStoreBuilder).await.unwrap();
        });
    }

    /// Purging behind the previous purge point fails and leaves the store unchanged.
    #[test]
    fn purge_behind_previous_point_is_rejected() {
        TypeConfig::run(async {
            let mut store = LogStore::<TypeConfig>::default();
            append(&mut store, 1..=5).await;
            store.purge(log_id::<TypeConfig>(1, 1, 3)).await.unwrap();

            let error = store
                .purge(log_id::<TypeConfig>(1, 1, 2))
                .await
                .unwrap_err();

            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            let state = store.get_log_state().await.unwrap();
            assert_eq!(
                state.last_purged_log_id,
                Some(log_id::<TypeConfig>(1, 1, 3)),
                "the earlier purge point stays"
            );
        });
    }

    /// Truncating after the largest possible index removes nothing instead of overflowing.
    #[test]
    fn truncate_after_largest_index_keeps_entries() {
        TypeConfig::run(async {
            let mut store = LogStore::<TypeConfig>::default();
            append(&mut store, 1..=3).await;

            store
                .truncate_after(Some(log_id::<TypeConfig>(1, 1, u64::MAX)))
                .await
                .unwrap();

            let indexes: Vec<u64> = store
                .try_get_log_entries(..)
                .await
                .unwrap()
                .iter()
                .map(RaftEntry::index)
                .collect();
            assert_eq!(indexes, [1, 2, 3]);
        });
    }
}
