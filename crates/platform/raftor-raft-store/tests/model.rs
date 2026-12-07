//! Model-based property test: random operation sequences on [`FjallLogStore`], including
//! closing and reopening the database, must behave like a simple in-memory model.
//!
//! [`FjallLogStore`]: raftor_raft_store::FjallLogStore

#[cfg(test)]
mod store_model {
    //! The model, the operations and the property. A `cfg(test)` module, so the helpers may
    //! unwrap and index like test functions.

    use std::collections::BTreeMap;

    use openraft::RaftLogReader;
    use openraft::Vote;
    use openraft::entry::RaftEntry;
    use openraft::storage::IOFlushed;
    use openraft::storage::RaftLogStorage;
    use openraft::testing::blank_ent;
    use openraft::type_config::TypeConfigExt;
    use openraft_memstore::TypeConfig;
    use proptest::prelude::*;
    use raftor_raft_store::FjallLogStore;
    use tempfile::TempDir;

    /// A log id of the test type config.
    type LogId = openraft::alias::LogIdOf<TypeConfig>;

    /// Positions are given in thousandths of the valid range.
    const SCALE: u64 = 1000;

    /// One storage operation. Positions are fractions of the valid range, so every generated
    /// operation is one Openraft could issue, whatever state the store is in.
    #[derive(Debug, Clone)]
    enum Op {
        /// Append `count` entries after the last one, in the current term or the next.
        Append {
            /// How many entries to append.
            count: u64,
            /// Whether to start a new term first.
            next_term: bool,
        },
        /// Truncate after a position in `[last purged, last log]`, or truncate everything.
        TruncateAfter {
            /// The position, in thousandths.
            at: u64,
        },
        /// Purge up to a position in `(last purged, last log]`.
        Purge {
            /// The position, in thousandths.
            at: u64,
        },
        /// Save a vote.
        SaveVote {
            /// The vote's term.
            term: u64,
            /// The node voted for.
            node: u64,
        },
        /// Save a committed log id at a position in `[0, last log]`, or `None`.
        SaveCommitted {
            /// The position, in thousandths, or `None` for no committed id.
            at: Option<u64>,
        },
        /// Drop the store and open the database again.
        Reopen,
    }

    /// Any [`Op`], weighted towards appends so that the log grows.
    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => (1..5u64, any::<bool>()).prop_map(|(count, next_term)| Op::Append { count, next_term }),
            1 => (0..=SCALE).prop_map(|at| Op::TruncateAfter { at }),
            1 => (0..=SCALE).prop_map(|at| Op::Purge { at }),
            1 => (1..10u64, 0..3u64).prop_map(|(term, node)| Op::SaveVote { term, node }),
            1 => proptest::option::of(0..=SCALE).prop_map(|at| Op::SaveCommitted { at }),
            1 => Just(Op::Reopen),
        ]
    }

    /// The expected contents of the store.
    #[derive(Default)]
    struct Model {
        /// The term of the next appended entry.
        term: u64,
        /// The log ids of the stored entries, by index.
        logs: BTreeMap<u64, LogId>,
        /// The last purged log id.
        last_purged: Option<LogId>,
        /// The saved vote.
        vote: Option<openraft::alias::VoteOf<TypeConfig>>,
        /// The saved committed log id.
        committed: Option<LogId>,
    }

    impl Model {
        /// The index of the last entry, stored or purged.
        fn last_index(&self) -> Option<u64> {
            self.logs
                .keys()
                .next_back()
                .copied()
                .or(self.last_purged.map(|l| l.index))
        }

        /// Pick an index in `lo..=hi` at `at` thousandths, rounded to the nearest.
        fn pick(lo: u64, hi: u64, at: u64) -> u64 {
            lo.saturating_add(
                hi.saturating_sub(lo)
                    .saturating_mul(at)
                    .saturating_add(SCALE / 2)
                    / SCALE,
            )
        }

        /// The log id at `index`: from the logs, or the purge point.
        fn log_id_at(&self, index: u64) -> LogId {
            match self.logs.get(&index) {
                Some(log_id) => *log_id,
                None => self.last_purged.expect("index is purged"),
            }
        }
    }

    /// Open the store in `dir`. fjall's background workers release the database's lock a
    /// moment after the last handle drops, so a reopen right after a drop may find it
    /// still locked: it is tried again for up to a second.
    fn open(dir: &TempDir) -> FjallLogStore<TypeConfig> {
        for _ in 0..100 {
            match FjallLogStore::open(dir.path()) {
                Ok(store) => return store,
                Err(error)
                    if error
                        .get_ref()
                        .and_then(|inner| inner.downcast_ref::<fjall::Error>())
                        .is_some_and(|inner| matches!(inner, fjall::Error::Locked)) =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(error) => panic!("open store: {error:?}"),
            }
        }

        FjallLogStore::open(dir.path()).expect("open store")
    }

    /// Apply `op` to the store and the model. Returns `true` if the store must be reopened.
    async fn apply(store: &mut FjallLogStore<TypeConfig>, model: &mut Model, op: &Op) -> bool {
        match *op {
            Op::Append { count, next_term } => append(store, model, count, next_term).await,
            Op::TruncateAfter { at } => truncate_after(store, model, at).await,
            Op::Purge { at } => purge(store, model, at).await,
            Op::SaveVote { term, node } => {
                let vote = Vote::new(term, node);
                model.vote = Some(vote);
                store.save_vote(&vote).await.unwrap();
            }
            Op::SaveCommitted { at } => save_committed(store, model, at).await,
            Op::Reopen => return true,
        }

        false
    }

    /// Append `count` entries, in a new term if `next_term`, and wait until they are flushed.
    async fn append(
        store: &mut FjallLogStore<TypeConfig>,
        model: &mut Model,
        count: u64,
        next_term: bool,
    ) {
        if next_term || model.term == 0 {
            model.term = model.term.saturating_add(1);
        }

        let start = model.last_index().map_or(1, |i| i.saturating_add(1));
        let entries: Vec<_> = (start..start.saturating_add(count))
            .map(|i| blank_ent::<TypeConfig>(model.term, 1, i))
            .collect();
        for entry in &entries {
            model.logs.insert(entry.index(), entry.log_id());
        }

        let (tx, rx) = TypeConfig::oneshot();
        store.append(entries, IOFlushed::signal(tx)).await.unwrap();
        rx.await.unwrap().unwrap();
    }

    /// Truncate after position `at`, never into purged entries, as Openraft does.
    async fn truncate_after(store: &mut FjallLogStore<TypeConfig>, model: &mut Model, at: u64) {
        let Some(last) = model.last_index() else {
            return;
        };

        let keep = match model.last_purged.map(|l| l.index) {
            Some(floor) => Some(Model::pick(floor, last, at)),
            None if at < SCALE / 5 => None,
            None => Some(Model::pick(1, last, at)),
        };
        let last_log_id = keep.map(|i| model.log_id_at(i));
        model.logs.retain(|&i, _| keep.is_some_and(|k| i <= k));
        store.truncate_after(last_log_id).await.unwrap();
    }

    /// Purge up to position `at` past the previous purge point.
    async fn purge(store: &mut FjallLogStore<TypeConfig>, model: &mut Model, at: u64) {
        let Some(last) = model.last_index() else {
            return;
        };

        let lo = model.last_purged.map_or(1, |l| l.index.saturating_add(1));
        if lo > last {
            return;
        }

        let upto = Model::pick(lo, last, at);
        let log_id = model.log_id_at(upto);
        model.logs.retain(|&i, _| i > upto);
        model.last_purged = Some(log_id);
        store.purge(log_id).await.unwrap();
    }

    /// Save the log id at position `at` as committed, or `None`.
    async fn save_committed(
        store: &mut FjallLogStore<TypeConfig>,
        model: &mut Model,
        at: Option<u64>,
    ) {
        let committed = match (at, model.last_index()) {
            (Some(at), Some(last)) => {
                let lo = model.last_purged.map_or(1, |l| l.index);
                Some(model.log_id_at(Model::pick(lo, last, at)))
            }
            _ => None,
        };
        model.committed = committed;
        store.save_committed(committed).await.unwrap();
    }

    /// Check that the store reports what the model expects.
    async fn check(store: &mut FjallLogStore<TypeConfig>, model: &Model) {
        let state = store.get_log_state().await.unwrap();
        assert_eq!(model.last_purged, state.last_purged_log_id, "last purged");
        let last = model
            .logs
            .values()
            .next_back()
            .copied()
            .or(model.last_purged);
        assert_eq!(last, state.last_log_id, "last log id");

        let entries = store.try_get_log_entries(..).await.unwrap();
        let got: Vec<LogId> = entries.iter().map(RaftEntry::log_id).collect();
        let want: Vec<LogId> = model.logs.values().copied().collect();
        assert_eq!(want, got, "entries");

        assert_eq!(model.vote, store.read_vote().await.unwrap(), "vote");
        assert_eq!(
            model.committed,
            store.read_committed().await.unwrap(),
            "committed"
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// After every operation, the store matches the model.
        #[test]
        fn store_matches_model(ops in proptest::collection::vec(op(), 1..40)) {
            TypeConfig::run(async {
                let dir = TempDir::new().unwrap();
                let mut store = open(&dir);
                let mut model = Model::default();
                for op in &ops {
                    if apply(&mut store, &mut model, op).await {
                        // A clean close: `save_committed` is not synced on its own, but it is
                        // flushed when the database is dropped.
                        drop(store);
                        store = open(&dir);
                    }
                    check(&mut store, &model).await;
                }
            });
        }
    }
}
