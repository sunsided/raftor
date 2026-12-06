//! Model-based property test: random operation sequences on [`FjallLogStore`], including
//! closing and reopening the database, must behave like a simple in-memory model.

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

type LogId = openraft::alias::LogIdOf<TypeConfig>;

/// One storage operation. Positions are fractions of the valid range, so every generated
/// operation is one Openraft could issue, whatever state the store is in.
#[derive(Debug, Clone)]
enum Op {
    /// Append `count` entries after the last one, in the current term or the next.
    Append {
        count: u64,
        next_term: bool,
    },
    /// Truncate after a position in `[last purged, last log]`, or truncate everything.
    TruncateAfter {
        at: f64,
    },
    /// Purge up to a position in `(last purged, last log]`.
    Purge {
        at: f64,
    },
    SaveVote {
        term: u64,
        node: u64,
    },
    /// Save a committed log id at a position in `[0, last log]`, or `None`.
    SaveCommitted {
        at: Option<f64>,
    },
    /// Drop the store and open the database again.
    Reopen,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (1..5u64, any::<bool>()).prop_map(|(count, next_term)| Op::Append { count, next_term }),
        1 => (0.0..=1.0f64).prop_map(|at| Op::TruncateAfter { at }),
        1 => (0.0..=1.0f64).prop_map(|at| Op::Purge { at }),
        1 => (1..10u64, 0..3u64).prop_map(|(term, node)| Op::SaveVote { term, node }),
        1 => proptest::option::of(0.0..=1.0f64).prop_map(|at| Op::SaveCommitted { at }),
        1 => Just(Op::Reopen),
    ]
}

/// The expected contents of the store.
#[derive(Default)]
struct Model {
    term: u64,
    logs: BTreeMap<u64, LogId>,
    last_purged: Option<LogId>,
    vote: Option<openraft::alias::VoteOf<TypeConfig>>,
    committed: Option<LogId>,
}

impl Model {
    fn last_index(&self) -> Option<u64> {
        self.logs
            .keys()
            .next_back()
            .copied()
            .or(self.last_purged.map(|l| l.index))
    }

    /// Pick an index in `lo..=hi` at fraction `at`.
    fn pick(lo: u64, hi: u64, at: f64) -> u64 {
        lo + ((hi - lo) as f64 * at).round() as u64
    }

    /// The log id at `index`: from the logs, or the purge point.
    fn log_id_at(&self, index: u64) -> LogId {
        match self.logs.get(&index) {
            Some(log_id) => *log_id,
            None => self.last_purged.expect("index is purged"),
        }
    }
}

async fn open(dir: &TempDir) -> FjallLogStore<TypeConfig> {
    FjallLogStore::open(dir.path()).expect("open store")
}

/// Apply `op` to the store and the model. Returns `true` if the store must be reopened.
async fn apply(store: &mut FjallLogStore<TypeConfig>, model: &mut Model, op: &Op) -> bool {
    match *op {
        Op::Append { count, next_term } => {
            if next_term || model.term == 0 {
                model.term += 1;
            }
            let start = model.last_index().map_or(1, |i| i + 1);
            let entries: Vec<_> = (start..start + count)
                .map(|i| blank_ent::<TypeConfig>(model.term, 1, i))
                .collect();
            for entry in &entries {
                model.logs.insert(entry.index(), entry.log_id());
            }
            let (tx, rx) = TypeConfig::oneshot();
            store.append(entries, IOFlushed::signal(tx)).await.unwrap();
            rx.await.unwrap().unwrap();
        }
        Op::TruncateAfter { at } => {
            let Some(last) = model.last_index() else {
                return false;
            };
            let floor = model.last_purged.map(|l| l.index);
            // Openraft never truncates purged entries.
            let keep = match floor {
                Some(floor) => Some(Model::pick(floor, last, at)),
                None if at < 0.2 => None,
                None => Some(Model::pick(1, last, at)),
            };
            let last_log_id = keep.map(|i| model.log_id_at(i));
            model.logs.retain(|&i, _| keep.is_some_and(|k| i <= k));
            store.truncate_after(last_log_id).await.unwrap();
        }
        Op::Purge { at } => {
            let Some(last) = model.last_index() else {
                return false;
            };
            let lo = model.last_purged.map_or(1, |l| l.index + 1);
            if lo > last {
                return false;
            }
            let upto = Model::pick(lo, last, at);
            let log_id = model.log_id_at(upto);
            model.logs.retain(|&i, _| i > upto);
            model.last_purged = Some(log_id);
            store.purge(log_id).await.unwrap();
        }
        Op::SaveVote { term, node } => {
            let vote = Vote::new(term, node);
            model.vote = Some(vote);
            store.save_vote(&vote).await.unwrap();
        }
        Op::SaveCommitted { at } => {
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
        Op::Reopen => return true,
    }
    false
}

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
    let got: Vec<LogId> = entries
        .iter()
        .map(openraft::entry::RaftEntry::log_id)
        .collect();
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

    #[test]
    fn store_matches_model(ops in proptest::collection::vec(op(), 1..40)) {
        TypeConfig::run(async {
            let dir = TempDir::new().unwrap();
            let mut store = open(&dir).await;
            let mut model = Model::default();
            for op in &ops {
                if apply(&mut store, &mut model, op).await {
                    // A clean close: `save_committed` is not synced on its own, but it is
                    // flushed when the database is dropped.
                    drop(store);
                    store = open(&dir).await;
                }
                check(&mut store, &model).await;
            }
        });
    }
}
