//! [`Groups`] serves a replicated shard's records through its owner, across owner changes,
//! a behind owner, a cut-off old owner and restarts (ADR 0015).

use std::future::Future;
use std::io;
use std::time::Duration;

use raftor_domain::Epoch;
use raftor_domain::storage::Etag;
use raftor_domain::storage::GrainStorage as _;
use raftor_domain::storage::StorageError;
use raftor_replica::GroupReply;
use raftor_replica::GroupRequest;

use crate::cluster::Cluster;
use crate::cluster::grain;

/// `future`'s output, or a panic after ten seconds.
async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("finishes within ten seconds")
}

/// The record's version after `n` writes under `epoch`.
fn etag(epoch: u64, n: u64) -> Etag {
    Etag {
        epoch: Epoch(epoch),
        version: n,
    }
}

#[tokio::test]
async fn a_single_replica_passes_the_storage_conformance_suite() {
    let mut cluster = Cluster::new(1);
    cluster.replicate_all();
    let node = cluster.node(1);

    soon(raftor_domain::storage::conformance::run(&*node))
        .await
        .expect("conforms");
}

#[tokio::test]
async fn a_new_owner_reads_what_the_old_one_wrote() {
    let mut cluster = Cluster::new(3);
    let first = cluster.node(1);
    let written = soon(first.write(&grain(), b"a".to_vec(), None, Epoch(1))).await;
    assert_eq!(written, Ok(etag(1, 1)));

    cluster.assign(2, &[1, 2, 3]);
    let stored = soon(cluster.node(2).read(&grain())).await.expect("reads");
    assert_eq!(stored.map(|stored| stored.data), Some(b"a".to_vec()));
    // The old owner no longer serves.
    let refused = soon(first.read(&grain())).await;
    assert!(
        matches!(refused, Err(StorageError::Unavailable(_))),
        "{refused:?}"
    );
}

#[tokio::test]
async fn an_owner_whose_log_is_behind_leads_through_a_helper() {
    let mut cluster = Cluster::new(3);
    let first = cluster.node(1);
    soon(first.write(&grain(), b"a".to_vec(), None, Epoch(1)))
        .await
        .expect("first write");

    // Node 2 misses the second write, which commits with node 3.
    cluster.cut(2, true);
    soon(first.write(&grain(), b"b".to_vec(), Some(etag(1, 1)), Epoch(1)))
        .await
        .expect("second write");
    cluster.cut(2, false);
    cluster.cut(1, true);

    cluster.assign(2, &[2, 3]);
    let stored = soon(cluster.node(2).read(&grain())).await.expect("reads");
    assert_eq!(stored.map(|stored| stored.data), Some(b"b".to_vec()));
}

#[tokio::test]
async fn a_cut_off_old_owner_neither_reads_nor_writes() {
    let mut cluster = Cluster::new(3);
    let first = cluster.node(1);
    soon(first.write(&grain(), b"a".to_vec(), None, Epoch(1)))
        .await
        .expect("first write");

    // Node 1 still thinks it owns the shard; the others moved on.
    cluster.cut(1, true);
    cluster.assign(2, &[2, 3]);
    soon(
        cluster
            .node(2)
            .write(&grain(), b"b".to_vec(), Some(etag(1, 1)), Epoch(2)),
    )
    .await
    .expect("the new owner writes");

    let read = soon(first.read(&grain())).await;
    assert!(
        matches!(read, Err(StorageError::Unavailable(_))),
        "{read:?}"
    );
    let write = soon(first.write(&grain(), b"c".to_vec(), Some(etag(1, 1)), Epoch(1))).await;
    assert!(
        matches!(write, Err(StorageError::Unavailable(_))),
        "{write:?}"
    );
}

#[tokio::test]
async fn only_replicas_are_answered_and_only_the_owner_gets_a_campaign() {
    let cluster = Cluster::new(3);
    let group = cluster.views[&1]
        .0
        .borrow()
        .shard_of(&grain())
        .expect("bootstrapped")
        .first;
    let third = cluster.node(3);

    let stranger = soon(third.handle(4, group, GroupRequest::Probe)).await;
    assert_eq!(
        stranger.err().map(|error| error.kind()),
        Some(io::ErrorKind::PermissionDenied)
    );
    let unreplicated = soon(third.handle(1, group.wrapping_add(1), GroupRequest::Probe)).await;
    assert!(unreplicated.is_err());

    // Node 2 is a replica but not the owner: no campaign for it.
    let reply = soon(third.handle(2, group, GroupRequest::Campaign)).await;
    assert!(matches!(reply, Ok(GroupReply::Campaign { started: false })));
    let reply = soon(third.handle(1, group, GroupRequest::Campaign)).await;
    assert!(matches!(reply, Ok(GroupReply::Campaign { started: true })));
}

#[tokio::test]
async fn a_restarted_owner_reopens_its_group() {
    let mut cluster = Cluster::new(3);
    let first = cluster.node(1);
    soon(first.write(&grain(), b"a".to_vec(), None, Epoch(1)))
        .await
        .expect("first write");

    soon(first.shutdown()).await;
    cluster.start(1);
    let stored = soon(cluster.node(1).read(&grain())).await.expect("reads");
    assert_eq!(stored.map(|stored| stored.data), Some(b"a".to_vec()));
}

#[tokio::test]
async fn an_owner_with_an_empty_log_does_not_start_a_second_history() {
    let mut cluster = Cluster::new(3);
    // Node 3 never hears of the group before it owns the shard.
    cluster.cut(3, true);
    soon(
        cluster
            .node(1)
            .write(&grain(), b"a".to_vec(), None, Epoch(1)),
    )
    .await
    .expect("first write");
    cluster.cut(3, false);
    cluster.cut(1, true);

    cluster.assign(3, &[2, 3]);
    let stored = soon(cluster.node(3).read(&grain())).await.expect("reads");
    assert_eq!(stored.map(|stored| stored.data), Some(b"a".to_vec()));
}

#[tokio::test]
async fn an_owner_without_a_quorum_gives_up_within_its_limit() {
    let mut cluster = Cluster::new(3);
    cluster.limit(Duration::from_secs(1));
    cluster.cut(1, true);

    let write = soon(
        cluster
            .node(1)
            .write(&grain(), b"a".to_vec(), None, Epoch(1)),
    )
    .await;
    assert!(
        matches!(write, Err(StorageError::Unavailable(_))),
        "{write:?}"
    );
}
