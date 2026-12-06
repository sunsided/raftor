//! The conformance suite every [`GrainStorage`] provider must pass (ADR 0007).
//!
//! Call [`run`] from the provider's tests with a fresh, empty store. It checks the
//! conditional write rule ([`check_write`](super::check_write)) end to end: versions,
//! conflicts, Epoch fencing and clearing, on grains no other test touches.

use crate::Epoch;
use crate::GrainId;
use crate::GrainKey;
use crate::GrainTypeId;
use crate::storage::Etag;
use crate::storage::GrainStorage;
use crate::storage::StorageError;
use crate::storage::Stored;

/// The grain type the suite writes to; tests of the same store should use other types.
pub const SUITE_TYPE: GrainTypeId = GrainTypeId(u32::MAX);

/// Run every check against `storage`, which must hold no record of [`SUITE_TYPE`].
///
/// # Errors
///
/// A description of the first check that failed.
pub async fn run(storage: &dyn GrainStorage) -> Result<(), String> {
    versions_count_writes(storage).await?;
    stale_version_conflicts(storage).await?;
    stale_epoch_is_fenced(storage).await?;
    clear_removes_the_record(storage).await?;
    grains_are_independent(storage).await?;

    Ok(())
}

/// Grain `key` of the suite's type.
fn grain(key: u64) -> GrainId {
    GrainId::new(SUITE_TYPE, GrainKey::from_u64(key))
}

/// The version written under `epoch` as the record's `version`th write.
fn etag(epoch: u64, version: u64) -> Etag {
    Etag {
        epoch: Epoch(epoch),
        version,
    }
}

/// Fail with `what` unless `actual` equals `expected`.
fn expect<T: PartialEq + std::fmt::Debug>(
    what: &str,
    actual: &T,
    expected: &T,
) -> Result<(), String> {
    if actual == expected {
        Ok(())
    } else {
        Err(format!("{what}: got {actual:?}, expected {expected:?}"))
    }
}

/// A missing record reads as `None`; the first write is version 1 under the writer's
/// Epoch, the next one version 2, and reads return the latest bytes and version.
async fn versions_count_writes(storage: &dyn GrainStorage) -> Result<(), String> {
    let id = grain(1);
    expect("read before any write", &storage.read(&id).await, &Ok(None))?;

    let first = storage.write(&id, b"one".to_vec(), None, Epoch(3)).await;
    expect("first write", &first, &Ok(etag(3, 1)))?;
    let second = storage
        .write(&id, b"two".to_vec(), Some(etag(3, 1)), Epoch(4))
        .await;
    expect("second write, newer Epoch", &second, &Ok(etag(4, 2)))?;

    let read = storage.read(&id).await;
    let latest = Stored {
        data: b"two".to_vec(),
        etag: etag(4, 2),
    };
    expect("read after two writes", &read, &Ok(Some(latest)))
}

/// A write that expects another version than the stored one conflicts and reports the
/// stored version, even under a newer Epoch; so does a write that expects no record where
/// one exists.
async fn stale_version_conflicts(storage: &dyn GrainStorage) -> Result<(), String> {
    let id = grain(2);
    let stored = storage.write(&id, b"a".to_vec(), None, Epoch(1)).await;
    expect("setup write", &stored, &Ok(etag(1, 1)))?;
    let stored = storage
        .write(&id, b"b".to_vec(), Some(etag(1, 1)), Epoch(1))
        .await;
    expect("setup write", &stored, &Ok(etag(1, 2)))?;

    let conflict = Err(StorageError::Conflict {
        stored: Some(etag(1, 2)),
    });
    let old = storage
        .write(&id, b"c".to_vec(), Some(etag(1, 1)), Epoch(1))
        .await;
    expect("write expecting an old version", &old, &conflict.clone())?;
    let newer = storage
        .write(&id, b"c".to_vec(), Some(etag(1, 1)), Epoch(9))
        .await;
    expect(
        "write expecting an old version, newer Epoch",
        &newer,
        &conflict.clone(),
    )?;
    let fresh = storage.write(&id, b"c".to_vec(), None, Epoch(1)).await;
    expect("write expecting no record", &fresh, &conflict)?;

    let read = storage.read(&id).await.map(|stored| stored.map(|s| s.data));
    expect(
        "bytes after rejected writes",
        &read,
        &Ok(Some(b"b".to_vec())),
    )
}

/// A writer whose Epoch is older than the stored one is refused even with the right
/// version (AC-1 of E5); the same Epoch and newer ones are accepted. An owner holding a
/// version from before a newer owner's write cannot clear the record either.
async fn stale_epoch_is_fenced(storage: &dyn GrainStorage) -> Result<(), String> {
    let id = grain(3);
    let stored = storage
        .write(&id, b"new owner".to_vec(), None, Epoch(5))
        .await;
    expect("setup write", &stored, &Ok(etag(5, 1)))?;

    let stale = storage
        .write(&id, b"old owner".to_vec(), Some(etag(5, 1)), Epoch(4))
        .await;
    let conflict = Err(StorageError::Conflict {
        stored: Some(etag(5, 1)),
    });
    expect("write under an older Epoch", &stale, &conflict)?;

    let same = storage
        .write(&id, b"again".to_vec(), Some(etag(5, 1)), Epoch(5))
        .await;
    expect("write under the same Epoch", &same, &Ok(etag(5, 2)))?;

    let newer = storage
        .write(&id, b"newest owner".to_vec(), Some(etag(5, 2)), Epoch(6))
        .await;
    expect("write under a newer Epoch", &newer, &Ok(etag(6, 3)))?;
    let stale_clear = storage.clear(&id, etag(5, 2)).await;
    let conflict = Err(StorageError::Conflict {
        stored: Some(etag(6, 3)),
    });
    expect("clear by the older owner", &stale_clear, &conflict)?;

    let read = storage.read(&id).await.map(|stored| stored.map(|s| s.data));
    expect(
        "bytes after the fenced write and clear",
        &read,
        &Ok(Some(b"newest owner".to_vec())),
    )
}

/// Clearing needs the current version; afterwards the record is gone and a write that
/// expects no record succeeds as version 1.
async fn clear_removes_the_record(storage: &dyn GrainStorage) -> Result<(), String> {
    let id = grain(4);
    let stored = storage.write(&id, b"x".to_vec(), None, Epoch(1)).await;
    expect("setup write", &stored, &Ok(etag(1, 1)))?;

    let wrong = storage.clear(&id, etag(1, 7)).await;
    let conflict = Err(StorageError::Conflict {
        stored: Some(etag(1, 1)),
    });
    expect("clear with the wrong version", &wrong, &conflict)?;
    expect("clear", &storage.clear(&id, etag(1, 1)).await, &Ok(()))?;
    expect("read after clear", &storage.read(&id).await, &Ok(None))?;

    let again = storage.write(&id, b"y".to_vec(), None, Epoch(1)).await;
    expect("write after clear", &again, &Ok(etag(1, 1)))
}

/// Writes to one grain leave every other grain's record alone.
async fn grains_are_independent(storage: &dyn GrainStorage) -> Result<(), String> {
    let (one, two) = (grain(5), grain(6));
    let first = storage.write(&one, b"one".to_vec(), None, Epoch(2)).await;
    expect("write to the first grain", &first, &Ok(etag(2, 1)))?;
    let second = storage.write(&two, b"two".to_vec(), None, Epoch(1)).await;
    expect("write to the second grain", &second, &Ok(etag(1, 1)))?;

    let read = storage
        .read(&one)
        .await
        .map(|stored| stored.map(|s| s.data));
    expect(
        "first grain after writing the second",
        &read,
        &Ok(Some(b"one".to_vec())),
    )
}
