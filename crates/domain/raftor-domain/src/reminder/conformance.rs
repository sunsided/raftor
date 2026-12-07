//! The conformance suite every [`ReminderStorage`] provider must pass (ADR 0007).
//!
//! Call [`run`] from the provider's tests with a fresh, empty store. It checks saving,
//! replacing, removing, the compare-and-set of [`ReminderStorage::advance`], the Epoch
//! fence on saving and removing, and that a scan returns exactly the reminders whose
//! grains hash into its range.

use crate::GrainId;
use crate::GrainKey;
use crate::GrainTypeId;
use crate::reminder::Reminder;
use crate::reminder::ReminderStorage;
use crate::storage::Epoch;
use crate::storage::StorageError;

/// The grain type the suite uses; tests of the same store should use other types.
pub const SUITE_TYPE: GrainTypeId = GrainTypeId(u32::MAX);

/// Run every check against `storage`, which must hold no reminder.
///
/// # Errors
///
/// A description of the first check that failed.
pub async fn run(storage: &dyn ReminderStorage) -> Result<(), String> {
    saved_reminders_are_scanned(storage).await?;
    saving_replaces(storage).await?;
    advance_moves_only_the_fired_tick(storage).await?;
    removed_reminders_stay_removed(storage).await?;
    stale_writes_are_refused(storage).await?;
    scans_respect_the_hash_range(storage).await?;

    Ok(())
}

/// Grain `key` of the suite's type.
fn grain(key: u64) -> GrainId {
    GrainId::new(SUITE_TYPE, GrainKey::from_u64(key))
}

/// The reminder `name` of grain `key`, due at `due_ms` every second.
fn reminder(key: u64, name: &str, due_ms: u64) -> Reminder {
    Reminder {
        grain: grain(key),
        name: name.to_owned(),
        period_ms: 1_000,
        due_ms,
        epoch: Epoch(1),
    }
}

/// Every reminder of grain `key` in `storage`, sorted by name.
async fn of(storage: &dyn ReminderStorage, key: u64) -> Result<Vec<Reminder>, String> {
    let hash = grain(key).shard_hash();
    let mut found = storage.scan(hash, hash).await.map_err(|e| e.to_string())?;
    found.retain(|r| r.grain == grain(key));
    found.sort_by(|a, b| a.name.cmp(&b.name));

    Ok(found)
}

/// Save `reminder` into `storage`.
async fn save(storage: &dyn ReminderStorage, reminder: Reminder) -> Result<(), String> {
    storage.save(reminder).await.map_err(|e| e.to_string())
}

/// Two reminders of one grain are both found, with their periods and due times.
async fn saved_reminders_are_scanned(storage: &dyn ReminderStorage) -> Result<(), String> {
    let (a, b) = (reminder(1, "a", 10), reminder(1, "b", 20));
    save(storage, a.clone()).await?;
    save(storage, b.clone()).await?;

    let found = of(storage, 1).await?;
    if found != [a, b] {
        return Err(format!("scanned {found:?}"));
    }

    Ok(())
}

/// Saving a reminder of the same grain and name replaces it.
async fn saving_replaces(storage: &dyn ReminderStorage) -> Result<(), String> {
    save(storage, reminder(2, "a", 10)).await?;
    let replacement = reminder(2, "a", 99);
    save(storage, replacement.clone()).await?;

    let found = of(storage, 2).await?;
    if found != [replacement] {
        return Err(format!("after a replace, scanned {found:?}"));
    }

    Ok(())
}

/// `advance` moves a reminder from the due time that fired, and from no other.
async fn advance_moves_only_the_fired_tick(storage: &dyn ReminderStorage) -> Result<(), String> {
    save(storage, reminder(3, "a", 10)).await?;
    let id = grain(3);
    let advance = |fired, next| storage.advance(&id, "a", fired, next);

    let stale = advance(5, 1_005).await.map_err(|e| e.to_string())?;
    let moved = advance(10, 1_010).await.map_err(|e| e.to_string())?;
    let found = of(storage, 3).await?;
    if stale || !moved || found != [reminder(3, "a", 1_010)] {
        return Err(format!("stale {stale}, moved {moved}, then {found:?}"));
    }

    let missing = storage.advance(&grain(3), "none", 10, 20).await;
    if missing != Ok(false) {
        return Err(format!("advancing a missing reminder gave {missing:?}"));
    }

    Ok(())
}

/// A removed reminder is gone, and a late `advance` does not bring it back.
async fn removed_reminders_stay_removed(storage: &dyn ReminderStorage) -> Result<(), String> {
    save(storage, reminder(4, "a", 10)).await?;
    save(storage, reminder(4, "b", 10)).await?;
    storage
        .remove(&grain(4), "a", Epoch(1))
        .await
        .map_err(|e| e.to_string())?;
    let late = storage.advance(&grain(4), "a", 10, 1_010).await;

    let found = of(storage, 4).await?;
    if late != Ok(false) || found != [reminder(4, "b", 10)] {
        return Err(format!("late advance {late:?}, then {found:?}"));
    }

    Ok(())
}

/// A reminder written under a newer Epoch is neither replaced nor removed under an older
/// one, and stays as it was; one under the same Epoch is.
async fn stale_writes_are_refused(storage: &dyn ReminderStorage) -> Result<(), String> {
    let newer = Reminder {
        epoch: Epoch(5),
        ..reminder(6, "a", 10)
    };
    save(storage, newer.clone()).await?;

    let conflict = Err(StorageError::Conflict { stored: None });
    let saved = storage.save(reminder(6, "a", 99)).await;
    let removed = storage.remove(&grain(6), "a", Epoch(4)).await;
    let found = of(storage, 6).await?;
    if saved != conflict || removed != conflict || found != [newer] {
        return Err(format!(
            "stale save {saved:?}, remove {removed:?}, then {found:?}"
        ));
    }

    storage
        .remove(&grain(6), "a", Epoch(5))
        .await
        .map_err(|e| e.to_string())?;
    let found = of(storage, 6).await?;
    if !found.is_empty() {
        return Err(format!("removed under the same Epoch, then {found:?}"));
    }

    Ok(())
}

/// A scan returns the reminders whose grain hashes into the range, and no others.
async fn scans_respect_the_hash_range(storage: &dyn ReminderStorage) -> Result<(), String> {
    let keys = 10_u64..30;
    for key in keys.clone() {
        save(storage, reminder(key, "r", 1)).await?;
    }

    let mut hashes: Vec<u64> = keys.map(|key| grain(key).shard_hash()).collect();
    hashes.sort_unstable();
    let (Some(&low), Some(&high)) = (hashes.get(5), hashes.get(14)) else {
        return Err("too few grains".into());
    };

    let found = storage.scan(low, high).await.map_err(|e| e.to_string())?;
    let mut seen: Vec<u64> = found
        .iter()
        .filter(|r| r.grain.type_id == SUITE_TYPE)
        .map(|r| r.grain.shard_hash())
        .collect();
    seen.sort_unstable();
    let expected: Vec<u64> = hashes
        .into_iter()
        .filter(|hash| (low..=high).contains(hash))
        .collect();
    if seen != expected {
        return Err(format!("a scan of {low:#x}..={high:#x} saw {seen:x?}"));
    }

    Ok(())
}
