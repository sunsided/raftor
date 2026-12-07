//! The schema and its migrations.
//!
//! `raftor_schema` holds one row: the number of migrations applied. [`migrate`] applies the rest in
//! one transaction under an advisory lock, then sets the count to this build's total. The
//! lock is taken before the first read, so a node that waited for it reads the count the
//! other committed: under `READ COMMITTED`, each statement sees what was committed before it
//! began. Nodes that start together thus migrate once.

use raftor_domain::storage::StorageError;
use tokio_postgres::Client;

use crate::unavailable;

/// The advisory lock key that serializes migrations: "RFTRSCHM" as a big-endian integer.
const MIGRATION_LOCK: i64 = i64::from_be_bytes(*b"RFTRSCHM");

/// Every migration, in order. A released migration never changes; a new one is appended.
const MIGRATIONS: &[&str] = &["CREATE TABLE raftor_grains (
        type_id BIGINT NOT NULL,
        key BYTEA NOT NULL,
        epoch BIGINT NOT NULL,
        version BIGINT NOT NULL,
        data BYTEA NOT NULL,
        PRIMARY KEY (type_id, key)
    )"];

/// Apply the migrations that `client`'s database lacks.
///
/// # Errors
///
/// [`StorageError::Unavailable`] when a statement fails, or the database has applied more
/// migrations than this build knows, which means a newer Raftor wrote it.
pub(crate) async fn migrate(client: &mut Client) -> Result<(), StorageError> {
    let transaction = client.transaction().await.map_err(unavailable)?;
    // Serializes nodes that migrate at once, before any table exists to lock; released at
    // commit or rollback.
    transaction
        .execute("SELECT pg_advisory_xact_lock($1)", &[&MIGRATION_LOCK])
        .await
        .map_err(unavailable)?;
    transaction
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS raftor_schema (
                 one BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (one),
                 applied BIGINT NOT NULL
             );
             INSERT INTO raftor_schema (applied) VALUES (0) ON CONFLICT DO NOTHING",
        )
        .await
        .map_err(unavailable)?;
    let applied: i64 = transaction
        .query_one("SELECT applied FROM raftor_schema", &[])
        .await
        .and_then(|row| row.try_get(0))
        .map_err(unavailable)?;
    let applied = usize::try_from(applied).map_err(unavailable)?;
    let Some(pending) = MIGRATIONS.get(applied..) else {
        return Err(StorageError::Unavailable(format!(
            "the database has {applied} migrations applied; this build knows {}",
            MIGRATIONS.len()
        )));
    };

    for migration in pending {
        transaction
            .batch_execute(migration)
            .await
            .map_err(unavailable)?;
    }

    let total = i64::try_from(MIGRATIONS.len()).map_err(unavailable)?;
    transaction
        .execute("UPDATE raftor_schema SET applied = $1", &[&total])
        .await
        .map_err(unavailable)?;
    transaction.commit().await.map_err(unavailable)
}
