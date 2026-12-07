//! A Postgres Grain State storage provider (ADR 0007).
//!
//! [`PostgresStorage`] keeps each grain's record in one row of `raftor_grains`. Each
//! conditional write is one SQL statement whose `WHERE` clause carries the condition, so
//! Postgres makes it atomic, and several nodes can share the database.

#![forbid(unsafe_code)]

mod schema;

use std::sync::Arc;

use raftor_domain::BoxFuture;
use raftor_domain::GrainId;
use raftor_domain::storage::Epoch;
use raftor_domain::storage::Etag;
use raftor_domain::storage::GrainStorage;
use raftor_domain::storage::StorageError;
use raftor_domain::storage::Stored;
use raftor_rt::Runtime;
use tokio_postgres::Client;
use tokio_postgres::NoTls;

/// Read a record.
const READ: &str = "SELECT epoch, version, data FROM raftor_grains WHERE type_id = $1 AND key = $2";

/// Read a record's version only, to report a conflict.
const READ_ETAG: &str = "SELECT epoch, version FROM raftor_grains WHERE type_id = $1 AND key = $2";

/// Create a record that does not exist yet; returns its version, or no row if it exists.
const CREATE: &str = "INSERT INTO raftor_grains (type_id, key, epoch, version, data) \
                      VALUES ($1, $2, $3, 1, $4) ON CONFLICT DO NOTHING \
                      RETURNING epoch, version";

/// Replace a record whose version is `($5, $6)`, if the writer's epoch `$3` is not older
/// than the stored one: the Epoch fence, which refuses a stale owner that read the new
/// owner's record. Returns the new version, or no row when refused.
const UPDATE: &str = "UPDATE raftor_grains SET epoch = $3, version = version + 1, data = $4 \
                      WHERE type_id = $1 AND key = $2 AND epoch = $5 AND version = $6 \
                      AND raftor_grains.epoch <= $3 \
                      RETURNING epoch, version";

/// Delete a record whose version is `($3, $4)`.
const DELETE: &str =
    "DELETE FROM raftor_grains WHERE type_id = $1 AND key = $2 AND epoch = $3 AND version = $4";

/// A [`GrainStorage`] backed by Postgres, one row per grain in `raftor_grains`.
///
/// The connection does not use TLS; reach the database over a trusted network or a local
/// socket. A lost connection fails every later operation with
/// [`StorageError::Unavailable`].
pub struct PostgresStorage {
    /// The client, shared by concurrent operations, which Postgres pipelines.
    client: Arc<Client>,
}

impl PostgresStorage {
    /// Connect with `config`, a libpq-style connection string such as
    /// `host=db user=raftor dbname=raftor`, drive the connection on a task of `runtime`, and
    /// bring the schema up to date.
    ///
    /// # Errors
    ///
    /// [`StorageError::Unavailable`] when the database cannot be reached, refuses the
    /// login, or the schema cannot be migrated.
    pub async fn connect(config: &str, runtime: &dyn Runtime) -> Result<Self, StorageError> {
        let (mut client, connection) = tokio_postgres::connect(config, NoTls)
            .await
            .map_err(unavailable)?;
        runtime.spawn(Box::pin(async move {
            if let Err(error) = connection.await {
                tracing::warn!(%error, "the Postgres connection ended");
            }
        }));
        schema::migrate(&mut client).await?;

        Ok(Self {
            client: Arc::new(client),
        })
    }

    /// The stored version of `id`, to report a conflict.
    async fn stored(&self, id: &GrainId) -> Result<Option<Etag>, StorageError> {
        let (type_id, key) = row_key(id);
        let row = self
            .client
            .query_opt(READ_ETAG, &[&type_id, &key])
            .await
            .map_err(unavailable)?;

        row.as_ref().map(etag).transpose()
    }

    /// The record of `id`, if any.
    async fn get(&self, id: &GrainId) -> Result<Option<Stored>, StorageError> {
        let (type_id, key) = row_key(id);
        let row = self
            .client
            .query_opt(READ, &[&type_id, &key])
            .await
            .map_err(unavailable)?;
        let Some(row) = row else {
            return Ok(None);
        };

        Ok(Some(Stored {
            data: row.try_get(2).map_err(unavailable)?,
            etag: etag(&row)?,
        }))
    }

    /// Store `data` for `id` if the conditional write rule allows it.
    async fn put(
        &self,
        id: &GrainId,
        data: &[u8],
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> Result<Etag, StorageError> {
        let (type_id, key) = row_key(id);
        let new_epoch = to_column(epoch.0)?;
        let written = match expected {
            None => self
                .client
                .query_opt(CREATE, &[&type_id, &key, &new_epoch, &data])
                .await
                .map_err(unavailable)?,
            Some(etag) => {
                let (old_epoch, old_version) = (to_column(etag.epoch.0)?, to_column(etag.version)?);
                let params: [&(dyn tokio_postgres::types::ToSql + Sync); 6] =
                    [&type_id, &key, &new_epoch, &data, &old_epoch, &old_version];
                self.client
                    .query_opt(UPDATE, &params)
                    .await
                    .map_err(unavailable)?
            }
        };

        match written {
            Some(row) => etag(&row),
            None => Err(StorageError::Conflict {
                stored: self.stored(id).await?,
            }),
        }
    }

    /// Delete the record of `id` if its version is `expected`.
    async fn remove(&self, id: &GrainId, expected: Etag) -> Result<(), StorageError> {
        let (type_id, key) = row_key(id);
        let (epoch, version) = (to_column(expected.epoch.0)?, to_column(expected.version)?);
        let deleted = self
            .client
            .execute(DELETE, &[&type_id, &key, &epoch, &version])
            .await
            .map_err(unavailable)?;
        if deleted == 0 {
            return Err(StorageError::Conflict {
                stored: self.stored(id).await?,
            });
        }

        Ok(())
    }
}

impl GrainStorage for PostgresStorage {
    fn read<'a>(&'a self, id: &'a GrainId) -> BoxFuture<'a, Result<Option<Stored>, StorageError>> {
        Box::pin(self.get(id))
    }

    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move { self.put(id, &data, expected, epoch).await })
    }

    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(self.remove(id, expected))
    }
}

/// The Etag in the first two columns of `row`: epoch, then version.
fn etag(row: &tokio_postgres::Row) -> Result<Etag, StorageError> {
    Ok(Etag {
        epoch: Epoch(from_column(row.try_get(0).map_err(unavailable)?)?),
        version: from_column(row.try_get(1).map_err(unavailable)?)?,
    })
}

/// The primary key of `id`'s row: the type id and the key's canonical bytes.
fn row_key(id: &GrainId) -> (i64, &[u8]) {
    (i64::from(id.type_id.0), id.key.as_bytes())
}

/// `value` as a `BIGINT` column, which is signed.
///
/// # Errors
///
/// [`StorageError::Unavailable`] for a value above `i64::MAX`, which an epoch or version
/// counter does not reach.
fn to_column(value: u64) -> Result<i64, StorageError> {
    i64::try_from(value).map_err(|_| StorageError::Unavailable(format!("{value} exceeds BIGINT")))
}

/// A `BIGINT` column as the unsigned value it stores.
///
/// # Errors
///
/// [`StorageError::Unavailable`] for a negative value, which Raftor never writes.
fn from_column(value: i64) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| StorageError::Unavailable(format!("negative counter {value}")))
}

/// A failure as [`StorageError::Unavailable`], with the server's message for a database
/// error, which `tokio_postgres` displays only as "db error".
fn unavailable(error: impl std::error::Error) -> StorageError {
    let mut reason = error.to_string();
    if let Some(source) = error.source() {
        reason = format!("{reason}: {source}");
    }

    StorageError::Unavailable(reason)
}

#[cfg(test)]
mod tests {
    //! The provider against a real Postgres. Set `RAFTOR_TEST_POSTGRES` to a connection
    //! string of an empty database and run the ignored tests; `task test:postgres` starts
    //! one in a container.

    use raftor_domain::storage::conformance;
    use raftor_rt::TokioRuntime;

    use super::PostgresStorage;

    /// The connection string of the test database.
    fn database() -> String {
        std::env::var("RAFTOR_TEST_POSTGRES").expect("RAFTOR_TEST_POSTGRES names the test database")
    }

    /// Nodes that connect at once to an empty database migrate it once and all succeed;
    /// the provider then passes the conformance suite (E7 AC-3).
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs Postgres: task test:postgres"]
    async fn passes_the_conformance_suite() {
        let runtime = TokioRuntime::new();
        let (url, runtime) = (database(), &runtime);
        let connects = (0..4).map(|_| PostgresStorage::connect(&url, runtime));
        let mut stores = Vec::new();
        for storage in futures_util::future::join_all(connects).await {
            stores.push(
                storage.unwrap_or_else(|error| panic!("a concurrent connect failed: {error}")),
            );
        }

        assert_eq!(conformance::run(&stores[0]).await, Ok(()));
    }
}
