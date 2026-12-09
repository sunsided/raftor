//! The repos example's grains: [`RepoGrain`], one per GitHub repository, answering from the
//! shared SQLite [`Cache`], and [`CompareGrain`], which calls two of them.

use std::fmt::Display;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::SystemTime;

use raftor::BoxFuture;
use raftor::CallError;
use raftor::ExclusiveContext;
use raftor::GrainId;
use raftor::SharedContext;
use repos_api::Comparison;
use repos_api::RepoError;
use repos_api::RepoInfo;
use repos_api::RepoRef;
use rusqlite::Connection;

use crate::store;

/// Fetches a repository from GitHub, or from a fake in tests.
pub trait Fetch: Send + Sync {
    /// Repository `name`, a valid `owner/name`. The grain sets `name` and `fetched_at`.
    fn fetch<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<RepoInfo, RepoError>>;
}

/// The database and the fetcher that all repository grains of the process share.
pub struct Cache {
    /// The SQLite connection, one for all grains.
    // shortcut: one connection serialises all queries; use a pool once that shows.
    db: Mutex<Connection>,
    /// Where rows come from when missing or stale.
    fetcher: Box<dyn Fetch>,
    /// How old a row may get before the grain fetches it again.
    ttl: Duration,
}

/// The process's cache. Grains are built by `Default` and get no handle from their node,
/// so the server installs the cache here before it starts.
pub static CACHE: OnceLock<Cache> = OnceLock::new();

impl Cache {
    /// A cache over `db`, filled by `fetcher`, whose rows go stale after `ttl`.
    pub fn new(db: Connection, fetcher: Box<dyn Fetch>, ttl: Duration) -> Self {
        Self {
            db: Mutex::new(db),
            fetcher,
            ttl,
        }
    }

    /// Whether `info` is younger than the TTL.
    fn fresh(&self, info: &RepoInfo) -> bool {
        now().saturating_sub(info.fetched_at) < self.ttl.as_secs()
    }

    /// Run `query` on the connection on a blocking thread, so SQLite stalls no turn.
    async fn query<T: Send + 'static>(
        &'static self,
        query: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, RepoError> {
        let result = tokio::task::spawn_blocking(move || {
            query(&self.db.lock().unwrap_or_else(PoisonError::into_inner))
        })
        .await;

        match result {
            Ok(result) => result.map_err(|error| storage(&error)),
            Err(error) => Err(storage(&error)),
        }
    }

    /// Fetch `name` from GitHub and store it as fetched now.
    async fn fetch(&'static self, name: &str) -> Result<RepoInfo, RepoError> {
        let mut info = self.fetcher.fetch(name).await?;
        name.clone_into(&mut info.name);
        info.fetched_at = now();
        let row = info.clone();
        self.query(move |db| store::write(db, &row)).await?;

        Ok(info)
    }
}

/// The installed cache.
fn cache() -> Result<&'static Cache, RepoError> {
    CACHE.get().ok_or_else(|| storage(&"no cache installed"))
}

/// One GitHub repository, keyed by `owner/name`. Keeps its row in memory once loaded.
#[derive(Default)]
pub struct RepoGrain {
    /// The row last read or fetched; `None` until the first call.
    info: Option<RepoInfo>,
}

#[raftor::grain(implements = repos_api::Repo)]
impl RepoGrain {
    /// [`repos_api::RepoRef::info`].
    #[method]
    async fn info(&mut self, ctx: &mut ExclusiveContext<'_, Self>) -> Result<RepoInfo, RepoError> {
        let name = key(ctx.id())?;
        let cache = cache()?;
        if self.info.is_none() {
            let owned = name.to_owned();
            self.info = cache.query(move |db| store::read(db, &owned)).await?;
        }

        match &self.info {
            Some(info) if cache.fresh(info) => Ok(info.clone()),
            _ => self.fetch(cache, name).await,
        }
    }

    /// [`repos_api::RepoRef::refresh`].
    #[method]
    async fn refresh(
        &mut self,
        ctx: &mut ExclusiveContext<'_, Self>,
    ) -> Result<RepoInfo, RepoError> {
        self.fetch(cache()?, key(ctx.id())?).await
    }
}

impl RepoGrain {
    /// Fetch `name` through `cache`, and keep the result.
    async fn fetch(&mut self, cache: &'static Cache, name: &str) -> Result<RepoInfo, RepoError> {
        let info = cache.fetch(name).await?;
        self.info = Some(info.clone());

        Ok(info)
    }
}

/// Compares two repositories by calling their grains. Stateless.
#[derive(Default)]
pub struct CompareGrain;

#[raftor::grain(implements = repos_api::Compare)]
impl CompareGrain {
    /// [`repos_api::CompareRef::compare`].
    #[method]
    async fn compare(
        &self,
        ctx: &SharedContext<'_, Self>,
        left: String,
        right: String,
    ) -> Result<Comparison, RepoError> {
        let left_repo = ctx.get::<RepoRef>(left.as_str());
        let right_repo = ctx.get::<RepoRef>(right.as_str());
        let (left, right) = tokio::join!(left_repo.info(), right_repo.info());

        Ok(Comparison {
            left: left.map_err(application)?,
            right: right.map_err(application)?,
        })
    }
}

/// The `owner/name` of the repository grain `id`, if it is one GitHub could have.
fn key(id: &GrainId) -> Result<&str, RepoError> {
    let name = id.key.as_str().unwrap_or_default();
    let valid_part = |part: &str| {
        !part.is_empty()
            && part != "."
            && part != ".."
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };

    match name.split_once('/') {
        Some((owner, repo)) if valid_part(owner) && valid_part(repo) => Ok(name),
        _ => Err(RepoError::InvalidName {
            name: name.to_owned(),
        }),
    }
}

/// The repository grain's own error from a call to it, or why the call failed.
fn application(error: CallError<RepoError>) -> RepoError {
    match error {
        CallError::Application(error) => error,
        other => RepoError::Unavailable {
            reason: other.to_string(),
        },
    }
}

/// `error` as a cache failure.
fn storage(error: &dyn Display) -> RepoError {
    RepoError::Storage {
        reason: error.to_string(),
    }
}

/// Seconds since the Unix epoch.
fn now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

#[cfg(test)]
mod tests {
    use raftor::GrainTypeId;

    use super::*;

    /// The validated key of `name`.
    fn checked(name: &str) -> Result<String, RepoError> {
        key(&GrainId::new(GrainTypeId(3), name)).map(str::to_owned)
    }

    /// `owner/name` passes; anything that could leave the API path does not.
    #[test]
    fn keys_are_owner_slash_name() {
        assert_eq!(
            checked("rust-lang/rust.vim").as_deref(),
            Ok("rust-lang/rust.vim")
        );
        for bad in [
            "rust", "a/b/c", "/b", "a/", "../b", "a/..", "a/b?x=1", "a b/c", "",
        ] {
            assert!(checked(bad).is_err(), "{bad:?} passed");
        }
    }
}
