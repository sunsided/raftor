//! The repos example: the `Repo` and `Compare` grains behind a server's gateway, with a fake
//! GitHub and a SQLite file.
//!
//! All tests share the process's one cache, as the grains do; each uses its own repositories.

#[path = "grain.rs"]
mod grain;
#[path = "store.rs"]
mod store;

/// The tests, in a `cfg(test)` module so their helpers may unwrap.
#[cfg(test)]
mod repos {
    use super::grain;
    use super::store;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::LazyLock;
    use std::sync::Mutex;
    use std::time::Duration;

    use raftor::BoxFuture;
    use raftor::CallError;
    use raftor::Client;
    use raftor::Server;
    use raftor::ServerConfig;
    use raftor::security::ClientSecurity;
    use repos_api::CompareRef;
    use repos_api::RepoError;
    use repos_api::RepoInfo;
    use repos_api::RepoRef;
    use tempfile::TempDir;

    use grain::CACHE;
    use grain::Cache;
    use grain::CompareGrain;
    use grain::Fetch;
    use grain::RepoGrain;

    /// The directory of the shared cache file; a static, so it is never removed.
    static DIR: LazyLock<TempDir> = LazyLock::new(|| tempfile::tempdir().unwrap());

    /// The fetches per repository that the fake GitHub served.
    static FETCHES: LazyLock<Mutex<HashMap<String, u64>>> = LazyLock::new(Mutex::default);

    /// A GitHub that knows every repository but `*/missing`, and whose star count is the number
    /// of times it was asked.
    struct FakeGitHub;

    impl Fetch for FakeGitHub {
        fn fetch<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<RepoInfo, RepoError>> {
            Box::pin(async move {
                if name.ends_with("/missing") {
                    return Err(RepoError::NotFound {
                        name: name.to_owned(),
                    });
                }
                let mut fetches = FETCHES.lock().unwrap();
                let count = fetches.entry(name.to_owned()).or_default();
                *count = count.saturating_add(1);

                Ok(RepoInfo {
                    stars: *count,
                    language: Some("Rust".to_owned()),
                    ..RepoInfo::default()
                })
            })
        }
    }

    /// The shared cache file.
    fn db() -> PathBuf {
        DIR.path().join("repos.sqlite3")
    }

    /// How often the fake GitHub served `name`.
    fn fetches(name: &str) -> u64 {
        FETCHES
            .lock()
            .unwrap()
            .get(name)
            .copied()
            .unwrap_or_default()
    }

    /// A one-node server hosting the repos grains over the shared cache, and a client of its
    /// gateway.
    async fn start() -> (Server, Client, TempDir) {
        CACHE.get_or_init(|| {
            let ttl = Duration::from_hours(1);
            Cache::new(store::open(&db()).unwrap(), Box::new(FakeGitHub), ttl)
        });
        let dir = tempfile::tempdir().unwrap();
        let vars = HashMap::from([
            ("RAFTOR_DATA_DIR", dir.path().display().to_string()),
            ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
            ("RAFTOR_SECURITY", "insecure_dev".to_owned()),
            ("RAFTOR_BOOTSTRAP_VOTERS", "1".to_owned()),
            ("RAFTOR_GATEWAY_LISTEN", "127.0.0.1:0".to_owned()),
        ]);
        let config = ServerConfig::from_vars(|name| vars.get(name).cloned()).unwrap();
        let server = Server::start(&config, |node| {
            node.grain::<RepoGrain>().grain::<CompareGrain>()
        })
        .await
        .unwrap();
        let gateway = server.gateway_address().expect("a gateway listens");
        let client = Client::builder(vec![gateway.to_string()], ClientSecurity::Plain).build();

        (server, client, dir)
    }

    /// The cache file's row of `name`, read past the grains.
    fn row(name: &str) -> Option<RepoInfo> {
        store::read(&store::open(&db()).unwrap(), name).unwrap()
    }

    /// The first query fetches from GitHub and stores the row.
    #[tokio::test(flavor = "multi_thread")]
    async fn first_query_fetches_and_stores() {
        let (server, client, _dir) = start().await;

        let info = client.get::<RepoRef>("t1/first").info().await.unwrap();

        assert_eq!((info.name.as_str(), info.stars), ("t1/first", 1));
        assert_eq!(fetches("t1/first"), 1);
        assert_eq!(row("t1/first"), Some(info));
        server.stop().await.unwrap();
    }

    /// A second query, and a query after the grain re-activates on a new server, read the
    /// cache without fetching again.
    #[tokio::test(flavor = "multi_thread")]
    async fn second_query_and_reactivation_read_the_cache() {
        let (server, client, _dir) = start().await;
        let first = client.get::<RepoRef>("t2/again").info().await.unwrap();
        let second = client.get::<RepoRef>("t2/again").info().await.unwrap();
        server.stop().await.unwrap();

        let (server, client, _dir) = start().await;
        let reactivated = client.get::<RepoRef>("t2/again").info().await.unwrap();

        assert_eq!(fetches("t2/again"), 1);
        assert_eq!((&second, &reactivated), (&first, &first));
        server.stop().await.unwrap();
    }

    /// A row older than the TTL is fetched again, and the new row replaces it; `refresh`
    /// fetches regardless.
    #[tokio::test(flavor = "multi_thread")]
    async fn stale_rows_are_fetched_again() {
        let stale = RepoInfo {
            name: "t3/stale".to_owned(),
            stars: 99,
            fetched_at: 0,
            ..RepoInfo::default()
        };
        store::write(&store::open(&db()).unwrap(), &stale).unwrap();
        let (server, client, _dir) = start().await;
        let repo = client.get::<RepoRef>("t3/stale");

        let fetched = repo.info().await.unwrap();
        let refreshed = repo.refresh().await.unwrap();

        assert_eq!((fetched.stars, refreshed.stars), (1, 2));
        assert_eq!(row("t3/stale"), Some(refreshed));
        server.stop().await.unwrap();
    }

    /// `Compare` calls both repositories' grains from its own turn.
    #[tokio::test(flavor = "multi_thread")]
    async fn compare_calls_both_repo_grains() {
        let (server, client, _dir) = start().await;

        let both = client
            .get::<CompareRef>("any")
            .compare("t4/left".to_owned(), "t4/right".to_owned())
            .await
            .unwrap();

        assert_eq!(
            (both.left.name.as_str(), both.right.name.as_str()),
            ("t4/left", "t4/right")
        );
        assert_eq!(row("t4/right"), Some(both.right));
        server.stop().await.unwrap();
    }

    /// The grain's errors reach the caller as `RepoError`s, through `Compare` too.
    #[tokio::test(flavor = "multi_thread")]
    async fn errors_arrive_typed() {
        let (server, client, _dir) = start().await;

        let missing = client.get::<RepoRef>("t5/missing").info().await;
        let invalid = client.get::<RepoRef>("../etc").info().await;
        let compared = client
            .get::<CompareRef>("any")
            .compare("t5/fine".to_owned(), "t5/missing".to_owned())
            .await;

        let not_found = RepoError::NotFound {
            name: "t5/missing".to_owned(),
        };
        assert_eq!(missing, Err(CallError::Application(not_found.clone())));
        assert!(matches!(
            invalid,
            Err(CallError::Application(RepoError::InvalidName { .. }))
        ));
        assert_eq!(compared, Err(CallError::Application(not_found)));
        assert_eq!(row("t5/missing"), None);
        server.stop().await.unwrap();
    }
}
