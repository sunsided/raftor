# Examples

Public domain ([CC0-1.0](https://github.com/sunsided/raftor/blob/main/LICENSES/CC0-1.0.txt)):
copy them into anything.

| Package, binary | What it shows |
|---|---|
| `raftor-examples`, `account` | The `Account` grain on one in-process node: deposits, withdrawals and a refused overdraft. The grain declares its interface on its own `impl` block. |
| `lobby-api` | The `Lobbies` interface, an `#[interface]` trait: all that callers of the lobby grain need. |
| `raftor-examples`, `lobby-server` | A single-node cluster that hosts the lobby grain, which implements `Lobbies` with `lobbyism-server`, behind a gateway on `127.0.0.1:7878`. |
| `lobby-client` | Plays a short match script through that gateway. It depends on `lobby-api` and `lobbyism`'s message types only, and registers nothing with its client. |
| `repos-api` | The `Repo` and `Compare` interfaces: a grain per GitHub repository, keyed by `owner/name`, and a grain that compares two of them. |
| `raftor-examples`, `repos-server` | A single-node cluster that hosts both grains behind a gateway on `127.0.0.1:7879`. Repo grains share one SQLite cache and fetch from the GitHub REST API when their row is missing or older than an hour. `Compare` calls two `Repo` grains from its own turn. |
| `repos-client` | A terminal UI: type or pick an `owner/name` to look it up, or two to compare them. It depends on `repos-api` only. |

```sh
cargo run -p raftor-examples --bin account
cargo run -p raftor-examples --bin lobby-server
cargo run -p lobby-client   # in a second terminal

cargo run -p raftor-examples --bin repos-server
cargo run -p repos-client   # in a second terminal
```

The same, through the Taskfile: `task examples:account`, `task examples:lobby:server` and
`task examples:lobby:client`, `task examples:repos:server` and `task examples:repos:client`.
Arguments go after `--`, such as a gateway address: `task examples:repos:client -- 127.0.0.1:7879`.

`repos-server` works against the real GitHub API without a token, which allows 60 calls an
hour; set `GITHUB_TOKEN` for more. `REPOS_DB` names the cache file,
`raftor-repos.sqlite3` in the temporary directory by default. In the client, Enter looks
up, F5 fetches anew from GitHub, the arrow keys pick a recent name and Esc quits.

What calling the grains looks like, from a client or from another grain's context:

```rust
let client = Client::builder(vec![gateway], ClientSecurity::Plain).build();
let tokio = client.get::<RepoRef>("tokio-rs/tokio").info().await?;
println!("{} has {} stars", tokio.name, tokio.stars);
let both = client.get::<CompareRef>("any").compare(left, right).await?;
```

`info()` returns `Result<RepoInfo, CallError<RepoError>>`: the grain's own error, such as
`RepoError::NotFound`, arrives as `CallError::Application`.

`cargo test -p raftor-examples` runs both lobby players through a gateway, and the repos
grains against a fake GitHub and a temporary SQLite file. The
`account-node` server, which the deploy image runs, lives in the `raftor` crate and serves
the same `Account` grain.
