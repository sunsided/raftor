# Examples

Public domain ([CC0-1.0](https://github.com/sunsided/raftor/blob/main/LICENSES/CC0-1.0.txt)):
copy them into anything.

| Package, binary | What it shows |
|---|---|
| `raftor-examples`, `account` | The `Account` grain on one in-process node: deposits, withdrawals and a refused overdraft. The grain declares its interface on its own `impl` block. |
| `lobby-api` | The `Lobbies` interface, an `#[interface]` trait: all that callers of the lobby grain need. |
| `raftor-examples`, `lobby-server` | A single-node cluster that hosts the lobby grain, which implements `Lobbies` with `lobbyism-server`, behind a gateway on `127.0.0.1:7878`. |
| `lobby-client` | Plays a short match script through that gateway. It depends on `lobby-api` and `lobbyism`'s message types only, and registers nothing with its client. |

```sh
cargo run -p raftor-examples --bin account
cargo run -p raftor-examples --bin lobby-server
cargo run -p lobby-client   # in a second terminal
```

`cargo test -p raftor-examples` runs both lobby players through a gateway. The
`account-node` server, which the deploy image runs, lives in the `raftor` crate and serves
the same `Account` grain.
