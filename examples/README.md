# Examples

Public domain ([CC0-1.0](https://github.com/sunsided/raftor/blob/main/LICENSES/CC0-1.0.txt)):
copy them into anything.

| Binary | What it shows |
|---|---|
| `account` | The `Account` grain on one in-process node: deposits, withdrawals and a refused overdraft. |
| `lobby-server` | A single-node cluster that hosts the `Lobbies` grain, backed by `lobbyism-server`, behind a gateway on `127.0.0.1:7878`. |
| `lobby-client` | Plays a short match script through that gateway. |

```sh
cargo run -p raftor-examples --bin account
cargo run -p raftor-examples --bin lobby-server
cargo run -p raftor-examples --bin lobby-client   # in a second terminal
```

`cargo test -p raftor-examples` runs both lobby players through a gateway. The
`account-node` server, which the deploy image runs, lives in the `raftor` crate and serves
the same `Account` grain.
