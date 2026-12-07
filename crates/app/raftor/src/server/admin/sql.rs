//! SQL over the admin endpoint's tables (issue #126), behind the `sql` feature.
//!
//! Each query runs on a fresh in-memory SQLite database, filled with the rows the JSON
//! routes serve: `members`, `shards`, `handoffs` and `activations`, with the same columns.
//! Ids, hashes and Epochs stay text, as in the JSON. The fixed-width hex hashes still sort
//! in hash order.
//!
//! The query comes from the network, so the database refuses all but reading:
//!
//! - An authorizer allows only `SELECT`, reading tables, calling functions and recursive
//!   common table expressions. It refuses `ATTACH`, `PRAGMA`, DDL and writes.
//! - It runs one statement and no more, and it may attach no database.
//! - A text or blob is capped at [`MAX_VALUE_BYTES`], the query at [`MAX_QUERY_BYTES`], and
//!   the result at [`MAX_ROWS`] rows.
//! - A query is aborted once its time is up, checked every [`STEPS_PER_CHECK`] virtual
//!   machine steps, so an endless or expensive query ends.

use rusqlite::Connection;
use rusqlite::hooks::AuthAction;
use rusqlite::hooks::AuthContext;
use rusqlite::hooks::Authorization;
use rusqlite::limits::Limit;
use rusqlite::types::Value as SqlValue;
use rusqlite::types::ValueRef;
use serde_json::Map;
use serde_json::Value;

/// The tables and their columns, in the order the JSON routes write them.
pub(super) const TABLES: [(&str, &[&str]); 4] = [
    ("members", &["node", "status"]),
    (
        "shards",
        &["shard", "first", "last", "owner", "epoch", "moving_to"],
    ),
    ("handoffs", &["shard", "from", "to"]),
    ("activations", &["grain_type", "activations"]),
];

/// The longest query accepted, in bytes.
const MAX_QUERY_BYTES: usize = 4_096;

/// The most rows a result may have; a query with more fails.
const MAX_ROWS: usize = 10_000;

/// The longest text or blob a query may make, in bytes.
const MAX_VALUE_BYTES: i32 = 1_024;

/// The virtual machine steps between two checks of the step budget.
const STEPS_PER_CHECK: i32 = 1_000;

/// The result of `query` over `tables`, each named as in [`TABLES`] and holding the JSON
/// array its route serves: an array with one object per row.
///
/// The query runs on the calling thread until `expired` returns `true`, which it asks
/// every [`STEPS_PER_CHECK`] steps. shortcut: it blocks one runtime worker for that long;
/// move it to a blocking pool if queries need more time.
///
/// # Errors
///
/// A message when the query is too long, refused, fails, or returns too many rows.
pub(super) fn query(
    query: &str,
    tables: &[(&str, Value)],
    expired: impl FnMut() -> bool + Send + 'static,
) -> Result<Value, String> {
    if query.len() > MAX_QUERY_BYTES {
        return Err(format!("the query is longer than {MAX_QUERY_BYTES} bytes"));
    }

    let mut connection = Connection::open_in_memory().map_err(|error| error.to_string())?;
    fill(&connection, tables).map_err(|error| error.to_string())?;
    lock_down(&mut connection, expired).map_err(|error| error.to_string())?;

    run(&connection, query).map_err(|error| error.to_string())
}

/// Create the tables in `connection` and insert the rows of `tables`.
fn fill(connection: &Connection, tables: &[(&str, Value)]) -> rusqlite::Result<()> {
    for (name, columns) in TABLES {
        let quoted: Vec<String> = columns
            .iter()
            .map(|column| format!("\"{column}\""))
            .collect();
        let quoted = quoted.join(", ");
        connection.execute(&format!("CREATE TABLE {name} ({quoted})"), [])?;

        let placeholders = vec!["?"; columns.len()].join(", ");
        let mut insert = connection.prepare(&format!(
            "INSERT INTO {name} ({quoted}) VALUES ({placeholders})"
        ))?;
        let rows = tables
            .iter()
            .find(|(table, _)| table == &name)
            .and_then(|(_, rows)| rows.as_array());
        for row in rows.into_iter().flatten() {
            let values = columns.iter().map(|column| sql_value(&row[*column]));
            insert.execute(rusqlite::params_from_iter(values))?;
        }
    }

    Ok(())
}

/// The SQLite value of the JSON `value`: text, a number or `NULL`.
fn sql_value(value: &Value) -> SqlValue {
    match value {
        Value::String(text) => SqlValue::Text(text.clone()),
        Value::Number(number) => number.as_i64().map_or_else(
            || number.as_f64().map_or(SqlValue::Null, SqlValue::Real),
            SqlValue::Integer,
        ),
        Value::Bool(flag) => SqlValue::Integer(i64::from(*flag)),
        Value::Null | Value::Array(_) | Value::Object(_) => SqlValue::Null,
    }
}

/// Make `connection` read-only for what comes next, with the authorizer and the limits,
/// and abort its statements once `expired` says so.
fn lock_down(
    connection: &mut Connection,
    expired: impl FnMut() -> bool + Send + 'static,
) -> rusqlite::Result<()> {
    connection.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;
    connection.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_VALUE_BYTES)?;
    connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Select
        | AuthAction::Read { .. }
        | AuthAction::Function { .. }
        | AuthAction::Recursive => Authorization::Allow,
        _ => Authorization::Deny,
    }))?;

    connection.progress_handler(STEPS_PER_CHECK, Some(expired))
}

/// The rows `query` returns on `connection`, as JSON objects.
fn run(connection: &Connection, query: &str) -> Result<Value, Box<dyn std::error::Error>> {
    let mut statement = connection.prepare(query)?;
    if !statement.readonly() {
        return Err("only reading statements are served".into());
    }

    let columns: Vec<String> = statement.column_names().map(str::to_owned).collect();
    let mut rows = statement.query([])?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        if result.len() == MAX_ROWS {
            return Err(format!("the result has more than {MAX_ROWS} rows").into());
        }

        let mut object = Map::new();
        for (index, column) in columns.iter().enumerate() {
            object.insert(column.clone(), json_value(row.get_ref(index)?));
        }
        result.push(Value::Object(object));
    }

    Ok(Value::Array(result))
}

/// The JSON value of the SQLite `value`; a blob becomes its length in a text.
fn json_value(value: ValueRef<'_>) -> Value {
    match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(number) => number.into(),
        ValueRef::Real(number) => {
            serde_json::Number::from_f64(number).map_or(Value::Null, Value::Number)
        }
        ValueRef::Text(text) => String::from_utf8_lossy(text).into_owned().into(),
        ValueRef::Blob(blob) => format!("<blob of {} bytes>", blob.len()).into(),
    }
}

#[cfg(test)]
mod tests {
    //! Reading works; everything else is refused.

    use std::time::Duration;

    use raftor_rt::MonotonicClock as _;
    use raftor_rt::TokioRuntime;
    use serde_json::json;

    use super::*;

    /// A deadline 200 ms from now.
    fn soon() -> impl FnMut() -> bool + Send + 'static {
        let clock = TokioRuntime::new();
        let deadline = clock
            .read()
            .checked_add(Duration::from_millis(200))
            .unwrap();
        move || clock.read() >= deadline
    }

    /// Two members and one shard.
    fn tables() -> Vec<(&'static str, Value)> {
        vec![
            (
                "members",
                json!([
                    {"node": "1", "status": "active"},
                    {"node": "2", "status": "leaving"},
                ]),
            ),
            (
                "shards",
                json!([{
                    "shard": "/raftor-shard/0x0000000000000000",
                    "first": "0x0000000000000000",
                    "last": "0xffffffffffffffff",
                    "owner": "1",
                    "epoch": "3",
                    "moving_to": null,
                }]),
            ),
            ("activations", json!([{"grain_type": 7, "activations": 2}])),
        ]
    }

    /// A select returns its rows as objects, with text, numbers and nulls kept.
    #[test]
    fn selects_return_rows() {
        let rows = query(
            "SELECT m.node, s.moving_to, a.activations FROM members m \
             JOIN shards s ON s.owner = m.node, activations a",
            &tables(),
            soon(),
        )
        .unwrap();
        assert_eq!(
            rows,
            json!([{"node": "1", "moving_to": null, "activations": 2}])
        );

        let empty = query("SELECT * FROM handoffs", &tables(), soon()).unwrap();
        assert_eq!(empty, json!([]));
    }

    /// Writes, schema changes, attachments, pragmas and a second statement are refused.
    #[test]
    fn refuses_all_but_reading() {
        for text in [
            "ATTACH DATABASE 'x.db' AS x",
            "PRAGMA table_info(shards)",
            "CREATE TABLE t (a)",
            "INSERT INTO members VALUES ('9', 'active')",
            "UPDATE members SET status = 'dead'",
            "DELETE FROM members",
            "DROP TABLE members",
            "SELECT 1; DELETE FROM members",
            "VACUUM INTO 'x.db'",
            "SELECT load_extension('x')",
        ] {
            assert!(query(text, &tables(), soon()).is_err(), "{text} was served");
        }
    }

    /// An endless query is aborted, and so are huge values, long queries and long results.
    #[test]
    fn caps_the_work() {
        let endless = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) \
                       SELECT count(*) FROM n";
        assert!(query(endless, &tables(), soon()).is_err());
        let heavy = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
                     WHERE i < 100000000) SELECT count(*) FROM n \
                     WHERE hex(zeroblob(500 + i % 2)) LIKE '%1'";
        let clock = TokioRuntime::new();
        let start = clock.read();
        assert!(query(heavy, &tables(), soon()).is_err());
        let took = clock.read().duration_since(start);
        assert!(took < Duration::from_secs(1), "{took:?}");
        assert!(query("SELECT zeroblob(100000000)", &tables(), soon()).is_err());
        assert!(
            query(
                &format!("SELECT '{}'", "x".repeat(5_000)),
                &tables(),
                soon()
            )
            .is_err()
        );

        let many = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
                    WHERE i < 20000) SELECT i FROM n";
        assert!(query(many, &tables(), soon()).is_err());
    }
}
