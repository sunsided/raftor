//! SQL over the admin endpoint's tables (issue #126), behind the `sql` feature.
//!
//! Each query runs on a fresh in-memory SQLite database, filled with the rows the JSON
//! routes serve: `members`, `shards`, `handoffs` and `activations`, with the same columns.
//! Ids and hashes stay text and Epochs numbers, as in the JSON. The fixed-width hex hashes
//! still sort in hash order.
//!
//! The query comes from the network, so the database refuses all but reading:
//!
//! - An authorizer allows only `SELECT`, reading tables, recursive common table
//!   expressions and the functions in [`FUNCTIONS`]. It refuses `ATTACH`, `PRAGMA`, DDL,
//!   writes, transactions, pragma table functions and every other function, such as
//!   `load_extension`. The schema reads from `sqlite_schema`.
//! - It runs one statement and no more, and it may attach no database.
//! - A text or blob is capped at [`MAX_VALUE_BYTES`], the query at [`MAX_QUERY_BYTES`], a
//!   statement at [`MAX_COLUMNS`] columns, and the result at [`MAX_ROWS`] rows and
//!   [`MAX_RESULT_BYTES`] bytes.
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

/// The functions a query may call: aggregates, string and number helpers. Anything else,
/// such as `load_extension`, `zeroblob` or `randomblob`, is refused.
const FUNCTIONS: [&str; 34] = [
    "abs",
    "avg",
    "char",
    "coalesce",
    "concat",
    "concat_ws",
    "count",
    "format",
    "glob",
    "group_concat",
    "hex",
    "ifnull",
    "iif",
    "instr",
    "length",
    "like",
    "lower",
    "ltrim",
    "max",
    "min",
    "nullif",
    "octet_length",
    "printf",
    "replace",
    "round",
    "rtrim",
    "string_agg",
    "substr",
    "substring",
    "sum",
    "total",
    "trim",
    "typeof",
    "upper",
];

/// Why a query has no result.
#[derive(Debug)]
pub(super) enum Failure {
    /// The query is refused, fails, or goes past a cap: the client's to change.
    Query(String),
    /// The database for it could not be set up.
    Server(String),
}

/// The longest query accepted, in bytes.
const MAX_QUERY_BYTES: usize = 4_096;

/// The most rows a result may have; a query with more fails.
const MAX_ROWS: usize = 10_000;

/// The longest text or blob a query may make, in bytes.
const MAX_VALUE_BYTES: i32 = 1_024;

/// The most columns a statement may name; `SELECT *` over every table in [`TABLES`] takes
/// 13.
const MAX_COLUMNS: i32 = 64;

/// The most bytes of column names and values a result may hold; a query with more fails.
/// A number or `NULL` counts [`SCALAR_BYTES`].
const MAX_RESULT_BYTES: usize = 4 * 1024 * 1024;

/// What a value other than a text counts toward [`MAX_RESULT_BYTES`].
const SCALAR_BYTES: usize = 8;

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
/// [`Failure::Query`] when the query is too long, refused, fails, runs out of time or
/// returns too many rows; [`Failure::Server`] when the database cannot be set up.
pub(super) fn query(
    query: &str,
    tables: &[(&str, Value)],
    expired: impl FnMut() -> bool + Send + 'static,
) -> Result<Value, Failure> {
    if query.len() > MAX_QUERY_BYTES {
        return Err(Failure::Query(format!(
            "the query is longer than {MAX_QUERY_BYTES} bytes"
        )));
    }

    let server = |error: rusqlite::Error| Failure::Server(error.to_string());
    let mut connection = Connection::open_in_memory().map_err(server)?;
    connection
        .progress_handler(STEPS_PER_CHECK, Some(expired))
        .map_err(server)?;
    fill(&connection, tables).map_err(server)?;
    lock_down(&mut connection).map_err(server)?;

    run(&connection, query).map_err(|error| Failure::Query(error.to_string()))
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

/// Make `connection` read-only for what comes next, with the authorizer and the limits.
fn lock_down(connection: &mut Connection) -> rusqlite::Result<()> {
    connection.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;
    connection.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_VALUE_BYTES)?;
    connection.set_limit(Limit::SQLITE_LIMIT_COLUMN, MAX_COLUMNS)?;
    connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Select | AuthAction::Read { .. } | AuthAction::Recursive => {
            Authorization::Allow
        }
        AuthAction::Function { function_name }
            if FUNCTIONS
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(function_name)) =>
        {
            Authorization::Allow
        }
        _ => Authorization::Deny,
    }))
}

/// The rows `query` returns on `connection`, as JSON objects.
fn run(connection: &Connection, query: &str) -> Result<Value, Box<dyn std::error::Error>> {
    let mut statement = connection.prepare(query)?;
    if !statement.readonly() {
        return Err("only reading statements are served".into());
    }

    let columns: Vec<String> = statement.column_names().map(str::to_owned).collect();
    let mut rows = statement.query([])?;
    let (mut result, mut bytes) = (Vec::new(), 0_usize);
    while let Some(row) = rows.next()? {
        if result.len() == MAX_ROWS {
            return Err(format!("the result has more than {MAX_ROWS} rows").into());
        }

        let mut object = Map::new();
        for (index, column) in columns.iter().enumerate() {
            let value = json_value(row.get_ref(index)?);
            let size = value.as_str().map_or(SCALAR_BYTES, str::len);
            bytes = bytes.saturating_add(column.len()).saturating_add(size);
            object.insert(column.clone(), value);
        }
        if bytes > MAX_RESULT_BYTES {
            return Err(format!("the result has more than {MAX_RESULT_BYTES} bytes").into());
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

    /// Whether `text` is refused as a query, not for a fault of the server.
    fn refused(text: &str) -> bool {
        matches!(query(text, &tables(), soon()), Err(Failure::Query(_)))
    }

    /// The message `text` is refused with, as a query; panics if it is served or the server
    /// fails.
    fn refusal(text: &str) -> String {
        match query(text, &tables(), soon()) {
            Err(Failure::Query(message)) => message,
            other => panic!("{text}: {other:?}"),
        }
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
                    "epoch": 3,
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

    /// Every allow-listed function kind is served, and the schema reads from `sqlite_schema`.
    #[test]
    fn serves_allowed_functions_and_the_schema() {
        let rows = query(
            "SELECT upper('a') AS u, iif(1, 2, 3) AS i, printf('%d', 7) AS p, \
             'ab' LIKE 'a%' AS l, count(*) AS c FROM members",
            &tables(),
            soon(),
        )
        .unwrap();
        assert_eq!(rows, json!([{"u": "A", "i": 2, "p": "7", "l": 1, "c": 2}]));

        let schema = query(
            "SELECT name FROM sqlite_schema WHERE name = 'shards'",
            &tables(),
            soon(),
        )
        .unwrap();
        assert_eq!(schema, json!([{"name": "shards"}]));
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
            "SELECT zeroblob(10)",
            "SELECT randomblob(10)",
            "SELECT * FROM pragma_table_info('members')",
            "BEGIN",
            "SAVEPOINT s",
        ] {
            assert!(refused(text), "{text} was served");
        }
    }

    /// An endless query is aborted, and so are huge values, long queries and long results.
    #[test]
    fn caps_the_work() {
        let endless = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) \
                       SELECT count(*) FROM n";
        assert_eq!(refusal(endless), "interrupted");
        let heavy = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
                     WHERE i < 100000000) SELECT count(*) FROM n \
                     WHERE replace(printf('%500d', i), ' ', 'x') LIKE '%1'";
        let clock = TokioRuntime::new();
        let start = clock.read();
        assert_eq!(refusal(heavy), "interrupted", "the deadline ended it");
        let took = clock.read().duration_since(start);
        assert!(took < Duration::from_secs(1), "{took:?}");
        assert!(refusal("SELECT printf('%2000d', 1)").contains("too big"));
        assert!(refusal(&format!("SELECT '{}'", "x".repeat(5_000))).contains("longer than"));

        let many = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
                    WHERE i < 20000) SELECT i FROM n";
        assert!(refusal(many).contains("more than"));
    }

    /// A wide statement is refused, and so is a result past its byte cap within the row cap:
    /// 1,000 rows of eight 1,000-byte texts.
    #[test]
    fn caps_the_result_size() {
        let wide = format!("SELECT {}", ["1"; 100].join(", "));
        assert!(refusal(&wide).contains("too many columns"), "{wide}");
        let star = query(
            "SELECT * FROM members, shards, handoffs, activations",
            &tables(),
            soon(),
        );
        assert!(star.is_ok(), "every column of every table: {star:?}");

        let texts = ["printf('%1000d', i)"; 8].join(", ");
        let large = format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000) \
             SELECT {texts} FROM n"
        );
        assert!(refusal(&large).contains("bytes"));
    }
}
