//! The repos example's cache: one SQLite table, a row per repository, shared by all its
//! grains.

use std::path::Path;

use repos_api::RepoInfo;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::Row;
use rusqlite::params;

/// Creates the table, if the database has none yet.
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS repos (
    name TEXT PRIMARY KEY,
    description TEXT,
    stars INTEGER NOT NULL,
    forks INTEGER NOT NULL,
    open_issues INTEGER NOT NULL,
    language TEXT,
    topics TEXT NOT NULL,
    default_branch TEXT NOT NULL,
    pushed_at TEXT NOT NULL,
    license TEXT,
    archived INTEGER NOT NULL,
    html_url TEXT NOT NULL,
    fetched_at INTEGER NOT NULL
)";

/// Reads one row by name, in [`decode`]'s column order.
const READ: &str = "SELECT name, description, stars, forks, open_issues, language, topics,
    default_branch, pushed_at, license, archived, html_url, fetched_at
    FROM repos WHERE name = ?1";

/// Inserts or replaces one row.
const WRITE: &str = "INSERT OR REPLACE INTO repos (name, description, stars, forks,
    open_issues, language, topics, default_branch, pushed_at, license, archived, html_url,
    fetched_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)";

/// Separates topics in their column; GitHub topics hold only `a-z`, `0-9` and `-`.
const TOPIC_SEPARATOR: char = ',';

/// Open the database at `path`, creating it and its table if missing.
///
/// # Errors
///
/// When SQLite cannot open the file or create the table.
pub fn open(path: &Path) -> rusqlite::Result<Connection> {
    let connection = Connection::open(path)?;
    connection.execute(SCHEMA, [])?;

    Ok(connection)
}

/// The row of repository `name`, if there is one.
///
/// # Errors
///
/// When the query fails or the row does not decode.
pub fn read(connection: &Connection, name: &str) -> rusqlite::Result<Option<RepoInfo>> {
    connection.query_row(READ, [name], decode).optional()
}

/// Store `info` as the row of `info.name`, replacing the old one.
///
/// # Errors
///
/// When the statement fails, or a count exceeds SQLite's `i64`.
pub fn write(connection: &Connection, info: &RepoInfo) -> rusqlite::Result<()> {
    connection.execute(
        WRITE,
        params![
            info.name,
            info.description,
            info.stars,
            info.forks,
            info.open_issues,
            info.language,
            info.topics.join(&TOPIC_SEPARATOR.to_string()),
            info.default_branch,
            info.pushed_at,
            info.license,
            info.archived,
            info.html_url,
            info.fetched_at,
        ],
    )?;

    Ok(())
}

/// A row of [`READ`] as a [`RepoInfo`].
fn decode(row: &Row<'_>) -> rusqlite::Result<RepoInfo> {
    let topics: String = row.get(6)?;
    let topics = topics
        .split(TOPIC_SEPARATOR)
        .filter(|topic| !topic.is_empty())
        .map(str::to_owned)
        .collect();

    Ok(RepoInfo {
        name: row.get(0)?,
        description: row.get(1)?,
        stars: row.get(2)?,
        forks: row.get(3)?,
        open_issues: row.get(4)?,
        language: row.get(5)?,
        topics,
        default_branch: row.get(7)?,
        pushed_at: row.get(8)?,
        license: row.get(9)?,
        archived: row.get(10)?,
        html_url: row.get(11)?,
        fetched_at: row.get(12)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh in-memory database with the table.
    fn memory() -> Connection {
        let connection = Connection::open_in_memory().unwrap();
        connection.execute(SCHEMA, []).unwrap();
        connection
    }

    /// Every field reads back as written, the optional ones set.
    #[test]
    fn full_row_round_trips() {
        let connection = memory();
        let info = RepoInfo {
            name: "sunsided/raftor".to_owned(),
            description: Some("virtual actors".to_owned()),
            stars: 42,
            forks: 7,
            open_issues: 3,
            language: Some("Rust".to_owned()),
            topics: vec!["actors".to_owned(), "raft".to_owned()],
            default_branch: "main".to_owned(),
            pushed_at: "2026-12-10T08:00:00Z".to_owned(),
            license: Some("MIT".to_owned()),
            archived: true,
            html_url: "https://github.com/sunsided/raftor".to_owned(),
            fetched_at: 1_765_000_000,
        };

        write(&connection, &info).unwrap();

        assert_eq!(read(&connection, &info.name).unwrap(), Some(info));
    }

    /// Unset options and no topics read back as such, and a rewrite replaces the row.
    #[test]
    fn sparse_row_round_trips_and_replaces() {
        let connection = memory();
        let mut info = RepoInfo {
            name: "a/b".to_owned(),
            ..RepoInfo::default()
        };
        write(&connection, &info).unwrap();
        info.stars = 1;
        write(&connection, &info).unwrap();

        assert_eq!(read(&connection, "a/b").unwrap(), Some(info));
    }

    /// A repository without a row reads as `None`.
    #[test]
    fn missing_row_is_none() {
        assert_eq!(read(&memory(), "a/b").unwrap(), None);
    }
}
