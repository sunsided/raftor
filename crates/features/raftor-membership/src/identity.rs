//! A node's identity, kept in its data directory.
//!
//! The file [`NODE_ID_FILE`] holds the id in decimal followed by a newline. It is written once,
//! atomically (a temporary file, synced, then renamed, then the directory synced), and never
//! rewritten: a node whose file is unreadable stops instead of becoming a new node on the same
//! disk.

use std::fs;
use std::fs::File;
use std::io;
use std::io::Write;
use std::path::Path;

use raftor_domain::control::NodeId;
use raftor_rt::Runtime;

/// The file in the data directory that holds the node id.
pub const NODE_ID_FILE: &str = "node-id";

/// The node id stored in `dir`, or a new random one, stored there first, if `dir` holds
/// none. Creates `dir` if needed. A new id is never 0.
///
/// # Errors
///
/// Fails when `dir` cannot be created or read, when the id cannot be stored, or with
/// [`io::ErrorKind::InvalidData`] when the stored id does not parse.
pub fn load_or_create(dir: &Path, runtime: &dyn Runtime) -> io::Result<NodeId> {
    fs::create_dir_all(dir)?;
    let path = dir.join(NODE_ID_FILE);
    match fs::read_to_string(&path) {
        Ok(text) => parse(&text),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let id = fresh(runtime);
            store(dir, id)?;
            Ok(id)
        }
        Err(error) => Err(error),
    }
}

/// The id in a node-id file's `text`.
fn parse(text: &str) -> io::Result<NodeId> {
    text.trim_end_matches('\n')
        .parse()
        .map(NodeId)
        .map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{NODE_ID_FILE} does not hold a node id: {error}"),
            )
        })
}

/// A random, non-zero id from `runtime`.
fn fresh(runtime: &dyn Runtime) -> NodeId {
    loop {
        let id = runtime.random_u64();
        if id != 0 {
            return NodeId(id);
        }
    }
}

/// Write `id` to `dir` atomically and durably.
fn store(dir: &Path, id: NodeId) -> io::Result<()> {
    let temporary = dir.join(format!("{NODE_ID_FILE}.tmp"));
    let mut file = File::create(&temporary)?;
    writeln!(file, "{}", id.0)?;
    file.sync_all()?;
    fs::rename(&temporary, dir.join(NODE_ID_FILE))?;

    // The rename is durable only once the directory is.
    File::open(dir)?.sync_all()
}
