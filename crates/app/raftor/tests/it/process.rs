//! The `account-node` binary on three processes over mutual TLS (E6 AC-1, AC-7; E5 AC-8).
//!
//! Node 1 founds the cluster and owns every Shard; nodes 2 and 3 join through it. Both
//! deposit into the same account, and node 3 sees node 2's deposit: the activation runs in
//! node 1's process. On SIGTERM a node leaves and exits cleanly. A node configured with
//! `insecure_dev` in a cluster of several nodes refuses to start. A `cfg(test)` module, so
//! helpers may unwrap.

use std::io::BufRead as _;
use std::io::BufReader;
use std::process::Child;
use std::process::Command;
use std::process::ExitStatus;
use std::process::Stdio;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use raftor::Uuid;
use raftor::security::Security;

use crate::raft_tcp::answers;
use crate::raft_tcp::raw;
use crate::tcp::NAME;
use crate::tcp::Scratch;
use crate::tcp::tls;

/// How long a node may take to print what a step waits for.
const PATIENCE: Duration = Duration::from_secs(60);

/// One `account-node` process; killed on drop.
struct Process {
    /// The child.
    child: Child,
    /// Its stdout and its log on stderr, line by line.
    lines: mpsc::Receiver<String>,
    /// Its data directory.
    _data: Scratch,
}

impl Process {
    /// Start the binary with `vars` set, in a fresh data directory.
    fn start(vars: &[(&str, String)]) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let data = std::env::temp_dir().join(format!("raftor-proc-{}-{n}", std::process::id()));
        let mut command = Command::new(env!("CARGO_BIN_EXE_account-node"));
        command
            .env("RAFTOR_DATA_DIR", &data)
            .env("RAFTOR_LOG", "info,openraft=warn")
            .envs(vars.iter().map(|(k, v)| (k, v)))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();

        let (send, lines) = mpsc::channel();
        forward(child.stdout.take().unwrap(), send.clone());
        forward(child.stderr.take().unwrap(), send);

        Self {
            child,
            lines,
            _data: Scratch(data),
        }
    }

    /// The first line the node prints that starts with `prefix`; panics after [`PATIENCE`].
    fn expect(&self, prefix: &str) -> String {
        let start = Instant::now();
        loop {
            let left = PATIENCE.saturating_sub(start.elapsed());
            match self.lines.recv_timeout(left) {
                Ok(line) if line.starts_with(prefix) => return line,
                Ok(_) => {}
                Err(error) => panic!("no line {prefix:?} from the node: {error}"),
            }
        }
    }

    /// The first line the node prints or logs that contains `text`; panics after `within`.
    fn expect_containing(&self, text: &str, within: Duration) -> String {
        let start = Instant::now();
        loop {
            let left = within.saturating_sub(start.elapsed());
            match self.lines.recv_timeout(left) {
                Ok(line) if line.contains(text) => return line,
                Ok(_) => {}
                Err(error) => panic!("no line with {text:?} from the node: {error}"),
            }
        }
    }

    /// Discard what the node printed or logged so far.
    fn drain(&self) {
        while self.lines.try_recv().is_ok() {}
    }

    /// Send SIGTERM.
    fn terminate(&self) {
        let pid = self.child.id().to_string();
        let status = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
        assert!(status.success());
    }

    /// Its exit status, waiting up to [`PATIENCE`].
    fn exit(&mut self) -> ExitStatus {
        let start = Instant::now();
        while start.elapsed() < PATIENCE {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("the node did not exit");
    }
}

/// Send each line `output` gives to `send`, on a thread of its own, until either ends.
fn forward(output: impl std::io::Read + Send + 'static, send: mpsc::Sender<String>) {
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if send.send(line).is_err() {
                return;
            }
        }
    });
}

impl Drop for Process {
    fn drop(&mut self) {
        let _killed = self.child.kill();
        let _reaped = self.child.wait();
    }
}

/// What a node printed once it joined.
struct Joined {
    /// The address in its membership entry, for seeds and cluster traffic.
    address: String,
    /// Where it serves grain calls.
    grain: String,
}

impl Joined {
    /// The `joined <id> at <address> grain <grain>` line of `node`.
    fn of(node: &Process) -> Self {
        let line = node.expect("joined");
        let words: Vec<&str> = line.split_whitespace().collect();
        let [_, _, _, address, _, grain] = words[..] else {
            panic!("unexpected line {line:?}");
        };

        Self {
            address: address.to_owned(),
            grain: grain.to_owned(),
        }
    }
}

/// The variables of a node that listens on free ports, a cluster port of its own if
/// `split`, with the TLS files in `pem`, joining through `seed`.
fn node(split: bool, pem: &Scratch, seed: Option<&str>) -> Vec<(&'static str, String)> {
    let file = |name: &str| pem.0.join(name).display().to_string();
    let mut vars = vec![
        ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
        ("RAFTOR_ADVERTISE", format!("{NAME}:0")),
        ("RAFTOR_TLS_CA", file("ca.pem")),
        ("RAFTOR_TLS_CERT", file("node.pem")),
        ("RAFTOR_TLS_KEY", file("node.key")),
    ];
    if let Some(seed) = seed {
        vars.push(("RAFTOR_SEEDS", seed.to_owned()));
    }

    if split {
        vars.push(("RAFTOR_CLUSTER_LISTEN", "127.0.0.1:0".to_owned()));
        vars.push(("RAFTOR_CLUSTER_ADVERTISE", format!("{NAME}:0")));
    }

    vars
}

/// Three processes form a cluster over mutual TLS, a call crosses them, and a node that
/// gets SIGTERM leaves and exits cleanly; with cluster traffic on ports of its own if
/// `split`. Hands node 1's addresses to `check` while all three run.
fn three_processes(split: bool, check: impl FnOnce(&Joined, &Security)) {
    let (pem, security) = tls();

    let mut founder = node(split, &pem, None);
    founder.push(("RAFTOR_BOOTSTRAP_VOTERS", "3".to_owned()));
    let first = Process::start(&founder);
    let joined = Joined::of(&first);
    let seed = Some(joined.address.as_str());

    let mut vars = node(split, &pem, seed);
    vars.push(("RAFTOR_DEPOSIT", "alice:3".to_owned()));
    let second = Process::start(&vars);
    assert_eq!(second.expect("deposit"), "deposit alice 3 -> Ok(3)");

    let mut vars = node(split, &pem, seed);
    vars.push(("RAFTOR_DEPOSIT", "alice:5".to_owned()));
    let mut third = Process::start(&vars);
    assert_eq!(
        third.expect("deposit"),
        "deposit alice 5 -> Ok(8)",
        "the deposits met in one activation, on node 1"
    );
    check(&joined, &security);

    third.terminate();
    assert_eq!(third.expect("left"), "left true");
    assert!(third.exit().success());
    drop((first, second));
}

/// Three processes on one port each (E6 AC-1, E5 AC-8). The one port also answers
/// cluster RPCs.
#[test]
fn accounts_run_on_three_processes() {
    three_processes(false, |joined, security| {
        assert_eq!(joined.address, joined.grain);
        assert!(asks_cluster_id(&joined.address, security));
    });
}

/// Whether the node at `address` answers a raw request for the Cluster Id.
fn asks_cluster_id(address: &str, security: &Security) -> bool {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mut stream = raw(address, security, 98, Uuid::nil()).await;
        answers(&mut stream, 4, &()).await
    })
}

/// Three processes with cluster traffic on ports of its own (E6 AC-8). Each port serves
/// only its kind: the grain port does not answer a cluster RPC that the cluster port does.
#[test]
fn accounts_run_on_split_ports() {
    three_processes(true, |joined, security| {
        assert_ne!(joined.address, joined.grain);
        let asks = |address: &str| asks_cluster_id(address, security);
        assert!(
            asks(&joined.address),
            "the cluster port refused a cluster RPC"
        );
        assert!(
            !asks(&joined.grain),
            "the grain port answered a cluster RPC"
        );
    });
}

/// A node cut off from the other two stops serving once its Lease runs out (issue #135,
/// ADR 0004): the founder leads and owns every Shard, and when both other nodes die it
/// has no quorum to renew against.
#[test]
fn a_cut_off_node_stops_serving() {
    let (pem, _security) = tls();

    let mut founder = node(false, &pem, None);
    founder.push(("RAFTOR_BOOTSTRAP_VOTERS", "3".to_owned()));
    let first = Process::start(&founder);
    let joined = Joined::of(&first);
    let seed = Some(joined.address.as_str());
    let mut vars = node(false, &pem, seed);
    vars.push(("RAFTOR_DEPOSIT", "alice:3".to_owned()));
    let second = Process::start(&vars);
    assert_eq!(second.expect("deposit"), "deposit alice 3 -> Ok(3)");
    let third = Process::start(&node(false, &pem, seed));
    Joined::of(&third);

    // The founder starts fenced and logs it; only a fence after the peers die counts.
    first.drain();
    drop((second, third));
    first.expect_containing("lease lost, fenced", Duration::from_secs(10));
}

/// The admin endpoint of a running three-node cluster lists every member and a shard
/// table that covers the whole hash range, owned by members (issue #126).
#[test]
fn the_admin_endpoint_shows_the_cluster() {
    let (pem, _security) = tls();

    let mut founder = node(false, &pem, None);
    founder.push(("RAFTOR_BOOTSTRAP_VOTERS", "3".to_owned()));
    founder.push(("RAFTOR_ADMIN_LISTEN", "127.0.0.1:0".to_owned()));
    let first = Process::start(&founder);
    let joined = Joined::of(&first);
    let admin = first.expect("admin").replace("admin ", "");
    let seed = Some(joined.address.as_str());
    let others = [
        Process::start(&node(false, &pem, seed)),
        Process::start(&node(false, &pem, seed)),
    ];
    for other in &others {
        Joined::of(other);
    }

    let start = Instant::now();
    let members = loop {
        let members = http_get(&admin, "/api/members");
        if members.as_array().unwrap().len() == 3 || start.elapsed() > PATIENCE {
            break members;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let members: Vec<&str> = members
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["node"].as_str().unwrap())
        .collect();
    assert_eq!(members.len(), 3, "{members:?}");

    let shards = http_get(&admin, "/api/shards");
    let shards = shards.as_array().unwrap();
    let hash = |value: &serde_json::Value| {
        u64::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
    };
    let mut next = Some(0_u64);
    for shard in shards {
        assert_eq!(Some(hash(&shard["first"])), next, "a gap before {shard}");
        assert!(
            members.contains(&shard["owner"].as_str().unwrap()),
            "{shard}"
        );
        next = hash(&shard["last"]).checked_add(1);
    }
    assert_eq!(next, None, "the shards stop short of the last hash");

    #[cfg(feature = "sql")]
    {
        let selected = http_get(&admin, "/api/sql?q=SELECT+*+FROM+shards+ORDER+BY+first");
        assert_eq!(
            selected.as_array().unwrap(),
            shards,
            "SQL sees the shard table"
        );
        let counted = http_get(&admin, "/api/sql?q=SELECT+count(*)+AS+n+FROM+members");
        assert_eq!(counted, serde_json::json!([{"n": 3}]));
    }

    drop((first, others));
}

/// The JSON body of `GET path` from the HTTP server at `address`.
fn http_get(address: &str, path: &str) -> serde_json::Value {
    use std::io::Read as _;
    use std::io::Write as _;

    let mut stream = std::net::TcpStream::connect(address).unwrap();
    write!(stream, "GET {path} HTTP/1.1\r\nHost: admin\r\n\r\n").unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");

    serde_json::from_str(body).unwrap()
}

/// `insecure_dev` with a seed other than the node itself is a cluster of several nodes,
/// and the node refuses to start (E6 AC-7).
#[test]
fn insecure_dev_refuses_a_cluster() {
    let vars = [
        ("RAFTOR_LISTEN", "127.0.0.1:0".to_owned()),
        ("RAFTOR_SEEDS", "localhost:1".to_owned()),
        ("RAFTOR_SECURITY", "insecure_dev".to_owned()),
    ];
    let data = std::env::temp_dir().join(format!("raftor-proc-{}-dev", std::process::id()));
    let _data = Scratch(data.clone());
    let output = Command::new(env!("CARGO_BIN_EXE_account-node"))
        .env("RAFTOR_DATA_DIR", &data)
        .envs(vars.iter().map(|(k, v)| (k, v)))
        .output()
        .unwrap();

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("insecure_dev"), "{stderr}");
}
