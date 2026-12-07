//! The `account-node` binary on three processes over mutual TLS (E6 AC-1, AC-7; E5 AC-8).
//!
//! Node 1 founds the cluster and owns every Shard; nodes 2 and 3 join through it. Both
//! deposit into the same account, and node 3 sees node 2's deposit: the activation runs in
//! node 1's process. On SIGTERM a node leaves and exits cleanly. A node configured with
//! `insecure_dev` in a cluster of several nodes refuses to start. A `cfg(test)` module, so
//! helpers may unwrap.

use std::io::BufRead as _;
use std::io::BufReader;
use std::net::TcpListener;
use std::process::Child;
use std::process::Command;
use std::process::ExitStatus;
use std::process::Stdio;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use crate::tcp::NAME;
use crate::tcp::Scratch;
use crate::tcp::tls;

/// How long a node may take to print what a step waits for.
const PATIENCE: Duration = Duration::from_secs(60);

/// One `account-node` process; killed on drop.
struct Process {
    /// The child.
    child: Child,
    /// Its stdout, line by line.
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
            .stderr(Stdio::inherit());
        let mut child = command.spawn().unwrap();

        let stdout = child.stdout.take().unwrap();
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    return;
                }
            }
        });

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

impl Drop for Process {
    fn drop(&mut self) {
        let _killed = self.child.kill();
        let _reaped = self.child.wait();
    }
}

/// A port free on the loopback interface, for a node to bind. Taken below Linux's
/// ephemeral range (32768 and up), where the `:0` binds of other tests never land, so none
/// can take it between this check and the node's bind.
fn free_port() -> u16 {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let base = usize::try_from(std::process::id()).unwrap();
    (0..1_000)
        .map(|_| {
            let n = NEXT.fetch_add(7_919, Ordering::Relaxed);
            let offset = base.wrapping_mul(7_919).wrapping_add(n) % 12_000;
            u16::try_from(offset.saturating_add(20_000)).unwrap()
        })
        .find(|&port| TcpListener::bind(("127.0.0.1", port)).is_ok())
        .unwrap()
}

/// The variables of a node at `port` with the TLS files in `pem`, joining through `seed`.
fn node(port: u16, pem: &Scratch, seed: &str) -> Vec<(&'static str, String)> {
    let file = |name: &str| pem.0.join(name).display().to_string();
    vec![
        ("RAFTOR_LISTEN", format!("127.0.0.1:{port}")),
        ("RAFTOR_ADVERTISE", format!("{NAME}:{port}")),
        ("RAFTOR_SEEDS", seed.to_owned()),
        ("RAFTOR_TLS_CA", file("ca.pem")),
        ("RAFTOR_TLS_CERT", file("node.pem")),
        ("RAFTOR_TLS_KEY", file("node.key")),
    ]
}

/// Three processes form a cluster over mutual TLS, a call crosses them, and a node that
/// gets SIGTERM leaves and exits cleanly.
#[test]
fn accounts_run_on_three_processes() {
    let (pem, _security) = tls();
    let ports = [free_port(), free_port(), free_port()];
    let seed = format!("{NAME}:{}", ports[0]);

    let mut founder = node(ports[0], &pem, &seed);
    founder.push(("RAFTOR_BOOTSTRAP_VOTERS", "3".to_owned()));
    let first = Process::start(&founder);
    first.expect("joined");

    let mut vars = node(ports[1], &pem, &seed);
    vars.push(("RAFTOR_DEPOSIT", "alice:3".to_owned()));
    let second = Process::start(&vars);
    assert_eq!(second.expect("deposit"), "deposit alice 3 -> Ok(3)");

    let mut vars = node(ports[2], &pem, &seed);
    vars.push(("RAFTOR_DEPOSIT", "alice:5".to_owned()));
    let mut third = Process::start(&vars);
    assert_eq!(
        third.expect("deposit"),
        "deposit alice 5 -> Ok(8)",
        "the deposits met in one activation, on node 1"
    );

    third.terminate();
    assert_eq!(third.expect("left"), "left true");
    assert!(third.exit().success());
    drop((first, second));
}

/// `insecure_dev` with a seed other than the node itself is a cluster of several nodes,
/// and the node refuses to start (E6 AC-7).
#[test]
fn insecure_dev_refuses_a_cluster() {
    let port = free_port();
    let vars = [
        ("RAFTOR_LISTEN", format!("127.0.0.1:{port}")),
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
