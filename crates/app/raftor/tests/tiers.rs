//! The tier rules of ADR 0011, checked against both manifests and `use` paths:
//!
//! - platform crates depend on no domain, feature or app crate;
//! - the domain crate depends on no feature or app crate;
//! - feature crates depend on no other feature crate and no app crate.
//!
//! App crates may depend on anything. Crates outside `crates/<tier>/` are not checked.
//!
//! The same scan enforces ADR 0012: outside `raftor-rt`, no `src` file may name one of the
//! paths in `RUNTIME_BYPASSES` (tokio time, spawn and network APIs, clock reads, `rand`).
//! It is a text scan, not a parser: it sees paths as written, so an alias such as
//! `use tokio::time as clock;` is caught at the `use` but not where `clock` is used, and a
//! `rand` re-export under another name is not caught at all.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;

use serde_json::Value;

/// The four tiers, in dependency order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Tier {
    /// Generic infrastructure.
    Platform,
    /// Pure rules and the traits features collaborate through.
    Domain,
    /// Features, each on its own.
    Features,
    /// The facade and macros.
    App,
}

impl Tier {
    /// The tier of the crate in `crates/<tier>/<name>`, if it is in one.
    fn of(manifest: &Path) -> Option<Self> {
        let tier = manifest.parent()?.parent()?;
        if tier.parent()?.file_name()? != "crates" {
            return None;
        }

        match tier.file_name()?.to_str()? {
            "platform" => Some(Self::Platform),
            "domain" => Some(Self::Domain),
            "features" => Some(Self::Features),
            "app" => Some(Self::App),
            _ => None,
        }
    }

    /// Whether a crate of this tier may depend on one of `other`.
    fn may_use(self, other: Self) -> bool {
        match self {
            Self::App => true,
            Self::Features => other < Self::Features,
            Self::Domain => other <= Self::Domain,
            Self::Platform => other == Self::Platform,
        }
    }
}

/// A tiered workspace crate.
struct Crate {
    /// Its tier.
    tier: Tier,
    /// Its `src` directory.
    src: PathBuf,
    /// Names of its normal and build dependencies.
    dependencies: Vec<String>,
}

/// Every tiered crate in the workspace, by package name.
fn tiered_crates() -> BTreeMap<String, Crate> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .args(["metadata", "--format-version", "1", "--no-deps"])
        .output()
        .expect("cargo metadata runs");
    let metadata: Value = serde_json::from_slice(&output.stdout).expect("metadata is JSON");

    let mut crates = BTreeMap::new();
    let packages = metadata
        .get("packages")
        .and_then(Value::as_array)
        .expect("metadata lists packages");
    for package in packages {
        let manifest = PathBuf::from(package["manifest_path"].as_str().expect("manifest"));
        let Some(tier) = Tier::of(&manifest) else {
            continue;
        };
        let dependencies = package["dependencies"]
            .as_array()
            .expect("dependencies")
            .iter()
            .filter(|d| d["kind"].as_str() != Some("dev"))
            .map(|d| d["name"].as_str().expect("name").to_owned())
            .collect();
        let name = package["name"].as_str().expect("name").to_owned();
        assert!(
            name.starts_with("raftor"),
            "{name}: tiered packages are named raftor-<name>"
        );

        let src = manifest.parent().expect("crate dir").join("src");
        crates.insert(
            name,
            Crate {
                tier,
                src,
                dependencies,
            },
        );
    }

    crates
}

/// The crate that owns time, spawning, the network and randomness (ADR 0012).
const RUNTIME_CRATE: &str = "raftor-rt";

/// Paths that bypass the `Runtime` interface when they appear outside [`RUNTIME_CRATE`].
const RUNTIME_BYPASSES: [&str; 9] = [
    "tokio::time",
    "tokio::spawn",
    "tokio::task::spawn",
    "tokio::net",
    "Instant::now",
    "SystemTime::now",
    "rand::",
    "thread_rng",
    "timebridge_clock",
];

/// Every line under `dir`, with its file, cut at the first `//` outside a string literal.
///
/// A line scan, not a tokenizer, so some lines are misread:
///
/// - a path in a block comment, or in a string literal, counts as code, which can report a
///   false violation;
/// - a `"` in a char literal, or an odd number of `"` in a raw string, inverts the string
///   tracking for the rest of the line. A `//` comment after it then counts as code, which
///   can report a false violation; a `//` inside a later string, such as a URL, is taken
///   for a comment and hides the rest of the line, which can miss a bypass.
///
/// A false violation is fixed by rewording the comment or literal. A miss needs both shapes
/// on one line, which rustfmt-formatted code in this workspace does not contain today.
fn code_lines(dir: &Path) -> Vec<(PathBuf, String)> {
    let mut lines = Vec::new();
    for entry in std::fs::read_dir(dir).expect("readable src dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            lines.extend(code_lines(&path));
            continue;
        }
        if path.extension().is_none_or(|ext| ext != "rs") {
            continue;
        }

        let text = std::fs::read_to_string(&path).expect("readable source");
        // Comments may name anything; only code counts.
        let code = text.lines().map(|line| without_comment(line).to_owned());
        lines.extend(code.map(|line| (path.clone(), line)));
    }

    lines
}

/// `line` up to its first `//` that is not inside a string literal, such as a URL.
fn without_comment(line: &str) -> &str {
    let (mut in_string, mut escaped) = (false, false);
    for (at, c) in line.char_indices() {
        match c {
            _ if escaped => escaped = false,
            '\\' if in_string => escaped = true,
            '"' => in_string = !in_string,
            '/' if !in_string && line[at..].starts_with("//") => return &line[..at],
            _ => {}
        }
    }

    line
}

/// Every `raftor_<name>` identifier outside comments in the Rust files under `dir`, as
/// package names.
fn used_crates(dir: &Path) -> Vec<(PathBuf, String)> {
    let mut used = Vec::new();
    for (path, line) in code_lines(dir) {
        for (start, _) in line.match_indices("raftor_") {
            let ident: String = line[start..]
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            used.push((path.clone(), ident.replace('_', "-")));
        }
    }

    used
}

/// No tiered crate depends, in its manifest or its `use` paths, on a tier it may not use.
#[test]
fn tier_rules_hold() {
    let crates = tiered_crates();
    assert!(
        crates.len() >= 6,
        "expected the tiered crates, found {}",
        crates.len()
    );

    let mut violations = Vec::new();
    for (name, krate) in &crates {
        let manifest = krate
            .dependencies
            .iter()
            .map(|d| (PathBuf::from("Cargo.toml"), d.clone()));
        for (file, dependency) in manifest.chain(used_crates(&krate.src)) {
            let Some(other) = crates.get(&dependency) else {
                continue;
            };
            let itself = dependency == *name;
            if !itself && !krate.tier.may_use(other.tier) {
                violations.push(format!(
                    "{name} ({:?}) uses {dependency} ({:?}) in {}",
                    krate.tier,
                    other.tier,
                    file.display()
                ));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "tier rules broken:\n{}",
        violations.join("\n")
    );
}

/// No tiered crate but [`RUNTIME_CRATE`] calls tokio time, spawn or network APIs, reads
/// the clock or draws random numbers directly in its `src` (ADR 0012). Tests may.
#[test]
fn only_the_runtime_crate_touches_the_runtime() {
    let mut violations = Vec::new();
    for (name, krate) in tiered_crates() {
        if name == RUNTIME_CRATE {
            continue;
        }

        for (file, line) in code_lines(&krate.src) {
            for bypass in RUNTIME_BYPASSES.iter().filter(|b| line.contains(**b)) {
                violations.push(format!("{name} uses {bypass} in {}", file.display()));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "direct runtime use outside {RUNTIME_CRATE}:\n{}",
        violations.join("\n")
    );
}

/// Whether `line` names the socket module. A text match with the limit of the module doc:
/// it sees the `net` path only where it is written, so a module alias (`use raftor_rt::net
/// as sockets;`) is caught at its `use` line only, and a grouped import
/// (`use raftor_rt::{net, Runtime};`) or an item alias is not caught.
fn opens_sockets(line: &str) -> bool {
    line.contains("raftor_rt::net")
}

/// The socket check flags the paths it guards and passes others.
#[test]
fn the_socket_check_flags_socket_paths() {
    assert!(opens_sockets("use raftor_rt::net::TcpStream;"));
    assert!(opens_sockets(
        "let s = raftor_rt::net::TcpStream::connect(a).await?;"
    ));
    assert!(!opens_sockets("use raftor_rt::Runtime;"));
}

/// Sockets from `raftor_rt::net` are for app crates, which wire the network together;
/// features and lower tiers take streams and dialers instead (ADR 0012).
#[test]
fn only_app_crates_open_sockets() {
    let mut violations = Vec::new();
    for (name, krate) in tiered_crates() {
        if name == RUNTIME_CRATE || krate.tier == Tier::App {
            continue;
        }

        for (file, line) in code_lines(&krate.src) {
            if opens_sockets(&line) {
                violations.push(format!("{name} opens sockets in {}", file.display()));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "sockets outside the app tier:\n{}",
        violations.join("\n")
    );
}

/// Comments are cut, but a `//` inside a string literal is code.
#[test]
fn comments_are_cut_outside_strings() {
    assert_eq!(without_comment("let a = 1; // tokio::spawn"), "let a = 1; ");
    assert_eq!(
        without_comment(r#"f("http://x"); tokio::spawn(g)"#),
        r#"f("http://x"); tokio::spawn(g)"#
    );
    assert_eq!(without_comment(r#"f("a\"//"); // c"#), r#"f("a\"//"); "#);
    assert_eq!(without_comment("/// doc"), "");
    // Documented limits: a raw string is tracked like a plain one, and a char literal `'"'`
    // starts a string, so the comment after it is kept.
    assert_eq!(
        without_comment(r##"r#"http://x"#; // c"##),
        r##"r#"http://x"#; "##
    );
    assert_eq!(
        without_comment(r#"let q = '"'; // c"#),
        r#"let q = '"'; // c"#
    );
}

/// The rule table itself.
#[test]
fn tier_table() {
    use Tier::*;

    assert!(App.may_use(Features) && App.may_use(App));
    assert!(Features.may_use(Domain) && Features.may_use(Platform));
    assert!(!Features.may_use(Features) && !Features.may_use(App));
    assert!(Domain.may_use(Platform) && !Domain.may_use(Features));
    assert!(Platform.may_use(Platform) && !Platform.may_use(Domain));
}
