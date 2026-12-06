//! The tier rules of ADR 0011, checked against both manifests and `use` paths:
//!
//! - platform crates depend on no domain, feature or app crate;
//! - the domain crate depends on no feature or app crate;
//! - feature crates depend on no other feature crate and no app crate.
//!
//! App crates may depend on anything. Crates outside `crates/<tier>/` are not checked.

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

/// Every `raftor_<name>` identifier outside comments in the Rust files under `dir`, as
/// package names.
fn used_crates(dir: &Path) -> Vec<(PathBuf, String)> {
    let mut used = Vec::new();
    for entry in std::fs::read_dir(dir).expect("readable src dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            used.extend(used_crates(&path));
            continue;
        }
        if path.extension().is_none_or(|ext| ext != "rs") {
            continue;
        }

        let text = std::fs::read_to_string(&path).expect("readable source");
        // Comments may name any crate; only code counts.
        let code = text
            .lines()
            .map(|line| line.split("//").next().unwrap_or_default());
        for line in code {
            for (start, _) in line.match_indices("raftor_") {
                let ident: String = line[start..]
                    .chars()
                    .take_while(|c| c.is_alphanumeric() || *c == '_')
                    .collect();
                used.push((path.clone(), ident.replace('_', "-")));
            }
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
