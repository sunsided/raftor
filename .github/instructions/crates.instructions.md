---
applyTo: "**/Cargo.toml,Cargo.lock,deny.toml,clippy.toml,rustfmt.toml"
---

<!-- generated from docs/review/crates.md by scripts/review-index.py; edit the source instead -->

# Crates, manifests and dependencies

- Crates live in tiers (ADR 0011): `crates/platform`, `crates/domain`,
  `crates/features`, `crates/app`. A crate depends only on crates of the tiers that
  `crates/app/raftor/tests/tiers.rs` allows. That test fails on a violation. Do not weaken
  the test to make a dependency pass. Move the code to the right tier instead.
- Every member inherits `version`, `edition`, `rust-version`, `license` and `repository`
  from `[workspace.package]`, unless its license differs (the openraft ports). Every
  member has `[lints] workspace = true`. A crate does not add its own `[lints.*]` table.
- No crate is published yet. Every crate has `publish = false` until release automation
  exists (ROADMAP). Do not bump versions by hand.
- Shared dependencies are declared once in `[workspace.dependencies]` and used with
  `workspace = true`.
- New dependencies must pass `cargo deny check`: allowed license, no advisories, no git or
  unknown registry source. An advisory `ignore` entry needs a reason and the maintainer's
  agreement.
- Lockfile updates that fix an advisory name the advisory id in the commit body.
- Do not raise the thresholds in `clippy.toml` to silence a finding. Extract helpers
  instead.
- `rust-version` follows current stable while nothing builds on raftor. Raise it freely.
