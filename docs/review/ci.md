---
title: CI, Taskfile and hooks
applyTo: ".github/**,Taskfile.dist.yaml,**/Taskfile.dist.yaml,.pre-commit-config.yaml,.cargo/config.toml,scripts/**"
summary: Keep task ci, ci.yml and the hooks in sync. Pin each action and use least privilege. Keep tokio_unstable.
---

# CI, Taskfile and hooks stay in sync

- The `ci` task in `Taskfile.dist.yaml` mirrors the jobs in `.github/workflows/ci.yml`:
  `branch`, `fmt`, `clippy`, `style`, `doc`, `test` (with the shuttle step), `deny` and
  `fuzz`. If a change adds, removes or renames a job, or changes its flags, make the same
  change to `task ci` and to the task that it calls. Apply this rule in the other direction
  too.
- These jobs are CI-only and have no mirror in `task ci`: `coverage` (Codecov upload),
  `actions-lint.yml` (`task lint:actions` runs the same tools) and `security.yml` (code
  scanning: CodeQL, clippy and zizmor as SARIF; SBOM submission on pushes to `main`). Its
  jobs report to the Security tab and are never required status checks.
- `.cargo/config.toml` sets `--cfg tokio_unstable`. turmoil needs it to seed tokio's
  scheduler. A `RUSTFLAGS` value replaces that file's flags, so every job or task that sets
  `RUSTFLAGS` repeats `--cfg tokio_unstable`. Do not add a global `RUSTFLAGS` to `ci.yml`.
- The shuttle test builds with `--cfg shuttle` in its own target directory
  (`target/shuttle`), so the cfg does not invalidate the normal build cache.
- Local hooks in `.pre-commit-config.yaml` call Taskfile tasks. The hooks must not contain
  copies of the commands.
- Pin each `uses:` to a full 40-character commit SHA, with a `# vX.Y.Z` comment. Reject tag
  refs and branch refs. `dtolnay/rust-toolchain` uses `@<sha> # master` with an explicit
  `toolchain:` input.
- The workflow sets `permissions: {}` at the top. Each job sets the least privilege that it
  needs. Each `actions/checkout` sets `persist-credentials: false`.
- Do not use `pull_request_target`. Do not put `${{ github.event.* }}` or other untrusted
  expressions directly in `run:`. Pass them through `env:`.
- `scripts/check-branch.sh` is the single definition of the allowed branch names (GitHub
  Flow). The Taskfile, the hook and the CI `branch` job use it.
- If a new job must pass before a merge, also add it to the branch ruleset. Say this in the
  PR.
