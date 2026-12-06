# Review changes

The review rules are in [`docs/review/README.md`](https://github.com/sunsided/raftor/blob/main/docs/review/README.md).
That index lists each topic and the files that it applies to. Read the topics that match the
files in the change. Skip the other topics.

Before you start the review, check that CI is green. CI already enforces the code format,
pedantic and High-assurance clippy, docs, tests, shuttle schedules, cargo-deny, typos, mermaid and the workflow lints. Do
not repeat these checks in the review. The review looks at the items that tools cannot
check: design, names, documentation quality, test coverage of edge cases, and the topic
rules.
