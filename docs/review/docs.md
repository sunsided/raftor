---
title: Documentation and design records
applyTo: "**/*.md,docs/**"
summary: Absolute README URLs, valid and current mermaid, ADR amendments for design changes, ROADMAP status, STE prose.
---

# Documentation and design records

- README files use absolute URLs for every link to a repo file and every image
  (`https://github.com/sunsided/raftor/...`). Only in-page anchors can be relative.
  `task lint:readme` checks this.
- Mermaid diagrams (```` ```mermaid ````) must render. `task lint:mermaid` checks this. The
  diagrams must also match the code. Flag diagrams that the change makes stale. Keep each
  diagram to less than about 15 nodes.
- A change that departs from an accepted ADR in `docs/adr/` adds a dated amendment to that
  ADR in the same PR. It does not edit the accepted text. A new design decision gets a new
  ADR.
- A change that completes or defers a ROADMAP item updates `ROADMAP.md` in the same PR. Its
  "Known gaps" list names what was deliberately left out.
- New domain terms go into `GLOSSARY.md`. Code and docs use the glossary term, not a
  synonym.
- Tag each code block with its language. Rust blocks in included Markdown run as
  doctests, so they must compile.
- doctoc generates the tables of contents between `<!-- START doctoc -->` markers. Do not
  edit them by hand.
- `REUSE.toml` gives every file a license. Code ported from another project keeps its
  `SPDX-FileCopyrightText` and `SPDX-License-Identifier` header.
- Write the prose in ASD-STE100 Simplified Technical English (STE). Do not change quoted
  text, code and identifiers. Research notes under `docs/research/` can keep source quotes.
