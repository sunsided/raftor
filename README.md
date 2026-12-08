# Raftor

![Raftor: Orleans-style virtual actors for Rust, with Raft-backed cluster membership and shard ownership. Dinosaur grains at laptops in glowing pods exchange messages on a shared platform.](https://raw.githubusercontent.com/sunsided/raftor/main/docs/hero.webp)

[![CI](https://github.com/sunsided/raftor/actions/workflows/ci.yml/badge.svg)](https://github.com/sunsided/raftor/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/sunsided/raftor/graph/badge.svg)](https://codecov.io/gh/sunsided/raftor)
[![License](https://img.shields.io/badge/license-EUPL--1.2%20OR%20MIT%20OR%20Apache--2.0-blue)](https://github.com/sunsided/raftor#license)
[![unsafe forbidden](https://img.shields.io/badge/unsafe-forbidden-success.svg)](https://github.com/rust-secure-code/safety-dance/)

Orleans-style virtual actors for Rust, with Raft consensus for cluster membership and
shard ownership.

Grains are addressed by identity, activated on first call and deactivated when idle;
callers never manage their lifecycle or location.

- [`GLOSSARY.md`](https://github.com/sunsided/raftor/blob/main/GLOSSARY.md): terms
- [`docs/adr/`](https://github.com/sunsided/raftor/tree/main/docs/adr): design decisions
- [`docs/research/orleans-to-rust.md`](https://github.com/sunsided/raftor/blob/main/docs/research/orleans-to-rust.md): Orleans research and target design
- [`ROADMAP.md`](https://github.com/sunsided/raftor/blob/main/ROADMAP.md): status and next steps

## Prior art and licensing

Raftor learns freely from the ideas, papers and documentation of Orleans and other systems.
Code translated from Orleans (MIT, Copyright (c) .NET Foundation and Contributors) keeps
that notice: an `SPDX-FileCopyrightText` line in the file and the MIT text under
`LICENSES/`. See
[`docs/research/orleans-history-and-licensing.md`](https://github.com/sunsided/raftor/blob/main/docs/research/orleans-history-and-licensing.md).

## openraft

This project uses [openraft](https://github.com/databendlabs/openraft) 0.10.2 as its consensus
implementation.

## License

Licensed under any of

- European Union Public Licence 1.2 ([`LICENSE-EUPL`](https://github.com/sunsided/raftor/blob/main/LICENSE-EUPL))
- MIT license ([`LICENSE-MIT`](https://github.com/sunsided/raftor/blob/main/LICENSE-MIT))
- Apache License 2.0 ([`LICENSE-APACHE`](https://github.com/sunsided/raftor/blob/main/LICENSE-APACHE))

at your option (`EUPL-1.2 OR MIT OR Apache-2.0`). Code ported from openraft
(`raftor-raft-store`, `tests/sim`) stays under `MIT OR Apache-2.0`.

The examples ([`examples/`](https://github.com/sunsided/raftor/tree/main/examples)) are public domain
([CC0-1.0](https://github.com/sunsided/raftor/blob/main/LICENSES/CC0-1.0.txt)), so you can
copy them into anything. [`REUSE.toml`](https://github.com/sunsided/raftor/blob/main/REUSE.toml)
records the license of every file.

Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in this work by you shall be licensed as above, without any additional terms or
conditions.
