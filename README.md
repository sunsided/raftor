# Raftor

Orleans-style virtual actors for Rust, with Raft consensus for cluster membership and
shard ownership.

![](docs/raftor.webp)

Grains are addressed by identity, activated on first call and deactivated when idle;
callers never manage their lifecycle or location.

- [`GLOSSARY.md`](GLOSSARY.md): terms
- [`docs/adr/`](docs/adr/): design decisions
- [`docs/research/orleans-to-rust.md`](docs/research/orleans-to-rust.md): Orleans research and target design
- [`ROADMAP.md`](ROADMAP.md): status and next steps

## Prior art and licensing

Raftor learns freely from the ideas, papers and documentation of Orleans and other systems.
Code translated from Orleans (MIT, Copyright (c) .NET Foundation and Contributors) keeps
that notice: an `SPDX-FileCopyrightText` line in the file and the MIT text under
`LICENSES/`. See
[`docs/research/orleans-history-and-licensing.md`](docs/research/orleans-history-and-licensing.md).

## openraft

This project uses [openraft](https://github.com/databendlabs/openraft) preview version 0.10 as its consensus
implementation.

## License

Licensed under any of

- European Union Public Licence 1.2 ([`LICENSE-EUPL`](LICENSE-EUPL))
- MIT license ([`LICENSE-MIT`](LICENSE-MIT))
- Apache License 2.0 ([`LICENSE-APACHE`](LICENSE-APACHE))

at your option.
