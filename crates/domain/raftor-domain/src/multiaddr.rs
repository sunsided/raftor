//! Text forms of nodes, shards and grains as [multiaddrs](https://github.com/multiformats/multiaddr)
//! (issue #87).
//!
//! One self-describing, path-like scheme names all three, so that the address of a thing
//! and the route to it compose by concatenation:
//!
//! | Thing | Form | Example |
//! |---|---|---|
//! | node, TCP | `/<ip4\|ip6\|dns>/<host>/tcp/<port>` | `/dns/node-1/tcp/9000` |
//! | node, QUIC | `/<ip4\|ip6\|dns>/<host>/udp/<port>/quic-v1` | `/ip4/10.0.0.1/udp/9000/quic-v1` |
//! | node, Unix socket | `/unix/<escaped path>` | `/unix/%2Frun%2Fraftor.sock` |
//! | node with a TLS name, TCP | `…/tcp/<port>/tls/sni/<name>` | `/ip4/10.0.0.1/tcp/9000/tls/sni/node-1` |
//! | node with a TLS name, QUIC | `…/udp/<port>/quic-v1/sni/<name>` | `/ip4/10.0.0.1/udp/9000/quic-v1/sni/node-1` |
//! | shard | `/raftor-shard/<first hash>` | `/raftor-shard/0x8000000000000000` |
//! | grain | `/raftor-grain/<type id>/<escaped key>` | `/raftor-grain/1/%22alice%22` |
//!
//! A shard on its owner is `node` followed by `shard`, for example
//! `/dns/node-1/tcp/9000/raftor-shard/0x8000000000000000`.
//!
//! Only the text form exists: Raftor's own protocols (`raftor-shard`, `raftor-grain`) are
//! not registered in the multicodec table, and no binary multiaddr goes on the wire. The
//! nodes' own address strings (`host:port`, `unix:<path>`, `quic:host:port`) stay what the
//! transport and the Raft membership use; [`parse_node`] turns a multiaddr into one, so
//! configuration may give either.

use std::fmt;
use std::net::IpAddr;

use crate::GrainId;

/// The prefix of a node's Unix-socket address.
const UNIX: &str = "unix:";

/// The prefix of a node's QUIC address.
const QUIC: &str = "quic:";

/// Why a text is not a node's multiaddr, or a node's address has no multiaddr.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError {
    /// The text that was refused.
    pub text: String,
    /// What is wrong with it.
    pub reason: &'static str,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} {}", self.text, self.reason)
    }
}

impl std::error::Error for ParseError {}

/// The multiaddr of the node at `address`: `host:port`, `[v6]:port`, `unix:<path>` or
/// `quic:host:port`, each of the last three optionally with a TLS name, `name@host:port`
/// (ADR 0009), which becomes `/tls/sni/<name>` (QUIC: `/sni/<name>`).
///
/// # Errors
///
/// [`ParseError`] when `address` has no port, or a port that is not a number.
pub fn node(address: &str) -> Result<String, ParseError> {
    if let Some(path) = address.strip_prefix(UNIX) {
        return Ok(format!("/unix/{}", escape(path)));
    }

    let error = |reason| ParseError {
        text: address.to_owned(),
        reason,
    };
    let (socket, transport) = match address.strip_prefix(QUIC) {
        Some(socket) => (socket, "udp"),
        None => (address, "tcp"),
    };
    let (name, socket) = match socket.split_once('@') {
        Some((name, socket)) if !name.is_empty() => (Some(name), socket),
        Some(_) => return Err(error("has an empty TLS name")),
        None => (None, socket),
    };
    let (host, port) = socket.rsplit_once(':').ok_or(error("has no port"))?;
    let port: u16 = port.parse().map_err(|_| error("has an invalid port"))?;
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    let family = match host.parse() {
        Ok(IpAddr::V4(_)) => "ip4",
        Ok(IpAddr::V6(_)) => "ip6",
        Err(_) => "dns",
    };
    let quic = if transport == "udp" { "/quic-v1" } else { "" };
    let sni = match (name, transport) {
        (Some(name), "udp") => format!("/sni/{name}"),
        (Some(name), _) => format!("/tls/sni/{name}"),
        (None, _) => String::new(),
    };

    Ok(format!("/{family}/{host}/{transport}/{port}{quic}{sni}"))
}

/// The node address that `multiaddr`, a node's multiaddr as [`node`] writes it, names:
/// `host:port`, `[v6]:port`, `unix:<path>` or `quic:host:port`, with a TLS name
/// (`name@host:port`) when it ends in `/tls/sni/<name>`, or `/sni/<name>` after
/// `quic-v1`. Accepts `dns4` and `dns6` as `dns`. A bare `/tls` is refused: TLS is chosen
/// for the whole cluster, not per address.
///
/// # Errors
///
/// [`ParseError`] for any other form, an IP address that does not parse, a port that is
/// not a number, or an escape in a Unix path that is not `%` and two hex digits.
pub fn parse_node(multiaddr: &str) -> Result<String, ParseError> {
    let error = |reason| ParseError {
        text: multiaddr.to_owned(),
        reason,
    };
    let mut parts = multiaddr
        .strip_prefix('/')
        .ok_or(error("does not start with /"))?
        .split('/');
    let address = match (parts.next(), parts.next()) {
        (Some("unix"), Some(path)) => {
            let path = unescape(path).ok_or(error("has an invalid escape"))?;
            format!("{UNIX}{path}")
        }
        (Some(family), Some(host)) => {
            let host = host_of(family, host).ok_or(error("has an invalid host"))?;
            let (transport, port) = (parts.next(), parts.next());
            let port: u16 = port
                .ok_or(error("has no port"))?
                .parse()
                .map_err(|_| error("has an invalid port"))?;
            let (quic, sni) = match (transport, parts.next()) {
                (Some("tcp"), None) => (false, None),
                (Some("tcp"), Some("tls")) => (false, Some(parts.next().unwrap_or_default())),
                (Some("udp"), Some("quic-v1")) => (true, parts.next()),
                _ => return Err(error("names no tcp or udp/…/quic-v1 transport")),
            };
            let name = match sni {
                None => String::new(),
                Some("sni") => match parts.next() {
                    Some(name) if !name.is_empty() => format!("{name}@"),
                    _ => return Err(error("has no TLS name after sni")),
                },
                Some(_) => return Err(error("has a tls without sni/<name>")),
            };
            let quic = if quic { QUIC } else { "" };
            format!("{quic}{name}{host}:{port}")
        }
        _ => return Err(error("names no node")),
    };

    if parts.next().is_some() {
        return Err(error("has parts after the node's address"));
    }

    Ok(address)
}

/// The host of a node address for the multiaddr protocol `family` and its value `host`:
/// IPv6 in brackets; `None` for an unknown family or an IP address that does not parse.
fn host_of(family: &str, host: &str) -> Option<String> {
    match family {
        "ip4" => host
            .parse::<std::net::Ipv4Addr>()
            .ok()
            .map(|_| host.to_owned()),
        "ip6" => host
            .parse::<std::net::Ipv6Addr>()
            .ok()
            .map(|_| format!("[{host}]")),
        "dns" | "dns4" | "dns6" if !host.is_empty() => Some(host.to_owned()),
        _ => None,
    }
}

/// The multiaddr of the shard whose range starts at the hash `first`.
#[must_use]
pub fn shard(first: u64) -> String {
    format!("/raftor-shard/{first:#018x}")
}

/// The multiaddr of the grain `id`: its type id, then its key as [`GrainKey`]'s `Display`
/// writes it, escaped, so `1/42` and `1/"42"` stay apart.
///
/// [`GrainKey`]: crate::GrainKey
#[must_use]
pub fn grain(id: &GrainId) -> String {
    format!(
        "/raftor-grain/{}/{}",
        id.type_id.0,
        escape(&id.key.to_string())
    )
}

/// `text` with `%`, `/`, `"`, and every byte that is not printable ASCII as `%` and two
/// upper-case hex digits, so that it is one path segment and reads the same in a shell.
fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_graphic() && !matches!(byte, b'%' | b'/' | b'"') {
            escaped.push(char::from(byte));
        } else {
            escaped.extend(['%', hex_digit(byte / 16), hex_digit(byte % 16)]);
        }
    }

    escaped
}

/// The upper-case hex digit of `nibble`, below 16.
fn hex_digit(nibble: u8) -> char {
    char::from_digit(u32::from(nibble), 16).map_or('0', |digit| digit.to_ascii_uppercase())
}

/// `text` with each `%` and two hex digits replaced by the byte they name; `None` for an
/// incomplete escape or bytes that are not UTF-8.
fn unescape(text: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&byte, after)) = rest.split_first() {
        if byte == b'%' {
            let hex = std::str::from_utf8(after.get(..2)?).ok()?;
            bytes.push(u8::from_str_radix(hex, 16).ok()?);
            rest = after.get(2..)?;
        } else {
            bytes.push(byte);
            rest = after;
        }
    }

    String::from_utf8(bytes).ok()
}

#[cfg(test)]
mod tests {
    //! Round trips between node addresses and multiaddrs, and the shard and grain forms.

    use super::*;
    use crate::GrainKey;
    use crate::GrainTypeId;

    /// Every kind of node address survives a round trip through its multiaddr.
    #[test]
    fn node_addresses_round_trip() {
        for (address, multiaddr) in [
            ("node-1:9000", "/dns/node-1/tcp/9000"),
            ("10.0.0.1:9000", "/ip4/10.0.0.1/tcp/9000"),
            ("[::1]:9000", "/ip6/::1/tcp/9000"),
            ("quic:node-1:9000", "/dns/node-1/udp/9000/quic-v1"),
            ("unix:/run/raftor.sock", "/unix/%2Frun%2Fraftor.sock"),
            ("unix:/tmp/a b%", "/unix/%2Ftmp%2Fa%20b%25"),
            (
                "node-1@10.0.0.1:9000",
                "/ip4/10.0.0.1/tcp/9000/tls/sni/node-1",
            ),
            (
                "quic:node-1@10.0.0.1:9000",
                "/ip4/10.0.0.1/udp/9000/quic-v1/sni/node-1",
            ),
        ] {
            assert_eq!(node(address).unwrap(), multiaddr, "{address}");
            assert_eq!(parse_node(multiaddr).unwrap(), address, "{multiaddr}");
        }
    }

    /// `dns4` and `dns6` read as names.
    #[test]
    fn dns_variants_are_names() {
        assert_eq!(parse_node("/dns4/node-1/tcp/1").unwrap(), "node-1:1");
        assert_eq!(parse_node("/dns6/node-1/tcp/1").unwrap(), "node-1:1");
    }

    /// Forms that name no node are refused.
    #[test]
    fn refuses_what_names_no_node() {
        for text in [
            "node-1:9000",
            "/dns/node-1",
            "/dns/node-1/tcp",
            "/dns/node-1/tcp/http",
            "/dns/node-1/udp/9000",
            "/dns/node-1/sctp/9000",
            "/ip4/node-1/tcp/9000",
            "/ip6/10.0.0.1/tcp/9000",
            "/dns//tcp/9000",
            "/dns/node-1/tcp/9000/raftor-shard/0x0",
            "/dns/node-1/tcp/9000/tls",
            "/dns/node-1/tcp/9000/quic-v1",
            "/dns/node-1/udp/9000/quic-v1/tls",
            "/dns/node-1/tcp/9000/tls/sni",
            "/dns/node-1/tcp/9000/tls/sni/",
            "/dns/node-1/tcp/9000/tls/sni/a/b",
            "/dns/node-1/tcp/9000/sni/a",
            "/dns/node-1/udp/9000/quic-v1/sni",
            "/unix/%2",
            "/unix/%zz",
            "/raftor-grain/1/42",
        ] {
            assert!(parse_node(text).is_err(), "{text} was accepted");
        }
    }

    /// A node address without a port has no multiaddr.
    #[test]
    fn a_node_needs_a_port() {
        assert!(node("node-1").is_err());
        assert!(node("node-1:http").is_err());
        assert!(node("@node-1:1").is_err(), "an empty TLS name");
    }

    /// Shards print with the hex form the logs use.
    #[test]
    fn shards_print_their_first_hash() {
        assert_eq!(shard(0), "/raftor-shard/0x0000000000000000");
        assert_eq!(shard(u64::MAX), "/raftor-shard/0xffffffffffffffff");
    }

    /// Integer and string keys stay apart, and a key's `/` cannot end its segment.
    #[test]
    fn grain_keys_stay_one_segment() {
        let ty = GrainTypeId(1);
        assert_eq!(grain(&GrainId::new(ty, 42_u64)), "/raftor-grain/1/42");
        assert_eq!(
            grain(&GrainId::new(ty, GrainKey::from("42"))),
            "/raftor-grain/1/%2242%22"
        );
        assert_eq!(
            grain(&GrainId::new(ty, GrainKey::from("a/b"))),
            "/raftor-grain/1/%22a%2Fb%22"
        );
    }
}
