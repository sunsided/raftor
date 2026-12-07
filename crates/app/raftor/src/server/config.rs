//! [`ServerConfig`]: what an operator sets for one node, read from the environment.

use std::fmt;
use std::path::PathBuf;

use raftor_domain::control::Settings;
use raftor_domain::multiaddr;
use raftor_transport::security;
use raftor_transport::security::Mode;
use raftor_transport::security::TlsFiles;

/// What one node of a cluster runs with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerConfig {
    /// Holds the node id and the Raft log; kept across restarts.
    pub data_dir: PathBuf,
    /// Where the node listens (`host:port`; `unix:<path>` for a Unix domain socket on
    /// Unix; `quic:host:port` for QUIC with the `quic` feature, under TLS only), for grain
    /// and cluster traffic alike.
    pub listen: String,
    /// Where the other nodes reach it (`host:port`, `unix:<path>` or `quic:host:port`). The host part is the
    /// name its TLS certificate must carry (`localhost` for a Unix socket), and the address
    /// lands in the Raft membership.
    pub advertise: String,
    /// Where the node listens for cluster traffic, when apart from grain calls (ADR 0009);
    /// `None` serves both on [`ServerConfig::listen`].
    pub cluster_listen: Option<String>,
    /// Where the other nodes reach its cluster port, when it has one; defaults to
    /// `cluster_listen`. This address goes into the Raft membership, and the seeds name
    /// it.
    pub cluster_advertise: Option<String>,
    /// Members to ask for the Cluster Id and to join through (`host:port`, by the address
    /// in their membership entry). May include this node's own address.
    pub seeds: Vec<String>,
    /// A DNS name and port whose addresses are the seeds, as a Kubernetes headless service
    /// lists its pods; in place of [`ServerConfig::seeds`]. Each peer's certificate must
    /// name this host (ADR 0009).
    pub discovery_dns: Option<(String, u16)>,
    /// The settings to found a cluster with, on the one bootstrap node; `None` elsewhere.
    pub bootstrap: Option<Settings>,
    /// Whether to join as an ephemeral member, as a short-lived application node: it never
    /// votes and owns no shard, so its joins and leaves move no shard (issue #169). Not
    /// with [`ServerConfig::bootstrap`].
    pub ephemeral: bool,
    /// How connections are protected.
    pub security: security::Settings,
    /// Where the admin endpoint listens (`host:port`, plaintext, no authentication: bind it
    /// to loopback or a pod-local address); `None` serves none (issue #126).
    pub admin_listen: Option<String>,
    /// Where the gateway listens for clients that are not members (`host:port`, issue
    /// #125); `None` serves none. Under `tls` it needs the client CA,
    /// [`security::Settings::client_ca`]; under `mesh` it is refused.
    pub gateway_listen: Option<String>,
}

/// Why the environment holds no valid [`ServerConfig`].
#[derive(Debug, PartialEq, Eq)]
pub enum ConfigError {
    /// A required variable is not set.
    Missing(&'static str),
    /// A variable does not parse.
    Invalid {
        /// The variable.
        name: &'static str,
        /// Why its value is refused.
        reason: String,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing(name) => write!(f, "{name} is not set"),
            Self::Invalid { name, reason } => write!(f, "{name} is invalid: {reason}"),
        }
    }
}

impl std::error::Error for ConfigError {}

impl ServerConfig {
    /// The configuration in the variables that `var` looks up:
    ///
    /// | Variable | Meaning | Default |
    /// |---|---|---|
    /// | `RAFTOR_DATA_DIR` | [`ServerConfig::data_dir`] | required |
    /// | `RAFTOR_LISTEN` | [`ServerConfig::listen`] | required |
    /// | `RAFTOR_ADVERTISE` | [`ServerConfig::advertise`] | `RAFTOR_LISTEN` |
    /// | `RAFTOR_CLUSTER_LISTEN` | [`ServerConfig::cluster_listen`] | one port |
    /// | `RAFTOR_CLUSTER_ADVERTISE` | [`ServerConfig::cluster_advertise`] | `RAFTOR_CLUSTER_LISTEN` |
    /// | `RAFTOR_SEEDS` | [`ServerConfig::seeds`], comma-separated | none |
    /// | `RAFTOR_DISCOVERY_DNS` | [`ServerConfig::discovery_dns`], `name:port` | none |
    /// | `RAFTOR_BOOTSTRAP_VOTERS` | found a cluster with this many voters | do not found |
    /// | `RAFTOR_EPHEMERAL` | [`ServerConfig::ephemeral`], `true` or `false` | `false` |
    /// | `RAFTOR_SECURITY` | `tls`, `mesh` or `insecure_dev` | `tls` |
    /// | `RAFTOR_TLS_CA`, `RAFTOR_TLS_CERT`, `RAFTOR_TLS_KEY` | PEM files for `tls` | none |
    /// | `RAFTOR_ADMIN_LISTEN` | [`ServerConfig::admin_listen`] | no admin endpoint |
    /// | `RAFTOR_GATEWAY_LISTEN` | [`ServerConfig::gateway_listen`] | no gateway |
    /// | `RAFTOR_TLS_CLIENT_CA` | the CA of clients' certificates, for the gateway | none |
    ///
    /// Every node address may also be a multiaddr, such as `/dns/node-1/tcp/9000`
    /// ([`raftor_domain::multiaddr`]).
    ///
    /// # Errors
    ///
    /// [`ConfigError::Missing`] for a required variable, one TLS file without the others,
    /// or a cluster address to advertise without a cluster port to listen on.
    /// [`ConfigError::Invalid`] for a multiaddr that names no node, a voter count or mode
    /// that does not parse, a DNS discovery name without a port, DNS discovery beside
    /// static seeds, an ephemeral node that would found the cluster, or an advertised
    /// address, given or defaulted, with an unspecified IP such as `0.0.0.0`.
    pub fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let required = |name: &'static str| var(name).ok_or(ConfigError::Missing(name));
        let address = |name: &'static str| var(name).map(|a| node_address(name, &a)).transpose();
        let listen = address("RAFTOR_LISTEN")?.ok_or(ConfigError::Missing("RAFTOR_LISTEN"))?;
        let seeds = var("RAFTOR_SEEDS").map_or_else(
            || Ok(Vec::new()),
            |seeds| {
                let seeds = seeds.split(',').map(str::trim).filter(|s| !s.is_empty());
                seeds.map(|s| node_address("RAFTOR_SEEDS", s)).collect()
            },
        )?;

        let cluster_listen = address("RAFTOR_CLUSTER_LISTEN")?;
        if cluster_listen.is_none() && var("RAFTOR_CLUSTER_ADVERTISE").is_some() {
            // The membership would name a port that nothing serves.
            return Err(ConfigError::Missing("RAFTOR_CLUSTER_LISTEN"));
        }

        let discovery_dns = discovery_dns(var("RAFTOR_DISCOVERY_DNS"))?;
        if discovery_dns.is_some() && !seeds.is_empty() {
            return Err(ConfigError::Invalid {
                name: "RAFTOR_DISCOVERY_DNS",
                reason: "set either it or RAFTOR_SEEDS".to_owned(),
            });
        }

        let bootstrap = bootstrap(var("RAFTOR_BOOTSTRAP_VOTERS"))?;
        let ephemeral = match var("RAFTOR_EPHEMERAL").as_deref() {
            None | Some("false") => false,
            Some("true") if bootstrap.is_none() => true,
            Some(other) => {
                return Err(ConfigError::Invalid {
                    name: "RAFTOR_EPHEMERAL",
                    reason: if other == "true" {
                        "the bootstrap node owns every shard, so it cannot be ephemeral".to_owned()
                    } else {
                        format!("{other:?} is neither true nor false")
                    },
                });
            }
        };

        let config = Self {
            data_dir: required("RAFTOR_DATA_DIR")?.into(),
            cluster_advertise: address("RAFTOR_CLUSTER_ADVERTISE")?
                .or_else(|| cluster_listen.clone()),
            cluster_listen,
            advertise: address("RAFTOR_ADVERTISE")?.unwrap_or_else(|| listen.clone()),
            listen,
            seeds,
            discovery_dns,
            bootstrap,
            ephemeral,
            security: security_settings(&var)?,
            admin_listen: tcp_address(&var, "RAFTOR_ADMIN_LISTEN")?,
            gateway_listen: tcp_address(&var, "RAFTOR_GATEWAY_LISTEN")?,
        };
        reachable("RAFTOR_ADVERTISE", &config.advertise)?;
        if let Some(cluster) = &config.cluster_advertise {
            reachable("RAFTOR_CLUSTER_ADVERTISE", cluster)?;
        }

        Ok(config)
    }

    /// The address that goes into the Raft membership: the cluster port's, if apart, else
    /// the one port's.
    #[must_use]
    pub fn membership_address(&self) -> &str {
        self.cluster_advertise.as_deref().unwrap_or(&self.advertise)
    }

    /// This configuration with port 0 in an advertised address replaced by the port its
    /// listener got: `grain` for [`ServerConfig::advertise`], `cluster` for
    /// [`ServerConfig::cluster_advertise`]; `None` for a Unix socket, which has no port.
    /// Lets a node listen on any free port.
    #[must_use]
    pub(crate) fn with_bound_ports(&self, grain: Option<u16>, cluster: Option<u16>) -> Self {
        let bind = |address: &str, port: Option<u16>| match (address.strip_suffix(":0"), port) {
            (Some(host), Some(port)) => format!("{host}:{port}"),
            _ => address.to_owned(),
        };

        Self {
            advertise: bind(&self.advertise, grain),
            cluster_advertise: self
                .cluster_advertise
                .as_deref()
                .map(|address| bind(address, cluster)),
            ..self.clone()
        }
    }

    /// The configuration in the process environment; see [`ServerConfig::from_vars`].
    ///
    /// # Errors
    ///
    /// As [`ServerConfig::from_vars`].
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    /// How many nodes the cluster has, at least, as far as this node can tell at startup:
    /// the voters it founds the cluster with, or two once it names a seed other than itself.
    /// [`security::resolve`] refuses `insecure_dev` above one.
    #[must_use]
    pub fn cluster_size(&self) -> usize {
        let founded = self
            .bootstrap
            .map_or(1, |settings| usize::from(settings.voters));
        let own = self.membership_address();
        let others = self.seeds.iter().filter(|s| *s != own).count();
        // A DNS name lists other nodes, as far as this node can tell at startup.
        let discovers = others > 0 || self.discovery_dns.is_some();

        founded.max(if discovers { 2 } else { 1 })
    }
}

/// The node address in `value`, the variable `name`: as given, or the one that `value`
/// names when it is a multiaddr, which starts with `/`.
fn node_address(name: &'static str, value: &str) -> Result<String, ConfigError> {
    if !value.starts_with('/') {
        return Ok(value.to_owned());
    }

    multiaddr::parse_node(value).map_err(|error| ConfigError::Invalid {
        name,
        reason: error.to_string(),
    })
}

/// The TCP address in the variable `name`, `host:port` or a multiaddr, if set; the admin
/// endpoint and the gateway listen on TCP only (issue #196).
fn tcp_address(
    var: impl Fn(&str) -> Option<String>,
    name: &'static str,
) -> Result<Option<String>, ConfigError> {
    let Some(value) = var(name) else {
        return Ok(None);
    };
    let address = node_address(name, &value)?;
    if address.starts_with("unix:") || address.starts_with("quic:") || address.contains('@') {
        return Err(ConfigError::Invalid {
            name,
            reason: format!("{value} is no TCP address"),
        });
    }

    Ok(Some(address))
}

/// Refuse `address`, advertised as `name` says, if its IP is unspecified (`0.0.0.0` or
/// `::`): peers cannot reach it. An advertised address defaults to the listened one, so
/// this catches a node that listens on every interface and advertises nothing (issue
/// #188). Host names and Unix sockets pass.
fn reachable(name: &'static str, address: &str) -> Result<(), ConfigError> {
    let address = address.strip_prefix("quic:").unwrap_or(address);
    match address.parse::<std::net::SocketAddr>() {
        Ok(socket) if socket.ip().is_unspecified() => Err(ConfigError::Invalid {
            name,
            reason: format!("{address} names no reachable host; set it to this node's address"),
        }),
        _ => Ok(()),
    }
}

/// The name and port in `discovery`, `name:port`, if set.
fn discovery_dns(discovery: Option<String>) -> Result<Option<(String, u16)>, ConfigError> {
    let Some(discovery) = discovery else {
        return Ok(None);
    };

    let invalid = |reason: String| ConfigError::Invalid {
        name: "RAFTOR_DISCOVERY_DNS",
        reason,
    };
    let (host, port) = discovery
        .rsplit_once(':')
        .ok_or_else(|| invalid("expected name:port".to_owned()))?;
    let port = port.parse().map_err(|error| invalid(format!("{error}")))?;
    if host.is_empty() {
        return Err(invalid("the name is empty".to_owned()));
    }

    Ok(Some((host.to_owned(), port)))
}

/// The bootstrap settings in `voters`, if set.
fn bootstrap(voters: Option<String>) -> Result<Option<Settings>, ConfigError> {
    let Some(voters) = voters else {
        return Ok(None);
    };

    let voters = voters.parse().map_err(|error| ConfigError::Invalid {
        name: "RAFTOR_BOOTSTRAP_VOTERS",
        reason: format!("{error}"),
    })?;
    Ok(Some(Settings { voters }))
}

/// The security mode and TLS files in the variables `var` looks up.
fn security_settings(
    var: &impl Fn(&str) -> Option<String>,
) -> Result<security::Settings, ConfigError> {
    let mode = var("RAFTOR_SECURITY")
        .map(|name| name.parse::<Mode>())
        .transpose()
        .map_err(|error| ConfigError::Invalid {
            name: "RAFTOR_SECURITY",
            reason: error.to_string(),
        })?;
    let files = [
        var("RAFTOR_TLS_CA"),
        var("RAFTOR_TLS_CERT"),
        var("RAFTOR_TLS_KEY"),
    ];
    let tls = match files {
        [Some(ca), Some(cert), Some(key)] => Some(TlsFiles {
            ca: ca.into(),
            cert: cert.into(),
            key: key.into(),
        }),
        [None, None, None] => None,
        [None, ..] => return Err(ConfigError::Missing("RAFTOR_TLS_CA")),
        [_, None, _] => return Err(ConfigError::Missing("RAFTOR_TLS_CERT")),
        [.., None] => return Err(ConfigError::Missing("RAFTOR_TLS_KEY")),
    };

    let client_ca = var("RAFTOR_TLS_CLIENT_CA").map(PathBuf::from);
    Ok(security::Settings {
        mode,
        tls,
        client_ca,
    })
}

#[cfg(test)]
mod tests {
    //! The environment maps onto the configuration, and the cluster size follows the rule.

    use std::collections::HashMap;

    use super::*;

    /// The configuration in `vars`.
    fn config(vars: &[(&str, &str)]) -> Result<ServerConfig, ConfigError> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        ServerConfig::from_vars(|name| vars.get(name).cloned())
    }

    /// The minimal settings: a data dir and an address.
    const BASE: [(&str, &str); 2] = [("RAFTOR_DATA_DIR", "/d"), ("RAFTOR_LISTEN", "a:1")];

    #[test]
    fn defaults_follow_the_listen_address() {
        let c = config(&BASE).unwrap();
        assert_eq!(c.advertise, "a:1");
        assert_eq!(c.seeds, Vec::<String>::new());
        assert_eq!(c.bootstrap, None);
        assert_eq!(c.security, security::Settings::default());
        assert_eq!(c.cluster_size(), 1);
        assert_eq!(c.cluster_listen, None);
        assert_eq!(c.membership_address(), "a:1");
    }

    /// Port 0 in an advertised address becomes the port the listener got.
    #[test]
    fn bound_ports_replace_port_zero() {
        let vars = [
            BASE[0],
            ("RAFTOR_LISTEN", "0.0.0.0:0"),
            ("RAFTOR_ADVERTISE", "h:0"),
            ("RAFTOR_CLUSTER_LISTEN", "0.0.0.0:0"),
            ("RAFTOR_CLUSTER_ADVERTISE", "h:0"),
        ];
        let c = config(&vars).unwrap().with_bound_ports(Some(7), Some(8));
        assert_eq!(
            (c.advertise.as_str(), c.membership_address()),
            ("h:7", "h:8")
        );
        assert_eq!(c.with_bound_ports(Some(9), Some(9)).advertise, "h:7");

        let multiaddrs = [
            BASE[0],
            ("RAFTOR_LISTEN", "/ip4/0.0.0.0/tcp/0"),
            ("RAFTOR_ADVERTISE", "/dns/g/tcp/0"),
            ("RAFTOR_CLUSTER_LISTEN", "/ip4/0.0.0.0/tcp/0"),
            ("RAFTOR_CLUSTER_ADVERTISE", "/dns/h/tcp/0"),
        ];
        let c = config(&multiaddrs)
            .unwrap()
            .with_bound_ports(Some(7), Some(8));
        assert_eq!(
            (c.advertise.as_str(), c.membership_address()),
            ("g:7", "h:8")
        );
    }

    /// A cluster port of its own goes into the membership, advertised as listened by
    /// default.
    #[test]
    fn a_cluster_port_of_its_own() {
        let vars = [BASE[0], BASE[1], ("RAFTOR_CLUSTER_LISTEN", "a:2")];
        let c = config(&vars).unwrap();
        assert_eq!(c.cluster_advertise.as_deref(), Some("a:2"));
        assert_eq!(c.membership_address(), "a:2");

        let vars = [
            vars[0],
            vars[1],
            vars[2],
            ("RAFTOR_CLUSTER_ADVERTISE", "b:2"),
        ];
        assert_eq!(config(&vars).unwrap().membership_address(), "b:2");

        let unserved = [BASE[0], BASE[1], ("RAFTOR_CLUSTER_ADVERTISE", "b:2")];
        assert_eq!(
            config(&unserved),
            Err(ConfigError::Missing("RAFTOR_CLUSTER_LISTEN"))
        );
    }

    /// `RAFTOR_DISCOVERY_DNS` takes `name:port`, excludes static seeds, and makes the node
    /// count as part of a cluster, so the single-node checks refuse it.
    #[test]
    fn dns_discovery_parses_and_counts_as_a_cluster() {
        let mut vars = BASE.to_vec();
        vars.push(("RAFTOR_DISCOVERY_DNS", "raftor.ns.svc:7000"));
        let c = config(&vars).unwrap();
        assert_eq!(c.discovery_dns, Some(("raftor.ns.svc".to_owned(), 7000)));
        assert_eq!(
            c.cluster_size(),
            2,
            "fjall and insecure_dev must be refused"
        );

        for bad in ["raftor.ns.svc", ":7000", "raftor:port"] {
            let mut vars = BASE.to_vec();
            vars.push(("RAFTOR_DISCOVERY_DNS", bad));
            assert!(config(&vars).is_err(), "{bad} was accepted");
        }

        vars.push(("RAFTOR_SEEDS", "a:1"));
        assert!(config(&vars).is_err(), "seeds beside DNS discovery");
    }

    #[test]
    fn seeds_and_voters_set_the_cluster_size() {
        let mut vars = BASE.to_vec();
        vars.push(("RAFTOR_SEEDS", "a:1, b:2,"));
        assert_eq!(config(&vars).unwrap().seeds, ["a:1", "b:2"]);
        assert_eq!(config(&vars).unwrap().cluster_size(), 2);

        let own = [BASE[0], BASE[1], ("RAFTOR_SEEDS", "a:1")];
        assert_eq!(config(&own).unwrap().cluster_size(), 1);

        let founded = [BASE[0], BASE[1], ("RAFTOR_BOOTSTRAP_VOTERS", "3")];
        assert_eq!(config(&founded).unwrap().cluster_size(), 3);
    }

    #[test]
    fn bad_values_are_refused() {
        assert_eq!(
            config(&BASE[..1]),
            Err(ConfigError::Missing("RAFTOR_LISTEN"))
        );
        let half_tls = [BASE[0], BASE[1], ("RAFTOR_TLS_CA", "ca.pem")];
        assert_eq!(
            config(&half_tls),
            Err(ConfigError::Missing("RAFTOR_TLS_CERT"))
        );
        let voters = [BASE[0], BASE[1], ("RAFTOR_BOOTSTRAP_VOTERS", "many")];
        assert!(matches!(config(&voters), Err(ConfigError::Invalid { .. })));
        let ephemeral = [BASE[0], BASE[1], ("RAFTOR_EPHEMERAL", "yes")];
        assert!(matches!(
            config(&ephemeral),
            Err(ConfigError::Invalid { .. })
        ));
        let founder = [
            BASE[0],
            BASE[1],
            ("RAFTOR_EPHEMERAL", "true"),
            ("RAFTOR_BOOTSTRAP_VOTERS", "1"),
        ];
        assert!(matches!(config(&founder), Err(ConfigError::Invalid { .. })));
        let fine = [BASE[0], BASE[1], ("RAFTOR_EPHEMERAL", "true")];
        assert!(config(&fine).unwrap().ephemeral);
        let mode = [BASE[0], BASE[1], ("RAFTOR_SECURITY", "none")];
        assert!(matches!(config(&mode), Err(ConfigError::Invalid { .. })));
        let seed = [BASE[0], BASE[1], ("RAFTOR_SEEDS", "/dns/a")];
        assert!(matches!(
            config(&seed),
            Err(ConfigError::Invalid {
                name: "RAFTOR_SEEDS",
                ..
            })
        ));
    }

    /// The admin endpoint and the gateway take a TCP multiaddr, and nothing else.
    #[test]
    fn listeners_take_tcp_multiaddrs() {
        let vars = [
            BASE[0],
            BASE[1],
            ("RAFTOR_ADMIN_LISTEN", "/ip4/127.0.0.1/tcp/9100"),
            ("RAFTOR_GATEWAY_LISTEN", "0.0.0.0:9200"),
        ];
        let c = config(&vars).unwrap();
        assert_eq!(c.admin_listen.as_deref(), Some("127.0.0.1:9100"));
        assert_eq!(c.gateway_listen.as_deref(), Some("0.0.0.0:9200"));

        for bad in [
            "/ip4/127.0.0.1/udp/9100/quic-v1",
            "/unix/%2Frun%2Fa.sock",
            "/ip4/127.0.0.1/tcp/9100/tls/sni/a",
            "/dns/a",
        ] {
            let vars = [BASE[0], BASE[1], ("RAFTOR_GATEWAY_LISTEN", bad)];
            assert!(
                matches!(
                    config(&vars),
                    Err(ConfigError::Invalid {
                        name: "RAFTOR_GATEWAY_LISTEN",
                        ..
                    })
                ),
                "{bad} was accepted"
            );
        }
    }

    /// An advertised address, given or defaulted to the listened one, must name a host
    /// peers can reach (issue #188).
    #[test]
    fn unspecified_advertised_addresses_are_refused() {
        let refused = |vars: &[(&str, &str)], name: &str| {
            assert!(
                matches!(config(vars), Err(ConfigError::Invalid { name: n, .. }) if n == name),
                "{vars:?} was not refused for {name}"
            );
        };
        refused(
            &[BASE[0], ("RAFTOR_LISTEN", "0.0.0.0:7")],
            "RAFTOR_ADVERTISE",
        );
        refused(&[BASE[0], ("RAFTOR_LISTEN", "[::]:7")], "RAFTOR_ADVERTISE");
        refused(
            &[BASE[0], BASE[1], ("RAFTOR_ADVERTISE", "0.0.0.0:7")],
            "RAFTOR_ADVERTISE",
        );
        let cluster = [
            BASE[0],
            BASE[1],
            ("RAFTOR_CLUSTER_LISTEN", "/ip4/0.0.0.0/udp/9/quic-v1"),
        ];
        refused(&cluster, "RAFTOR_CLUSTER_ADVERTISE");

        let advertised = [
            BASE[0],
            ("RAFTOR_LISTEN", "0.0.0.0:7"),
            ("RAFTOR_ADVERTISE", "10.0.0.1:7"),
        ];
        assert_eq!(config(&advertised).unwrap().advertise, "10.0.0.1:7");
    }

    /// Node addresses may be multiaddrs, and read as the plain addresses they name.
    #[test]
    fn multiaddrs_name_node_addresses() {
        let vars = [
            BASE[0],
            ("RAFTOR_LISTEN", "/ip4/0.0.0.0/tcp/9000"),
            ("RAFTOR_ADVERTISE", "/dns/node-1/tcp/9000"),
            ("RAFTOR_CLUSTER_LISTEN", "/ip4/0.0.0.0/udp/9001/quic-v1"),
            ("RAFTOR_CLUSTER_ADVERTISE", "/dns/node-1/udp/9001/quic-v1"),
            ("RAFTOR_SEEDS", "/dns/node-2/tcp/9001, b:2"),
        ];
        let config = config(&vars).unwrap();
        assert_eq!(config.listen, "0.0.0.0:9000");
        assert_eq!(config.advertise, "node-1:9000");
        assert_eq!(config.cluster_listen.as_deref(), Some("quic:0.0.0.0:9001"));
        assert_eq!(config.seeds, ["node-2:9001", "b:2"]);
    }
}
