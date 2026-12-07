//! [`ServerConfig`]: what an operator sets for one node, read from the environment.

use std::fmt;
use std::path::PathBuf;

use raftor_domain::control::Settings;
use raftor_transport::security;
use raftor_transport::security::Mode;
use raftor_transport::security::TlsFiles;

/// What one node of a cluster runs with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerConfig {
    /// Holds the node id and the Raft log; kept across restarts.
    pub data_dir: PathBuf,
    /// Where the node listens (`host:port`), for grain and cluster traffic alike.
    pub listen: String,
    /// Where the other nodes reach it (`host:port`). The host part is the name its TLS
    /// certificate must carry, and the address lands in the Raft membership.
    pub advertise: String,
    /// Members to ask for the Cluster Id and to join through (`host:port`, by their
    /// advertised address). May include this node's own address.
    pub seeds: Vec<String>,
    /// The settings to found a cluster with, on the one bootstrap node; `None` elsewhere.
    pub bootstrap: Option<Settings>,
    /// How connections are protected.
    pub security: security::Settings,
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
    /// | `RAFTOR_SEEDS` | [`ServerConfig::seeds`], comma-separated | none |
    /// | `RAFTOR_BOOTSTRAP_VOTERS` | found a cluster with this many voters | do not found |
    /// | `RAFTOR_SECURITY` | `tls`, `mesh` or `insecure_dev` | `tls` |
    /// | `RAFTOR_TLS_CA`, `RAFTOR_TLS_CERT`, `RAFTOR_TLS_KEY` | PEM files for `tls` | none |
    ///
    /// # Errors
    ///
    /// [`ConfigError::Missing`] for a required variable, or for one TLS file without the
    /// others; [`ConfigError::Invalid`] for a voter count or mode that does not parse.
    pub fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let required = |name: &'static str| var(name).ok_or(ConfigError::Missing(name));
        let listen = required("RAFTOR_LISTEN")?;
        let seeds = var("RAFTOR_SEEDS").map_or_else(Vec::new, |seeds| {
            let seeds = seeds.split(',').map(str::trim).filter(|s| !s.is_empty());
            seeds.map(str::to_owned).collect()
        });

        Ok(Self {
            data_dir: required("RAFTOR_DATA_DIR")?.into(),
            advertise: var("RAFTOR_ADVERTISE").unwrap_or_else(|| listen.clone()),
            listen,
            seeds,
            bootstrap: bootstrap(var("RAFTOR_BOOTSTRAP_VOTERS"))?,
            security: security_settings(&var)?,
        })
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
        let others = self.seeds.iter().filter(|s| **s != self.advertise).count();

        founded.max(if others > 0 { 2 } else { 1 })
    }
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

    Ok(security::Settings { mode, tls })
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
        let mode = [BASE[0], BASE[1], ("RAFTOR_SECURITY", "none")];
        assert!(matches!(config(&mode), Err(ConfigError::Invalid { .. })));
    }
}
