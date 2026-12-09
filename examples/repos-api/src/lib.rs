//! The interfaces of the repos example: [`Repo`], one grain per GitHub repository, and
//! [`Compare`], which puts two repositories side by side by calling their grains. Servers
//! implement them, and clients and other grains call them through [`RepoRef`] and
//! [`CompareRef`].

use std::fmt;

/// What GitHub says about one repository, as of `fetched_at`.
#[derive(Clone, Debug, Default, PartialEq, Eq, raftor::Message)]
pub struct RepoInfo {
    /// `owner/name`, as the grain's key spells it.
    #[id(1)]
    pub name: String,
    /// The description, if the repository has one.
    #[id(2)]
    pub description: Option<String>,
    /// Stargazers.
    #[id(3)]
    pub stars: u64,
    /// Forks.
    #[id(4)]
    pub forks: u64,
    /// Open issues and pull requests, which GitHub counts together.
    #[id(5)]
    pub open_issues: u64,
    /// The main language, if GitHub detected one.
    #[id(6)]
    pub language: Option<String>,
    /// The topics, in GitHub's order.
    #[id(7)]
    pub topics: Vec<String>,
    /// The default branch.
    #[id(8)]
    pub default_branch: String,
    /// The last push, as GitHub's ISO 8601 timestamp.
    #[id(9)]
    pub pushed_at: String,
    /// The SPDX id of the license, if GitHub recognised one.
    #[id(10)]
    pub license: Option<String>,
    /// Whether the repository is archived.
    #[id(11)]
    pub archived: bool,
    /// The repository's page.
    #[id(12)]
    pub html_url: String,
    /// When the grain fetched this from GitHub, in seconds since the Unix epoch.
    #[id(13)]
    pub fetched_at: u64,
}

/// Two repositories, side by side.
#[derive(Clone, Debug, Default, PartialEq, Eq, raftor::Message)]
pub struct Comparison {
    /// The first repository asked for.
    #[id(1)]
    pub left: RepoInfo,
    /// The second repository asked for.
    #[id(2)]
    pub right: RepoInfo,
}

/// Why a repository could not be described.
#[derive(Clone, Debug, PartialEq, Eq, raftor::Message)]
pub enum RepoError {
    /// The key is no `owner/name`.
    #[id(1)]
    InvalidName {
        /// The key.
        #[id(1)]
        name: String,
    },
    /// GitHub has no such repository, or hides it.
    #[id(2)]
    NotFound {
        /// The key.
        #[id(1)]
        name: String,
    },
    /// GitHub did not answer usefully: a network error, a rate limit or bad JSON.
    #[id(3)]
    Fetch {
        /// What went wrong.
        #[id(1)]
        reason: String,
    },
    /// The cache database failed.
    #[id(4)]
    Storage {
        /// What went wrong.
        #[id(1)]
        reason: String,
    },
    /// A repository's grain could not be called.
    #[id(5)]
    Unavailable {
        /// What went wrong.
        #[id(1)]
        reason: String,
    },
}

impl fmt::Display for RepoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName { name } => write!(f, "{name:?} is no owner/name"),
            Self::NotFound { name } => write!(f, "GitHub has no repository {name}"),
            Self::Fetch { reason } => write!(f, "GitHub failed: {reason}"),
            Self::Storage { reason } => write!(f, "the cache failed: {reason}"),
            Self::Unavailable { reason } => write!(f, "a repository grain failed: {reason}"),
        }
    }
}

impl std::error::Error for RepoError {}

/// One GitHub repository, keyed by `owner/name`. It answers from a shared SQLite cache, and
/// fetches from GitHub when the cache has no row for it or the row is too old.
#[raftor::interface(id = 0x3001, version = 1, grain = 3)]
pub trait Repo {
    /// The repository, from the cache if it is fresh enough.
    #[method(id = 1)]
    fn info(&self) -> Result<RepoInfo, RepoError>;

    /// The repository, fetched from GitHub now.
    #[method(id = 2)]
    fn refresh(&self) -> Result<RepoInfo, RepoError>;
}

/// Compares repositories by asking their [`Repo`] grains. Stateless: any key will do.
#[raftor::interface(id = 0x3002, version = 1, grain = 4)]
pub trait Compare {
    /// `left` and `right`, both `owner/name`, side by side.
    #[method(id = 1)]
    fn compare(&self, left: String, right: String) -> Result<Comparison, RepoError>;
}
