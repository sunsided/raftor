//! [`GrainKind`]: what identifies a registered grain type while the node runs, and how its
//! activations start.

use std::sync::Arc;

use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::control::Versions;

use crate::Grain;

/// A registered grain type's identity and constructor.
///
/// A type compiled into the node takes both from its [`Grain`] constants and
/// [`Default`] ([`GrainKind::of`]). A type loaded while the node starts, such as a
/// WebAssembly component (issue #132), states them at run time, so one Rust type can host
/// several grain types, each with its own id.
pub struct GrainKind<G> {
    /// The grain type's id, unique on the node.
    type_id: GrainTypeId,
    /// The interface the grain type implements, unique on the node.
    interface: InterfaceId,
    /// The interface versions whose calls it accepts.
    versions: Versions,
    /// Builds the grain of a new activation, and again when its rehydrate hook panicked.
    make: Arc<dyn Fn() -> G + Send + Sync>,
}

impl<G: Grain> GrainKind<G> {
    /// `G` as its constants and [`Default`] declare it.
    #[must_use]
    pub fn of() -> Self {
        let versions = Versions {
            min: G::MIN_VERSION,
            max: G::VERSION,
        };
        Self::new(G::TYPE_ID, G::INTERFACE_ID, versions, G::default)
    }

    /// Grain type `type_id`, implementing `interface` at `versions`, whose activations
    /// start from `make`.
    #[must_use]
    pub fn new(
        type_id: GrainTypeId,
        interface: InterfaceId,
        versions: Versions,
        make: impl Fn() -> G + Send + Sync + 'static,
    ) -> Self {
        Self {
            type_id,
            interface,
            versions,
            make: Arc::new(make),
        }
    }

    /// The grain type's id.
    #[must_use]
    pub fn type_id(&self) -> GrainTypeId {
        self.type_id
    }

    /// The interface the grain type implements.
    #[must_use]
    pub fn interface(&self) -> InterfaceId {
        self.interface
    }

    /// The interface versions whose calls it accepts.
    #[must_use]
    pub fn versions(&self) -> Versions {
        self.versions
    }

    /// Whether it accepts calls of `interface` at `version`.
    pub(crate) fn serves(&self, interface: InterfaceId, version: u16) -> bool {
        interface == self.interface && (self.versions.min..=self.versions.max).contains(&version)
    }

    /// The grain of a new activation.
    pub(crate) fn make(&self) -> G {
        (self.make)()
    }
}
