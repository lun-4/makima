//! Identifiers and contract bindings owned by the lifecycle graph.

use std::fmt;

/// The identity of an installed plugin instance.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct InstanceId(u64);

impl InstanceId {
    pub(crate) const fn from_raw(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn raw(self) -> u64 {
        self.0
    }
}

impl fmt::Display for InstanceId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "instance {}", self.0)
    }
}

/// The identity of one load attempt. It is never reused, including after a
/// failed load or a clean unload.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ActivationId(u64);

impl ActivationId {
    pub(crate) const fn from_raw(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn raw(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ActivationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "activation {}", self.0)
    }
}

/// The published activation of a provider. Reloads use a new activation.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ProviderGeneration(ActivationId);

impl ProviderGeneration {
    /// The provider activation that published this generation.
    #[must_use]
    pub const fn activation(self) -> ActivationId {
        self.0
    }

    pub(crate) const fn from_activation(activation: ActivationId) -> Self {
        Self(activation)
    }

    #[must_use]
    pub const fn raw(self) -> u64 {
        self.0.raw()
    }
}

impl fmt::Display for ProviderGeneration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "generation {}", self.0.0)
    }
}

/// A contract name together with the exact schema it implements or requires.
/// Reservation and binding compare the complete key.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ContractKey {
    name: String,
    schema: u32,
}

impl ContractKey {
    #[must_use]
    pub fn new(name: impl Into<String>, schema: u32) -> Self {
        Self {
            name: name.into(),
            schema,
        }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub const fn schema(&self) -> u32 {
        self.schema
    }
}

impl fmt::Display for ContractKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}@{}", self.name, self.schema)
    }
}

/// The scope a contract name resolves in. Instances see each other only when they name the same realm.
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Realm {
    #[default]
    Root,
    /// Private to the subtree the host allocated it for.
    Local(u64),
    /// Shared by every subtree that uses the same name.
    Named(String),
}

impl fmt::Display for Realm {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => write!(formatter, "the root realm"),
            Self::Local(id) => write!(formatter, "local realm {id}"),
            Self::Named(name) => write!(formatter, "realm '{name}'"),
        }
    }
}

/// A contract inside a realm. One instance at a time provides a slot.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Slot {
    pub realm: Realm,
    pub contract: ContractKey,
}

impl Slot {
    #[must_use]
    pub const fn new(realm: Realm, contract: ContractKey) -> Self {
        Self { realm, contract }
    }
}

impl From<ContractKey> for Slot {
    fn from(contract: ContractKey) -> Self {
        Self::new(Realm::Root, contract)
    }
}

impl fmt::Display for Slot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.realm {
            Realm::Root => self.contract.fmt(formatter),
            realm => write!(formatter, "{} in {realm}", self.contract),
        }
    }
}

/// A requirement bound to the exact published generation that satisfies it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Binding {
    pub slot: Slot,
    pub provider: InstanceId,
    /// The provider generation observed during allocation.
    pub generation: ProviderGeneration,
}
