//! Interception metadata: limits a composition puts on an entry's use of a contract.

use std::collections::{BTreeMap, BTreeSet};

/// Allowed values by dimension, such as `commands` or `paths`. An absent dimension is unlimited.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Layer(pub BTreeMap<String, BTreeSet<String>>);

/// Every layer from the outermost group to the entry itself.
///
/// Layers are kept apart instead of merged, because only the provider knows how values match: the
/// intersection of two path prefixes is not the intersection of two sets of strings.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Narrowing {
    layers: Vec<Layer>,
}

impl Narrowing {
    #[must_use]
    pub fn within(&self, layer: Option<&Layer>) -> Self {
        let mut layers = self.layers.clone();
        layers.extend(layer.cloned());
        Self { layers }
    }

    /// Every dimension that some layer limits.
    pub fn dimensions(&self) -> impl Iterator<Item = &str> {
        self.layers
            .iter()
            .flat_map(|layer| layer.0.keys().map(String::as_str))
    }

    /// Whether every layer that limits `dimension` has a value that `matches`.
    pub fn permits(&self, dimension: &str, matches: impl Fn(&str) -> bool) -> bool {
        self.layers
            .iter()
            .filter_map(|layer| layer.0.get(dimension))
            .all(|allowed| allowed.iter().any(|value| matches(value)))
    }
}
