//! The declarative composition: entries, groups and includes, checked before anything runs.

use std::{
    collections::{BTreeMap, BTreeSet},
    iter,
};

use cordis_graph::{ContractKey, Realm, Slot};
use thiserror::Error;

use crate::narrowing::{Layer, Narrowing};

pub(crate) const PATH_SEPARATOR: char = '/';

/// What a package says about itself before it runs.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Declaration {
    pub requires: Vec<ContractKey>,
    pub provides: Vec<ContractKey>,
    /// Two activations of this entry cannot run at once, so a replacement stops the old one first.
    pub exclusive: bool,
    /// The contracts the entry was granted, which the host holds its children to. `None` for an
    /// entry that needs no grants. A change restarts the entry.
    pub authority: Option<BTreeSet<String>>,
    /// Why the entry may not run. The rest of the composition does not mind.
    pub refused: Option<String>,
    /// Whatever ran in the entry before stops first and does not come back, unless it has the same
    /// lineage. For contracts that must not be served by something else than what was asked for.
    pub lineage: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Entry<P, C> {
    pub id: String,
    pub disabled: bool,
    /// Contracts private to this subtree. A name shares the realm with every subtree that uses it.
    pub isolate: BTreeMap<String, Option<String>>,
    /// Limits per contract name.
    pub narrow: BTreeMap<String, Vec<Layer>>,
    pub body: Body<P, C>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Body<P, C> {
    Plugin {
        package: P,
        config: C,
        /// The entry this one displaced, started again when this one is force-released.
        fallback: Option<(P, C)>,
    },
    Group {
        /// Names by which the host looks contracts up in this group's realms.
        selectors: Vec<String>,
        entries: Vec<Entry<P, C>>,
    },
    /// A group whose entries come from another file.
    Include {
        source: String,
        selectors: Vec<String>,
    },
}

impl<P, C> Entry<P, C> {
    pub fn new(id: impl Into<String>, body: Body<P, C>) -> Self {
        Self {
            id: id.into(),
            disabled: false,
            isolate: BTreeMap::new(),
            narrow: BTreeMap::new(),
            body,
        }
    }

    pub fn plugin(id: impl Into<String>, package: P, config: C) -> Self {
        Self::new(
            id,
            Body::Plugin {
                package,
                config,
                fallback: None,
            },
        )
    }

    pub fn group(id: impl Into<String>, entries: Vec<Self>) -> Self {
        Self::new(
            id,
            Body::Group {
                selectors: Vec::new(),
                entries,
            },
        )
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum IncludeError<E> {
    #[error("includes form a cycle: {}", .0.join(" -> "))]
    Cycle(Vec<String>),
    #[error("cannot include '{source_name}': {error}")]
    Load { source_name: String, error: E },
}

/// Reads the entries of an include by its source.
pub type IncludeLoader<'a, P, C, E> = dyn FnMut(&str) -> Result<Vec<Entry<P, C>>, E> + 'a;

/// Replaces every include with a group of the entries `load` returns for its source.
pub fn expand<P, C, E>(
    entries: Vec<Entry<P, C>>,
    load: &mut IncludeLoader<'_, P, C, E>,
) -> Result<Vec<Entry<P, C>>, IncludeError<E>> {
    expand_within(entries, load, &mut Vec::new())
}

fn expand_within<P, C, E>(
    entries: Vec<Entry<P, C>>,
    load: &mut IncludeLoader<'_, P, C, E>,
    including: &mut Vec<String>,
) -> Result<Vec<Entry<P, C>>, IncludeError<E>> {
    entries
        .into_iter()
        .map(|mut entry| {
            entry.body = match entry.body {
                Body::Include { source, selectors } => {
                    if let Some(start) = including.iter().position(|open| *open == source) {
                        let mut cycle = including[start..].to_vec();
                        cycle.push(source);
                        return Err(IncludeError::Cycle(cycle));
                    }
                    let entries = load(&source).map_err(|error| IncludeError::Load {
                        source_name: source.clone(),
                        error,
                    })?;
                    including.push(source);
                    let entries = expand_within(entries, load, including)?;
                    including.pop();
                    Body::Group { selectors, entries }
                }
                Body::Group { selectors, entries } => Body::Group {
                    selectors,
                    entries: expand_within(entries, load, including)?,
                },
                plugin @ Body::Plugin { .. } => plugin,
            };
            Ok(entry)
        })
        .collect()
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CompositionError {
    #[error("entry '{0}' appears twice")]
    DuplicateEntry(String),
    #[error("entry id '{0}' is empty or contains '{PATH_SEPARATOR}'")]
    InvalidId(String),
    #[error("'{first}' and '{second}' both provide {slot}")]
    DuplicateProvider {
        slot: Slot,
        first: String,
        second: String,
    },
    #[error("groups '{first}' and '{second}' both select '{selector}'")]
    DuplicateSelector {
        selector: String,
        first: String,
        second: String,
    },
    #[error("entries depend on each other: {}", .0.join(" -> "))]
    Cycle(Vec<String>),
    #[error("include '{0}' was not expanded")]
    UnexpandedInclude(String),
    #[error("entry '{entry}': {reason}")]
    Declaration { entry: String, reason: String },
}

/// One enabled plugin entry with its place in the composition worked out.
#[derive(Clone, Debug, PartialEq)]
pub struct Resolved<P, C> {
    pub path: String,
    pub package: P,
    pub config: C,
    pub requires: Vec<Slot>,
    pub provides: Vec<Slot>,
    pub exclusive: bool,
    pub authority: Option<BTreeSet<String>>,
    pub narrowing: BTreeMap<String, Narrowing>,
    /// Where isolated contracts resolve here, also those that only a child will ask for.
    pub(crate) realms: Realms,
    pub lineage: Option<String>,
    /// What serves the entry after a force-release, with a declaration of its own.
    pub fallback: Option<Box<Self>>,
}

/// A plugin entry that the composition names and does not run.
#[derive(Clone, Debug, PartialEq)]
pub struct Idle<P> {
    pub path: String,
    pub package: P,
    pub reason: IdleReason,
    pub requires: Vec<Slot>,
    pub provides: Vec<Slot>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IdleReason {
    /// It was not asked for its declaration, so nobody knows what it would provide.
    Disabled,
    Refused(String),
}

impl<P, C> Resolved<P, C> {
    pub(crate) fn with_fallback(&self) -> impl Iterator<Item = &Self> {
        iter::once(self).chain(self.fallback.as_deref())
    }
}

impl<P: PartialEq, C: PartialEq> Resolved<P, C> {
    /// Whether both can share an activation. Narrowing applies to a running one, and a fallback
    /// matters only after it.
    pub(crate) fn same_activation(&self, other: &Self) -> bool {
        self.package == other.package
            && self.config == other.config
            && self.requires == other.requires
            && self.provides == other.provides
            && self.exclusive == other.exclusive
            && self.authority == other.authority
            && self.realms == other.realms
    }

    /// Whether `other` may run in its place. One that was granted more may not: it would go on with
    /// what was taken away.
    pub(crate) fn accepts(&self, other: &Self) -> bool {
        let keeps_to_grants = match (&other.authority, &self.authority) {
            (None, _) => true,
            (Some(before), Some(now)) => before.is_subset(now),
            (Some(before), None) => before.is_empty(),
        };
        self.lineage == other.lineage && keeps_to_grants
    }
}

/// Isolated contracts and the realm each one resolves in. Anything else uses the root realm.
pub(crate) type Realms = BTreeMap<String, Realm>;

/// Where `realms` have each contract.
pub(crate) fn slots(realms: &Realms, contracts: Vec<ContractKey>) -> Vec<Slot> {
    let slot = |contract: ContractKey| {
        let realm = realms.get(contract.name()).cloned();
        Slot::new(realm.unwrap_or_default(), contract)
    };
    contracts.into_iter().map(slot).collect()
}

#[derive(Clone, Debug, Default)]
struct Selection {
    /// Of the group that has the selector.
    path: String,
    realms: Realms,
}

/// A composition that passed preflight.
#[derive(Clone, Debug)]
pub struct Composition<P, C> {
    pub(crate) entries: Vec<Resolved<P, C>>,
    pub(crate) idle: Vec<Idle<P>>,
    selections: BTreeMap<String, Selection>,
    pub(crate) realm_owners: BTreeMap<u64, String>,
}

impl<P, C> Default for Composition<P, C> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            idle: Vec::new(),
            selections: BTreeMap::new(),
            realm_owners: BTreeMap::new(),
        }
    }
}

impl<P: Clone + PartialEq, C: Clone + PartialEq> Composition<P, C> {
    /// Checks a composition without starting anything.
    ///
    /// `previous` keeps the private realms of entries that stay, so they are not rebuilt.
    pub fn preflight(
        entries: &[Entry<P, C>],
        previous: &Self,
        declare: &mut dyn FnMut(&str, &P, &C) -> Result<Declaration, String>,
    ) -> Result<Self, CompositionError> {
        let mut flattening = Flattening {
            composition: Self::default(),
            next_realm: previous
                .realm_owners
                .keys()
                .next_back()
                .map_or(0, |id| id + 1),
            previous,
            declare,
        };
        flattening.walk(entries, "", &Place::default())?;
        let composition = flattening.composition;
        composition.check_providers()?;
        composition.check_cycles()?;
        Ok(composition)
    }

    #[must_use]
    pub fn entries(&self) -> &[Resolved<P, C>] {
        &self.entries
    }

    #[must_use]
    pub fn idle(&self) -> &[Idle<P>] {
        &self.idle
    }

    /// The realm in which `selector` resolves `contract`.
    #[must_use]
    pub fn realm_of(&self, selector: Option<&str>, contract: &str) -> Realm {
        selector
            .and_then(|selector| self.selections.get(selector))
            .and_then(|selection| selection.realms.get(contract))
            .cloned()
            .unwrap_or_default()
    }

    /// Names a realm the way the composition file does.
    #[must_use]
    pub fn describe_realm(&self, realm: &Realm) -> String {
        match realm {
            Realm::Local(id) => match self.realm_owners.get(id) {
                Some(owner) => format!("the private realm of '{owner}'"),
                None => realm.to_string(),
            },
            Realm::Root | Realm::Named(_) => realm.to_string(),
        }
    }

    fn check_providers(&self) -> Result<(), CompositionError> {
        let mut providers: BTreeMap<&Slot, &str> = BTreeMap::new();
        for entry in &self.entries {
            for slot in &entry.provides {
                if let Some(first) = providers.insert(slot, &entry.path) {
                    return Err(CompositionError::DuplicateProvider {
                        slot: slot.clone(),
                        first: first.to_owned(),
                        second: entry.path.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    fn check_cycles(&self) -> Result<(), CompositionError> {
        let providers: BTreeMap<&Slot, usize> = self
            .entries
            .iter()
            .enumerate()
            .flat_map(|(index, entry)| entry.provides.iter().map(move |slot| (slot, index)))
            .collect();
        let mut done = BTreeSet::new();
        for start in 0..self.entries.len() {
            self.visit(start, &providers, &mut Vec::new(), &mut done)?;
        }
        Ok(())
    }

    fn visit(
        &self,
        index: usize,
        providers: &BTreeMap<&Slot, usize>,
        path: &mut Vec<usize>,
        done: &mut BTreeSet<usize>,
    ) -> Result<(), CompositionError> {
        if let Some(start) = path.iter().position(|open| *open == index) {
            let names = path[start..].iter().chain([&index]);
            return Err(CompositionError::Cycle(
                names
                    .map(|index| self.entries[*index].path.clone())
                    .collect(),
            ));
        }
        if done.contains(&index) {
            return Ok(());
        }
        path.push(index);
        for slot in &self.entries[index].requires {
            if let Some(provider) = providers.get(slot) {
                self.visit(*provider, providers, path, done)?;
            }
        }
        path.pop();
        done.insert(index);
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
struct Place {
    realms: Realms,
    narrowing: BTreeMap<String, Narrowing>,
}

struct Flattening<'a, P, C> {
    composition: Composition<P, C>,
    previous: &'a Composition<P, C>,
    next_realm: u64,
    declare: &'a mut dyn FnMut(&str, &P, &C) -> Result<Declaration, String>,
}

impl<P: Clone + PartialEq, C: Clone + PartialEq> Flattening<'_, P, C> {
    fn walk(
        &mut self,
        entries: &[Entry<P, C>],
        parent: &str,
        outer: &Place,
    ) -> Result<(), CompositionError> {
        let mut ids = BTreeSet::new();
        for entry in entries {
            if entry.id.is_empty() || entry.id.contains(PATH_SEPARATOR) {
                return Err(CompositionError::InvalidId(entry.id.clone()));
            }
            let path = if parent.is_empty() {
                entry.id.clone()
            } else {
                format!("{parent}{PATH_SEPARATOR}{}", entry.id)
            };
            if !ids.insert(&entry.id) {
                return Err(CompositionError::DuplicateEntry(path));
            }
            if entry.disabled {
                self.disable(entry, path);
                continue;
            }
            let place = self.enter(entry, &path, outer);
            match &entry.body {
                Body::Plugin {
                    package,
                    config,
                    fallback,
                } => self.plugin(path, package, config, fallback.clone(), &place)?,
                Body::Group { selectors, entries } => {
                    for selector in selectors {
                        self.select(selector, &path, &place)?;
                    }
                    self.walk(entries, &path, &place)?;
                }
                Body::Include { source, .. } => {
                    return Err(CompositionError::UnexpandedInclude(source.clone()));
                }
            }
        }
        Ok(())
    }

    fn disable(&mut self, entry: &Entry<P, C>, path: String) {
        match &entry.body {
            Body::Plugin { package, .. } => self.composition.idle.push(Idle {
                path,
                package: package.clone(),
                reason: IdleReason::Disabled,
                requires: Vec::new(),
                provides: Vec::new(),
            }),
            Body::Group { entries, .. } => {
                for child in entries {
                    self.disable(child, format!("{path}{PATH_SEPARATOR}{}", child.id));
                }
            }
            Body::Include { .. } => {}
        }
    }

    fn enter(&mut self, entry: &Entry<P, C>, path: &str, outer: &Place) -> Place {
        let mut place = outer.clone();
        for (contract, shared) in &entry.isolate {
            let realm = match shared {
                Some(name) => Realm::Named(name.clone()),
                None => self.local_realm(path),
            };
            place.realms.insert(contract.clone(), realm);
        }
        for (contract, layers) in &entry.narrow {
            let narrowing = place.narrowing.entry(contract.clone()).or_default();
            for layer in layers {
                *narrowing = narrowing.within(Some(layer));
            }
        }
        place
    }

    fn local_realm(&mut self, path: &str) -> Realm {
        let owned = |owners: &BTreeMap<u64, String>| {
            owners
                .iter()
                .find_map(|(id, owner)| (owner == path).then_some(*id))
        };
        let id = owned(&self.composition.realm_owners)
            .or_else(|| owned(&self.previous.realm_owners))
            .unwrap_or_else(|| {
                let id = self.next_realm;
                self.next_realm += 1;
                id
            });
        self.composition.realm_owners.insert(id, path.to_owned());
        Realm::Local(id)
    }

    /// A group with a selector wins over one around it. Of two in different places, nobody can say
    /// which one was meant.
    fn select(
        &mut self,
        selector: &str,
        path: &str,
        place: &Place,
    ) -> Result<(), CompositionError> {
        let selection = Selection {
            path: path.to_owned(),
            realms: place.realms.clone(),
        };
        let selections = &mut self.composition.selections;
        let Some(outer) = selections.insert(selector.to_owned(), selection) else {
            return Ok(());
        };
        let inside = path.strip_prefix(&outer.path);
        if inside.is_some_and(|inside| inside.starts_with(PATH_SEPARATOR)) {
            return Ok(());
        }
        Err(CompositionError::DuplicateSelector {
            selector: selector.to_owned(),
            first: outer.path,
            second: path.to_owned(),
        })
    }

    fn plugin(
        &mut self,
        path: String,
        package: &P,
        config: &C,
        fallback: Option<(P, C)>,
        place: &Place,
    ) -> Result<(), CompositionError> {
        let (mut spec, refused) =
            self.resolve(&path, package, config, place)
                .map_err(|reason| CompositionError::Declaration {
                    entry: path.clone(),
                    reason,
                })?;
        if let Some(reason) = refused {
            self.composition.idle.push(Idle {
                path,
                package: spec.package,
                reason: IdleReason::Refused(reason),
                requires: spec.requires,
                provides: spec.provides,
            });
            return Ok(());
        }
        // A displaced entry that cannot run is no way back, and no reason to stop the rest.
        spec.fallback = fallback
            .and_then(|(package, config)| self.resolve(&path, &package, &config, place).ok())
            .filter(|(fallback, refused)| refused.is_none() && spec.accepts(fallback))
            .map(|(fallback, _)| Box::new(fallback));
        self.composition.entries.push(spec);
        Ok(())
    }

    fn resolve(
        &mut self,
        path: &str,
        package: &P,
        config: &C,
        place: &Place,
    ) -> Result<(Resolved<P, C>, Option<String>), String> {
        let Declaration {
            requires,
            provides,
            exclusive,
            authority,
            refused,
            lineage,
        } = (self.declare)(path, package, config)?;
        let spec = Resolved {
            path: path.to_owned(),
            package: package.clone(),
            config: config.clone(),
            requires: slots(&place.realms, requires),
            provides: slots(&place.realms, provides),
            exclusive,
            authority,
            narrowing: place.narrowing.clone(),
            realms: place.realms.clone(),
            lineage,
            fallback: None,
        };
        Ok((spec, refused))
    }
}
