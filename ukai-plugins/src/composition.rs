//! The default composition, and the changes that `ukai.luau` makes to it.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

use cordis_runtime::{Body, Entry, Layer, Patch, apply, expand};
use makima_storage::paths::{home, normalize_path};
use serde::Deserialize;
use serde_json::{Map, Value as Json};
use ukai_lua::{Package, Plan};

use crate::{
    contracts::{DAEMON_ENTRIES, PROJECT_PREFIX, Spawner},
    files::{BUNDLED, Sources},
    luau::List,
};

/// In the config directory. No other file can grant anything, and no project has one.
pub const COMPOSITION_FILE: &str = "ukai.luau";
pub const SPAWNER: &str = Spawner::NAME;
pub const TRANSFER_POLICY: &str = "transfer-policy";
const LUAU_ENTRIES: [&str; 3] = ["routing", TRANSFER_POLICY, "notifications"];
pub const PROTECTED: &str = "belongs to the daemon: it can be configured, not replaced or disabled";
pub const GRANTS_IN_INCLUDE: &str =
    "an included file returns a list of entries. Only ukai.luau itself can grant";
const HOME: &str = "~/";

type Item = Entry<Package, Json>;
type Narrow = BTreeMap<String, BTreeMap<String, List<String>>>;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct Composition {
    add: List<Added>,
    enable: List<String>,
    disable: List<String>,
    configure: BTreeMap<String, Json>,
    replace: BTreeMap<String, Replacement>,
    narrow: BTreeMap<String, Narrow>,
    grants: BTreeMap<String, List<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(
    untagged,
    deny_unknown_fields,
    expecting = "a replacement is the name of a package, or has `package` and `config` and nothing else"
)]
enum Replacement {
    Package(String),
    Configured {
        package: String,
        #[serde(default = "no_settings")]
        config: Json,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Added {
    id: String,
    package: Option<String>,
    config: Option<Json>,
    entries: Option<List<Added>>,
    include: Option<String>,
    projects: Option<List<String>>,
    #[serde(default)]
    disabled: bool,
    #[serde(default)]
    isolate: Isolate,
    #[serde(default)]
    narrow: Narrow,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Isolate {
    Private(List<String>),
    Shared(BTreeMap<String, String>),
}

impl Default for Isolate {
    fn default() -> Self {
        Self::Private(List::default())
    }
}

fn no_settings() -> Json {
    Json::Object(Map::new())
}

/// The default composition: the entries and what they run.
#[must_use]
pub fn defaults() -> Vec<(String, Package)> {
    let entries = default_entries().into_iter();
    entries
        .filter_map(|entry| match entry.body {
            Body::Plugin { package, .. } => Some((entry.id, package)),
            Body::Group { .. } | Body::Include { .. } => None,
        })
        .collect()
}

fn default_entries() -> Vec<Item> {
    let native = DAEMON_ENTRIES.iter().copied().chain([SPAWNER]);
    let native =
        native.map(|name| Entry::plugin(name, Package::Native(name.to_owned()), no_settings()));
    let luau = LUAU_ENTRIES.into_iter().map(|name| {
        let package = Package::luau(format!("{BUNDLED}{name}"));
        Entry::plugin(name, package, no_settings())
    });
    native.chain(luau).collect()
}

/// What runs while the user's composition cannot be worked out and none ran before. Nothing starts
/// workers and nothing permits copies, since the user may have asked for a sandbox or for a policy.
#[must_use]
pub fn fail_safe(reason: &str) -> Plan {
    Plan {
        entries: default_entries(),
        refused: [SPAWNER, TRANSFER_POLICY]
            .map(|entry| (entry.to_owned(), reason.to_owned()))
            .into(),
        ..Plan::default()
    }
}

/// Works the composition out. `run` evaluates a file, and `read` returns the text of one, or `None`
/// for one that is not there.
pub fn evaluate(
    config: &Path,
    sources: &Sources,
    read: &mut dyn FnMut(&Path) -> Result<Option<String>, String>,
    run: &dyn Fn(&str, &str) -> Result<Json, String>,
) -> Result<Plan, String> {
    let root = config.join(COMPOSITION_FILE);
    let Some(text) = read(&root)? else {
        return Ok(Plan {
            entries: default_entries(),
            ..Plan::default()
        });
    };
    let named = |path: &Path, error: String| format!("{}: {error}", path.display());
    let value = run(&module_name(&root), &text)?;
    let composition: Composition =
        serde_json::from_value(value).map_err(|error| named(&root, error.to_string()))?;
    let mut entries = default_entries();
    for added in composition.add.0 {
        entries.push(entry(added, config, sources).map_err(|error| named(&root, error))?);
    }
    let read = RefCell::new(read);
    let entries = expand(entries, &mut |source| {
        let path = Path::new(source);
        let text = (read.borrow_mut())(path)?.ok_or("there is no such file")?;
        let value = run(&module_name(path), &text)?;
        if value.as_object().is_some_and(|object| !object.is_empty()) {
            return Err(GRANTS_IN_INCLUDE.to_owned());
        }
        let added: List<Added> =
            serde_json::from_value(value).map_err(|error| error.to_string())?;
        let folder = path.parent().unwrap_or(config);
        added
            .0
            .into_iter()
            .map(|added| entry(added, folder, sources))
            .collect::<Result<Vec<Item>, String>>()
    })
    .map_err(|error| error.to_string())?;
    let mut patches = Vec::new();
    for name in composition.disable.0 {
        patches.push(Patch::Disable(unprotected(name)?));
    }
    patches.extend(composition.enable.0.into_iter().map(Patch::Enable));
    for (name, replacement) in composition.replace {
        let (package, config) = match replacement {
            Replacement::Package(package) => (package, no_settings()),
            Replacement::Configured { package, config } => (package, config),
        };
        patches.push(Patch::Replace {
            package: package_named(&package, sources)?,
            entry: unprotected(name)?,
            config,
        });
    }
    // After the replacements, so that these are the settings of what runs.
    let configure = composition.configure.into_iter();
    patches.extend(configure.map(|(entry, config)| Patch::Configure { entry, config }));
    for (name, narrow) in composition.narrow {
        patches.extend(narrow.into_iter().map(|(contract, limits)| Patch::Narrow {
            entry: name.clone(),
            contract,
            layer: layer(limits),
        }));
    }
    let entries = apply(entries, patches).map_err(|error| named(&root, error.to_string()))?;
    let grants = composition.grants.into_iter();
    let grants: BTreeMap<String, BTreeSet<String>> = grants
        .map(|(entry, contracts)| (entry, contracts.0.into_iter().collect()))
        .collect();
    let mut paths = BTreeSet::new();
    collect_paths(&entries, "", &mut paths);
    if let Some(unknown) = grants.keys().find(|entry| !paths.contains(*entry)) {
        return Err(named(&root, format!("grants names no entry: '{unknown}'")));
    }
    Ok(Plan {
        entries,
        grants,
        refused: BTreeMap::new(),
    })
}

fn collect_paths(entries: &[Item], parent: &str, paths: &mut BTreeSet<String>) {
    for entry in entries {
        let path = format!("{parent}{}", entry.id);
        if let Body::Group { entries, .. } = &entry.body {
            collect_paths(entries, &format!("{path}/"), paths);
        }
        paths.insert(path);
    }
}

/// How errors name a file. It is no name that a plugin could require.
fn module_name(path: &Path) -> String {
    path.display().to_string()
}

fn unprotected(entry: String) -> Result<String, String> {
    if DAEMON_ENTRIES.contains(&entry.as_str()) {
        return Err(format!("'{entry}' {PROTECTED}"));
    }
    Ok(entry)
}

fn package_named(name: &str, sources: &Sources) -> Result<Package, String> {
    // The only native package that a realm of its own may want again.
    if name.strip_prefix(BUNDLED) == Some(SPAWNER) {
        return Ok(Package::Native(SPAWNER.to_owned()));
    }
    if let Some(module) = sources.package(name) {
        return Ok(Package::luau(module));
    }
    let bundled = format!("{BUNDLED}{name}");
    if !name.starts_with('@') && package_named(&bundled, sources).is_ok() {
        return Err(format!(
            "there is no plugin '{name}' in your plugin folder. For the one that ukai brings, write '{bundled}'"
        ));
    }
    Err(format!("there is no plugin '{name}'"))
}

fn layer(limits: BTreeMap<String, List<String>>) -> Layer {
    let limits = limits.into_iter();
    Layer(
        limits
            .map(|(dimension, allowed)| (dimension, allowed.0.into_iter().collect()))
            .collect(),
    )
}

/// `folder` is where relative includes start.
fn entry(added: Added, folder: &Path, sources: &Sources) -> Result<Item, String> {
    let Added {
        id,
        package,
        config,
        entries,
        include,
        projects,
        disabled,
        isolate,
        narrow,
    } = added;
    let wrong = |what: &str| Err(format!("entry '{id}': {what}"));
    if package.is_some() && projects.is_some() {
        return wrong("only a group or an include selects `projects`");
    }
    if package.is_none() && config.is_some() {
        return wrong("only a plugin has a `config`");
    }
    let selectors = projects.unwrap_or_default().0;
    // A group that selects nothing would leave its project without the sandbox in it.
    if let Some(other) = selectors.iter().find(|id| !id.starts_with(PROJECT_PREFIX)) {
        return wrong(&format!(
            "`projects` takes ids that begin with '{PROJECT_PREFIX}', as `makima ukai project list` shows them, and not '{other}'"
        ));
    }
    let body = match (package, entries, include) {
        (Some(package), None, None) => Body::Plugin {
            package: package_named(&package, sources)?,
            config: config.unwrap_or_else(no_settings),
            fallback: None,
        },
        (None, Some(children), None) => Body::Group {
            selectors,
            entries: children
                .0
                .into_iter()
                .map(|child| entry(child, folder, sources))
                .collect::<Result<_, _>>()?,
        },
        (None, None, Some(file)) => Body::Include {
            source: included(&file, folder)?,
            selectors,
        },
        _ => return wrong("has one of `package`, `entries` and `include`"),
    };
    let isolate = match isolate {
        Isolate::Private(contracts) => contracts.0.into_iter().map(|name| (name, None)).collect(),
        Isolate::Shared(realms) => realms
            .into_iter()
            .map(|(name, realm)| (name, Some(realm)))
            .collect(),
    };
    let narrow = narrow.into_iter();
    Ok(Entry {
        disabled,
        isolate,
        narrow: narrow
            .map(|(contract, limits)| (contract, vec![layer(limits)]))
            .collect(),
        ..Entry::new(id, body)
    })
}

/// One file has one name, or a cycle would go unnoticed.
fn included(file: &str, folder: &Path) -> Result<String, String> {
    let path: PathBuf = match file.strip_prefix(HOME) {
        Some(rest) => home().ok_or("there is no home directory")?.join(rest),
        None => folder.join(file),
    };
    Ok(normalize_path(&path).to_string_lossy().into_owned())
}
