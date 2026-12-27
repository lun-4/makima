//! Cordis behaviour through the public API: a small host that runs steps and logs what plugins do.

use std::{
    collections::{BTreeMap, BTreeSet},
    slice,
    time::{Duration, Instant},
};

use cordis_runtime::{
    ActivationId, Body, Composition, CompositionError, ContractKey, Declaration, EffectId,
    EffectKind, Entry, Event, IdleReason, IncludeError, Layer, LifecycleState, Limits, ModuleGraph,
    Patch, Runtime, RuntimeError, Step, apply, expand,
};
use test_case::test_case;

type Plugin = Entry<&'static str, u32>;

const LIMIT: Duration = Duration::from_secs(5);
const INIT_ERROR: &str = "init raised";
const INVERSE_ERROR: &str = "inverse raised";

fn contract(name: &str) -> ContractKey {
    ContractKey::new(name, 1)
}

fn plugin(id: &str) -> Plugin {
    let package: &'static str = String::from(id).leak();
    Entry::plugin(id, package, 0)
}

struct Host {
    runtime: Runtime<&'static str, u32>,
    declarations: BTreeMap<&'static str, Declaration>,
    names: BTreeMap<ActivationId, String>,
    log: Vec<String>,
    now: Instant,
    /// Packages whose `init` raises after its first effect.
    broken_init: BTreeSet<&'static str>,
    /// Packages whose inverses raise.
    broken_inverse: BTreeSet<&'static str>,
    /// Packages that finish setup later, and those already waiting.
    slow: BTreeSet<&'static str>,
    pending: BTreeMap<&'static str, ActivationId>,
    draining: Vec<(ActivationId, EffectId)>,
    drains: BTreeSet<&'static str>,
}

impl Host {
    fn new() -> Self {
        Self {
            runtime: Runtime::new(Limits {
                load: LIMIT,
                drain: LIMIT,
            }),
            declarations: BTreeMap::new(),
            names: BTreeMap::new(),
            log: Vec::new(),
            now: Instant::now(),
            broken_init: BTreeSet::new(),
            broken_inverse: BTreeSet::new(),
            slow: BTreeSet::new(),
            pending: BTreeMap::new(),
            draining: Vec::new(),
            drains: BTreeSet::new(),
        }
    }

    fn package(&mut self, name: &'static str, requires: &[&str], provides: &[&str]) -> &mut Self {
        self.declarations.insert(
            name,
            Declaration {
                requires: requires.iter().copied().map(contract).collect(),
                provides: provides.iter().copied().map(contract).collect(),
                ..Declaration::default()
            },
        );
        self
    }

    fn preflight(
        &self,
        entries: &[Plugin],
    ) -> Result<Composition<&'static str, u32>, CompositionError> {
        Composition::preflight(entries, self.runtime.composition(), &mut |_, package, _| {
            Ok(self.declarations[package].clone())
        })
    }

    fn compose(&mut self, entries: &[Plugin]) -> Vec<String> {
        let next = self.preflight(entries).unwrap();
        self.runtime.reconcile(next).unwrap();
        self.settle()
    }

    /// Runs steps until nothing is left to do, and returns what happened.
    fn settle(&mut self) -> Vec<String> {
        while let Some(step) = self.runtime.next_step(self.now).unwrap() {
            self.run(step);
        }
        std::mem::take(&mut self.log)
    }

    fn package_of(&self, activation: ActivationId) -> &'static str {
        self.declarations
            .keys()
            .find(|package| self.names[&activation] == **package)
            .copied()
            .unwrap()
    }

    fn run(&mut self, step: Step) {
        match step {
            Step::Load {
                instance,
                activation,
                ..
            } => {
                let package = self.runtime.spec_of(instance).unwrap().package;
                self.names.insert(activation, package.to_owned());
                self.log.push(format!("load {package}"));
                for _ in 0..2 {
                    self.runtime
                        .add_effect(activation, EffectKind::Inverse)
                        .unwrap();
                }
                if self.drains.contains(package) {
                    self.runtime
                        .add_effect(activation, EffectKind::Drain)
                        .unwrap();
                }
                if self.slow.contains(package) {
                    self.pending.insert(package, activation);
                    return;
                }
                let result = if self.broken_init.contains(package) {
                    Err(INIT_ERROR.to_owned())
                } else {
                    Ok(())
                };
                self.runtime
                    .finish_load(activation, result, self.now)
                    .unwrap();
            }
            Step::CancelLoad { activation } => {
                self.log.push(format!("cancel {}", self.names[&activation]));
            }
            Step::Rebind { activation, .. } => {
                self.log.push(format!("rebind {}", self.names[&activation]));
            }
            Step::Drain { activation, effect } => {
                self.log.push(format!("drain {}", self.names[&activation]));
                self.draining.push((activation, effect));
            }
            Step::CancelDrain { activation, .. } => {
                self.log
                    .push(format!("cancel drain {}", self.names[&activation]));
            }
            Step::Invert { activation, effect } => {
                let package = self.package_of(activation);
                self.log.push(format!("undo {package} {effect:?}"));
                let result = if self.broken_inverse.contains(package) {
                    Err(INVERSE_ERROR.to_owned())
                } else {
                    Ok(())
                };
                self.runtime
                    .finish_effect(activation, effect, result)
                    .unwrap();
            }
        }
    }

    fn state(&self, entry: &str) -> LifecycleState {
        self.runtime.entry_state(entry).unwrap().state
    }

    fn serving(&self, name: &str, project: Option<&str>) -> Option<&str> {
        let activation = self.runtime.resolve(&contract(name), project).ok()?;
        Some(&self.names[&activation])
    }
}

/// The order packages load and stop in, without the individual effects.
fn order(log: &[String]) -> Vec<&str> {
    let mut order: Vec<&str> = log
        .iter()
        .map(|line| match line.strip_prefix("undo ") {
            Some(undo) => undo.split(' ').next().unwrap(),
            None => line,
        })
        .collect();
    order.dedup();
    order
}

fn isolated(mut entry: Plugin, contract: &str, name: Option<&str>) -> Plugin {
    entry
        .isolate
        .insert(contract.to_owned(), name.map(str::to_owned));
    entry
}

fn selecting(id: &str, project: &str, entries: Vec<Plugin>) -> Plugin {
    Entry::new(
        id,
        Body::Group {
            selectors: vec![project.to_owned()],
            entries,
        },
    )
}

#[test]
fn providers_load_first_and_dependents_stop_first() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("uptime", &["clock"], &[]);
    let started = host.compose(&[plugin("uptime"), plugin("clock")]);
    assert_eq!(started, ["load clock", "load uptime"]);
    let stopped = host.compose(&[plugin("uptime")]);
    assert_eq!(order(&stopped), ["uptime", "clock"]);
    assert_eq!(host.state("uptime"), LifecycleState::Inactive);
}

#[test]
fn inverses_run_newest_first_after_every_drain() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"]);
    host.drains.insert("clock");
    host.compose(&[plugin("clock")]);
    assert_eq!(host.compose(&[]), ["drain clock"]);
    let (activation, effect) = host.draining.pop().unwrap();
    host.runtime
        .finish_effect(activation, effect, Ok(()))
        .unwrap();
    let undone = host.settle();
    assert_eq!(undone.len(), 2);
    assert!(undone[0] > undone[1], "{undone:?}");
}

#[test]
fn an_inverse_can_dispose_of_another_effect() {
    let mut host = Host::new();
    host.package("clock", &[], &[]);
    host.compose(&[plugin("clock")]);
    host.runtime.reconcile(Composition::default()).unwrap();
    let Some(Step::Invert { activation, effect }) = host.runtime.next_step(host.now).unwrap()
    else {
        panic!("the newest inverse runs first");
    };
    assert!(!host.runtime.take_effect(activation, effect));
    let older = host.runtime.next_step(host.now).unwrap();
    assert_eq!(older, None, "inverses run one at a time");
    host.runtime
        .finish_effect(activation, effect, Ok(()))
        .unwrap();
    let Some(Step::Invert { effect: last, .. }) = host.runtime.next_step(host.now).unwrap() else {
        panic!("the older inverse runs next");
    };
    assert_ne!(last, effect);
}

#[test]
fn a_drain_past_its_deadline_quarantines_the_entry() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"]);
    host.drains.insert("clock");
    host.compose(&[plugin("clock")]);
    host.runtime.reload("clock").unwrap();
    assert_eq!(host.settle(), ["drain clock"]);
    let (activation, effect) = host.draining.pop().unwrap();
    host.now = host.runtime.next_deadline().unwrap();
    assert_eq!(order(&host.settle()), ["cancel drain clock", "clock"]);
    assert_eq!(host.state("clock"), LifecycleState::Quarantined);
    assert_eq!(
        host.runtime.finish_effect(activation, effect, Ok(())),
        Err(RuntimeError::ActivationEnded)
    );
}

#[test]
fn a_replaced_provider_hands_over_with_no_gap() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("clock-2", &[], &["clock"])
        .package("uptime", &["clock"], &[]);
    host.compose(&[plugin("clock"), plugin("uptime")]);
    let log = host.compose(&[Entry::plugin("clock", "clock-2", 0), plugin("uptime")]);
    assert_eq!(order(&log), ["load clock-2", "rebind uptime", "clock"]);
    assert_eq!(host.serving("clock", None), Some("clock-2"));
}

#[test]
fn a_replacement_whose_init_raises_keeps_the_previous_source() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("clock-2", &[], &["clock"]);
    host.broken_init.insert("clock-2");
    host.compose(&[plugin("clock")]);
    host.runtime.take_events();
    let next = [Entry::plugin("clock", "clock-2", 0)];
    let log = host.compose(&next);
    assert_eq!(order(&log), ["load clock-2", "clock-2"]);
    assert_eq!(host.serving("clock", None), Some("clock"));
    assert_eq!(
        host.runtime.take_events(),
        [Event::LoadFailed {
            entry: "clock".to_owned(),
            reason: INIT_ERROR.to_owned(),
            fell_back: true,
        }]
    );
    assert!(host.compose(&next).is_empty(), "retried a known failure");
}

/// The old source may be without its provider for a moment, or for good.
#[test]
fn a_replacement_that_fails_leaves_an_old_source_that_waits_its_place() {
    let mut host = Host::new();
    host.package("power", &[], &["power"])
        .package("quartz", &[], &["quartz"])
        .package("clock", &["power"], &["clock"])
        .package("clock-2", &["quartz"], &["clock"])
        .package("clock-3", &[], &["clock"]);
    host.broken_init.insert("clock-2");
    host.compose(&[plugin("power"), plugin("clock")]);
    let edited = Entry::plugin("clock", "clock-2", 0);
    host.compose(&[plugin("power"), edited.clone()]);
    assert_eq!(host.serving("clock", None), Some("clock"));
    host.compose(slice::from_ref(&edited));
    assert_eq!(host.serving("clock", None), None);
    host.compose(&[plugin("quartz"), edited.clone()]);

    host.compose(&[plugin("quartz"), plugin("power"), edited]);
    assert_eq!(host.serving("clock", None), Some("clock"));
    host.compose(&[Entry::plugin("clock", "clock-3", 0)]);
    assert_eq!(host.serving("clock", None), Some("clock-3"));
    host.compose(&[]);
    assert!(host.runtime.is_empty());
}

/// An earlier source that could not clean up holds the contract, not the one that serves.
#[test_case(false, false ; "a_new_source_failed_beside_it")]
#[test_case(true, false ; "the_source_before_failed_to_clean_up")]
#[test_case(true, true ; "that_starts_after_it")]
fn the_next_edit_after_a_failed_cleanup_waits_for_the_release(took_over: bool, exclusive: bool) {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("clock-2", &[], &["clock"])
        .package("clock-3", &[], &["clock"]);
    host.declarations.get_mut("clock-3").unwrap().exclusive = exclusive;
    let serves = if took_over {
        host.broken_inverse.insert("clock");
        "clock-2"
    } else {
        host.broken_init.insert("clock-2");
        host.broken_inverse.insert("clock-2");
        "clock"
    };
    host.compose(&[plugin("clock")]);
    host.compose(&[Entry::plugin("clock", "clock-2", 0)]);
    assert_eq!(host.serving("clock", None), Some(serves));

    host.compose(&[Entry::plugin("clock", "clock-3", 0)]);
    assert_eq!(host.serving("clock", None), Some(serves));
    let said = host.runtime.entries()[0].diagnostic.clone().unwrap();
    assert!(said.contains("previous source still runs"), "{said}");

    host.runtime.force_release("clock").unwrap();
    host.settle();
    assert_eq!(host.serving("clock", None), Some("clock-3"));
    assert_eq!(host.runtime.entries()[0].diagnostic, None);
}

#[test]
fn a_new_source_beside_one_that_is_stuck_is_tried_again() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("uptime", &["clock"], &[])
        .package("uptime-2", &["clock"], &[]);
    host.broken_inverse.insert("uptime");
    host.broken_init.insert("uptime-2");
    host.compose(&[plugin("clock"), plugin("uptime")]);
    host.runtime.reload("clock").unwrap();
    host.settle();
    assert_eq!(host.state("uptime"), LifecycleState::Quarantined);
    host.compose(&[plugin("clock"), Entry::plugin("uptime", "uptime-2", 0)]);

    host.broken_init.clear();
    host.runtime.retry("uptime").unwrap();
    host.settle();
    assert_eq!(host.state("uptime"), LifecycleState::Active);
}

/// To try the new source again retires the old one, and its children in the same moment.
#[test]
fn a_child_that_goes_with_its_entry_does_not_keep_others_from_being_tried() {
    let mut host = Host::new();
    host.package("port", &[], &["port"])
        .package("port-2", &[], &["port"])
        .package("web", &[], &[]);
    host.declarations.get_mut("port-2").unwrap().exclusive = true;
    host.broken_init.extend(["port-2", "web"]);
    host.compose(&[plugin("port"), plugin("web")]);
    host.compose(&[Entry::plugin("port", "port-2", 0), plugin("web")]);
    assert_eq!(host.serving("port", None), Some("port"));
    let mut of_port = host.names.iter().filter(|(_, name)| *name == "port");
    let parent = *of_port.next_back().unwrap().0;
    host.runtime
        .install_child(parent, "child", Declaration::default())
        .unwrap();
    let Some(Step::Load { activation, .. }) = host.runtime.next_step(host.now).unwrap() else {
        panic!("the child loads");
    };
    let failed = Err(INIT_ERROR.to_owned());
    host.runtime
        .finish_load(activation, failed, host.now)
        .unwrap();

    host.broken_init.clear();
    host.runtime.retry_failed().unwrap();
    host.settle();
    assert_eq!(host.serving("port", None), Some("port-2"));
    assert_eq!(host.state("web"), LifecycleState::Active);
}

#[test]
fn a_release_of_an_earlier_source_clears_what_it_said() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("clock-2", &[], &["clock"]);
    host.broken_inverse.insert("clock");
    host.compose(&[plugin("clock")]);
    host.compose(&[Entry::plugin("clock", "clock-2", 0)]);
    assert!(host.runtime.entries()[0].diagnostic.is_some());
    host.runtime.force_release("clock").unwrap();
    assert_eq!(host.runtime.entries()[0].diagnostic, None);
    assert_eq!(host.serving("clock", None), Some("clock-2"));
}

#[test_case(true, &[] ; "init_raises")]
#[test_case(false, &["missing"] ; "provider_is_missing")]
fn an_entry_that_never_ran_can_be_repaired_after_two_bad_edits(broken: bool, requires: &[&str]) {
    let mut host = Host::new();
    host.package("clock", requires, &["clock"])
        .package("clock-2", requires, &["clock"])
        .package("clock-3", &[], &["clock"]);
    if broken {
        host.broken_init.extend(["clock", "clock-2"]);
    }
    for package in ["clock", "clock-2"] {
        host.compose(&[Entry::plugin("clock", package, 0)]);
        assert_eq!(host.serving("clock", None), None);
    }
    host.compose(&[Entry::plugin("clock", "clock-3", 0)]);
    assert_eq!(host.serving("clock", None), Some("clock-3"));
    assert_eq!(host.state("clock"), LifecycleState::Active);
}

#[test]
fn an_exclusive_replacement_that_fails_starts_the_previous_source_again() {
    let mut host = Host::new();
    host.package("port", &[], &["port"])
        .package("port-2", &[], &["port"]);
    for package in ["port", "port-2"] {
        host.declarations.get_mut(package).unwrap().exclusive = true;
    }
    host.broken_init.insert("port-2");
    host.compose(&[plugin("port")]);
    let log = host.compose(&[Entry::plugin("port", "port-2", 0)]);
    assert_eq!(order(&log), ["port", "load port-2", "port-2", "load port"]);
    assert_eq!(host.serving("port", None), Some("port"));
}

#[test]
fn a_cancelled_or_late_load_never_publishes() {
    let mut host = Host::new();
    host.package("models", &[], &["models"]);
    host.slow.insert("models");
    host.compose(&[plugin("models")]);
    let first = host.pending.remove("models").unwrap();
    assert_eq!(order(&host.compose(&[])), ["cancel models", "models"]);
    assert_eq!(
        host.runtime.finish_load(first, Ok(()), host.now),
        Err(RuntimeError::ActivationEnded)
    );

    host.compose(&[plugin("models")]);
    let second = host.pending.remove("models").unwrap();
    host.now = host.runtime.next_deadline().unwrap();
    assert_eq!(order(&host.settle()), ["cancel models", "models"]);
    assert_eq!(host.state("models"), LifecycleState::Failed);
    assert!(host.runtime.finish_load(second, Ok(()), host.now).is_err());
    assert!(
        host.runtime
            .add_effect(second, EffectKind::Inverse)
            .is_err()
    );
}

#[test]
fn a_load_that_finishes_at_its_deadline_is_too_late() {
    let mut host = Host::new();
    host.package("models", &[], &["models"]);
    host.slow.insert("models");
    host.compose(&[plugin("models")]);
    let load = host.pending.remove("models").unwrap();
    host.now = host.runtime.next_deadline().unwrap();
    host.runtime.finish_load(load, Ok(()), host.now).unwrap();
    assert_eq!(order(&host.settle()), ["cancel models", "models"]);
    assert_eq!(host.state("models"), LifecycleState::Failed);
}

#[test]
fn realms_bind_one_contract_differently() {
    let mut host = Host::new();
    for package in ["native", "container", "shared"] {
        host.package(package, &[], &["spawner"]);
    }
    let infra = isolated(
        selecting("infra", "prj_1", vec![plugin("container")]),
        "spawner",
        None,
    );
    let first = isolated(
        selecting("first", "prj_2", vec![plugin("shared")]),
        "spawner",
        Some("pool"),
    );
    let second = isolated(
        selecting("second", "prj_3", vec![]),
        "spawner",
        Some("pool"),
    );
    host.compose(&[
        plugin("native"),
        infra.clone(),
        first.clone(),
        second.clone(),
    ]);
    assert_eq!(host.serving("spawner", None), Some("native"));
    assert_eq!(host.serving("spawner", Some("prj_1")), Some("container"));
    assert_eq!(host.serving("spawner", Some("prj_2")), Some("shared"));
    assert_eq!(host.serving("spawner", Some("prj_3")), Some("shared"));

    let mut empty = infra;
    if let Body::Group { entries, .. } = &mut empty.body {
        entries[0].disabled = true;
    }
    host.compose(&[plugin("native"), empty, first, second]);
    let refused = host
        .runtime
        .resolve(&contract("spawner"), Some("prj_1"))
        .unwrap_err();
    assert!(refused.to_string().contains("'infra'"), "{refused}");
    assert_eq!(host.serving("spawner", None), Some("native"));
}

#[test]
fn a_nested_group_wins_over_the_group_around_it() {
    let mut host = Host::new();
    host.package("outer", &[], &["spawner"])
        .package("inner", &[], &["spawner"]);
    let nested = isolated(
        selecting("nested", "prj_1", vec![plugin("inner")]),
        "spawner",
        None,
    );
    let group = isolated(
        selecting("group", "prj_1", vec![nested, plugin("outer")]),
        "spawner",
        None,
    );
    host.compose(&[group]);
    assert_eq!(host.serving("spawner", Some("prj_1")), Some("inner"));
}

/// One of them may be the sandbox of the project, and nobody can say which one was meant.
#[test_case(&["sandbox"], &["tools"] ; "beside_each_other")]
#[test_case(&["sandbox"], &["tools", "inner"] ; "at_different_depths")]
#[test_case(&["infra", "sandbox"], &["tools", "inner"] ; "in_different_groups")]
#[test_case(&["infra"], &["infra-tools"] ; "with_names_that_begin_the_same")]
fn groups_in_different_places_cannot_select_the_same_project(first: &[&str], second: &[&str]) {
    let mut host = Host::new();
    host.package("sandbox", &[], &["spawner"]);
    let group = |path: &[&str], contract, entries| {
        let (id, around) = path.split_last().unwrap();
        let group = isolated(selecting(id, "prj_1", entries), contract, None);
        around
            .iter()
            .rfold(group, |inner, id| Entry::group(*id, vec![inner]))
    };
    let sandbox = group(first, "spawner", vec![plugin("sandbox")]);
    let other = group(second, "notify", vec![]);
    let duplicate = |first: &[&str], second: &[&str]| CompositionError::DuplicateSelector {
        selector: "prj_1".to_owned(),
        first: first.join("/"),
        second: second.join("/"),
    };
    assert_eq!(
        host.preflight(&[sandbox.clone(), other.clone()])
            .unwrap_err(),
        duplicate(first, second)
    );
    assert_eq!(
        host.preflight(&[other, sandbox]).unwrap_err(),
        duplicate(second, first)
    );
}

#[test]
fn preflight_refuses_a_broken_composition() {
    let mut host = Host::new();
    host.package("a", &["y"], &["x"])
        .package("b", &["x"], &["y"])
        .package("c", &[], &["x"]);
    let path = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    assert_eq!(
        host.preflight(&[plugin("a"), plugin("b")]).unwrap_err(),
        CompositionError::Cycle(path(&["a", "b", "a"]))
    );
    assert!(matches!(
        host.preflight(&[plugin("a"), plugin("c")]).unwrap_err(),
        CompositionError::DuplicateProvider { .. }
    ));
    assert_eq!(
        host.preflight(&[plugin("c"), plugin("c")]).unwrap_err(),
        CompositionError::DuplicateEntry("c".to_owned())
    );
    assert_eq!(
        host.preflight(&[
            selecting("one", "prj_1", vec![]),
            selecting("two", "prj_1", vec![]),
        ])
        .unwrap_err(),
        CompositionError::DuplicateSelector {
            selector: "prj_1".to_owned(),
            first: "one".to_owned(),
            second: "two".to_owned(),
        }
    );
}

#[test]
fn reconcile_touches_only_what_changed() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("log", &[], &[])
        .package("audit", &[], &[]);
    let group = |config| {
        Entry::group(
            "tools",
            vec![plugin("log"), Entry::plugin("audit", "audit", config)],
        )
    };
    host.compose(&[plugin("clock"), group(0)]);
    assert_eq!(
        order(&host.compose(&[plugin("clock"), group(1)])),
        ["load audit", "audit"]
    );
    let mut disabled = group(1);
    disabled.disabled = true;
    let stopped = host.compose(&[plugin("clock"), disabled]);
    assert_eq!(order(&stopped).len(), 2);
    assert!(host.runtime.entry_state("tools/log").is_err());

    let mut fresh = Host::new();
    fresh.declarations = host.declarations.clone();
    let target = [plugin("clock"), group(2)];
    host.compose(&target);
    fresh.compose(&target);
    assert_eq!(
        host.runtime.composition().entries(),
        fresh.runtime.composition().entries()
    );
    for entry in ["clock", "tools/log", "tools/audit"] {
        assert_eq!(host.state(entry), LifecycleState::Active);
        assert_eq!(fresh.state(entry), LifecycleState::Active);
    }
}

#[test]
fn a_contract_moves_between_entries_in_one_reconcile() {
    let mut host = Host::new();
    host.package("both", &[], &["x", "y"])
        .package("only-x", &[], &["x"])
        .package("only-y", &[], &["y"]);
    host.compose(&[Entry::plugin("first", "both", 0)]);
    host.compose(&[
        Entry::plugin("second", "only-y", 0),
        Entry::plugin("first", "only-x", 0),
    ]);
    assert_eq!(host.serving("x", None), Some("only-x"));
    assert_eq!(host.serving("y", None), Some("only-y"));
}

#[test]
fn narrowing_changes_a_running_entry_in_place() {
    let mut host = Host::new();
    host.package("workers", &[], &["workers"])
        .package("builder", &["workers"], &[]);
    let limited = |commands: &[&str]| {
        let mut entry = plugin("builder");
        let allowed = commands.iter().map(|command| (*command).to_owned());
        entry.narrow.insert(
            "workers".to_owned(),
            vec![Layer(BTreeMap::from([(
                "commands".to_owned(),
                allowed.collect(),
            )]))],
        );
        let mut group = Entry::group("tools", vec![entry]);
        let outer = ["git", "cargo"].map(str::to_owned);
        group.narrow.insert(
            "workers".to_owned(),
            vec![Layer(BTreeMap::from([(
                "commands".to_owned(),
                outer.into(),
            )]))],
        );
        group
    };
    host.compose(&[plugin("workers"), limited(&["git", "rm"])]);
    let activation = *host
        .names
        .iter()
        .find_map(|(activation, name)| (name == "builder").then_some(activation))
        .unwrap();
    let permits = |host: &Host, command: &str| {
        host.runtime
            .narrowing(activation, "workers")
            .permits("commands", |allowed| allowed == command)
    };
    assert!(permits(&host, "git"));
    assert!(!permits(&host, "cargo"));
    assert!(!permits(&host, "rm"), "an entry widened its group's limit");
    assert!(
        host.compose(&[plugin("workers"), limited(&["cargo"])])
            .is_empty()
    );
    assert!(permits(&host, "cargo"));
    assert!(!permits(&host, "git"));

    let also = Patch::Narrow {
        entry: "tools/builder".to_owned(),
        contract: "workers".to_owned(),
        layer: Layer(BTreeMap::from([(
            "commands".to_owned(),
            ["cargo".to_owned()].into(),
        )])),
    };
    let patched = apply(vec![limited(&["git"])], vec![also]).unwrap();
    host.compose(&[vec![plugin("workers")], patched].concat());
    assert!(
        !permits(&host, "cargo"),
        "a patch took away the limit of the entry"
    );
}

#[test]
fn force_release_brings_back_the_displaced_entry() {
    let mut host = Host::new();
    host.package("native", &[], &["spawner"])
        .package("bwrap", &[], &["spawner"]);
    let patched = apply(
        vec![Entry::plugin("spawner", "native", 0)],
        vec![Patch::Replace {
            entry: "spawner".to_owned(),
            package: "bwrap",
            config: 0,
        }],
    )
    .unwrap();
    host.compose(&patched);
    assert_eq!(host.serving("spawner", None), Some("bwrap"));
    host.broken_inverse.insert("bwrap");
    host.runtime.reload("spawner").unwrap();
    host.settle();
    let refused = host
        .runtime
        .resolve(&contract("spawner"), None)
        .unwrap_err()
        .to_string();
    assert!(refused.contains("'spawner'"), "{refused}");
    host.runtime.force_release("spawner").unwrap();
    host.settle();
    assert_eq!(host.serving("spawner", None), Some("native"));
    assert!(host.runtime.entry_state("spawner").unwrap().released);
    assert!(
        host.compose(&patched).is_empty(),
        "a released entry came back"
    );
    host.package("bwrap-2", &[], &["spawner"]);
    host.compose(&[Entry::plugin("spawner", "bwrap-2", 0)]);
    assert_eq!(host.serving("spawner", None), Some("bwrap-2"));
}

#[test]
fn force_release_without_a_fallback_leaves_the_contract_unserved() {
    let mut host = Host::new();
    host.package("container", &[], &["spawner"]);
    host.broken_inverse.insert("container");
    host.compose(&[plugin("container")]);
    host.runtime.reload("container").unwrap();
    host.settle();
    host.runtime.force_release("container").unwrap();
    assert!(host.settle().is_empty());
    assert_eq!(host.state("container"), LifecycleState::Inactive);
    assert_eq!(host.serving("spawner", None), None);
}

fn descends(host: &mut Host, package: &'static str, lineage: &str) {
    let declaration = host.declarations.get_mut(package).unwrap();
    declaration.lineage = Some(lineage.to_owned());
}

fn displacing(package: &'static str) -> Vec<Plugin> {
    let replaced = Patch::Replace {
        entry: "spawner".to_owned(),
        package,
        config: 0,
    };
    let native = Entry::plugin("spawner", "native", 0);
    apply(vec![plugin("clock"), native], vec![replaced]).unwrap()
}

/// A native spawner that runs, and packages of the user that may replace it.
fn guarded() -> Host {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("native", &[], &["spawner"])
        .package("bwrap", &["clock"], &["spawner"])
        .package("bwrap-2", &["clock"], &["spawner"])
        .package("docker", &[], &["spawner"]);
    descends(&mut host, "native", "native");
    descends(&mut host, "bwrap", "bwrap");
    descends(&mut host, "bwrap-2", "bwrap");
    descends(&mut host, "docker", "docker");
    host.compose(&[plugin("clock"), Entry::plugin("spawner", "native", 0)]);
    assert_eq!(host.serving("spawner", None), Some("native"));
    host
}

fn refusal(host: &Host) -> String {
    let refused = host.runtime.resolve(&contract("spawner"), None);
    refused.unwrap_err().to_string()
}

#[test]
fn another_lineage_never_serves_while_a_replacement_starts_or_after_it_failed() {
    let mut host = guarded();
    host.slow.insert("bwrap");
    host.compose(&displacing("bwrap"));
    assert_eq!(host.serving("spawner", None), None);
    assert!(host.runtime.is_moving());
    let activation = host.pending["bwrap"];
    let failed = Err(INIT_ERROR.to_owned());
    host.runtime.take_events();
    host.runtime
        .finish_load(activation, failed, host.now)
        .unwrap();
    host.settle();
    assert_eq!(host.state("spawner"), LifecycleState::Failed);
    let refused = refusal(&host);
    assert!(
        refused.contains("'spawner'") && refused.contains(INIT_ERROR),
        "{refused}"
    );
    let events = host.runtime.take_events();
    assert!(
        matches!(
            events[..],
            [Event::LoadFailed {
                fell_back: false,
                ..
            }]
        ),
        "{events:?}"
    );

    host.compose(&[plugin("clock"), Entry::plugin("spawner", "native", 0)]);
    assert_eq!(host.serving("spawner", None), Some("native"), "asked for");
}

#[test]
fn another_lineage_never_serves_for_a_replacement_that_waits() {
    let mut host = guarded();
    host.compose(&displacing("bwrap")[1..]);
    assert_eq!(host.serving("spawner", None), None);
    assert!(refusal(&host).contains("clock"), "{}", refusal(&host));
}

/// A thread that starts meanwhile would get the spawner that the user just replaced.
#[test]
fn a_replaced_provider_answers_nobody_while_its_consumers_stop() {
    let mut host = guarded();
    host.package("audit", &["spawner"], &[]);
    host.drains.insert("audit");
    let with_audit = |entries: Vec<Plugin>| [entries, vec![plugin("audit")]].concat();
    let native = Entry::plugin("spawner", "native", 0);
    host.compose(&with_audit(vec![plugin("clock"), native]));
    assert_eq!(host.serving("spawner", None), Some("native"));

    assert_eq!(
        host.compose(&with_audit(displacing("docker"))),
        ["drain audit"]
    );
    assert_eq!(host.serving("spawner", None), None);
    assert!(host.runtime.is_moving(), "whoever asks waits");

    let (activation, effect) = host.draining.pop().unwrap();
    host.runtime
        .finish_effect(activation, effect, Ok(()))
        .unwrap();
    host.settle();
    assert_eq!(host.serving("spawner", None), Some("docker"));
}

#[test]
fn a_released_replacement_brings_no_other_lineage_back() {
    let mut host = guarded();
    host.broken_inverse.insert("bwrap");
    host.compose(&displacing("bwrap"));
    host.runtime.reload("spawner").unwrap();
    host.settle();
    assert_eq!(host.state("spawner"), LifecycleState::Quarantined);
    host.runtime.force_release("spawner").unwrap();
    host.settle();
    assert_eq!(host.state("spawner"), LifecycleState::Inactive);
    let refused = refusal(&host);
    assert!(
        refused.contains("'spawner': it was force-released"),
        "{refused}"
    );
    host.compose(&displacing("bwrap-2"));
    assert_eq!(host.serving("spawner", None), Some("bwrap-2"));
}

#[test_case(false ; "beside the old one")]
#[test_case(true ; "after the old one")]
fn the_same_lineage_goes_on_from_its_previous_source_and_says_so(exclusive: bool) {
    let mut host = guarded();
    for package in ["bwrap", "bwrap-2"] {
        host.declarations.get_mut(package).unwrap().exclusive = exclusive;
    }
    host.compose(&displacing("bwrap"));
    host.broken_init.insert("bwrap-2");
    host.compose(&displacing("bwrap-2"));
    assert_eq!(host.serving("spawner", None), Some("bwrap"));
    let diagnostic = |host: &Host| {
        let mut entries = host.runtime.entries().into_iter();
        let found = entries.find(|entry| entry.path == "spawner").unwrap();
        found.diagnostic
    };
    let said = diagnostic(&host).unwrap();
    assert!(
        said.contains(INIT_ERROR) && said.contains("previous source still runs"),
        "{said}"
    );
    host.compose(&displacing("bwrap"));
    assert_eq!(diagnostic(&host), None, "what runs is what is asked for");

    host.broken_init.insert("docker");
    host.compose(&displacing("docker"));
    assert_eq!(
        host.serving("spawner", None),
        None,
        "another package is no way back"
    );
}

#[test_case(&["models"], None ; "one was taken away")]
#[test_case(&["models", "notify", "threads"], Some("clock") ; "it got another one")]
fn a_source_goes_on_for_a_new_one_only_with_grants_that_are_still_there(
    now: &[&str],
    serves: Option<&str>,
) {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"]);
    let grant = |host: &mut Host, granted: &[&str]| {
        let granted = granted.iter().map(|name| (*name).to_owned()).collect();
        host.declarations.get_mut("clock").unwrap().authority = Some(granted);
    };
    grant(&mut host, &["models", "threads"]);
    host.compose(&[plugin("clock")]);
    assert_eq!(host.serving("clock", None), Some("clock"));

    grant(&mut host, now);
    host.broken_init.insert("clock");
    host.compose(&[plugin("clock")]);
    assert_eq!(host.serving("clock", None), serves);
}

#[test]
fn children_stop_before_their_parent() {
    let mut host = Host::new();
    host.package("parent", &[], &[]);
    host.compose(&[plugin("parent")]);
    let parent = *host.names.keys().next().unwrap();
    host.runtime
        .install_child(parent, "optional", Declaration::default())
        .unwrap();
    let Some(Step::Load { activation, .. }) = host.runtime.next_step(host.now).unwrap() else {
        panic!("the child loads");
    };
    host.declarations.insert("child", Declaration::default());
    host.names.insert(activation, "child".to_owned());
    host.runtime
        .add_effect(activation, EffectKind::Inverse)
        .unwrap();
    host.runtime
        .finish_load(activation, Ok(()), host.now)
        .unwrap();
    assert_eq!(order(&host.compose(&[])), ["child", "parent"]);
}

/// Loads a child of `parent` and returns its activation with whom it got the spawner from.
fn child(host: &mut Host, parent: ActivationId) -> (ActivationId, Option<&'static str>) {
    let declaration = Declaration {
        requires: vec![contract("spawner")],
        ..Declaration::default()
    };
    host.runtime
        .install_child(parent, "child", declaration)
        .unwrap();
    let Some(Step::Load {
        activation,
        bindings,
        ..
    }) = host.runtime.next_step(host.now).unwrap()
    else {
        panic!("the child loads");
    };
    host.runtime
        .finish_load(activation, Ok(()), host.now)
        .unwrap();
    let provider = bindings[0].generation.activation();
    let from = host.names.get(&provider).cloned();
    let packages = host.declarations.keys().copied();
    let from = from.and_then(|from| packages.into_iter().find(|package| *package == from));
    (activation, from)
}

/// What a child asks for is not among what its entry declares.
#[test]
fn a_child_stays_in_the_realms_and_limits_of_its_entry() {
    let mut host = Host::new();
    host.package("native", &[], &["spawner"])
        .package("container", &[], &["spawner"])
        .package("user", &[], &[]);
    let mut user = plugin("user");
    let layer = Layer(BTreeMap::from([(
        "methods".to_owned(),
        ["wait".to_owned()].into(),
    )]));
    user.narrow.insert("spawner".to_owned(), vec![layer]);
    let inside = Entry::group("infra", vec![plugin("container"), user]);
    let inside = isolated(inside, "spawner", None);
    host.compose(&[plugin("native"), inside]);
    let named = |host: &Host, package: &str| {
        let mut names = host.names.iter();
        *names.find(|(_, name)| *name == package).unwrap().0
    };
    let user = named(&host, "user");
    let (first, from) = child(&mut host, user);
    assert_eq!(from, Some("container"));
    let (second, from) = child(&mut host, first);
    assert_eq!(from, Some("container"));
    let permits = |host: &Host, of: ActivationId, method: &str| {
        let narrowing = host.runtime.narrowing(of, "spawner");
        narrowing.permits("methods", |allowed| allowed == method)
    };
    for of in [user, first, second] {
        assert_eq!(host.runtime.owner(of), Some("infra/user"));
        assert!(permits(&host, of, "wait") && !permits(&host, of, "spawn"));
    }
    let name = host.runtime.entry_name(second);
    assert_eq!(name.as_deref(), Some("infra/user.child.child"));

    // An entry that leaves cleans up within the same limits.
    let next = host.preflight(&[plugin("native")]).unwrap();
    host.runtime.reconcile(next).unwrap();
    for of in [user, first, second] {
        assert!(
            !permits(&host, of, "spawn"),
            "leaving, and free to do anything"
        );
    }
}

#[test]
fn an_activation_that_is_undone_acquires_nothing_new() {
    let mut host = Host::new();
    host.package("models", &[], &[]);
    host.slow.insert("models");
    host.compose(&[plugin("models")]);
    let failed = host.pending.remove("models").unwrap();
    host.runtime
        .finish_load(failed, Err(INIT_ERROR.to_owned()), host.now)
        .unwrap();
    let step = host.runtime.next_step(host.now).unwrap();
    assert!(matches!(step, Some(Step::Invert { .. })), "{step:?}");
    let ended = Err(RuntimeError::ActivationEnded);
    assert_eq!(host.runtime.check(failed), ended);
    let effect = host.runtime.add_effect(failed, EffectKind::Inverse);
    assert_eq!(effect.map(drop), ended);
    let child = host
        .runtime
        .install_child(failed, "child", Declaration::default());
    assert_eq!(child.map(drop), ended);
}

#[test]
fn includes_expand_into_groups_and_report_cycles() {
    let include = |id: &str, source: &str| -> Plugin {
        Entry::new(
            id,
            Body::Include {
                source: source.to_owned(),
                selectors: vec![],
            },
        )
    };
    let expanded = expand(vec![include("work", "work.luau")], &mut |_| {
        Ok::<_, String>(vec![plugin("log")])
    })
    .unwrap();
    let patched = apply(
        expanded,
        vec![Patch::Configure {
            entry: "work/log".to_owned(),
            config: 7,
        }],
    )
    .unwrap();
    let mut host = Host::new();
    host.package("log", &[], &[]);
    host.compose(&patched);
    assert_eq!(host.runtime.composition().entries()[0].config, 7);

    let cycle = expand(vec![include("a", "a.luau")], &mut |source| {
        let other = if source == "a.luau" {
            "b.luau"
        } else {
            "a.luau"
        };
        Ok::<_, String>(vec![include("next", other)])
    });
    let names = ["a.luau", "b.luau", "a.luau"].map(str::to_owned);
    assert_eq!(cycle, Err(IncludeError::Cycle(names.into())));
}

#[test]
fn a_changed_module_reaches_only_its_importers() {
    let mut modules = ModuleGraph::default();
    modules.record("spawner", "paths");
    modules.record("paths", "strings");
    modules.record("routing", "strings");
    modules.record("strings", "paths");
    let affected = |changed| Vec::from_iter(modules.affected([changed]));
    assert_eq!(affected("spawner"), ["spawner"]);
    assert_eq!(
        affected("strings"),
        ["paths", "routing", "spawner", "strings"]
    );
}

#[test]
fn shutdown_stops_everything_in_order() {
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("uptime", &["clock"], &[]);
    host.compose(&[plugin("clock"), plugin("uptime")]);
    host.runtime.shutdown().unwrap();
    assert_eq!(order(&host.settle()), ["uptime", "clock"]);
    assert!(host.runtime.is_empty());
}

#[test]
fn a_load_cannot_finish_while_its_rollback_drains() {
    let mut host = Host::new();
    host.package("models", &[], &["models"]);
    host.slow.insert("models");
    host.drains.insert("models");
    host.compose(&[plugin("models")]);
    let activation = host.pending.remove("models").unwrap();
    assert_eq!(host.compose(&[]), ["cancel models", "drain models"]);
    assert_eq!(
        host.runtime.finish_load(activation, Ok(()), host.now),
        Err(RuntimeError::ActivationEnded)
    );
    let (activation, effect) = host.draining.pop().unwrap();
    host.runtime
        .finish_effect(activation, effect, Ok(()))
        .unwrap();
    assert_eq!(order(&host.settle()), ["models"]);
}

#[test]
fn a_private_realm_survives_a_new_group_beside_it() {
    let mut host = Host::new();
    host.package("container", &[], &["spawner"])
        .package("other", &[], &["spawner"]);
    let private = |id, package| isolated(Entry::group(id, vec![plugin(package)]), "spawner", None);
    host.compose(&[private("infra", "container")]);
    let log = host.compose(&[private("extra", "other"), private("infra", "container")]);
    assert_eq!(log, ["load other"]);
}

/// Consumers of a broker depend on it, not on what is registered with it.
#[test]
fn a_broker_survives_provider_churn() {
    let mut host = Host::new();
    host.package("nodes", &[], &["nodes"])
        .package("link", &["nodes"], &[])
        .package("list", &["nodes"], &[]);
    host.compose(&[plugin("nodes"), plugin("list")]);
    for _ in 0..3 {
        let joined = host.compose(&[plugin("nodes"), plugin("list"), plugin("link")]);
        assert_eq!(joined, ["load link"]);
        let left = host.compose(&[plugin("nodes"), plugin("list")]);
        assert_eq!(order(&left), ["link"]);
    }
}

#[test]
fn an_entry_that_moves_between_groups_takes_its_bindings_along() {
    let mut host = Host::new();
    host.package("native", &[], &["spawner"])
        .package("container", &[], &["spawner"])
        .package("audit", &["spawner"], &[]);
    let groups = |inside: Vec<Plugin>, outside: Vec<Plugin>| {
        let mut private = vec![plugin("container")];
        private.extend(inside);
        [
            plugin("native"),
            isolated(Entry::group("infra", private), "spawner", None),
            Entry::group("tools", outside),
        ]
    };
    let bound = |host: &Host, entry: &str| {
        let instance = host.runtime.entry_state(entry).unwrap().instance;
        host.runtime.spec_of(instance).unwrap().requires[0].clone()
    };
    host.compose(&groups(vec![], vec![plugin("audit")]));
    let outer = bound(&host, "tools/audit");
    let log = host.compose(&groups(vec![plugin("audit")], vec![]));
    assert_eq!(order(&log), ["audit", "load audit"]);
    assert!(host.runtime.entry_state("tools/audit").is_err());
    let inner = bound(&host, "infra/audit");
    assert_ne!(inner.realm, outer.realm);
    assert_eq!(
        host.runtime.composition().describe_realm(&inner.realm),
        "the private realm of 'infra'"
    );
}

#[test]
fn a_refused_entry_stays_out_without_stopping_the_rest() {
    const WHY: &str = "not granted";
    let mut host = Host::new();
    host.package("clock", &[], &["clock"])
        .package("audit", &["clock"], &["audit"]);
    let entries = [plugin("clock"), plugin("audit")];
    host.compose(&entries);
    host.declarations.get_mut("audit").unwrap().refused = Some(WHY.to_owned());
    assert_eq!(order(&host.compose(&entries)), ["audit"]);
    assert_eq!(host.state("clock"), LifecycleState::Active);
    let idle = &host.runtime.composition().idle()[0];
    assert_eq!(idle.reason, IdleReason::Refused(WHY.to_owned()));
    let refused = host.runtime.resolve(&contract("audit"), None).unwrap_err();
    assert!(refused.to_string().contains(WHY), "{refused}");
    let statuses = host.runtime.entries();
    assert_eq!(statuses[0].state, None);
    assert_eq!(statuses[0].diagnostic.as_deref(), Some(WHY));
}

#[test]
fn a_fallback_keeps_its_own_declaration() {
    let mut host = Host::new();
    host.package("native", &[], &["spawner"])
        .package("fancy", &["clock"], &["spawner"])
        .package("clock", &[], &["clock"]);
    let replaced = apply(
        vec![plugin("clock"), Entry::plugin("spawner", "native", 0)],
        vec![Patch::Replace {
            entry: "spawner".to_owned(),
            package: "fancy",
            config: 0,
        }],
    )
    .unwrap();
    host.broken_inverse.insert("fancy");
    host.compose(&replaced);
    // Without its clock the replacement stops, and its broken inverse quarantines it.
    host.compose(&replaced[1..]);
    host.runtime.force_release("spawner").unwrap();
    host.settle();
    assert_eq!(host.serving("spawner", None), Some("native"));
}

#[test]
fn a_quarantined_entry_can_be_released_after_it_left_the_composition() {
    let mut host = Host::new();
    host.package("container", &[], &["spawner"])
        .package("native", &[], &["spawner"]);
    host.broken_inverse.insert("container");
    host.compose(&[plugin("container")]);
    host.compose(&[plugin("native")]);
    assert_eq!(host.serving("spawner", None), None);
    assert!(host.runtime.stuck().contains("container"));
    host.runtime.force_release("container").unwrap();
    host.settle();
    assert_eq!(host.serving("spawner", None), Some("native"));
    assert!(host.runtime.force_release("container").is_err());
}
