//! Example tests for what the model in `model_tests` does not observe: error variants,
//! diagnostics, binding currency, retry policy, and quarantine.

#![expect(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "graph tests construct valid descriptors and assert current actions before unwrapping results"
)]

use pretty_assertions::assert_eq;

use super::*;
use crate::lifecycle::{Allocation, Phase};

/// Returns the stage and allocation for an instance's live phase.
pub(super) fn live_allocation(graph: &Graph, instance: InstanceId) -> Option<(Stage, &Allocation)> {
    match &graph.node(instance).ok()?.phase {
        Phase::Live { stage, allocation } => Some((*stage, allocation)),
        Phase::Inactive | Phase::Failed { .. } | Phase::Quarantined => None,
    }
}

fn key(name: &str, schema: u32) -> Slot {
    ContractKey::new(name, schema).into()
}

fn root(graph: &mut Graph, required: &[Slot], provided: &[Slot]) -> InstanceId {
    graph
        .install(required.to_vec(), provided.to_vec(), None)
        .unwrap()
}

fn begin_load(graph: &mut Graph, instance: InstanceId) -> ActivationId {
    match graph.next_action() {
        Some(Action::BeginLoad {
            instance: actual,
            activation,
            ..
        }) if actual == instance => activation,
        other => panic!("expected a load action for {instance}, got {other:?}"),
    }
}

fn load(graph: &mut Graph, instance: InstanceId) -> ActivationId {
    let activation = begin_load(graph, instance);
    assert!(matches!(
        graph.complete_load(instance, activation, LoadOutcome::Success),
        Ok(LoadResolution::Published(_))
    ));
    activation
}

fn fail(graph: &mut Graph, instance: InstanceId) {
    let activation = begin_load(graph, instance);
    graph
        .complete_load(instance, activation, LoadOutcome::Failed)
        .unwrap();
}

fn unload(graph: &mut Graph, instance: InstanceId, success: bool) {
    let Some(Action::BeginUnload {
        instance: actual,
        activation,
    }) = graph.next_action()
    else {
        panic!("expected an unload action for {instance}");
    };
    assert_eq!(actual, instance);
    graph
        .complete_unload(instance, activation, success)
        .expect("unload action should be current");
}

fn kinds(graph: &mut Graph) -> Vec<DiagnosticKind> {
    graph
        .take_diagnostics()
        .into_iter()
        .map(|diagnostic| diagnostic.kind)
        .collect()
}

#[test]
fn a_provider_reload_makes_old_bindings_stale() {
    let mut graph = Graph::new();
    let provider = root(&mut graph, &[], &[key("service", 1)]);
    let consumer = root(&mut graph, &[key("service", 1)], &[]);
    graph.request(Intent::Enable(provider)).unwrap();
    graph.request(Intent::Enable(consumer)).unwrap();
    load(&mut graph, provider);
    load(&mut graph, consumer);
    let first = live_allocation(&graph, consumer).unwrap().1.bindings[0].clone();
    assert!(graph.binding_is_current(&first));
    graph.request(Intent::Reload(provider)).unwrap();
    unload(&mut graph, consumer, true);
    unload(&mut graph, provider, true);
    load(&mut graph, provider);
    load(&mut graph, consumer);
    let second = &live_allocation(&graph, consumer).unwrap().1.bindings[0];
    assert_ne!(first.generation, second.generation);
    assert!(graph.binding_is_current(second));
    assert!(!graph.binding_is_current(&first));
}

#[test]
fn an_enabled_provider_reserves_its_keys_until_disabled() {
    let mut graph = Graph::new();
    assert_eq!(
        graph.install(vec![], vec![key("service", 1), key("service", 1)], None),
        Err(GraphError::DuplicateProvided {
            key: key("service", 1)
        })
    );
    let first = root(&mut graph, &[], &[key("service", 1)]);
    let second = root(&mut graph, &[], &[key("service", 1)]);
    graph.request(Intent::Enable(first)).unwrap();
    assert_eq!(
        graph.request(Intent::Enable(second)),
        Err(GraphError::ContractConflict {
            key: key("service", 1),
            owner: first,
        })
    );
    fail(&mut graph, first);
    graph.request(Intent::Disable(first)).unwrap();
    graph.request(Intent::Enable(second)).unwrap();
    load(&mut graph, second);
}

#[test]
fn a_failed_load_retries_on_a_changed_environment_or_an_explicit_enable() {
    let mut graph = Graph::new();
    let provider = root(&mut graph, &[], &[key("service", 1)]);
    let consumer = root(&mut graph, &[key("service", 1)], &[]);
    graph.request(Intent::Enable(provider)).unwrap();
    graph.request(Intent::Enable(consumer)).unwrap();
    load(&mut graph, provider);
    fail(&mut graph, consumer);
    assert_eq!(graph.state(consumer).unwrap(), LifecycleState::Failed);
    assert!(
        graph.next_action().is_none(),
        "retried against the same view"
    );
    graph.request(Intent::Reload(provider)).unwrap();
    unload(&mut graph, provider, true);
    load(&mut graph, provider);
    fail(&mut graph, consumer);
    assert!(graph.next_action().is_none());
    graph.request(Intent::Enable(consumer)).unwrap();
    load(&mut graph, consumer);
}

#[test]
fn blocked_consumers_report_why_once() {
    let mut graph = Graph::new();
    let consumer = root(&mut graph, &[key("service", 2)], &[]);
    graph.request(Intent::Enable(consumer)).unwrap();
    assert!(graph.next_action().is_none());
    let missing = kinds(&mut graph);
    assert_eq!(
        missing,
        vec![DiagnosticKind::MissingProvider {
            required: key("service", 2)
        }]
    );
    assert_eq!(missing[0].severity(), Severity::Waiting);
    let wrong = root(&mut graph, &[], &[key("service", 1)]);
    graph.request(Intent::Enable(consumer)).unwrap();
    assert!(graph.next_action().is_none());
    let mismatch = kinds(&mut graph);
    assert_eq!(
        mismatch,
        vec![DiagnosticKind::SchemaMismatch {
            required: key("service", 2),
            provided: key("service", 1),
            provider: wrong,
        }]
    );
    assert_eq!(mismatch[0].severity(), Severity::Error);
    let right = root(&mut graph, &[], &[key("service", 2)]);
    assert!(graph.next_action().is_none());
    assert_eq!(
        kinds(&mut graph),
        vec![DiagnosticKind::ProviderDisabled {
            required: key("service", 2),
            provider: right,
        }]
    );

    let mut graph = Graph::new();
    let first = root(&mut graph, &[key("second", 1)], &[key("first", 1)]);
    let second = root(&mut graph, &[key("first", 1)], &[key("second", 1)]);
    graph.request(Intent::Enable(first)).unwrap();
    graph.request(Intent::Enable(second)).unwrap();
    assert!(graph.next_action().is_none());
    assert!(graph.next_action().is_none());
    let cycle = DiagnosticKind::DependencyCycle {
        instances: vec![first, second, first],
    };
    assert_eq!(
        kinds(&mut graph),
        vec![cycle.clone(), cycle],
        "each member reports the cycle once"
    );
}

#[test]
fn a_cleanup_failure_quarantines_the_instance_and_its_contracts() {
    let mut graph = Graph::new();
    let provider = root(&mut graph, &[], &[key("service", 1)]);
    graph.request(Intent::Enable(provider)).unwrap();
    let activation = load(&mut graph, provider);
    graph.mark_cleanup_failed(provider, activation).unwrap();
    assert_eq!(
        graph.request(Intent::Reload(provider)),
        Err(GraphError::Quarantined(provider))
    );
    graph.request(Intent::Disable(provider)).unwrap();
    unload(&mut graph, provider, true);
    assert_eq!(graph.state(provider).unwrap(), LifecycleState::Quarantined);
    assert_eq!(
        graph.request(Intent::Enable(provider)),
        Err(GraphError::Quarantined(provider))
    );
    let replacement = root(&mut graph, &[], &[key("service", 1)]);
    assert_eq!(
        graph.request(Intent::Enable(replacement)),
        Err(GraphError::ContractQuarantined {
            key: key("service", 1),
            owner: provider,
        })
    );
    let consumer = root(&mut graph, &[key("service", 1)], &[]);
    graph.request(Intent::Enable(consumer)).unwrap();
    assert!(graph.next_action().is_none());
    assert_eq!(
        kinds(&mut graph),
        vec![DiagnosticKind::ProviderQuarantined {
            required: key("service", 1),
            provider,
        }]
    );
}

#[test]
fn a_rollback_failure_quarantines_the_loading_instance() {
    let mut graph = Graph::new();
    let instance = root(&mut graph, &[], &[key("service", 1)]);
    graph.request(Intent::Enable(instance)).unwrap();
    let activation = begin_load(&mut graph, instance);
    graph.mark_cleanup_failed(instance, activation).unwrap();
    assert!(!graph.activation_is_valid(instance, activation).unwrap());
    assert_eq!(
        graph.complete_load(instance, activation, LoadOutcome::Success),
        Ok(LoadResolution::Rejected)
    );
    assert_eq!(
        graph.complete_load(instance, activation, LoadOutcome::Failed),
        Ok(LoadResolution::Ended(LifecycleState::Quarantined))
    );
}

#[test]
fn a_disposed_parent_retires_its_children_permanently() {
    let mut graph = Graph::new();
    let parent = root(&mut graph, &[], &[]);
    graph.request(Intent::Enable(parent)).unwrap();
    load(&mut graph, parent);
    let child = graph.install(vec![], vec![], Some(parent)).unwrap();
    graph.request(Intent::Enable(child)).unwrap();
    load(&mut graph, child);
    graph.request(Intent::Dispose(parent)).unwrap();
    assert_eq!(
        graph.request(Intent::Enable(child)),
        Err(GraphError::Retired(child))
    );
    assert_eq!(
        graph.install(vec![], vec![], Some(parent)),
        Err(GraphError::Retired(parent))
    );
    unload(&mut graph, child, true);
    unload(&mut graph, parent, true);
    assert!(graph.state(child).is_err() && graph.state(parent).is_err());
}

fn active_pair(graph: &mut Graph) -> (InstanceId, InstanceId, ActivationId) {
    let provider = root(graph, &[], &[key("service", 1)]);
    let consumer = root(graph, &[key("service", 1)], &[]);
    graph.request(Intent::Enable(provider)).unwrap();
    graph.request(Intent::Enable(consumer)).unwrap();
    load(graph, provider);
    let activation = load(graph, consumer);
    (provider, consumer, activation)
}

fn overlap(old: InstanceId, new: InstanceId) -> Intent {
    Intent::Replace {
        old,
        new,
        overlap: true,
    }
}

#[test]
fn a_replacement_moves_consumers_before_the_old_provider_stops() {
    let mut graph = Graph::new();
    let (old, consumer, consumer_activation) = active_pair(&mut graph);
    let new = root(&mut graph, &[], &[key("service", 1)]);
    graph.request(overlap(old, new)).unwrap();
    assert_eq!(
        graph.request(Intent::Reload(old)),
        Err(GraphError::BeingReplaced(old))
    );
    let activation = begin_load(&mut graph, new);
    let serving = |graph: &Graph| graph.active_provider(&key("service", 1)).unwrap().0;
    assert_eq!(serving(&graph), old);
    graph
        .complete_load(new, activation, LoadOutcome::Success)
        .unwrap();
    assert_eq!(serving(&graph), new);
    let Some(Action::Rebind {
        instance,
        activation,
        bindings,
    }) = graph.next_action()
    else {
        panic!("the consumer should rebind before anything unloads");
    };
    assert_eq!((instance, activation), (consumer, consumer_activation));
    assert_eq!(bindings[0].provider, new);
    assert_eq!(graph.state(old).unwrap(), LifecycleState::Active);
    unload(&mut graph, old, true);
    assert!(graph.next_action().is_none());
    assert_eq!(graph.state(consumer).unwrap(), LifecycleState::Active);
}

#[test]
fn a_failed_replacement_leaves_the_old_provider_serving() {
    let mut graph = Graph::new();
    let (old, consumer, _) = active_pair(&mut graph);
    let new = root(&mut graph, &[], &[key("service", 1)]);
    graph.request(overlap(old, new)).unwrap();
    fail(&mut graph, new);
    assert!(graph.next_action().is_none());
    assert_eq!(graph.state(old).unwrap(), LifecycleState::Active);
    assert_eq!(graph.state(consumer).unwrap(), LifecycleState::Active);
    assert!(!graph.intent(new).unwrap().enabled);
}

#[test]
fn a_replacement_without_overlap_stops_the_old_provider_first() {
    let mut graph = Graph::new();
    let (old, consumer, _) = active_pair(&mut graph);
    let new = root(&mut graph, &[], &[key("service", 1)]);
    graph
        .request(Intent::Replace {
            old,
            new,
            overlap: false,
        })
        .unwrap();
    unload(&mut graph, consumer, true);
    unload(&mut graph, old, true);
    load(&mut graph, new);
    load(&mut graph, consumer);
}

#[test]
fn a_provider_that_waits_for_its_consumers_to_stop_serves_nobody_new() {
    let mut graph = Graph::new();
    let (old, consumer, _) = active_pair(&mut graph);
    let new = root(&mut graph, &[], &[key("service", 1)]);
    let serving = |graph: &Graph| graph.active_provider(&key("service", 1)).map(|(id, _)| id);
    assert_eq!(serving(&graph), Some(old));
    graph
        .request(Intent::Replace {
            old,
            new,
            overlap: false,
        })
        .unwrap();
    assert_eq!(graph.state(old).unwrap(), LifecycleState::Active);
    assert_eq!(serving(&graph), None);
    unload(&mut graph, consumer, true);
    unload(&mut graph, old, true);
    load(&mut graph, new);
    assert_eq!(serving(&graph), Some(new));
}

#[test]
fn disabling_a_loading_instance_cancels_it_once_and_frees_its_provider() {
    let mut graph = Graph::new();
    let provider = root(&mut graph, &[], &[key("service", 1)]);
    let consumer = root(&mut graph, &[key("service", 1)], &[]);
    graph.request(Intent::Enable(provider)).unwrap();
    graph.request(Intent::Enable(consumer)).unwrap();
    load(&mut graph, provider);
    let activation = begin_load(&mut graph, consumer);
    graph.request(Intent::Disable(provider)).unwrap();
    assert_eq!(
        graph.next_action(),
        Some(Action::CancelLoad {
            instance: consumer,
            activation,
        })
    );
    assert!(graph.next_action().is_none());
    graph
        .complete_load(consumer, activation, LoadOutcome::Cancelled)
        .unwrap();
    unload(&mut graph, provider, true);
    assert_eq!(
        graph.complete_load(consumer, activation, LoadOutcome::Success),
        Err(GraphError::InvalidAction)
    );
}

#[test]
fn an_expired_load_is_cancelled_and_fails() {
    let mut graph = Graph::new();
    let instance = root(&mut graph, &[], &[]);
    graph.request(Intent::Enable(instance)).unwrap();
    let activation = begin_load(&mut graph, instance);
    graph.expire_load(instance, activation).unwrap();
    assert!(matches!(
        graph.next_action(),
        Some(Action::CancelLoad { .. })
    ));
    assert_eq!(
        graph.complete_load(instance, activation, LoadOutcome::Success),
        Ok(LoadResolution::Rejected)
    );
    assert_eq!(
        graph.complete_load(instance, activation, LoadOutcome::Cancelled),
        Ok(LoadResolution::Ended(LifecycleState::Failed))
    );
    assert_eq!(kinds(&mut graph), vec![DiagnosticKind::LoadTimedOut]);
    assert!(graph.next_action().is_none());
}

#[test]
fn a_force_released_instance_frees_its_contract_and_stays_disabled() {
    let mut graph = Graph::new();
    let stuck = root(&mut graph, &[], &[key("service", 1)]);
    assert_eq!(
        graph.request(Intent::ForceRelease(stuck)),
        Err(GraphError::NotQuarantined(stuck))
    );
    graph.request(Intent::Enable(stuck)).unwrap();
    load(&mut graph, stuck);
    graph.request(Intent::Disable(stuck)).unwrap();
    unload(&mut graph, stuck, false);
    let fallback = root(&mut graph, &[], &[key("service", 1)]);
    assert!(graph.request(Intent::Enable(fallback)).is_err());
    graph.request(Intent::ForceRelease(stuck)).unwrap();
    assert!(!graph.intent(stuck).unwrap().enabled);
    graph.request(Intent::Enable(fallback)).unwrap();
    load(&mut graph, fallback);
}

#[test]
fn realms_hold_separate_providers_and_never_fall_through() {
    let mut graph = Graph::new();
    let inner = Slot::new(
        Realm::Named("infra".to_owned()),
        ContractKey::new("service", 1),
    );
    let outer_provider = root(&mut graph, &[], &[key("service", 1)]);
    let inner_provider = root(&mut graph, &[], std::slice::from_ref(&inner));
    let consumer = root(&mut graph, std::slice::from_ref(&inner), &[]);
    graph.request(Intent::Enable(outer_provider)).unwrap();
    graph.request(Intent::Enable(consumer)).unwrap();
    load(&mut graph, outer_provider);
    assert!(graph.next_action().is_none());
    assert_eq!(
        kinds(&mut graph),
        vec![DiagnosticKind::ProviderDisabled {
            required: inner.clone(),
            provider: inner_provider,
        }]
    );
    graph.request(Intent::Enable(inner_provider)).unwrap();
    load(&mut graph, inner_provider);
    load(&mut graph, consumer);
    assert_eq!(graph.active_provider(&inner).unwrap().0, inner_provider);
    assert_eq!(
        graph.active_provider(&key("service", 1)).unwrap().0,
        outer_provider
    );
}

#[test]
fn a_successor_cannot_reload_while_its_predecessor_is_quarantined() {
    let mut graph = Graph::new();
    let (old, consumer, _) = active_pair(&mut graph);
    let new = root(&mut graph, &[], &[key("service", 1)]);
    graph.request(overlap(old, new)).unwrap();
    load(&mut graph, new);
    assert!(matches!(graph.next_action(), Some(Action::Rebind { .. })));
    unload(&mut graph, old, false);
    assert_eq!(
        graph.request(Intent::Reload(new)),
        Err(GraphError::ContractQuarantined {
            key: key("service", 1),
            owner: old,
        })
    );
    assert_eq!(graph.state(consumer).unwrap(), LifecycleState::Active);
    graph.request(Intent::ForceRelease(old)).unwrap();
    graph.request(Intent::Reload(new)).unwrap();
}

#[test]
fn a_successor_that_would_depend_on_itself_never_takes_over() {
    let mut graph = Graph::new();
    let (old, consumer, _) = active_pair(&mut graph);
    let middle = root(&mut graph, &[key("service", 1)], &[key("middle", 1)]);
    graph.request(Intent::Enable(middle)).unwrap();
    load(&mut graph, middle);
    let new = root(&mut graph, &[key("middle", 1)], &[key("service", 1)]);
    graph.request(overlap(old, new)).unwrap();
    assert!(graph.next_action().is_none());
    assert_eq!(
        kinds(&mut graph),
        vec![DiagnosticKind::DependencyCycle {
            instances: vec![middle, new, middle],
        }]
    );
    assert_eq!(graph.state(old).unwrap(), LifecycleState::Active);
    assert_eq!(graph.state(consumer).unwrap(), LifecycleState::Active);
}

#[test]
fn two_successors_in_flight_cannot_come_to_depend_on_each_other() {
    let mut graph = Graph::new();
    let first = root(&mut graph, &[], &[key("first", 1)]);
    let second = root(&mut graph, &[], &[key("second", 1)]);
    graph.request(Intent::Enable(first)).unwrap();
    graph.request(Intent::Enable(second)).unwrap();
    load(&mut graph, first);
    load(&mut graph, second);
    let new_first = root(&mut graph, &[key("second", 1)], &[key("first", 1)]);
    let new_second = root(&mut graph, &[key("first", 1)], &[key("second", 1)]);
    graph.request(overlap(first, new_first)).unwrap();
    graph.request(overlap(second, new_second)).unwrap();
    let activation = begin_load(&mut graph, new_first);
    assert!(
        graph.next_action().is_none(),
        "the second successor must not load into a cycle"
    );
    assert_eq!(
        kinds(&mut graph),
        vec![DiagnosticKind::DependencyCycle {
            instances: vec![new_first, new_second, new_first],
        }]
    );
    graph
        .complete_load(new_first, activation, LoadOutcome::Success)
        .unwrap();
    unload(&mut graph, first, true);
    assert!(graph.next_action().is_none());
    assert_eq!(graph.state(second).unwrap(), LifecycleState::Active);
}
