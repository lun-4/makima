use makima_domain::LockExt;
use std::{
    sync::{Arc, Barrier, mpsc},
    thread,
};

use test_case::test_case;

use super::{WorkAdmission, WorkLedger};
use crate::{
    AgentId,
    manager::{AgentLimits, ManagerError},
};
use makima_storage::checkpoint::CheckpointPublication;

#[test_case(false; "pending")]
#[test_case(true; "claimed")]
fn incarnation_replacement_fences_registered_publications(claimed: bool) {
    let ledger = ledger(SATURATED_ACTIVE_LIMIT, SATURATED_CHILD_LIMIT);
    let agent_id = AgentId::generate();
    let original = ledger.register(agent_id, None, INCARNATION, true);
    let publication = CheckpointPublication::default();
    let _registration = original.register_publication(&publication).unwrap();
    if claimed {
        assert!(publication.try_publish());
    }
    let current = ledger.bind_incarnation(agent_id, NEXT_INCARNATION).unwrap();
    assert_eq!(publication.is_cancelled(), !claimed);
    let stale = CheckpointPublication::default();
    assert!(original.register_publication(&stale).is_err());
    let next = CheckpointPublication::default();
    let registration = current.register_publication(&next).unwrap();
    assert!(!next.is_cancelled());
    drop(registration);
    assert!(next.is_cancelled());
}

const INCARNATION: u64 = 1;
const NEXT_INCARNATION: u64 = INCARNATION + 1;
const SATURATED_ACTIVE_LIMIT: usize = 64;
const SATURATED_CHILD_LIMIT: usize = SATURATED_ACTIVE_LIMIT - 1;
const SEQUENTIAL_CHILDREN: usize = 33;

fn ledger(active: usize, children: usize) -> Arc<WorkLedger> {
    WorkLedger::new(AgentLimits {
        max_active_agents: active,
        max_children_per_agent: children,
        ..AgentLimits::default()
    })
}

fn register(ledger: &Arc<WorkLedger>, parent: Option<AgentId>) -> WorkAdmission {
    ledger.register(AgentId::generate(), parent, INCARNATION, true)
}

#[test_case(false; "global_last_slot")]
#[test_case(true; "last_child_slot")]
fn concurrent_admission_cannot_overbook_last_slot(child_limit: bool) {
    let ledger = ledger(if child_limit { 3 } else { 2 }, 1);
    let root = register(&ledger, None);
    let root_hold = root.try_reserve().unwrap();
    let first = register(&ledger, Some(root.agent_id()));
    let second = register(&ledger, Some(root.agent_id()));
    let start = Arc::new(Barrier::new(3));
    let release = Arc::new(Barrier::new(3));
    let (sender, receiver) = mpsc::channel();
    thread::scope(|scope| {
        for admission in [first, second] {
            let start = Arc::clone(&start);
            let release = Arc::clone(&release);
            let sender = sender.clone();
            scope.spawn(move || {
                start.wait();
                let reservation = admission.try_reserve();
                sender.send(reservation.as_ref().err().cloned()).unwrap();
                release.wait();
                drop(reservation);
            });
        }
        start.wait();
        let outcomes = [receiver.recv().unwrap(), receiver.recv().unwrap()];
        let expected = if child_limit {
            ManagerError::ChildLimit {
                parent_id: root.agent_id(),
                max: 1,
            }
        } else {
            ManagerError::ActiveAgentLimit { max: 2 }
        };
        let active_agents = ledger.active_agents();
        let active_children = ledger.active_children(root.agent_id());
        release.wait();
        assert_eq!(outcomes.iter().filter(|result| result.is_none()).count(), 1);
        assert_eq!(
            outcomes.into_iter().flatten().collect::<Vec<_>>(),
            [expected]
        );
        assert_eq!(active_agents, 2);
        assert_eq!(active_children, 1);
    });
    drop(root_hold);
    assert_eq!(ledger.active_agents(), 0);
    assert_eq!(ledger.active_children(root.agent_id()), 0);
}

#[test]
fn same_agent_queue_and_clones_hold_one_slot_until_last_reference() {
    let ledger = ledger(1, 1);
    let agent = register(&ledger, None);
    let first = agent.try_reserve().unwrap();
    let second = agent.clone().try_reserve().unwrap();
    let clone = first.clone();
    let waiting = register(&ledger, None);
    let expected = ManagerError::ActiveAgentLimit { max: 1 };
    drop(first);
    drop(second);
    assert_eq!(waiting.try_reserve().unwrap_err(), expected);
    assert_eq!(ledger.active_agents(), 1);
    drop(clone);
    let next = waiting.try_reserve().unwrap();
    assert_eq!(ledger.active_agents(), 1);
    drop(next);
    assert_eq!(ledger.active_agents(), 0);
}

#[test]
fn suspended_root_and_63_children_exhaust_capacity() {
    let ledger = ledger(SATURATED_ACTIVE_LIMIT, SATURATED_CHILD_LIMIT);
    let root = register(&ledger, None);
    let suspended_root = root.try_reserve().unwrap();
    let children: Vec<_> = (0..SATURATED_CHILD_LIMIT)
        .map(|_| {
            register(&ledger, Some(root.agent_id()))
                .try_reserve_reporting(true)
                .unwrap()
        })
        .collect();
    let extra = register(&ledger, Some(root.agent_id()));
    assert_eq!(ledger.active_agents(), SATURATED_ACTIVE_LIMIT);
    assert_eq!(
        ledger.active_children(root.agent_id()),
        SATURATED_CHILD_LIMIT
    );
    assert_eq!(
        extra.try_reserve().unwrap_err(),
        ManagerError::ActiveAgentLimit {
            max: SATURATED_ACTIVE_LIMIT,
        }
    );
    drop(suspended_root);
    assert_eq!(ledger.active_agents(), SATURATED_ACTIVE_LIMIT);
    drop(children);
    assert_eq!(ledger.active_agents(), 0);
    assert_eq!(ledger.active_children(root.agent_id()), 0);
}

#[test]
fn sequential_distinct_children_do_not_consume_idle_retention_capacity() {
    let ledger = ledger(2, 1);
    let root = register(&ledger, None);
    let root_hold = root.try_reserve().unwrap();
    let children: Vec<_> = (0..SEQUENTIAL_CHILDREN)
        .map(|_| register(&ledger, Some(root.agent_id())))
        .collect();
    for child in &children {
        let reservation = child.try_reserve_reporting(true).unwrap();
        assert_eq!(ledger.active_agents(), 2);
        assert_eq!(ledger.active_children(root.agent_id()), 1);
        drop(reservation);
        assert_eq!(ledger.active_agents(), 1);
    }
    assert_eq!(
        ledger.state.lock_unpoisoned().agents.len(),
        SEQUENTIAL_CHILDREN + 1
    );
    drop(root_hold);
    assert_eq!(ledger.active_agents(), 0);
}

#[test_case(false; "active_limit")]
#[test_case(true; "child_limit")]
fn failed_reporting_reservation_is_atomic(child_limit: bool) {
    let ledger = ledger(if child_limit { 4 } else { 2 }, 1);
    let root = register(&ledger, None);
    let root_hold = root.try_reserve().unwrap();
    let sibling = register(&ledger, Some(root.agent_id()));
    let sibling_hold = sibling.try_reserve().unwrap();
    let parent = register(&ledger, Some(root.agent_id()));
    let child = register(&ledger, Some(parent.agent_id()));
    let expected = if child_limit {
        ManagerError::ChildLimit {
            parent_id: root.agent_id(),
            max: 1,
        }
    } else {
        ManagerError::ActiveAgentLimit { max: 2 }
    };
    assert_eq!(child.try_reserve_reporting(true).unwrap_err(), expected);
    assert_eq!(ledger.active_agents(), 2);
    assert_eq!(ledger.active_children(root.agent_id()), 1);
    assert_eq!(ledger.active_children(parent.agent_id()), 0);
    drop(sibling_hold);
    if child_limit {
        let work = child.try_reserve_reporting(true).unwrap();
        assert_eq!(ledger.active_agents(), 3);
        drop(work);
    }
    drop(root_hold);
    assert_eq!(ledger.active_agents(), 0);
}

#[test]
fn stale_handle_and_closed_root_cannot_admit_new_work() {
    let ledger = ledger(1, 1);
    let root = register(&ledger, None);
    let admitted = root.try_reserve().unwrap();
    let rebound = ledger
        .bind_incarnation(root.agent_id(), NEXT_INCARNATION)
        .unwrap();
    assert_eq!(
        root.try_reserve().unwrap_err(),
        ManagerError::StaleIncarnation(root.agent_id())
    );
    ledger.set_open(root.agent_id(), false).unwrap();
    assert_eq!(
        rebound.try_reserve().unwrap_err(),
        ManagerError::NonLiveAgent(root.agent_id())
    );
    drop(admitted);
    assert_eq!(ledger.active_agents(), 0);
    ledger.set_open(root.agent_id(), true).unwrap();
    let next = rebound.try_reserve().unwrap();
    ledger.remove(root.agent_id()).unwrap();
    assert_eq!(
        rebound.try_reserve().unwrap_err(),
        ManagerError::UnknownAgent(root.agent_id())
    );
    assert_eq!(ledger.active_agents(), 1);
    drop(next);
    assert_eq!(ledger.active_agents(), 0);
}

#[test]
fn activation_binding_does_not_open_admission() {
    let ledger = ledger(1, 1);
    let id = AgentId::generate();
    let dormant = ledger.register(id, None, INCARNATION, false);
    let bound = ledger.bind_incarnation(id, NEXT_INCARNATION).unwrap();
    assert_eq!(
        dormant.try_reserve().unwrap_err(),
        ManagerError::StaleIncarnation(id)
    );
    assert_eq!(
        bound.try_reserve().unwrap_err(),
        ManagerError::NonLiveAgent(id)
    );
    ledger.set_open(id, true).unwrap();
    let reservation = bound.try_reserve().unwrap();
    assert_eq!(reservation.agent_id(), id);
}

#[test]
fn report_transfer_reuses_reserved_capacity_and_holds_sender() {
    let ledger = ledger(3, 1);
    let root = register(&ledger, None);
    let parent = register(&ledger, Some(root.agent_id()));
    let child = register(&ledger, Some(parent.agent_id()));
    let mut work = child.try_reserve_reporting(true).unwrap();
    ledger.set_open(root.agent_id(), false).unwrap();
    ledger.set_open(parent.agent_id(), false).unwrap();
    let mut report = work.take_report().unwrap();
    assert!(work.take_report().is_none());
    assert_eq!(report.agent_id(), parent.agent_id());
    drop(work);
    assert_eq!(ledger.active_agents(), 3);
    let queued = report.clone();
    let next_report = report.take_report().unwrap();
    drop(report);
    assert_eq!(ledger.active_agents(), 3);
    drop(queued);
    assert_eq!(ledger.active_agents(), 2);
    assert_eq!(next_report.agent_id(), root.agent_id());
    drop(next_report);
    assert_eq!(ledger.active_agents(), 0);
}

#[test]
fn reporting_policy_stops_ancestor_reservation() {
    let ledger = ledger(2, 1);
    let root = register(&ledger, None);
    let parent = register(&ledger, Some(root.agent_id()));
    let child = register(&ledger, Some(parent.agent_id()));
    ledger.set_reporting(parent.agent_id(), false).unwrap();
    ledger.set_open(root.agent_id(), false).unwrap();
    let mut work = child.try_reserve_reporting(true).unwrap();
    let mut report = work.take_report().unwrap();
    assert!(report.take_report().is_none());
    assert_eq!(ledger.active_agents(), 2);
    drop(work);
    drop(report);
    assert_eq!(ledger.active_agents(), 0);
}

#[test]
fn freeze_idle_rolls_back_without_overwriting_newer_binding() {
    let ledger = ledger(2, 1);
    let root = register(&ledger, None);
    let work = root.try_reserve().unwrap();
    assert!(ledger.is_busy(root.agent_id()));
    assert!(
        matches!(ledger.freeze_if_idle(root.agent_id()), Err(ManagerError::BusySubtree(id)) if id == root.agent_id())
    );
    drop(work);
    let freeze = ledger.freeze_if_idle(root.agent_id()).unwrap();
    assert_eq!(
        root.try_reserve().unwrap_err(),
        ManagerError::NonLiveAgent(root.agent_id())
    );
    let child = register(&ledger, Some(root.agent_id()));
    assert_eq!(
        child.try_reserve_reporting(true).unwrap_err(),
        ManagerError::NonLiveAgent(root.agent_id())
    );
    drop(freeze);
    let work = root.try_reserve().unwrap();
    drop(work);
    let freeze = ledger.freeze_if_idle(root.agent_id()).unwrap();
    let rebound = ledger
        .bind_incarnation(root.agent_id(), NEXT_INCARNATION)
        .unwrap();
    drop(freeze);
    assert_eq!(
        rebound.try_reserve().unwrap_err(),
        ManagerError::NonLiveAgent(root.agent_id())
    );
    assert_eq!(
        root.set_open(true).unwrap_err(),
        ManagerError::StaleIncarnation(root.agent_id())
    );
    assert_eq!(
        root.set_reporting(false).unwrap_err(),
        ManagerError::StaleIncarnation(root.agent_id())
    );
    rebound.set_open(true).unwrap();
    let freeze = ledger.freeze_if_idle(root.agent_id()).unwrap();
    freeze.commit();
    assert_eq!(
        rebound.try_reserve().unwrap_err(),
        ManagerError::NonLiveAgent(root.agent_id())
    );
}

#[test]
fn dormant_parent_accepts_reserved_reports_without_source_admission() {
    let ledger = ledger(2, 1);
    let root = register(&ledger, None);
    let child = register(&ledger, Some(root.agent_id()));
    root.set_open(false).unwrap();
    root.set_reporting(false).unwrap();
    let mut work = child.try_reserve_reporting(true).unwrap();
    assert_eq!(ledger.active_agents(), 2);
    assert_eq!(
        root.try_reserve().unwrap_err(),
        ManagerError::NonLiveAgent(root.agent_id())
    );
    let delivery = work.take_report().unwrap();
    drop(work);
    assert!(ledger.is_busy(child.agent_id()));
    drop(delivery);
    assert!(!ledger.is_busy(child.agent_id()));
}

#[test]
fn restored_delivery_holds_over_limit_block_only_new_distinct_agents() {
    let ledger = ledger(1, 1);
    let root_id = AgentId::generate();
    let child_id = AgentId::generate();
    let root = ledger.register(root_id, None, INCARNATION, false);
    let child = ledger.register(child_id, Some(root_id), INCARNATION, false);
    let sibling = register(&ledger, Some(root_id));
    let other = register(&ledger, None);
    let mut restored = ledger.restore_hold(child_id).unwrap();
    let second_restore = ledger.restore_hold(sibling.agent_id()).unwrap();
    assert_eq!(ledger.active_agents(), 3);
    assert_eq!(ledger.active_children(root_id), 2);
    ledger.set_open(child_id, true).unwrap();
    let queued = child.try_reserve().unwrap();
    assert_eq!(
        other.try_reserve().unwrap_err(),
        ManagerError::ActiveAgentLimit { max: 1 }
    );
    assert_eq!(
        root.try_reserve().unwrap_err(),
        ManagerError::NonLiveAgent(root_id)
    );
    let delivery = restored.take_report().unwrap();
    drop(restored);
    drop(second_restore);
    drop(queued);
    assert_eq!(ledger.active_agents(), 2);
    drop(delivery);
    assert_eq!(ledger.active_agents(), 0);
    assert_eq!(ledger.active_children(root_id), 0);
    assert!(other.try_reserve().is_ok());
}
