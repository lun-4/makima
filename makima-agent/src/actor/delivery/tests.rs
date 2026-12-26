use crate::SubmitWhen;
use makima_domain::ModelId;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Once};

use makima_providers::TokenUsage;
use makima_storage::StateDir;
use makima_storage::session_state::{
    SessionStateView, StoredCall, StoredCallResult, StoredCallStatus, StoredDeliveryOp,
};
use test_case::test_case;

use super::{ChildDelivery, DeliveryRejection, DeliveryStatus, admit_delivery};
use crate::actor::inbox::ActorTurnInbox;
use crate::actor::{
    ActorBackend, ActorCheckpoint, ActorEvent, ActorHistory, BackendResult, MAX_PENDING_DELIVERIES,
    MAX_PENDING_PREVIEW_BYTES, TurnAdmissionOptions, TurnContext, TurnOrigin, TurnProvenance,
    TurnResult, TurnTicket, WorkKind,
};
use crate::calls::{CallScope, ModelCall};
use crate::test_util::{HANG_GUARD, MockBackend, poll_until};
use crate::{
    AgentActorHandle, AgentId, AgentInput, CancelToken, History, TurnCancellationReason, TurnId,
    TurnOutcome,
};

const CHILD_TEXT: &str = "child result";
const LABEL: &str = "research";
const CALL: &str = "call";
const CORRELATION: &str = "child correlation";
const CONVERSION_TIMEOUT_MESSAGE: &str = "delivery conversion did not settle";
const MESSAGE: &str = "typed while the report is handled";
const NEXT_MESSAGE: &str = "typed after the cancel";
const TURN_MISSING: &str = "the turn did not get this far";

fn delivery(agent_id: AgentId) -> Arc<ChildDelivery> {
    Arc::new(ChildDelivery {
        label: None,
        result: TurnResult {
            outcome: TurnOutcome::cancelled(
                agent_id,
                TurnId::generate(),
                TokenUsage::default(),
                0,
                TurnCancellationReason::User,
            ),
            text: CHILD_TEXT.into(),
            output: Vec::new(),
            provenance: TurnProvenance::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        },
    })
}

#[test_case(false; "saved")]
#[test_case(true; "closed_store")]
fn oversized_completion_offload_preserves_envelope(closed: bool) {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::tools::offload::OffloadStore::on_disk(directory.path().canonicalize().unwrap());
    if closed {
        store.request_close();
    }
    let mut envelope = (*delivery(AgentId::generate())).clone();
    let long = "\u{0001}".repeat(super::MAX_DELIVERY_PREVIEW_BYTES);
    let call = StoredCall {
        tool_use_id: long.clone(),
        tool: long.clone(),
        summary: long.clone(),
    };
    envelope.result.background_calls = vec![call; super::PREVIEW_CALLS + 1];
    envelope.result.text = long;
    envelope.result.provenance.plugin = Some(LABEL.into());
    envelope.label = Some(LABEL.into());
    envelope.result.provenance.origin = crate::actor::TurnOrigin::Plugin;
    envelope.result.provenance.plugin_generation = Some(3);
    envelope.result.provenance.source_agent = Some(AgentId::generate());
    envelope.result.provenance.source_turn = Some(TurnId::generate());
    let canonical = envelope.to_json();
    let preview = envelope.preview(Some(&store));
    let rendered = preview.input().preamble.remove(0);
    assert!(rendered.first_text_content().unwrap().len() <= super::MAX_DELIVERY_PREVIEW_BYTES);
    let value = preview.to_json();
    for field in [
        "kind",
        "agent_id",
        "turn_id",
        "provenance",
        "outcome",
        "duration_ms",
        "label",
    ] {
        assert_eq!(value[field], canonical[field]);
    }
    let calls = value["background_calls"].as_array().unwrap();
    assert_eq!(calls.len(), super::PREVIEW_CALLS);
    let reference = &value["output"][0];
    assert_eq!(reference["truncated"], true);
    assert_eq!(reference["full_result"]["turn_id"], canonical["turn_id"]);
    if closed {
        const DIAGNOSTIC: &str = "file offload failed: the session's offload store is closed; use retained result lookup";
        assert_eq!(reference["diagnostic"], DIAGNOSTIC);
        assert!(reference.get("offload").is_none());
    } else {
        let body = std::fs::read_to_string(reference["offload"]["path"].as_str().unwrap()).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body).unwrap(),
            canonical
        );
        assert_eq!(reference["offload"]["complete"], true);
        assert_eq!(preview.preview(Some(&store)).to_json(), value);
    }
}

#[test]
fn clearing_user_work_keeps_child_deliveries() {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let user = actor
            .submit(
                AgentInput::new(String::new(), Vec::new()),
                None,
                CORRELATION.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        actor.clear_user_work();
        assert!(matches!(user.wait().await, TurnOutcome::Cancelled { .. }));
        assert_eq!(actor.inner.state.lock().unwrap().deliveries.len(), 1);
        actor.close();
        task.await;
    });
}

#[test]
fn completion_admission_does_not_allocate_ticket() {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        assert!(actor.latest_ticket().is_none());
        let user = actor
            .submit(
                AgentInput::new(String::new(), Vec::new()),
                None,
                CORRELATION.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert_eq!(actor.latest_ticket().unwrap().turn_id(), user.turn_id());
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        assert_eq!(actor.latest_ticket().unwrap().turn_id(), user.turn_id());
        actor.close();
        task.await;
    });
}

#[test_case(Discard::Clear; "clear")]
#[test_case(Discard::Close; "close")]
#[test_case(Discard::Withdraw; "withdraw")]
fn queued_delivery_discards_once(discard: Discard) {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let events = actor.subscribe_events();
        let envelope = delivery(actor.agent_id());
        admit_delivery(&actor.inner, Arc::clone(&envelope)).unwrap();
        let child_turn = envelope.result.outcome.turn_id();
        assert!(!actor.withdraw_child_delivery(TurnId::generate()));
        let reason = match discard {
            Discard::Clear => {
                actor.clear();
                actor.clear();
                TurnCancellationReason::User
            }
            Discard::Close => {
                actor.close();
                actor.close();
                TurnCancellationReason::Closed
            }
            Discard::Withdraw => {
                assert!(actor.withdraw_child_delivery(child_turn));
                TurnCancellationReason::Withdrawn
            }
        };
        assert!(!actor.withdraw_child_delivery(child_turn));
        let statuses: Vec<_> = events
            .try_iter()
            .filter_map(|event| match event {
                ActorEvent::Delivery(event) => Some(event.status),
                _ => None,
            })
            .collect();
        assert_eq!(
            statuses,
            vec![DeliveryStatus::Accepted, DeliveryStatus::Discarded(reason)]
        );
        assert!(actor.inner.state.lock().unwrap().deliveries.is_empty());
        actor.close();
        task.await;
    });
}

#[derive(Clone, Copy)]
enum Discard {
    Clear,
    Close,
    Withdraw,
}

async fn settle_conversions(journal: &crate::journal::SessionJournal) {
    poll_until(HANG_GUARD, || {
        journal.pending_revision().is_none().then_some(())
    })
    .await
    .expect(CONVERSION_TIMEOUT_MESSAGE);
}

async fn delivery_view(manager: &crate::AgentManagerHandle) -> SessionStateView {
    let journal = manager.journal();
    settle_conversions(&journal).await;
    let snapshot = journal.snapshot();
    snapshot.fold().unwrap()
}

#[test_case(false; "persisted_parent")]
#[test_case(true; "resident_parent")]
fn manager_delivery_routes_once_and_preserves_queue_bound(resident: bool) {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (parent, task, _start) = deferred_actor(&manager, None);
        let router = if resident {
            manager.clone()
        } else {
            crate::AgentManagerHandle::new_with_journal(Default::default(), manager.journal())
                .unwrap()
        };
        let envelope = delivery(AgentId::generate());
        let id = (
            envelope.result.outcome.agent_id(),
            envelope.result.outcome.turn_id(),
        );
        router
            .deliver(parent.agent_id(), Arc::clone(&envelope))
            .unwrap();
        router
            .deliver(parent.agent_id(), Arc::clone(&envelope))
            .unwrap();
        for _ in 1..MAX_PENDING_DELIVERIES {
            router.deliver(parent.agent_id(), delivery(id.0)).unwrap();
        }
        assert_eq!(
            router.deliver(parent.agent_id(), delivery(id.0)),
            Err(DeliveryRejection::Overflow),
        );
        router
            .deliver(parent.agent_id(), Arc::clone(&envelope))
            .unwrap();
        let view = delivery_view(&router).await;
        let pending = &view.scopes[&Some(parent.agent_id())].deliveries;
        assert_eq!(pending.len(), MAX_PENDING_DELIVERIES);
        assert!(matches!(&pending[&id], StoredDeliveryOp::Queued(stored)
                if stored.result.outcome.agent_id == id.0
                    && stored.result.outcome.turn_id == id.1));
        assert_eq!(
            parent.inner.state.lock().unwrap().deliveries.len(),
            if resident { MAX_PENDING_DELIVERIES } else { 0 },
        );
        parent.shutdown();
        task.await;
    });
}

#[test_case(false; "persisted_parent")]
#[test_case(true; "resident_parent")]
fn manager_delivery_preserves_preview_byte_bound(resident: bool) {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (parent, task, _start) = deferred_actor(&manager, None);
        let router = if resident {
            manager.clone()
        } else {
            crate::AgentManagerHandle::new_with_journal(Default::default(), manager.journal())
                .unwrap()
        };
        let mut envelope = (*delivery(AgentId::generate())).clone();
        envelope.result.text =
            CHILD_TEXT.repeat(super::MAX_DELIVERY_PREVIEW_BYTES / CHILD_TEXT.len() / 2);
        let bytes = envelope.input().preamble[0]
            .first_text_content()
            .unwrap()
            .len();
        let count = MAX_PENDING_PREVIEW_BYTES / bytes;
        assert!(count < MAX_PENDING_DELIVERIES);
        for _ in 0..count {
            envelope.result.outcome = TurnOutcome::cancelled(
                envelope.result.outcome.agent_id(),
                TurnId::generate(),
                TokenUsage::default(),
                0,
                TurnCancellationReason::User,
            );
            router
                .deliver(parent.agent_id(), Arc::new(envelope.clone()))
                .unwrap();
        }
        envelope.result.outcome = TurnOutcome::cancelled(
            envelope.result.outcome.agent_id(),
            TurnId::generate(),
            TokenUsage::default(),
            0,
            TurnCancellationReason::User,
        );
        assert_eq!(
            router.deliver(parent.agent_id(), Arc::new(envelope)),
            Err(DeliveryRejection::Overflow),
        );
        parent.shutdown();
        task.await;
    });
}

#[test_case(false; "closed")]
#[test_case(true; "retired")]
fn persisted_terminal_parent_rejects_without_queue_mutation(retired: bool) {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (parent, task, _start) = deferred_actor(&manager, None);
        let journal = manager.journal();
        let mut record = journal.agent(parent.agent_id()).unwrap();
        record.lifecycle = if retired {
            makima_storage::session_state::StoredAgentLifecycle::Retired
        } else {
            makima_storage::session_state::StoredAgentLifecycle::Closed
        };
        journal
            .commit(crate::journal::JournalCommit {
                agents: vec![record],
                ..Default::default()
            })
            .unwrap();
        let router =
            crate::AgentManagerHandle::new_with_journal(Default::default(), journal).unwrap();
        let before = router.journal().snapshot().revision;
        assert_eq!(
            router.deliver(parent.agent_id(), delivery(AgentId::generate())),
            Err(DeliveryRejection::ParentClosed),
        );
        assert_eq!(router.journal().snapshot().revision, before);
        assert!(parent.inner.state.lock().unwrap().deliveries.is_empty());
        parent.shutdown();
        task.await;
    });
}

#[test_case(false; "explicit_close")]
#[test_case(true; "shutdown")]
fn manager_delivery_close_distinguishes_shutdown(shutdown: bool) {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (parent, task, _start) = deferred_actor(&manager, None);
        let envelope = delivery(AgentId::generate());
        let id = (
            envelope.result.outcome.agent_id(),
            envelope.result.outcome.turn_id(),
        );
        manager
            .deliver(parent.agent_id(), Arc::clone(&envelope))
            .unwrap();
        if shutdown {
            parent.shutdown();
        } else {
            parent.close();
        }
        task.await;
        let view = delivery_view(&manager).await;
        let op = &view.scopes[&Some(parent.agent_id())].deliveries[&id];
        if shutdown {
            assert!(matches!(op, StoredDeliveryOp::Queued(_)));
        } else {
            assert_eq!(op, &StoredDeliveryOp::Dropped);
        }
        assert!(parent.inner.state.lock().unwrap().deliveries.is_empty());
    });
}

#[test]
fn consumed_delivery_and_observation_share_journal_commit() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (parent, task, _start) = deferred_actor(&manager, None);
        let envelope = delivery(AgentId::generate());
        let id = (
            envelope.result.outcome.agent_id(),
            envelope.result.outcome.turn_id(),
        );
        manager.deliver(parent.agent_id(), envelope).unwrap();
        let ticket = schedule_ticket(&parent);
        let mut history = History::new(Vec::new())
            .with_mirror(Arc::clone(&parent.inner.history))
            .with_journal(parent.agent_id(), manager.journal());
        let journal = manager.journal();
        settle_conversions(&journal).await;
        let before = journal.snapshot();
        assert!(before.histories[&parent.agent_id()].messages.is_empty());
        let inbox =
            super::super::inbox::ActorTurnInbox::source(&parent.inner, ticket.turn_id(), None);
        inbox.commit_completions(&mut |message| {
            history.push(message);
            let snapshot = manager.journal().snapshot();
            let view = snapshot.fold().unwrap();
            assert_eq!(
                view.scopes[&Some(parent.agent_id())].deliveries[&id],
                StoredDeliveryOp::Consumed,
            );
            assert_eq!(snapshot.histories[&parent.agent_id()].messages.len(), 1);
            assert_eq!(snapshot.revision, before.revision + 1);
            assert_eq!(snapshot.seq, before.seq + 1);
        });
        let snapshot = journal.snapshot();
        let mut session = makima_storage::sessions::Session::<
            makima_providers::Message,
            TokenUsage,
            crate::ToolOutput,
        >::new(ModelId::new("test", "model"), ".");
        snapshot.apply_to(&mut session).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        session.save(&state).unwrap();
        let loaded = makima_storage::sessions::Session::<
            makima_providers::Message,
            TokenUsage,
            crate::ToolOutput,
        >::load(session.id, &state)
        .unwrap();
        assert_eq!(loaded.messages().len(), 1);
        assert_eq!(
            loaded.latest_state().unwrap().scopes[&Some(parent.agent_id())].deliveries[&id],
            StoredDeliveryOp::Consumed
        );
        let restored = crate::journal::SessionJournal::from_session(&loaded).unwrap();
        assert_eq!(
            restored.snapshot().histories[&parent.agent_id()]
                .messages
                .len(),
            1
        );
        assert!(!parent.withdraw_child_delivery(id.1));
        parent.shutdown();
        task.await;
    });
}

#[test]
fn manager_delivery_withdrawal_is_terminal() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (parent, task, _start) = deferred_actor(&manager, None);
        let envelope = delivery(AgentId::generate());
        let id = (
            envelope.result.outcome.agent_id(),
            envelope.result.outcome.turn_id(),
        );
        manager
            .deliver(parent.agent_id(), Arc::clone(&envelope))
            .unwrap();
        assert!(parent.withdraw_child_delivery(id.1));
        assert!(!parent.withdraw_child_delivery(id.1));
        manager.deliver(parent.agent_id(), envelope).unwrap();
        let view = delivery_view(&manager).await;
        assert_eq!(
            view.scopes[&Some(parent.agent_id())].deliveries[&id],
            StoredDeliveryOp::Withdrawn,
        );
        assert!(parent.inner.state.lock().unwrap().deliveries.is_empty());
        parent.shutdown();
        task.await;
    });
}

#[test_case(Discard::Clear; "clear")]
#[test_case(Discard::Close; "close")]
#[test_case(Discard::Withdraw; "withdraw")]
fn discarded_notification_does_not_notify_ancestor(discard: Discard) {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (ancestor, ancestor_task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        manager.register_delivery_actor_for_test(&ancestor);
        let managed = manager.delivery_admission_for_test(AgentId::generate(), ancestor.agent_id());
        let (_start, rx) = flume::bounded(1);
        let (parent, parent_task) = AgentActorHandle::spawn_inner(
            managed.agent_id,
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            Some(managed),
            None,
            Some(rx),
        );
        parent.configure_parent_delivery(true).unwrap();
        let ancestor_events = ancestor.subscribe_events();
        let envelope = delivery(parent.agent_id());
        admit_delivery(&parent.inner, Arc::clone(&envelope)).unwrap();
        match discard {
            Discard::Clear => {
                parent.clear();
            }
            Discard::Close => parent.close(),
            Discard::Withdraw => {
                assert!(parent.withdraw_child_delivery(envelope.result.outcome.turn_id()));
            }
        }
        assert!(
            ancestor_events
                .try_iter()
                .all(|event| !matches!(event, ActorEvent::Delivery(_)))
        );
        assert_eq!(ancestor.snapshot().queued, 0);
        assert!(ancestor.inner.tickets.lock().unwrap().is_empty());
        parent.close();
        ancestor.close();
        parent_task.await;
        ancestor_task.await;
    });
}

#[test]
fn deferred_cancel_delivers_result_to_actual_parent() {
    smol::block_on(async {
        const CORRELATION: &str = "cancelled before materialization";
        let (_start, rx) = flume::bounded(1);
        let (parent, parent_task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        manager.register_delivery_actor_for_test(&parent);
        let managed = manager.delivery_admission_for_test(AgentId::generate(), parent.agent_id());
        let (_start, rx) = flume::bounded(1);
        let config = crate::EffectiveAgentConfig::new(
            super::super::tests::policy(false),
            crate::AgentMode::Build,
        );
        let (child, child_task) = AgentActorHandle::spawn_inner(
            managed.agent_id,
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            Some(managed),
            Some(Arc::new(config)),
            Some(rx),
        );
        child.configure_parent_delivery(true).unwrap();
        let barrier = child.reserve_prepared_operation(None).unwrap();
        let events = parent.subscribe_events();
        let ticket = child
            .submit(
                delivery(parent.agent_id()).input(),
                None,
                CORRELATION.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        child.cancel_turn(ticket.turn_id()).unwrap();
        let event = events
            .try_iter()
            .find_map(|event| match event {
                ActorEvent::Delivery(event) => Some(event),
                _ => None,
            })
            .unwrap();
        assert_eq!(event.status, DeliveryStatus::Accepted);
        assert_eq!(event.delivery.result.outcome.agent_id(), child.agent_id());
        assert_eq!(event.delivery.result.outcome.turn_id(), ticket.turn_id());
        assert!(matches!(
            event.delivery.result.outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert_eq!(parent.inner.state.lock().unwrap().deliveries.len(), 1);
        drop(barrier);
        child.close();
        parent.close();
        child_task.await;
        parent_task.await;
    });
}

#[test_case(true; "enabled")]
#[test_case(false; "disabled")]
fn closed_parent_rejection_uses_creation_policy(auto_deliver: bool) {
    smol::block_on(async {
        const TOOL_ID: &str = "tool metadata is not routing identity";
        let (_parent_start, parent_rx) = flume::bounded(1);
        let (parent, parent_task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(parent_rx),
        );
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        manager.register_delivery_actor_for_test(&parent);
        let mut admission =
            manager.delivery_admission_for_test(AgentId::generate(), parent.agent_id());
        admission.parent_delivery = Some(super::ParentDelivery {
            parent_id: parent.agent_id(),
            metadata: crate::AgentMetadata {
                transcript_key: Some(TOOL_ID.into()),
                label: Some(LABEL.into()),
                spawned_by_tool_use_id: Some(TOOL_ID.into()),
            },
        });
        let (_child_start, child_rx) = flume::bounded(1);
        let (child, child_task) = AgentActorHandle::spawn_inner(
            admission.agent_id,
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            Some(admission),
            None,
            Some(child_rx),
        );
        child.configure_parent_delivery(auto_deliver).unwrap();
        let events = child.subscribe_events();
        parent.close();
        let ticket = crate::actor::TurnTicket::new(TurnId::generate(), child.identity());
        ticket.resolve(TurnOutcome::cancelled(
            child.agent_id(),
            ticket.turn_id(),
            TokenUsage::default(),
            0,
            TurnCancellationReason::User,
        ));
        super::publish(&child.inner, &ticket);
        let deliveries: Vec<_> = events
            .try_iter()
            .filter_map(|event| match event {
                ActorEvent::Delivery(event) => Some(event),
                _ => None,
            })
            .collect();
        if auto_deliver {
            assert_eq!(deliveries.len(), 1);
            assert_eq!(
                deliveries[0].status,
                DeliveryStatus::Rejected(DeliveryRejection::ParentClosed)
            );
            let delivery = &deliveries[0].delivery;
            assert_eq!(delivery.label.as_deref(), Some(LABEL));
            assert_eq!(delivery.result.outcome.agent_id(), child.agent_id());
            assert_eq!(delivery.result.outcome.turn_id(), ticket.turn_id());
            assert!(matches!(
                delivery.result.outcome,
                TurnOutcome::Cancelled {
                    reason: TurnCancellationReason::User,
                    ..
                }
            ));
        } else {
            assert!(deliveries.is_empty());
        }
        assert!(parent.inner.state.lock().unwrap().deliveries.is_empty());
        child.close();
        child_task.await;
        parent_task.await;
    });
}

#[test]
fn rendered_envelope_omits_null_fields() {
    let envelope = delivery(AgentId::generate());
    assert!(envelope.to_json().to_string().contains("null"));
    let input = envelope.input();
    let rendered = input.preamble[0].first_text_content().unwrap();
    assert!(!rendered.contains("null"), "{rendered}");
    assert!(matches!(
        input.preamble[0].observation_source,
        Some(makima_providers::ObservationSource::ChildResult { .. })
    ));
}

#[test]
fn completion_identity_deduplicates_only_same_turn() {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let envelope = delivery(actor.agent_id());
        admit_delivery(&actor.inner, Arc::clone(&envelope)).unwrap();
        admit_delivery(&actor.inner, Arc::clone(&envelope)).unwrap();
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        assert_eq!(actor.inner.state.lock().unwrap().deliveries.len(), 2);
        assert!(actor.withdraw_child_delivery(envelope.result.outcome.turn_id()));
        admit_delivery(&actor.inner, envelope).unwrap();
        assert_eq!(actor.inner.state.lock().unwrap().deliveries.len(), 1);
        assert!(actor.latest_ticket().is_none());
        actor.close();
        task.await;
    });
}

#[test]
fn completion_preview_and_pending_byte_bounds() {
    smol::block_on(async {
        const LARGE_TEXT: &str = "\u{0001}";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let mut envelope = (*delivery(actor.agent_id())).clone();
        envelope.result.text = LARGE_TEXT.repeat(super::MAX_DELIVERY_PREVIEW_BYTES);
        envelope
            .result
            .output
            .push(serde_json::json!({ "large": envelope.result.text }));
        let canonical_text = envelope.result.text.clone();
        admit_delivery(&actor.inner, Arc::new(envelope)).unwrap();
        {
            let state = actor.inner.state.lock().unwrap();
            let pending = state.deliveries.values().next().unwrap();
            assert!(pending.bytes <= super::MAX_DELIVERY_PREVIEW_BYTES);
            let report = pending.report.as_ref().unwrap();
            assert_ne!(report.result.text, canonical_text);
            assert_eq!(report.to_json()["output"][0]["truncated"], true);
            let text = pending
                .message
                .first_text_content()
                .unwrap()
                .strip_prefix(super::DELIVERY_HEADER)
                .unwrap();
            assert!(serde_json::from_str::<serde_json::Value>(text.trim()).is_ok());
        }
        actor.close();
        task.await;
    });
}

#[test]
fn delivery_budget_preserves_fifo_and_explicit_work() {
    smol::block_on(async {
        const INSTRUCTION: &str = "ordinary work";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let ticket = actor
            .submit(
                AgentInput::new(INSTRUCTION.into(), Vec::new()),
                None,
                INSTRUCTION.into(),
                Default::default(),
            )
            .unwrap();
        let mut ids = Vec::new();
        for _ in 0..super::MAX_DELIVERY_BATCH + 1 {
            let envelope = delivery(actor.agent_id());
            ids.push(envelope.result.outcome.turn_id());
            admit_delivery(&actor.inner, envelope).unwrap();
        }
        let source =
            super::super::inbox::ActorTurnInbox::source(&actor.inner, ticket.turn_id(), None);
        let events = actor.subscribe_events();
        let mut first = Vec::new();
        source.commit_completions(&mut |message| {
            assert!(actor.inner.state.try_lock().is_err());
            let executed = events
                .try_iter()
                .filter(|event| {
                    matches!(
                        event,
                        ActorEvent::Delivery(super::DeliveryEvent {
                            status: DeliveryStatus::Executed { .. },
                            ..
                        })
                    )
                })
                .count();
            assert_eq!(executed, usize::from(!first.is_empty()));
            first.push(message);
        });
        assert_eq!(first.len(), super::MAX_DELIVERY_BATCH);
        assert!(events.try_iter().any(|event| matches!(
            event,
            ActorEvent::Delivery(super::DeliveryEvent {
                status: DeliveryStatus::Executed { .. },
                ..
            })
        )));
        assert_eq!(
            actor.inner.state.lock().unwrap().delivery_order.front(),
            ids.last().map(TurnId::makima_id).as_ref()
        );
        assert_eq!(source.drain_completions().len(), 1);
        assert!(source.drain_completions().is_empty());
        assert!(!actor.withdraw_child_delivery(ids[0]));
        assert_eq!(actor.latest_ticket().unwrap().turn_id(), ticket.turn_id());
        actor.close();
        task.await;
    });
}

#[test_case(false; "available_report_blocks_finish")]
#[test_case(true; "held_report_allows_unrelated_turn_to_finish")]
fn pending_completion_blocks_finish_but_not_instruction_close(held: bool) {
    smol::block_on(async {
        const INSTRUCTION: &str = "ordinary work";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let ticket = actor
            .submit(
                AgentInput::new(INSTRUCTION.into(), Vec::new()),
                None,
                INSTRUCTION.into(),
                Default::default(),
            )
            .unwrap();
        let source =
            super::super::inbox::ActorTurnInbox::source(&actor.inner, ticket.turn_id(), None);
        source.instructions_submitted();
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        actor.inner.state.lock().unwrap().delivery_held = held;
        if held {
            assert!(source.drain_completions().is_empty());
        }
        assert_eq!(source.finish(), held);
        assert!(source.finish_instructions());
        assert_eq!(actor.inner.state.lock().unwrap().deliveries.len(), 1);
        actor.close();
        task.await;
    });
}

#[test]
fn unrelated_plugin_turn_completes_with_restored_held_reports() {
    const INSTRUCTION: &str = "ordinary plugin work";
    const TURN_TIMEOUT_MESSAGE: &str = "plugin turn did not finish with held reports";

    struct FinishingBackend;

    impl ActorBackend for FinishingBackend {
        fn run_turn<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            context: TurnContext,
            input: AgentInput,
            work: WorkKind,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(async move {
                assert_eq!(work, WorkKind::Turn);
                assert_eq!(input.message, INSTRUCTION);
                assert!(input.preamble.is_empty());
                let inbox = context.inbox.as_ref().unwrap();
                inbox.instructions_submitted();
                assert!(inbox.drain_completions().is_empty());
                inbox.join_children().await;
                assert!(inbox.drain_completions().is_empty());
                assert!(inbox.finish());
                BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    TokenUsage::default(),
                    1,
                    crate::DoneReason::EndTurn,
                ))
            })
        }

        fn run_compact<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: Option<&'a str>,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(async { unreachable!("plugin turn must not compact") })
        }
    }

    smol::block_on(futures_lite::future::or(
        async {
            let (start, rx) = flume::bounded(1);
            let (actor, task) = AgentActorHandle::spawn_inner(
                AgentId::generate(),
                Vec::new(),
                None,
                Box::new(FinishingBackend),
                None,
                None,
                Some(rx),
            );
            let reports = [delivery(AgentId::generate()), delivery(AgentId::generate())];
            let ids = reports
                .iter()
                .map(|report| report.result.outcome.turn_id())
                .collect::<Vec<_>>();
            {
                let mut state = actor.inner.state.lock().unwrap();
                for report in &reports {
                    super::restore_pending(&mut state, Arc::clone(report), Vec::new());
                }
                state.delivery_held = true;
                state.delivery_suspended = true;
            }
            let events = actor.subscribe_events();
            let provenance = TurnProvenance {
                origin: crate::actor::TurnOrigin::Plugin,
                plugin: Some(LABEL.into()),
                ..Default::default()
            };
            let ticket = actor
                .submit(
                    AgentInput::new(INSTRUCTION.into(), Vec::new()),
                    None,
                    CORRELATION.into(),
                    crate::actor::TurnAdmissionOptions {
                        provenance: provenance.clone(),
                        ..Default::default()
                    },
                )
                .unwrap();
            start.send(()).unwrap();
            let result = ticket.wait_result().await;
            assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
            assert_eq!(result.provenance, provenance);
            actor.runtime_barrier().await.unwrap();
            {
                let state = actor.inner.state.lock().unwrap();
                assert!(state.delivery_held);
                assert!(state.delivery_runs.is_empty());
                assert_eq!(state.deliveries.len(), reports.len());
                assert_eq!(
                    state.delivery_order.iter().copied().collect::<Vec<_>>(),
                    ids.iter().map(TurnId::makima_id).collect::<Vec<_>>()
                );
                assert_eq!(state.delivery_seen.iter().copied().collect::<Vec<_>>(), ids);
                for report in &reports {
                    let pending = &state.deliveries[&report.result.outcome.turn_id().makima_id()];
                    assert_eq!(pending.report.as_ref().unwrap().to_json(), report.to_json());
                    assert!(!pending.cancellation_retried);
                    assert!(!pending.arrived_during_run);
                }
                assert!(!state.has_pending_work(&actor.inner.queue));
                assert!(state.operations.is_empty());
            }
            assert_eq!(actor.latest_ticket().unwrap().turn_id(), ticket.turn_id());
            assert!(
                events
                    .try_iter()
                    .all(|event| !matches!(event, ActorEvent::Delivery(_)))
            );
            actor.close();
            task.await;
        },
        async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{TURN_TIMEOUT_MESSAGE}");
        },
    ));
}

#[test]
fn idle_child_batch_uses_one_continuation() {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        for _ in 0..super::MAX_DELIVERY_BATCH + 1 {
            admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        }
        let id = {
            let mut state = actor.inner.state.lock().unwrap();
            super::schedule(&actor.inner, &mut state);
            super::schedule(&actor.inner, &mut state);
            assert_eq!(state.delivery_runs.len(), 1);
            assert_eq!(state.deliveries.len(), super::MAX_DELIVERY_BATCH + 1);
            *state.delivery_runs.keys().next().unwrap()
        };
        assert_eq!(actor.inner.tickets.lock().unwrap().len(), 1);
        assert_eq!(
            super::drain(&actor.inner, id).len(),
            super::MAX_DELIVERY_BATCH
        );
        assert!(super::drain(&actor.inner, id).is_empty());
        assert_eq!(actor.inner.state.lock().unwrap().deliveries.len(), 1);
        actor.close();
        task.await;
    });
}

#[test]
fn submit_during_delivery_continuation_joins_it() {
    smol::block_on(async {
        const INSTRUCTION: &str = "ordinary instruction";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        let continuation = {
            let mut state = actor.inner.state.lock().unwrap();
            super::schedule(&actor.inner, &mut state);
            *state.delivery_runs.keys().next().unwrap()
        };
        let ticket = actor
            .submit(
                AgentInput::new(INSTRUCTION.into(), Vec::new()),
                None,
                INSTRUCTION.into(),
                Default::default(),
            )
            .unwrap();
        assert_eq!(ticket.turn_id(), continuation);
        assert_eq!(
            actor
                .submit(
                    AgentInput::new(INSTRUCTION.into(), Vec::new()),
                    None,
                    INSTRUCTION.into(),
                    Default::default()
                )
                .unwrap()
                .turn_id(),
            ticket.turn_id()
        );
        actor.close();
        task.await;
    });
}

fn say(actor: &AgentActorHandle, text: &str) -> TurnTicket {
    let options = TurnAdmissionOptions {
        provenance: TurnProvenance {
            origin: TurnOrigin::User,
            ..Default::default()
        },
        ..Default::default()
    };
    actor
        .submit(
            AgentInput::new(text.into(), Vec::new()),
            None,
            text.into(),
            options,
        )
        .unwrap()
}

/// The messages the user still sees as waiting.
fn waiting_messages(actor: &AgentActorHandle) -> Vec<String> {
    actor
        .pending_submissions()
        .into_iter()
        .filter(|submission| !submission.already_displayed)
        .map(|submission| submission.text)
        .collect()
}

fn saved_messages(manager: &crate::AgentManagerHandle, actor: &AgentActorHandle) -> usize {
    let view = manager.journal().snapshot().fold().unwrap();
    view.scopes[&Some(actor.agent_id())]
        .joined_inputs
        .values()
        .map(|joined| joined.len())
        .sum()
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    futures_lite::future::or(future, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{TURN_MISSING}");
    })
    .await
}

#[test_case(true; "child_report")]
#[test_case(false; "background_result")]
fn a_late_delivery_does_not_keep_a_continuation_running(report: bool) {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
        let turn = schedule_ticket(&actor).turn_id();
        let inbox = ActorTurnInbox::source(&actor.inner, turn, None);
        assert_eq!(inbox.drain_completions().len(), 1);
        if report {
            admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
            assert!(inbox.drain_completions().is_empty());
        } else {
            queue_call_result(&actor, CHILD_TEXT.into());
            assert_eq!(inbox.drain_completions().len(), 1);
        }
        queue_call_result(&actor, CHILD_TEXT.into());
        let left = actor.inner.state.lock().unwrap().deliveries.len();
        if report {
            assert!(inbox.drain_completions().is_empty(), "behind the report");
        }

        assert!(inbox.finish());

        assert_eq!(actor.inner.state.lock().unwrap().deliveries.len(), left);
        assert_ne!(say(&actor, MESSAGE).turn_id(), turn);
        actor.close();
        task.await;
    });
}

/// Whoever sent a message gets the result of the turn, so the turn waits for
/// what the message set off. It still ends once nothing is left.
#[test]
fn a_joined_continuation_takes_and_awaits_every_delivery() {
    smol::block_on(async {
        const LATE: usize = 5;
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
        let turn = schedule_ticket(&actor).turn_id();
        let inbox = ActorTurnInbox::source(&actor.inner, turn, None);
        assert_eq!(inbox.drain_completions().len(), 1);
        assert_eq!(say(&actor, MESSAGE).turn_id(), turn);
        assert!(!inbox.finish(), "the message has to reach a request");
        assert_eq!(inbox.drain_instructions()[0].message, MESSAGE);
        inbox.instructions_submitted();

        for _ in 0..LATE {
            admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
            queue_call_result(&actor, CHILD_TEXT.into());
            assert!(!inbox.finish(), "a report is waiting");
            assert_eq!(inbox.drain_completions().len(), 2);
        }
        assert!(inbox.finish());
        assert!(actor.inner.state.lock().unwrap().deliveries.is_empty());
        actor.close();
        task.await;
    });
}

#[test_case(true; "message_joined")]
#[test_case(false; "no_message")]
fn a_continuation_without_its_reports_runs_only_for_a_message(joined: bool) {
    smol::block_on(async {
        let (taken, messages) = flume::unbounded();
        let backend = MockBackend::STRICT.with_turn(move |_, context, input, _| {
            let taken = taken.clone();
            Box::pin(async move {
                assert!(input.message.is_empty());
                let inbox = context.inbox.unwrap();
                for input in inbox.drain_instructions() {
                    taken.send(input.message).unwrap();
                }
                inbox.instructions_submitted();
                BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    TokenUsage::default(),
                    1,
                    crate::DoneReason::EndTurn,
                ))
            })
        });
        let (start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(backend),
            None,
            None,
            Some(rx),
        );
        let report = delivery(AgentId::generate());
        let child_turn = report.result.outcome.turn_id();
        admit_delivery(&actor.inner, report).unwrap();
        let continuation = schedule_ticket(&actor);
        if joined {
            assert_eq!(say(&actor, MESSAGE).turn_id(), continuation.turn_id());
        }
        assert!(actor.withdraw_child_delivery(child_turn));
        start.send(()).unwrap();

        let outcome = within(continuation.wait()).await;
        if joined {
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        } else {
            assert!(matches!(
                outcome,
                TurnOutcome::Cancelled {
                    reason: TurnCancellationReason::Withdrawn,
                    ..
                }
            ));
        }
        let taken: Vec<_> = messages.try_iter().collect();
        assert_eq!(taken, vec![MESSAGE; usize::from(joined)]);
        actor.close();
        task.await;
    });
}

#[test]
fn a_cancel_drops_the_message_but_not_the_waiting_continuation() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
        let continuation = schedule_ticket(&actor);
        assert_eq!(say(&actor, MESSAGE).turn_id(), continuation.turn_id());
        assert_eq!(waiting_messages(&actor), [MESSAGE]);
        assert_eq!(saved_messages(&manager, &actor), 1);
        let message = actor.pending_submissions().last().unwrap().id;

        actor.cancel_local(0);

        assert!(continuation.peek().is_none());
        // Whoever sent it gets it back at once, not when the turn ends.
        assert!(within(continuation.wait_for(message)).await.is_none());
        assert!(continuation.has_dropped(message));
        assert!(!continuation.was_dropped());
        assert!(waiting_messages(&actor).is_empty());
        assert_eq!(saved_messages(&manager, &actor), 0);
        actor.cancel_correlation(MESSAGE, TurnCancellationReason::User);
        assert!(continuation.peek().is_none());
        assert_eq!(say(&actor, NEXT_MESSAGE).turn_id(), continuation.turn_id());
        assert_eq!(waiting_messages(&actor), [NEXT_MESSAGE]);
        assert_eq!(super::drain(&actor.inner, continuation.turn_id()).len(), 1);
        actor.close();
        task.await;
    });
}

/// `Esc` is about what the user typed. Another agent has a ticket for its
/// message, and the turn that carries it goes on.
#[test]
fn a_cancel_keeps_the_message_of_another_agent_in_the_waiting_continuation() {
    smol::block_on(async {
        const FROM_PARENT: &str = "sent by the parent agent";
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
        let continuation = schedule_ticket(&actor);
        say(&actor, MESSAGE);
        let provenance = TurnProvenance {
            origin: TurnOrigin::Plugin,
            source_agent: Some(AgentId::generate()),
            ..Default::default()
        };
        let sent = actor
            .submit(
                AgentInput::new(FROM_PARENT.into(), Vec::new()),
                None,
                FROM_PARENT.into(),
                TurnAdmissionOptions {
                    provenance,
                    ..Default::default()
                },
            )
            .unwrap();
        say(&actor, NEXT_MESSAGE);
        assert_eq!(sent.turn_id(), continuation.turn_id());

        actor.cancel_local(0);

        assert!(sent.peek().is_none());
        assert_eq!(waiting_messages(&actor), [FROM_PARENT]);
        assert_eq!(saved_messages(&manager, &actor), 1);
        let inbox = ActorTurnInbox::source(&actor.inner, continuation.turn_id(), None);
        let taken = inbox.drain_instructions();
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].message, FROM_PARENT);
        actor.close();
        task.await;
    });
}

#[test]
fn a_message_after_a_cancel_does_not_join_the_cancelled_continuation() {
    smol::block_on(async {
        let (entered, running) = flume::unbounded();
        let (release, released) = flume::unbounded::<()>();
        let backend = MockBackend::STRICT.with_turn(move |_, context, _, _| {
            let (entered, released) = (entered.clone(), released.clone());
            Box::pin(async move {
                let inbox = context.inbox.unwrap();
                inbox.take_initial_submission();
                entered.send(context.turn_id.unwrap()).unwrap();
                let _ = released.recv_async().await;
                inbox.close();
                BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    TokenUsage::default(),
                    1,
                    crate::DoneReason::EndTurn,
                ))
            })
        });
        let (actor, task) =
            AgentActorHandle::spawn(AgentId::generate(), Vec::new(), None, Box::new(backend));
        admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
        let turn = within(running.recv_async()).await.unwrap();
        let cancelled = actor.turn_ticket(turn).unwrap();
        actor.cancel_local(0);

        let next = say(&actor, NEXT_MESSAGE);
        assert_ne!(next.turn_id(), turn);
        drop(release);
        assert!(matches!(
            within(cancelled.wait()).await,
            TurnOutcome::Cancelled { .. }
        ));
        assert!(matches!(
            within(next.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        actor.close();
        task.await;
    });
}

/// The runner has taken the turn, but it has not started when `Esc` cancels
/// it. {checks_policy} lets the cancel land while the message is checked
/// against the policy of the turn it is about to join.
#[test_case(true, false; "turn_of_a_report")]
#[test_case(false, false; "turn_of_a_user")]
#[test_case(true, true; "turn_of_a_report_during_the_policy_check")]
fn a_message_does_not_join_a_turn_that_is_being_cancelled(report: bool, checks_policy: bool) {
    smol::block_on(async {
        const FIRST: &str = "first message";
        let (taken, messages) = flume::unbounded();
        let backend = MockBackend::STRICT.with_turn(move |_, context, input, _| {
            let taken = taken.clone();
            Box::pin(async move {
                let inbox = context.inbox.unwrap();
                inbox.take_initial_submission();
                let joined = inbox.drain_instructions().into_iter();
                for message in [input].into_iter().chain(joined).map(|input| input.message) {
                    taken.send(message).unwrap();
                }
                inbox.drain_completions();
                inbox.instructions_submitted();
                inbox.close();
                BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    TokenUsage::default(),
                    1,
                    crate::DoneReason::EndTurn,
                ))
            })
        });
        let config = crate::EffectiveAgentConfig::new(
            crate::RunSettings {
                provider: makima_providers::provider::unconfigured(),
                model: makima_providers::Model::from_id(ModelId::new("test", "model")),
                fast: false,
                workflow: false,
                thinking: Default::default(),
            },
            crate::AgentMode::Build,
        );
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(backend),
            None,
            Some(Arc::new(config)),
            None,
        );
        let (popped, start) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        if report {
            admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
        } else {
            say(&actor, FIRST);
        }
        within(popped.recv_async()).await.unwrap();
        let cancelled = actor.latest_ticket().unwrap();

        let next = if checks_policy {
            let cancelling = actor.clone();
            let cancel = Once::new();
            let options = TurnAdmissionOptions {
                policy_constraint: Some(Arc::new(move |_| {
                    cancel.call_once(|| {
                        cancelling.cancel_local(0);
                    });
                    Ok(())
                })),
                ..Default::default()
            };
            let input = AgentInput::new(NEXT_MESSAGE.into(), Vec::new());
            actor
                .submit(input, None, NEXT_MESSAGE.into(), options)
                .unwrap()
        } else {
            actor.cancel_local(0);
            say(&actor, NEXT_MESSAGE)
        };
        assert_ne!(next.turn_id(), cancelled.turn_id());
        start.send(()).unwrap();
        assert!(matches!(
            within(next.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert!(messages.try_iter().any(|message| message == NEXT_MESSAGE));
        actor.close();
        task.await;
    });
}

#[test]
fn removing_a_joined_message_keeps_the_continuation() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        admit_delivery(&actor.inner, delivery(AgentId::generate())).unwrap();
        let continuation = schedule_ticket(&actor);
        say(&actor, MESSAGE);
        let message = actor
            .pending_submissions()
            .into_iter()
            .find(|submission| submission.text == MESSAGE)
            .unwrap();

        assert_eq!(actor.remove_submission(message.id).unwrap().text, MESSAGE);

        assert!(waiting_messages(&actor).is_empty());
        assert_eq!(saved_messages(&manager, &actor), 0);
        assert!(continuation.peek().is_none());
        assert_eq!(super::drain(&actor.inner, continuation.turn_id()).len(), 1);
        actor.close();
        task.await;
    });
}

#[test]
fn a_continuation_the_user_joined_still_reports_to_the_parent_once() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (parent, parent_task, _parent_start) = deferred_actor(&manager, None);
        let (child, child_task, _child_start) = deferred_actor(&manager, Some(&parent));
        admit_delivery(&child.inner, delivery(AgentId::generate())).unwrap();
        let continuation = schedule_ticket(&child);
        assert_eq!(say(&child, MESSAGE).turn_id(), continuation.turn_id());
        assert_eq!(
            child.latest_ticket().unwrap().turn_id(),
            continuation.turn_id()
        );

        child.cancel_turn(continuation.turn_id()).unwrap();

        assert_eq!(
            parent.inner.state.lock().unwrap().delivery_order,
            [continuation.turn_id().makima_id()]
        );
        child.close();
        parent.close();
        child_task.await;
        parent_task.await;
    });
}

#[test_case(false; "failure_without_new_report")]
#[test_case(true; "failure_with_new_report_during_finalization")]
fn failed_continuation_recovery_is_bounded(arrival_during_finalization: bool) {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        let id = {
            let mut state = actor.inner.state.lock().unwrap();
            super::schedule(&actor.inner, &mut state);
            *state.delivery_runs.keys().next().unwrap()
        };
        let later = delivery(actor.agent_id());
        if arrival_during_finalization {
            admit_delivery(&actor.inner, Arc::clone(&later)).unwrap();
        }
        actor.inner.state.lock().unwrap().instructions.remove(&id);
        super::settle(&actor.inner, id, None);
        {
            let state = actor.inner.state.lock().unwrap();
            assert_eq!(state.delivery_suspended, !arrival_during_finalization);
            assert!(state.delivery_runs.is_empty());
        }
        if !arrival_during_finalization {
            let first = {
                let state = actor.inner.state.lock().unwrap();
                state
                    .deliveries
                    .values()
                    .next()
                    .unwrap()
                    .report
                    .clone()
                    .unwrap()
            };
            admit_delivery(&actor.inner, first).unwrap();
            assert!(actor.inner.state.lock().unwrap().delivery_suspended);
            admit_delivery(&actor.inner, later).unwrap();
        }
        assert!(!actor.inner.state.lock().unwrap().delivery_suspended);
        assert!(super::drain(&actor.inner, id).is_empty());
        assert_eq!(actor.inner.state.lock().unwrap().deliveries.len(), 2);
        actor.cancel_turn(id).unwrap();
        let recovery = schedule_ticket(&actor);
        assert_ne!(recovery.turn_id(), id);
        assert_eq!(super::drain(&actor.inner, recovery.turn_id()).len(), 2);
        super::settle(&actor.inner, recovery.turn_id(), None);
        assert!(!actor.inner.state.lock().unwrap().delivery_suspended);
        actor.close();
        task.await;
    });
}

fn deferred_actor(
    manager: &crate::AgentManagerHandle,
    parent: Option<&AgentActorHandle>,
) -> (AgentActorHandle, smol::Task<()>, flume::Sender<()>) {
    let id = AgentId::generate();
    let mut managed =
        manager.delivery_admission_for_test(id, parent.map_or(id, AgentActorHandle::agent_id));
    if parent.is_none() {
        managed.parent_delivery = None;
    }
    let (start, rx) = flume::bounded(1);
    let (actor, task) = AgentActorHandle::spawn_inner(
        id,
        Vec::new(),
        None,
        Box::new(MockBackend::STRICT),
        Some(managed),
        None,
        Some(rx),
    );
    manager.register_delivery_actor_for_test(&actor);
    if parent.is_some() {
        actor.configure_parent_delivery(true).unwrap();
    }
    (actor, task, start)
}

fn schedule_ticket(actor: &AgentActorHandle) -> crate::actor::TurnTicket {
    let mut state = actor.inner.state.lock().unwrap();
    super::schedule(&actor.inner, &mut state);
    let turn_id = *state.delivery_runs.keys().next().unwrap();
    actor.turn_ticket(turn_id).unwrap()
}

#[test]
fn continuation_inherits_all_report_chains_at_capacity() {
    smol::block_on(async {
        let ledger = crate::manager::WorkLedger::new(crate::AgentLimits {
            max_active_agents: 4,
            ..Default::default()
        });
        let ancestor = AgentId::generate();
        let parent = AgentId::generate();
        ledger.register(ancestor, None, 0, true);
        ledger.register(parent, Some(ancestor), 0, true);
        let mut reports = Vec::new();
        for _ in 0..2 {
            let child = AgentId::generate();
            let admission = ledger.register(child, Some(parent), 0, true);
            let mut turn = admission.try_reserve_reporting(true).unwrap();
            reports.push((delivery(child), turn.take_report().unwrap()));
        }
        assert_eq!(ledger.active_agents(), 4);
        let (start, ready) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            parent,
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(ready),
        );
        for (delivery, work) in reports {
            super::admit_delivery_reserved(&actor.inner, delivery, vec![work]).unwrap();
        }
        let ticket = schedule_ticket(&actor);
        assert!(
            actor
                .inner
                .state
                .lock()
                .unwrap()
                .turn_work
                .get_mut(&ticket.turn_id())
                .unwrap()
                .iter_mut()
                .all(|work| work.take_report().is_none())
        );
        assert_eq!(
            actor.inner.state.lock().unwrap().turn_work[&ticket.turn_id()].len(),
            2
        );
        assert_eq!(super::drain(&actor.inner, ticket.turn_id()).len(), 2);
        assert_eq!(ledger.active_agents(), 4);
        let mut work = actor
            .inner
            .state
            .lock()
            .unwrap()
            .turn_work
            .remove(&ticket.turn_id())
            .unwrap();
        let reports = work
            .iter_mut()
            .filter_map(crate::manager::WorkReservation::take_report)
            .collect::<Vec<_>>();
        assert_eq!(reports.len(), 2);
        assert!(reports.iter().all(|report| report.agent_id() == ancestor));
        drop(work);
        assert!(ledger.is_busy(parent));
        drop(reports);
        assert_eq!(ledger.active_agents(), 0);
        actor.shutdown();
        drop(start);
        task.await;
    });
}

#[test]
fn nested_continuations_report_once_and_quiesce() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (ancestor, ancestor_task, _ancestor_start) = deferred_actor(&manager, None);
        let (parent, parent_task, _parent_start) = deferred_actor(&manager, Some(&ancestor));
        let (child, child_task, _child_start) = deferred_actor(&manager, Some(&parent));
        let ancestor_events = ancestor.subscribe_events();
        let parent_events = parent.subscribe_events();
        let child_ticket = child
            .submit(
                delivery(parent.agent_id()).input(),
                None,
                CORRELATION.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        child.cancel_turn(child_ticket.turn_id()).unwrap();
        let parent_ticket = schedule_ticket(&parent);
        assert_eq!(
            super::drain(&parent.inner, parent_ticket.turn_id()).len(),
            1
        );
        parent.cancel_turn(parent_ticket.turn_id()).unwrap();
        super::publish(&parent.inner, &parent_ticket);
        let ancestor_ticket = schedule_ticket(&ancestor);
        assert_eq!(
            super::drain(&ancestor.inner, ancestor_ticket.turn_id()).len(),
            1
        );
        ancestor.cancel_turn(ancestor_ticket.turn_id()).unwrap();
        for actor in [&ancestor, &parent, &child] {
            let mut state = actor.inner.state.lock().unwrap();
            super::schedule(&actor.inner, &mut state);
            super::schedule(&actor.inner, &mut state);
            assert!(state.deliveries.is_empty());
            assert!(state.delivery_runs.is_empty());
            assert!(!state.has_pending_work(&actor.inner.queue));
            assert!(state.operations.is_empty());
        }
        for (events, turn_id) in [
            (&parent_events, parent_ticket.turn_id()),
            (&ancestor_events, ancestor_ticket.turn_id()),
        ] {
            let statuses: Vec<_> = events
                .try_iter()
                .filter_map(|event| match event {
                    ActorEvent::Delivery(event) => Some(event.status),
                    _ => None,
                })
                .collect();
            assert_eq!(
                statuses,
                [
                    DeliveryStatus::Accepted,
                    DeliveryStatus::Executed {
                        parent_turn_id: turn_id
                    }
                ]
            );
        }
        child.close();
        parent.close();
        ancestor.close();
        child_task.await;
        parent_task.await;
        ancestor_task.await;
    });
}

#[test]
fn cancelled_parent_resumes_and_reports_upward() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (ancestor, ancestor_task, _ancestor_start) = deferred_actor(&manager, None);
        let (parent, parent_task, _parent_start) = deferred_actor(&manager, Some(&ancestor));
        let original = parent
            .submit(
                delivery(parent.agent_id()).input(),
                None,
                CORRELATION.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        parent.cancel_turn(original.turn_id()).unwrap();
        let original_result = original.wait_result().await;
        assert!(ancestor.withdraw_child_delivery(original.turn_id()));
        let child_report = delivery(parent.agent_id());
        admit_delivery(&parent.inner, Arc::clone(&child_report)).unwrap();
        let continuation = schedule_ticket(&parent);
        assert_ne!(continuation.turn_id(), original.turn_id());
        assert_eq!(super::drain(&parent.inner, continuation.turn_id()).len(), 1);
        continuation.resolve(TurnOutcome::completed(
            parent.agent_id(),
            continuation.turn_id(),
            TokenUsage::default(),
            1,
            crate::DoneReason::EndTurn,
        ));
        super::publish(&parent.inner, &continuation);
        super::publish(&parent.inner, &continuation);
        super::settle(&parent.inner, continuation.turn_id(), None);
        admit_delivery(&parent.inner, child_report).unwrap();
        assert!(parent.inner.state.lock().unwrap().deliveries.is_empty());
        assert_eq!(
            original.wait_result().await.outcome,
            original_result.outcome
        );
        {
            let state = ancestor.inner.state.lock().unwrap();
            assert_eq!(state.deliveries.len(), 1);
            assert!(matches!(
                state.deliveries[&continuation.turn_id().makima_id()]
                    .report
                    .as_ref()
                    .unwrap()
                    .result
                    .outcome,
                TurnOutcome::Completed { .. }
            ));
        }
        parent.close();
        ancestor.close();
        parent_task.await;
        ancestor_task.await;
    });
}

#[test]
fn failed_batch_does_not_treat_existing_backlog_as_recovery() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        for _ in 0..super::MAX_DELIVERY_BATCH + 1 {
            admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        }
        let ticket = schedule_ticket(&actor);
        super::settle(&actor.inner, ticket.turn_id(), None);
        {
            let mut state = actor.inner.state.lock().unwrap();
            assert!(state.delivery_suspended);
            assert_eq!(state.deliveries.len(), super::MAX_DELIVERY_BATCH + 1);
            super::schedule(&actor.inner, &mut state);
            assert!(state.delivery_runs.is_empty());
        }
        actor.close();
        task.await;
    });
}

#[test]
fn consumed_report_is_acknowledged_after_provider_failure() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        let report = delivery(actor.agent_id());
        admit_delivery(&actor.inner, Arc::clone(&report)).unwrap();
        let ticket = schedule_ticket(&actor);
        assert_eq!(super::drain(&actor.inner, ticket.turn_id()).len(), 1);
        super::settle(&actor.inner, ticket.turn_id(), None);
        admit_delivery(&actor.inner, report).unwrap();
        {
            let state = actor.inner.state.lock().unwrap();
            assert!(state.deliveries.is_empty());
            assert!(state.delivery_runs.is_empty());
            assert!(!state.delivery_suspended);
        }
        actor.close();
        task.await;
    });
}

#[test]
fn cancellation_retries_each_unconsumed_report_once() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        let first = schedule_ticket(&actor);
        actor.cancel_turn(first.turn_id()).unwrap();
        assert!(!actor.inner.state.lock().unwrap().delivery_suspended);
        let retry = schedule_ticket(&actor);
        assert_ne!(first.turn_id(), retry.turn_id());
        actor.cancel_turn(retry.turn_id()).unwrap();
        {
            let mut state = actor.inner.state.lock().unwrap();
            assert!(state.delivery_suspended);
            super::schedule(&actor.inner, &mut state);
            assert!(state.delivery_runs.is_empty());
            assert_eq!(state.deliveries.len(), 1);
        }
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        let recovered = schedule_ticket(&actor);
        assert_eq!(super::drain(&actor.inner, recovered.turn_id()).len(), 2);
        actor.cancel_turn(recovered.turn_id()).unwrap();
        assert!(actor.inner.state.lock().unwrap().deliveries.is_empty());
        actor.close();
        task.await;
    });
}

#[test]
fn bounded_admission_and_internal_observation() {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        let envelope = delivery(actor.agent_id());
        let input = envelope.input();
        assert!(input.message.is_empty());
        assert!(input.preamble[0].is_observation());
        assert_eq!(envelope.to_json()["text"], CHILD_TEXT);
        for _ in 0..MAX_PENDING_DELIVERIES {
            admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        }
        assert!(matches!(
            admit_delivery(&actor.inner, delivery(actor.agent_id())),
            Err(DeliveryRejection::Overflow)
        ));
        actor.close();
        assert!(matches!(
            admit_delivery(&actor.inner, envelope),
            Err(DeliveryRejection::ParentClosed)
        ));
        task.await;
    });
}

/// Queues a call result whose message ends with {text}.
fn queue_call_result(actor: &AgentActorHandle, text: String) {
    let call = ModelCall {
        agent: Some(actor.agent_id()),
        ..ModelCall::stub(CALL, CALL)
    };
    let call = CallScope::new(call, &CancelToken::none());
    let result = StoredCallResult {
        status: StoredCallStatus::Finished,
        text,
    };
    let mut state = actor.inner.state.lock().unwrap();
    super::queue_call_result(&actor.inner, &mut state, &call, &result, Vec::new());
}

#[test]
fn waiting_call_results_do_not_use_up_the_inbox_of_child_reports() {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(MockBackend::STRICT),
            None,
            None,
            Some(rx),
        );
        for _ in 0..=MAX_PENDING_DELIVERIES {
            queue_call_result(&actor, CHILD_TEXT.repeat(super::MAX_DELIVERY_BATCH_BYTES));
        }
        admit_delivery(&actor.inner, delivery(actor.agent_id())).unwrap();
        assert_eq!(
            actor.inner.state.lock().unwrap().deliveries.len(),
            MAX_PENDING_DELIVERIES + 2
        );
        actor.close();
        task.await;
    });
}

/// A call result is as long as its tool allows, which can be more than a
/// whole batch of reports.
#[test]
fn a_call_result_over_the_batch_limit_is_delivered_alone() {
    smol::block_on(async {
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        let (actor, task, _start) = deferred_actor(&manager, None);
        let long = "x".repeat(super::MAX_DELIVERY_BATCH_BYTES + 1);
        queue_call_result(&actor, long.clone());
        queue_call_result(&actor, CHILD_TEXT.into());
        let ticket = schedule_ticket(&actor);
        for expected in [long.as_str(), CHILD_TEXT] {
            let delivered = super::drain(&actor.inner, ticket.turn_id());
            let [message] = &delivered[..] else {
                panic!("{delivered:?}");
            };
            assert!(message.user_text().unwrap().ends_with(expected));
        }
        actor.close();
        task.await;
    });
}
