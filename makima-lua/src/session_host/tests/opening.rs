//! What a session comes back with, and that one which does not open leaves
//! nothing behind.

use std::fs;
use std::sync::{Arc, Mutex};

use makima_agent::actor::ConfigChange;
use makima_agent::memory::LONG_SESSION_BYTES;
use makima_agent::permissions::{PermissionAnswer, PermissionCheck};
use makima_agent::plan_state::content_sha256;
use makima_agent::session::OpenSessionError;
use makima_agent::session::writer::StoredSession;
use makima_agent::test_util::{GateCall, GateStore};
use makima_agent::{AgentId, AgentMode, ModeDef, ModeId, SessionMailbox, TurnId};
use makima_config::{DEFAULT_COMPACTION_STRATEGY, ToolKey};
use makima_domain::id::MakimaId;
use makima_domain::{LockExt, ThinkingConfig};
use makima_protocol::rpc::RpcError;
use makima_protocol::session::SESSION_REFUSED_CODE as REFUSED_CODE;
use makima_protocol::session::{OpenParams, OpenReason, OpenSession};
use makima_providers::model::FastSupport;
use makima_providers::{ContentBlock, Message, ModelId, Role};
use makima_storage::StateDir;
use makima_storage::StorageError;
use makima_storage::plans::{
    ApprovedPlan, PLAN_STATE_KEY, PLAN_STATE_VERSION, PlanEntry, PlanSlot,
};
use makima_storage::session_lock::ResumeBlock;
use makima_storage::session_state::{StateChange, StoredStateRecord, StoredTurnOrigin};
use makima_storage::sessions::{HistorySnapshot, SessionError, full_records, journal_records};
use makima_storage::store::fault::FaultStore;
use makima_storage::store::{RecordIn, StoreError, StoreStatus, install};
use serde_json::json;
use test_case::test_case;

use super::super::lock::claim_lock;
use super::super::open::{LOAD_SESSION_FAILED, OPEN_PANICKED, Refusal, load_failure};
use super::super::runtime::{ProviderSource, SessionRuntime, publish_claimed};
use super::{
    Fixture, PROVIDER, STARTUP_MODEL, claim_as_another_process, prepared, push_root_config,
    release, root_config,
};
use crate::provider_usage::ProviderSlot;
use crate::session_control::reserve_config_change;
use crate::test_support::block_on_bounded;

const PROMPT: &str = "must not run";

#[test]
fn prepared_session_is_inert_until_it_is_published() {
    let fixture = Fixture::new();
    let targets = fixture.commands.target_count();
    let prepared = fixture.prepare(fixture.blank());
    let session = prepared.prepared.session();
    let (id, root) = (session.session_id.id(), session.root().id());

    assert_eq!(fixture.commands.target_count(), targets);
    assert!(SessionMailbox::notify(id, PROMPT.into(), false).is_err());
    assert!(session.runner_start_is_pending());
    let stored = prepared.prepared.stored().unwrap();
    assert_eq!(stored.root_agent_id(), Some(root));
}

#[test]
fn publishing_makes_target_mailbox_and_root_known() {
    let fixture = Fixture::new();
    let targets = fixture.commands.target_count();
    let prepared = fixture.prepare(fixture.blank());
    let (id, root) = {
        let session = prepared.prepared.session();
        (session.session_id.id(), session.root().id())
    };
    let target = prepared.commands.handle().id();

    let runtime = publish_claimed(&fixture, prepared).unwrap();

    let (manager, active_root) = runtime.manager_and_root();
    assert_eq!(fixture.commands.target_count(), targets + 1);
    assert_eq!(runtime.id(), id);
    assert_eq!(runtime.commands.target_for_test().id(), target);
    assert_eq!(manager.root_id().unwrap(), root);
    assert_eq!(active_root, root);
    assert!(SessionMailbox::notify(id, "ready".into(), false).is_ok());
    release(runtime);
    // Looking for the selected agent forgets the roots that are gone.
    fixture.orchestration.select(None);
    assert_eq!(fixture.commands.target_count(), targets);
    assert!(SessionMailbox::notify(id, "late".into(), false).is_err());
}

#[test]
fn every_session_has_a_manager_of_its_own() {
    let fixture = Fixture::new();
    let sessions = [(); 2].map(|()| fixture.runtime(fixture.blank()));
    let generations = sessions.each_ref().map(|runtime| {
        let (manager, root) = runtime.manager_and_root();
        assert_eq!(manager.root_id().unwrap(), root);
        manager.generation()
    });
    assert_ne!(generations[0], generations[1]);
    sessions.into_iter().for_each(release);
}

/// A turn an earlier process left in each of two agents.
struct Interrupted {
    session: StoredSession,
    root: (AgentId, TurnId),
    child: (AgentId, TurnId),
}

fn interrupted(fixture: &Fixture) -> Interrupted {
    const CHILD_KEY: &str = "recovered-child";
    const TOOL: &str = "interrupted-tool";
    let mut session = fixture.blank();
    let root = AgentId::generate();
    let child = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let mut record = session.agents()[&root].clone();
    record.id = child;
    record.parent = Some(root);
    record.depth = 1;
    record.transcript_key = CHILD_KEY.into();
    record.label = Some(CHILD_KEY.into());
    let seq = session.agent_revisions().last().unwrap().0 + 1;
    record.created_seq = seq;
    record.updated_seq = seq;
    session.push_agent_revision(seq, record);
    let tool_call = Message {
        role: Role::Assistant,
        content: vec![ContentBlock::tool_use(TOOL, TOOL, json!({}))],
        ..Default::default()
    };
    session.replace_messages(vec![tool_call.clone()]);
    session.replace_journal_histories(&[(child, HistorySnapshot::new(vec![tool_call]))].into());
    let [root, child] = [root, child].map(|agent| (agent, TurnId::generate()));
    for (offset, (agent, turn)) in [(1, root), (2, child)] {
        session.push_state(StoredStateRecord {
            seq: seq + offset,
            agent: Some(agent),
            generation: 0,
            change: StateChange::Admitted {
                turn,
                origin: StoredTurnOrigin::User,
            },
        });
    }
    Interrupted {
        session,
        root,
        child,
    }
}

#[test_case(false; "fresh_session")]
#[test_case(true; "restored_graph")]
fn session_keeps_every_configured_agent_limit(restored: bool) {
    const CONCURRENT: usize = 2;
    const DEPTH: usize = 3;
    const CHILDREN: usize = 5;
    const ACTIVE: usize = 7;
    const RETAINED: usize = 11;
    let fixture = Fixture::with(|ctx| {
        ctx.config.max_concurrent_agent_turns = CONCURRENT;
        ctx.config.max_agent_depth = DEPTH;
        ctx.config.max_children_per_agent = CHILDREN;
        ctx.config.max_active_agents = ACTIVE;
        ctx.config.max_retained_agents = RETAINED;
    });
    let session = if restored {
        interrupted(&fixture).session
    } else {
        fixture.blank()
    };
    let runtime = fixture.runtime(session);
    let limits = runtime.manager_and_root().0.limits();
    assert_eq!(limits.max_concurrent_agent_turns, CONCURRENT);
    assert_eq!(limits.max_agent_depth, DEPTH);
    assert_eq!(limits.max_children_per_agent, CHILDREN);
    assert_eq!(limits.max_active_agents, ACTIVE);
    assert_eq!(limits.max_retained_agents, RETAINED);
    release(runtime);
}

fn open_calls(messages: &[Message]) -> usize {
    let blocks = messages.last().unwrap().content.iter();
    blocks
        .filter(|block| matches!(block, ContentBlock::ToolUse { .. }))
        .count()
}

#[test]
fn recovery_keeps_pending_turns_until_activation() {
    const DRAFT: &str = "unsent draft";
    let fixture = Fixture::new();
    let Interrupted {
        mut session,
        root,
        child,
    } = interrupted(&fixture);
    session.meta.input_draft = Some(DRAFT.into());
    session.save(&fixture.storage).unwrap();
    let id = session.id;
    let prepared = fixture.prepare(session);
    assert!(prepared.prepared.session().runner_start_is_pending());
    assert_eq!(fixture.load(id).root_agent_id(), Some(root.0));
    assert!(SessionMailbox::notify(id, PROMPT.into(), false).is_err());
    let before = prepared.prepared.stored().unwrap().history_snapshot();

    let runtime = publish_claimed(&fixture, prepared).unwrap();

    assert!(runtime.session.runner_start_is_pending());
    let loaded = fixture.load(id);
    let view = loaded.latest_state().unwrap();
    for (agent, turn) in [root, child] {
        let scope = &view.scopes[&Some(agent)];
        assert!(scope.results.is_empty());
        assert!(scope.admitted.contains_key(&turn));
    }
    assert_eq!(open_calls(loaded.messages()), 1);
    let child_key = &loaded.agents()[&child.0].transcript_key;
    let child_history = loaded.subagent_history_snapshot(child_key).unwrap();
    assert_eq!(open_calls(&child_history.messages), 1);
    let (manager, root_id) = runtime.manager_and_root();
    assert_eq!(root_id, root.0);
    assert!(manager.actor(root.0).is_ok());
    assert!(manager.actor(child.0).is_err());
    assert_eq!(manager.node(child.0).unwrap().parent_id, Some(root.0));
    let history = runtime.session.shared_history().load_full();
    assert_eq!(history.epoch, before.epoch);
    assert!(Arc::ptr_eq(&history.messages, &before.messages));
    assert_eq!(history.messages, loaded.history_snapshot().messages);
    assert_eq!(loaded.meta.input_draft.as_deref(), Some(DRAFT));

    runtime.session.activate();

    let ticket = manager.actor(root.0).unwrap().latest_ticket().unwrap();
    assert_eq!(ticket.turn_id(), root.1);
    release(runtime);
}

#[test]
fn stored_session_is_read_again_under_its_lease() {
    const STALE_TEXT: &str = "stale preloaded history";
    const CURRENT_TEXT: &str = "final checkpoint after teardown";
    const CURRENT_DRAFT: &str = "latest saved draft";
    let fixture = Fixture::new();
    let mut current = fixture.rooted(fixture.blank());
    current.replace_messages(vec![Message::user(STALE_TEXT.into())]);
    current.save(&fixture.storage).unwrap();
    let stale = fixture.load(current.id);
    let lease = claim_lock(&fixture.storage, &current.id).unwrap();
    let mut config = root_config(&current);
    config.workflow = true;
    push_root_config(&mut current, config);
    current.replace_messages(vec![Message::user(CURRENT_TEXT.into())]);
    current.meta.input_draft = Some(CURRENT_DRAFT.into());
    current.save(&fixture.storage).unwrap();
    lease.release().unwrap();
    let texts = |session: &StoredSession| -> Vec<_> {
        let messages = session.messages().iter();
        messages
            .map(|message| message.user_text().map(str::to_owned))
            .collect()
    };

    let prepared = fixture.prepare(stale);

    let recovered = prepared.prepared.stored().unwrap();
    assert_eq!(recovered.root_agent_id(), current.root_agent_id());
    assert_eq!(texts(recovered), [Some(CURRENT_TEXT.to_owned())]);
    assert_eq!(recovered.meta.input_draft.as_deref(), Some(CURRENT_DRAFT));
    let runtime = publish_claimed(&fixture, prepared).unwrap();
    let config = runtime.session.root().effective_config().unwrap().unwrap();
    assert!(config.workflow);
    assert_eq!(texts(&fixture.load(current.id)), texts(&current));
    release(runtime);
}

#[test_case(true; "loaded")]
#[test_case(false; "as_it_was_saved")]
fn deleted_session_is_not_brought_back(reload: bool) {
    let fixture = Fixture::new();
    let mut session = fixture.blank();
    session.save(&fixture.storage).unwrap();
    let id = session.id;
    let stale = if reload { fixture.load(id) } else { session };
    assert!(stale.checkpoint_required());
    StoredSession::delete(id, &fixture.storage).unwrap();

    assert!(fixture.host.open_seed_for_test(stale, None).is_err());

    assert!(matches!(
        StoredSession::load(id, &fixture.storage),
        Err(SessionError::Storage(StorageError::NotFound(_)))
    ));
    assert!(claim_lock(&fixture.storage, &id).is_ok());
}

/// An outage and a session that somebody has are waited for. What is refused
/// for good is not, and must not look like either. A locked database is no
/// owner of the session.
#[test_case(StoreError::Disconnected.into(), -32012; "outage")]
#[test_case(StorageError::from(StoreError::Disconnected).into(), -32012; "outage in storage")]
#[test_case(SessionError::from(StoreError::Disconnected).into(), -32012; "outage in loading")]
#[test_case(SessionError::from(StorageError::from(StoreError::Disconnected)).into(), -32012; "outage in storage in loading")]
#[test_case(OpenSessionError::Busy(MakimaId::generate()), -32016; "busy")]
#[test_case(ResumeBlock::OpenElsewhere.into(), -32016; "open elsewhere")]
#[test_case(StoreError::Busy.into(), REFUSED_CODE; "locked database")]
#[test_case(StoreError::Timeout.into(), REFUSED_CODE; "timeout")]
#[test_case(SessionError::from(StoreError::Busy).into(), REFUSED_CODE; "locked database in loading")]
#[test_case(SessionError::from(StorageError::NotFound(String::new())).into(), REFUSED_CODE; "not found")]
#[test_case(ResumeBlock::OtherCwd(String::new()).into(), REFUSED_CODE; "other directory")]
fn why_a_session_did_not_open_crosses_as_it_always_did(error: OpenSessionError, code: i64) {
    let fixture = Fixture::new();
    let refusal = load_failure(&fixture.storage, OpenReason::Startup, error);
    let sent = RpcError::from(refusal.clone());
    assert_eq!(
        (sent.code, sent.message.as_str()),
        (code, refusal.message.as_str())
    );
    let known_here = Refusal {
        unreadable: false,
        ..refusal
    };
    assert_eq!(Refusal::from(sent), known_here);
}

#[test]
fn corrupt_session_is_refused_and_left_as_it_is() {
    const CORRUPT: &str = "not a session checkpoint";
    const CORRUPT_KIND: &str = "corrupt";
    let fixture = Fixture::new();
    let mut session = fixture.blank();
    session.save(&fixture.storage).unwrap();
    let store = fixture.storage.store().unwrap();
    let id = session.id.to_string();
    let lease = claim_lock(&fixture.storage, &session.id).unwrap();
    let base_ord = store.journal_head(&id).unwrap().unwrap().next_ord;
    let corrupt = || RecordIn {
        kind: CORRUPT_KIND.into(),
        payload: CORRUPT.into(),
    };
    store
        .append(lease.lease(), &id, base_ord, vec![corrupt(), corrupt()])
        .unwrap();
    lease.release().unwrap();
    let corrupted = fixture.payloads(session.id);

    assert!(
        fixture
            .host
            .open_seed_for_test(session.clone(), None)
            .is_err()
    );

    assert_eq!(fixture.payloads(session.id), corrupted);
    assert!(claim_lock(&fixture.storage, &session.id).is_ok());
}

#[test]
fn unsaved_session_keeps_its_draft() {
    const DRAFT: &str = "unsaved draft";
    let fixture = Fixture::new();
    let mut session = fixture.blank();
    session.meta.input_draft = Some(DRAFT.into());
    let id = session.id;
    let prepared = fixture.prepare(session);
    let stored = prepared.prepared.stored().unwrap();
    assert_eq!(stored.meta.input_draft.as_deref(), Some(DRAFT));
    let runtime = publish_claimed(&fixture, prepared).unwrap();
    let shown = runtime.projection();
    let draft = shown.draft(None).map(|draft| draft.text());
    assert_eq!(draft, Some(DRAFT));
    assert!(StoredSession::load(id, &fixture.storage).is_err());
    release(runtime);
}

#[test]
fn recovery_restores_the_root_config_that_was_saved() {
    const DIRECTORY: &str = "durable-cwd";
    const LABEL: &str = "stored build";
    const MODE_PROMPT: &str = "stored mode prompt";
    const TOOL: &str = "read";
    let fixture = Fixture::with(|ctx| {
        let mut startup = prepared(ModelId::new(PROVIDER, STARTUP_MODEL), 1);
        startup.model.fast_support = Some(FastSupport::Supported);
        ctx.model_slot = ProviderSlot::new(startup.model, startup.provider).0;
    });
    let mut session = fixture.rooted(fixture.blank());
    let mut stored = root_config(&session);
    let cwd = fixture.dir.path().join(DIRECTORY);
    fs::create_dir(&cwd).unwrap();
    stored.cwd = cwd.to_string_lossy().into_owned();
    stored.fast = true;
    stored.workflow = true;
    stored.thinking = Some(ThinkingConfig::Off.into());
    stored.mode.label = LABEL.into();
    stored.mode.system_prompt = Some(MODE_PROMPT.into());
    stored.mode.tools = Some(vec![TOOL.into()]);
    push_root_config(&mut session, stored.clone());
    session.set_cwd(stored.cwd.clone());
    fixture.append(&session);

    let prepared = fixture
        .prepare_seed(session, ProviderSource::default(), |options| {
            options.expected_cwd = Some(stored.cwd.clone());
        })
        .unwrap();
    let runtime = publish_claimed(&fixture, prepared).unwrap();

    let config = runtime.session.root().effective_config().unwrap().unwrap();
    assert_eq!(config.context.cwd(), cwd);
    assert!(config.fast);
    assert!(config.workflow);
    assert_eq!(config.thinking, ThinkingConfig::Off);
    let mode = config.mode_def.as_ref().unwrap();
    assert_eq!(mode.stored_snapshot(&config.mode), stored.mode);
    assert_eq!(runtime.projection().cwd(), stored.cwd);
    stored.options = runtime.coordinator.read().options().config_values();
    stored.compaction = Some(DEFAULT_COMPACTION_STRATEGY.into());
    assert_eq!(root_config(&fixture.load(runtime.id())), stored);
    release(runtime);
}

#[test]
fn stored_permission_rules_hold_before_the_first_turn() {
    const TOOL: &str = "bash";
    const COMMAND: &str = "cargo test";
    let fixture = Fixture::new();
    let current = fixture.runtime(fixture.blank());
    let tool = ToolKey::native(TOOL);
    let rules = &current.session.permissions;
    rules.apply_decision(&tool, &[COMMAND.into()], &PermissionAnswer::AllowSession);
    let mut next = fixture.blank();
    next.meta.session_rules = rules.snapshot().stored_rules();
    assert!(next.messages().is_empty());

    let prepared = fixture.prepare(next);

    let check = prepared
        .prepared
        .session()
        .permissions
        .check(&tool, COMMAND, None);
    assert!(matches!(check, PermissionCheck::Allowed));
    release(current);
}

/// A session whose plan is gone before it opens works on none. While it is
/// open the plan can go too, and the next client that finds it open hears so.
#[test]
fn opened_session_tells_whether_its_plan_file_is_missing() {
    const PLAN: &str = "working-plan.md";
    let fixture = Fixture::new();
    let mut session = fixture.rooted(fixture.blank());
    let root = session.root_agent_id().unwrap();
    let plan = fixture.dir.path().join(PLAN);
    fs::write(&plan, PROMPT).unwrap();
    let mut config = root_config(&session);
    config.mode =
        ModeDef::default_for(ModeId::Plan).stored_snapshot(&AgentMode::Plan(plan.clone()));
    push_root_config(&mut session, config);
    let entry = PlanEntry {
        path: plan.clone(),
        written: false,
        approved: None,
        staged_model: None,
        model_picked: false,
    };
    session.push_state(StoredStateRecord {
        seq: session.next_state_seq(),
        agent: None,
        generation: 0,
        change: StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(serde_json::to_value(PlanSlot::from([(root, entry)])).unwrap()),
        },
    });
    fixture.host.append_for_test(&session);
    let open = || {
        block_on_bounded(fixture.host.open(OpenParams {
            session: OpenSession::Stored { id: session.id },
            reason: OpenReason::Tab,
            in_place_of: None,
            beside: None,
            previous: None,
        }))
        .unwrap()
    };

    assert!(!open().plan_missing);
    fs::remove_file(plan).unwrap();
    assert!(open().plan_missing);
}

#[test]
fn refused_claim_cannot_rewrite_session_or_approved_plan() {
    const OWNER_CONTENT: &str = "written by lock owner";
    const LOSER_CONTENT: &str = "stale losing snapshot";
    const PLAN: &str = "active-approved-plan.md";
    let fixture = Fixture::new();
    let mut owner = fixture.rooted(fixture.blank());
    let (id, root) = (owner.id, owner.root_agent_id().unwrap());
    let plan = fixture.dir.path().join(PLAN);
    fs::write(&plan, OWNER_CONTENT).unwrap();
    owner.push_message(Message::user(OWNER_CONTENT.into()));
    owner.save(&fixture.storage).unwrap();
    let before = fixture.payloads(id);
    let lease = claim_lock(&fixture.storage, &id).unwrap();
    let mut loser = owner.clone();
    loser.replace_messages(vec![Message::user(LOSER_CONTENT.into())]);
    let mut config = root_config(&loser);
    config.mode =
        ModeDef::default_for(ModeId::Plan).stored_snapshot(&AgentMode::Plan(plan.clone()));
    push_root_config(&mut loser, config);
    let plans = PlanSlot::from([(
        root,
        PlanEntry {
            path: plan.clone(),
            written: true,
            approved: Some(ApprovedPlan {
                content: LOSER_CONTENT.into(),
                sha256: content_sha256(LOSER_CONTENT),
            }),
            staged_model: None,
            model_picked: false,
        },
    )]);
    loser.push_state(StoredStateRecord {
        seq: loser.next_state_seq(),
        agent: None,
        generation: 0,
        change: StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(serde_json::to_value(plans).unwrap()),
        },
    });

    assert!(fixture.host.open_seed_for_test(loser, None).is_err());

    assert_eq!(fs::read_to_string(&plan).unwrap(), OWNER_CONTENT);
    assert_eq!(fixture.payloads(id), before);
    lease.release().unwrap();
}

#[test]
fn session_that_failed_to_publish_is_not_exposed() {
    let fixture = Fixture::new();
    let mut session = interrupted(&fixture).session;
    session.save(&fixture.storage).unwrap();
    let prepared = fixture.prepare(session);
    let id = prepared.prepared.session().session_id.id();
    let targets = fixture.commands.target_count();
    let before = fixture.payloads(id);
    let writer = prepared.prepared.writer().unwrap();
    block_on_bounded(writer.close()).unwrap();

    assert!(publish_claimed(&fixture, prepared).is_err());

    assert!(SessionMailbox::notify(id, PROMPT.into(), false).is_err());
    claim_lock(&fixture.storage, &id)
        .unwrap()
        .release()
        .unwrap();
    assert_eq!(fixture.commands.target_count(), targets);
    assert_eq!(fixture.payloads(id), before);
}

/// A new session whose activation met an outage stops its writer, so what it
/// could not publish never lands once the store is back.
#[test]
fn new_session_that_failed_to_publish_stops_its_writer() {
    let fixture = Fixture::new();
    let fault = Arc::new(FaultStore::new(fixture.storage.store().unwrap()));
    install(&fixture.storage, fault.clone());
    let prepared = fixture.prepare(fixture.blank());
    let writer = prepared.prepared.session().writer().unwrap();
    fault.set_status(Some(StoreStatus::Disconnected { since_ms: 1 }));
    fault.fail_writes(Some(StoreError::Disconnected));
    fault.fail_reads(Some(StoreError::Disconnected));

    assert!(publish_claimed(&fixture, prepared).is_err());

    assert!(block_on_bounded(writer.settle()).is_err());
    fault.fail_writes(None);
    fault.fail_reads(None);
    fault.set_status(None);
}

/// An open that panics still answers, so the session can be opened again.
#[test]
fn panicking_open_answers_and_lets_the_session_go() {
    const OPEN_BUG: &str = "open bug";
    let fixture = Fixture::new();
    let id = fixture.blank().id;
    let opened = fixture.host.open_with(move |host| {
        let _opening = host.begin_opening(id)?;
        panic!("{OPEN_BUG}")
    });

    let refusal = block_on_bounded(opened).unwrap_err();

    assert_eq!(refusal.message, OPEN_PANICKED);
    assert!(!fixture.host.0.opening.lock_unpoisoned().contains(&id));
}

fn commit(runtime: &SessionRuntime, change: ConfigChange) {
    let root = runtime.session.root();
    let ticket = reserve_config_change(root, None, &runtime.coordinator, None).unwrap();
    block_on_bounded(ticket.commit_change(change)).unwrap();
}

/// The orchestration learns of a root again only when its directory changed:
/// everything else it reads from the agent.
#[test]
fn root_is_registered_again_only_in_another_directory() {
    let fixture = Fixture::new();
    let mut runtime = fixture.runtime(fixture.blank());
    let first = runtime.registered.clone().unwrap();
    commit(&runtime, ConfigChange::ToggleWorkflow);
    runtime.register(&fixture.orchestration);
    assert!(Arc::ptr_eq(runtime.registered.as_ref().unwrap(), &first));
    let elsewhere = tempfile::tempdir().unwrap();
    let elsewhere = elsewhere.path().canonicalize().unwrap();
    let moves = ConfigChange::WorkingDirectory(elsewhere.clone());

    commit(&runtime, moves);
    runtime.register(&fixture.orchestration);

    assert_eq!(*runtime.registered.clone().unwrap(), elsewhere);
    release(runtime);
}

/// An open session need not be saved yet, and one that nobody has is no
/// session.
#[test]
fn deleting_an_open_session_that_was_never_saved_succeeds() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    assert!(StoredSession::load(id, &fixture.storage).is_err());
    assert_eq!(block_on_bounded(fixture.host.delete(id)), Ok(()));
    assert!(block_on_bounded(fixture.host.delete(MakimaId::generate())).is_err());
}

/// The TUI has the only copy of it when its worker is gone.
#[test]
fn an_unsaved_session_opens_again_from_what_its_client_has() {
    const DRAFT: &str = "typed before the worker was gone";
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let shown = fixture.live(id, |runtime| {
        let journal = runtime.session.manager.journal();
        journal.set_draft(MakimaId::generate(), None, Some(DRAFT.into()), None);
        full_records(&runtime.projection().to_session()).unwrap()
    });
    let records = shown.into_iter().map(|record| record.payload).collect();
    drop(fixture);
    let after = Fixture::new();
    let opened = after.host.open(OpenParams {
        session: OpenSession::Unsaved { id, records },
        reason: OpenReason::Reload,
        in_place_of: None,
        beside: None,
        previous: None,
    });
    assert_eq!(block_on_bounded(opened).unwrap().session_id, id);
    let draft = after.live(id, |runtime| {
        let shown = runtime.projection();
        shown.draft(None).map(|draft| draft.text().to_owned())
    });
    assert_eq!(draft.as_deref(), Some(DRAFT));
    assert!(StoredSession::load(id, &after.storage).is_err());
}

/// The daemon says which id its thread gets, and finds it in the store later.
#[test_case(true ; "named_by_the_daemon")]
#[test_case(false ; "of_a_tab")]
fn only_a_session_that_somebody_counts_on_is_saved_at_once(is_named: bool) {
    let fixture = Fixture::new();
    let opened = fixture.host.open(OpenParams {
        session: OpenSession::New {
            model: None,
            id: is_named.then(MakimaId::generate),
        },
        reason: OpenReason::Startup,
        in_place_of: None,
        beside: None,
        previous: None,
    });
    let id = block_on_bounded(opened).unwrap().session_id;
    let writer = fixture.live(id, |runtime| runtime.checkpoint.clone());
    block_on_bounded(writer.settle()).unwrap();
    assert_eq!(StoredSession::load(id, &fixture.storage).is_ok(), is_named);
}

/// A daemon that died before it had its new thread on record starts it again.
/// What has content is another session.
#[test_case(false ; "nothing_was_said")]
#[test_case(true ; "something_was_said")]
fn a_named_session_begins_once_more_while_it_is_empty(has_content: bool) {
    let fixture = Fixture::new();
    let mut session = fixture.blank();
    if has_content {
        session.push_message(Message::user(PROMPT.into()));
    }
    session.save(&fixture.storage).unwrap();
    let id = session.id;
    let new = OpenSession::New {
        model: None,
        id: Some(id),
    };
    let opened = open_as(&fixture, new, OpenReason::Startup);
    let expected = match has_content {
        true => Err(OpenSessionError::Exists(id).to_string()),
        false => Ok(id),
    };
    assert_eq!(opened.map_err(|refusal| refusal.message), expected);
}

/// The worker of the daemon that died had claimed it, and saved nothing yet.
#[test]
fn a_named_session_waits_for_the_lease_of_a_worker_that_died() {
    let fixture = Fixture::new();
    let id = MakimaId::generate();
    claim_as_another_process(&fixture.storage, id);
    let new = OpenSession::New {
        model: None,
        id: Some(id),
    };
    let opened = open_as(&fixture, new, OpenReason::Startup);
    assert_eq!(opened.map_err(|refusal| refusal.message), Ok(id));
}

/// Records a change that only a later makima knows, so the log of {id} cannot
/// be loaded.
fn append_unreadable_record(storage: &StateDir, id: MakimaId) {
    const UNKNOWN_CHANGE: &str = r#"{"t":"state","d":{"seq":99,"agent":null,"generation":0,"change":{"kind":"from_later"}}}"#;
    let store = storage.store().unwrap();
    let lease = claim_lock(storage, &id).unwrap();
    let id = id.to_string();
    let head = store.journal_head(&id).unwrap().unwrap();
    let records = journal_records(UNKNOWN_CHANGE.as_bytes()).unwrap();
    store
        .append(lease.lease(), &id, head.next_ord, records)
        .unwrap();
    lease.release().unwrap();
}

fn open_as(
    fixture: &Fixture,
    session: OpenSession,
    reason: OpenReason,
) -> Result<MakimaId, Refusal> {
    let opened = fixture.host.open(OpenParams {
        session,
        reason,
        in_place_of: None,
        beside: None,
        previous: None,
    });
    block_on_bounded(opened).map(|opened| opened.session_id)
}

#[test_case(OpenReason::Tab; "a_tab")]
#[test_case(OpenReason::Planning; "the_planning_session")]
fn unreadable_session_says_that_it_failed_to_load(reason: OpenReason) {
    let fixture = Fixture::new();
    let id = fixture.saved_blank().id;
    append_unreadable_record(&fixture.storage, id);
    let refusal = open_as(&fixture, OpenSession::Stored { id }, reason).unwrap_err();
    assert!(
        refusal.message.starts_with(LOAD_SESSION_FAILED),
        "{refusal:?}"
    );
}

/// `-l` must not lock the user out when this build cannot read the last
/// session. Asking for a session by its id reports the reason.
#[test_case(true; "last_session")]
#[test_case(false; "session_by_id")]
fn startup_on_an_unreadable_session(last: bool) {
    let fixture = Fixture::new();
    let id = fixture.saved_blank().id;
    append_unreadable_record(&fixture.storage, id);
    let session = if last {
        OpenSession::Latest { id }
    } else {
        OpenSession::Stored { id }
    };
    let opened = open_as(&fixture, session, OpenReason::Startup);
    if last {
        assert_ne!(opened.unwrap(), id);
    } else {
        assert!(opened.unwrap_err().unreadable);
    }
}

#[derive(Clone, Copy)]
enum Refused {
    OpenElsewhere,
    StoreGone,
}

/// Only a log that cannot be read is worth a new session. For any other
/// reason the last one is still there, and the user has to know why it did
/// not open.
#[test_case(Refused::OpenElsewhere; "open_elsewhere")]
#[test_case(Refused::StoreGone; "store_gone")]
fn last_session_that_is_refused_starts_no_other(refused: Refused) {
    let fixture = Fixture::new();
    let id = fixture.saved_blank().id;
    let inner = fixture.storage.store().unwrap();
    let fault = Arc::new(FaultStore::new(Arc::clone(&inner)));
    match refused {
        Refused::OpenElsewhere => drop(claim_as_another_process(&fixture.storage, id)),
        Refused::StoreGone => fault.fail_reads(Some(StoreError::Disconnected)),
    }
    let claimed = Arc::new(Mutex::new(Vec::new()));
    let claims = Arc::clone(&claimed);
    let gate = GateStore::new(fault, move |call| {
        if let GateCall::Claim(id) = call {
            claims.lock_unpoisoned().push(id.to_owned());
        }
        Ok(())
    });
    install(&fixture.storage, Arc::new(gate));
    let opened = open_as(&fixture, OpenSession::Latest { id }, OpenReason::Startup);
    install(&fixture.storage, inner);
    let refusal = opened.unwrap_err();
    match refused {
        Refused::OpenElsewhere => assert!(refusal.busy, "{refusal:?}"),
        Refused::StoreGone => assert!(refusal.disconnected, "{refusal:?}"),
    }
    assert_eq!(*claimed.lock_unpoisoned(), [id.to_string()]);
}

/// The clients of a daemon do not say when they have drawn a session.
#[test_case(true; "in_the_daemon")]
#[test_case(false; "in_a_terminal")]
fn a_worker_of_the_daemon_gives_load_memory_back_at_once(is_daemons: bool) {
    let fixture = Fixture::with(|ctx| ctx.is_daemons = is_daemons);
    let mut session = fixture.blank();
    session.push_message(Message::user("x".repeat(LONG_SESSION_BYTES)));
    session.save(&fixture.storage).unwrap();
    let opened = open_as(
        &fixture,
        OpenSession::Stored { id: session.id },
        OpenReason::Startup,
    );
    fixture.host.activate(&opened.unwrap().to_string());
    let left = fixture.live(session.id, |runtime| runtime.session.release_load_memory());
    assert_eq!(left, !is_daemons);
}
