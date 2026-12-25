use std::{
    future::Future,
    io::{self, ErrorKind},
    time::{Duration, Instant},
};

use futures::future::BoxFuture;
use futures_lite::future::race;
use makima_agent::manager::{ManagerError, RetainedTurn};
use makima_agent::{CompactionOutcome, CompactionStatus};
use makima_agent::{
    CurrentManagedTurn, PromptWaitError, TurnCancellationReason, TurnId, TurnTicket,
};
use makima_lua_macro::{lua_class, lua_fn};
use makima_storage::session_state::StoredOffloadRef;
use mlua::{Lua, UserDataRef, Value as LuaValue};
use serde::{Deserialize, Serialize};
use smol::Timer;

use super::authority::{authorize, observe};
use super::projection::TurnResultView;
use super::{LuaAgent, LuaAgentCompaction, LuaAgentTurn, compaction_guard};
use crate::agent_errors::AgentApiError;
use crate::api::ui::view::RetryView;
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::{from_lua, into_lua_serde};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::orchestration;
use crate::runtime::CANCELLED_MSG;

const UNSETTLED_TURN_RESULT: &str = "turn has no settled result";

/// `AgentTurn:wait` and `AgentCompaction:wait` options.
#[derive(Deserialize)]
struct WaitOpts {
    timeout: Option<u64>,
}

fn wait_timeout(opts: Option<LuaValue>) -> mlua::Result<Option<Duration>> {
    Ok(opts
        .map(from_lua::<WaitOpts>)
        .transpose()?
        .and_then(|opts| opts.timeout)
        .map(Duration::from_secs))
}

/// How a compaction settled: `{ status, context_size?, error? }`.
#[derive(Serialize)]
struct CompactionResult {
    status: CompactionStatus,
    context_size: Option<u32>,
    error: Option<String>,
}

into_lua_serde!(CompactionResult);

impl From<&CompactionOutcome> for CompactionResult {
    fn from(outcome: &CompactionOutcome) -> Self {
        Self {
            status: outcome.status(),
            context_size: outcome.context_size(),
            error: outcome.error().map(str::to_owned),
        }
    }
}

pub(super) fn observe_turn(
    lua: &Lua,
    agent: &LuaAgent,
    turn: Option<TurnId>,
) -> Result<Option<RetainedTurn>, ManagerError> {
    agent
        .manager
        .observe_retained_turn(&agent.manager.reference(agent.id), turn, |reference| {
            resolve_payload(lua, agent, reference)
        })
}

fn resolve_payload(
    lua: &Lua,
    agent: &LuaAgent,
    reference: &StoredOffloadRef,
) -> io::Result<Vec<u8>> {
    let denied = || {
        io::Error::new(
            ErrorKind::PermissionDenied,
            "stored result is outside the authorized session",
        )
    };
    let root = agent.manager.root().map_err(|_| denied())?;
    let services = orchestration::services(lua).ok_or_else(denied)?;
    let template = services.template(&root).map_err(|_| denied())?;
    if template.session_id.as_ref().map(|session| session.id()) != Some(reference.session) {
        return Err(denied());
    }
    let name = reference.path.to_str().ok_or_else(denied)?;
    let store = template.offload.as_ref().ok_or_else(denied)?;
    store.read(name, reference.bytes)
}

impl LuaAgentTurn {
    fn current_ticket(&self, lua: &Lua) -> Result<Option<TurnTicket>, ManagerError> {
        if let RetainedTurn::Ticket(ticket) = &self.turn {
            return Ok(Some(ticket.clone()));
        }
        if let Some(ticket) = self.resolved.get() {
            return Ok(Some(ticket.clone()));
        }
        match observe_turn(lua, &self.agent, Some(self.turn.turn_id()))? {
            Some(RetainedTurn::Ticket(ticket)) => {
                Ok(Some(self.resolved.get_or_init(|| ticket).clone()))
            }
            _ => Ok(None),
        }
    }
}

/// Read the stable turn ID.
/// @return (string?, string?) Turn ID.
#[lua_fn(name = "id")]
fn turn_id(_lua: &Lua, this: &LuaAgentTurn) -> mlua::Result<Pair<String>> {
    Ok((Some(this.turn.turn_id().to_string()), None))
}

/// Read the target agent ID.
/// @return (string?, string?) Agent ID.
#[lua_fn(name = "agent_id")]
fn turn_agent_id(_lua: &Lua, this: &LuaAgentTurn) -> mlua::Result<Pair<String>> {
    Ok((Some(this.agent.identity()), None))
}

fn turn_result(ticket: &TurnTicket) -> mlua::Result<Pair<TurnResultView>> {
    let result = try_pair!(ticket.peek_result().ok_or(UNSETTLED_TURN_RESULT));
    Ok((Some(TurnResultView::from(&result)), None))
}

/// Read a retained result without waiting or consuming it.
/// @param ctx LuaCtx Invocation context.
/// @return (table?, string?) Nil without error while pending.
#[lua_fn(name = "result")]
fn ticket_result(
    lua: &Lua,
    this: &LuaAgentTurn,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<TurnResultView>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, &this.agent));
    match try_pair!(this.current_ticket(lua)) {
        Some(ticket) if ticket.peek().is_some() => turn_result(&ticket),
        _ => Ok((None, None)),
    }
}

/// Read the reply's text without waiting, as far as it has streamed. Once the
/// turn settles this is the result's `text`.
/// @param ctx LuaCtx Invocation context.
/// @return (string?, string?) The text, empty before the first word arrives, or nil and an error.
#[lua_fn(name = "text")]
fn ticket_text(
    lua: &Lua,
    this: &LuaAgentTurn,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<String>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, &this.agent));
    let ticket = try_pair!(this.current_ticket(lua));
    Ok((
        Some(ticket.map(|ticket| ticket.text()).unwrap_or_default()),
        None,
    ))
}

/// Read the retry the turn waits for without waiting: a request to the
/// provider failed and is sent again. It ends when a reply starts to arrive.
/// @param ctx LuaCtx Invocation context.
/// @return (table?, string?) `{ message, attempt, deadline_ms }` as in the `retry` of `makima.ui.agent_view`, with `deadline_ms` in unix milliseconds. Nil without an error while there is none.
#[lua_fn(name = "retry")]
fn ticket_retry(
    lua: &Lua,
    this: &LuaAgentTurn,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<RetryView>> {
    compaction_guard(&ctx, None)?;
    try_pair!(observe(lua, &ctx, &this.agent));
    let ticket = try_pair!(this.current_ticket(lua));
    Ok((
        ticket
            .and_then(|ticket| ticket.retry())
            .map(RetryView::from),
        None,
    ))
}

/// A wait in the parent's own turn hands the result to its model, which makes
/// the queued delivery redundant. Plain result reads leave the delivery alone.
fn withdraw_delivery(active: Option<&CurrentManagedTurn>, turn_id: TurnId) {
    if let Some(active) = active
        && !active.tool_call().is_some_and(|call| call.is_moved())
        && let Ok(parent) = active.manager().actor(active.agent_id())
    {
        parent.withdraw_child_delivery(turn_id);
    }
}

/// Wait for this exact turn. Timeout stops waiting, not the agent. A wait that
/// returns a result in the recorded parent's own turn withdraws the queued
/// child-result delivery for that turn.
/// @param ctx LuaCtx Invocation context.
/// @param opts table? timeout is a nonnegative integer number of seconds. Zero returns nil, nil while pending; positive timeout returns nil and "agent turn wait timed out" without cancelling work.
/// @return (table?, string?) Per-turn result or error.
#[lua_fn(name = "wait")]
async fn ticket_wait(
    lua: Lua,
    this: UserDataRef<LuaAgentTurn>,
    ctx: UserDataRef<LuaCtx>,
    opts: Option<LuaValue>,
) -> mlua::Result<Pair<TurnResultView>> {
    wait_for_ticket(lua, this, ctx, opts).await
}

fn wait_for_ticket(
    lua: Lua,
    this: UserDataRef<LuaAgentTurn>,
    ctx: UserDataRef<LuaCtx>,
    opts: Option<LuaValue>,
) -> BoxFuture<'static, mlua::Result<Pair<TurnResultView>>> {
    Box::pin(wait_for_ticket_inner(lua, this, ctx, opts))
}

async fn wait_for_ticket_inner(
    lua: Lua,
    this: UserDataRef<LuaAgentTurn>,
    ctx: UserDataRef<LuaCtx>,
    opts: Option<LuaValue>,
) -> mlua::Result<Pair<TurnResultView>> {
    compaction_guard(&ctx, None)?;
    let result = wait_for_ticket_unguarded(lua, this, &ctx, opts).await;
    compaction_guard(&ctx, None)?;
    result
}

async fn wait_for_ticket_unguarded(
    lua: Lua,
    this: UserDataRef<LuaAgentTurn>,
    ctx: &LuaCtx,
    opts: Option<LuaValue>,
) -> mlua::Result<Pair<TurnResultView>> {
    let active = try_pair!(observe(&lua, ctx, &this.agent));
    let agent = this.agent.clone();
    let turn_id = this.turn.turn_id();
    let timeout = wait_timeout(opts)?;
    let ticket = try_pair!(this.current_ticket(&lua));
    if let Some(ticket) = &ticket
        && ticket.peek().is_some()
    {
        withdraw_delivery(active.as_ref(), turn_id);
        return turn_result(ticket);
    }
    if timeout == Some(Duration::ZERO) {
        return Ok((None, None));
    }
    if active
        .as_ref()
        .is_some_and(|active| active.agent_id() == agent.id)
    {
        return Ok(err_pair(AgentApiError::SelfTurnWait));
    }
    let start = Instant::now();
    let resolved = this.resolved.clone();
    drop(this);
    let ticket = match ticket {
        Some(ticket) => ticket,
        None => {
            let target = agent.manager.reference(agent.id);
            let activated = agent
                .manager
                .wait_for_restored_turn(&target, turn_id, |reference| {
                    resolve_payload(&lua, &agent, reference)
                });
            let ticket = try_pair!(with_timeout(activated, timeout).await);
            let ticket = try_pair!(ticket);
            try_pair!(ctx.validate_origin(&lua));
            resolved.get_or_init(|| ticket).clone()
        }
    };
    let timeout = timeout.map(|duration| duration.saturating_sub(start.elapsed()));
    if ticket.peek().is_none() {
        if let Some(active) = &active {
            let wait = try_pair!(active.lease().observe_descendant(
                active,
                agent.id,
                ticket.clone(),
                timeout
            ));
            let outcome = match active.tool_call() {
                Some(call) => wait.wait_for_call(call).await,
                None => wait.wait().await,
            };
            try_pair!(outcome.map_err(|error| match error {
                PromptWaitError::Timeout => AgentApiError::TurnWaitTimeout.message(),
                PromptWaitError::Cancelled => CANCELLED_MSG,
            }));
        } else {
            try_pair!(with_timeout(ticket.wait(), timeout).await);
        }
    }
    try_pair!(ctx.validate_origin(&lua));
    withdraw_delivery(active.as_ref(), turn_id);
    turn_result(&ticket)
}

async fn with_timeout<T>(
    future: impl Future<Output = T>,
    timeout: Option<Duration>,
) -> Result<T, &'static str> {
    let Some(duration) = timeout else {
        return Ok(future.await);
    };
    race(async { Ok(future.await) }, async {
        Timer::after(duration).await;
        Err(AgentApiError::TurnWaitTimeout.message())
    })
    .await
}

/// Cancel this admitted turn. For a managed turn, also close the child
/// subtrees it delegated. UI cancellation leaves those child subtrees open.
/// @param ctx LuaCtx Invocation context.
/// @return (boolean?, string?) Success or error.
#[lua_fn(name = "cancel")]
fn ticket_cancel(
    lua: &Lua,
    this: &LuaAgentTurn,
    ctx: UserDataRef<LuaCtx>,
) -> mlua::Result<Pair<bool>> {
    compaction_guard(&ctx, None)?;
    try_pair!(authorize(lua, &ctx, &this.agent));
    try_pair!(this.agent.manager.cancel_turn(
        this.agent.id,
        this.turn.turn_id(),
        TurnCancellationReason::User
    ));
    Ok((Some(true), None))
}

/// Read how the compaction settled without waiting.
/// @return (table?, string?) `{ status, context_size?, error? }`, or nil without an error while it has not settled.
#[lua_fn(name = "result")]
fn compaction_peek(_lua: &Lua, this: &LuaAgentCompaction) -> mlua::Result<Pair<CompactionResult>> {
    Ok((
        this.handle.peek().as_ref().map(CompactionResult::from),
        None,
    ))
}

/// Wait until the compaction settles. Timeout stops waiting, not the
/// compaction.
/// @param ctx LuaCtx Invocation context.
/// @param opts table? timeout is a nonnegative integer number of seconds. Zero returns nil, nil while pending; a positive timeout returns nil and "agent turn wait timed out".
/// @return (table?, string?) `{ status, context_size?, error? }`: status is "completed", "failed" or "cancelled"; context_size estimates the installed history of a completed one; error says why it failed.
#[lua_fn(name = "wait")]
async fn compaction_wait(
    lua: Lua,
    this: UserDataRef<LuaAgentCompaction>,
    ctx: UserDataRef<LuaCtx>,
    opts: Option<LuaValue>,
) -> mlua::Result<Pair<CompactionResult>> {
    compaction_guard(&ctx, None)?;
    let active = try_pair!(observe(&lua, &ctx, &this.agent));
    let timeout = wait_timeout(opts)?;
    let handle = this.handle.clone();
    let agent_id = this.agent.id;
    drop(this);
    if handle.peek().is_none() && timeout == Some(Duration::ZERO) {
        return Ok((None, None));
    }
    // A managed waiter lends its permit, so the compaction it waits on can
    // take it under a saturated agent limit.
    let lent = match active.as_ref().filter(|_| handle.peek().is_none()) {
        Some(active) => Some((
            active,
            try_pair!(
                active
                    .lease()
                    .observe_compaction(active, agent_id, handle.clone(), timeout)
            ),
        )),
        None => None,
    };
    let cancel = ctx.cancel.clone();
    let waited = race(
        async {
            Some(match lent {
                Some((active, wait)) => match active.tool_call() {
                    Some(call) => wait.wait_for_call(call).await,
                    None => wait.wait().await,
                }
                .map_err(|error| match error {
                    PromptWaitError::Timeout => AgentApiError::TurnWaitTimeout.message(),
                    PromptWaitError::Cancelled => CANCELLED_MSG,
                }),
                None => with_timeout(handle.wait(), timeout).await,
            })
        },
        async {
            cancel.cancelled().await;
            None
        },
    )
    .await;
    compaction_guard(&ctx, None)?;
    let outcome = try_pair!(try_pair!(waited.ok_or(CANCELLED_MSG)));
    try_pair!(ctx.validate_origin(&lua));
    Ok((Some(CompactionResult::from(&outcome)), None))
}

lua_class! {
    /// A queued compaction from `Agent:compact`. Dropping it does not cancel
    /// the compaction. Results are `{ status, context_size?, error? }`.
    "makima.agent.AgentCompaction" => LuaAgentCompaction, COMPACTION_DOCS [
        compaction_peek, compaction_wait,
    ]
}

lua_class! {
    /// An exact-turn ticket with repeatable retained result reads. Dropping it does not cancel work.
    /// Settled results remain readable with current valid authority after lookup eviction
    /// or agent close. Result fields: agent_id, turn_id, status ("completed", "failed",
    /// or "cancelled"), text (last assistant message, including partial failure text),
    /// duration_ms (immutable elapsed milliseconds for this turn), usage,
    /// input_tokens, output_tokens (per-turn counters), output (captured array),
    /// origin. usage contains input_tokens, output_tokens, cache_creation_input_tokens
    /// and cache_read_input_tokens; top-level input_tokens includes cached tokens.
    /// captured is the last output when present. background_calls lists the calls this
    /// agent moved to the background that still ran when the turn ended, each with id,
    /// tool and summary. It is absent when there were none. Completed results include reason
    /// ("end_turn", "max_tokens" when the last reply stopped at the token limit,
    /// "max_turns" or "compact"). Failed results include error
    /// ({ kind, message }), user_message and retryable; cancelled results include
    /// error ({ kind = "cancelled" }) and cancellation_reason. error.kind is one of
    /// "context_overflow", "aborted", "cancelled", "provider", "tool", "compaction"
    /// or "internal".
    /// origin contains kind ("user", "plugin", or "internal"), plugin?,
    /// plugin_generation?, source_agent?, source_turn?. It conveys provenance only.
    "makima.agent.AgentTurn" => LuaAgentTurn, TURN_DOCS [
        turn_id, turn_agent_id, ticket_result, ticket_text, ticket_retry, ticket_wait,
        ticket_cancel,
    ]
}

#[cfg(all(test, unix))]
mod tests {
    use std::{fs, os::unix::fs::symlink, sync::Arc};

    use makima_agent::{
        AgentId, AgentLimits, AgentManagerHandle, AgentMode, AgentRef, DoneReason, HistorySnapshot,
        TurnId, TurnOutcome, TurnProvenance, TurnResult,
        journal::{JournalChange, JournalCommit, SessionJournal},
        tools::{ToolContext, offload::OffloadStore, test_support::stub_ctx},
    };
    use makima_domain::id::{MakimaId, SessionRef};
    use makima_storage::{
        session_state::MAX_INLINE_TURN_RESULT_BYTES, session_state::StateChange,
        session_state::StoredPayload, test_util::test_record,
    };
    use mlua::Lua;
    use serde_json::json;
    use test_case::test_case;

    use crate::{
        api::{
            agent::create_agent_table,
            fs::{FsBackendHandle, InMemoryFs},
            util::ctx::LuaCtx,
        },
        orchestration::{
            OrchestrationServices, OrchestrationServicesSlot, TrustedTarget,
            install_plugin_authority,
        },
        runtime::TaskScope,
    };

    const PLUGIN: &str = "retained_result_security";
    const UNAVAILABLE: &str = "turn_result_unavailable";
    const REPLACEMENT: &str = "replacement";
    const BODY: &str = "retained result";

    struct ResultServices(TrustedTarget);

    impl OrchestrationServices for ResultServices {
        fn resolve_target(
            &self,
            _: Option<&makima_commands::CommandInvocation>,
        ) -> Result<Option<TrustedTarget>, String> {
            Ok(Some(self.0.clone()))
        }

        fn template(&self, target: &AgentRef) -> Result<ToolContext, String> {
            if self.0.target.same_manager(target) {
                Ok(self.0.template.clone())
            } else {
                Err(UNAVAILABLE.into())
            }
        }
    }

    #[test_case(false, false, false; "text_artifact_without_fs_backend")]
    #[test_case(false, true, true; "output_artifact_with_fs_backend")]
    #[test_case(true, false, false; "directory_without_fs_backend")]
    #[test_case(true, true, true; "directory_with_fs_backend")]
    fn lua_retained_turn_rejects_symlink_substitution(
        directory: bool,
        output: bool,
        fs_backend: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let session = MakimaId::generate();
        let store = Arc::new(OffloadStore::for_session(
            dir.path(),
            &SessionRef::from(session),
        ));
        let agent = AgentId::generate();
        let turn = TurnId::generate();
        let text = BODY.repeat(MAX_INLINE_TURN_RESULT_BYTES);
        let result = TurnResult {
            outcome: TurnOutcome::completed(
                agent,
                turn,
                Default::default(),
                1,
                DoneReason::EndTurn,
            ),
            text: text.clone(),
            output: vec![json!({ "answer": text })],
            provenance: TurnProvenance::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        };
        let stored = result.to_stored(session, Some(&store)).unwrap();
        let reference = if output {
            match &stored.output {
                StoredPayload::Offloaded(reference) => reference,
                StoredPayload::Inline(_) => panic!("output must be offloaded"),
            }
        } else {
            match &stored.text {
                StoredPayload::Offloaded(reference) => reference,
                StoredPayload::Inline(_) => panic!("text must be offloaded"),
            }
        };
        let artifact = store.dir().join(&reference.path);
        let mut artifacts = Vec::new();
        if let StoredPayload::Offloaded(reference) = &stored.text {
            let path = store.dir().join(&reference.path);
            artifacts.push((path.clone(), fs::read(path).unwrap()));
        }
        if let StoredPayload::Offloaded(reference) = &stored.output {
            let path = store.dir().join(&reference.path);
            artifacts.push((path.clone(), fs::read(path).unwrap()));
        }
        let replacement = dir.path().join(REPLACEMENT);
        let (original, moved) = if directory {
            (store.dir().to_path_buf(), replacement)
        } else {
            (artifact.clone(), replacement)
        };
        fs::rename(&original, &moved).unwrap();
        symlink(&moved, &original).unwrap();
        let journal = Arc::new(SessionJournal::default());
        journal.bind_session(session).unwrap();
        journal
            .commit(JournalCommit {
                agents: vec![test_record(agent, None)],
                changes: vec![JournalChange {
                    agent: Some(agent),
                    generation: 0,
                    change: StateChange::Turn {
                        turn,
                        result: stored,
                    },
                }],
                histories: [(agent, HistorySnapshot::new(Vec::new()))].into(),
                ..Default::default()
            })
            .unwrap();
        let before = journal.checkpoint_snapshot().unwrap();
        let view = before.fold().unwrap();
        let manager = AgentManagerHandle::restore_graph(
            AgentLimits::default(),
            Arc::clone(&journal),
            view,
            before.histories.clone(),
        )
        .unwrap();
        let lua = Lua::new();
        if fs_backend {
            let fs = Arc::new(InMemoryFs::new());
            for (path, bytes) in artifacts {
                fs.seed(&path, bytes);
            }
            lua.set_app_data(FsBackendHandle(fs));
        }
        let mut template = stub_ctx(&AgentMode::Build);
        template.session_id = Some(SessionRef::from(session));
        template.offload = Some(Arc::clone(&store));
        let target = TrustedTarget {
            target: manager.reference(agent),
            template,
        };
        lua.set_app_data(OrchestrationServicesSlot(Some(Arc::new(ResultServices(
            target.clone(),
        )))));
        install_plugin_authority(&lua, Arc::from(PLUGIN));
        let _scope = TaskScope::detached(&lua);
        lua.globals()
            .set(
                "ctx",
                LuaCtx::trusted_context(&lua, target, Arc::from(PLUGIN)),
            )
            .unwrap();
        lua.globals()
            .set("agent_api", create_agent_table(&lua).unwrap())
            .unwrap();
        lua.globals().set("agent_id", agent.to_string()).unwrap();
        lua.globals().set("turn_id", turn.to_string()).unwrap();
        lua.globals().set("expected_text", result.text).unwrap();
        lua.load(format!(
            r#"
            local agent = assert(agent_api.get(ctx, agent_id))
            local ticket, err = agent:turn(ctx, turn_id)
            assert(ticket == nil and err:find({UNAVAILABLE:?}, 1, true), tostring(err))
            assert(not agent:is_live())
        "#
        ))
        .exec()
        .unwrap();
        assert_eq!(journal.checkpoint_snapshot().unwrap().state, before.state);
        assert_eq!(
            journal.checkpoint_snapshot().unwrap().agent_revisions,
            before.agent_revisions
        );
        fs::remove_file(&original).unwrap();
        fs::rename(&moved, &original).unwrap();
        lua.load("local agent = assert(agent_api.get(ctx, agent_id)); local ticket = assert(agent:turn(ctx, turn_id)); assert(assert(ticket:result(ctx)).text == expected_text)")
            .exec().unwrap();
    }
}
