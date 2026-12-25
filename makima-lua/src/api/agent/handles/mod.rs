mod agent_methods;
mod authority;
mod module_fns;
pub(super) mod projection;
mod subscriptions;
mod tickets;
mod tool_lifecycle;

use makima_domain::LockExt;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use makima_agent::actor::{ActorIdentity, ActorLifecycle};
use makima_agent::agent::compaction::{CompactionError, CompactionInvocation};
use makima_agent::manager::RetainedTurn;
use makima_agent::{
    AgentActorHandle, AgentId, AgentManagerHandle, AgentRef, CompactionHandle, TurnTicket,
};
use makima_lua_macro::{lua_class, lua_fn};
use mlua::Lua;

use crate::api::agent::{LuaActorState, LuaSession};
use crate::api::compaction::CompactionCancelled;
use crate::api::util::ctx::LuaCtx;
use crate::api::util::pair::Pair;

pub(crate) use agent_methods::{AGENT_DOCS, close_at_scope_end};
pub(super) use authority::authorize as authorize_agent;
pub(crate) use authority::lookup as lookup_agent;
pub(crate) use module_fns::{current, focused_agent_ref};
pub(super) use module_fns::{
    get__doc, get__register, list__doc, list__register, root__doc, root__register, spawn__doc,
    spawn__register,
};
pub(super) use module_fns::{retain_session, session_retirement};
pub(crate) use projection::{origin_json, result_json, selection_json};
pub(crate) use subscriptions::SUBSCRIPTION_DOCS;
pub(crate) use tickets::{COMPACTION_DOCS, TURN_DOCS};

const COMPACTION_NEEDS_MANAGED_AGENT: &str = "compaction strategies need a managed agent";

/// The agent handle and the delegated ctx a strategy of {invocation} runs
/// with: the ctx holds the compaction's lease and charges its accumulator.
pub(crate) fn compaction_arguments(
    lua: &Lua,
    invocation: &Arc<CompactionInvocation>,
) -> Result<(LuaAgent, LuaCtx), String> {
    let current = invocation
        .managed_turn()
        .ok_or(COMPACTION_NEEDS_MANAGED_AGENT)?;
    let agent = authority::lookup(current.manager(), invocation.agent_id(), lua)?;
    let mut template = authority::destination_template(lua, &agent)?.to_tool_context();
    template.managed_turn = Some(current.clone());
    template.execution_agent_id = Some(invocation.agent_id());
    template.cancel = invocation.cancel().clone();
    template.ledger = Arc::clone(invocation.usage());
    Ok((agent, LuaCtx::compaction(&template, Arc::clone(invocation))))
}

/// Raises for every call made with the ctx of a cancelled compaction, and,
/// for {target} the compaction is compacting, for calls that would re-enter it.
pub(crate) fn compaction_guard(ctx: &LuaCtx, reentrant: Option<AgentId>) -> mlua::Result<()> {
    let Some(invocation) = ctx.compaction_invocation() else {
        return Ok(());
    };
    if invocation.is_invalidated() {
        return Err(mlua::Error::external(CompactionCancelled));
    }
    if reentrant == Some(invocation.agent_id()) {
        return Err(mlua::Error::runtime(CompactionError::Reentrant));
    }
    Ok(())
}

/// The compaction {ctx} runs for {agent}, when it is one.
pub(super) fn compacting(ctx: &LuaCtx, agent: AgentId) -> Option<&Arc<CompactionInvocation>> {
    ctx.compaction_invocation()
        .filter(|invocation| invocation.agent_id() == agent)
}

/// A queued compaction of one agent, resolved by its settlement.
pub(crate) struct LuaAgentCompaction {
    agent: LuaAgent,
    handle: CompactionHandle,
}

#[derive(Clone)]
pub(crate) struct LuaAgent {
    pub(super) manager: AgentManagerHandle,
    pub(super) id: AgentId,
    held: Option<AgentRef>,
    ancestors: Vec<AgentId>,
}

impl LuaAgent {
    /// The autocmd filter for this agent's events, making sure its graph
    /// feeds this host.
    pub(crate) fn listen(&self, lua: &Lua) -> crate::api::autocmd::AgentFilter {
        crate::agent_autocmd::observe(lua, &self.manager, None);
        crate::api::autocmd::AgentFilter::new(&self.manager, self.id)
    }

    pub(crate) fn identity(&self) -> String {
        self.id.to_string()
    }

    fn reference(&self) -> LuaAgentRef {
        LuaAgentRef {
            manager: self.manager.clone(),
            id: self.id,
            held: self.held.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct LuaAgentRef {
    manager: AgentManagerHandle,
    id: AgentId,
    #[expect(dead_code, reason = "keeps the node's terminal snapshot slot alive")]
    held: Option<AgentRef>,
}

impl LuaAgentRef {
    pub(crate) fn held(agent: AgentRef) -> Self {
        Self {
            manager: agent.manager(),
            id: agent.id(),
            held: Some(agent),
        }
    }

    pub(crate) fn agent_id(&self) -> AgentId {
        self.id
    }
}

#[derive(Clone)]
struct LuaAgentTurn {
    agent: LuaAgent,
    turn: RetainedTurn,
    resolved: Arc<OnceLock<TurnTicket>>,
}

impl LuaAgentTurn {
    fn new(agent: &LuaAgent, turn: RetainedTurn) -> Self {
        Self {
            agent: agent.clone(),
            turn,
            resolved: Arc::default(),
        }
    }
}

#[derive(Clone, Default)]
struct AgentOwners(Arc<Mutex<HashMap<AgentId, AgentOwner>>>);

struct AgentOwner {
    plugin: Option<Arc<str>>,
    actor: Weak<AgentActorHandle>,
    state: Weak<LuaActorState>,
    /// Keeps runtime capabilities alive until close or owner teardown.
    hold: Option<LuaSession>,
}

impl AgentOwner {
    /// Take the hold so a caller can drop it outside the registry lock.
    fn take_hold(&mut self) -> Option<LuaSession> {
        self.hold.take()
    }
}
impl AgentOwners {
    fn of(lua: &Lua) -> Self {
        if let Some(owners) = lua.app_data_ref::<AgentOwners>() {
            return owners.clone();
        }
        let owners = AgentOwners::default();
        lua.set_app_data(owners.clone());
        owners
    }

    /// Record a spawned child, keeping its session alive until it is retired.
    fn insert(&self, session: LuaSession, plugin: Option<Arc<str>>) {
        let id = session.agent_id;
        let owner = AgentOwner {
            plugin,
            actor: Arc::downgrade(&session.actor),
            state: Arc::downgrade(&session.state),
            hold: Some(session),
        };
        let mut owners = self.0.lock_unpoisoned();
        if owner.hold.as_ref().is_some_and(|session| {
            session
                .agent
                .manager()
                .validate_activation(&session.incarnation)
                .is_err()
        }) {
            drop(owners);
            drop(owner);
            return;
        }
        let previous = owners.insert(id, owner);
        drop(owners);
        if let Some(previous) = &previous
            && let Some(session) = &previous.hold
        {
            session
                .state
                .detached
                .store(true, std::sync::atomic::Ordering::Release);
        }
        drop(previous);
    }

    fn retire_incarnation(&self, id: AgentId, identity: &ActorIdentity) {
        let retired = self.0.lock_unpoisoned().get_mut(&id).and_then(|owner| {
            owner
                .actor
                .upgrade()
                .filter(|actor| actor.identity() == *identity)
                .and_then(|_| owner.take_hold())
        });
        Self::drop_settled(retired);
    }

    fn drop_settled(session: Option<LuaSession>) {
        if let Some(session) = &session
            && session.actor.snapshot().lifecycle == ActorLifecycle::Closed
        {
            session.state.notify_closed_direct();
        }
        drop(session);
    }

    fn retire_settled(&self) {
        let retired: Vec<_> = self
            .0
            .lock_unpoisoned()
            .extract_if(|_, owner| owner.settled_closed())
            .collect();
        for (_, mut owner) in retired {
            Self::drop_settled(owner.take_hold());
        }
    }

    fn state(&self, id: AgentId) -> Option<Arc<LuaActorState>> {
        self.0
            .lock_unpoisoned()
            .get(&id)
            .and_then(|owner| owner.state.upgrade())
    }
}

impl AgentOwner {
    fn settled_closed(&self) -> bool {
        let Some(actor) = self.actor.upgrade() else {
            return true;
        };
        actor.close_emitted()
    }
}

pub(super) fn detach_all_agents(lua: &Lua) {
    let Some(owners) = lua
        .app_data_ref::<AgentOwners>()
        .map(|owners| owners.clone())
    else {
        return;
    };
    let detached = std::mem::take(&mut *owners.0.lock_unpoisoned());
    drop(detached);
}

pub(super) fn close_plugin_agents(lua: &Lua, plugin: &str) {
    let Some(owners) = lua
        .app_data_ref::<AgentOwners>()
        .map(|owners| owners.clone())
    else {
        return;
    };
    let retired: Vec<_> = owners
        .0
        .lock_unpoisoned()
        .extract_if(|_, owner| owner.plugin.as_deref() == Some(plugin))
        .map(|(_, owner)| owner)
        .collect();
    drop(retired);
}

pub(super) fn session_state(lua: &Lua, id: AgentId) -> Option<Arc<LuaActorState>> {
    lua.app_data_ref::<AgentOwners>()
        .and_then(|owners| owners.state(id))
}

/// Read a reference's stable identity.
/// @return (string?, string?) Agent ID.
#[lua_fn(name = "id")]
fn reference_id(_lua: &Lua, this: &LuaAgentRef) -> mlua::Result<Pair<String>> {
    Ok((Some(this.id.to_string()), None))
}

lua_class! {
    /// Visibility-only identity. Resolve with get(ctx, reference) to request control.
    "makima.agent.AgentRef" => LuaAgentRef, REF_DOCS [reference_id]
}

#[cfg(test)]
mod tests {
    use crate::bundle::BUNDLE;
    use crate::test_support::PluginHostTestExt;
    use makima_agent::SubmitWhen;
    use makima_domain::LockExt;
    use std::path::PathBuf;
    use std::time::Duration;

    use futures_lite::future::race;
    use makima_agent::journal::{JournalChange, JournalCommit};
    use makima_agent::tools::test_support::{stub_ctx, stub_ctx_with};
    use makima_agent::tools::{DescriptionContext, RequestTools, ToolContext, TurnToolBindings};
    use makima_agent::{
        AgentEvent, AgentLimits, AgentMode, EffectiveAgentConfig, EventSender, Post, PostLevel,
        RunSettings,
    };
    use makima_commands::{
        CommandError, CommandFuture, CommandHost, HostRequest, HostResponse, TargetCapabilities,
    };
    use makima_providers::TokenUsage;
    use makima_storage::session_state::StateChange;
    use mlua::{AnyUserData, Table};
    use smol::Timer;
    use test_case::test_case;

    use super::*;
    use crate::UiAction;
    use crate::agent_errors::AgentApiError;
    use crate::api::agent::structured_output::{StructuredOutput, TOOL_NAME};
    use crate::api::agent::tests::{
        HangingProvider, StreamOnceProvider, canned_reply_with_usage, session_with_provider,
        session_with_provider_for_agent,
    };
    use crate::api::agent::{LuaActorBackend, create_agent_table};
    use crate::api::ui::create_ui_table;
    use crate::api::util::ctx::LuaCtx;
    use crate::orchestration::{
        OrchestrationServices, OrchestrationServicesSlot, TrustedTarget, revoke_plugin,
    };
    use crate::runtime::{TaskScope, lock_cell};
    use crate::test_support::{HANG_GUARD, spawn_host_for_tests};

    pub(super) const REPLY: &str = "retained reply";
    pub(super) const RETIRE_TIMEOUT: Duration = Duration::from_secs(5);
    const PLUGIN: &str = "agent-test";
    const EDITOR_PATH: &str = "plan.md";

    struct EditorCommandHost;

    impl CommandHost for EditorCommandHost {
        fn request(&self, _: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
            Box::pin(async { Err(CommandError::Producer("unexpected host request".into())) })
        }
    }

    fn plugin_scope(lua: &Lua, plugin: &str) -> TaskScope {
        let scope = TaskScope::detached(lua);
        let plugin: Arc<str> = Arc::from(plugin);
        let current = crate::orchestration::plugin_authority(lua, plugin.clone());
        let owner = if current.is_alive() {
            current
        } else {
            crate::orchestration::install_plugin_authority(lua, plugin.clone())
        };
        lock_cell(scope.handle()).plugin_origin = Some((plugin, owner.generation()));
        scope
    }

    struct TestServices(TrustedTarget);

    impl OrchestrationServices for TestServices {
        fn resolve_target(
            &self,
            _: Option<&makima_commands::CommandInvocation>,
        ) -> Result<Option<TrustedTarget>, String> {
            Ok(Some(self.0.clone()))
        }

        fn register_child_target(&self, target: TrustedTarget, _: String) -> Result<(), String> {
            if target.target.same_manager(&self.0.target) {
                Ok(())
            } else {
                Err("wrong test manager".into())
            }
        }

        fn template(&self, target: &AgentRef) -> Result<ToolContext, String> {
            if target.same_manager(&self.0.target) {
                Ok(self.0.template.clone())
            } else {
                Err("wrong test manager".into())
            }
        }
    }

    #[test]
    fn spawn_inherits_defaults_while_a_bare_root_cannot_spawn() {
        smol::block_on(async {
            let lua = Lua::new();
            let scope = plugin_scope(&lua, PLUGIN);
            let mut context = stub_ctx(&AgentMode::Build);
            context.workflow = true;
            let mut expected = context.registry.definitions(
                &makima_agent::template::env_vars_for(&context.cwd),
                &DescriptionContext {
                    filter: &context.tool_filter,
                    audience: context.audience,
                    workflow: context.workflow,
                    mcp: context.mcp.is_some(),
                },
                context.model.supports_tool_examples(),
            );
            expected.as_array_mut().unwrap().truncate(1);
            let structured = StructuredOutput::compile(serde_json::json!({
                "type": "object", "properties": {}
            }))
            .unwrap();
            let mut parent_definitions = expected.clone();
            parent_definitions
                .as_array_mut()
                .unwrap()
                .push(structured.definition());
            context.local_tools = Arc::new(HashMap::from([(
                TOOL_NAME.to_owned(),
                structured.local_tool(),
            )]));
            context.turn_bindings = Arc::new(TurnToolBindings::capture(
                &context.registry,
                &context.local_tools,
                context.mcp.as_ref(),
            ));
            context.request_tools = Some(RequestTools::assembled(
                parent_definitions,
                &context.config,
                &context.model,
            ));
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            let root = install_managed_root(&lua, &context).await;
            let spawn_child = lua.load(
                r#"
                return assert(agent_api.spawn(ctx, { inherit_provider = true, silent = true }))
            "#,
            );
            let child: AnyUserData = scope.scope_future(spawn_child.eval_async()).await.unwrap();
            let child = child.borrow::<LuaAgent>().unwrap();
            let state = session_state(&lua, child.id).unwrap();
            let template = state.template.get().unwrap();
            assert_eq!(template.audience, context.audience);
            assert!(
                child
                    .manager
                    .actor(child.id)
                    .unwrap()
                    .effective_config()
                    .unwrap()
                    .workflow
            );
            assert_eq!(state.tools.definitions(), &expected);
            assert!(!state.local_tools.contains_key(TOOL_NAME));
            assert!(state.structured.is_none());
            assert_eq!(
                template.request_tools.as_ref().unwrap().definitions(),
                state.tools.definitions()
            );
            const SPAWN_WITHOUT_TOOLS: &str = r#"
                return assert(agent_api.spawn(ctx, {
                    inherit_provider = true, silent = true, tools = {},
                }))
            "#;
            let empty: AnyUserData = scope
                .scope_future(lua.load(SPAWN_WITHOUT_TOOLS).eval_async())
                .await
                .unwrap();
            let empty = empty.borrow::<LuaAgent>().unwrap();
            assert!(
                session_state(&lua, empty.id)
                    .unwrap()
                    .tools
                    .definitions()
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            empty.manager.close_subtree(empty.id).unwrap();
            child.manager.close_subtree(child.id).unwrap();
            root.shutdown();
        });
    }

    #[test]
    fn managed_child_uses_actor_tickets_and_transcript() {
        smol::block_on(async {
            let lua = Lua::new();
            let scope = plugin_scope(&lua, PLUGIN);
            let mut context = stub_ctx(&AgentMode::Build);
            context.provider = Arc::new(StreamOnceProvider::new_replies(vec![
                canned_reply_with_usage(REPLY, TokenUsage::default()),
            ]));
            context.request_tools = Some(RequestTools::default());
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            let root = install_managed_root(&lua, &context).await;
            let result: String = scope
                .scope_future(
                    lua.load(
                        r#"
                local child, err = agent_api.spawn(ctx, { inherit_provider = true, silent = true })
                assert(child, err)
                retained_child = child
                local reference = assert(child:ref())
                assert(agent_api.get(ctx, reference):id() == child:id())
                local ticket = assert(child:send(ctx, "standalone request", { when = "idle" }))
                local result = assert(ticket:wait(ctx))
                assert(ticket:result(ctx).text == result.text)
                assert(child:transcript(ctx, { last_messages = 100, max_bytes = 65536 }))
                return result.text
            "#,
                    )
                    .eval_async(),
                )
                .await
                .unwrap();
            assert_eq!(result, REPLY);
            drop(scope);
            let fresh = plugin_scope(&lua, PLUGIN);
            let retained: AnyUserData = lua.globals().get("retained_child").unwrap();
            let child = retained.borrow::<LuaAgent>().unwrap();
            drop(child);
            // A retained handle must still close with managed authority from a
            // later plugin scope.
            root.trusted_ctx(&lua);
            let closed: bool = fresh
                .scope_future(lua.load("return retained_child:close(ctx)").eval_async())
                .await
                .unwrap();
            assert!(closed);
            root.shutdown();
        });
    }

    /// A minimal admitted turn input for exercising manager/actor state.
    fn turn_input() -> makima_agent::AgentInput {
        makima_agent::AgentInput {
            message: "turn".into(),
            images: Vec::new(),
            preamble: Vec::new(),
            prompt: None,
            resend: None,
        }
    }

    #[test_case(false; "cancel_keeps_descendants_open")]
    #[test_case(true; "close_permanently_closes_descendants")]
    fn standalone_nested_subtree_lifecycle(close: bool) {
        smol::block_on(async {
            let lua = Lua::new();
            // The trusted context below needs an active task scope.
            let _scope = plugin_scope(&lua, PLUGIN);
            let mut context = stub_ctx(&AgentMode::Build);
            // A parked provider keeps the leaf's turn running for the whole
            // test, so cancellation is observable rather than already finished.
            context.provider = Arc::new(HangingProvider);
            let root = install_managed_root_with(
                &lua,
                &context,
                AgentLimits {
                    // One running turn at a time, so the leaf parks with its
                    // turn active and a queued admission behind it.
                    max_concurrent_agent_turns: 1,
                    ..AgentLimits::default()
                },
            )
            .await;
            let manager = root.manager.clone();
            let config = makima_agent::actor::EffectiveAgentConfig::new(
                makima_agent::RunSettings {
                    provider: Arc::clone(&context.provider),
                    model: context.model.as_ref().clone(),
                    fast: false,
                    workflow: false,
                    thinking: Default::default(),
                },
                AgentMode::Build,
            );
            let mut fixtures = Vec::new();
            let mut spawn = async |parent: &AgentRef| {
                let config = config.clone();
                manager
                    .spawn_child_trusted_with_config(
                        parent,
                        config,
                        makima_agent::AgentMetadata::default(),
                        Vec::new(),
                        None,
                        |id| {
                            let (_, state, fixture, _) =
                                session_with_provider_for_agent(Arc::clone(&context.provider), id);
                            fixtures.push(fixture);
                            Ok::<_, String>(Box::new(LuaActorBackend::new(state, None, None)))
                        },
                    )
                    .await
                    .unwrap()
            };
            let parent = spawn(&root.target.target).await;
            let sibling = spawn(&root.target.target).await;
            let child = spawn(&parent).await;
            let leaf = spawn(&child).await;
            let parent_actor = parent.actor().unwrap();
            let child_actor = child.actor().unwrap();
            let leaf_actor = leaf.actor().unwrap();
            let open =
                |actor: &AgentActorHandle| actor.snapshot().lifecycle == ActorLifecycle::Open;
            for actor in [&parent_actor, &child_actor, &leaf_actor] {
                assert!(open(actor), "every node starts open");
            }
            let active = leaf_actor
                .submit(
                    turn_input(),
                    None,
                    "active".into(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            let queued = leaf_actor
                .submit(
                    turn_input(),
                    None,
                    "queued".into(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            // Cancelling the parent must spare its descendants.
            assert!(parent.cancel().is_ok());
            let outcome = manager
                .node(leaf.id())
                .expect("leaf is a manager node")
                .graph_lifecycle;
            assert_eq!(
                outcome,
                makima_agent::manager::GraphLifecycle::Live,
                "cancelling an ancestor keeps descendants live"
            );
            if close {
                parent.close_subtree().unwrap();
                assert!(leaf_actor.snapshot().lifecycle != ActorLifecycle::Open);
            } else {
                manager.cancel_subtree(parent.id()).unwrap();
            }
            for actor in [&parent_actor, &child_actor, &leaf_actor] {
                assert_eq!(
                    actor.snapshot().lifecycle,
                    if close {
                        ActorLifecycle::Closed
                    } else {
                        ActorLifecycle::Open
                    },
                    "cancel leaves the subtree open; close closes it"
                );
            }
            assert!(sibling.close_subtree().is_ok());
            drop((active, queued, fixtures));
            root.shutdown();
        });
    }

    #[test_case("/editor", false ; "direct_focus_changes_after_dispatch")]
    #[test_case("/editor", true ; "direct_target_closes_after_dispatch")]
    #[test_case("/edit", false ; "nested_focus_changes_after_dispatch")]
    #[test_case("/edit", true ; "nested_target_closes_after_dispatch")]
    fn editor_request_retains_the_invocation_agent(cmdline: &'static str, close_target: bool) {
        smol::block_on(async {
            let context = stub_ctx(&AgentMode::Build);
            let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
            let replacement_manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
            let mut fixtures = Vec::new();
            let mut create = async |manager: &AgentManagerHandle| {
                manager
                    .create_root_with_config(None, Vec::new(), None, |id| {
                        let (_, state, session, _) =
                            session_with_provider_for_agent(Arc::clone(&context.provider), id);
                        fixtures.push(session);
                        Ok::<_, String>(Box::new(LuaActorBackend::new(state, None, None)))
                    })
                    .await
                    .unwrap()
            };
            let original = create(&manager).await;
            let replacement = create(&replacement_manager).await;
            let (handle, host) = spawn_host_for_tests(BUNDLE, &[]);
            handle.install_orchestration_services(Arc::new(TestServices(TrustedTarget {
                target: original.clone(),
                template: context.clone(),
            })));
            host.host()
                .load_source(
                    PLUGIN,
                    r#"
                    makima.api.register_command({
                        name = "/editor", tui_only = false,
                        handler = function(_, ctx)
                            local agent = assert(ctx:agent())
                            local code = makima.ui.open_editor("plan.md")
                            makima.notify(agent:id() .. "|" .. tostring(code))
                        end,
                    })
                    makima.api.register_command({
                        name = "/edit", tui_only = false,
                        handler = function(_, ctx) assert(makima.api.run_command(ctx, "/editor")) end,
                    })
                    "#,
                )
                .unwrap();
            let commands = host.host().command_registry();
            let target = commands.bind_target(TargetCapabilities::ALL, Arc::new(EditorCommandHost));
            let dispatch =
                smol::spawn(async move { commands.dispatch_input(&target, cmdline.into()).await });
            let actions = host.host().ui_action_rx();
            let UiAction::OpenEditor {
                target,
                path,
                reply_tx,
            } = actions.recv_timeout(RETIRE_TIMEOUT).unwrap()
            else {
                panic!("expected editor request");
            };
            handle.install_orchestration_services(Arc::new(TestServices(TrustedTarget {
                target: replacement.clone(),
                template: context,
            })));
            host.host().wait_for_worker_barrier_for_test();
            if close_target {
                manager.close_subtree(original.id()).unwrap();
            }
            let target = target.unwrap();
            assert_eq!(target.id(), original.id());
            assert_ne!(target.id(), replacement.id());
            assert_eq!(target.validate_live().is_err(), close_target);
            assert_eq!(path, PathBuf::from(EDITOR_PATH));
            let code = if close_target { -1 } else { 0 };
            reply_tx.send(code).unwrap();
            let UiAction::Notice { text: message, .. } =
                actions.recv_timeout(RETIRE_TIMEOUT).unwrap()
            else {
                panic!("expected editor result");
            };
            assert_eq!(message, format!("{}|{code}", original.id()));
            dispatch.await;
            manager.shutdown(RETIRE_TIMEOUT).await;
            replacement_manager.shutdown(RETIRE_TIMEOUT).await;
            drop(fixtures);
        });
    }

    const CHILD_NAME: &str = "reviewer";
    const POST_TEXT: &str = "review found issues";

    /// A managed root installed in a Lua state, with the pieces a test needs to
    /// drive it and shut it down.
    struct ManagedRoot {
        manager: AgentManagerHandle,
        target: TrustedTarget,
        fixture: Option<crate::api::agent::tests::BackendFixture>,
        events: flume::Receiver<makima_agent::Envelope>,
    }

    impl ManagedRoot {
        /// A trusted context for the same root, for code that runs outside the
        /// first scope but still needs managed authority.
        fn trusted_ctx(&self, lua: &Lua) -> AnyUserData {
            let ctx = LuaCtx::trusted_context(lua, self.target.clone(), Arc::from(PLUGIN));
            lua.globals().set("ctx", ctx).unwrap();
            lua.globals().get("ctx").unwrap()
        }

        fn shutdown(self) {
            // The manager must go down before the fixture: dropping the fixture
            // first would terminalize turns the manager still tracks.
            let Self {
                manager,
                fixture,
                events,
                ..
            } = self;
            drop(events);
            smol::block_on(manager.shutdown(RETIRE_TIMEOUT));
            drop(fixture);
        }
    }

    /// Installs a managed root whose trusted context becomes the global `ctx`.
    /// Children spawned through it are real manager nodes, which is the only
    /// way `makima.agent.spawn` authorises a parent.
    async fn install_managed_root(lua: &Lua, context: &ToolContext) -> ManagedRoot {
        install_managed_root_with(lua, context, AgentLimits::default()).await
    }

    async fn install_managed_root_with(
        lua: &Lua,
        context: &ToolContext,
        limits: AgentLimits,
    ) -> ManagedRoot {
        let (event_tx, event_rx) = flume::unbounded();
        let mut rooted = context.clone();
        rooted.event_tx = EventSender::new(event_tx);
        let manager = AgentManagerHandle::new(limits).unwrap();
        let mut fixture = None;
        let root = manager
            .create_root_with_config(None, Vec::new(), None, |id| {
                let (_, state, session, _) =
                    session_with_provider_for_agent(Arc::clone(&rooted.provider), id);
                fixture = Some(session);
                Ok::<_, String>(Box::new(LuaActorBackend::new(state, None, None)))
            })
            .await
            .unwrap();
        let trusted_target = TrustedTarget {
            target: root,
            template: rooted,
        };
        lua.set_app_data(OrchestrationServicesSlot(Some(Arc::new(TestServices(
            trusted_target.clone(),
        )))));
        let ctx = LuaCtx::trusted_context(lua, trusted_target.clone(), Arc::from(PLUGIN));
        lua.globals().set("ctx", ctx).unwrap();
        ManagedRoot {
            manager,
            target: trusted_target,
            fixture,
            events: event_rx,
        }
    }

    /// Runs {chunk} with `ctx` pinned to a trusted root and `agent_api` and
    /// `ui` in scope. Returns the chunk's string result and the posts the
    /// root's chat received.
    fn run_trusted(chunk: &str) -> (String, Vec<Post>) {
        run_trusted_with(chunk, None)
    }

    /// Like [`run_trusted`], with the root's template carrying `tool_use_id`
    /// so children spawned from its handler count as tool-spawned.
    fn run_trusted_with(chunk: &str, tool_use_id: Option<&str>) -> (String, Vec<Post>) {
        smol::block_on(async {
            let lua = Lua::new();
            let scope = plugin_scope(&lua, PLUGIN);
            let context = stub_ctx_with(&AgentMode::Build, None, tool_use_id);
            let root = install_managed_root(&lua, &context).await;
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            lua.globals()
                .set(
                    "ui",
                    create_ui_table(&lua, None, Arc::from(PLUGIN), None).unwrap(),
                )
                .unwrap();
            let result: String = scope
                .scope_future(lua.load(chunk).eval_async())
                .await
                .unwrap();
            let posts = root
                .events
                .drain()
                .filter_map(|envelope| match envelope.event {
                    AgentEvent::Post(post) => Some(post),
                    _ => None,
                })
                .collect();
            root.shutdown();
            (result, posts)
        })
    }

    #[test]
    fn same_invocation_spawns_distinct_children_behind_pending_journal() {
        const TOOL_USE_ID: &str = "call_pending_children";
        smol::block_on(async {
            let lua = Lua::new();
            let scope = plugin_scope(&lua, PLUGIN);
            let context = stub_ctx_with(&AgentMode::Build, None, Some(TOOL_USE_ID));
            let root = install_managed_root(&lua, &context).await;
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            let journal = root.manager.journal();
            let before = journal.snapshot();
            let pending = journal.stage(JournalCommit::default(), 1).unwrap();
            let (first, second): (String, String) = scope
                .scope_future(
                    lua.load(
                        r#"
                        local opts = { inherit_provider = true, silent = true, tools = {} }
                        local first, err = agent_api.spawn(ctx, opts)
                        assert(first, err)
                        local second, err = agent_api.spawn(ctx, opts)
                        assert(second, err)
                        return assert(first:id()), assert(second:id())
                    "#,
                    )
                    .eval_async(),
                )
                .await
                .unwrap();
            let first = first.parse::<AgentId>().unwrap();
            let second = second.parse::<AgentId>().unwrap();
            assert_ne!(first, second);
            let first = journal.agent(first).unwrap();
            let second = journal.agent(second).unwrap();
            assert_eq!(first.transcript_key, TOOL_USE_ID);
            assert_ne!(first.transcript_key, second.transcript_key);
            assert_eq!(journal.snapshot().agent_revisions, before.agent_revisions);
            journal
                .complete(
                    pending,
                    vec![JournalChange {
                        agent: None,
                        generation: 0,
                        change: StateChange::Rules {
                            rules: Vec::new(),
                            yolo: None,
                        },
                    }],
                )
                .unwrap();
            root.shutdown();
        });
    }

    #[test_case(false, false; "owner_drop")]
    #[test_case(true, false; "plugin_close")]
    #[test_case(false, true; "deferred_close")]
    fn stale_owner_cleanup_cannot_close_or_detach_replacement(controlled: bool, deferred: bool) {
        smol::block_on(async {
            let lua = Lua::new();
            let scope = plugin_scope(&lua, PLUGIN);
            let context = stub_ctx(&AgentMode::Build);
            let root = install_managed_root(&lua, &context).await;
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            lua.globals().set("deferred", deferred).unwrap();
            let child: AnyUserData = scope.scope_future(lua.load(
                r#"
                local child = assert(agent_api.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                if deferred then assert(child:defer_close(ctx)) end
                return child
                "#
            ).eval_async()).await.unwrap();
            let id = child.borrow::<LuaAgent>().unwrap().id;
            let owners = lua.app_data_ref::<AgentOwners>().unwrap().clone();
            let old = owners
                .0
                .lock_unpoisoned()
                .get_mut(&id)
                .unwrap()
                .take_hold()
                .unwrap();
            let old_identity = old.actor.identity();
            old.agent
                .manager()
                .detach_incarnation(&old.incarnation)
                .unwrap();
            let replacement = root
                .manager
                .ensure_resident_with(id, |_| async {
                    let (_, state, _, _) =
                        session_with_provider(Arc::clone(&context.provider), None);
                    let config = EffectiveAgentConfig::new(
                        RunSettings {
                            provider: Arc::clone(&context.provider),
                            model: (*context.model).clone(),
                            thinking: context.opts.thinking,
                            fast: context.opts.fast,
                            workflow: false,
                        },
                        AgentMode::Build,
                    )
                    .with_mode_def(Some(context.modes.current(&AgentMode::Build)));
                    Ok(makima_agent::manager::ResidentAgent {
                        backend: Box::new(LuaActorBackend::new(state, None, None)),
                        config,
                        shared_messages: None,
                        start: None,
                        initialize: None,
                    })
                })
                .await
                .unwrap();
            let replacement_actor = replacement.actor().unwrap();
            assert_ne!(old_identity, replacement_actor.identity());
            let record = root.manager.journal().agent(id).unwrap();
            if controlled {
                old.close_controlled();
            }
            drop(scope);
            drop(old);
            assert_eq!(root.manager.journal().agent(id).unwrap(), record);
            assert!(root.manager.is_live(id));
            assert_eq!(
                root.manager.actor(id).unwrap().identity(),
                replacement_actor.identity()
            );
            root.shutdown();
        });
    }

    #[test_case("nil", Some(CHILD_NAME) ; "shown_by_default")]
    #[test_case("'the pending diff'", Some("reviewer: the pending diff") ; "with_description")]
    #[test_case("false", None ; "hidden")]
    fn spawn_posts_a_row_for_shown_children(show: &str, expected: Option<&str>) {
        let (id, posts) = run_trusted(&format!(
            r#"
            local child = assert(agent_api.spawn(ctx, {{
                inherit_provider = true, tools = {{}}, name = "{CHILD_NAME}", show = {show},
            }}))
            local id = assert(child:id())
            assert(child:close(ctx))
            return id
        "#
        ));
        assert!(id.parse::<AgentId>().is_ok());
        let expected: Vec<_> = expected
            .map(|text| Post {
                text: text.into(),
                level: PostLevel::Info,
                agent: Some(id),
            })
            .into_iter()
            .collect();
        assert_eq!(posts, expected);
    }

    #[test]
    fn showing_a_silent_child_is_an_error() {
        let (error, posts) = run_trusted(
            r#"
            local child, err = agent_api.spawn(ctx, {
                inherit_provider = true, tools = {}, silent = true, show = true,
            })
            assert(child == nil)
            return err
        "#,
        );
        assert_eq!(error, AgentApiError::ShowSilentAgent.message());
        assert!(posts.is_empty());
    }

    #[test_case("nil", None ; "hidden_by_default")]
    #[test_case("true", Some(AgentApiError::ShowToolAgent.message()) ; "explicit_show_refused")]
    fn tool_spawned_children_keep_their_tool_row(show: &str, expected: Option<&str>) {
        const TOOL_USE_ID: &str = "call_review";
        let (error, posts) = run_trusted_with(
            &format!(
                r#"
            local child, err = agent_api.spawn(ctx, {{
                inherit_provider = true, tools = {{}}, show = {show},
            }})
            if child then assert(child:close(ctx)) end
            return err or ""
        "#
            ),
            Some(TOOL_USE_ID),
        );
        assert_eq!(error, expected.unwrap_or_default());
        assert!(
            posts.is_empty(),
            "a child spawned by a tool call already has a tool row"
        );
    }

    #[test_case(false; "closed_callback")]
    #[test_case(true; "restored_resident_callback")]
    fn callback_posts_use_journal_owner_without_lua_session(restored: bool) {
        smol::block_on(async {
            let lua = Lua::new();
            let scope = plugin_scope(&lua, PLUGIN);
            let context = stub_ctx(&AgentMode::Build);
            let root = install_managed_root(&lua, &context).await;
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            lua.globals()
                .set(
                    "ui",
                    create_ui_table(&lua, None, Arc::from(PLUGIN), None).unwrap(),
                )
                .unwrap();
            let child: AnyUserData = scope.scope_future(lua.load(r#"
                return assert(agent_api.spawn(ctx, { inherit_provider = true, show = false, tools = {} }))
            "#).eval_async()).await.unwrap();
            let id = child.borrow::<LuaAgent>().unwrap().id;
            let record = root.manager.journal().agent(id).unwrap();
            let owners = lua.app_data_ref::<AgentOwners>().unwrap().clone();
            let session = owners
                .0
                .lock_unpoisoned()
                .remove(&id)
                .unwrap()
                .hold
                .unwrap();
            if restored {
                root.manager
                    .detach_incarnation(&session.incarnation)
                    .unwrap();
                root.manager
                    .ensure_resident_with(id, |_| async {
                        let (_, state, _, _) =
                            session_with_provider(Arc::clone(&context.provider), None);
                        Ok(makima_agent::manager::ResidentAgent {
                            backend: Box::new(LuaActorBackend::new(state, None, None)),
                            config: EffectiveAgentConfig::new(
                                RunSettings {
                                    provider: Arc::clone(&context.provider),
                                    model: (*context.model).clone(),
                                    thinking: context.opts.thinking,
                                    fast: context.opts.fast,
                                    workflow: false,
                                },
                                AgentMode::Build,
                            )
                            .with_mode_def(Some(context.modes.current(&AgentMode::Build))),
                            shared_messages: None,
                            start: None,
                            initialize: None,
                        })
                    })
                    .await
                    .unwrap();
            } else {
                session.agent.close_subtree().unwrap();
            }
            drop(session);
            assert!(session_state(&lua, id).is_none());
            let callback = plugin_scope(&lua, PLUGIN);
            lua.globals()
                .set(
                    "ctx",
                    LuaCtx::trusted_context(
                        &lua,
                        TrustedTarget {
                            target: root.manager.reference(id),
                            template: root.target.template.clone(),
                        },
                        Arc::from(PLUGIN),
                    ),
                )
                .unwrap();
            callback
                .scope_future(
                    lua.load(format!("assert(ui.post(ctx, {POST_TEXT:?}))"))
                        .exec_async(),
                )
                .await
                .unwrap();
            if restored {
                callback.scope_future(lua.load(format!(r#"
                    local child = assert(agent_api.spawn(ctx, {{ inherit_provider = true, tools = {{}}, name = "{CHILD_NAME}" }}))
                    assert(child:close(ctx))
                "#)).exec_async()).await.unwrap();
            }
            let posts: Vec<_> = root
                .events
                .drain()
                .filter(|envelope| matches!(envelope.event, AgentEvent::Post(_)))
                .collect();
            assert_eq!(posts.len(), if restored { 2 } else { 1 });
            for envelope in posts {
                let owner = envelope.subagent.unwrap();
                assert_eq!(owner.agent_id, id);
                assert_eq!(owner.parent_agent_id, record.parent);
                assert_eq!(owner.parent_tool_use_id, record.transcript_key);
            }
            root.shutdown();
        });
    }

    #[test]
    fn post_links_a_root_by_durable_id() {
        let (id, posts) = run_trusted(&format!(
            r#"
            local root = assert(agent_api.get(ctx, assert(agent_api.root(ctx))))
            assert(ui.post(ctx, "{POST_TEXT}", {{ agent = root }}))
            return assert(root:id())
        "#
        ));
        assert!(id.parse::<AgentId>().is_ok());
        assert_eq!(
            posts,
            [Post {
                text: POST_TEXT.into(),
                level: PostLevel::Info,
                agent: Some(id),
            }]
        );
    }

    #[test]
    fn post_links_a_child_at_the_requested_level() {
        let (id, posts) = run_trusted(&format!(
            r#"
            local child = assert(agent_api.spawn(ctx, {{
                inherit_provider = true, tools = {{}}, show = false,
            }}))
            assert(ui.post(ctx, "{POST_TEXT}", {{ level = "error", agent = child }}))
            local id = assert(child:id())
            assert(child:close(ctx))
            return id
        "#
        ));
        assert_eq!(
            posts,
            [Post {
                text: POST_TEXT.into(),
                level: PostLevel::Error,
                agent: Some(id.parse::<AgentId>().unwrap().to_string()),
            }]
        );
    }

    #[test_case("'  '", "nil", AgentApiError::BlankPost.message() ; "blank_text")]
    #[test_case("'text'", "{ level = 'fatal' }", AgentApiError::UnknownPostLevel.message() ; "unknown_level")]
    #[test_case("'text'", "{ colour = 'red' }", AgentApiError::UnknownPostOption.message() ; "unknown_option")]
    fn invalid_posts_return_errors(text: &str, opts: &str, expected: &str) {
        let (error, posts) = run_trusted(&format!(
            r#"
            local ok, err = ui.post(ctx, {text}, {opts})
            assert(ok == nil)
            return err
        "#
        ));
        assert!(error.starts_with(expected), "{error}");
        assert!(posts.is_empty());
    }

    #[test]
    fn abandoned_defer_close_scope_removes_retained_session_without_gc() {
        smol::block_on(async {
            let lua = Lua::new();
            crate::orchestration::install_plugin_authority(&lua, Arc::from("agent-test"));
            let scope = TaskScope::detached(&lua);
            let context = stub_ctx(&AgentMode::Build);
            let config = EffectiveAgentConfig::new(
                RunSettings {
                    model: (*context.model).clone(),
                    provider: Arc::clone(&context.provider),
                    thinking: context.opts.thinking,
                    fast: context.opts.fast,
                    workflow: false,
                },
                context.mode.clone(),
            );
            let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
            let mut root_fixture = None;
            let target = manager
                .create_root_with_config(Some(config), Vec::new(), None, |id| {
                    let (_, state, session, _) =
                        session_with_provider_for_agent(Arc::clone(&context.provider), id);
                    root_fixture = Some(session);
                    Ok::<_, String>(Box::new(LuaActorBackend::new(state, None, None)))
                })
                .await
                .unwrap();
            let trusted_target = TrustedTarget {
                target,
                template: context,
            };
            lua.set_app_data(OrchestrationServicesSlot(Some(Arc::new(TestServices(
                trusted_target.clone(),
            )))));
            let ctx = LuaCtx::trusted_context(&lua, trusted_target, Arc::from("agent-test"));
            lua.globals().set("ctx", ctx).unwrap();
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            let child: AnyUserData = scope
                .scope_future(
                    lua.load(
                        r#"
                local child = assert(agent_api.spawn(ctx, {
                    inherit_provider = true, silent = true, tools = {},
                }))
                assert(child:defer_close(ctx))
                return child
            "#,
                    )
                    .eval_async(),
                )
                .await
                .unwrap();
            let child = child.borrow::<LuaAgent>().unwrap();
            let actor = child.manager.lookup(child.id).unwrap().actor().unwrap();
            assert_eq!(actor.snapshot().lifecycle, ActorLifecycle::Open);
            let sessions = lua.app_data_ref::<AgentOwners>().unwrap().clone();
            assert!(sessions.0.lock_unpoisoned().contains_key(&child.id));
            drop(scope);
            assert_ne!(actor.snapshot().lifecycle, ActorLifecycle::Open);
            race(
                async {
                    while sessions.0.lock_unpoisoned().contains_key(&child.id) {
                        smol::future::yield_now().await;
                    }
                },
                async {
                    Timer::after(RETIRE_TIMEOUT).await;
                    panic!("deferred session ownership was not released");
                },
            )
            .await;
            assert_eq!(actor.snapshot().lifecycle, ActorLifecycle::Closed);
            assert!(actor.snapshot().active_turn.is_none());
            manager.shutdown(RETIRE_TIMEOUT).await;
            drop(root_fixture);
        });
    }

    /// A callback that keeps creating and closing temporary helpers keeps
    /// one scope cleanup per open helper, not one per helper it ever made.
    #[test]
    fn closed_temporaries_leave_no_scope_cleanup() {
        const HELPERS: usize = 24;
        smol::block_on(async {
            let lua = Lua::new();
            crate::orchestration::install_plugin_authority(&lua, Arc::from("agent-test"));
            let scope = TaskScope::detached(&lua);
            let context = stub_ctx(&AgentMode::Build);
            let config = EffectiveAgentConfig::new(
                RunSettings {
                    model: (*context.model).clone(),
                    provider: Arc::clone(&context.provider),
                    thinking: context.opts.thinking,
                    fast: context.opts.fast,
                    workflow: false,
                },
                context.mode.clone(),
            );
            let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
            let mut root_fixture = None;
            let target = manager
                .create_root_with_config(Some(config), Vec::new(), None, |id| {
                    let (_, state, session, _) =
                        session_with_provider_for_agent(Arc::clone(&context.provider), id);
                    root_fixture = Some(session);
                    Ok::<_, String>(Box::new(LuaActorBackend::new(state, None, None)))
                })
                .await
                .unwrap();
            let trusted_target = TrustedTarget {
                target,
                template: context,
            };
            lua.set_app_data(OrchestrationServicesSlot(Some(Arc::new(TestServices(
                trusted_target.clone(),
            )))));
            let ctx = LuaCtx::trusted_context(&lua, trusted_target, Arc::from("agent-test"));
            lua.globals().set("ctx", ctx).unwrap();
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            scope
                .scope_future(
                    lua.load(format!(
                        r#"
                for _ = 1, {HELPERS} do
                    local helper = assert(agent_api.spawn(ctx, {{
                        inherit_provider = true, silent = true, tools = {{}}, temporary = true,
                    }}))
                    assert(helper:close(ctx))
                end
                assert(agent_api.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, temporary = true,
                }}))
            "#
                    ))
                    .exec_async(),
                )
                .await
                .unwrap();
            assert_eq!(crate::runtime::test_util::scope_cleanups(&scope), 1);
            drop(scope);
            manager.shutdown(RETIRE_TIMEOUT).await;
            drop(root_fixture);
        });
    }

    #[test]
    fn plugin_revocation_closes_only_owned_children() {
        const OTHER_OWNER: &str = "other-owner";
        smol::block_on(async {
            let lua = Lua::new();
            let scope = plugin_scope(&lua, PLUGIN);
            let root = install_managed_root(&lua, &stub_ctx(&AgentMode::Build)).await;
            lua.globals()
                .set("agent_api", create_agent_table(&lua).unwrap())
                .unwrap();
            let spawn = |ctx: &str| {
                lua.load(format!(
                    "return assert(agent_api.spawn({ctx}, {{ inherit_provider = true, silent = true, tools = {{}} }}))"
                ))
                .eval_async::<AnyUserData>()
            };
            let owned = scope.scope_future(spawn("ctx")).await.unwrap();
            let other_scope = plugin_scope(&lua, OTHER_OWNER);
            let other_ctx =
                LuaCtx::trusted_context(&lua, root.target.clone(), Arc::from(OTHER_OWNER));
            lua.globals().set("other_ctx", other_ctx).unwrap();
            let other = other_scope.scope_future(spawn("other_ctx")).await.unwrap();
            let actor = |handle: &AnyUserData| {
                let agent = handle.borrow::<LuaAgent>().unwrap();
                agent.manager.lookup(agent.id).unwrap().actor().unwrap()
            };
            let (owned, other) = (actor(&owned), actor(&other));
            revoke_plugin(&lua, PLUGIN);
            assert_ne!(owned.snapshot().lifecycle, ActorLifecycle::Open);
            assert_eq!(other.snapshot().lifecycle, ActorLifecycle::Open);
            assert_eq!(
                lua.app_data_ref::<AgentOwners>()
                    .unwrap()
                    .0
                    .lock_unpoisoned()
                    .len(),
                1,
                "revocation drops only the revoked plugin's ownership record"
            );
            revoke_plugin(&lua, PLUGIN);
            assert_eq!(other.snapshot().lifecycle, ActorLifecycle::Open);
            drop((scope, other_scope));
            root.shutdown();
        });
    }

    #[test]
    fn lua_agent_ticket_reads_are_repeatable_and_gc_is_nonowning() {
        smol::block_on(async {
            let usage = TokenUsage {
                input: 13,
                output: 7,
                ..Default::default()
            };
            let provider = Arc::new(StreamOnceProvider::new_replies(vec![
                canned_reply_with_usage(REPLY, usage),
            ]));
            let (_standalone, state, legacy, _events) = session_with_provider(provider, None);
            let params = state.params.get().unwrap();
            let config = EffectiveAgentConfig::new(
                RunSettings {
                    model: params.model.clone(),
                    provider: Arc::clone(&params.provider),
                    thinking: state.opts.thinking,
                    fast: state.opts.fast,
                    workflow: false,
                },
                AgentMode::Build,
            )
            .with_mode_def(Some(params.modes.current(&AgentMode::Build)));
            let mut managed_fixture = None;
            let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
            let target = manager
                .create_root_with_config(Some(config), Vec::new(), None, |agent_id| {
                    let (actor, root_state, session, events) =
                        session_with_provider_for_agent(Arc::clone(&params.provider), agent_id);
                    assert_eq!(root_state.params.get().unwrap().agent_id, agent_id);
                    managed_fixture = Some((actor, Arc::clone(&root_state), session, events));
                    Ok::<_, String>(Box::new(LuaActorBackend::new(root_state, None, None)))
                })
                .await
                .unwrap();
            let lua = Lua::new();
            crate::orchestration::install_plugin_authority(&lua, Arc::from("agent-test"));
            let scope = TaskScope::detached(&lua);
            let mut template = stub_ctx(&AgentMode::Build);
            template.provider = Arc::clone(&params.provider);
            let trusted_target = TrustedTarget {
                target: target.clone(),
                template,
            };
            lua.set_app_data(OrchestrationServicesSlot(Some(Arc::new(TestServices(
                trusted_target.clone(),
            )))));
            let ctx = LuaCtx::trusted_context(&lua, trusted_target, Arc::from("agent-test"));
            lua.globals().set("ctx", ctx).unwrap();
            lua.globals()
                .set(
                    "agent",
                    LuaAgent {
                        manager: manager.clone(),
                        id: target.id(),
                        held: Some(target.clone()),
                        ancestors: vec![target.id()],
                    },
                )
                .unwrap();
            let result: Table = lua
                .load(
                    r#"
                local ticket, err = agent:send(ctx, "hello", { when = "idle" })
                assert(ticket, err)
                local result, wait_err = ticket:wait(ctx)
                assert(result, wait_err)
                assert(result.status == "completed", result.error or result.status)
                assert(ticket:id(ctx) ~= agent:id(ctx))
                local again = ticket:result(ctx)
                assert(again.text == result.text)
                assert(again.input_tokens == result.input_tokens)
                local history = agent:transcript(ctx, { last_messages = 100, max_bytes = 65536 })
                assert(history, "transcript unavailable")
                local found_user, found_assistant = false, false
                for _, message in ipairs(history.messages) do
                    for _, block in ipairs(message.content or {}) do
                        if block.type == "text" then
                            found_user = found_user or (message.role == "user" and block.text == "hello")
                            found_assistant = found_assistant or (message.role == "assistant" and block.text == result.text)
                        end
                    end
                end
                assert(found_user, "transcript missing admitted user message")
                local diagnostic = "result.text=" .. tostring(result.text)
                for index, message in ipairs(history.messages) do
                    diagnostic = diagnostic .. " message[" .. index .. "].role=" .. tostring(message.role)
                    for _, block in ipairs(message.content or {}) do
                        diagnostic = diagnostic .. " block.type=" .. tostring(block.type) .. " block.text=" .. tostring(block.text)
                    end
                end
                assert(found_assistant, "transcript missing retained assistant message: " .. diagnostic)
                ticket = nil
                agent = nil
                collectgarbage("collect")
                return result
            "#,
                )
                .eval_async()
                .await
                .unwrap();
            assert_eq!(result.get::<String>("text").unwrap(), REPLY);
            assert_eq!(
                result.get::<u32>("input_tokens").unwrap(),
                usage.total_input()
            );
            assert_eq!(
                target.actor().unwrap().snapshot().lifecycle,
                ActorLifecycle::Open
            );
            drop(scope);
            manager.shutdown(HANG_GUARD).await;
            drop(legacy);
        });
    }
}
